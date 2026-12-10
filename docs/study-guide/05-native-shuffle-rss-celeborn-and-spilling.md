# 05. 原生列式 Shuffle、RSS（Celeborn / Uniffle）与外部溢写设计

## 先用大白话理解：为什么 Shuffle 是原生加速器的“胜负手”？

在分布式 SQL 引擎里，一个复杂查询往往被 Shuffle 切分成多个 Stage。如果你只加速了单个 Stage 里的算子，却把 Shuffle 留给原生 Spark 的 `SortShuffleManager` 去跑，会发生什么？

- Map 端刚在 Rust 里算完 Arrow 列存，为了走 Spark Shuffle，必须先转成 JVM 的 `UnsafeRow`，再由 Java 做分区排序、序列化和压缩写盘；
- Reduce 端拉过来之后，又要 Java 解压反序列化成 `UnsafeRow`，再通过 `ConvertToNative` 转回 Arrow 列存喂给 Rust！

这一来一回，**每个 Shuffle 边界都要白白付出两次全量行列转换 + Java 序列化开销**，原生加速的红利会被吃掉一大半。

不仅如此，现代云原生大数据集群（存算分离、Kubernetes 弹性节点）越来越流行 **RSS（Remote Shuffle Service，远程 Shuffle 服务）**，如 **Apache Celeborn** 和 **Apache Uniffle**，把 Shuffle 数据从本地盘剥离到独立的 Shuffle Worker 集群，避免本地盘打满和节点缩容丢数据。

Auron 对 Shuffle 层的改造非常彻底，形成了一套**“全列式、零冗余转换、本地盘与 RSS 统一抽象”**的原生 Shuffle 体系：

1. **Map 端原生分区与紧凑 IPC 压缩写出**：`ShuffleWriterExec`（本地）和 `RssShuffleWriterExec`（远程）直接在 Rust 内存中按 `Hash / Range / RoundRobin` 计算目标分区号，将多个批次缓冲在 `BufferedData` 中，按分区号排序重排，序列化为 Auron 紧凑 Arrow IPC 压缩帧（LZ4 / Zstd）。
2. **本地 Shuffle 兼容 Spark 协议**：写出的 `.data` 和 `.index` 文件完全遵循 Spark `IndexShuffleBlockResolver` 的目录与偏移索引规范，直接无缝接入 Spark 的 `MapStatus` 和 External Shuffle Service！
3. **Reduce 端三路零拷贝直读（`IpcReaderExec`）**：读取 Shuffle 数据时，`AuronBlockStoreShuffleReaderBase` 把 Spark 底层流拆包为 `BlockObject`，能拿到本地 `FileSegment`（文件路径 + 偏移 + 长度）就直接让 Rust `File::seek` 读取，能拿到 `DirectByteBuffer` 就直接零拷贝读指针，彻底跳过 JVM 堆内存拷贝！
4. **RSS 一等公民集成**：通过统一接口 `RssPartitionWriterBase`，让 Rust 侧的 `RssSortShuffleRepartitioner` 在内存满触发 `spill()` 时**根本不写本地盘，直接把分好区、压缩好的字节块推送给 Celeborn 或 Uniffle**，真正实现“无本地盘依赖”的流式原生 Shuffle！

---

## 核心源码导读

### 1. 本地原生 Shuffle 写出：`AuronShuffleWriterBase` 与 `ShuffleWriterExec`

先看 Spark JVM 侧是如何把 Shuffle 写任务委托给 Rust 的。在 `spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/AuronShuffleWriterBase.scala:39-98`：

1. 从 Spark `IndexShuffleBlockResolver` 拿到目标 `.data` 文件路径，构造临时文件路径 `.data.tmp` 和 `.index.tmp`；
2. 将这两个路径填入 `ShuffleWriterExecNode` Protobuf，调用 `NativeHelper.executeNativePlan(...)` 启动整棵上游原生算子树一直跑到 `ShuffleWriterExec`；
3. Rust 执行完毕后，JVM 侧读取 `.index.tmp` 里每 8 字节一个小端 `Long` 的分区偏移量，算出 `partitionLengths`，最后调用 Spark 的 `commit` 原子重命名提交 `MapStatus`！

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/AuronShuffleWriterBase.scala:46-83（节选）
val shuffleBlockResolver =
  SparkEnv.get.shuffleManager.shuffleBlockResolver.asInstanceOf[IndexShuffleBlockResolver]
val dataFile = shuffleBlockResolver.getDataFile(dep.shuffleId, mapId)
val tempDataFilename = dataFile.getPath.replace(".data", ".data.tmp")
val tempIndexFilename = dataFile.getPath.replace(".data", ".index.tmp")

val nativeShuffleWriterExec = PhysicalPlanNode.newBuilder()
  .setShuffleWriter(
    ShuffleWriterExecNode.newBuilder(nativeShuffleRDD.nativePlan(partition, context).getShuffleWriter)
      .setOutputDataFile(tempDataFilename)
      .setOutputIndexFile(tempIndexFilename)
      .build())
  .build()

// 触发整个 Map Stage 原生流水线执行，结果直接落盘，返回空迭代器
val iterator = NativeHelper.executeNativePlan(
  nativeShuffleWriterExec, nativeShuffleRDD.metrics, partition, Some(context))
assert(iterator.toArray.isEmpty)

// 解析 Rust 写出的小端 8 字节分区偏移索引，计算各分区长度供 Spark MapStatus 使用
var offset = 0L
partitionLengths = Files.readAllBytes(tempIndexFilePath)
  .grouped(8)
  .drop(1) // 首个分区起始偏移恒为 0
  .map(indexBytes => {
    val partitionOffset = ByteBuffer.wrap(indexBytes).order(ByteOrder.LITTLE_ENDIAN).getLong
    val partitionLength = partitionOffset - offset
    offset = partitionOffset
    partitionLength
  }).toArray
```

进入 Rust 侧，`ShuffleWriterExec`（`native-engine/datafusion-ext-plans/src/shuffle_writer_exec.rs:130-145`）根据输出分区数选择两种策略：
- **单分区（`partition_count == 1`）**：使用 `SingleShuffleRepartitioner`，无需缓冲排序，直接流式压缩写入输出文件；
- **多分区（`HashPartitioning` / `RangePartitioning` / `RoundRobinPartitioning`）**：使用 `SortShuffleRepartitioner`（实现了 `MemConsumer`），内部持有 `BufferedData`。

`BufferedData`（`native-engine/datafusion-ext-plans/src/shuffle/buffered_data.rs:48-62`）维护了暂存区 `staging_batches`（支持 `LazyBatchRef` 延迟物化）和已按目标分区号排序的 `sorted_batches` / `sorted_offsets`。当 `MemManager` 触发 `SortShuffleRepartitioner::spill()` 时（`sort_repartitioner.rs:105-120`）：

```rust
// native-engine/datafusion-ext-plans/src/shuffle/sort_repartitioner.rs:105-120
async fn spill(&self) -> Result<()> {
    // 1. 排空内存缓冲区，立即释放锁
    let data = self.data.lock().await.drain();
    let spill_metrics = self.exec_ctx.spill_metrics().clone();
    let mut spills = self.spills.lock().await;
    // 2. 在 Tokio blocking 线程池中完成压缩写入（优先走 OnHeapSpill，堆内满则走 FileSpill）
    let spill = tokio::task::spawn_blocking(move || {
        let mut spill = try_new_spill(&spill_metrics)?;
        let offsets = data.write(spill.get_buf_writer())?;
        Ok::<_, DataFusionError>(Offsetted::new(offsets, spill))
    })
    .await
    .expect("tokio spawn_blocking error")?;
    spills.push(spill);
    drop(spills);
    // 3. 汇报当前内存占用归零，解除 MemManager 压力
    self.update_mem_used(0).await?;
    Ok(())
}
```

当上游数据全部消费完毕，如果中间发生过多次溢写，`SortShuffleRepartitioner` 会用 `OffsettedMergeIterator` 按分区号顺序把各次 `Spill` 中的同一分区数据拼接到最终 `.data.tmp` 文件，并写出 `.index.tmp`。

---

### 2. Reduce 端零拷贝读取：`AuronBlockStoreShuffleReaderBase` 与 `IpcReaderExec`

到了 Reduce 端，Auron 如何避免 Spark 默认 `ShuffleBlockFetcherIterator` 把数据拷贝进 JVM 堆？

打开 `spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/AuronBlockStoreShuffleReaderBase.scala:53-89`，可以看到一个极其机智的“三级拆包（Unwrap）”设计：对于 Spark 拉取到的每一个 `InputStream`，`createBlockObject` 依次探测其底层实现并包装成统一的 `BlockObject`：

| 探测优先级 | 底层物理来源 | `BlockObject` 传递方式 | 拷贝次数与优势 |
| :--- | :--- | :--- | :--- |
| **1. `FileSegment`** | 本机 Executor 磁盘上的 Shuffle 块 | 仅传递 `(filePath, offset, length)` | **零 JVM 拷贝**：Rust `IpcReaderExec` 直接 `File::open` + `Seek` 读取 |
| **2. `ByteBuffer`** | Netty DirectBuffer 或堆外内存块 | 传递 `DirectByteBuffer` 引用 | **零拷贝**：Rust 通过 `jni_get_direct_buffer!` 直接拿到裸指针切片 |
| **3. `ReadableByteChannel`** | 远程网络流或加密/压缩流兜底 | 传递 Java `ReadableByteChannel` | 通用兜底，Rust 按固定缓冲区批量 `read` |

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/AuronBlockStoreShuffleReaderBase.scala:53-89（节选）
def createBlockObject(in: InputStream): BlockObject = {
  // 快速路径 1：本地文件段，直接透传文件路径、偏移与长度给 Rust 原生 IO
  getFileSegmentFromInputStream(in) match {
    case Some((path, offset, limit)) =>
      return new BlockObject {
        override def hasFileSegment: Boolean = true
        override def getFilePath: String = path
        override def getFileOffset: Long = offset
        override def getFileLength: Long = limit
        override def close(): Unit = in.close()
        override def throwFetchFailed(errmsg: String): Unit =
          throwFetchFailedOnInputStream(in, errmsg)
      }
    case None =>
  }

  // 快速路径 2：底层已是 ByteBuffer，直接透传内存缓冲区
  getByteBufferFromInputStream(in) match {
    case Some(buf) =>
      return new BlockObject {
        override def hasByteBuffer: Boolean = true
        override def getByteBuffer: ByteBuffer = buf
        override def close(): Unit = in.close()
        override def throwFetchFailed(errmsg: String): Unit =
          throwFetchFailedOnInputStream(in, errmsg)
      }
    case None =>
  }

  // 兜底路径 3：包装为 ReadableByteChannel 流式读取
  val channel = Channels.newChannel(in)
  new BlockObject { ... }
}
```

Rust 侧的 `IpcReaderExec`（`native-engine/datafusion-ext-plans/src/ipc_reader_exec.rs:57-100`）拿到 `BlockObject` 迭代器后，通过 `IpcCompressionReader` 解压解码成 Arrow `RecordBatch`，再经过 `BatchCoalescer` 合并成目标 `batch_size` 喂给下游算子。

---

### 3. 远程 Shuffle（RSS）集成：Apache Celeborn 与 Apache Uniffle

在存算分离架构下，Auron 对 **Apache Celeborn（同时维护 0.5 和 0.6 版本适配）** 和 **Apache Uniffle** 提供了开箱即用的原生支持，代码分别位于 `thirdparty/auron-celeborn-0.5/`、`thirdparty/auron-celeborn-0.6/` 和 `thirdparty/auron-uniffle/`。

整个 RSS 集成架构的优雅之处在于**彻底解耦了 Rust 核心与具体的 RSS 客户端实现**：

```text
Rust: RssShuffleWriterExec
  └─► RssSortShuffleRepartitioner (MemConsumer)
        └─► spill() / finish() -> BufferedData::write_rss()
              └─► RssWriter::write(&[u8])  [jni_new_direct_byte_buffer! 零拷贝视图]
                    │
                    ▼ JNI 回调统一抽象类 RssPartitionWriterBase.write(partitionId, ByteBuffer)
                    ├──► CelebornPartitionWriter -> ShuffleClientImpl.pushOrMergeData(..., skipCompress = true)
                    └──► UnifflePartitionWriter  -> ShuffleWriteClient 推送远程 Block
```

注意三个非常关键的工程亮点：
1. **Spill 即直推远程（零本地盘 IO）**：看 `native-engine/datafusion-ext-plans/src/shuffle/rss_sort_repartitioner.rs:81-90`，当内存水位触发 `RssSortShuffleRepartitioner::spill()` 时，它**不创建 `FileSpill` 或 `OnHeapSpill`**，而是直接调用 `data.write_rss(rss)` 把压缩好的分区字节直接推送到远程 Shuffle Worker！这意味着 Map 端就算处理几百 GB 数据，本地盘也可以 0 字节写入。
2. **避免二次压缩（`skipCompress = true`）**：看 `thirdparty/auron-celeborn-0.6/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/celeborn/CelebornPartitionWriter.scala:40-61`，因为 Auron 在 Rust 侧已经用 `IpcCompressionWriter`（LZ4 / Zstd）对列式批次做了高压缩比编码，调用 Celeborn `pushOrMergeData` 时显式传入 `skipCompress = true`，避免了 Java 侧再做一遍无意义的二次压缩！
3. **`RssWriter` 直接包装 Rust 切片为 `DirectByteBuffer`**：在 `native-engine/datafusion-ext-plans/src/shuffle/rss.rs:41-52`，`RssWriter` 实现了标准 `std::io::Write`，通过 `jni_new_direct_byte_buffer!(&buf)` 直接把 Rust 内存切片暴露给 Java 的 `RssPartitionWriterBase.write(partitionId, buf)`。

```rust
// native-engine/datafusion-ext-plans/src/shuffle/rss_sort_repartitioner.rs:81-90
async fn spill(&self) -> Result<()> {
    let data = self.data.lock().await.drain();
    let rss = self.rss.clone();

    // RSS 模式下，内存满时直接将分区数据推往远程 Shuffle Worker，零本地磁盘溢写
    tokio::task::spawn_blocking(move || data.write_rss(rss))
        .await
        .expect("tokio error")?;
    self.update_mem_used(0).await?;
    Ok(())
}
```

```scala
// thirdparty/auron-celeborn-0.6/src/main/scala/org/apache/spark/sql/execution/auron/shuffle/celeborn/CelebornPartitionWriter.scala:40-61
override def write(partitionId: Int, buffer: ByteBuffer): Unit = {
  val numBytes = buffer.limit()
  val bytes = new Array[Byte](numBytes)
  buffer.get(bytes)
  val bytesWritten = shuffleClient
    .asInstanceOf[ShuffleClientImpl]
    .pushOrMergeData(
      shuffleId, mapId, encodedAttemptId, partitionId,
      bytes, 0, numBytes, numMappers, numPartitions,
      true, // doPush：直接推送
      true  // skipCompress：Rust 侧已完成列式 IPC 压缩，跳过 Celeborn 二次压缩
    )
  metrics.incBytesWritten(bytesWritten)
  mapStatusLengths(partitionId) += bytesWritten
}
```

---

### 4. 统一外部溢写抽象：`Spill` Trait 与压缩流

最后，我们把第 03 篇和本篇的外部溢写机制串成一张完整视图。在 `native-engine/auron-memmgr/src/spill.rs:40-73`，所有需要溢写的算子（`AggTable`、`SortExec`、`SortShuffleRepartitioner`、`BucketRepartitioner` 等）都只面向统一的 `Spill` Trait 编程：

- `get_buf_writer()` / `get_buf_reader()`：提供带 64KB 缓冲与 IO 计时统计（`IoTimeReadWrapper` / `IoTimeWriteWrapper`）的原始流；
- `get_compressed_writer()` / `get_compressed_reader()`：自动套上 `IoCompressionWriter` / `IoCompressionReader`（编解码器由 `spark.auron.spill.compression.codec` 控制，默认 LZ4，支持 Zstd）；
- **三种实现透明切换**：
  - `OnHeapSpill`：写入 `SparkOnHeapSpillManager`，先吃掉闲置 JVM 堆内内存，堆内满时由 Spark `TaskMemoryManager` 触发刷盘；
  - `FileSpill`：调用 `JniBridge.getDirectWriteSpillToDiskFile()` 在 Spark 本地临时目录创建文件，Rust 直接读写，在 `Drop` 时自动汇总 `disk_spill_size` / `disk_spill_iotime` 指标并 `fs::remove_file` 清理残余文件；
  - `Vec<u8>`：用于内存测试与小数据场景。

---

## 小结

Auron 的 Shuffle 与溢写子系统是整个项目最见功力的部分之一：
- **本地 Shuffle**：完全兼容 Spark `.data` / `.index` 协议，Map 端全列式压缩写出，Reduce 端通过 `BlockObject` 三级拆包直读文件段或 DirectBuffer；
- **RSS 远程 Shuffle**：用极薄的 `RssPartitionWriterBase` 抽象同时支持 Celeborn 与 Uniffle，做到“Spill 即直推远程 + 跳过二次压缩”，完美契合云原生无盘化部署；
- **统一 `Spill` 抽象**：将双水位监控、LZ4/Zstd 压缩、JVM 堆内缓冲与本地磁盘清理全部封装在单一 Trait 之后，让上层算子心无旁骛。

至此，我们已经把 Apache Auron 的内部机理全部拆解完毕。下一篇是本系列的压轴对比：[06-auron-vs-comet-deep-comparison-and-lessons.md](06-auron-vs-comet-deep-comparison-and-lessons.md)，我们将把 **Apache Auron** 与同样基于 Rust + DataFusion 的 **Apache DataFusion Comet** 放到同一张手术台上做源码级横向对比，并提炼出值得每一位系统工程师带走的架构启示。
