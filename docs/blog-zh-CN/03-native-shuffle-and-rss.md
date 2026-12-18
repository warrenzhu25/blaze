# 第 03 篇：原生 Shuffle 与远程 Shuffle 服务——全列式紧凑 IPC 与 Celeborn/Uniffle 直通架构

在分布式计算领域，有一条被无数血泪教训验证过的铁律：**“单机算子哪怕提速 10 倍，一个大 Shuffle 就能把你一夜打回解放前。”**

前两篇解决的是单个 Stage 内部的计划接管与跨语言零拷贝传输。但在真实的企业数仓里，一条复杂 SQL 往往包含三五个大表 Join 和多层 `GROUP BY`，被 Shuffle 切成六七个 Stage。如果 Shuffle 这一环依然留在 JVM 里做行式序列化和本地磁盘随机小 I/O，原生加速的红利瞬间就会被吃掉一半以上。

而对**端到端全列式原生 Shuffle** 以及 **远程 Shuffle 服务（RSS，Apache Celeborn / Apache Uniffle）** 的一等公民级深度融合，正是 Apache Auron 脱胎于超大规模云原生集群的核心竞争力。这一篇，我们把本地原生 Shuffle 与 RSS 远程直推的每一层协议、两步提交机制、Reduce 三级拆包与内存算术讲透。

---

## 一、零门槛前置背景：为什么 Shuffle 是性能黑洞，RSS 又改变了什么？

### 1. Shuffle 的物理本质与 `M × R` 磁盘风暴

假设你要按城市汇总全国 100 亿笔订单（`GROUP BY city`）。一开始，数据散落在 1000 个 Map Task 中，每个分片里都混着北京、上海、深圳的订单。为了让下游的 1000 个 Reduce Task 各自算准自己负责的那几个城市，所有 Map Task 必须按 `hash(city) % 1000` 把数据重新分组并跨网络发给对应的 Reduce Task——这就是 **Shuffle**。

传统 Spark 的本地磁盘 Shuffle（`SortShuffleManager`）分为两步：

1. **Map 端写盘**：每个 Map Task 把数据按目标分区号排序，序列化并压缩后，写出一个合并的 **`.data` 数据文件**和一个记录每个 Reduce 分区字节偏移量的 **`.index` 索引文件**（由 `IndexShuffleBlockResolver` 管理），落盘在计算节点自己的本地磁盘上。
2. **Reduce 端拉取**：每个 Reduce Task 通过网络向全部 1000 个上游 Map 节点逐一发起拉取请求，把属于自己分区的切片拉回来。

当任务规模扩大到 `2000 Map × 2000 Reduce` 时，总共会产生 **400 万个逻辑 Shuffle 块**！灾难随之而来：

- **随机小 I/O 打爆磁盘**：如果单次 Shuffle 总量 2 TB，平均每个块只有 `2 TB ÷ 400 万 ≈ 500 KB`。成百上千个 Reduce 并发随机 Seek 读取几百 KB 的碎片块，机械硬盘瞬间 IOPS（每秒磁盘读写次数）见底，连 NVMe SSD（高速协议固态硬盘）也会严重抖动；
- **行式序列化 + GC 吞吐黑洞**：原生 Spark 在 Shuffle 边界必须把每行 `UnsafeRow` 经 Java / Kryo（Java 高性能二进制序列化框架）序列化流写入缓冲区并压缩。由于同一列的数据在行存里被隔得很远，压缩率偏低，且序列化/反序列化在典型重 Shuffle 作业中常占掉可观的 CPU 时间；
- **存算耦合引发 `FetchFailed` 雪崩**：只要有一台计算节点因为磁盘写满、硬件故障或云上 Spot 抢占式实例被回收而下线，它本地盘上保存的所有上游 Shuffle 文件瞬间丢失，导致下游几十个 Reduce Task 集体报 `FetchFailedException`，触发整个上游 Stage 大面积重算！

### 2. 什么是 RSS（Remote Shuffle Service，远程 Shuffle 服务）？

为了根治本地盘 I/O 风暴和存算耦合，业界诞生了 **RSS（远程 Shuffle 服务）**，两大开源代表正是 **Apache Celeborn**（源自阿里云 EMR 云托管大数据平台的 Remote Shuffle Service）和 **Apache Uniffle**（原 Firestorm）。

RSS 的核心思想极其直白——**把 Shuffle 中间数据彻底从计算节点剥离，推给专门的远端 Shuffle Worker 集群统一聚合存储**：

- 上游 Map Task 算完数据，不再落本地盘，而是按目标分区直接批量推送（Push）给对应的远端 RSS Worker；
- RSS Worker 在内存中把来自几百个不同 Map Task、但属于**同一个 Reduce 分区**的数据合并成连续大文件，顺序写盘（彻底把随机小 I/O 变成顺序大 I/O！），并支持双副本高可用；
- 下游 Reduce Task 只需直接向 RSS Worker 顺序读取属于自己的那几块大文件，再也不用到处找几千个 Map 节点讨零碎小块；
- Spark Executor 计算节点从此彻底“无盘化、无状态化”，即便计算节点弹性缩容或被抢占回收，已推送到 RSS 的数据毫发无损。

---

## 二、本地原生列式 Shuffle：跳过行序列化与 Reduce 三级零拷贝直读

我们先看在没有部署 RSS 的传统集群里，Auron 如何把本地 Shuffle 做到极致（只需配置 `spark.shuffle.manager=org.apache.spark.sql.execution.auron.shuffle.AuronShuffleManager`）。

如果原生引擎只加速算子而不接管 Shuffle，每个 Shuffle 边界都要付出 **Arrow 列存 → `UnsafeRow` 行存 → Java 序列化写盘 → 网络传输 → Java 反序列化 → `UnsafeRow` → `ConvertToNative` 转回 Arrow 列存** 的双重转换税。Auron 的解法是让数据**从 Map 端诞生到 Reduce 端被消费，全程保持紧凑压缩的 Arrow 列式形态，绝不变成一行 `UnsafeRow`**！

### 1. Map 端全列式写出：`AuronShuffleWriterBase` 与 `ShuffleWriterExec`

在 Map Task 启动时，Spark 会调用 `AuronShuffleWriterBase`：

1. JVM 侧通过 Spark 原生的 `IndexShuffleBlockResolver` 拿到目标文件路径，构造临时路径 `.data.tmp` 和 `.index.tmp`；
2. 将这两个路径填入上游原生计划树顶部的 `ShuffleWriterExecNode` Protobuf 节点中，调用 `NativeHelper.executeNativePlan(...)` 启动整条 Map Stage 原生流水线（注意：整个 Map 阶段的数据都在 Rust 里直接扫表、过滤、聚合后落盘，返回给 JVM 的是一个空迭代器！）；
3. **两步提交兼容 Spark 大端 `.index` 协议**：Rust 写出的临时索引文件 `.index.tmp` 包含 `N + 1` 个 8 字节**小端序**（低位字节存低地址）累计偏移量（首个分区起始偏移恒为 `0`）。JVM 侧读取 `.index.tmp` 依次相减算出每个 Reduce 分区的准确长度 `partitionLengths`，随后调用 `Shims.get.commit(...)`（底层调用 Spark 原生 `IndexShuffleBlockResolver.writeMetadataFileAndCommit`）——**由 Spark 自己把最终 `.index` 文件重写为标准大端序（Big-Endian，高位字节存低地址，`N + 1` 个 `Long`）**并提交 `MapStatus`！正是这步两阶段提交，保证了 Auron 本地 Shuffle 与 Spark External Shuffle Service（ESS，独立常驻的外部 Shuffle 服务）和 AQE 分区统计完全兼容。

而在 Rust 内部，`ShuffleWriterExec` 会根据下游分区数智能分流：

- **单分区（`partition_count == 1`）**：启用 `SingleShuffleRepartitioner`，无需任何分区缓冲和排序，直接把流入的 Arrow `RecordBatch` 经 `IpcCompressionWriter` 压缩后流式写入 `.data.tmp`；
- **多分区（Hash / Range / RoundRobin 分区）**：启用实现了 `MemConsumer` Trait 的 **`SortShuffleRepartitioner`**，其内部流水线如下：

```text
  上游 Arrow RecordBatch 流 (默认每批 10000 行)
         |
         v 1. 向量化算分区号: pmod(Murmur3Hash(keys, seed=42), N)
  [ BufferedData.staging_batches (采用 LazyBatchRef 延迟物化) ]
         |
         v 2. 按分区号对行索引排序重排 (Sort-based Partitioning)
  [ 切分为按分区有序的 sorted_batches + sorted_offsets ]
         |
         +-- 若 MemManager 水位触发 spill():
         |     在 Tokio blocking 线程压缩写入 OnHeapSpill / FileSpill
         |     随后 update_mem_used(0) 释放堆外内存
         |
         v 3. 流结束 finish():
  [ 若有多次 Spill -> OffsettedMergeIterator 按分区号顺序拼接 ]
  [ IpcCompressionWriter (LZ4/Zstd, targetBufSize=4MB) 写 .data.tmp ]
  [ 写出 N+1 个 8 字节小端偏移至 .index.tmp -> JVM 提交为大端 .index ]
```

需要明确一点：Auron Shuffle 写出的是**自有紧凑压缩 Arrow IPC 帧格式**（由 `IpcCompressionWriter` 写入、配套 `IpcReaderExec` 读取，并非可直接用外部通用 Arrow 工具打开的裸 IPC 文件）。由于列存中同列数据紧密相邻（连续 10000 个时间戳前缀或枚举状态高度重复），配合 LZ4/Zstd 压缩，在典型生产场景中相比行存通常可获得明显更高的压缩比，直接节省磁盘写带宽与跨机网络流量。压缩编解码器复用 `spark.io.compression.codec`（原生支持 `lz4` 与 `zstd`，若配置为 `snappy`/`lzf` 等原生未内置的编码则会按配置校验或回退处理）。

### 2. Reduce 端“三级拆包”零拷贝直读：`BlockObject` 与 `IpcReaderExec`

Map 端省下了行序列化，到了 Reduce 端，Auron 如何避免 Spark 默认的 `ShuffleBlockFetcherIterator` 先把数据读进 JVM 堆字节数组、再拷贝给 Rust？

`AuronBlockStoreShuffleReaderBase` 在这里设计了一个极其机智的 **“三级拆包（Unwrap）”机制**：对于 Spark 底层拉取器交出来的每一个 `InputStream`，`createBlockObject(in)` 会由快到慢依次探测它的真实物理出身，包装成统一的 **`BlockObject`**：

| 探测优先级 | 底层物理来源 | `BlockObject` 透传给 Rust 的内容 | 拷贝次数与性能优势 |
| :--- | :--- | :--- | :--- |
| **第 1 级：`FileSegment`** | 数据块就在本机磁盘（本地 Shuffle 块） | 仅透传 `(filePath, offset, length)` 三个标量 | **零 JVM 拷贝**：Rust `IpcReaderExec` 直接用系统调用 `File::open` + `seek` 直读内核页缓存 |
| **第 2 级：`ByteBuffer`** | 底层已是 Netty（Java 高性能网络通信框架）`DirectByteBuffer` 或堆外块 | 直接透传 `DirectByteBuffer` 引用 | **零内存拷贝**：Rust 用 `jni_get_direct_buffer!` 直接拿到堆外裸指针切片解码 |
| **第 3 级：`ReadableByteChannel`** | 远端网络流、加密流或特殊压缩流 | 包装为 Java `ReadableByteChannel` | **通用兜底**：Rust 按固定缓冲区批量 `read`，保证任意环境下绝不报错 |

Rust 侧的 **`IpcReaderExec`** 拿到 `BlockObject` 迭代器后，通过 `IpcCompressionReader` 流式解压还原出一个个 Arrow `RecordBatch`（注：如果集群开启了 `spark.io.encryption.enabled=true` 传输加密，Spark 的 `serializerManager.wrapStream` 会套上加密流，此时拆包会自动落到第 3 级 `ReadableByteChannel` 兜底安全读取），再经过 `BatchCoalescer` 合并成标准大批次喂给下游算子。

那如果**下游 Reduce 阶段因为不支持而回退到了 JVM 算子**，谁来解码 Auron 写出的列式 Shuffle 数据？答案就在第 01 篇的 `NativeShuffleExchange` + `NativeRDD` 闭环里：Auron 的 `NativeShuffleExchange` 会配对生成 `IpcReaderExec` 读取并解码压缩 IPC 流，再在 `NativeRDD.compute()` 出口处自动通过 `UnsafeProjection` 转为 `UnsafeRow` 喂给下游 JVM 算子，上下游无缝衔接。

---

## 三、RSS 远程 Shuffle 一等公民集成：Celeborn 与 Uniffle 直通车

在存算分离与 Kubernetes 弹性部署成为主流的今天，Auron 在 `thirdparty/` 下内置维护了 **`auron-celeborn-0.5`**、**`auron-celeborn-0.6`** 和 **`auron-uniffle`** 三个官方适配模块。用户只需把 `spark.shuffle.manager` 切换为：
- Celeborn：`org.apache.spark.sql.execution.auron.shuffle.celeborn.AuronCelebornShuffleManager`
- Uniffle：`org.apache.spark.sql.execution.auron.shuffle.uniffle.AuronUniffleShuffleManager`

计划转换层便会自动将原生 Shuffle 写出节点切换为 **`RssShuffleWriterExecNode`**。

### 1. 极薄统一抽象：`RssPartitionWriterBase`

Auron 没有把 Celeborn 或 Uniffle 的网络协议硬塞进 Rust 内核（那样维护成本会随着 RSS 版本演进激增），而是通过一个极薄的统一 Java 抽象类 **`RssPartitionWriterBase`**，让 Rust 核心与具体 RSS 客户端彻底解耦：

```text
  Rust 原生 Map 流水线
   +-> RssShuffleWriterExec
        +-> RssSortShuffleRepartitioner (实现 MemConsumer)
             +-> spill() / finish() -> BufferedData::write_rss()
                  +-> RssWriter::write(&[u8])
                       | jni_new_direct_byte_buffer! 零拷贝视图
                       v JNI -> RssPartitionWriterBase.write(pid, buf)
                       +--> CelebornPartitionWriter
                       |     +-> pushOrMergeData(..., skipCompress=true)
                       +--> UnifflePartitionWriter
                             +-> ShuffleWriteClient 推送远程 Block
                                   |
                                   v 跨机批量推送 (列式压缩 IPC 块)
                 +-------------------------------------------+
                 |  Apache Celeborn / Apache Uniffle Worker  |
                 |  按 Reduce 分区顺序合并大文件 + 双副本容错|
                 +---------------------+---------------------+
                                       | Reduce 端顺序批量拉取
                                       v
          Rust: IpcReaderExec -> 解压还原 Arrow 批次 -> 下游 Join/Agg
```

### 2. 生产级亮点：Spill 即直推、杜绝二次压缩与重试去重

对比很多“把 RSS 当作外挂补丁”的方案，Auron 的 RSS 集成解决了三个最棘手的生产细节：

#### 亮点 1：Spill 即直推远程（本地盘 0 字节写入）

在本地 Shuffle 模式下，如果一个 Map Task 处理 50 GB 数据而缓冲区只有 500 MB，被溢写的部分必须先写本地临时文件、结束时再读回多路归并写最终 `.data` 文件（对被溢写数据多出一写一读的本地盘 I/O）。

而在 Auron 的 RSS 模式下，`RssSortShuffleRepartitioner::spill()` **不创建 `FileSpill`，也不占用 `OnHeapSpill`**。一旦内存触及溢写阈值，它直接把已经按分区排好序、压缩好的列式 IPC 字节块，在 Tokio blocking 线程中通过 `BufferedData::write_rss()` **直接推送给远端 Celeborn / Uniffle Worker**，然后瞬间将本算子内存占用清零（`update_mem_used(0)`）。哪怕单 Map Task 吐出 100 GB 数据，计算节点本地盘依然是 **0 字节写入、0 次局部归并**。

#### 亮点 2：显式 `skipCompress = true`，消除二次压缩税

Celeborn 客户端默认会对推送的数据再做一次 LZ4/Zstd 压缩。但 Auron 在 Rust 侧已经用 `IpcCompressionWriter` 对列式数据做过一遍高压缩比的原生压缩了。`CelebornPartitionWriter` 在调用 `ShuffleClientImpl.pushOrMergeData(...)` 时，显式传入 `doPush = true` 和 **`skipCompress = true`**，直接绕过 Java 侧二次压缩。

#### 亮点 3：提前直推下的重试/推测执行正确性与客户端隐形内存

细心的读者可能会问：“数据在 Map Task 还没结束时就已经推给远端 RSS Worker 了，如果该 Task 中途失败重试或者触发了 Speculation（推测执行），不会读到重复脏数据吗？”

答案靠的是 RSS 协议层的**Attempt（单次任务执行尝试）级去重与原子提交**：每次推送都携带了编码后的 `encodedAttemptId`（Celeborn）或 `taskAttemptId`（Uniffle）；只有当某个 Map Attempt 真正成功完成并向 RSS Master 发送 `mapperEnd` 确认提交后，该 Attempt 的分区数据才对 Reduce 端可见，失败或落败的 Attempt 块会被 Reduce 端直接过滤丢弃。

此外，在内存规划上需留意：**RSS 客户端自身也有推送缓冲**（例如 Celeborn 的 Push Netty DirectBuffer 或 Uniffle 的 `WriteBufferManager`），它们分别占用 JVM 堆外 Direct Memory 或 JVM 堆内内存——这也正是第 04 篇 Auron 将 JVM `DirectByteBuffer` 计入逻辑内存水位分子的重要原因。

### 3. 防打爆 Celeborn Worker：RSS 推送突发流量控制

在超大规模集群里，Auron 团队还踩过一个极其真实的生产坑：**如果单个 Executor 配了很大的堆外内存（比如 16 GB），`RssSortShuffleRepartitioner` 攒满一大波内存才触发一次 `spill()`，瞬间向 Celeborn Worker 倾泻几百 MB 甚至数 GB 的突发推送流量，极易把 Celeborn Worker 的接收缓冲打满，触发 Worker 的 Push Pause（反压暂停）导致长尾抖动！**

为此，Auron 专门提供了两个精细化的 RSS 溢写触发阈值：

- **`spark.auron.rss.spill.memoryFraction`（默认 `0.4`）**：当 RSS Shuffle 消费者占用的内存达到其可用内存预算的 40% 时，主动提前触发一次小批量直推，而不必等到全局 L1（80%）红线；调低此值（如 `0.2`）可以让推送更平滑；
- **`spark.auron.rss.spill.memorySize`（默认 `0` 字节，表示不启用绝对上限）**：因为百分比阈值会随 Executor 内存规格线性放大（比如 32 GB 容器的 40% 依然太大），配置一个确定性的绝对字节上限（例如 `64 MB` 或 `128 MB`），就能把单次推送给 Celeborn Worker 的突发包大小死死封顶，彻底消除 Worker 推送反压毛刺！

---

## 四、高分区数下的内存算术：Sort-based 分区与 Spark `UnsafeShuffleWriter` 对比

最后，我们看看为什么 Auron 在多分区 Shuffle 中选择 **`SortShuffleRepartitioner`（先攒批、按分区号排序重排、统一压缩写出）**，而不是给每个下游分区单独开一个常驻写入缓冲区（朴素 Hash 分桶）——以及它相比原生 Spark 自身的 `UnsafeShuffleWriter`（Spark 在分区数超过 `spark.shuffle.sort.bypassMergeThreshold=200` 时同样采用排序式写盘）优势在哪。

假设一条大表 Join 作业把 `spark.sql.shuffle.partitions` 设为了 **4000**，而每个 Task 分到的原生堆外内存预算大约只有 **1 GB**：

- **如果采用朴素每分区独立缓冲**：给 4000 个分区各维护 `256 KB` 常驻 Arrow 缓冲与压缩上下文，光空壳缓冲区底噪就高达 `1000 MB ≈ 1 GB`，被迫缩缓冲则压缩率雪崩；
- **对比原生 Spark `UnsafeShuffleWriter`**：虽然 Spark 也用排序数组避免了 4000 个独立缓冲，但它排的是行存 `UnsafeRow` 序列化后的字节指针，不仅每行都要先序列化、写出时压缩率低，还要消耗大量 JVM 堆/堆外页管理开销；
- **采用 Auron 的 `SortShuffleRepartitioner`**：
  1. 流入的 `RecordBatch` 以 `LazyBatchRef` 形态集中暂存在 `staging_batches` 里，**内存占用只与当前已攒数据量成正比，与 4000 个分区数无关**；
  2. 达到水位阈值时，一次性按目标分区号对行索引排序重排，按分区顺序依次复用**同一个**压缩缓冲区（`spark.auron.shuffle.compression.targetBufSize`，默认 `4 MB`）以列式高压缩比顺序写出；
  3. 写完即清空，内存瞬间归零，既解耦了高分区数下的内存底噪，又彻底免去了行序列化开销。

---

## 五、性能收益与适用边界

### 1. 典型生产收益表现

- **本地 Shuffle 场景**：在公开生产实践中，消除 `UnsafeRow` 行列互转与 Java 序列化、叠加列式压缩后，重 Shuffle 作业的端到端耗时通常可进一步获得显著下降（典型报告在 20%～35% 区间，视 Shuffle 占比而定）。
- **RSS（Celeborn / Uniffle）场景**：结合“Spill 即直推零本地盘写”和 `skipCompress = true`，大 Shuffle 作业不仅端到端耗时进一步优化，更核心的是大幅压低了因本地盘写满引发的作业失败与 `FetchFailed` 重算率，使计算集群得以摆脱大容量本地 NVMe SSD，平滑拥抱 Kubernetes 云原生弹性算力。

### 2. 适用边界与注意事项

- **极小数据的轻量 Shuffle**：如果 Shuffle 总量只有几十 MB、分区数不到几十个，本地盘操作系统的 Page Cache（Linux 内核页缓存，将热文件缓存在空闲内存中）已经极快，强行切远程 RSS 反而会引入一次跨机网络往返，此时本地原生 Shuffle 往往更快。
- **RSS 客户端与服务端版本强对齐**：Celeborn（0.5 vs 0.6）与 Uniffle 的网络协议和 `ShuffleClientImpl` 签名演进较快，编译和部署时必须使用与集群 RSS 服务端严格匹配的 `thirdparty/auron-celeborn-*` 或 `auron-uniffle` 适配包。
- **Shuffle 压缩算法选择**：Auron 原生 Shuffle 复用 `spark.io.compression.codec`（默认 `lz4`）与 `spark.io.compression.zstd.level`（默认 `1`）。CPU 充裕、网络或 RSS 磁盘带宽紧张的集群，可切换为 `zstd`（Level 1～3）换取更低的网络与存储成本；CPU 吃紧的集群保持 `lz4` 吞吐最高。

---

## 本章小结

- **本地原生 Shuffle**：`AuronShuffleManager` + `ShuffleWriterExec`（`Single` / `SortShuffleRepartitioner`）全程保持列式压缩 IPC 写出，100% 兼容 Spark `.data` / `.index` 协议；Reduce 端通过 `BlockObject` 三级拆包（`FileSegment` → `DirectByteBuffer` → `ReadableByteChannel`）由 Rust `IpcReaderExec` 零拷贝直读。
- **RSS 一等公民集成**：通过 `RssPartitionWriterBase` 极薄抽象无缝对接 Apache Celeborn（0.5/0.6）与 Apache Uniffle，实现 **Spill 即直推远程（本地盘 0 字节写）** 与 **`skipCompress = true` 消除二次压缩**，并可用 `rss.spill.memoryFraction` / `rss.spill.memorySize` 精确平滑推送突发流量。
- **高分区数防爆**：Sort-based 分区重排把缓冲内存与分区总数彻底解耦，4000 分区也能稳跑不 OOM。

网络与 Shuffle 的大动脉已经打通。接下来我们进入单机计算最凶险的深水区——**第 04 篇：超大表 Join、外部排序与两级内存溢写**，看看当 TB 级大表在内存中狭路相逢时，Auron 如何靠双水位 RSS 防线、“堆外 → JVM 堆内 → 本地磁盘”两级联动溢写，以及深度重写的 `AggExec` / `BroadcastJoinExec` / `SortMergeJoinExec` 扛住生产洪峰绝不 OOM。
