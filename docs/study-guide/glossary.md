# Apache Auron 核心术语大白话词典

本术语表整理了阅读 Apache Auron 源码与本系列博客时高频出现的 **Spark 分布式计算、RSS 远程 Shuffle、Apache Arrow / FFI、Apache DataFusion、以及 Rust / JNI 系统编程**核心术语，力求用最通俗的语言讲清本质。

---

## 一、Apache Spark 与查询优化相关

| 术语 | 英文全称 / 源码标识 | 大白话解释 |
| :--- | :--- | :--- |
| **SparkPlan** | Spark Physical Plan | Spark Catalyst 优化器生成的物理执行计划树，每个节点对应一个具体算子（如 `FileSourceScanExec`、`FilterExec`、`HashAggregateExec`）。Auron 通过 `AuronColumnarOverrides` 拦截并改写这棵树。 |
| **AQE** | Adaptive Query Execution | Spark 的自适应查询执行机制。在每个 Shuffle Stage 结束后，根据真实统计信息动态重优化剩余计划（如合并小分区、将 SMJ 转为 BHJ）。Auron 强制开启 AQE 以便每个 Stage 动态决策转换策略。 |
| **ColumnarRule** | `org.apache.spark.sql.execution.ColumnarRule` | Spark 专门为列式/原生加速器预留的扩展点，包含 `preColumnarTransitions`（转换前）和 `postColumnarTransitions`（转换后）两个钩子。 |
| **UnsafeRow** | `org.apache.spark.sql.catalyst.expressions.UnsafeRow` | Spark Tungsten 引擎使用的紧凑二进制**行存**格式，把一行所有列连续排布在字节数组或堆外内存中，减少 Java 对象头开销，但天然不利于 SIMD 列式向量化。 |
| **TreeNodeTag** | Catalyst `TreeNodeTag[T]` | Spark 允许在不改动 `SparkPlan` 类定义的情况下，往树节点上动态挂载键值对标签的机制。Auron 用它挂载 `auron.convertible`、`auron.never.convert.reason` 等策略与诊断信息。 |
| **TaskMemoryManager** | Spark `TaskMemoryManager` | Spark 管理单个 Task 内存配额的核心组件。当任务内存不足时，它会回调注册的 `MemoryConsumer.spill()` 要求释放内存。Auron 的 `SparkOnHeapSpillManager` 继承自 `MemoryConsumer` 从而与 Spark 联动。 |
| **Whole-Stage Codegen** | 全阶段代码生成 | 原生 Spark 把连续多个算子拼成一段 Java 代码编译执行的优化。开启 Auron 后，被替换为 Native 算子的子树不再走 JVM Codegen，而是直接在 Rust 向量化引擎中运行。 |
| **Fallback（回退）** | 算子/表达式回退 | 当某个算子、数据类型或 UDF 暂不支持原生执行时，自动退回 JVM 原生 Spark 执行的兜底机制，保证查询“宁可慢一点，绝不报错算错”。 |
| **Partial Skipping** | 局部聚合跳过 | 两阶段聚合（Partial -> Shuffle -> Final）中的优化：如果 Partial 阶段发现分组 Key 基数极高（几乎去重不了），直接跳过哈希聚合把数据透传给 Shuffle，省下无效的哈希表 CPU 和内存开销。 |
| **Hybrid Join** | 混合分桶 Hash Join | Auron 在 `BroadcastJoinExec` / `ShuffledHashJoin` 中实现的高级防 OOM 机制：当构建端（Build Side）数据量超出内存限制时，自动将左右两边按 Hash 切成多个桶（`BucketRepartitioner`）溢写并逐桶完成 Join。 |

---

## 二、Native Shuffle 与 RSS（远程 Shuffle 服务）相关

| 术语 | 英文全称 / 源码标识 | 大白话解释 |
| :--- | :--- | :--- |
| **Shuffle** | 数据重分区洗牌 | 分布式计算中按 Key 把 Map 端数据重新分组路由到各个 Reduce 端的过程，是宽依赖算子（Join、GroupBy、OrderBy）的性能瓶颈。 |
| **RSS** | Remote Shuffle Service | 远程 Shuffle 服务。把 Shuffle 中间数据从计算节点的本地磁盘剥离出去，推送到独立的远端 Shuffle 集群存储和合并，解决存算分离、本地盘打满和弹性缩容丢数据问题。 |
| **Apache Celeborn** | 原名 EMR RSS | 主流开源 RSS 引擎，采用 Push-based 架构，Map 端主动把分区数据推送给 Celeborn Worker 聚合。Auron 在 `thirdparty/auron-celeborn-0.5` 和 `0.6` 中原生集成，且显式设置 `skipCompress = true` 避免二次压缩。 |
| **Apache Uniffle** | 原名 Firestorm | 另一主流开源 RSS 引擎。Auron 在 `thirdparty/auron-uniffle` 中通过统一的 `RssPartitionWriterBase` 接口实现无缝对接。 |
| **BlockObject** | `AuronBlockStoreShuffleReaderBase.BlockObject` | Auron 在 Reduce 端对 Spark Shuffle 输入流的三级拆包抽象：优先透传本地 `FileSegment`（文件路径 + 偏移 + 长度）给 Rust 直接读盘，其次透传 `DirectByteBuffer`，最后兜底 `ReadableByteChannel`。 |
| **IndexShuffleBlockResolver** | Spark 索引式 Shuffle 块解析器 | Spark 本地 Shuffle 的标准落盘协议：每个 Map Task 写出一个合并的 `.data` 数据文件和一个记录各 Reduce 分区偏移量的 `.index` 索引文件。Auron 本地原生 Shuffle 完全兼容此协议。 |
| **Spill（溢写）** | 内存溢写 | 当算子内存超过水位阈值时，把内存中的中间数据（哈希表、排序缓冲区、Shuffle 缓冲区）压缩写出到更低一级存储的过程。Auron 独创“Native 堆外 -> JVM 堆内 -> 本地磁盘”两级溢写。 |
| **Watermark L1 / L2** | 双水位线阈值 | Auron `RuntimeSpillCoordinator` 的内存调度参数（默认 `L1 = 0.8`、`L2 = 0.9`）：低于 L1 不溢写；L1～L2 之间只挑最大内存大户溢写；高于 L2 允许有限并发溢写并对超额任务异步限流等待。 |

---

## 三、Apache Arrow 与 DataFusion 相关

| 术语 | 英文全称 / 源码标识 | 大白话解释 |
| :--- | :--- | :--- |
| **Arrow RecordBatch** | `arrow::record_batch::RecordBatch` | Apache Arrow 的核心内存数据单元，本质上是“一组等长的列数组（`ArrayRef`）+ 一个 `Schema`”。所有列按连续内存块存放，对 CPU 缓存和 SIMD 指令极度友好。 |
| **Arrow C Data Interface / FFI** | Foreign Function Interface (`FFI_ArrowArray` / `FFI_ArrowSchema`) | Arrow 定义的跨语言零拷贝内存交换标准。只传递包含数据指针和释放回调的极小 C 结构体地址，让 Java 和 Rust 直接共享同一块堆外列存内存，无需序列化或拷贝。 |
| **Arrow IPC** | Inter-Process Communication | Arrow 的二进制列式序列化格式。Auron 在 Shuffle 和 Broadcast 中使用紧凑压缩的 Arrow IPC 流（配合 LZ4 或 Zstd 压缩），读写吞吐远高于行存序列化。 |
| **SIMD** | Single Instruction, Multiple Data | 单指令多数据。现代 CPU 的硬件指令集（如 AVX2 / AVX-512 / NEON），一条 CPU 指令可以同时对 4 个、8 个甚至 16 个数字做加法或比较，是列式向量化引擎提速的关键原因之一。 |
| **ExecutionPlan** | `datafusion::physical_plan::ExecutionPlan` | Apache DataFusion 的物理算子核心 Trait。每个算子接收子算子的 `RecordBatch` 异步流，经计算后产出新的 `SendableRecordBatchStream`。Auron 的所有定制算子均实现此 Trait。 |
| **LazyBatch** | `datafusion-ext-plans` 延迟物化批次 | Auron 引入的列裁剪与延迟物化优化结构，在不需要立即展开全部列时保留索引视图，减少宽表场景下不必要的内存拷贝。 |
| **BatchCoalescer** | 批合并器 | 将上游产出的多个零碎小 `RecordBatch` 合并成接近目标 `batch_size`（如 10000 行）的标准大批次，摊薄下游算子的调度与虚拟调用开销。 |

---

## 四、Rust、异步运行时与 JNI 系统编程相关

| 术语 | 英文全称 / 源码标识 | 大白话解释 |
| :--- | :--- | :--- |
| **JNI** | Java Native Interface | Java 调用本地 C/C++/Rust 动态库（以及本地代码反向回调 Java 方法）的标准接口。Auron 编译出 `libauron.so` / `libauron.dylib` 由 JVM 通过 `System.load` 加载。 |
| **JNI LocalRef / GlobalRef** | 局部引用 / 全局引用 | JNI 里的两种 Java 对象引用：`LocalRef` 仅在当前原生函数调用栈帧内有效且数量受限，用完必须释放（Auron 用 Rust RAII `Drop` 自动释放）；`GlobalRef` 可跨线程、跨调用长期存活（用于 Tokio 后台线程回调 Java）。 |
| **DirectByteBuffer** | `java.nio.ByteBuffer`（堆外直接缓冲区） | 分配在 JVM 堆外内存的缓冲区，Rust 可以直接通过裸指针零拷贝读写其内容，常用于 `RssWriter` 和 Shuffle 读取。 |
| **Tokio Runtime** | Rust 异步运行时 | Rust 生态最主流的异步任务调度器与多线程执行器。Auron 为每个 Task 创建独立的 Tokio Runtime 来驱动 DataFusion 的 `async Stream`。 |
| **sync_channel(1)** | `std::sync::mpsc::sync_channel(1)` | 容量为 1 的有界同步通道。Auron 用它连接 Tokio 后台生产者与 JVM 同步拉取线程，既让读写并行流水化，又自动实现背压控制（消费端不拉，生产端就停）。 |
| **catch_unwind** | `std::panic::catch_unwind` | Rust 捕获线程内 `panic`（类似异常）的标准库函数。在 JNI 边界必须用它拦截所有 Rust panic 并转成 Java `RuntimeException`，否则 panic 跨 FFI 栈展开会直接导致整个 JVM 进程崩溃。 |
| **SPI / ServiceLoader** | Service Provider Interface (`java.util.ServiceLoader`) | Java 原生的插件发现机制：通过 JAR 包内 `META-INF/services/` 下的配置文件自动加载实现类。Auron 用它解耦多引擎适配（`AuronAdaptorProvider`）与多湖仓格式（`AuronConvertProvider`）。 |
| **RSS（内存指标）** | Resident Set Size（常驻内存集） | 操作系统视角下进程当前实际占用的物理内存大小（注意与远程 Shuffle 缩写 RSS 区分上下文）。Auron 通过 `procfs` 读取进程 RSS 作为内存防 OOM 的最后一道物理水位线。 |
