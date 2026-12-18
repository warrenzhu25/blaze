# Apache Auron 核心术语全景词典

本词典系统梳理了阅读本书与运维 **Apache Auron（Incubating）** 时高频出现的 **Spark 与查询优化、原生 Shuffle 与 RSS、Apache Arrow 与 DataFusion、Rust/JNI 与内存管理、以及多引擎抽象与生产运维**五大类核心术语。为兼顾桌面端与 Kindle 电子墨水屏阅读体验，全表采用紧凑 3 列布局，每个词条均包含中文名称、英文/源码标识、大白话解释、实战例子及对应章节。

---

## 一、Apache Spark 与查询优化

| 术语与源码标识 | 大白话解释与实战例子 | 章节 |
| :--- | :--- | :--- |
| **物理执行计划**<br>`SparkPlan` | Spark Catalyst 优化器生成的物理算子树，明确每一步的具体算法。例：`FileSourceScanExec -> FilterExec -> HashAggregateExec`。 | 第 01 篇 |
| **自适应查询执行**<br>AQE（Adaptive Query Execution） | 以 Shuffle 为界将查询切为多个 QueryStage，运行后按真实统计动态重规划（合并小分区、切 BHJ、拆倾斜）。Auron 强制开启 AQE 与 `forceApply`。 | 第 01 篇 |
| **列式转换规则**<br>`ColumnarRule`（`AuronColumnarOverrides`） | Spark 留给原生加速插件的扩展钩子，含 `preColumnarTransitions`（改树）与 `postColumnarTransitions`（发布诊断）。 | 第 01 篇 |
| **紧凑二进制行存**<br>`UnsafeRow` | Spark Tungsten 使用的行存格式（Null 位图 + 8 字节定长区 + 变长区）。例：100 列宽表只求和 1 列时，64B 缓存行利用率仅 12.5%。 | 第 00 篇 |
| **全阶段代码生成**<br>Whole-Stage Codegen | 原生 Spark 将连续算子拼成 Java 字节码经 JIT 编译执行的优化，但本质仍是逐行处理，难以自动触发 SIMD。 | 第 00 篇 |
| **树节点标签**<br>`TreeNodeTag[T]` | Catalyst 允许动态往 `SparkPlan` 节点挂载键值对元数据的机制。例：Auron 挂载 `auron.convertible`、`auron.never.convert.reason` 等 6 个标签。 | 第 01 篇 |
| **算子/表达式回退**<br>Fallback | 算子、类型或 UDF 暂不支持原生执行（或成本剪枝认定不划算）时留在 JVM 执行的兜底机制。例：Iceberg 含 `schema.name-mapping.default` 时回退。 | 第 01 篇 |
| **乒乓效应**<br>Ping-Pong Overhead | Native 与 JVM 算子高频交替导致反复“行转列 → 列转行”的负优化现象。例：`JVM -> NativeFilter -> JVM` 会被 `removeInefficientConverts` 剪枝。 | 第 01 篇 |
| **原位 UDF 回调**<br>`SparkUDFWrapperExpr` | 遇自定义 Java/Hive UDF 时不退回整个父算子，仅导出 UDF 依赖的少数输入列给 JVM 算完再导回 Rust，保住原生流水线不断链。 | 第 01 篇 |
| **融合代码生成回退**<br>`grouped_fused`（`Callback::Fused`） | 开启 `spark.auron.udf.fallback.evalMode=grouped_fused` 后，相邻多个回退表达式合并为单次 JNI 回调，JVM 侧生成代码直接读写 Arrow 向量并做 CSE。 | 第 01 / 06 篇 |
| **局部聚合跳过**<br>Partial Skipping | 两阶段聚合中，Map 端处理满 `minRows`（默认 5 万行）后若唯一 Key 占比 > `0.9`，直接跳过 Partial 哈希聚合透传给 Shuffle。 | 第 04 篇 |
| **混合分桶哈希连接**<br>Hybrid Join（`BucketRepartitioner`） | 构建端超限（默认 > 128 MB 或 > 1 亿行）时，自动将左右两边按 `hash(key) % 4096` 分桶溢写，按每组 ≤ 16 MB 逐组内存 Hash Join 防 OOM。 | 第 04 篇 |
| **阻塞型算子**<br>Pipeline Breaker | 必须把全部或大量输入数据囤积在内存中才能输出结果的算子，如 `HashJoin`、`HashAggregate`、`Sort`、`Window`。 | 第 04 篇 |

---

## 二、原生 Shuffle 与远程 Shuffle 服务（RSS）

| 术语与源码标识 | 大白话解释与实战例子 | 章节 |
| :--- | :--- | :--- |
| **洗牌重分布**<br>Shuffle | 分布式计算中按 Key 将上游 Map 数据跨机重分布到下游 Reduce 节点的过程。例：`2000 Map × 2000 Reduce` 产生 400 万个 Shuffle 块。 | 第 03 篇 |
| **远程 Shuffle 服务**<br>RSS（Remote Shuffle Service） | 将 Shuffle 中间数据剥离至独立远端 Shuffle Worker 集群顺序合并落盘与双副本容错。代表：**Apache Celeborn**、**Apache Uniffle**。 | 第 03 篇 |
| **索引式 Shuffle 协议**<br>`IndexShuffleBlockResolver` | Spark 本地 Shuffle 标准格式：一个 `.data` 数据文件配一个含 **`N + 1` 个 8 字节大端（Big-Endian）`Long` 累计偏移**的 `.index` 文件。Auron 先由 Rust 写小端 `.index.tmp`，再由 JVM 经 Spark `writeMetadataFileAndCommit` 重写为标准大端 `.index`。 | 第 03 篇 |
| **三级拆包数据块**<br>`BlockObject` | Reduce 端对 Shuffle 输入流的三级探测：优先透传本地 `FileSegment` 给 Rust 直读，其次 `DirectByteBuffer` 零拷贝读指针，最后 `ReadableByteChannel` 兜底。 | 第 03 篇 |
| **RSS 统一分区写出**<br>`RssPartitionWriterBase` | 解耦 Rust 内核与具体 RSS 客户端的抽象层，分别由 `CelebornPartitionWriter`（显式 `skipCompress=true`）和 `UnifflePartitionWriter` 实现。 | 第 03 篇 |
| **Spill 即直推远程**<br>`RssSortShuffleRepartitioner::spill` | RSS 模式下缓冲区满时不写本地盘，直接将压缩分区块推给远端 RSS Worker 并清零本地内存，计算节点本地盘 0 字节写入。 | 第 03 篇 |
| **Worker 推送反压**<br>Push Pause | 单次向 Celeborn Worker 倾泻过大突发流量导致 Worker 缓冲打满暂停接收。例：配 `spark.auron.rss.spill.memorySize=67108864`（64 MB）平滑流量。 | 第 03 / 06 篇 |

---

## 三、Apache Arrow 与 DataFusion

| 术语与源码标识 | 大白话解释与实战例子 | 章节 |
| :--- | :--- | :--- |
| **Arrow 列式批次**<br>`RecordBatch` | Arrow 核心内存单元，由 `Schema` 和一组等长列数组组成，同列连续平铺存放。Auron 默认 `10000` 行、`8 MB` 软上限。 | 第 00 / 02 篇 |
| **Arrow C 数据接口**<br>Arrow FFI（`FFI_ArrowSchema` / `FFI_ArrowArray`） | 跨语言零拷贝内存交换标准：只传极小 C 结构体指针与 `release` 回调。Java 侧导入后所有权移交 `VectorSchemaRoot`，关闭 root 时触发 `release` 释放 Rust 内存。 | 第 02 篇 |
| **Arrow 进程间通信格式**<br>Arrow IPC | Arrow 二进制列式序列化格式。Auron 在 Shuffle 中使用自有紧凑压缩 IPC 帧（LZ4/Zstd），同列相邻排布通常比行存获得更高压缩比。 | 第 03 篇 |
| **单指令多数据流**<br>SIMD（AVX2 / AVX-512 / NEON） | CPU 硬件并行指令集，单条指令同时计算多个同类型数值。例：1 条 AVX-512 指令同时累加 8 个 64 位 `Double`。 | 第 00 篇 |
| **物理算子抽象**<br>`ExecutionPlan` | DataFusion 物理算子核心 Trait，接收并产出异步 `RecordBatch` 流。Auron 自研的 `AggExec`、`BroadcastJoinExec`、`SortMergeJoinExec` 均实现此 Trait。 | 第 04 篇 |
| **延迟物化批次**<br>`LazyBatch` / `LazyBatchRef` | 延迟展开列数据的优化结构，在 Shuffle 暂存与宽表 Join 投影下推（`JoinProjection`）时跳过冗余列拷贝。 | 第 04 篇 |
| **批合并器**<br>`BatchCoalescer` | 将高过滤率或零碎 Shuffle 产出的多个小批次合并成接近目标 `batchSize` 或 `8 MB` 的标准大批次，摊薄下游算子调度开销。 | 第 02 / 03 篇 |
| **32 位字符串偏移上限**<br>Arrow `Utf8` Offset Overflow | 标准 `StringArray` 用 `Int32` 存偏移，单批单列上限 2 GiB。当单列平均单值 ≳ 200 KB（约 215 KB）时 10000 行即可溢出；调小 `spark.auron.orc.batchSize=1024` 可化解。 | 第 02 / 06 篇 |

---

## 四、Rust、JNI 桥接与统一内存管理

| 术语与源码标识 | 大白话解释与实战例子 | 章节 |
| :--- | :--- | :--- |
| **Java 原生接口**<br>JNI（`JniBridge`） | JVM 与 Rust 动态库（`libauron.so`）双向互调通道。Auron 核心原生方法共 4 个：`callNative`、`nextBatch`、`finalizeNative` 与 `onExit`。 | 第 02 / 05 篇 |
| **局部与全局引用**<br>JNI `LocalRef` / `GlobalRef` | Tokio 线程永久挂载且永不返回 Java 栈帧，未释放的 `LocalRef` 会无界泄漏；Auron 用 Rust RAII `LocalRef<'a>` 在 `Drop` 中自动释放，`GlobalRef` 用于跨线程长期回调。 | 第 02 篇 |
| **Panic 防火墙**<br>`handle_unwinded_scope`（`catch_unwind`） | 在 JNI 边界拦截可展开的 Rust `panic!`（旧版 Rust 跨 FFI 为 UB，Rust 1.81+ 直接 abort 进程），转为 Java `RuntimeException` 交给 Spark 重试 Task。 | 第 02 篇 |
| **Tokio 异步运行时**<br>`NativeExecutionRuntime` | Auron 为每个 Task 创建独立 Tokio Runtime（默认 `1` 线程/CPU 核），通过 `on_thread_start` 透传 Spark `TaskContext` 与 `ClassLoader`。 | 第 02 篇 |
| **单槽同步背压通道**<br>`std::sync::mpsc::sync_channel(1)` | 连接 Tokio 后台生产者与 JVM 同步拉取线程的有界通道：通道内至多 1 个排队批次 + 1 个阻塞在 `send` 中的批次（含 JVM 消费中批次，峰值在途最多 3 批）。 | 第 02 篇 |
| **常驻物理内存集**<br>VMRSS / RSS（Resident Set Size） | 操作系统视角下进程真实占用的物理内存（区别于远程 Shuffle 缩写 RSS）。Auron 读 `procfs` VMRSS 对标 `spark.auron.process.vmrss.memoryFraction`（0.9）兜底防 OOM。 | 第 04 / 06 篇 |
| **双水位溢写协调器**<br>`RuntimeSpillCoordinator`（L1 / L2） | 内存放血调度器（默认 `L1=0.8`、`L2=0.9`、最大并发 `2`）：低于 L1 不溢写；L1～L2 仅挑最大大户溢写；高于 L2 限量并发并异步挂起超额任务。 | 第 04 篇 |
| **两级联动溢写**<br>`OnHeapSpill` → `FileSpill` | 两次溢写跃迁、三层存储（堆外计算层 → 一级目标 JVM 堆内执行内存 → 二级目标本地磁盘），兼顾内存级溢写速度与 Spark `TaskMemoryManager` 全局风控。 | 第 04 篇 |
| **堆外直接缓冲区**<br>`DirectByteBuffer` | JVM 堆外直接内存缓冲区，供 `RssWriter` 零拷贝视图与 Netty 使用；因其消耗容器堆外空间，被 Auron 计入逻辑内存水位分子。 | 第 03 / 04 篇 |

---

## 五、多引擎抽象与生产诊断

| 术语与源码标识 | 大白话解释与实战例子 | 章节 |
| :--- | :--- | :--- |
| **服务提供者接口**<br>SPI（`java.util.ServiceLoader`） | Java 插件发现机制。Auron 用 `AuronAdaptorProvider` 解耦 Spark/Flink（取首个发现的 Provider），用 `AuronConvertProvider` 解耦 Iceberg/Hudi/Paimon。 | 第 01 / 05 篇 |
| **引擎无关适配器**<br>`AuronAdaptor`（`auron-core`） | 连接引擎无关核心层与宿主引擎的总插座，定义 8 个核心契约方法（含 get/set 线程上下文），由 `SparkAuronAdaptor` 与 `FlinkAuronAdaptor` 分别实现。 | 第 05 篇 |
| **Flink 算子链融合**<br>`AuronOperatorFusionProcessor` | 在 Flink `AuronStreamPlanner` 中安装的图级处理器，将连续可加速的 `ExecNode` 融合为标准 `auron.proto` 物理计划交由同一份 `libauron` 执行。 | 第 05 篇 |
| **转换诊断快照**<br>Conversion Snapshot（Spark UI `/auron/`） | 每次计划转换后捕获的诊断记录（含 `Native`/`Fallback`/`Other Spark`/`Wrapper` 状态与 `auron.never.convert.reason`），单条 SQL 最多保留 20 个去重快照。 | 第 01 / 06 篇 |
| **容器内存击杀**<br>K8s `OOMKilled` (137) / YARN `-104` (`143`) | 进程物理内存超限时被集群终止：K8s/严格 cgroup 表现为 `OOMKilled` / Exit `137`；YARN 默认 NodeManager 监控表现为 `-104`/`143` + `beyond physical memory limits`。 | 第 06 篇 |
