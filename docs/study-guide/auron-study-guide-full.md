# Apache Auron 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [auron-study-guide-zh-CN.epub](auron-study-guide-zh-CN.epub)。

## 目录

- [Apache Auron 原理与核心源码深度导读](#part-0)
- [01. 整体架构与原生执行模型](#part-1)
- [02. Spark 物理计划转换、优雅回退与多引擎抽象](#part-2)
- [03. JNI 桥接、Arrow FFI 零拷贝与双水位内存管理](#part-3)
- [04. 自定义 DataFusion 算子与 Spark SQL 语义兼容](#part-4)
- [05. 原生列式 Shuffle、RSS（Celeborn / Uniffle）与外部溢写设计](#part-5)
- [06. Apache Auron vs Apache DataFusion Comet 深度对比与架构启示](#part-6)
- [Apache Auron 核心术语大白话词典](#part-7)

---

<a id="part-0"></a>

## Apache Auron 原理与核心源码深度导读

> **源码基准**：Apache Auron `10.0.0-SNAPSHOT`（commit `883ecdc`，Rust 2024 Edition，基于定制分支 DataFusion `v55.2.0-auron` 与 Apache Arrow `v59.2.0-auron`）。
> 本文档所有架构剖析、文件路径、行号与代码片段均直接取材于本地克隆仓库，力求做到“大白话讲透原理 + 源码级精准定位”。

---

## 为什么值得精读 Apache Auron？

如果你用过 Apache Spark 跑大规模数仓 ETL 或即席查询，大概率体会过 JVM 的“双刃剑”：Spark 的分布式调度、Shuffle 容错、AQE（自适应查询执行）和丰富生态无可替代，但在单机算子执行层面，**JVM 垃圾回收（GC）停顿、逐行处理的 `UnsafeRow` 内存布局、以及缺乏充分 SIMD 向量化**，常常成为 CPU 和内存成本的头号瓶颈。

**Apache Auron**（前身为业界广为人知的 **Blaze**）正是为了解决这个问题而生的**原生向量化执行加速引擎**。它的核心思路非常务实：**保留上层分布式引擎（Spark / Flink）的 SQL 解析、Catalyst 优化与分布式任务调度，把真正吃 CPU 和内存的物理算子执行阶段，下沉到由 Rust + Apache Arrow + Apache DataFusion 构建的原生向量化引擎中运行**。

与单纯做“研究型原型”不同，Auron 是从超大规模生产集群打磨出来的工程系统，它的源码里藏着大量教科书里见不到的实战设计：

- **两级联动溢写（Two-Tier Spilling）**：Native 堆外内存快满时，先压缩溢写到 JVM 堆内执行内存，堆内也紧张时再由 Spark `TaskMemoryManager` 触发落盘，兼顾速度与防 OOM。
- **不打断流水线的原位 UDF 兜底**：遇到自定义 Java/Hive UDF 时，不必把整棵算子树退回 JVM，而是通过 `SparkUDFWrapperExpr` 原位回调 JVM（甚至支持 `grouped_fused` 融合代码生成）。
- **深度定制的 Spark 兼容算子与混合 Join**：针对 Spark 语义和超大宽表场景重写了核心 `ExecutionPlan`，连 BroadcastHashJoin 都能在构建端过大时自动退化为分桶 Hybrid Join，避免 OOM。
- **一等公民级别的 RSS（远程 Shuffle）与多引擎抽象**：原生内置 Apache Celeborn、Apache Uniffle 适配，并通过 `auron-core` 的 `AuronAdaptor` SPI 抽象，将同一套 Rust 执行内核复用到 **Apache Spark** 与 **Apache Flink**。

---

## 阅读路线图

本系列共 6 篇深度文章 + 1 份核心术语表，建议按顺序阅读，也可以按需直奔感兴趣的技术专题：

| 章节 | 文件 | 核心主题 | 适合解决的问题 |
| :--- | :--- | :--- | :--- |
| 第 01 篇 | [01-architecture-and-native-execution-model.md](01-architecture-and-native-execution-model.md) | 整体架构与原生执行模型 | Scala/Java 扩展、Protobuf 计划、JNI 桥接和 Tokio 异步流如何串联？ |
| 第 02 篇 | [02-spark-plan-conversion-and-fallback.md](02-spark-plan-conversion-and-fallback.md) | 计划转换、回退与多引擎抽象 | Spark 物理计划怎么变成 `NativeBase`？不支持的算子如何无缝桥接？ |
| 第 03 篇 | [03-jni-bridge-arrow-ffi-and-memory-manager.md](03-jni-bridge-arrow-ffi-and-memory-manager.md) | JNI 桥接、Arrow FFI 与内存管理 | 跨语言零拷贝怎么做？`MemManager` 如何与 Spark 协同控内存？ |
| 第 04 篇 | [04-custom-datafusion-operators-and-spark-compat.md](04-custom-datafusion-operators-and-spark-compat.md) | 自定义 DataFusion 算子与 Spark 兼容 | Auron 为何重写 HashJoin、SMJ、AggExec？如何对齐 Spark 表达式语义？ |
| 第 05 篇 | [05-native-shuffle-rss-celeborn-and-spilling.md](05-native-shuffle-rss-celeborn-and-spilling.md) | 原生列式 Shuffle、RSS 与磁盘溢写 | 原生 Shuffle 文件格式、Celeborn/Uniffle 集成与两级溢写怎么实现？ |
| 第 06 篇 | [06-auron-vs-comet-deep-comparison-and-lessons.md](06-auron-vs-comet-deep-comparison-and-lessons.md) | Auron vs DataFusion Comet 深度对比 | 同样基于 Rust + DataFusion，Auron 和 Comet 的架构取舍有何不同？ |
| 术语表 | [glossary.md](glossary.md) | 核心术语大白话词典 | 遇到 Arrow FFI、RSS、AQE、Spill、JNI GlobalRef 等概念随时查阅 |

---

## 仓库目录全景地图

Auron 采用 **Maven（JVM 侧 Scala/Java）+ Cargo Workspace（Native 侧 Rust）** 混合构建，模块边界清晰，按“引擎无关抽象 -> 引擎扩展 -> 第三方生态 -> 原生引擎”四层组织：

| 分层 | 目录路径 | 语言 | 核心职责 |
| :--- | :--- | :--- | :--- |
| **引擎无关核心层** | `auron-core/` | Java | 定义多引擎 SPI `AuronAdaptor`、JNI 入口 `JniBridge`、`AuronCallNativeWrapper`、`OnHeapSpillManager` 接口与统一配置 `AuronConfiguration` |
| **Spark 扩展层** | `spark-extension/`、`spark-extension-shims-spark/`、`auron-spark-ui/` | Scala / Java | 注册 `AuronSparkSessionExtension`、执行计划转换与回退策略、各版本 Spark Shim 适配、`SparkOnHeapSpillManager`、Spark UI 诊断页 |
| **Flink 扩展层** | `auron-flink-extension/` | Java | 通过 `AuronStreamPlanner` 与 `AuronOperatorFusionProcessor` 将 Flink `ExecNodeGraph` 融合并下沉到 Auron 原生内核 |
| **第三方生态适配** | `thirdparty/` | Scala / Java | RSS 适配（`auron-celeborn-0.5`、`auron-celeborn-0.6`、`auron-uniffle`）与湖仓表扫描（`auron-iceberg`、`auron-hudi`、`auron-paimon`） |
| **原生运行时入口** | `native-engine/auron/` | Rust | 导出 JNI C 符号（`callNative`、`nextBatch`、`finalizeNative`）、管理 `NativeExecutionRuntime`、Tokio 线程池与 panic 捕获 |
| **JNI 宏与绑定层** | `native-engine/auron-jni-bridge/` | Rust | 缓存 Java 类/方法 ID（`JavaClasses`）、封装 `jni_call!` 等安全宏、管理线程绑定 `JNIEnv` 与异常转换 |
| **内存与溢写层** | `native-engine/auron-memmgr/` | Rust | `MemManager`、`MemConsumer`、双水位线 `RuntimeSpillCoordinator`、以及 `OnHeapSpill` / `FileSpill` 两级溢写抽象 |
| **计划反序列化层** | `native-engine/auron-planner/` | Rust | 维护 `proto/auron.proto` 定义，通过 `PhysicalPlanner` 将 Protobuf 物理计划树解码为 DataFusion `ExecutionPlan` |
| **定制算子与函数层** | `native-engine/datafusion-ext-plans/`、`datafusion-ext-exprs/`、`datafusion-ext-functions/`、`datafusion-ext-commons/` | Rust | 实现全套 Spark/Flink 兼容物理算子、表达式（含 UDF 回调）、标量函数、压缩 IPC 编解码与公共算法工具 |
| **定制上游依赖** | `dev/vendors/packages/` | Rust | 通过根目录 `Cargo.toml` 的 `[patch.crates-io]` 引入的定制版 `datafusion`、`arrow-rs`、`orc-rust`、`serde_json`、`sonic-rs` |

---

## 横向坐标系：Auron vs DataFusion Comet vs Apache Gluten

在 Spark 原生向量化加速赛道上，目前最受关注的三个 Apache 项目分别是 **Apache Auron**、**Apache DataFusion Comet** 和 **Apache Gluten**。开始读源码前，先用一张表把三者的定位差异理清楚：

| 对比维度 | Apache Auron（原 Blaze） | Apache DataFusion Comet | Apache Gluten |
| :--- | :--- | :--- | :--- |
| **底层原生内核** | Rust + 定制版 Apache DataFusion + 自研扩展算子 | Rust + 上游 Apache DataFusion | C++（主要对接 Meta Velox，也支持 ClickHouse 后端） |
| **核心设计哲学** | **生产实用主义**：基于 DataFusion 底座，大规模自研 Spark 兼容算子与两级溢写 | **上游优先主义**：尽量复用并反哺上游 DataFusion 算子与 `datafusion-spark` | **多后端桥接**：通过 Substrait 计划协议对接 Velox / ClickHouse 等 C++ 引擎 |
| **内存与溢写策略** | 自研 `MemManager` + 双水位线协调器 + **堆外 -> JVM 堆内 -> 磁盘**两级溢写 | 实现 DataFusion `MemoryPool`，对接 Spark `TaskMemoryManager`，直接溢写磁盘 | 依赖 Spark 堆外内存（Off-Heap）配额与 Velox 内存 arbitrator 协同落盘 |
| **UDF 兼容机制** | 支持**原位回调 JVM**（`SparkUDFWrapperExpr`），可选 `grouped_fused` 代码生成 | 不支持的表达式通常导致整个算子回退到 JVM Spark | 多数 Java UDF 需回退 JVM，或通过特定扩展机制桥接 |
| **RSS 远程 Shuffle** | 原生深度集成 **Celeborn (0.5/0.6)** 与 **Uniffle** | 逐步支持 RSS，以 Spark 本地/原生 Shuffle 为主 | 支持 Celeborn / Uniffle 等主流 RSS |
| **多引擎支持** | 通过 `auron-core` SPI 支持 **Spark + Flink** | 专注 **Apache Spark** | 专注 **Apache Spark** |

**一句话记住 Auron 的独特气质**：相比 C++ 路线的 Gluten，它拥有 Rust 的内存安全与 DataFusion 生态的敏捷开发体验；相比紧贴上游的 Comet，它更像一位“身经百战的工程派”，为了解决真实生产集群中的大 Shuffle、OOM、数据倾斜和复杂 UDF，果断在算子层、内存层和 RSS 层做了大量深度自研。

接下来，我们进入第一篇：[01-architecture-and-native-execution-model.md](01-architecture-and-native-execution-model.md)，顺着一条 Spark 查询的真实调用链，看看数据是如何从 JVM 穿过 Protobuf 和 JNI，进入 Rust 的 Tokio 异步向量化流水线的。


---

<a id="part-1"></a>

## 01. 整体架构与原生执行模型

## 先用大白话理解：Auron 到底是怎么给 Spark 加速的？

如果把 Apache Spark 比作一家大型物流公司，那么 **Driver** 是总调度中心，**Executor** 是各地的货站，而真正搬砖干活的是每个 Task 里的**算子流水线（Filter、Project、Join、Aggregate、Shuffle 等）**。

在原生 Spark 里，虽然有 Whole-Stage Codegen 把多个算子拼成一段 Java 代码来跑，但它依然逃不开三个物理限制：
1. **数据按行存放（`UnsafeRow`）**：哪怕只算一列求和，CPU 也要跳过同一行里其他几十列无关字节，CPU 缓存命中率低，也用不上现代 CPU 的 SIMD（单指令多数据）向量指令。
2. **JVM 内存与 GC 开销**：大量对象分配和老年代回收会导致长尾延迟，内存估算不够精准时还容易触发 OOM。
3. **Shuffle 序列化成本高**：行存序列化加上 Java 压缩流，往往占掉整个作业 30%～50% 的 CPU 时间。

**Apache Auron 的解法很直接**：不推翻 Spark 的调度、容错和 SQL 优化器，而是在 Spark 生成物理执行计划（`SparkPlan`）之后，**偷偷插一脚**，把能加速的连续算子子树替换成 Auron 的 `NativeSupports` 节点。

到了真正执行（Executor 跑 Task）时，Auron 会走完这样一条清晰的“跨界流水线”：

1. **计划序列化（Scala -> Protobuf）**：每个 Native 算子在 `doExecuteNative()` 中返回一个 `NativeRDD`，把整棵原生算子子树编码成一个 Protobuf 消息 `PhysicalPlanNode`，再打包上 `stageId / partitionId / taskId` 组成 `TaskDefinition` 字节数组。
2. **启动原生运行时（JVM -> JNI -> Rust）**：`NativeHelper.executeNativePlan()` 创建 `AuronCallNativeWrapper`，调用 `JniBridge.callNative(...)` 进入 Rust 的 `native-engine/auron`。
3. **计划重建与异步执行（Rust + Tokio + DataFusion）**：Rust 端用 `PhysicalPlanner` 把 Protobuf 反序列化成 DataFusion 的 `ExecutionPlan` 算子树，在独立的 Tokio 多线程运行时里异步拉取 Arrow `RecordBatch`，并通过容量为 1 的同步通道（`sync_channel(1)`）做背压缓冲。
4. **逐批零拷贝拉回（Rust -> Arrow FFI -> JVM）**：JVM 侧每次调用 `loadNextBatch()` -> `JniBridge.nextBatch(ptr)`，Rust 从通道取出一个 `RecordBatch`，封装成 Arrow C Data Interface（`FFI_ArrowArray`）指针回调给 Java 的 `importBatch(ffiArrayPtr)`，零拷贝转成 `VectorSchemaRoot` 交给上游（或转为 Spark `UnsafeRow`）。

```text
[Spark Driver]
  SQL -> Catalyst LogicalPlan -> SparkPlan
      -> AuronColumnarOverrides (preColumnarTransitions)
      -> 替换成 Native*Exec 算子树 (混排不支持的 JVM 算子 + ConvertToNative 桥接)

[Spark Executor - 单个 Task]
  NativeRDD.compute()
      │
      ▼ 1. 构造 TaskDefinition (Protobuf 字节流)
  AuronCallNativeWrapper (Java / auron-core)
      │
      ▼ 2. JniBridge.callNative() / nextBatch() / finalizeNative()
  native-engine/auron (Rust JNI 入口 + panic 防火墙)
      │
      ├─► PhysicalPlanner (auron-planner): Protobuf -> ExecutionPlan 树
      ├─► Tokio Runtime (异步生产者): stream.next() 驱动 DataFusion 向量化算子
      │        └─► sync_channel(1) 背压缓冲
      └─► Arrow C Data Interface (FFI_ArrowSchema / FFI_ArrowArray)
               └─► 回调 Java importSchema() / importBatch() 零拷贝交回结果
```

---

## 核心源码导读

### 1. Protobuf 物理计划契约：`auron.proto`

JVM 侧（Scala/Java）和 Native 侧（Rust）用两门语言写，它们之间如何无歧义地传递一棵复杂的查询计划树？答案是 **Protobuf**。

打开 `native-engine/auron-planner/proto/auron.proto`（由 `auron-planner/build.rs` 在编译期用 `prost` 生成 Rust 代码，同时 Maven 编译期生成 Java 类 `org.apache.auron.protobuf.*`），可以看到 `PhysicalPlanNode` 用 `oneof` 枚举了 Auron 支持的全部 27 种原生算子，包括 Spark 算子、RSS Shuffle 以及 Flink 的 Kafka 扫描算子：

```protobuf
// native-engine/auron-planner/proto/auron.proto:27-57
message PhysicalPlanNode {
  oneof PhysicalPlanType {
    DebugExecNode debug = 1;
    ShuffleWriterExecNode shuffle_writer = 2;       // 本地原生 Shuffle 写出
    IpcReaderExecNode ipc_reader = 3;               // 读取 Shuffle/Broadcast 压缩 IPC 流
    IpcWriterExecNode ipc_writer = 4;
    ParquetScanExecNode parquet_scan = 5;           // 原生 Parquet 扫描
    ProjectionExecNode projection = 6;
    SortExecNode sort = 7;
    FilterExecNode filter = 8;
    UnionExecNode union = 9;
    SortMergeJoinExecNode sort_merge_join = 10;
    HashJoinExecNode hash_join = 11;
    BroadcastJoinBuildHashMapExecNode broadcast_join_build_hash_map = 12; // 广播端预建 HashMap
    BroadcastJoinExecNode broadcast_join = 13;
    RenameColumnsExecNode rename_columns = 14;
    EmptyPartitionsExecNode empty_partitions = 15;
    AggExecNode agg = 16;                           // 聚合（Hash / Sort / Partial Skipping）
    LimitExecNode limit = 17;
    FFIReaderExecNode ffi_reader = 18;              // 从 JVM 经 Arrow FFI 读入数据
    CoalesceBatchesExecNode coalesce_batches = 19;
    ExpandExecNode expand = 20;
    RssShuffleWriterExecNode rss_shuffle_writer= 21;// 远程 Shuffle (Celeborn/Uniffle) 写出
    WindowExecNode window = 22;
    GenerateExecNode generate = 23;
    ParquetSinkExecNode parquet_sink = 24;
    OrcScanExecNode orc_scan = 25;                  // 原生 ORC 扫描
    KafkaScanExecNode kafka_scan = 26;              // Flink Kafka 扫描
    OrcSinkExecNode orc_sink = 27;
  }
}
```

同理，该文件第 60–130 行定义了 `PhysicalExprNode`，除了常规二元运算、`Cast`、`CaseWhen`、`InList` 之外，还专门为 Spark 保留了 `PhysicalSparkUDFWrapperExprNode`（编号 10000）、`PhysicalSparkScalarSubqueryWrapperExprNode`（编号 10001）、`BloomFilterMightContainExprNode`（编号 20200）等扩展表达式。

---

### 2. JVM 侧执行封装：`AuronCallNativeWrapper`

无论是 Spark 还是 Flink，只要想在 JVM 线程中拉起一段 Auron 原生执行计划，统一通过引擎无关的 `AuronCallNativeWrapper` 来完成。它只依赖三个核心 JNI 原生方法：`callNative`、`nextBatch` 和 `finalizeNative`（声明在 `auron-core/src/main/java/org/apache/auron/jni/JniBridge.java:49-55`）。

看看构造与拉取批次的核心代码：

```java
// auron-core/src/main/java/org/apache/auron/jni/AuronCallNativeWrapper.java:58-79
public AuronCallNativeWrapper(
        BufferAllocator arrowAllocator,
        PhysicalPlanNode nativePlan,
        MetricNode metrics,
        int partitionId,
        int stageId,
        int taskId,
        long nativeMemory) {
    this.arrowAllocator = arrowAllocator;
    this.nativePlan = nativePlan;
    this.metrics = metrics;
    this.partitionId = partitionId;
    this.stageId = stageId;
    this.taskId = taskId;

    init(); // 懒加载 libauron 动态库，并注册 JVM ShutdownHook 调用 JniBridge::onExit
    LOG.warn("Start executing native plan");
    // 进入 Rust 创建 NativeExecutionRuntime，返回其裸指针（强转为 long 保存）
    this.nativeRuntimePtr = JniBridge.callNative(
            nativeMemory,
            AuronAdaptor.getInstance().getAuronConfiguration().get(AuronConfiguration.NATIVE_LOG_LEVEL),
            this);
}
```

真正驱动数据流动的是 `loadNextBatch`。注意它是一个经典的**拉取 + 回调（Pull with Callback）**模式：Java 调用 `JniBridge.nextBatch(nativeRuntimePtr)`，Rust 拿到一个 `RecordBatch` 后，在同一次 JNI 调用内部反向回调 Java 的 `importBatch(ffiArrayPtr)`，由 `batchConsumer` 消费完毕后再释放 `ArrowArray` 和 `VectorSchemaRoot`：

```java
// auron-core/src/main/java/org/apache/auron/jni/AuronCallNativeWrapper.java:129-145
public boolean loadNextBatch(Consumer<VectorSchemaRoot> batchConsumer) {
    checkError();
    try {
        this.batchConsumer = batchConsumer;
        if (nativeRuntimePtr != 0 && JniBridge.nextBatch(nativeRuntimePtr)) {
            return true;
        }
    } finally {
        // 如果 Rust 异步线程记录了异常，优先抛出该异常
        checkError();
    }

    // 流已耗尽，释放原生运行时资源
    close();
    return false;
}
```

---

### 3. Rust 侧 JNI 入口与全局初始化：`exec.rs`

当 Java 调用 `JniBridge.callNative` 时，控制权进入 `native-engine/auron/src/exec.rs`。这里有三个非常值得关注的工程细节：

1. **进程级单例初始化（`OnceCell`）**：日志系统、`JavaClasses`（缓存所有跨语言反射的 `JClass` 和 `JMethodID`）、全局 `MemManager` 和 DataFusion `SessionContext` 在整个 Executor 进程生命周期内只初始化一次。
2. **主动关闭 DataFusion 内置 `DiskManager`**：注意第 90–91 行，Auron 明确设置了 `DiskManagerMode::Disabled`。这是因为 Auron 不用 DataFusion 自带的落盘管理器，而是用自己能和 Spark 堆内内存联动的 `auron-memmgr` 来统一管理溢写。
3. **Panic 防火墙（`handle_unwinded_scope`）**：在 Rust FFI 边界上如果发生未捕获的 `panic`，直接跨 FFI 栈展开会导致未定义行为（整个 JVM 崩溃）。因此 `native-engine/auron/src/lib.rs:57-72` 用 `std::panic::catch_unwind` 包裹了入口，把 Rust panic 优雅地转换成 Java `RuntimeException` 抛回 Spark Task。

```rust
// native-engine/auron/src/exec.rs:42-117（节选核心逻辑）
pub extern "system" fn Java_org_apache_auron_jni_JniBridge_callNative(
    env: JNIEnv,
    _: JClass,
    executor_memory_overhead: i64,
    log_level: JString,
    native_wrapper: JObject,
) -> i64 {
    handle_unwinded_scope(|| -> Result<i64> {
        static SESSION: OnceCell<SessionContext> = OnceCell::new();
        static INIT: OnceCell<()> = OnceCell::new();

        INIT.get_or_try_init(|| {
            // 1. 初始化 Rust 日志与 JNI 类/方法缓存
            let log_level = env.get_string(log_level).map(String::from)
                .expect("init: failed to read log_level from env");
            init_logging(log_level.as_str());
            JavaClasses::init(&env);

            // 2. 初始化全局 MemManager 与 DataFusion SessionContext
            SESSION.get_or_try_init(|| {
                let max_memory = executor_memory_overhead as usize;
                let memory_fraction = conf::MEMORY_FRACTION.value()?;
                let batch_size = conf::BATCH_SIZE.value()? as usize;
                MemManager::init((max_memory as f64 * memory_fraction) as usize);

                let mut session_config = SessionConfig::new().with_batch_size(batch_size);
                session_config.options_mut().execution.parquet.schema_force_view_types = false;
                // 禁用 DataFusion 默认 DiskManager，全面交由 auron-memmgr 接管
                let diskManagerBuilder =
                    DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
                let runtime = RuntimeEnvBuilder::new()
                    .with_disk_manager_builder(diskManagerBuilder)
                    .build_arc()?;
                let state = SessionStateBuilder::new()
                    .with_config(session_config)
                    .with_runtime_env(runtime)
                    .build();
                Ok::<_, DataFusionError>(SessionContext::from(state))
            })?;
            Ok::<_, DataFusionError>(())
        })?;

        // 将本地引用升级为 GlobalRef，供后台 Tokio 线程安全回调 Java
        let native_wrapper = jni_new_global_ref!(native_wrapper)?;
        let runtime = Box::new(NativeExecutionRuntime::start(
            native_wrapper,
            SESSION.get().expect("session must be initialized").task_ctx(),
        )?);

        // 转移所有权为裸指针返回给 JVM，后续由 finalizeNative 用 Box::from_raw 回收
        Ok::<_, DataFusionError>(Box::into_raw(runtime) as usize as i64)
    })
}
```

---

### 4. 异步执行核心：`NativeExecutionRuntime`

为什么 Auron 要为每个 Task 建一个独立的 Tokio Runtime，并用一个 `sync_channel(1)` 来连接 Tokio 异步流和 JVM 的同步 `nextBatch()` 调用？

原因很简单：**DataFusion 的算子流是 Rust `async Stream`，而 Spark 的 `Iterator[InternalRow]` 是同步阻塞拉取模型**。把生产者放进 Tokio 线程池异步往前预跑（最多领先消费端 1 个 `RecordBatch`），既能把异步 IO（比如读 HDFS/S3 Parquet 或远程 Shuffle）与下游 JVM 的行转换并行流水化，又能靠容量为 1 的有界通道天然实现**背压（Backpressure）**，防止内存暴涨。

更精妙的是线程上下文传播：在 `native-engine/auron/src/rt.rs:120-140`，Auron 在创建 Tokio 线程池时通过 `on_thread_start` 钩子，把当前 Spark Task 的 **ContextClassLoader** 和 **TaskContext（ThreadContext）** 复制并绑定到每一个 Rust 工作线程的 JVM 线程上下文中！这样一来，当 Rust 算子在 Tokio 工作线程里回调 JVM（例如读 Hadoop FileSystem、调用 Java UDF、操作 Spark SpillManager）时，Spark 完全感知不到自己是在一个 Rust 派生线程里运行。

```rust
// native-engine/auron/src/rt.rs:81-148（节选核心逻辑）
pub fn start(native_wrapper: GlobalRef, context: Arc<TaskContext>) -> Result<Self> {
    // 1. 回调 Java 获取序列化后的 TaskDefinition Protobuf 字节数组并解码
    let raw_task_definition = jni_call!(
        AuronCallNativeWrapper(native_wrapper_cloned.as_obj()).getRawTaskDefinition() -> JObject
    )?;
    let raw_task_definition = jni_convert_byte_array!(raw_task_definition.as_obj())?;
    let task_definition = TaskDefinition::decode(raw_task_definition.as_slice())
        .or_else(|err| df_execution_err!("cannot decode execution plan: {err:?}"))?;

    let task_id = &task_definition.task_id.expect("task_id is empty");
    let partition_id = task_id.partition_id as usize;
    let plan = &task_definition.plan.expect("plan is empty");

    // 2. 使用 PhysicalPlanner 将 Protobuf 树重建为 DataFusion ExecutionPlan
    let planner = PhysicalPlanner::new(partition_id);
    let execution_plan: Arc<dyn ExecutionPlan> = planner
        .create_plan(plan)
        .or_else(|err| df_execution_err!("cannot create execution plan: {err:?}"))?;

    // 3. 捕获当前 JVM 线程的 TaskContext 与 ClassLoader，传播给 Tokio 工作线程
    let thread_context = jni_call_static!(JniBridge.getThreadContext() -> JObject)?;
    let thread_context_global = jni_new_global_ref!(thread_context.as_obj())?;
    let classloader = jni_call_static!(JniBridge.getContextClassLoader() -> JObject)?;
    let classloader_global = jni_new_global_ref!(classloader.as_obj())?;

    let mut tokio_runtime_builder = tokio::runtime::Builder::new_multi_thread();
    tokio_runtime_builder
        .thread_name(format!("auron-native-stage-{stage_id}-part-{partition_id}-tid-{tid}"))
        .on_thread_start(move || {
            let _ = jni_call_static!(
                JniBridge.setContextClassLoader(classloader_global.as_obj()) -> ()
            );
            let _ = jni_call_static!(
                JniBridge.setThreadContext(thread_context_global.as_obj()) -> ()
            );
        });
    let tokio_runtime = tokio_runtime_builder.build()?;

    // 4. 容量为 1 的同步通道，连接 Tokio 异步流与 JVM 同步 nextBatch()
    let (batch_sender, batch_receiver) = std::sync::mpsc::sync_channel(1);
    // ...
```

在消费端，`next_batch()` 的逻辑极其干净（`native-engine/auron/src/rt.rs:261-278`）：从 `batch_receiver.recv()` 拿到 `Some(batch)`，将其包装成 `StructArray`，通过 `export_ffi_array(&struct_array)` 导出 C 结构体 `FFI_ArrowArray`，然后把指针地址强转为 `i64` 传给 Java 的 `AuronCallNativeWrapper.importBatch(...)`。当流结束收到 `None` 时返回 `false`，Java 侧随之调用 `finalizeNative(raw_ptr)`，把执行期采集的所有原生指标（`update_metrics`）一次性刷回 Spark UI 的 `SQLMetric`，并销毁整个 `NativeExecutionRuntime`。

---

## 小结

Auron 的执行模型可以用三句话概括：
- **计划过境靠 Protobuf**：用强类型的 `auron.proto` 彻底解耦上层引擎（Spark/Flink）与底层 Rust 执行器。
- **异步驱动靠 Tokio + `sync_channel(1)`**：用单槽背压通道桥接 Rust 异步向量化流与 JVM 同步迭代器，并通过 `on_thread_start` 完美透传 Spark `TaskContext` 与 `ClassLoader`。
- **数据回传靠 Arrow FFI**：通过 `FFI_ArrowSchema` 和 `FFI_ArrowArray` 指针完成跨语言零拷贝批次交付。

弄懂了底层运行时怎么跑起来，下一篇我们把视角切回 JVM 侧：[02-spark-plan-conversion-and-fallback.md](02-spark-plan-conversion-and-fallback.md)，看看 Auron 是如何拦截 Spark 的 `SparkPlan`、决定哪些算子转 Native、哪些算子回退 JVM，以及这套框架如何扩展到 Apache Flink。


---

<a id="part-2"></a>

## 02. Spark 物理计划转换、优雅回退与多引擎抽象

## 先用大白话理解：为什么不能“见一个算子转一个”？

刚接触 Spark 原生加速器时，很多人会觉得计划转换很简单：“遍历一遍 `SparkPlan`，支持的节点换成 Native 节点，不支持的保持原样，中间插个格式转换不就行了？”

真在生产环境这么干，性能往往不升反降！原因有三个：

1. **格式转换（行转列 / 列转行）是有代价的**：如果上游是一个不支持加速的 JVM 算子（输出行存 `InternalRow`），紧接着一个轻量级的 `FilterExec`，之后又是 JVM 算子。为了给这个小 Filter 加速，把海量行数据先转成 Arrow 列存（`ConvertToNative`）再转回行存，转换开销远大于 Filter 本身省下的 CPU！
2. **有序性约束（Ordering）会被破坏**：比如原生 `SortMergeJoinExec` 在 Auron 中可能被优化改写成 `NativeShuffledHashJoin`（或者 BroadcastJoin 因构建端过大退化为分桶 Hybrid Join），这种改动会改变输出行的顺序。如果下游算子（如 `WindowExec` 或有序写入）依赖上游的排序属性，不提前分析就贸然转换，会算出错误结果！
3. **跨引擎复用的挑战**：Auron 不只服务 Spark，还要服务 Flink。如果把 Spark 的 `TaskContext`、配置系统、Shuffle 逻辑全硬编码在 JNI 桥接层里，接第二个引擎时就会寸步难行。

为了解决这三个问题，Auron 在 JVM 侧设计了非常克制而精密的四层机制：
- **拦截入口**：`AuronSparkSessionExtension` 通过 Spark 的 `injectColumnar` 钩子注入 `AuronColumnarOverrides`，并强制开启 AQE（Adaptive Query Execution），让每个 QueryStage 在运行时都能动态重评估转换策略。
- **两阶段决策（先打标评估，再真正转换）**：`AuronConvertStrategy` 先做一次“试转换”探明每个节点是否 `convertible`，再结合 `childOrderingRequired` 排序依赖和 `removeInefficientConverts` 成本启发式规则，决定每个节点是 `AlwaysConvert` 还是 `NeverConvert`，并把回退原因记录到 `TreeNodeTag` 中展示给 Spark UI。
- **无缝桥接**：JVM -> Native 边界插入 `ConvertToNativeExec`（把行存或 Spark 列存打包成 Arrow FFI 流，支持自动生成 row-to-Arrow Java 代码）；Native -> JVM 边界由 `NativeRDD.compute()` 内部的 `NativeHelper.executeNativePlan()` 把 Arrow `VectorSchemaRoot` 转为 Spark `UnsafeRow` 迭代器。
- **多引擎抽象 SPI**：通过 `auron-core` 中的 `AuronAdaptor` + Java `ServiceLoader`，彻底解耦 Spark 与 Flink。

---

## 核心源码导读

### 1. 拦截 Spark 物理计划：`AuronSparkSessionExtension`

在提交 Spark 作业时，用户只需配置 `spark.sql.extensions=org.apache.spark.sql.auron.AuronSparkSessionExtension`。该扩展会在初始化时强制开启 Spark AQE，并注册一个 `ColumnarRule`（`AuronColumnarOverrides`）。

每次 Spark 准备执行一个物理计划（或 AQE 生成新的 QueryStage 计划）时，都会触发 `preColumnarTransitions` 规则，按顺序执行：**预处理扩展算子 -> 计算转换策略打标 -> 递归转换算子树 -> 后置处理（Shim）**，并在 `postColumnarTransitions` 中发布诊断信息到 Spark UI 的 **Auron** 标签页：

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronSparkSessionExtension.scala:31-45, 60-111（节选）
class AuronSparkSessionExtension extends (SparkSessionExtensions => Unit) with Logging {
  Shims.get.initExtension()

  override def apply(extensions: SparkSessionExtensions): Unit = {
    // 强制开启 AQE，使每个 Stage 都能基于运行时统计信息重新转换
    SparkEnv.get.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "true")
    SparkEnv.get.conf.set(SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key, "true")
    logInfo(s"${classOf[AuronSparkSessionExtension].getName} enabled")

    Shims.get.onApplyingExtension()
    extensions.injectColumnar(sparkSession => {
      AuronColumnarOverrides(sparkSession)
    })
  }
}

case class AuronColumnarOverrides(sparkSession: SparkSession) extends ColumnarRule with Logging {
  override def preColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(sparkPlan: SparkPlan): SparkPlan = {
      if (!SparkAuronConfiguration.AURON_ENABLED.get()) {
        return sparkPlan
      }
      if (sparkPlan.isInstanceOf[LocalTableScanExec]) {
        return sparkPlan // 跳过 SET / ADD JAR 等生成的无意义本地扫描
      }

      // 1. 预处理第三方扩展计划（如 Iceberg / Hudi / Paimon）
      AuronConverters.prepareExtensionPlans(sparkPlan)

      // 2. 第一阶段：试转换 + 排序约束传播 + 成本剪枝，给每个节点打上策略标签
      AuronConvertStrategy.apply(sparkPlan)

      // 3. 第二阶段：根据策略标签自底向上真正替换算子
      val sparkPlanTransformed = AuronConverters.convertSparkPlanRecursively(sparkPlan)

      // 4. 按 Spark 版本执行后置修正
      Shims.get.postTransform(sparkPlanTransformed, sparkSession.sparkContext)
      sparkPlanTransformed
    }
  }

  override def postColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan = {
      // 将各节点的转换结果和回退原因发布到 Spark UI 的 Auron Diagnostics Tab
      AuronPlanDiagnostics.publish(sparkSession, plan)
      plan
    }
  }
}
```

---

### 2. 转换策略引擎：`AuronConvertStrategy`

`AuronConvertStrategy` 是 Auron 计划转换的“大脑”，它通过 Spark Catalyst 的 `TreeNodeTag` 机制，在不修改原始 `SparkPlan` 类定义的前提下，给树上的每个节点挂载 7 个诊断与控制标签（`spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConvertStrategy.scala:42-51`）：

| TreeNodeTag 名称 | 类型 | 作用说明 |
| :--- | :--- | :--- |
| `auron.convertible` | `Boolean` | 试转换后标记该节点技术上是否可转为 Native |
| `auron.convert.strategy` | `ConvertStrategy` | 最终策略：`Default`、`AlwaysConvert` 或 `NeverConvert` |
| `auron.never.convert.reason` | `String` | 不转换的原因（直接暴露在 Spark UI 诊断页，便于排查回退） |
| `auron.convertToNonNative` | `Boolean` | 标记某些虽经 Auron 处理但有意保留在 JVM 执行的特殊节点 |
| `auron.child.ordering.required` | `Boolean` | 下游算子（或写入命令）是否强依赖当前节点的输出顺序 |
| `auron.join.requiredReservedOrder` | `Boolean` | 告知 Join 算子：即使退化为分桶 Hybrid Join 也必须保序 |

核心的策略推导包含三步：
1. **自底向上试转换（lines 58–89）**：用 `foreachUp` 逐个试调 `convertSparkPlan`，记录哪些节点本身支持 Native、哪些不支持以及具体失败原因。
2. **有序性依赖传播（lines 98–140）**：检查每个节点的 `requiredChildOrdering`（以及 `DataWritingCommandExec` 的 `requiredOrdering`），向下传播 `childOrderingRequiredTag` 直到遇到 `SortExec` 截断；如果某个 `BroadcastHashJoinExec` 或 `ShuffledHashJoinExec` 处于下游保序链路上，就打上 `requiredReservedOrderTag = true`。
3. **启发式剪枝 `removeInefficientConverts` 与最终定调（lines 143–255）**：例如遇到 `NonNative -> NativeFilter`（上游是 JVM 算子，下游只是一个 Filter）时，主动把 `FilterExec` 设为 `NeverConvert`，避免为了一个过滤算子引入昂贵的 `ConvertToNative` 全量行转列开销；而对于 `SortExec`，哪怕子节点是 JVM 算子，依然优先设为 `AlwaysConvert`（因为原生排序的收益远大于行转列成本）。

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConvertStrategy.scala:149-168（节选）
exec.foreachUp {
  case exec if isNeverConvert(exec) || isAlwaysConvert(exec) =>
    // 已有明确结论，跳过
  case e: ShuffleExchangeExec if isNative(e.child) || !isAggregate(e.child) =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: BroadcastExchangeExec =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: FileSourceScanExec =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: ProjectExec if isNative(e.child) =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: FilterExec if isNative(e.child) =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: SortExec => // 即使子节点非 Native，原生排序仍具显著优势
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: UnionExec if e.children.count(isNative) >= e.children.count(isNeverConvert) =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  case e: SortMergeJoinExec if e.children.exists(isNative) =>
    e.setTagValue(convertStrategyTag, AlwaysConvert)
  // ...
}
```

---

### 3. 算子抽象与递归转换：`NativeSupports`、`NativeRDD` 与 `AuronConverters`

所有 Auron 原生算子的基类（如 `NativeParquetScanBase`、`NativeProjectBase`、`NativeFilterBase`、`NativeAggBase`、`NativeSortMergeJoinBase`、`NativeShuffleExchangeBase` 等）都混入了极其简洁的 `NativeSupports` Trait：

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeSupports.scala:23-33
trait NativeSupports extends SparkPlan {
  protected def doExecuteNative(): NativeRDD

  // 如果下游是 JVM Spark 算子，Spark 会调用 doExecute()，直接返回 NativeRDD
  // NativeRDD 继承自 RDD[InternalRow]，其 compute() 会把原生列式结果转回行迭代器
  override protected def doExecute(): RDD[InternalRow] = doExecuteNative()

  def executeNative(): NativeRDD = executeQuery {
    doExecuteNative()
  }

  def shuffleReadFull: Boolean = Shims.get.getRDDShuffleReadFull(this.doExecuteNative())
}
```

这个设计非常巧妙！请仔细体会 **两个相邻 Native 算子如何融合，以及遇到 JVM 算子时如何自然断开**：

- **Native 接 Native（整棵子树融合）**：父节点（比如 `NativeFilter`）在 `doExecuteNative()` 里调用子节点的 `child.executeNative()`，拿到子节点的 `NativeRDD`，但**并不触发执行**，只是把子节点 `NativeRDD` 里的 Protobuf `PhysicalPlanNode` 作为自己的 `input` 字段拼进一棵更大的 Protobuf 树，再返回一个新的 `NativeRDD`。因此一整段连续的 Native 算子，最终只会触发**一次** `callNative`！
- **Native 接 JVM（自动列转行）**：当最顶层的 `NativeSupports` 算子被一个普通 JVM Spark 算子消费时，JVM 算子会调用标准 `doExecute()`，从而调用 `NativeRDD.compute(split, context)`（`spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeRDD.scala:72-85`），后者调用 `NativeHelper.executeNativePlan(...)`，把 Rust 吐出的 Arrow `VectorSchemaRoot` 通过 `UnsafeProjection` 转回 `Iterator[InternalRow]`。
- **JVM 接 Native（`ConvertToNativeBase` 行转列）**：反过来，当一个 Native 算子的子节点是 JVM 算子时，`AuronConverters` 会在中间插入 `ConvertToNative` 节点（`ConvertToNativeBase`）。它在 `doExecuteNative()` 中把子节点的 `RDD`（自动区分 `supportsColumnar` 走 `executeColumnar()` 还是 `execute()`）包装成 `ArrowFFIExporter`，塞进 `JniBridge.putResource(resourceId, exporter)`，并生成一个 `FFIReaderExecNode` Protobuf 节点交给 Rust！

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/plan/ConvertToNativeBase.scala:65-104（节选）
override def doExecuteNative(): NativeRDD = {
  val inputRDD: RDD[Any] = if (child.supportsColumnar) {
    child.executeColumnar().asInstanceOf[RDD[Any]]
  } else {
    child.execute().asInstanceOf[RDD[Any]]
  }
  val codegenRows =
    if (child.supportsColumnar) None else Some(longMetric("rowToArrowCodegenRows"))
  // ...
  new NativeRDD(
    sparkContext, nativeMetrics, inputRDD.partitions, inputRDD.partitioner,
    new OneToOneDependency(inputRDD) :: Nil, Shims.get.getRDDShuffleReadFull(inputRDD),
    (partition, context) => {
      val inputIter = inputRDD.compute(partition, context).asInstanceOf[Iterator[Any]]
      val resourceId = s"ConvertToNativeExec:${UUID.randomUUID().toString}"
      // 将 Java 侧的 ArrowFFIExporter 存入全局资源表，Rust 侧 FFIReaderExec 按 ID 取出拉流
      JniBridge.putResource(
        resourceId,
        new ArrowFFIExporter(inputIter, renamedSchema, codegenRows))

      PhysicalPlanNode.newBuilder()
        .setFfiReader(
          FFIReaderExecNode.newBuilder()
            .setSchema(nativeSchema)
            .setNumPartitions(numInputPartitions)
            .setExportIterProviderResourceId(resourceId)
            .build())
        .build()
    },
    friendlyName = "NativeRDD.ConvertToNative")
}
```

值得一提的是，`ArrowFFIExporter` 针对行存输入实现了**动态 Java 代码生成（row-to-Arrow codegen）**，支持布尔、整型、浮点、日期、时间戳、字符串以及 `MAP<STRING,STRING>`，显著降低了 JVM 回退边界的转换成本，并且通过 `ConvertToNative` 算子的 `rowToArrowCodegenRows` 指标可视化。

此外，第三方湖仓格式（Iceberg、Hudi、Paimon）并不是硬编码在 `AuronConverters` 里的，而是通过标准 Java `ServiceLoader.load(classOf[AuronConvertProvider])` 动态插拔（`spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConverters.scala:133, 258-263`），实现了核心转换器与表格式生态的彻底解耦。

---

### 4. 多引擎抽象：从 Spark 延伸到 Apache Flink

Auron 的愿景不止于 Spark，而是成为通用的大数据原生执行引擎。它是如何让同一套 Rust `native-engine` 同时服务 Spark 和 Flink 的？

秘密就在 `auron-core` 模块定义的抽象基类 **`AuronAdaptor`**（`auron-core/src/main/java/org/apache/auron/jni/AuronAdaptor.java:30-138`）：

```java
// auron-core/src/main/java/org/apache/auron/jni/AuronAdaptor.java:42-137（节选）
public abstract class AuronAdaptor {
    private static volatile AuronAdaptor INSTANCE = null;

    public static AuronAdaptor getInstance() {
        if (INSTANCE == null) {
            synchronized (AuronAdaptor.class) {
                if (INSTANCE == null) {
                    // 通过 Java SPI 自动发现当前运行环境对应的引擎适配器
                    ServiceLoader<AuronAdaptorProvider> loader =
                            ServiceLoader.load(AuronAdaptorProvider.class);
                    for (AuronAdaptorProvider p : loader) {
                        INSTANCE = p.create();
                        break;
                    }
                    if (INSTANCE == null) {
                        throw new IllegalStateException("No AuronAdaptorProvider found");
                    }
                }
            }
        }
        return INSTANCE;
    }

    public abstract void loadAuronLib();                         // 加载原生动态库
    public abstract String getDirectWriteSpillToDiskFile() throws IOException; // 创建本地溢写文件
    public abstract Object getThreadContext();                   // 获取线程任务上下文（Spark 为 TaskContext）
    public abstract void setThreadContext(Object context);       // 恢复线程任务上下文
    public OnHeapSpillManager getOnHeapSpillManager() { ... }    // 堆内溢写管理器（Spark 实现，Flink 默认关闭）
    public abstract AuronConfiguration getAuronConfiguration();  // 引擎配置桥接
    public abstract AuronUDFWrapperContext getAuronUDFWrapperContext(ByteBuffer udfSerialized);
    public abstract String getEngineName();                      // 返回 "Spark" 或 "Flink"
}
```

- **Spark 侧**：`spark-extension` 实现了 `SparkAuronAdaptor` 并在 `META-INF/services/org.apache.auron.jni.AuronAdaptorProvider` 注册，提供 `TaskContext`、`SparkOnHeapSpillManager` 和 `SparkAuronConfiguration`。
- **Flink 侧**：`auron-flink-extension` 在 `auron-flink-planner` 中通过 `AuronStreamPlanner`（继承 Flink `StreamPlanner`，见 `auron-flink-extension/auron-flink-planner/src/main/java/org/apache/auron/flink/table/planner/delegation/AuronStreamPlanner.java:38-68`）安装图级处理器 `AuronOperatorFusionProcessor`，将 Flink `ExecNodeGraph` 中连续可加速的算子（如 Calc、Agg、KafkaScan 等）通过 `FlinkNodeConverterFactory` / `NativePlanFusionBuilder` 融合为同一个 `PhysicalPlanNode` Protobuf，再复用 `AuronCallNativeWrapper` 交给同一份 `libauron` 运行！

---

## 小结

Auron 的计划转换层不是简单的“正则替换”，而是一套兼顾**正确性、收益与扩展性**的编译器前端：
- 用 `AuronConvertStrategy` 的两阶段打标 + 排序约束传播 + 成本启发式，避免“负优化”和有序性破坏；
- 用 `NativeSupports` + `NativeRDD` + `ConvertToNativeBase` 实现了连续算子自动融合与回退边界无缝桥接；
- 用 `AuronAdaptor` SPI 和 `AuronConvertProvider` SPI，让多引擎（Spark / Flink）和多湖仓格式（Iceberg / Hudi / Paimon）都能干净地接入同一颗 Rust 引擎心脏。

下一篇，我们将钻入跨语言边界最硬核的部分：[03-jni-bridge-arrow-ffi-and-memory-manager.md](03-jni-bridge-arrow-ffi-and-memory-manager.md)，剖析 Auron 的 JNI 宏封装、Arrow FFI 双向零拷贝传输，以及与 Spark `TaskMemoryManager` 深度联动的内存与溢写架构。


---

<a id="part-3"></a>

## 03. JNI 桥接、Arrow FFI 零拷贝与双水位内存管理

## 先用大白话理解：跨语言加速器的“三大生死关”

把 Rust 引擎嵌进 JVM 里跑大数据作业，纸面上看很简单，真上生产集群会立刻撞上三座大山：

1. **JNI 调用慢且极易内存泄漏**：如果每次跨语言调 Java 方法都要 `FindClass` + `GetMethodID`，开销巨大；如果忘了释放 JNI `LocalRef`，长任务跑几万个批次就会把 JVM 局部引用表撑爆直接崩溃；如果 Java 抛了异常 Rust 没及时清理，下一次 JNI 调用会直接触发 JVM Fatal Error。
2. **数据跨语言搬运拷贝太贵**：如果在 JVM 和 Rust 之间用 Protobuf 或 ByteArray 序列化传数据，CPU 全花在编解码上了，向量化省出来的性能瞬间被吃光。
3. **堆外内存失控引发容器 OOM Kill**：JVM 的 `TaskMemoryManager` 只能看见自己堆内（On-Heap）和自己管理的堆外内存，完全看不见 Rust 侧 `malloc/jemalloc` 申请的内存；反过来，Rust 也不知道 JVM 堆外 `DirectByteBuffer` 和整个容器 RSS 涨到了多少。两边各管各的，结果就是 Yarn / Kubernetes 直接一刀 `OOMKilled`！

Auron 对这三大生死关给出了非常漂亮的工程解法：
- **JNI 桥接层（`auron-jni-bridge`）**：启动时一次性把所有 Java 类、构造器、方法 ID 缓存在全局单例 `JavaClasses` 中；用 `thread_local! THREAD_JNIENV` 自动永久挂载 Rust 线程到 JVM；用 RAII 包装 `LocalRef`（离开作用域自动 `delete_local_ref`）；用 `jni_call!` 等宏统一完成 Java 异常捕获到 `DataFusionError` 的转换。
- **Arrow C Data Interface 零拷贝**：JVM -> Rust（`FFIReaderExec`）与 Rust -> JVM（`AuronCallNativeWrapper.importBatch`）双向全部走 Arrow FFI 指针传递，只传 C 结构体地址（一个 `i64` 整数），不拷贝底层列存缓冲区。
- **双水位协调 + 两级溢写内存管理器（`auron-memmgr` + `SparkOnHeapSpillManager`）**：统一追踪 Native 堆外、JVM Direct 内存与操作系统进程 RSS；超过水位线 L1/L2 时由 `RuntimeSpillCoordinator` 精准挑选“最大内存大户”或并发溢写；溢写时**先写入 Spark 堆内执行内存池，堆内也不够时再由 Spark `TaskMemoryManager` 协同落盘**！

---

## 核心源码导读

### 1. 安全、零泄漏的 JNI 宏抽象：`auron-jni-bridge`

直接手写 `jni-rs` 原始 API 既啰嗦又容易漏掉 `delete_local_ref` 或异常检查。Auron 在 `native-engine/auron-jni-bridge/src/jni_bridge.rs` 里做了一套极其干净的封装，核心有四个构件：

1. **`THREAD_JNIENV` 线程局部缓存**：任何 Tokio 工作线程第一次需要回调 Java 时，自动调用 `jvm.attach_current_thread_permanently()` 获取 `JNIEnv<'static>`，并立即为其绑定主线程的 `ContextClassLoader`（避免在 Rust 派生线程里找不到 Spark 依赖类）。
2. **`LocalRef<'a>` RAII 守卫**：把 JNI 返回的局部 `JObject` 包一层结构体，在 `Drop` 里自动调用 `env.delete_local_ref(self.0)`，彻底杜绝循环里局部引用表溢出。
3. **`jni_map_error_with_env!` 统一异常翻译**：一旦检测到 `Error::JavaException`，立即取出 Java 异常对象、打印堆栈、`exception_clear()`，并把 `Throwable.toString()` 包装成 `DataFusionError::External`，让 Rust 代码可以像普通错误一样用 `?` 优雅向上传播。
4. **`JavaClasses` 全局缓存**：在 `callNative` 首次初始化时通过 `JavaClasses::init(&env)` 一次性缓存 `JniBridge`、`AuronCallNativeWrapper`、`AuronOnHeapSpillManager`、`RssPartitionWriterBase`、`ArrowFFIExporter` 等几十个 Java 类的 `GlobalRef` 和 `JMethodID`。

```rust
// native-engine/auron-jni-bridge/src/jni_bridge.rs:29-67（节选）
thread_local! {
    pub static THREAD_JNIENV: once_cell::unsync::Lazy<JNIEnv<'static>> =
        once_cell::unsync::Lazy::new(|| {
            let jvm = &JavaClasses::get().jvm;
            // 线程首次访问 JNI 时永久挂载到 JVM，避免反复 attach/detach 开销
            let env = jvm
                .attach_current_thread_permanently()
                .expect("JVM cannot attach current thread");

            // 绑定正确的 ContextClassLoader，防止反射加载 Spark/Hadoop 类失败
            env.call_static_method_unchecked(
                JavaClasses::get().cJniBridge.class,
                JavaClasses::get().cJniBridge.method_setContextClassLoader,
                JavaClasses::get().cJniBridge.method_setContextClassLoader_ret.clone(),
                &[jni::sys::jvalue::from(jni::objects::JValue::from(JavaClasses::get().classloader))]
            )
            .expect("JVM cannot set ContextClassLoader to current thread");
            env
        });
}

#[derive(Debug)]
pub struct LocalRef<'a>(pub JObject<'a>);

impl Drop for LocalRef<'_> {
    fn drop(&mut self) {
        // RAII 自动释放 JNI 局部引用，防止长任务局部引用表溢出
        if !self.0.is_null() {
            THREAD_JNIENV.with(|env| {
                env.delete_local_ref(self.0).expect("error deleting local ref")
            })
        }
    }
}
```

得益于这套宏，业务代码里跨语言调用就像写普通 Rust 一样清爽且类型安全：
```rust
let spill_id = jni_call!(AuronOnHeapSpillManager(hsm.as_obj()).newSpill() -> i32)?;
```

---

### 2. 双向 Arrow FFI 零拷贝数据传输

Arrow C Data Interface 定义了两个极简的 C ABI 结构体：`ArrowSchema`（描述列类型）和 `ArrowArray`（指向各个列缓冲区的裸指针与长度，以及一个 `release` 释放回调）。只要生产方把结构体放在内存里，把地址转成 `i64` 传给消费方，消费方就可以直接零拷贝构造本语言的 Arrow 数组，用完后调用 `release` 回调通知生产方释放内存。

Auron 在两个方向都用到了 Arrow FFI：

- **方向一（Rust -> JVM，输出结果）**：
  在 `native-engine/auron/src/rt.rs:177-180` 与 `268-274`，Rust 先把流 Schema 转成 `FFI_ArrowSchema` 回调 `AuronCallNativeWrapper.importSchema(ptr)`；之后每个批次将 `RecordBatch` 包装为 `StructArray`，通过 `export_ffi_array(&struct_array)` 导出 `FFI_ArrowArray`，回调 `AuronCallNativeWrapper.importBatch(ptr)`。Java 侧用 `ArrowArray.wrap(ffiArrayPtr)` + `Data.importIntoVectorSchemaRoot(...)` 零拷贝接管数据（`auron-core/src/main/java/org/apache/auron/jni/AuronCallNativeWrapper.java:151-172`）。
- **方向二（JVM -> Rust，读入 JVM 算子或 UDF 输入）**：
  当 JVM 侧算子需要喂数据给 Rust 时，`ConvertToNativeBase` 把 `ArrowFFIExporter` 放入资源表，Rust 的 `FFIReaderExec`（`native-engine/datafusion-ext-plans/src/ffi_reader_exec.rs:126-138`）取出该对象并循环调用 `exportNextBatch(ffi_array_ptr)`，再通过 `arrow::ffi::from_ffi_and_data_type` 零拷贝还原为 Rust `RecordBatch`。

```rust
// native-engine/auron/src/rt.rs:268-275（Rust -> JVM 零拷贝导出）
Some(batch) => {
    // 将 RecordBatch 包装成 StructArray，统一通过单个 FFI_ArrowArray 结构体跨界传递
    let struct_array = StructArray::from(batch);
    let ffi_array = export_ffi_array(&struct_array);
    jni_call!(AuronCallNativeWrapper(self.native_wrapper.as_obj())
        .importBatch(&ffi_array as *const FFI_ArrowArray as i64) -> ()
    )?;
    Ok(true)
}
```

```java
// auron-core/src/main/java/org/apache/auron/jni/AuronCallNativeWrapper.java:161-172（JVM 零拷贝导入）
protected void importBatch(long ffiArrayPtr) {
    if (nativeRuntimePtr == 0) {
        throw new RuntimeException("Native runtime is finalized");
    }
    // try-with-resources 确保消费结束后立即触发 ArrowArray release 回调归还 Rust 内存
    try (ArrowArray ffiArray = ArrowArray.wrap(ffiArrayPtr)) {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, arrowAllocator)) {
            Data.importIntoVectorSchemaRoot(arrowAllocator, ffiArray, root, dictionaryProvider);
            batchConsumer.accept(root);
        }
    }
}
```

---

### 3. 内存配额与双水位溢写协调器：`MemManager` & `RuntimeSpillCoordinator`

我们先看 Auron 是如何计算总 Native 内存预算的。在 `spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeHelper.scala:51-77`：
- 容器总内存 `totalMemory = executorMemory + executorMemoryOverhead`；
- 堆外预算 `nativeMemory = totalMemory - Runtime.getRuntime.maxMemory()`；
- 进入 Rust 后（`native-engine/auron/src/exec.rs:79-82`），`MemManager::init((nativeMemory * memory_fraction) as usize)` 建立全局内存配额。

所有会占用大块内存的原生算子（如 `AggTable`、`SortShuffleRepartitioner`、`ExternalSorter`、`BroadcastJoin` 哈希表构建等）都实现 `MemConsumer` Trait（`native-engine/auron-memmgr/src/mem_manager.rs:159-235`），并在内存中注册到全局 `MemManager`。

最精彩的部分在于 Auron 如何判断“该不该溢写、选谁溢写、允许几个同时溢写”！打开 `native-engine/auron-memmgr/src/mem_manager.rs:96-120` 和 `runtime_spill_coordinator.rs:99-146`，可以看到一套极其成熟的**双视角水位 + 三区间调度**机制：

1. **双视角水位（取两者最大值）**：
   - **逻辑水位（`logical_watermark`）**：`(MemManager.total_used + JVM DirectByteBuffer 用量) / MemManager.total`。注意这里把 JVM Direct Memory 也算进来了，防止 Netty/Arrow Java Direct Buffer 把堆外挤爆。
   - **物理水位（`physical_watermark`）**：通过 `procfs` 读取当前进程真实的常驻内存（RSS）并与 `get_proc_memory_limited() * process_memory_fraction` 比较，一旦超限直接拉满到 `1.0`，兜底防止任何未追踪的碎片分配触发容器 OOM Kill！
2. **三区间溢写策略（默认 `L1 = 0.8`，`L2 = 0.9`，最大并发溢写数 = 2）**：

| 水位区间 | 策略动作 | 工程意图 |
| :--- | :--- | :--- |
| `watermark < L1 (0.8)` | `SpillAction::DoNotSpill` | 内存充裕，零溢写开销，全力冲吞吐 |
| `L1 (0.8) <= watermark < L2 (0.9)` | 若当前无正在溢写的消费者，则选出**内存占用最大的单个可溢写消费者**触发 `DoSpill` | 精准“放血”最大户，避免小算子频繁产生大量小溢写文件 |
| `watermark >= L2 (0.9)` | 若正在溢写数 `< num_max_spilling_consumers`，当前上报者立即 `DoSpill`；否则返回 `WaitAndRetry(oneshot)` 挂起等待 | 紧急限流，防止所有并发 Task 同时溢写把磁盘 IO 打挂，同时阻止内存继续上涨 |

```rust
// native-engine/auron-memmgr/src/runtime_spill_coordinator.rs:119-146（节选）
let watermark = <D as RuntimeWatermarkEvaluator<D>>::watermark();
if watermark < self.watermark_l1 {
    state.spilling_consumers.clear();
    return SpillAction::DoNotSpill;
}
if watermark < self.watermark_l2 {
    if !state.active_consumers.is_empty() {
        return SpillAction::DoNotSpill;
    }
    // 水位在 L1~L2 之间：动态选举当前占用最大的可溢写大户执行溢写
    state.spilling_consumers.clear();
    elect_largest_spillable_consumer::<D>(&mut state.spilling_consumers);
    return if state.spilling_consumers.iter()
        .any(|elected| weak_ptr_eq(elected, consumer_info))
    {
        SpillAction::DoSpill
    } else {
        SpillAction::DoNotSpill
    };
}
// 水位 >= L2：受限于最大并发溢写数，超出则通过 oneshot channel 异步挂起等待
if state.active_consumers.len() >= self.num_max_spilling_consumers {
    return Self::park_reporter(&mut state);
}
SpillAction::DoSpill
```

---

### 4. 两级联动溢写：与 Spark `TaskMemoryManager` 协同作战

在传统认知里，“溢写（Spill）”就意味着写磁盘。但在 Auron 跑 Spark 作业时，你会发现一个反直觉的现象：**很多算子在 `spark.executor.memory` 设了 4G，却因为大部分计算都在 Rust 堆外跑，JVM 堆内执行内存池其实是空着的！**

Auron 敏锐地抓住了这个机会，设计了**“堆外 -> JVM 堆内 -> 本地磁盘”两级溢写架构**：

1. 当 Rust 算子需要溢写时，调用 `try_new_spill(&spill_metrics)`（`native-engine/auron-memmgr/src/spill.rs:89-102`）。
2. 它先通过 JNI 询问 `SparkOnHeapSpillManager.isOnHeapAvailable()`：只要 Spark `onHeapExecutionMemoryPool` 和 JVM 堆总使用率都低于阈值（默认 `spark.auron.onHeapSpill.memoryFraction`），就创建一个 **`OnHeapSpill`**，把 LZ4/Zstd 压缩后的字节流写入 JVM 堆内缓冲区——**全程内存拷贝，零磁盘 IO**！
3. `SparkOnHeapSpillManager` 本身继承自 Spark 的 `MemoryConsumer(..., MemoryMode.ON_HEAP)`（`spark-extension/src/main/scala/org/apache/spark/sql/auron/memory/SparkOnHeapSpillManager.scala:38-44`）。一旦 JVM 堆内执行内存也紧张，Spark 的 `TaskMemoryManager` 会自动回调 `SparkOnHeapSpillManager.spill(size, trigger)`，按溢写块体积**从大到小排序**（避免产生大量碎文件）刷写到本地磁盘！
4. 如果一开始 JVM 堆内就已满（或在 Driver 端运行），`try_new_spill` 则直接创建 `FileSpill`，由 Rust 直接写临时文件到 Spark 本地目录。

```rust
// native-engine/auron-memmgr/src/spill.rs:89-102
pub fn try_new_spill(spill_metrics: &SpillMetrics) -> Result<Box<dyn Spill>> {
    if !is_jni_bridge_inited() {
        // Driver 端或单测环境：直接落本地临时文件
        Ok(Box::new(FileSpill::try_new(spill_metrics)?))
    } else {
        // Executor 端优先检查 JVM 堆内执行内存是否充裕
        let hsm = jni_call_static!(JniBridge.getTaskOnHeapSpillManager() -> JObject)?;
        if jni_call!(AuronOnHeapSpillManager(hsm.as_obj()).isOnHeapAvailable() -> bool)? {
            Ok(Box::new(OnHeapSpill::try_new(hsm, spill_metrics)?))
        } else {
            // 堆内已满时无缝降级为 Rust 直接写盘
            Ok(Box::new(FileSpill::try_new(spill_metrics)?))
        }
    }
}
```

```scala
// spark-extension/src/main/scala/org/apache/spark/sql/auron/memory/SparkOnHeapSpillManager.scala:38-44, 156-182（节选）
class SparkOnHeapSpillManager(taskContext: TaskContext)
    extends MemoryConsumer(
      taskContext.taskMemoryManager,
      taskContext.taskMemoryManager.pageSizeBytes(),
      MemoryMode.ON_HEAP)
    with OnHeapSpillManager {

  // Spark TaskMemoryManager 在堆内内存不足时回调此方法，将缓冲在堆内的溢写块刷盘
  override def spill(size: Long, trigger: MemoryConsumer): Long = {
    if (trigger != this && memUsed * 2 < this.taskMemoryManager.getMemoryConsumptionForThisTask) {
      return 0L
    }
    var totalFreed = 0L
    synchronized {
      // 优先刷写体积最大的 spill，避免生成大量小文件
      val sortedSpills = spills.seq.sortBy(0 - _.map(_.memUsed).getOrElse(0L)).iterator
      while (sortedSpills.hasNext && totalFreed < size) {
        sortedSpills.next() match {
          case Some(spill) if spill.memUsed > 0 =>
            totalFreed += spill.spill(trigger)
          case _ =>
        }
      }
    }
    totalFreed
  }
}
```

---

## 小结

Auron 在跨语言运行时基础设施上展现出了极高的工程成熟度：
- `auron-jni-bridge` 用线程绑定 `JNIEnv` + `LocalRef` RAII + 类/方法缓存宏，把 JNI 的性能与安全隐患降到最低；
- 双向 Arrow FFI 让 JVM 与 Rust 之间的列存交付真正做到零拷贝；
- `auron-memmgr` 结合逻辑水位、进程物理 RSS 水位与两级联动溢写（堆外 -> JVM 堆内 -> 磁盘），既把闲置的 JVM 堆内内存变废为宝，又彻底纳入了 Spark `TaskMemoryManager` 的统一风控体系。

底层通信和内存底座已经稳如磐石，下一篇我们进入最核心的计算引擎层：[04-custom-datafusion-operators-and-spark-compat.md](04-custom-datafusion-operators-and-spark-compat.md)，看看 Auron 为何在 DataFusion 之上重写了 HashJoin、SortMergeJoin、AggExec 等关键算子，以及它是如何精准对齐 Spark SQL 语义的。


---

<a id="part-4"></a>

## 04. 自定义 DataFusion 算子与 Spark SQL 语义兼容

## 先用大白话理解：既然基于 DataFusion，为什么 Auron 要重写几乎所有核心算子？

打开 `native-engine/auron-planner/src/planner.rs:62-96`，你会惊讶地发现：Auron 并没有直接复用 DataFusion 上游自带的 `HashJoinExec`、`SortMergeJoinExec`、`AggregateExec` 或 `SortExec`，而是把几乎所有核心物理算子都在 `native-engine/datafusion-ext-plans/` 里重新实现了一遍！同时，在根目录 `Cargo.toml:200-233` 中，它还通过 `[patch.crates-io]` 引入了定制分支的 `datafusion`（`v55.2.0-auron`）和 `arrow-rs`（`v59.2.0-auron`）。

为什么不直接用现成的上游算子？这背后是**大规模 Spark 生产集群的真实痛点**：

1. **内存管理模型不匹配**：上游 DataFusion 算子绑定了 DataFusion 自己的 `MemoryPool` 和 `DiskManager`，而 Auron 需要所有重算子实现自己的 `MemConsumer` Trait，接入双水位协调器与“堆外 -> JVM 堆内 -> 磁盘”两级溢写体系。
2. **Spark 语义的微妙差异**：Spark SQL 有大量和标准 ANSI SQL / DataFusion 不一致的边角语义，比如 `NaN` 相等性、`-0.0` 与 `+0.0` 归一化、Null-Aware Anti Join、`ExistenceJoin`、Decimal 溢出检查、`Murmur3Hash` 分区哈希、以及 `Partial Skipping`（局部聚合基数太高时直接跳过哈希聚合，减少无效 CPU 消耗）。
3. **极端数据形态的稳定性优化**：生产环境中常见“小表广播估算偏小导致实际 Broadcast 构建端几百 MB”或“宽表 100+ 列参与 Join/Shuffle”。Auron 为此专门实现了 **Broadcast 端预建 HashMap**、**分桶 Hybrid Join 自动退化**、**LazyBatch 延迟物化**（避免无用列过早复制）以及**原位 JVM UDF/UDAF 融合回调**。

---

## 核心源码导读

### 1. 自定义算子家族全景：`datafusion-ext-plans`

Auron 的自定义物理算子集中在 `native-engine/datafusion-ext-plans/src/`，均实现 DataFusion 标准的 `ExecutionPlan` Trait，并通过 `ExecutionContext` 统一管理指标、任务取消与批合并。主要核心算子如下：

| 算子类别 | 源码文件 | 核心增强点（相比上游 DataFusion） |
| :--- | :--- | :--- |
| **聚合算子** | `agg_exec.rs`、`agg/agg_table.rs`、`agg/acc.rs` | 支持 Partial Skipping、原始类型特化哈希表（`AggPrimHashMap` / `AggBinaryHashMap` / `AggRowBasedHashMap`）、基数排序外部归并溢写、支持原位 `SparkUDAFWrapper` |
| **Hash / Broadcast Join** | `broadcast_join_exec.rs`、`broadcast_join_build_hash_map_exec.rs` | 广播阶段预构建原生 `JoinHashMap`；构建端超限时自动切分桶（`BucketRepartitioner`）退化为 **Hybrid Join**；支持 `ExistenceJoin`、`NullAwareAntiJoin` 与保序模式 |
| **SortMergeJoin** | `sort_merge_join_exec.rs`、`joins/smj/` | 完整支持 Spark 全部 9 种 JoinType（含 `ExistenceJoin`）、基于 `StreamCursor` 的双指针流式归并、带残余过滤条件（`JoinFilter`）支持 |
| **外部排序与 Shuffle** | `sort_exec.rs`、`shuffle_writer_exec.rs`、`rss_shuffle_writer_exec.rs` | 全链路接入 `MemConsumer` 两级溢写；Shuffle 写出采用紧凑压缩 IPC 格式，原生支持 RSS（Celeborn / Uniffle） |
| **窗口与展开** | `window_exec.rs`、`expand_exec.rs`、`generate_exec.rs` | 独立实现 `RowNumber`/`Rank`/`DenseRank`/`Lead`/`NthValue`/`PercentRank`/`CumeDist` 处理器；支持 `Explode` 与 `SparkUDTFWrapper` |
| **列式扫描与写出** | `parquet_exec.rs`、`orc_exec.rs`、`parquet_sink_exec.rs`、`orc_sink_exec.rs` | 对接 Hadoop `FileSystem`（通过 JNI `FSDataInputWrapper`）、支持 Parquet 统计信息与 Decimal 范围裁剪、原生 ORC 读写 |

---

### 2. 深度剖析 `AggExec`：Partial Skipping、特化哈希表与两级溢写

聚合（`GROUP BY`）是数仓查询里最吃内存和 CPU 的算子之一。打开 `native-engine/datafusion-ext-plans/src/agg_exec.rs` 和 `native-engine/datafusion-ext-plans/src/agg/agg_table.rs`，可以看到 Auron 为聚合算子做的四层精细优化：

1. **按 Key 类型分派特化哈希表**：在 `native-engine/datafusion-ext-plans/src/agg/` 下，Auron 针对不同分组键提供了 `agg_prim_hash_map.rs`（单列基础数值类型）、`agg_binary_hash_map.rs`（字符串/二进制）、`agg_row_based_hash_map.rs`（多列复合 Key，编码为 `OwnedKey = SmallVec<u8, 24>`，栈上内联 24 字节减少堆分配）。
2. **Partial Skipping（局部聚合智能跳过）**：在两阶段聚合的 Partial 阶段，如果输入数据的分组基数极高（几乎每行都是唯一 Key），强行建哈希表既省不下 Shuffle 流量又疯狂占内存。`AggTable::process_input_batch` 会在两个条件下主动抛出 `AGG_TRIGGER_PARTIAL_SKIPPING` 信号，让 `AggExec` 切换为直通模式直接吐出数据：
   - 内存使用率超过 80% 且开启 `partial_skipping_skip_spill`；
   - 处理行数达到阈值后，去重压缩率低于设定门槛（`check_trigger_partial_skipping()`）。
3. **基于基数排序（Radix Sort）的可溢写外部归并**：当 Final 聚合或不可跳过的聚合触发 `MemConsumer::spill()` 时，`AggTable` 用 `radix_sort_by_key` 对内存里的聚合状态按 Key 排序并压缩写入 `Spill`（优先写 JVM 堆内，满了写盘），最后用多路归并队列（`RadixQueue`）流式输出最终结果。
4. **Raw Accumulator 访问优化 & 原位 UDAF**：不仅用原始累加器访问器（raw accumulator accessors）消除虚函数调用和装箱开销，还在遇到自定义 Spark UDAF 时通过 `SparkUDAFWrapper`（带独立 UDAF 内存追踪器）原位完成聚合。

```rust
// native-engine/datafusion-ext-plans/src/agg/agg_table.rs:102-138
pub async fn process_input_batch(&self, input_batch: RecordBatch) -> Result<()> {
    let mut in_mem = self.in_mem.lock().await;

    // 1. 将新批次更新进内存聚合表（Hashing 态或 Merging 态）
    match &mut in_mem.data {
        InMemData::Hashing(hashing_data) => hashing_data.update_batch(input_batch)?,
        InMemData::Merging(merging_data) => merging_data.add_batch(input_batch)?,
    }

    // 2. Partial Skipping 策略一：内存使用率 > 80% 时直接跳过 Partial 聚合避免无效溢写
    if self.agg_ctx.partial_skipping_skip_spill
        && self.mem_used_percent() > 0.8
        && self.agg_ctx.supports_partial_skipping
    {
        return df_execution_err!("AGG_TRIGGER_PARTIAL_SKIPPING");
    }

    // 3. Partial Skipping 策略二：基数过高、聚合收益低时跳过 Partial 聚合
    if in_mem.num_records() >= self.agg_ctx.partial_skipping_min_rows
        && in_mem.check_trigger_partial_skipping()
    {
        return df_execution_err!("AGG_TRIGGER_PARTIAL_SKIPPING");
    }

    // 4. 向全局 MemManager 上报内存增量，水位超限时自动触发 spill()
    let mem_used = in_mem.mem_used();
    drop(in_mem);
    self.update_mem_used(mem_used).await?;

    // 5. 若包含 JVM UDAF，同步检查 UDAF 内存追踪器
    if let Some(udaf_mem_tracker) = self.agg_ctx.get_udaf_mem_tracker()
        && !udaf_mem_tracker.update_used()?
    {
        self.spill().await?;
    }
    Ok(())
}
```

---

### 3. 深度剖析 `BroadcastJoinExec` 与 `SortMergeJoinExec`

#### BroadcastJoin 的两大杀手锏：预建 HashMap + Hybrid 分桶防 OOM

在普通 Spark 或基础向量化引擎里，BroadcastHashJoin 通常由每个 Executor 收到小表数据后各自构建哈希表。而 Auron 走得更远：

1. **广播端预建原生 HashMap（`BroadcastJoinBuildHashMapExec`）**：在 `BroadcastExchange` 阶段，Auron 就直接调用 `BroadcastJoinBuildHashMapExec`（`native-engine/datafusion-ext-plans/src/broadcast_join_build_hash_map_exec.rs:56-120`），把小表数据连同哈希索引一起编码成标准 Arrow 批次（`join_hash_map_schema`）广播出去。Executor 收到后可以直接反序列化并缓存（通过 `cached_build_id` 在同一 Executor 的多个 Task 间共享），极大减少重复构建 CPU 与内存消耗。
2. **大构建端自动退化为分桶 Hybrid Join**：万一广播端（或 `ShuffledHashJoin` 构建端）实际数据量超出内存限制怎么办？Auron 在 `broadcast_join_exec.rs` 里引入了 `BucketRepartitioner`（见 `joins/bucket_repartitioner.rs` 和 `joins/bucketed_group.rs`），把构建端和探测端按 Hash 分成固定桶（`NUM_BUCKETS`）逐桶溢写并分别完成内存 Hash Join！同时结合第 02 篇提到的 `required_reserved_order` 标志，当下游算子依赖探测端行序时，自动附加行号保序。

```rust
// native-engine/datafusion-ext-plans/src/broadcast_join_exec.rs:98-121
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuildInput {
    Local,            // ShuffledHashJoin：本地流构建
    BroadcastHashMap, // 广播端已通过 BroadcastJoinBuildHashMapExec 预建好哈希表
    BroadcastRows,    // Identity 广播：直接消费广播过来的原始 Arrow 批次
}

#[derive(Debug)]
pub struct BroadcastJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    join_type: JoinType,
    broadcast_side: JoinSide,
    schema: SchemaRef,
    build_input: BuildInput,
    cached_build_id: Option<String>, // Executor 级共享缓存键，避免同节点多 Task 重复建表
    is_null_aware_anti_join: bool,   // 支持 Spark 特有的 Null-Aware Left Anti Join
    join_filter: Option<JoinFilter>, // 支持非等值残余 Join 条件
    // 即使退化为分桶 Hybrid Join，也保证保留探测端原始行序
    required_reserved_order: bool,
    metrics: ExecutionPlanMetricsSet,
    props: OnceCell<Arc<PlanProperties>>,
}
```

#### SortMergeJoinExec：面向宽表的列裁剪与流式双指针

在 `native-engine/datafusion-ext-plans/src/sort_merge_join_exec.rs:147-160`，Auron 实现了完整的 `SortMergeJoinExec`，并支持 `execute_optimized(..., projection)`——即上游 `ProjectExec` 可以把所需列索引直接下推给 Join，让 `JoinProjection` 在构建输出批次时跳过所有不被下游使用的列，配合 `StreamCursor`（`joins/stream_cursor.rs`）按批流式推进左右两路有序输入，内存占用恒定且支持 Spark 的 `ExistenceJoin` 等全部 9 种 Join 语义。

---

### 4. Spark SQL 表达式、扩展函数与原位 UDF 融合回调

在表达式与函数层，Auron 分为三层来确保 100% 对齐 Spark（并兼顾 Flink）：

1. **定制表达式（`native-engine/datafusion-ext-exprs/`）**：
   包含 `TryCastExpr`（严格遵循 Spark `ANSI` / 非 `ANSI` 转换规则）、`GetIndexedFieldExpr`、`GetMapValueExpr`、`NamedStructExpr`、`BloomFilterMightContainExpr`（支持 Spark 3.3+ 动态布隆过滤器下推）、`SparkPartitionIdExpr`、`SparkMonotonicallyIncreasingIdExpr`、`SparkRandnExpr` 等。
2. **多引擎前缀函数库（`native-engine/datafusion-ext-functions/src/lib.rs:53-120`）**：
   所有引擎专有函数按引擎名加前缀命名，使用 `OnceLock` 单例缓存避免重复分配：
   - Spark 侧：`Spark_NullIf`、`Spark_CheckOverflow`、`Spark_Murmur3Hash`、`Spark_GetJsonObject`（底层对接了 `sonic-rs` 高性能 JSON 提取）、`Spark_NormalizeNanAndZero`、完整的 `Spark_Date*` / `Spark_Array*` / `Spark_Map*` / `Spark_BrickhouseArrayUnion` 集合；
   - Flink 侧：`Flink_UnixTimestamp`、`Flink_UnixTimestampNow` 等；
   - 同时也在 `Cargo.toml:143` 引入了上游 `datafusion-spark` 复用通用 Spark 函数。
3. **杀手级特性——`SparkUDFWrapperExpr` 原位回调与 `grouped_fused` 融合代码生成**：
   在真实企业数仓中，SQL 里经常夹杂 1～2 个历史遗留的 Java/Hive UDF。如果因为这一个 UDF 就把整条 `Project` -> `Filter` -> `Agg` 链路全退回 JVM，加速比会断崖式下跌。
   Auron 的 `SparkUDFWrapperExpr`（`native-engine/datafusion-ext-exprs/src/spark_udf_wrapper.rs:50-75`）允许原生流水线**原地不退回**：仅把该 UDF 依赖的输入列通过 Arrow FFI 传给 JVM 侧的 `AuronUDFWrapperContext` 计算，再把结果列零拷贝导回 Rust 继续跑后面的向量化算子！
   更进一步，从 `Callback::Fused` 枚举可以看到，当 `spark.auron.udf.fallback.evalMode=grouped_fused` 开启时，相邻的多个 JVM 回退表达式会被融合成一次 JNI 往返，并在 JVM 侧通过 Java 代码生成直接读写 Arrow 向量（甚至支持公共子表达式消除 `use_subexpression_elimination`），把跨界开销压缩到极致。

```rust
// native-engine/datafusion-ext-exprs/src/spark_udf_wrapper.rs:50-75
#[derive(Clone, PartialEq, Eq, Hash)]
enum Callback {
    Scalar(Arc<Vec<u8>>), // 单个序列化的 Spark 表达式（解释执行模式）
    Fused {
        members: Arc<[FusedMember]>,       // 多个相邻回退表达式融合为单次 JNI 调用
        use_subexpression_elimination: bool, // 启用子表达式消除，共享计算结果
    },
}

pub struct SparkUDFWrapperExpr {
    callback: Callback,
    fusion_options: Option<(u32, bool)>,
    pub return_type: DataType,
    pub return_nullable: bool,
    pub params: Vec<PhysicalExprRef>, // 仅提取 UDF 真正需要的输入列
    pub import_schema: SchemaRef,
    pub params_schema: OnceCell<SchemaRef>,
    jcontext: OnceCell<GlobalRef>,    // 缓存 JVM 侧 AuronUDFWrapperContext 实例
    expr_string: String,
}
```

---

## 小结

Auron 在算子与表达式层展现出的是一种极致的“生产实用主义”：
- 以 DataFusion 的 `ExecutionPlan`、`PhysicalExpr` 和 Arrow 内存布局为骨架，但针对 Spark 生产痛点果断重写核心重算子；
- 用 Partial Skipping、广播端预建 HashMap、分桶 Hybrid Join 退化、LazyBatch 投影下推，把大规模 ETL 常见的 OOM 和倾斜场景一一封堵；
- 用 `SparkUDFWrapperExpr`（含 `grouped_fused` 代码生成）打破了“一粒老鼠屎（一个 UDF）坏了一锅粥（整段计划回退 JVM）”的魔咒。

算子层看完了，但分布式计算绕不开最重、最容易出故障的环节——**Shuffle**。下一篇：[05-native-shuffle-rss-celeborn-and-spilling.md](05-native-shuffle-rss-celeborn-and-spilling.md)，我们深入 Auron 的原生列式 Shuffle、Apache Celeborn / Uniffle 远程 Shuffle 集成，以及全链路磁盘溢写设计。


---

<a id="part-5"></a>

## 05. 原生列式 Shuffle、RSS（Celeborn / Uniffle）与外部溢写设计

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


---

<a id="part-6"></a>

## 06. Apache Auron vs Apache DataFusion Comet 深度对比与架构启示

## 先用大白话理解：同样是“Rust + DataFusion 给 Spark 加速”，为什么长成两副模样？

在开源大数据社区里，很多人第一次看到 **Apache Auron**（原 Blaze）和 **Apache DataFusion Comet** 时都会疑惑：两者都是 Apache 项目，底层都用 Rust + Apache Arrow + Apache DataFusion，前端都通过 `SparkSessionExtensions` 拦截 Spark 物理计划、用 Protobuf 序列化过 JNI——**它们到底有什么本质区别？**

把两个仓库（`repos/auron` 与 `repos/datafusion-comet`）放在一起对照源码读完，答案其实非常清晰：**这是两种完全不同的系统演进哲学**。

- **Apache DataFusion Comet 是“上游优先派（Upstream-First）”**：它诞生于 DataFusion 社区内部，目标是把 DataFusion 本身打磨成能直接加速 Spark 的标准组件。因此 Comet 尽可能**直接复用 DataFusion 上游算子**（`HashJoinExec`、`AggregateExec`、`SortExec`、`ParquetExec` 等）和上游 `MemoryPool` / `DiskManager`，把 Spark 兼容函数持续反哺进 `datafusion-spark`，自身只在 `native/operators/` 保留少量胶水算子（如 `expand`、`explode`、`rank_limit`、`sample`）。
- **Apache Auron 是“生产实用派（Production-Hardened Fork/Extension）”**：它最早脱胎于超大规模互联网生产集群（原 Blaze），首要目标是**在 TB/PB 级真实数仓作业里稳跑不 OOM、少回退、兼容复杂 UDF 和远程 Shuffle**。因此 Auron 把 DataFusion 当作“脚手架与基础设施”，果断通过 `[patch.crates-io]` 维护定制分支（`v55.2.0-auron` / `arrow-rs v59.2.0-auron`），在 `native-engine/datafusion-ext-plans/` 里重写了几乎全部核心物理算子，并自研了双水位内存协调器、两级溢写（堆外 -> JVM 堆内 -> 磁盘）以及多引擎 SPI。

---

## 全维度源码级横向对比

| 对比维度 | Apache Auron (`10.0.0-SNAPSHOT`) | Apache DataFusion Comet (`1.3.0`) | 核心权衡 |
| :--- | :--- | :--- | :--- |
| **与上游 DataFusion 关系** | 维护定制分支 `dev/vendors/packages/datafusion`（`v55.2.0-auron`）与 `arrow-rs`，深度定制 | 紧跟上游 `datafusion` / `arrow` crates，积极将 Spark 特性反哺到上游 `datafusion-spark` | Auron 演进自由度高但有升级合并成本；Comet 享受上游红利但受限于上游演进节奏 |
| **物理算子实现策略** | `datafusion-ext-plans/` 几乎全套自研（`AggExec`、`BroadcastJoinExec`、`SortMergeJoinExec`、`SortExec`、`WindowExec`、`ParquetExec`、`OrcExec` 等） | 尽量复用上游 DataFusion 算子，仅在 `native/operators/` 补充少量 Spark 专有算子 | Auron 可深度定制 Hybrid Join、Partial Skipping、LazyBatch；Comet 代码体量更轻量 |
| **计划转换与成本剪枝** | `AuronConvertStrategy` 两阶段打标（试转换 + 排序约束传播 + `removeInefficientConverts` 成本剪枝）+ Spark UI 诊断页 | `CometSparkSessionExtensions`（`CometScanRule` / `CometExecRule`）+ `CometColumnarToRow` / `CometSparkToColumnar` | Auron 对“避免负优化”和“保序约束”的静态分析非常细致 |
| **JVM UDF / 表达式回退** | 支持**原位回调 JVM**（`SparkUDFWrapperExpr`），支持 `interpreted` 与 `grouped_fused` Java 代码生成；同时支持原位 UDAF/UDTF | 不支持的表达式通常导致整个父算子回退到 JVM Spark 执行 | 含大量历史 Java/Hive UDF 的老数仓，Auron 的加速覆盖率优势明显 |
| **BroadcastJoin 架构** | 在 `BroadcastExchange` 阶段通过 `BroadcastJoinBuildHashMapExec` **预建原生 HashMap 广播**；构建端过大时自动退化为分桶 **Hybrid Join** | 复用 Spark 广播流程，在 Executor 侧构建 DataFusion `HashJoinExec` | Auron 减少 Executor 重复建表开销且能扛住统计估算偏小引起的构建端膨胀 |
| **内存管理与溢写架构** | 禁用 DataFusion `DiskManager`；自研 `MemManager` + 双水位（L1=0.8 / L2=0.9 + 进程 RSS）+ **堆外 -> JVM 堆内 -> 磁盘**两级溢写 | 实现 DataFusion `MemoryPool`（`unified_pool` / `fair_pool` 对接 Spark `TaskMemoryManager`），通过 DataFusion `DiskManager` 直接落盘 | Auron 能“借用”闲置 JVM 堆内内存缓冲溢写，减少磁盘 IO 并防容器 RSS OOM |
| **原生 Shuffle 与 RSS** | 自研紧凑压缩 IPC 格式；`BlockObject` 三级零拷贝直读；一等公民支持 **Celeborn (0.5/0.6)** 和 **Uniffle**（Spill 即直推远程） | `native/shuffle/` 支持 Native / Columnar Shuffle 及逐步演进的 RSS 能力 | Auron 的 RSS 适配久经超大规模存算分离集群检验 |
| **表格式与文件格式** | 原生 Parquet + **原生 ORC** 读写；`thirdparty/` 通过 `AuronConvertProvider` SPI 支持 **Iceberg / Hudi / Paimon** | 强于 Parquet（支持 Native DataFusion Scan 及 Iceberg-rust 集成），ORC 支持相对较弱 | 传统 Hive ORC 数仓与 Paimon/Hudi 生态下 Auron 开箱即用度更高 |
| **多引擎路线图** | `auron-core` 定义引擎无关 SPI `AuronAdaptor`，已内置 **`auron-flink-extension`** 支持 Flink 流批融合执行 | 专注服务 **Apache Spark** | Auron 正在向“通用大数据原生执行内核”演进 |

---

## 深入拆解四个最关键的架构分歧

### 1. 算子层：借壳上市 vs 深度重写

Comet 选择直接站在 DataFusion 肩膀上：上游 DataFusion 每发一个版本，Comet 就能自动获得更快的 Parquet 过滤、更优的 `HashJoinExec` 或 SIMD 内核，维护负担小得多。但硬币的另一面是，Spark 有很多极其特殊的行为（例如 `ExistenceJoin`、Partial Aggregation 基数过高时的动态跳过、广播表实际远超 `autoBroadcastJoinThreshold` 时的防 OOM 退化），把这些强耦合 Spark 历史包袱的逻辑塞进通用查询引擎 DataFusion 上游往往很难达成社区共识。

Auron 的选择很干脆：**保留 DataFusion 的 `ExecutionPlan` Trait、`SendableRecordBatchStream` 异步流模型和 Arrow 内存底座，核心重算子自己握在手里**。代价是每次升级上游 DataFusion（如升级到 `v55.2.0`）都需要同步 rebase 定制补丁；收益则是可以毫不妥协地实现分桶 Hybrid Join、Raw Accumulator 访问优化和 LazyBatch 延迟物化。

### 2. 内存与溢写：统一记账 vs 两级借内存

在内存管理上，Comet 的 `CometUnifiedMemoryPool` 走的是“最符合 Spark 教科书规范”的路线：每次 DataFusion 算子向 `MemoryPool` 申请内存，就通过 JNI 同步向 Spark `TaskMemoryManager` 记账；申请不到就触发 DataFusion 自己的 `DiskManager` 写本地盘。这条路线概念干净，但存在两个实战细节：一是频繁细粒度内存申请不能每次都过 JNI（需要批次缓冲），二是如果用户给 JVM 堆配了较大内存，Native 侧压力大时只能干看着 JVM 堆空闲、自己硬着头皮写磁盘。

Auron 则把视角拉高到了**整个容器进程**：
- 监控层同时盯着“Rust 逻辑内存 + JVM DirectByteBuffer + 操作系统 `procfs` 进程 RSS”，防止任何漏记账导致容器被杀；
- 调度层用 L1/L2 双水位 + 最大并发溢写数（默认 2），避免高并发 Task 同时刷盘引发 IO 风暴；
- 执行层用 `SparkOnHeapSpillManager` 把 JVM 堆内空闲内存变成原生溢写的“L1 内存缓存层”，只有堆内也不够了才真正落盘。

### 3. 生态回退策略：整算子回退 vs 原位 UDF 融合

在 TPC-H / TPC-DS 基准测试里，SQL 全是标准内置函数，有没有 UDF 回调看不出差别。但真正把加速器推向企业生产数仓时，**90% 的阻拦都来自业务团队写的五花八门的 Hive/Spark Java UDF**。

Auron 的 `SparkUDFWrapperExpr` + `grouped_fused` 代码生成是一招极其实用的工程解：它承认“不可能把企业里几千个自定义 Java UDF 全用 Rust 重写”，于是把回退粒度从“算子级”缩小到“表达式级”，甚至把相邻多个回退表达式合并成一次 JNI 往返，保住了整条 Native 流水线的连续性。

### 4. 单引擎深耕 vs 多引擎抽象

Comet 的定位非常聚焦——做 Spark 生态最纯粹、最贴合 DataFusion 上游的加速器。而 Auron 通过 `auron-core` 抽离出 `AuronAdaptor` SPI、`AuronCallNativeWrapper`、`JniBridge` 和引擎无关的 `auron.proto`，已经在仓库中落地了 `auron-flink-extension`（用 `AuronStreamPlanner` + `AuronOperatorFusionProcessor` 拦截 Flink `ExecNodeGraph`）。如果你的公司同时维护庞大的 Spark 批处理与 Flink 流批集群，复用同一套 Rust 向量化内核和函数库在长期运维上极具吸引力。

---

## 给系统工程师的 5 条核心架构启示

精读完 Apache Auron 的源码，无论你以后是否亲自开发查询引擎，这 5 条实战经验都值得记进工程笔记：

1. **跨语言系统的边界必须极度克制且强类型**：Auron 把 JVM 与 Rust 之间的契约压缩到两样东西——**Protobuf（控制面：物理计划与配置）** 和 **Arrow C Data Interface（数据面：零拷贝列存指针）**，辅以 RAII `LocalRef` 和 `catch_unwind` panic 防火墙，这是所有混合语言系统（Java/Rust、Python/Rust、Go/C++）的黄金范式。
2. **用 `sync_channel(1)` 桥接异步流与同步迭代器**：面对“底层异步并发 + 上层同步拉取”的阻抗不匹配，容量为 1 的有界通道是最简单、最可靠的背压与流水线并行原语。
3. **性能优化不能只看局部算子，要算全局账**：`AuronConvertStrategy` 的 `removeInefficientConverts` 提醒我们，引入格式转换（行转列/列转行）时，如果加速收益小于转换开销就是负优化；同理，在 Celeborn RSS 写出时显式传 `skipCompress = true`，避免跨层重复压缩。
4. **防 OOM 必须兼顾“逻辑记账”与“物理兜底”**：仅靠应用层手动记账永远会有内存碎片和第三方库（如 Netty DirectBuffer、C/Rust 分配器）的盲区，引入 `procfs` 进程级 RSS 水位监控和并发溢写限流，是生产级数据系统从“能跑”到“稳跑”的分水岭。
5. **用 SPI 解耦内核与生态**：无论是多引擎适配（`AuronAdaptorProvider`）还是多湖仓表格式（`AuronConvertProvider`），通过标准 `ServiceLoader` 把易变的生态适配推到外围模块，才能让核心执行引擎保持长期整洁。

---

## 选型速查建议

- **优先考虑 Apache Auron**：你的生产集群有大量 **ORC 存量表**、重度依赖 **Hive/Java UDF**、已经部署 **Apache Celeborn / Apache Uniffle** 远程 Shuffle、经常遇到大宽表/数据倾斜 OOM，或希望一套原生内核同时探索 **Spark + Flink**。
- **优先考虑 Apache DataFusion Comet**：你的数仓以 **Parquet / Iceberg** 为主、SQL 以标准表达式为主，且希望高度贴合 Apache DataFusion 上游演进、以最低维护成本跟进社区最新特性。

如果你在阅读本系列文章时遇到任何陌生缩写或底层概念，欢迎随时翻阅下一篇：[glossary.md](glossary.md)（核心术语大白话词典）。


---

<a id="part-7"></a>

## Apache Auron 核心术语大白话词典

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

