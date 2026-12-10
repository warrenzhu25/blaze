# 01. 整体架构与原生执行模型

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
