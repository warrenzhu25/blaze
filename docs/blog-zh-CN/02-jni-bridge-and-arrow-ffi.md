# 第 02 篇：JVM 与 Rust 的零拷贝通道——Protobuf 计划下发、Arrow FFI 与异步背压流水线

上一篇我们看到，Auron 在 JVM 里把 Spark 物理计划树改写成了连续的 `NativeSupports` 算子树。但紧接着最硬核的系统工程问题摆在了面前：Spark Executor 是一个运行着数十个并发线程的标准 Java 进程，而真正执行向量化计算的 Auron 引擎，却是编译为动态链接库（Linux 下为 `libauron.so`，macOS 下为 `libauron.dylib`）的 Rust 原生机器码。

**Java 怎么把一棵包含几十个算子和复杂表达式的物理计划树，精准无损地交给 Rust？算出来的几百 GB 列式数据，又如何在两个内存管理机制截然不同的语言世界之间高速往返，同时做到零字节拷贝、永不发生 JNI 内存泄漏、也绝不因为 Rust 异常把整个 JVM 炸崩？**

这一篇，我们彻底拆解 Apache Auron 跨越 JVM 与 Rust 边界的底层大动脉。

---

## 一、零门槛前置背景：JNI、Arrow FFI 与推拉模型不匹配

如果你之前只写过 Java、Scala 或 Python，从未碰过 C/C++/Rust 的底层桥接，先花三分钟建立四个最核心的底层概念。

### 1. JNI（Java Native Interface）与“过安检”的固定成本

你可以把 JVM 堆内存和操作系统原生内存（Rust 侧）想象成两个紧邻但制度完全不同的保税区：JVM 保税区有垃圾回收器（GC）随时搬动对象位置，而 Rust 保税区的内存地址一旦分配就纹丝不动。**JNI** 就是两座保税区之间的官方海关通道：

- Java 声明 `native` 方法，直接调用动态库里以 `Java_包名_类名_方法名` 格式导出的 Rust/C 函数；
- Rust 也能通过 `JNIEnv` 指针反向回调 Java 对象的方法（例如读取 Hadoop 输入流、汇报内存水位或调用原位 Hive UDF）。

但每次穿过 JNI 边界，JVM 都必须执行线程状态切换、栈帧保护、安全点（Safepoint，JVM 暂停线程做 GC 等全局操作的检查点）检查与引用表登记，单次跨界调用开销大约在 **几十到上百纳秒**。如果每次只传 1 行数据：

- 处理 1 亿行数据，逐行过 JNI 仅“过安检”就要耗时 `10⁸ × 50 ns = 5 秒`，还不算参数编解码！
- 如果改为**按批（Batch）过 JNI**，每批 10000 行，1 亿行只需要跨界 **10000 次**，总跨界耗时仅 `10⁴ × 50 ns = 0.5 毫秒`——整整降低了 **10000 倍**！

因此，所有现代原生加速引擎都有一条铁律：**控制面一次性下发计划，数据面严格按批（Batch）跨界，绝不按行跨界**。

### 2. Apache Arrow 内存布局与 Arrow C Data Interface（零拷贝 FFI）

就算按批跨界，如果把 10000 行数据序列化成字节数组拷贝给对方，对方再反序列化成对象，依然会产生巨大的 CPU 与内存带宽浪费。

**Apache Arrow** 解决了“格式统一”的问题：它规定了各种数据类型在连续内存中的标准排布。举个例子，一列包含 4 个字符串 `["bj", null, "sh", "sz"]` 的 Arrow 列数组，在内存里由三块平铺的裸字节缓冲区组成：

1. **空值位图（Validity Bitmap）**：`[1, 0, 1, 1]`（第 2 个元素即下标 1 对应位为 0，采用 LSB 最低位优先编码，仅占 1 字节；Arrow 规范会对各缓冲区做 8 字节或 64 字节对齐填充）；
2. **偏移量缓冲区（Offsets Buffer，Int32）**：`[0, 2, 2, 4, 6]`（记录每个字符串在数据区的起止偏移）；
3. **数据缓冲区（Data Buffer，UTF-8）**：`"bjshsz"`（紧凑连续，无任何对象头和空洞）。

而 **Arrow C Data Interface**（业界简称 **Arrow FFI**）则在此基础上解决了“零拷贝交接”问题。它定义了两个极简的 C 语言结构体：

- **`ArrowSchema`**（描述列名、类型与可空性）；
- **`ArrowArray`**（仅存放行数、空值数、指向上述几个裸缓冲区的内存地址指针数组 `buffers`，以及一个 **`release` 函数指针回调**）。

跨语言传数据时，Rust 根本不需要拷贝 `"bjshsz"` 这块数据，只需要把 `FFI_ArrowArray` 这个只有几十字节的 C 结构体地址（一个 64 位整数 `i64`）通过 JNI 递给 Java。Java 的 Arrow 库调用 `Data.importIntoVectorSchemaRoot(...)` 将底层缓冲区的所有权**转移（Move）**到目标 `VectorSchemaRoot` 向量中直接原地读取；消费结束后，当导入的 **`VectorSchemaRoot`（及其内部向量）被关闭**时，底层才会触发那个 `release` 回调函数，精准通知 Rust 递减引用计数并释放堆外内存（`ArrowArray.close()` 本身只释放外壳结构体）。**整个跨界交付过程的数据拷贝量严格为 0 字节！**

### 3. 推拉模型阻抗不匹配：Spark 同步迭代器 vs Rust 异步流

第三个隐形门槛藏在并发模型里：

- **Spark Executor 任务线程是同步阻塞“拉取模型”**：每个 Task 跑在一条固定的 Java 线程上，通过 `Iterator[InternalRow]` 的 `hasNext()` / `next()` 一批批同步索要数据。
- **Rust DataFusion 是异步非阻塞“流式模型”**：底层依托 **Tokio** 异步运行时，算子输出的是 `SendableRecordBatchStream`（Rust `async Stream`），擅长把网络/磁盘 I/O 等待和 CPU 向量化计算异步交错起来。

如果让 Java 线程每次调用 `nextBatch()` 时才现唤醒 Rust 算子去读磁盘、解码、算完再返回，那么在 Java 处理批次（比如做列转行）时 Rust 就在干等，而 Rust 读磁盘时 Java 也在干等，完全浪费了流水线并行度。怎么优雅桥接这两种模型？答案就是 Auron 采用的 **`sync_channel(1)` 单槽背压流水线**。

---

## 二、控制面契约：一次性 Protobuf 物理计划下发

在每个 Spark Task 真正启动计算时，控制面只做一件干脆利落的事：**把整棵原生算子子树打包成一份紧凑的 Protobuf 二进制字节流，一次性送进 Rust**。

### 1. `auron.proto`：精确编码 27 种原生算子与 Spark 专属扩展

这份跨语言契约定义在 `auron.proto` 中（编译期同时生成 Java 类 `org.apache.auron.protobuf.*` 和 Rust Protobuf 编解码库 `prost` 的结构体）。它的顶层消息是 `TaskDefinition`，包含任务身份（`stage_id`、`partition_id`、`task_id`）以及一棵递归嵌套的 `PhysicalPlanNode` 树。

`PhysicalPlanNode` 用 `oneof` 精准覆盖了 Auron（截至 `10.0.0-SNAPSHOT`）支持的全部 **27 种物理算子**：

- **扫描与写入（6 种）**：`ParquetScanExecNode`、`OrcScanExecNode`、`KafkaScanExecNode`（面向 Flink 读取分布式消息队列 Kafka）、`ParquetSinkExecNode`、`OrcSinkExecNode`、`EmptyPartitionsExecNode`；
- **单机计算与变换（8 种）**：`ProjectionExecNode`、`FilterExecNode`、`AggExecNode`、`SortExecNode`、`WindowExecNode`、`ExpandExecNode`、`GenerateExecNode`、`LimitExecNode`；
- **多表连接（4 种）**：`SortMergeJoinExecNode`、`HashJoinExecNode`、`BroadcastJoinBuildHashMapExecNode`、`BroadcastJoinExecNode`；
- **跨界、Shuffle 与流水线辅助（9 种）**：`ShuffleWriterExecNode`、`RssShuffleWriterExecNode`、`IpcReaderExecNode`、`IpcWriterExecNode`、`FFIReaderExecNode`、`CoalesceBatchesExecNode`、`UnionExecNode`、`RenameColumnsExecNode`、`DebugExecNode`。

表达式层 `PhysicalExprNode` 除了常规算术、比较、逻辑、`Cast`、`CaseWhen`、`InList` 外，还为 Spark 保留了专属扩展编号，例如 `PhysicalSparkUDFWrapperExprNode`（编号 10000）、`PhysicalSparkScalarSubqueryWrapperExprNode`（编号 10001）以及支持 Spark 3.3+ 动态布隆过滤（Bloom Filter，用紧凑位图快速过滤掉必然不匹配数据的概率结构）下推的 `BloomFilterMightContainExprNode`（编号 20200）。

### 2. 进程级单例初始化与计划重建

当 Java 侧的 `AuronCallNativeWrapper` 首次调用 `JniBridge.callNative(nativeMemory, logLevel, this)` 进入 Rust 时，系统执行两层动作：

1. **进程级 `OnceCell`（Rust 线程安全的一次性延迟初始化容器）单例初始化（全 Executor 生命周期仅执行一次）**：
   - 初始化 Rust 日志框架（级别由 `spark.auron.native.log.level` 控制，默认 `info`）；
   - 调用 `JavaClasses::init(&env)`，一次性把所有跨语言反射用到的 Java 类引用与方法 ID 缓存进全局静态表；
   - 计算并初始化全局内存管理器：`MemManager::init((nativeMemory × spark.auron.memoryFraction) as usize)`；
   - 构建 DataFusion `SessionContext`，设置目标 `batch_size`（默认 10000），关闭 `parquet.schema_force_view_types` 保持与 Spark 标准 Arrow 字符串类型兼容，并**显式将 `DiskManagerMode` 设为 `Disabled`**（将所有溢写权收归 `auron-memmgr`）。
   - *进程级初始化须知*：由于 `OnceCell` 全局仅初始化一次，`MemManager` 的配额是以**首个进入原生执行的 Task** 传入的 `nativeMemory` 为准的；因此内存相关参数（`memoryFraction`、`batchSize`）必须在启动前通过 `SparkConf` 固定，无法在运行中途动态修改（在 Spark Local / Driver 模式下也会共用同一份单例）。
2. **Task 级计划重建与 Schema / 类型映射**：
   - Rust 将传入的 Java `native_wrapper` 升级为可跨线程长期存活的 `GlobalRef`（JNI 全局引用），回调其 `getRawTaskDefinition()` 拉取 Protobuf 字节数组并解码；
   - `PhysicalPlanner::create_plan()` 递归遍历 `PhysicalPlanNode` 树，将其还原为 DataFusion 的 `Arc<dyn ExecutionPlan>` 可执行算子树；
   - **Spark ↔ Arrow 类型映射**：基础整型/浮点、`Date32`、`Decimal128`（精度 ≤ 38）、微秒级 `Timestamp`（协调世界时 UTC 与无时区时间戳 NTZ 区分）、以及嵌套 `List` / `Map` / `Struct` 均可直接映射为 Arrow 类型；而 `CalendarInterval` 或自定义 `UDT`（User-Defined Type，用户自定义类型）等不兼容类型则在计划转换阶段直接触发回退。
   - 最后把创建好的 `NativeExecutionRuntime` 装箱（`Box::into_raw`）转为 `i64` 裸指针返回给 Java 保存，后续所有 `nextBatch(ptr)` 和 `finalizeNative(ptr)` 都凭这个句柄精准定位当前 Task 的原生运行时。

---

## 三、数据面与异步运行时：`NativeExecutionRuntime` 全链路拆解

控制面把算子树建好之后，数据面如何高效运转？我们看一张完整的双边交互时序图：

```text
  JVM 侧 (Spark 同步线程)          Rust 原生侧 (NativeExecutionRT)
  +-------------------------+     +----------------------------------+
  | AuronCallNativeWrapper  |     |                                  |
  | 1. callNative(...)      |---->| 2. 解码 Protobuf->ExecutionPlan  |
  |    保存 nativeRuntimePtr|<----|    启独立 Tokio Runtime          |
  +------------+------------+ ptr |    (on_thread_start 透传上下文)  |
               |                  |    后台 spawn 异步生产者任务     |
               v                  |         | (先一次 importSchema)  |
  +-------------------------+     |         v 异步拉取 RecordBatch   |
  | 3. 循环 loadNextBatch() |     |    [ sync_channel(1) 有界背压 ]  |
  |    调 nextBatch(ptr)    |---->| 4. recv() 取出 1 个 RecordBatch  |
  |                         |     |    包装为 StructArray            |
  | 5. 回调 importBatch(p)  |<----|    export_ffi_array() 导出指针   |
  |    导入 VectorSchemaRoot|0拷贝|                                  |
  |    关闭 root 触发release|---->| 6. 释放本批 Rust 堆外引用        |
  +------------+------------+     +----------------+-----------------+
               | 流结束返回 false                  |
               v                                   v
  +-------------------------+     +----------------------------------+
  | 7. close() ->           |---->| 8. 汇总原生 Metrics 回写 Spark UI|
  |    finalizeNative(ptr)  |     |    Box::from_raw 销毁并释放资源  |
  +-------------------------+     +----------------------------------+
```

这张图里有四个极其精妙的工程细节，正是 Auron 跑得又快又稳的根基：

### 1. 每 Task 独立 Tokio 线程池与上下文透传

Auron 为每个正在运行的 Task 创建一个独立的 Tokio 多线程运行时，其工作线程数由 `spark.auron.tokio.worker.threads.per.cpu`（默认 `1`）乘以 `spark.task.cpus`（默认 `1`）决定。这样严格按 Task 分配到的 CPU 核数配线程，避免在 64 核或 128 核大物理机上每个 Task 都起几十个线程引发灾难性的线程爆炸与上下文切换风暴。

但这里藏着一个极其容易踩坑的 JVM 暗礁：**Tokio 工作线程是 Rust 自己创建的 OS 原生线程，不是 Spark 线程池里的线程！** 当这些 Rust 线程回调 JVM 读取 HDFS（Hadoop 分布式文件系统）文件、执行 Java UDF 或访问 `SparkOnHeapSpillManager` 时，如果没有 Spark 的 `TaskContext`（存在 Java 线程局部变量 `ThreadLocal` 中）和正确的 `ContextClassLoader`（线程上下文类加载器），Hadoop/Spark 内部立刻就会报 `NullPointerException` 或 `ClassNotFoundException`！

Auron 的解法非常干净：在 `NativeExecutionRuntime::start` 阶段（此时仍在 Spark 的 JVM Task 线程上），Rust 先捕获当前线程的 `TaskContext` 和 `ContextClassLoader` 并升级为 `GlobalRef`；然后在构造 Tokio 运行时时注册 **`.on_thread_start(...)` 钩子**——每当一条新的 Tokio 工作线程诞生，第一件事就是自动把这两个对象绑定到自己的 JVM 线程上下文中。这样，哪怕在 1 线程/核的紧凑配置下，Tokio 线程里执行的阻塞 JNI 回调（如读取 Hadoop 文件流或原位 Java UDF）也能像普通 Spark 线程一样安全工作，同时避免多余线程竞争 CPU。

### 2. `sync_channel(1)`：双边流水线、背压与后台异常传播

Tokio 后台生产者任务先在流启动前**一次性导出 `FFI_ArrowSchema`** 回调 Java 的 `importSchema(ptr)`（整个 Task 复用同一份 `arrowSchema`，无需每批重复导出），随后持续循环调用 `AssertUnwindSafe(stream.next()).catch_unwind().await`，把算好的 `RecordBatch` 送入容量为 **1** 的同步有界通道 `std::sync::mpsc::sync_channel(1)`（实现**背压 Backpressure**，即下游消费变慢时向上游反向限流以防内存积压）：

- **流水线重叠与精确内存上界**：`SyncSender::send` 在通道满时会同步阻塞当前工作线程；因此在稳态下，系统中**在途峰值最多同时存在 3 个批次**（JVM 正在消费的 1 批 + 通道槽位里排队的 1 批 + 生产者已算完正阻塞在 `send` 中的 1 批）。既重叠了 I/O 解码与 JVM 消费延迟，又提供了刚性的内存上限；
- **区分正常结束、异常与任务取消**：当流正常耗尽时，生产者发送 `Ok(None)`，`nextBatch()` 据此返回 `false` 通知 Java 收尾；如果后台任务发生错误或 Panic，`catch_unwind` 捕获后通过错误通道 `err_sender` 上报，并立刻调用 `set_error()` 将异常写入 Java 侧 `AuronCallNativeWrapper`（`loadNextBatch` 的 `finally` 块会优先抛出该异常）；若 Spark 外部取消了任务（`is_task_running()` 返回 `false` 或 `is_finalizing` 置位），生产者立即退出循环停止计算。

### 3. Pull-with-Callback 的零拷贝所有权闭环

仔细看 `loadNextBatch` 的执行流，它是**“同步拉取 + 同调用栈内反向回调”**：

1. JVM 调 `JniBridge.nextBatch(ptr)`；
2. Rust 从 `batch_receiver.recv()` 取出 `RecordBatch`，将其整体包装成一个 `StructArray`（这样无论表有多少列，跨界都只需要传递**唯一一个** `FFI_ArrowArray` 结构体指针），然后立刻在同一调用栈内回调 Java 的 `AuronCallNativeWrapper.importBatch(ffiArrayPtr)`；
3. Java 侧在嵌套的 `try-with-resources` 中用 `ArrowArray.wrap(ffiArrayPtr)` 包装指针，再经 `Data.importIntoVectorSchemaRoot(arrowAllocator, ffiArray, root, ...)` 将底层缓冲所有权移交给 `VectorSchemaRoot` 并交由 `batchConsumer` 消费（因此 `batchConsumer` 必须在 `importBatch` 返回前完成消费或拷贝，不可保留失效引用）；
4. 离开内层 `try (VectorSchemaRoot root = ...)` 时，`root.close()` 关闭导入的向量并触发 Arrow C Data Interface 的 `release` 回调，归还 Rust 侧堆外引用计数；外层 `ffiArray.close()` 释放外壳结构体，随后 `importBatch` 返回，`nextBatch` 返回 `true`。

而在反向通道（JVM → Rust，`FFIReaderExec` 读取 `ConvertToNative` 产出的批次）中，流程完全镜像对称：Rust 侧在栈上分配一个空的 `FFI_ArrowArray`，把地址传给 Java 的 `ArrowFFIExporter.exportNextBatch(ptr)` 填充，再通过 `arrow::ffi::from_ffi_and_data_type` 零拷贝还原为 Rust `RecordBatch`。

### 4. 指标回传与确定性资源销毁

如果 Task 在执行中途被 Spark 调度器取消（例如 Speculation 推测执行胜出或作业被 Kill），或者某个算子报错，Auron 在 `NativeHelper.executeNativePlan` 中同时向 Spark `TaskContext` 注册了 `TaskCompletionListener` 和 `TaskFailureListener`，确保无论正常结束还是异常中止，都会可靠调用 `AuronCallNativeWrapper.close()` → `JniBridge.finalizeNative(ptr)`。

在 `finalizeNative` 中，Rust 会先停止 Tokio 运行时，再把整棵 `ExecutionPlan` 树采集到的所有原生指标（扫描行数、耗时、溢写字节数等）一次性通过 `update_metrics` 刷回 Spark `SQLMetric`，最后通过 `Box::from_raw(ptr)` 彻底销毁运行时释放全部内存。

---

## 四、打造“永不泄漏、永不崩 JVM”的 JNI 防火墙：`auron-jni-bridge`

直接手写底层 JNI 代码是无数跨语言项目的噩梦源头。Auron 专门抽出了 `auron-jni-bridge` Crate，用五道严密的安全护栏把 JNI 踩坑率压到了近乎为零：

### 1. `JavaClasses` 全局缓存：消灭高频反射开销

JNI 里按字符串名字调用 `FindClass("org/apache/...")` 和 `GetMethodID(...)` 非常昂贵。Auron 在进程首次 `callNative` 时，一次性查找并永久缓存了几十个高频 Java 类（`JniBridge`、`AuronCallNativeWrapper`、`AuronOnHeapSpillManager`、`RssPartitionWriterBase`、`ArrowFFIExporter` 等）的 `GlobalRef` 和方法 ID（`JMethodID`）。运行时每次跨界回调全部走无反射校验的 `call_method_unchecked`，耗时降至最低。

### 2. `THREAD_JNIENV` 线程局部永久挂载

Rust 线程要调用任何 JNI 方法，必须先向 JVM 注册（Attach）。如果每次回调都 Attach 再 Detach，开销极大。Auron 定义了 `thread_local! static THREAD_JNIENV`，任何 Tokio 工作线程第一次需要回调 Java 时，自动调用 `jvm.attach_current_thread_permanently()` 获取 `'static` 生命周期的 `JNIEnv` 并绑定 `ContextClassLoader`，后续整个线程生命周期零附加开销。

### 3. `LocalRef<'a>` RAII 守卫：根治永久挂载线程的局部引用泄漏

JNI 规范中，原生函数每返回一个 Java 对象（`JObject`），JVM 都会在当前线程的局部引用表里记一笔；虽然 HotSpot JVM 会动态扩容局部引用表，但局部引用通常只在原生函数返回 Java 栈帧时才统一回收。在 Auron 中，Tokio 工作线程是**永久挂载（`attach_current_thread_permanently`）且永不返回 Java 栈帧的**！如果在循环拉取几十万个批次时漏掉手动释放，局部引用就会无界累积导致持续内存泄漏甚至崩溃。

Auron 把每一个跨界返回的 `JObject` 都包裹进了 Rust 结构体 **`LocalRef<'a>`**，并为其实现 `Drop` Trait：一旦变量离开当前词法作用域，Rust 编译器自动插入 `env.delete_local_ref(self.0)`，从根源上消灭了局部引用泄漏。

### 4. `jni_map_error_with_env!`：Java 异常到 Rust `Result` 的无缝翻译

在 JNI 规则下，如果 Rust 回调的 Java 方法抛出了异常，Rust 必须立刻检查并调用 `exception_clear()`，否则在挂起异常状态下继续调用绝大多数 JNI 函数都属于未定义行为（在 JVM 严格 JNI 校验参数 `-Xcheck:jni` 下会直接触发致命错误）。Auron 的所有 `jni_call!` / `jni_call_static!` 宏内置了统一的异常翻译器：一旦捕获到 `Error::JavaException`，立刻提取 Java 异常对象、打印完整堆栈、清除 JVM 挂起异常状态，并将其封装为 `DataFusionError::External` 返回，使 Rust 代码可以用标准的 `?` 运算符优雅中断并向上传播错误。

### 5. `handle_unwinded_scope`：Rust Panic 绝对不可穿透 FFI 边界

反过来，如果 Rust 内部发生了 `panic!`（比如数组越界、除零或 `unwrap()` 失败），Rust 的栈展开（Unwinding）一旦穿透 `extern "system"` FFI 边界，在旧版 Rust 中属于未定义行为（UB，Undefined Behavior），在 Rust 1.81+ 中则会直接触发进程 `abort`——无论哪种结果，整个 Spark Executor 进程都会被瞬间杀死！

因此，Auron 在 `callNative`、`nextBatch`、`finalizeNative` 等全部 JNI 导出入口的最外层，都套上了 **`handle_unwinded_scope`**——底层调用 `std::panic::catch_unwind` 牢牢拦截一切 Rust Panic，提取 Panic 载荷与调用栈，转化为一条标准的 Java `RuntimeException` 抛回给当前 Spark Task！Spark 调度器拿到普通 Java 异常后，就能像处理普通业务报错一样优雅记录日志、释放资源并重试该 Task，**Executor 进程纹丝不动**。

---

## 五、批大小（Batch Size）的底层工程算术

跨语言零拷贝通道建好了，但一个看似不起眼的配置——**每批传多少行（Batch Size）**——往往决定了整条通道的性能上限与内存安危。

Auron 在这里设计了三层互补的批大小控制机制：

1. **行数上限 `spark.auron.batchSize`（默认 `10000` 行）**：
   为什么默认选 10000 行，而不是 64 行或 100 万行？我们算一笔硬件账：
   - 假设单列为 8 字节 `Int64`，10000 行占 `80 KB`；如果是 10 列中等宽度表，一批约 `800 KB`，恰好舒适地放进现代服务器 CPU 的 **L2/L3 高速缓存（通常单核 L2 为 512KB～1MB，共享 L3 为几十 MB）** 中，SIMD 向量化吞吐拉满且 JNI 跨界频率极低；
   - 如果设太小（如 128 行），跨界频率飙升近 80 倍，向量化循环初始化开销占比暴涨；
   - 如果设太大（如 20 万行），10 列 `Int64` 仅单批就达约 `16 MB`（宽表更会轻松突破几十 MB），不仅容易击穿 CPU 的 L2/L3 缓存，还会放大所有阻塞算子的瞬时内存峰值。
2. **字节数软上限 `spark.auron.suggested.batch.memSize`（默认 `8 MB`）与 `BatchCoalescer`**：
   行数控制对窄表很准，但遇到 200 列宽表或者含大文本列的表，10000 行可能高达上百 MB！因此 Auron 在 `BatchCoalescer`（批合并器）和各算子输出处引入了基于内存字节数的软上限（默认 `8 MB`，而在同时持有多个输入流的多路归并排序/K-Way Merge 场景中，由 `spark.auron.suggested.batch.memSize.multiwayMerging` 进一步收紧到默认 **`1 MB`**），防止宽表把单批内存撑爆。
3. **ORC 大字符串防 32 位偏移溢出专属开关 `spark.auron.orc.batchSize`**：
   标准 Arrow `StringArray`（`Utf8`）与 `BinaryArray` 使用 `Int32`（32 位有符号整数）存储偏移量（区别于 64 位偏移的 `LargeUtf8`），单批次单列字符串总字节数硬上限为 **2 GiB（2,147,483,647 字节）**。如果 ORC 表里存着超长 JSON/日志字符串，当单列平均长度超过约 **200 KB（精确约 215 KB）**时，按默认 10000 行读入就会突破 2 GiB 触发 Arrow 偏移量溢出报错（且 `suggested.batch.memSize` 作用于下游合并阶段，无法在 ORC 原生解码构造单批前截断）！此时只需调小 `spark.auron.orc.batchSize`（例如 `1024`，单列平均阈值提升至约 2 MB），即可从源头化解 ORC 解码阶段的 32 位偏移溢出风险（当然，单个超过 2 GiB 的超巨型字符串仍受限于 `Utf8` 偏移规范本身）。

---

## 本章小结

- **控制面轻量化**：Auron 用自定义 `auron.proto`（截至 `10.0.0-SNAPSHOT` 共 27 种物理算子）在 Task 启动时一次性下发整棵物理计划树，Executor 进程级通过 `OnceCell` 缓存 `JavaClasses`、全局 `MemManager` 与 DataFusion `SessionContext`。
- **数据面零拷贝与异步背压**：通过每 Task 独立 Tokio 运行时 + `on_thread_start` 上下文透传 + `sync_channel(1)` 有界背压通道（在途峰值最多 3 批）+ Arrow C Data Interface（一次性导出 `ArrowSchema`，每批将 `RecordBatch` 包装为单个 `StructArray` 零拷贝交付，关闭 `VectorSchemaRoot` 时触发 `release`），大幅压缩了跨语言传输开销。
- **严密 JNI 安全防护**：`THREAD_JNIENV` 永久挂载、`LocalRef` RAII 自动释放、Java 异常自动清理翻译、以及 `catch_unwind` Panic 防火墙，显著降低了 JNI 引用泄漏和 Executor 异常崩溃风险。
- **批大小三维控制**：`batchSize`（10000 行）+ `suggested.batch.memSize`（8 MB / 多路归并 1 MB）+ `orc.batchSize`，在 CPU 缓存命中率、跨界频率与宽表防爆之间取得精妙平衡。

单机内的跨语言通道已经畅通无阻。但分布式计算最凶险的瓶颈永远不在单机内部，而在机器与机器之间——下一篇 **第 03 篇：原生 Shuffle 与远程 Shuffle 服务**，我们将拆解 Auron 如何打通全链路列式 Shuffle，并把 Apache Celeborn / Uniffle 做到一等公民级的“Spill 即直推远程、零本地盘写入”。
