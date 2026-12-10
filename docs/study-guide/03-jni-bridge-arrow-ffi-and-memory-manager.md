# 03. JNI 桥接、Arrow FFI 零拷贝与双水位内存管理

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
