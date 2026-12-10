# 02. Spark 物理计划转换、优雅回退与多引擎抽象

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
