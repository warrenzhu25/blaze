# 第 01 篇：执行计划无缝接管与回退——两阶段策略打标、保序传播与原位 UDF 回调

对于数仓研发和平台运维工程师而言，最理想的原生加速引擎应该像给汽车加装涡轮增压器：**方向盘、仪表盘和驾驶习惯完全不变，业务方一行 SQL 都不用改，但一脚油门下去，任务耗时直接砍半**。

但在 Apache Spark 这样庞大复杂的分布式查询引擎里，做到“自动接管、不断链、不负优化、绝不算错、遇到不支持的还能稳稳兜底”，绝不是写一个遍历算子树的 `if-else` 那么简单。这一篇，我们深入剖析 Apache Auron 的计划转换编译器前端：看它如何借助 Spark 的 `ColumnarRule`（物理计划列式转换扩展规则接口）和 AQE 动态介入，如何用两阶段策略引擎防范“乒乓效应”和有序性破坏，如何把连续原生算子无缝融合成单次跨界调用，以及如何用杀手级的**原位 UDF 融合回调**攻克企业数仓最大的落地拦路虎。

---

## 一、零门槛前置背景：Spark 物理计划与 AQE 是怎么运作的？

在拆解 Auron 的改写规则之前，我们先用几分钟把 Spark Catalyst 优化器的工作流彻底讲透。

### 1. 一条 SQL 变成可执行 Task 的四个阶段

当你把一条 SQL 提交给 Spark Driver 后，它不会立刻发给集群跑，而是像 C++/Rust 编译器一样经过四道工序：

1. **解析（Parser）与分析（Analyzer）**：把 SQL 字符串拆成抽象语法树，再去元数据目录（Hive Metastore / Iceberg Catalog）核对表名、列名和字段类型，生成**已解析逻辑计划（Analyzed Logical Plan）**。
2. **逻辑优化（Catalyst Optimizer）**：做与底层执行无关的等价改写，比如把 `WHERE` 条件尽量推到扫表层（谓词下推）、裁掉查询没用到的列（列裁剪）、把 `1 + 2` 提前算成 `3`（常量折叠）。
3. **物理规划（SparkPlanner）**：把逻辑算子映射成具体的物理执行算子（`SparkPlan` 节点），例如决定这个 `Join` 到底是用 `BroadcastHashJoinExec`（小表广播哈希连接）还是 `SortMergeJoinExec`（大表排序归并连接），并在需要跨机重分布的地方插入 `ShuffleExchangeExec`，在需要排序的地方插入 `SortExec`。
4. **物理计划准备规则（Preparation Rules & `ColumnarRule`）**：在真正把物理计划翻译成底层 `RDD` 发给 Executor 之前，Spark 专门留出了一组扩展钩子——**`ColumnarRule`**，包含 `preColumnarTransitions`（列式转换前）和 `postColumnarTransitions`（列式转换后）两个切入点。**所有 Spark 原生加速器（Auron、Comet、Gluten）都是从这里接管物理计划树的。**

### 2. 什么是 AQE（Adaptive Query Execution，自适应查询执行）？

传统静态优化器最大的痛点是“瞎猜”：在任务真正跑起来之前，统计信息往往过期甚至缺失，优化器可能误判某张过滤后的表有 50 GB 而选择了昂贵的 `SortMergeJoin`，结果实际过滤完只有 5 MB！

**AQE** 改变了游戏规则：它以 Shuffle 为界把一棵大计划树切成多个独立的 **QueryStage（独立查询阶段）**。每跑完一个上游 Stage，Driver 就能拿到每个分区的**真实字节数和行数**，然后把剩余未执行的物理计划树**重新送进优化器和 `ColumnarRule` 跑一遍**——动态合并碎片小分区、把 `SortMergeJoin` 临时切换成 `BroadcastHashJoin`，或者自动拆分数据倾斜分区。

这也解释了为什么 Auron 在注册扩展时，会主动覆盖用户的 AQE 配置，将 `spark.sql.adaptive.enabled` 和 `spark.sql.adaptive.forceApply` 均强制设为 `true`（`forceApply=true` 表示即使计划中没有 Shuffle Exchange 或子查询也强制套用 AQE 包装器）：让每一个 QueryStage 都能基于运行时最真实的计划形态重新执行 Auron 的转换决策。同时，Auron 原生 Shuffle 在 Map 端提交标准的 Spark `MapStatus`（各分区输出位置元数据）与 `MapOutputStatistics`（分区大小统计，见第 03 篇），因此 AQE 的小分区自动合并（Coalesce）、倾斜 Join 拆分（Skew Join）以及 `SMJ → BHJ` 动态切换都能无缝生效；重规划时，已物化的上游 `QueryStageExec`（无论是原生还是 JVM）会被当作稳定边界直接复用其输出结果。

### 3. 什么是“回退（Fallback）”与“乒乓效应（Ping-Pong）”？

Spark 历经十余年演进，积累了上百种内置算子、数百个内置函数以及无数业务团队私有编写的 Java/Hive UDF。没有任何原生引擎敢声称 100% 覆盖所有边界情况。当 Auron 发现某个节点或表达式暂时不支持原生执行时，将其保留给原生 JVM Spark 执行的兜底机制，就叫**回退（Fallback）**。

但如果只顾着“见一个支持就转一个”，就会踩进分布式加速器最经典的坑——**乒乓效应（Ping-Pong Overhead）**。

我们用一组**示意数字**算一笔直观的开销账：假设一个上游 JVM 算子产出 1 亿行 `UnsafeRow`（约 10 GB），紧接着只是一个极轻量的 `FilterExec`（比如 `x > 0`），后面又是一个必须回退的 JVM 算子。

- 如果强行把这个单独的 `FilterExec` 转为原生执行，数据就必须经历：`JVM UnsafeRow` → **全量行转列（`ConvertToNative`）** → `Rust NativeFilter` → **全量列转行（`NativeRDD` + `UnsafeProjection`）** → `JVM UnsafeRow`。
- `x > 0` 本身在 JVM 里跑可能只要约 0.3 秒，但前后两次 10 GB 数据的行列互转、内存拷贝与 Arrow 缓冲区装配，却可能耗掉约 **2.5 秒**！原本为了加速，结果反向变慢了数倍。

### 4. 快速部署入门（零门槛上手）

在深入计划改写原理之前，先看一眼把 Auron 挂进 Spark 集群只需准备哪四件事（更完整的生产调优模板见第 06 篇）：

1. **版本对齐的 Fat JAR（包含所有依赖的胖 JAR 包）**：Apache Auron 通过 `spark-extension-shims-spark`（Shims 为版本兼容垫片层，用于隔离不同 Spark 版本的 API 差异）支持 **Spark 3.0～3.5 及 4.0～4.2**，编译或下载对应 Spark 次版本的胖包（内置 `libauron.so` 动态库）放进 `$SPARK_HOME/jars/`；
2. **注册计划扩展**：`spark.sql.extensions=org.apache.spark.sql.auron.AuronSparkSessionExtension`；
3. **注册原生 Shuffle**：`spark.shuffle.manager=org.apache.spark.sql.execution.auron.shuffle.AuronShuffleManager`（若用 Celeborn/Uniffle，换为对应的 RSS ShuffleManager）；
4. **划拨堆外内存**：关闭 `spark.memory.offHeap.enabled=false`，并为 `spark.executor.memoryOverhead` 预留足够堆外空间（入门建议至少 `4096m` 与 `spark.executor.memory=4g` 对半配置）。

更隐蔽的坑还有**有序性破坏（Ordering Violation）**：假如原始计划是 `SortMergeJoinExec -> WindowExec`，`WindowExec` 依赖上游 `SortMergeJoin` 的输出已经按 Join Key 排好序（因此 Spark 省掉了中间的 `SortExec`）。如果加速器在转换时把 `SortMergeJoin` 改写成了不保序的 `NativeShuffledHashJoin`（或者 BroadcastJoin 因构建端过大退化成了分桶 Hybrid Join），就会悄悄打乱行序，导致下游窗口函数算出完全错误的结果！

---

## 二、拦截入口与两阶段决策引擎：`AuronConvertStrategy`

为了彻底避免“乒乓负优化”和“保序破坏”，Auron 没有采用简单粗暴的单趟递归替换，而是将计划转换拆成了**“四步流水线 + 两阶段决策”**。

### 1. 拦截入口：`AuronSparkSessionExtension` 与 `AuronColumnarOverrides`

用户在提交作业时只需配置 `spark.sql.extensions=org.apache.spark.sql.auron.AuronSparkSessionExtension`。当 `AuronColumnarOverrides` 的 `preColumnarTransitions` 被触发时，会严格按以下四步对整棵 `SparkPlan` 树动手术：

```text
  原始 SparkPlan 树 (来自 Catalyst 或 AQE 新生成的 Stage)
         |
         v 第 1 步: AuronConverters.prepareExtensionPlans()
  [ 识别并预处理第三方湖仓扩展计划: Iceberg / Hudi / Paimon ]
         |
         v 第 2 步: AuronConvertStrategy.apply() (只打标, 不改树)
  [ 试转换探测 -> 排序依赖向下传播 -> 成本启发式剪枝 -> 确定策略 ]
         |
         v 第 3 步: AuronConverters.convertSparkPlanRecursively()
  [ 按策略标签自底向上真正替换节点, 跨界处自动插 ConvertToNative ]
         |
         v 第 4 步: Shims.get.postTransform() + postColumnarTransitions
  [ 按 Spark 3.x/4.x 版本执行后置修正, 发布诊断快照至 /auron/ ]
```

注意一个小细节：如果整棵计划只是一个 `LocalTableScanExec`（常见于执行 `SET key=val`、`SHOW TABLES` 或极小常量表），`AuronColumnarOverrides` 会直接跳过转换，避免为元数据命令平白无故触发原生初始化。

### 2. 大脑的记事本：6 个 `TreeNodeTag` 诊断与控制标签

Spark Catalyst 的 `SparkPlan` 允许在不修改原始类源码的前提下，通过 **`TreeNodeTag`** 动态往每个树节点上挂键值对元数据。`AuronConvertStrategy` 在第一阶段（只分析、不改树）就是靠 6 个核心标签把整棵树的决策信息标注得清清楚楚：

| TreeNodeTag 键名 | 值类型 | 核心作用 |
| :--- | :--- | :--- |
| `auron.convertible` | `Boolean` | 试转换的结果：该节点技术上本身是否支持转为 Native |
| `auron.convert.strategy` | `ConvertStrategy` | 最终裁决：`Default`（待定）、`AlwaysConvert`（必须转）、`NeverConvert`（禁止转） |
| `auron.never.convert.reason` | `String` | 精准记录为什么不转（如配置关闭、不支持表达式、成本剪枝、Iceberg 别名映射），直接渲染到 Spark UI |
| `auron.convertToNonNative` | `Boolean` | 标记某些虽经 Auron 处理但刻意保留在 JVM 执行的特殊节点 |
| `auron.child.ordering.required` | `Boolean` | 标记下游算子（或写入命令）强依赖当前节点的输出行序 |
| `auron.join.requiredReservedOrder` | `Boolean` | 下发给 `BroadcastJoin` / `ShuffledHashJoin` 的保序指令：即使退化为分桶 Hybrid Join 也必须保持探测端原始行序 |

### 3. 三步策略推导：试转换 → 保序传播 → 成本启发式剪枝

`AuronConvertStrategy.apply()` 内部精密地跑完三轮遍历：

1. **第一轮：自底向上试转换（Trial Conversion）**
   使用 `foreachUp` 从叶子节点（扫描表）一路向上试调 `convertSparkPlan`。试转换仅在 Driver 端构造轻量级规划对象（不触发任何 Executor 计算），遇到不支持的表达式或类型时捕获转换异常并立即标为 `NeverConvert`，把具体原因写入 `auron.never.convert.reason`；成功则标上 `auron.convertible = true`（代价只是 Driver 端多做一次微秒级的树节点构造）。
2. **第二轮：有序性依赖向下传播（Ordering Propagation）**
   检查每个节点的 `requiredChildOrdering`（以及 `DataWritingCommandExec` 的 `requiredOrdering`）。只要父节点要求子节点输出有序，就把 `auron.child.ordering.required = true` 一路向下传递给子节点，直到遇到显式的 `SortExec` 才截断（因为 `SortExec` 自己会重新排序）。如果这条保序链路上出现了 `BroadcastHashJoinExec` 或 `ShuffledHashJoinExec`，策略引擎就会给它贴上 `auron.join.requiredReservedOrder = true`——这样到了 Rust 原生侧，就算该 Join 因为内存超限被迫退化成分桶 Hybrid Join，也会自动附加行号重排，保证下游拿到与原版 Spark 一致的行序。
3. **第三轮：成本启发式剪枝（`removeInefficientConverts`）与最终定调**
   这一步专门消灭“乒乓效应”。策略引擎自底向上审视每个 `convertible = true` 的节点，结合它子节点的原生状态做经济学判断：
   - **果断放行（`AlwaysConvert`）**：`FileSourceScanExec`（扫描源头天然无行转列成本）、`BroadcastExchangeExec`、`SortExec`（**即使子节点是 JVM 算子，原生外部排序的巨大加速收益也远大于行转列成本**）、`HashAggregateExec` / `WindowExec` / `ExpandExec` / `GenerateExec`（重计算或子节点为 Native 时优先转）、`BroadcastHashJoinExec`（构建端或探测端为 Native 时转），以及子节点已经是 Native 的 `ProjectExec`、`FilterExec`、`LocalLimitExec`/`GlobalLimitExec`、`ShuffleExchangeExec`。
   - **多数表决（`UnionExec` / `SortMergeJoinExec`）**：例如 `UnionExec` 只有当 Native 分支数大于等于 `NeverConvert` 分支数时才转 Native；`SortMergeJoinExec` 只要任意一侧已经是 Native 就值得转。
   - **果断剪枝与 `Default` 最终收口**：如果上游是 JVM 算子，紧跟着只是一个孤零零的 `FilterExec` 或轻量 `ProjectExec`，策略引擎会将其标为 `NeverConvert` 留在 JVM；所有经过规则后仍停留在 `Default` 的 `convertible` 节点，在剪枝阶段会被明确裁决（仅保留收益大于转换成本的节点，其余收口为 `NeverConvert`）。

### 4. 运行时原生执行失败会怎样？（计划期回退 vs 运行期容错）

这是资深工程师在评审时几乎必问的第一个问题：**“计划转换通过了，但如果 Rust 在 Executor 运行到一半报错或发生 Panic，Auron 会自动在运行时回退到 JVM 重跑吗？”**

答案非常明确：**不会！Auron 的回退只发生在 Driver 端计划转换期，不存在 Task 级的运行期动态回退 JVM。**

- 当 Rust 侧在执行中途发生错误或可捕获的 Panic 时，JNI 防火墙会将其转化为标准 Java `RuntimeException` 抛给 Spark，Spark 调度器按默认机制重试该 Task（重试依然走原生执行，直至达到 `spark.task.maxFailures` 报错失败）；
- 因此，生产环境的应急回滚依赖的是**两级热熔断开关**：会话级总开关 `SET spark.auron.enabled=false`（秒级切回纯 JVM Spark），以及算子级细粒度开关 `SET spark.auron.enable.<op>=false`（例如单独关闭 `smj`/`aggr`/`window`，保住其余 95% 算子的原生加速）。

---

## 三、无缝融合与跨界桥接：`NativeSupports`、`NativeRDD` 与 `ConvertToNative`

定好策略后，进入第二阶段真正的树改写（`convertSparkPlanRecursively`）。这里藏着 Auron 极其优雅的面向对象设计：**连续的原生算子是如何自动融合成一整棵 Protobuf 树的？遇到 JVM 算子边界时又是如何自动无缝衔接的？**

### 1. 连续原生算子的“延迟拼接”魔法

所有 Auron 原生物理算子（`NativeParquetScanBase`、`NativeFilterBase`、`NativeProjectBase`、`NativeAggBase`、`NativeSortMergeJoinBase` 等）都混入了一个只有短短十几行代码的 Trait——**`NativeSupports`**，它只要求子类实现一个方法：`doExecuteNative(): NativeRDD`。

请看下面这棵被改写后的计划树是如何工作的：

```text
         [ Spark JVM 算子 (例如不支持的特殊算子) ]
                        ^  调 doExecute() -> NativeRDD.compute()
                        |  列转行拷贝输出 UnsafeRow
  ======================+===================  <- 一次 callNative() 边界
  [ NativeHashAggregate ] | doExecuteNative(): 拼装子 Protobuf 树
           ^              | (不立即执行! 仅嵌套进 input 字段)
  [ NativeFilter        ] | doExecuteNative(): 拼装子 Protobuf 树
           ^              | (不立即执行! 仅嵌套进 input 字段)
  [ NativeParquetScan   ] | doExecuteNative(): 构造叶子 Scan 节点
  ======================+===================
```

整个“融合”过程甚至不需要专门写一个复杂的 Fusion Pass，而是自然而然发生的：

- **Native 接 Native（整段子树零开销拼接）**：当 `NativeHashAggregate.doExecuteNative()` 运行时，它调用子节点的 `child.executeNative()`，拿到一个 `NativeRDD`。它**并不触发子节点去跑 Rust**，而是把子节点 `NativeRDD` 里携带的 Protobuf `PhysicalPlanNode`（`ParquetScan -> Filter`）直接设为自己 `AggExecNode` 的 `input` 字段，再返回一个新的 `NativeRDD`。无论中间串了 5 个还是 15 个原生算子，最终整段原生高速路只会触发**唯一一次 `callNative()` JNI 调用**，中间数据全程以 Arrow `RecordBatch` 形态留在 Rust 内存里高速流转，完全不经过 JVM。
- **Native 接 JVM（自动出口适配器，注意此处存在列转行拷贝）**：由于 Auron 原生算子统一对外呈现 `supportsColumnar = false`（避免触发 Spark 自带的 `ColumnarToRowExec` / `RowToColumnarExec` 干扰），当最顶层的原生算子被一个普通 JVM Spark 算子消费时，JVM 算子会直接调用标准 `doExecute()`。`NativeSupports` 将 `doExecute()` 转发给 `doExecuteNative()`——因为 `NativeRDD` 本身继承自 `RDD[InternalRow]`。当 Executor 迭代 `NativeRDD.compute()` 时，它通过 Arrow FFI 零拷贝拿到 `VectorSchemaRoot`（Arrow Java 中承载单批多列向量的根容器）后，再经 `UnsafeProjection` **拷贝并转换**为 `Iterator[InternalRow]`（`UnsafeRow`）交给上层 JVM 算子。至于广播边界（`BroadcastExchange`），当广播端为原生 `NativeBroadcastExchange` 而消费端回退到 JVM 时，通过解码广播的 IPC 批次转行喂给 JVM；反之亦可通过 `ConvertToNative` 接入原生消费端。

### 2. JVM 接 Native 的入口桥梁：`ConvertToNativeBase` 与 Row-to-Arrow Codegen

反过来，如果底层数据源是一个只能由 JVM 读取的算子（比如自定义 JDBC 关系型数据库连接数据源或回退的 JVM 算子），而上层紧跟着 `NativeSort` 或 `NativeAgg`，`AuronConverters` 会在边界自动插入一个 **`ConvertToNative`** 节点（`ConvertToNativeBase`）。

它的工作原理堪称“借道资源表”的教科书范例：

1. **智能识别上游格式**：如果上游 JVM 算子支持 Spark 列存（`child.supportsColumnar == true`），直接调 `executeColumnar()`；否则调 `execute()` 拿到行迭代器 `Iterator[InternalRow]`。
2. **动态 Java 代码生成（Row-to-Arrow Codegen）**：把 `UnsafeRow` 一行行转成 Arrow 列存向量原本是件非常吃 CPU 的苦差事。Auron 的 `ArrowFFIExporter` 针对主流类型——布尔、整型、浮点、日期、时间戳、字符串以及 `MAP<STRING, STRING>`——实现了**动态 Java 代码生成**，省去了大量虚函数调用和类型分支判断（其余复杂嵌套类型平滑退化到通用 Writer）。转了多少行都会被记录到 `ConvertToNative` 的 SQL 指标 **`rowToArrowCodegenRows`（rows written by row-to-Arrow codegen）** 中，随时可在 Spark UI 里核查。
3. **注册资源表并交棒给 Rust**：`ConvertToNative` 为当前 Task 生成一个唯一 `resourceId`（如 `ConvertToNativeExec:<UUID>`），把 `ArrowFFIExporter` 实例塞进全局的 `JniBridge.putResource(resourceId, exporter)`，然后向上层只返回一个极轻的 **`FFIReaderExecNode`** Protobuf 节点。等整棵原生树在 Rust 跑起来后，Rust 侧的 `FFIReaderExec` 按 `resourceId` 反向找到这个 `ArrowFFIExporter`，按批零拷贝把 Arrow 数据拉进 Rust 流水线！

---

## 四、不打断原生流水线的“原位 UDF 融合回调”

前面说过，企业真实数仓 SQL 里往往夹杂着 1～2 个历史遗留的 Java/Hive UDF（比如解析私有协议的埋点 JSON、做业务风控脱敏、或者调用第三方 GeoIP 库）。

在不少早期原生加速器（以及当前以算子级回退为主的 Apache DataFusion Comet）中，只要一个 `Project`（投影）算子里的 30 个输出列中有 1 列用到了不支持的 Java UDF，整个 `Project` 算子都会被迫回退到 JVM，导致前后原本连成一片的原生流水线从腰部被斩断，额外付出两次全量 30 列的行列转换开销（注：Apache Gluten 的 Velox 后端近年来也通过 `ColumnarPartialProjectExec` 提供了类似的局部列回退能力）。

Apache Auron 同样将回退粒度从“算子级”精细缩小到“表达式级”，即**原位回调 JVM（`SparkUDFWrapperExpr`）**，并且进一步延伸到了 UDAF、UDTF 与多表达式融合代码生成。

### 1. 原位回调是怎么做到“29 个输出列纯原生，仅 2 个入参列跨界”的？

假设一个 `Project` 要输出 30 列数据，只有第 30 列调用了 `my_hive_udf(col_a, col_b)`。Auron 不会把这个 `Project` 退回 JVM，而是让 `ProjectExec` 继续稳稳留在 Rust 原生流水线里执行：

```text
  Rust 原生 ProjectExec (收到输入 Arrow RecordBatch, 共 10000 行)
       |
       +-- 第 1~29 个输出列: 纯 Rust SIMD 向量化计算 (零跨界, 原地完成)
       |
       +-- 第 30 个输出列 (SparkUDFWrapperExpr):
             1. 仅抽取 col_a, col_b 两个输入列拼成极窄 Arrow 批次
             2. 通过 Arrow FFI 零拷贝递给 JVM 的 AuronUDFWrapperContext
             3. JVM 侧批量跑完 my_hive_udf, 产出单列 Arrow 结果向量
             4. 零拷贝导回 Rust, 与第 1~29 个输出列拼回输出 RecordBatch
```

最终，29 个输出列全部在 Rust 内部原地计算完成；只有 `col_a` 和 `col_b` 这 2 个输入列被导出给 JVM，其余输入列从头到尾一个字节都没有跨过 JNI 边界，整条 `Scan -> Filter -> Project -> Agg` 原生高速路完整保留！并且，Auron 不仅支持标量 UDF 的原位回调，对自定义聚合函数（UDAF，通过 `SparkUDAFWrapper` + 独立内存追踪器）和表生成函数（UDTF，通过 `SparkUDTFWrapper`）同样提供了原位回调机制。

### 2. 进阶加速：`interpreted` vs `grouped_fused` 融合代码生成

在默认模式（`spark.auron.udf.fallback.evalMode=interpreted`）下，如果同一个 `Project` 里连续写了 5 个需要回调 JVM 的表达式，Rust 会发起 5 次独立的 JNI 往返，且 JVM 侧逐行把 Arrow 向量转成 `UnsafeRow` 解释执行。之所以保留 `interpreted` 作为默认模式，是因为解释执行对任意复杂的 Hive `GenericUDF`、有状态或非确定性表达式兼容性最稳妥。

对于符合直接向量代码生成条件的常见表达式与无状态 UDF，Auron 提供了高性能的 **`grouped_fused` 模式**（通过 `SET spark.auron.udf.fallback.evalMode=grouped_fused` 开启）：

- **多表达式单次融合**：Rust 侧的 `SparkUDFWrapperExpr` 通过 `Callback::Fused { members, use_subexpression_elimination }` 将相邻的多个可融合回退表达式打包成**唯一一次 JNI 回调**；
- **直接读写 Arrow 向量代码生成**：JVM 侧动态生成 Java 代码，在单次批循环里直接读写输入/输出 Arrow 列向量，省掉中间行对象装配；
- **公共子表达式消除（CSE，Common Subexpression Elimination）**：如果多个回退表达式共用同一个子表达式，`use_subexpression_elimination` 会自动共享中间计算结果，避免重复计算；
- **线程上下文保障**：原位回调直接在 Rust Tokio 工作线程上经 JNI 执行，依赖第 02 篇介绍的 `on_thread_start` 提前透传好的 Spark `TaskContext` 与 `ContextClassLoader`，确保 Hive UDF 加载业务依赖类或读取分布式缓存文件时不报 `ClassNotFoundException`。

### 3. 保守而精准的语义白名单机制

除了 UDF，Auron 对内置表达式与数据源的转换同样严格把关。几个生产中非常典型的语义护栏值得牢记：

- **默认保守回退的 Decimal 算术运算**：`spark.auron.decimal.arithOp.enabled` 默认为 `false`，因为 Spark 在 Decimal 精度/小数位推导（`spark.sql.decimalOperations.allowPrecisionLoss`）、溢出返 `NULL` 还是按 ANSI 模式（遵循标准 SQL 规范，溢出时直接抛异常）抛异常、以及舍入规则上存在极其微妙的边界差异。
- **默认保守回退的日期时间函数**：`spark.auron.enableNativeDateTimeFunctions` 和 `spark.auron.datetime.extract.enabled` 默认为 `false`，因为不同 Spark 版本在时区夏令时切换、以及历史日历转换（Proleptic Gregorian 现代公历外推历与旧版 Julian 儒略历的 rebasing 换算）上容易产生细微偏差。Auron 宁可默认回退，把选择权留给经过核验的用户按需开启。
- **JSON 解析出错兜底**：Auron 内置了基于 SIMD 加速的 Rust JSON 解析库 `sonic-rs` 实现的极速原生 `get_json_object`（比 Spark JVM 快数倍），但部分脏数据 JSON 格式极其诡异（如非标准转义或畸形引号）。因此默认开启了 `spark.auron.parseJsonError.fallback=true`：原生解析报错时自动回退到 Spark `UDFJson` 兜底，既拿到了 99.9% 正常数据的极速收益，又不怕 0.1% 脏数据把任务跑挂。
- **大小写转换的 Unicode 版本提示**：`spark.auron.enable.caseconvert.functions` 默认为 `true`（加速 `UPPER`/`LOWER`），但配置说明中明确提醒：由于 Rust 与特定 JDK（Java 开发工具包）内置的 Unicode 字符编码标准版本可能存在极少数冷僻字符差异，对跨语种字符有极致一致性要求的作业可单独将其置为 `false`。

---

## 五、湖仓表格式插拔（SPI）与 Spark UI 诊断面板

### 1. 用 Java SPI 解耦湖仓生态：`AuronConvertProvider`

现代数仓早已不只是纯 Hive Parquet/ORC 表，越来越多企业全面迁移到了 **Apache Iceberg**、**Apache Hudi** 和 **Apache Paimon**。如果把这三个快速迭代的湖仓项目直接硬编码进 `AuronConverters`，核心代码库很快就会因为依赖冲突变成一团乱麻。

Auron 的做法非常克制：核心模块只定义一个极简接口 **`AuronConvertProvider`**，并通过标准 Java **`ServiceLoader`** 动态扫描加载位于 `thirdparty/auron-iceberg`、`thirdparty/auron-hudi` 和 `thirdparty/auron-paimon` 的扩展包。

当 `AuronColumnarOverrides` 执行第 1 步 `prepareExtensionPlans()` 时，各表格式插件会自动识别自己的扫描算子并将其转换为 Auron 原生 Parquet/ORC 扫描。同时，安全护栏依然在线——例如对于 **Iceberg 表**，如果表属性中配置了 `schema.name-mapping.default`（常用于给早期没有 Parquet Field ID 即列元数据唯一编号的导入文件做列名与历史别名映射），Auron 会主动保守回退给 Iceberg 原生 Reader，确保列身份与历史别名 100% 准确，并将该原因清晰记录在 `auron.never.convert.reason` 中。

### 2. 看得见的加速率：Spark UI 专属 **Auron** 诊断标签页

过去用原生加速器最痛苦的事，是任务跑完了却不知道“到底有没有加速、哪些算子回退了、为什么回退”。

Auron 内置了 `auron-spark-ui` 模块（默认 `spark.auron.ui.enabled=true`）。每次 `postColumnarTransitions` 完成后，`AuronPlanDiagnostics.publish()` 都会把转换快照推送到 Spark UI 的 **`/auron/`** 标签页（每个 SQL Execution 最多保留最近 20 个去重后的转换快照，适配 AQE 多阶段重规划）。打开任意一条 SQL ID，你可以清晰看到每个物理算子被归类为四种状态之一：

| 诊断状态 | 含义与排查指导 |
| :--- | :--- |
| **`Native`** | 已成功转换为 Auron 原生算子，正在 Rust 向量化引擎中高速运行 |
| **`Fallback`** | 留在 JVM Spark 中执行，并附带精确的 `auron.never.convert.reason`（如开关关闭、不支持的表达式/类型、成本剪枝） |
| **`Other Spark`** | 未记录回退原因的 Spark 算子（不代表成功转为原生，需结合上下文确认） |
| **`Wrapper`** | 规划或执行包装节点（如 AQE 包装器），不计入 Native/Fallback 统计，需展开查看其子节点 |

---

## 六、实战推演：一棵混合计划树的完整改写轨迹

为了彻底消化本章内容，我们手工推演一条同时包含**标准 Parquet 扫描、自定义 Hive UDF、不支持的特殊 JVM 算子、以及全局排序**的查询计划树，看看 `AuronConvertStrategy` 和 `AuronConverters` 是如何一步步改造它的：

```text
  [改造前: Spark 原始物理计划]       [改造后: Auron 混合执行计划]

  SortExec (按 total 降序)          NativeSort (AlwaysConvert 外部排序)
     ^                                 ^
  UnsupportedJvmOp (暂不支持)       ConvertToNative (Row-to-Arrow CG)
     ^                                 ^
  FilterExec (total > 100)          UnsupportedJvmOp (Fallback 留 JVM)
     ^                                 ^  <- NativeRDD.compute() 列转行
  HashAggregateExec (按 city 求和)  NativeFilter (合并进下段原生树)
     ^                                 ^
  ProjectExec (city, my_udf(raw))   NativeHashAggregate (Rust 聚合)
     ^                                 ^
  FileSourceScanExec (Parquet)      NativeProject (原位 UDF 回调)
                                       ^
                                    NativeParquetScan (Rust 直读列块)
```

请留意图中的三个关键设计：

1. **底部 4 层无缝融合为一次 `callNative()`**：尽管 `ProjectExec` 中包含自定义 Hive UDF `my_udf(raw)`，但借助 `SparkUDFWrapperExpr` 原位回调，`Scan -> Project -> Agg -> Filter` 整整 4 层依然牢牢粘合成一整条纯原生流水线！
2. **中间不支持算子精准隔离**：`UnsupportedJvmOp` 标记为 `NeverConvert` 留在 JVM，其下方自动通过 `NativeRDD.compute()` 转为 `UnsafeRow` 喂给它。
3. **顶部 `SortExec` 的成本裁决**：尽管 `SortExec` 的直接子节点是 JVM 算子，但策略引擎知道原生排序的吞吐优势远超一次行转列代价，因此依然将其标为 `AlwaysConvert`，并在两者之间自动插入带 Java 代码生成的 `ConvertToNative` 节点。如果是把顶部的 `SortExec` 换成一个轻量的 `FilterExec`，策略引擎则会果断将其剪枝为 `NeverConvert`，留在 JVM 执行以杜绝乒乓效应！

---

## 本章小结

- Auron 通过 `AuronSparkSessionExtension` 注入 `ColumnarRule` 并强制开启 AQE，使每个 QueryStage 都能基于运行时最新计划动态决策。
- `AuronConvertStrategy` 以 6 个 `TreeNodeTag` 为载体，通过**试转换 → 有序性依赖传播 → `removeInefficientConverts` 成本剪枝**三步推导，既保住了排序语义正确性，又杜绝了得不偿失的“乒乓效应”。
- `NativeSupports` + `NativeRDD` 让连续原生算子天然拼接成单棵 Protobuf 树；跨界处则由带 Row-to-Arrow Java Codegen 的 `ConvertToNative` 和 `NativeRDD.compute()` 双向无缝衔接。
- **原位 UDF 回调**（`SparkUDFWrapperExpr` + `grouped_fused` 融合代码生成）将回退粒度细化到单列表达式，保住了企业含 UDF 数仓作业的整条原生流水线。

计划树已经在 JVM 侧切分、拼接完毕。下一篇，我们将沿着跨语言边界一头扎进最硬核的运行时通道——**第 02 篇：JVM 与 Rust 的零拷贝通道**，彻底拆解 Protobuf 计划下发、Arrow FFI 零拷贝指针交接、`sync_channel(1)` 异步背压流水线，以及如何打造一条“永不泄漏、永不崩 JVM”的 JNI 防火墙。
