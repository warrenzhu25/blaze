# Auron 性能优化详细设计

> 作者：Warren（warrenzhu25/blaze）
> 基线：apache/auron `master` @ `2f6c04e1`（2026-12-13）
> 状态：设计草案，所有收益都是**待验证的估计**，以 Phase 0 的实测为准
> 相关文档：[`PERF_ROADMAP.md`](./PERF_ROADMAP.md)（分支状态和待办清单）

---

## 0. 摘要

Auron 的执行模型是：**Spark 负责规划、调度和 AQE，DataFusion 扩展算子负责执行，两边用 Arrow FFI 交换数据**。在这个模型下，性能的上限主要取决于三件事：

1. **边界**：计划里哪些部分在 native、哪些在 JVM，每跨一次边界就要做一次 R2C 或 C2R 转换。
2. **数据移动**：shuffle 的字节数、shuffle 文件的布局、spill 的次数。
3. **决策的信息量**：Spark 的 AQE 和规则式转换策略，能不能看到 native 执行时的真实数据特征。

本文对这三方面各提出一组设计，共 7 项（D0–D6），每项都给出现状、问题、方案、预期收益、风险和验证方法。建议顺序是：D0（测量）→ D2（shuffle）→ D5（AQE 校准）→ D1（代价式边界）或 D4（SPJ）。

| 编号 | 主题 | 类型 | 预期收益（估计） | 工作量 | 风险 |
|---|---|---|---|---|---|
| D0 | 测量与诊断框架 | 基础设施 | 本身没有收益，决定其余各项的优先级 | 1–2 周 | 低 |
| D1 | 代价式 native/JVM 边界 | 优化器 | 部分回退的 query 提速 10–30% | 4–6 周 | 中 |
| D2 | Shuffle 布局与编码 | 执行 | shuffle 字节再少 10–25% | 3–5 周 | 低到中 |
| D3 | Join 运行时策略 | 执行和优化器 | 有大 build 侧或 BNLJ 的 query | 3–4 周 | 中 |
| D4 | Storage-Partitioned Join | 分布式 | 分桶表 join 省掉整次 shuffle | 4–6 周 | 中到高 |
| D5 | AQE 和 native 统计校准 | 分布式 | 修正分区合并和倾斜判断偏差 | 2–3 周 | 低 |
| D6 | 内存与 spill | 执行 | 内存紧张时的稳定性和尾延迟 | 2–4 周 | 中 |

---

## 1. 基线现状（`2f6c04e1`）

### 1.1 最近合入上游、和性能相关的改动

| PR | 内容 | 对本设计的影响 |
|---|---|---|
| #2756 | native hash shuffle 使用 Spark 的分区 ID 表达式 | 分区结果和 vanilla 一致，D2 可以放心改布局 |
| #2787 / #2789 / #2793 | shuffle 写：多个分区合成一个 batch、多个片段不合并直接序列化、默认 hash 分区的快速路径 | D2 要在这三个改动的基础上做，不能沿用 fork 里 #1782 的旧实现 |
| #2760 | join 和 filter 的延迟物化（`LazyBatchRef`） | 延迟物化不需要再自己做；D3 的方案要兼容 lazy batch |
| #2643 | build 侧过大时回退到 hybrid hash join | D3 的基础 |
| #2644 | 显式 spill 和协调器准入分离 | D6 的基础 |
| #2725 / #2730 | ORC 谓词裁剪修复、Spark NaN/decimal hash 修复 | 详见 ROADMAP 1.4 和 1.5 |

### 1.2 已经具备的能力（不重复做）

- **partial agg skipping**：`PARTIAL_AGG_SKIPPING_ENABLE`、`_RATIO`、`_MIN_ROWS`、`_SKIP_SPILL`。
- **runtime bloom filter**：proto 里有 `BloomFilterMightContainExprNode`；DSv2 的 `BatchScanExec` runtime filter 也会透传（`ShimsImpl.copyBatchScanExecWithRuntimeFilters`）。
- **Parquet**：page filtering（`PARQUET_ENABLE_PAGE_FILTERING`）、bloom filter（`PARQUET_ENABLE_BLOOM_FILTER`）、metadata cache。
- **Hybrid join**：`HYBRID_JOIN_ENABLE` 加上行数、内存、分组三类阈值。
- **Shuffle 压缩**：lz4 或 zstd，跟随 `spark.io.compression.codec`；块大小由 `SHUFFLE_COMPRESSION_TARGET_BUF_SIZE` 控制；codec 上下文跨块复用。
- **Spill 协调**：`NUM_MAX_SPILLING_CONSUMERS`、`MEM_SPILL_WATERMARK_L1/L2`。

### 1.3 已知问题（来自 fork 的工作）

- TPC-DS SF10 上，Auron 的 shuffle 写入总量是 78.85 GB，vanilla Spark 是 122.76 GB，少了约 36%。这是 #1782 测得的数字，基线是当时的 commit。这个差异是 D5 的出发点。
- #1782 的分析显示，分区内行序被打乱是压缩率损失的主要来源。上游现在已经把单次 flush 内的排序改成了稳定的 counting sort（`counting_sort_and_interleave`），但跨 sorted batch 的合并和 spill 合并仍然走 `OffsettedMergeIterator`（`RadixQueue`）。见 D2.1。

---

## D0. 测量与诊断框架

### 现状

- `AuronPlanDiagnostics.scala` 和 `neverConvertReasonTag` / `convertToNonNativeReasonTag` 能说明某个算子为什么没转成 native，但只能逐个 query 去看，没有汇总。
- native 的指标通过 `SparkMetricNode` 汇报到 Spark UI，但没有跨 query 的汇总，也看不到 R2C/C2R 转换的耗时占比。

### 问题

后面每一项的收益都取决于"慢在哪里"，而现在回答不了这几个问题：
- 哪些 query 比 vanilla 慢？
- 慢的原因是部分回退，是转换开销，还是某个 native 算子本身慢？

### 方案

1. **基准测试工具**
   - 数据：TPC-DS SF100，parquet 和 orc 各一份；TPC-H SF100 作为补充。
   - 三组对比：vanilla Spark、上游 Auron、fork 加功能开关。
   - 每个 query 跑 3 次取中位数，记录耗时、shuffle 读写字节、spill 字节、GC 时间。
   - 输出：每个 query 一行的对比表（CSV），加上汇总的几何平均。
2. **fallback 地图**：在 `AuronConvertStrategy.apply` 结束时，把每个 query 的以下信息以结构化日志（JSON）输出：
   - 最终计划里的 native 和 JVM 段；
   - 每个 `ConvertToNative` / C2R 节点的位置，以及运行时的行数和耗时；
   - 每个 NeverConvert 节点的原因。
3. **native profiling**：对 executor 进程用 `perf record -g` 生成 flamegraph，按算子拆开看。

### 预期成果

- 一张"Auron 比 vanilla 慢的 query 和原因"表，直接决定 D1 到 D6 的先后。
- 一套每次改动都能复用的回归和收益测量流程。

### 风险

- 集群噪音：要固定节点规格，每组至少跑 3 次，并报告运行间的波动（#1782 测得约 1.8%）。
- 结构化日志本身有开销：只在诊断开关打开时输出。

---

## D1. 代价式 native/JVM 边界

### 现状

`AuronConvertStrategy.scala` 是**纯规则式**的：

- 自底向上标记 `AlwaysConvert` / `NeverConvert`，比如 `ProjectExec`、`FilterExec`、`HashAggregateExec` 要求 `isNative(child)`；`SortExec` 无论子节点是什么都优先 native。
- `removeInefficientConverts` 用几条固定的局部规则避免明显的低效边界：
  - JVM 子节点上面不用 NativeFilter 或 NativeAgg，因为需要大量 ConvertToNative；
  - "agg 后面的 shuffle"在 agg 留在 JVM 时也不转；
  - 父节点在 JVM 时，`ExpandExec` 和 `FileSourceScanExec` 也退回 JVM，避免大量 C2R。
- 这些规则只看算子类型，不看数据量。

### 问题

1. **同一个形状，代价可能差很多**：一个 Filter 下面是 100 行的 JVM 子树，还是 10 亿行的 JVM 子树，规则给出的决策一样。
2. **局部规则会连锁反应**：一个不支持的表达式让某个算子回退后，`removeInefficientConverts` 会把它上下的算子一起拉回 JVM（循环直到不动点），可能整段都退回去了。其实只在那一个算子两侧各转换一次，往往更划算。
3. **SortExec 不论如何都 native**：子节点和父节点都在 JVM 时，等于为了一次排序付出 R2C 加 C2R 两次转换。数据量大、行很宽时不一定划算。

### 方案

**第一阶段：代价模型（只做离线分析）**

对每个候选的"native 段"S，估算两种方案的代价：

```
cost_native(S)  = Σ_ops native_cost(op, rows, width)
                + Σ_boundaries convert_cost(rows_at_boundary, width_at_boundary)
cost_jvm(S)     = Σ_ops jvm_cost(op, rows, width)
```

- 行数和行宽：首选 AQE 的 query stage 统计（已执行完的 stage 有准确值）；其次是 Spark CBO 的统计（`ANALYZE TABLE` 之后）；都没有就用文件大小乘以压缩率估算。
- 系数：用 D0 的 fallback 地图做回归，拟合 R2C 和 C2R 每行、每字节的耗时，以及 native 和 JVM 各算子相对的吞吐。
- 第一阶段只在日志里输出"规则决策"和"代价决策"不一致的地方，不改变计划。这样先验证模型准不准。

**第二阶段：在 AQE 中重新规划边界**

- 在 AQE 的每个 query stage 上应用代价决策。这时子 stage 已经执行完，行数是准确的，风险最低。
- 实现上，新增一个 `CostBasedConvertStrategy`，在 `removeInefficientConverts` 之后运行；用开关 `spark.auron.convert.costBased.enabled` 控制，默认关。
- 决策粒度是"段"而不是单个算子：枚举最多 K 个边界切法，用动态规划在树上求代价最小的标注（树形 DP：每个节点有 native 和 JVM 两个状态，边的代价就是转换代价）。

### 预期成果

- 有部分回退的 query：估计提速 10–30%，具体看 D0 测出的转换耗时占比。转换占比低的 query 基本没有变化。
- 附带产出：一个可以复用的"native 和 JVM 相对代价"模型，D3 的 join 策略也能用。

### 风险

| 风险 | 缓解 |
|---|---|
| 代价模型不准，反而更慢 | 第一阶段只记日志不改计划；第二阶段只在 AQE stage 上启用（统计是准确的）；功能开关默认关 |
| 新边界引入正确性问题（schema 改名、nullability） | 复用现有 `addRenameColumnsExec` 和 `ConvertToNative` 路径，不发明新的转换方式；TPC-DS 全量做结果对比 |
| 和 `requiredReservedOrder`、`childOrderingRequired` 这些标签交互 | 代价决策只允许在不改变 `outputOrdering` 的前提下移动边界 |
| 规划耗时增加 | 段的枚举数量设上限（K），树形 DP 是线性复杂度 |

### 验证

- D0 里"部分回退"的那批 query：比较规则决策和代价决策下的耗时。
- 结果正确性：TPC-DS 全部 query 和 vanilla 对比。

---

## D2. Shuffle 布局与编码

### 现状

- 单次 flush：`sort_batches_by_partition_id` 计算每行的分区 ID，然后 `counting_sort_and_interleave`（稳定）把行按分区排好，得到一个 sorted batch。
- 内存中的多个 sorted batch，用 `PartitionedBatchesIterator` 通过 `OffsettedMergeIterator`（`RadixQueue`）合并成按分区输出。#2787 之后会把多个分区合成一组（`PartitionsGroup`）；#2789 之后多个片段可以不合并直接序列化。
- spill：`SortShuffleRepartitioner::shuffle_write` 按分区把各个 spill 文件的字节区间直接拷贝拼接（`OffsettedMergeIterator`），不重新编码。
- 压缩：整个作业统一用一个 codec，每个块单独压缩，`SHUFFLE_COMPRESSION_TARGET_BUF_SIZE` 决定块大小。

### 问题

1. **跨 batch 的行序**：一个分区的数据来自多个 sorted batch，合并时是不是按 batch 的先后顺序，取决于 `RadixQueue` 对相同分区 key 的出队顺序。#1782 当时测到分区内只有 83.7% 的相邻行保持原序。上游现在单次 flush 已经稳定，**跨 batch 这部分需要重新测**。
2. **spill 之后**：每个 spill 内部是有序的，但拼接时 spill 之间的顺序同样取决于合并迭代器。而且每个 spill 是独立压缩的块，块变小了压缩率也会下降。
3. **codec 选不了**：lz4 和 zstd 只能整个作业统一选。宽表里低基数的字符串列、单调递增的整数列，适合先做编码（字典、delta、RLE）再压缩，现在都是直接把 Arrow IPC 的原始字节交给 codec。
4. **下游重复排序**：shuffle 只按分区 ID 排序。下游是 sort-merge join 或 sort agg 时，reduce 端还要再完整排一次。

### 方案

**D2.1 全链路保序（优先做，代价最低）**

- 先测量：在上游最新代码上重跑 #1782 的 `test_partitions_keep_input_order`，确认跨 batch 的行序到底有没有被打乱。
- 如果确实被打乱：把 `RadixQueue` 合并改成"按分区遍历，每个分区内按 batch 顺序取片段"，并和 #2787 的 `PartitionsGroup` 分组逻辑结合。所有 sorted batch 都在内存里，不需要通用的合并队列。
- spill 路径：spill 时把 batch 的序号记进 `Offsetted` 的元数据，合并时按 (分区, spill 序号) 排序；spill 本来就按时间先后产生，这个顺序天然有。

**D2.2 列感知的编码与压缩**

- 在 `IpcCompressionWriter` 前面加一层可选的列编码：
  - 字符串列：分区内的块级字典（一个块内 distinct 数低于阈值才启用）；
  - 整数和时间戳列：块内的 frame-of-reference 或 delta 编码；
  - 编码信息写进块头，reader 端对应解码。
- 编码方式按列、按块自适应：用前 N 个块做采样，比较编码前后的压缩字节，选更小的方案。
- 新的格式需要版本号；同一个 shuffle 的 writer 和 reader 都是 Auron，兼容性风险可控，但 RSS（Celeborn）路径要单独验证。

**D2.3 shuffle 内排序（Sort-in-Shuffle，实验性）**

- 当下游第一个算子是 SMJ 或 sort agg，并且排序 key 就是 shuffle key 时，在写端对分区内的数据按 key 排序：每次 flush 内排序，spill 合并时做 k-way merge。
- reader 端声明 `outputOrdering`，让 `EnsureRequirements` 省掉下游的 `SortExec`。
- 只在规划时能确认"下游需要同样的排序"时才启用，写端多出的排序开销换掉读端的一次完整排序。

### 预期成果

| 子项 | 预期 | 依据 |
|---|---|---|
| D2.1 | 如果跨 batch 仍乱序：shuffle 字节再少 5–20% | #1782 在旧基线上测得 −20%，上游的稳定 counting sort 已经拿走一部分 |
| D2.2 | 宽表、低基数列多的 query：shuffle 字节少 10–25% | 估计，需要实测；对数值很随机的列基本没有效果 |
| D2.3 | 带 SMJ 的 query：reduce 端排序时间大幅下降 | 写端排序是分摊的，总的 CPU 可能持平，收益主要在 reduce 端的 spill 和延迟 |

### 风险

| 风险 | 缓解 |
|---|---|
| D2.1 和上游 #2787/#2789/#2793 的快速路径冲突 | 以上游最新代码为准重写，只改合并顺序，不动分组和序列化 |
| D2.2 改变了 shuffle 文件格式 | 块头加版本号；功能开关；RSS 路径单独测试 |
| D2.2 编码带来的 CPU 开销超过省下的 IO | 采样之后自适应选择，收益低于阈值时直接走原路径 |
| D2.3 写端排序让 map 阶段变慢、spill 变多 | 只在下游确实需要该排序时启用；有 map 端 spill 的指标监控 |
| D2.3 `outputOrdering` 声明错误会导致结果错误 | 这是正确性风险，只在规划确定的情况下声明；加断言测试 |

---

## D3. Join 运行时策略

### 现状

- 广播 join：`BroadcastJoinExec` 支持 hash map 和直接广播行（`BuildInput::BroadcastRows`）两种 build 方式；无 key 的 join 走 `BnljJoiner`。
- Hybrid join（#2643）：`collect_lazy_build` 在 build 侧超过 `HYBRID_JOIN_ROWS_THRESHOLD` 或 `HYBRID_JOIN_MEM_SIZE_THRESHOLD` 时，切换成分桶的 hybrid hash join。
- SMJ 和 SHJ 都有 native 实现，由 Spark 规划时选定。
- 回退 BNLJ（广播侧要输出的 join 类型）：fork 里的 #1807 用两遍执行解决了，上游 PR #2768 还没合入。

### 问题

1. **策略只在规划时决定**：SHJ 和 SMJ 的选择依赖规划时的统计。build 侧实际很大时，只能退化到 hybrid join（分桶后仍是 hash join），不会切到 SMJ。
2. **阈值是固定的**：hybrid join 的阈值是全局配置，不感知 executor 当前可用的内存。
3. **#1807 的两遍执行**：第一遍的 bitmap 全部 collect 到 driver 再合并（见 ROADMAP 1.1），而且 probe 侧计算了两遍。

### 方案

1. **SHJ → SMJ 的运行时降级**：build 侧收集到一半就超过阈值时，如果下游不依赖 probe 侧的顺序，可以选择"两边都 native 排序后做 SMJ"，而不是分桶 hybrid join。代价比较复用 D1 的模型。
2. **内存感知的阈值**：hybrid join 阈值改成 `min(配置值, 当前 MemManager 可用内存 × 系数)`。
3. **#1807 改进**：
   - bitmap 用 `treeReduce` 在 executor 端合并，driver 只拿最终结果；
   - 探索在第一遍就输出 probe 侧的 join 结果并缓存（写到 shuffle 风格的本地文件），第二遍只输出 build 侧的行，这样 probe 侧只算一遍。

### 预期成果

- build 侧被低估的 join：避免 hybrid join 多轮分桶带来的额外 IO，大 build 侧的尾延迟改善（具体幅度要看 D0）。
- #1807 场景：driver 内存从 O(分区数 × bitmap) 降到 O(bitmap)，probe 侧计算量可以减半。

### 风险

| 风险 | 缓解 |
|---|---|
| 运行时切换 join 算法引入正确性问题（null 语义、outer join） | 只在 inner 和 left/right outer 上启用；复用已有 SMJ 实现，不新写 join |
| 运行时降级时，已经读进来的 build 数据要重放 | `collect_lazy_build` 已经有重放逻辑（`LazyBatchStreamAdapter` 拼接已读的 batch），可以复用 |
| 缓存 probe 结果会占用本地磁盘 | 只在 probe 结果小于阈值时缓存，否则退回两遍计算 |

---

## D4. Storage-Partitioned Join（SPJ）

### 现状

- Spark 3.3 以后，DSv2 source（Iceberg 等）可以通过 `KeyGroupedPartitioning` 声明"数据已经按 key 分组"，让 `EnsureRequirements` 省掉 join 两侧的 shuffle。
- Auron 的 Iceberg native scan（`thirdparty/auron-iceberg/.../NativeIcebergTableScanExec.scala`）：
  - `override val outputPartitioning = basedScan.outputPartitioning`，直接沿用原 `BatchScanExec` 声明的分区方式；
  - 但 `buildFilePartitions` 是用 `FilePartition.getFilePartitions` **按文件大小（maxSplitBytes）重新打包**，只有 `SinglePartition` 做了特殊处理。
- Delta：上游 `thirdparty` 下没有 Delta 的 native 集成。

### 问题

1. **潜在的正确性问题（需要验证）**：如果 `basedScan.outputPartitioning` 是 `KeyGroupedPartitioning`，但实际的 file partition 是按大小重新打包的，那么同一个 key 可能分散到多个分区，或者一个分区里混着多个 key。下游 join 如果因此省掉了 shuffle，结果就会出错。要么上游在别处已经拦掉了这种情况（还没找到），要么这是一个真实的 bug。
2. **SPJ 收益拿不到**：就算没有正确性问题，开启 SPJ 的 Iceberg 表经过 Auron 之后，也拿不到"免 shuffle join"的收益。
3. **Delta 没有 native SPJ**：和你在 delta-io/delta 上的 SPJ PR 是同一个问题空间。

### 方案

1. **先验证问题 1**：在 `AuronIcebergIntegrationSuite` 里加一个测试：两张按相同 bucket 分区的 Iceberg 表，开启 `spark.sql.sources.v2.bucketing.enabled`，做 join，并开 `checkSparkAnswerAndOperator`，同时断言计划里没有 shuffle。
   - 如果结果错误或者断言失败，就先修正确性：`KeyGroupedPartitioning` 时按 `inputPartitions` 的分组构造 file partition（一个 key group 一个分区），不要按大小重新打包。
2. **native SPJ**：
   - Iceberg：保留 Spark 计算出的 `commonPartitionValues` 和 `replicatePartitions`（`ShimsImpl` 已经在拷贝这些字段），按它们生成 native 的分区；
   - Delta：接入 Delta 的 native scan，并在规划时根据 Delta 的分区列或 liquid clustering 信息生成 `KeyGroupedPartitioning`。这一步和 delta-io 上的 PR 共享设计。
3. **部分聚簇（partial clustering）**：key 分布倾斜时，用 Spark 的 `applyPartialClustering` 拆分大分区，另一侧复制。

### 预期成果

- 问题 1 如果成立：修掉一个结果错误。这本身就是最大的价值。
- 分桶表的 join：省掉 join 两侧的 shuffle。对大表 join 来说，shuffle 通常是主要开销之一（具体占比由 D0 测）。

### 风险

| 风险 | 缓解 |
|---|---|
| Spark 3.3、3.4、3.5、4.x 的 SPJ API 和字段都在变 | 只支持 3.4 及以上；用 shim 隔离差异 |
| 分区数和声明的 partitioning 不一致会导致结果错误 | 构造分区之后加断言：分区数 = key group 数（或者复制后的数量） |
| Delta native scan 本身工作量很大 | 先做 Iceberg（已有 native scan），Delta 放到最后 |

---

## D5. AQE 和 native 统计校准

### 现状

- `NativeShuffleExchangeExec.mapOutputStatisticsFuture` 只向 AQE 报告 `bytesByPartitionId`，也就是**压缩后的字节数**。
- AQE 的分区合并（`advisoryPartitionSizeInBytes`，默认 64MB）和倾斜判断（`skewedPartitionThresholdInBytes`、`skewedPartitionFactor`）都是按字节来算的。

### 问题

Auron 的 shuffle 比 vanilla 小 36%（#1782 之后是 49%），但 AQE 的阈值是按 vanilla 的压缩率调出来的。结果是：

1. **分区合并过度**：同样 64MB 的目标，Auron 的每个合并分区包含的行数大约是 vanilla 的 1.5–2 倍。reduce 任务更少、更大，并行度下降，spill 可能变多。
2. **倾斜漏判**：倾斜分区的字节数被压缩率"缩小"了，更难超过阈值，倾斜处理被触发得更少。
3. **效果不稳定**：压缩率随数据特征变化，D2 的优化越成功，这个偏差越大。

### 方案

1. **在 native 端统计未压缩大小**：shuffle 写的时候已经知道每个分区写入了多少行，以及 Arrow 未压缩的估计大小（`get_estimated_materialized_mem_size`），把这两个值和压缩字节一起回传。
2. **向 AQE 报告校准后的大小**：
   - 模式 A（默认）：报告"未压缩估计大小 × vanilla 等价系数"，让 AQE 的阈值语义和 vanilla 对齐；
   - 模式 B：直接报告压缩后的字节（现状），保持兼容；
   - 开关：`spark.auron.aqe.statsMode = compressed | calibrated`。
3. **倾斜判断用行数**：Spark 的 `MapOutputStatistics` 只接受字节数，所以行数信息只能通过模式 A 间接体现；更进一步可以在 shim 里扩展 `OptimizeSkewedJoin` 的判断，这一步放到后面再做。

### 预期成果

- reduce 任务的数量和单任务的数据量回到和 vanilla 接近的水平；本来就因为合并过度而 spill 或拖尾的 query 会受益。
- D2 的 shuffle 压缩收益不再被 AQE 的副作用抵消。
- 工作量小，主要在 `NativeShuffleExchangeExec` 和 shuffle writer 的指标回传。

### 风险

| 风险 | 缓解 |
|---|---|
| 校准系数选错，合并不足导致小任务过多 | 系数可配置；先用 TPC-DS 扫一遍取经验值 |
| 修改报告给 AQE 的字节数，会影响 Spark UI 上的 shuffle 指标解读 | UI 上的指标保持真实压缩字节，只改喂给 `MapOutputStatistics` 的值 |
| RSS 路径（`AuronRssShuffleWriterBase.getPartitionLengths`）的统计来源不同 | 两条路径分别实现和测试 |

---

## D6. 内存与 spill

### 现状

- `MEMORY_FRACTION` 和 `PROCESS_MEMORY_FRACTION` 决定 native 可用的内存；`NUM_MAX_SPILLING_CONSUMERS` 和 `MEM_SPILL_WATERMARK_L1/L2` 协调哪些 consumer 何时 spill；#2644 把显式 spill 和准入控制分开了。
- spill 的压缩用 `SPILL_COMPRESSION_CODEC`，和 shuffle 分开配置。
- shuffle writer 的 staging 内存按 2 倍计算（为排序副本预留），达到 `suggested_batch_mem_size` 就 flush。

### 问题

1. **spill 小块**：shuffle 在内存紧张时 spill 得很频繁，产生很多小 spill。最终合并时是字节拷贝拼接，小块会降低压缩率（D2 问题 2），也增加随机 IO。
2. **水位线是静态的**：L1、L2 是固定比例，不考虑 consumer 的类型。比如 agg 的 spill 代价远高于 shuffle buffer 的 spill，却按同样的水位处理。

### 方案

1. **spill 合并（compaction）**：spill 数量超过 N 时，在后台把相邻的小 spill 按分区合并、重新压缩成大块。复用 D2.1 的保序合并。
2. **按 spill 代价排序**：MemManager 选择 spill 对象时，优先选"每释放 1MB 内存代价最低"的 consumer（比如 shuffle buffer 优先于 agg hash table）。consumer 自己报告 spill 代价的估计值。

### 预期成果

- 内存紧张的 query：spill 字节和 spill 文件数下降，尾延迟改善。
- 优先级低于 D2 和 D5，D0 显示 spill 占比高时再做。

### 风险

| 风险 | 缓解 |
|---|---|
| 后台 compaction 和前台写争抢 IO 和 CPU | 限流；只在 spill 数量超过阈值时触发 |
| 改动 MemManager 的选择逻辑可能引发 OOM 或死锁 | 只改排序，不改准入和水位；加压力测试 |

---

## 2. 里程碑

| 里程碑 | 内容 | 退出条件 |
|---|---|---|
| M0（第 1–2 周） | D0 基准测试工具、fallback 地图、flamegraph | 产出"慢 query 和原因"表 |
| M1（第 3–5 周） | D2.1 全链路保序，D5 AQE 校准 | TPC-DS 上 shuffle 字节、reduce 任务数、耗时三项对比 |
| M2（第 6–8 周） | D4 问题 1 的验证和修复；D2.2 列编码原型 | SPJ 测试通过；编码收益的实测数字 |
| M3（第 9–14 周） | D1 第一阶段（只记日志）→ 第二阶段（AQE 中启用）；或者 D4 native SPJ | 二选一，取决于 M0 的结论 |
| 持续 | D3、D6 | 按 D0 的数据决定 |

## 3. 总体风险

- **和上游分叉**：上游 shuffle 和 join 的代码变化很快（最近两周就有 4 个 shuffle 相关的 PR）。缓解：每个设计项一个分支，每两周 rebase；改动尽量集中在新增的模块或函数里，少改共享路径。
- **正确性**：D1、D2.3、D4 都会影响计划的结构或分区语义。缓解：每一项都用 TPC-DS 全量和 vanilla 对比结果，并加专门的断言测试。
- **收益估计偏差**：本文的所有数字都是估计，M0 之后要根据实测重新排序。

## 4. 待验证的问题（按优先级）

1. [ ] D4：Iceberg native scan 在 `KeyGroupedPartitioning` 下的分区是否和声明一致？（可能是正确性 bug）
2. [ ] D2.1：上游最新代码中，跨 sorted batch 和跨 spill 的分区内行序，是否仍然被 `RadixQueue` 打乱？
3. [ ] D5：Auron 和 vanilla 在同一个 query 上，AQE 合并后的 reduce 任务数和单任务行数差多少？
4. [ ] D1：TPC-DS 中有多少 query 存在部分回退？R2C 和 C2R 的耗时占比是多少？
5. [ ] D3：hybrid join 在 TPC-DS SF100 上实际触发了多少次？
