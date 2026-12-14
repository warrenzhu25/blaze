# Auron Fork：分支审阅与性能优化路线图

> 维护者：Warren（warrenzhu25/blaze）
> 基线：apache/auron `master`（2026-12-13）
> 目的：这个 fork 不一定往社区合并，主要用来做自己的性能改进，以及优化器、分布式执行方面的实验。本文档记录现有分支的状态，以及后续按什么顺序推进。

---

## 0. 使用约定

- **每个优化一个开关**：新功能都挂一个独立的 `spark.auron.xxx.enabled` 配置，默认关闭，这样能在同一个 jar 上做 A/B 对比。
- **每个优化一个分支**：从最新的上游 master 拉出来，分支名用 `perf/<主题>`、`opt/<主题>`、`dist/<主题>`。
- **定期 rebase 上游**：建议每两周一次，避免像 hash 和 ORC 那几个分支一样被上游的修复覆盖掉。
- **结果要能复现**：每个优化都把基准数字记进第 3 节的结果表，并写清楚数据规模、集群配置和 commit。

---

## 1. 现有分支状态（截至 2026-12-13）

| 分支 | 状态 | 处理 |
|---|---|---|
| `auron-tokio-worker-threads-default` | 已合入上游（#2587） | 删除 |
| `auron-1807-empty-probe-build-left` | 上游 PR #2768 open | 按 1.1 修改 |
| `auron-2590-date-trunc-timezone` | 上游 PR #2763 open | 小问题，见 1.3 |
| `auron-1782-shuffle-keep-input-order` | 未提 PR | 保留，作为 shuffle 方向的基础，见 1.2 |
| `auron-orc-not-null-pushdown` | 未提 PR，仍有价值 | rebase 到 #2725 之后，见 1.4 |
| `auron-2586-zero-length-read` | JNI 那部分上游已修 | 只保留 `read_fully` 提前返回和测试 |
| `auron-decimal-spark-hash` | 已被上游 #2730 覆盖 | 删除 |
| `auron-float-spark-hash` | NaN 部分已被 #2730 覆盖 | 只保留 -0.0 规范化，见 1.5 |
| `auron-1524-multi-count-distinct-test` | 仅测试 | 可直接保留或提交 |
| `docs/architecture` | 内容完全包含在 `deepdive` 中 | 删除 |
| `deepdive` | 架构文档 | 个人笔记 |
| `add-contributing-guide` | 分支名和内容（ARCHITECTURE）不符 | 改名或合进 `deepdive` |
| `study-guide` | 含 2.8 MB EPUB 二进制文件 | 只留在个人 fork |

### 1.1 #1807 BNLJ 两遍执行：待办

- [ ] `NativeBroadcastJoinBase.collectBuildMatched`：`a.zip(b).map` 会生成装箱的 `(Byte, Byte)` 数组，而且所有分区的 bitmap 都 collect 到 driver。改成原地 while 循环做 OR，或者用 `treeReduce` 在 executor 端先合并。
- [ ] `broadcast_join_exec.rs` 的 `BucketedGroups`（hybrid join）分支没有处理 `build_matched_mode`。Export/Import 模式下如果走到这条路径，应该直接报错，否则结果会悄悄出错。
- [ ] 第一遍 export job 用的是 `SparkMetricNode(Map.empty, Nil)`，UI 上看不到这次额外扫描 probe 侧的开销。至少加上耗时和行数指标。
- [ ] bitmap 下标依赖"每个 task 中广播行的顺序完全一致"，目前只校验了长度。在注释里写明这个前提，或者加一个校验和。

### 1.2 #1782 shuffle 保序：待办

- [ ] `PartitionedBatchesIterator` 删掉了原来 "last chunk not fully consumed" 的保护。调用方没把迭代器读完时，行会被悄悄丢掉。至少加一个 `debug_assert`。
- [ ] `sorted_indices` 每行多分配了 16 字节（原来是原地复用 `partition_indices`），可以继续复用。
- [ ] `next_partition_chunk` 对每个分区都扫一遍所有 sorted batch，复杂度是 O(P×B)。分区数上万、batch 又多的时候要测一下。
- [ ] 只有内存路径保序，spill-merge（`SortShuffleRepartitioner::shuffle_write`）跨 spill 不保序。下一步可以考虑让 spill 也保序。

### 1.3 #2590 date_trunc：小问题

- [ ] 超出 chrono 范围的时间戳返回 NULL，Spark 不会。
- [ ] 格式来自列的时候，每行都要分配一次 `to_uppercase`，可以改成不区分大小写的直接匹配。
- [ ] chrono-tz 和 JDK 的 tzdata 版本可能不一致，需要记录下来。

### 1.4 ORC NOT 下推：rebase 时注意

- 上游 #2725 修了 NOT 下面"部分转换"的问题，但 `IsNotNull` 仍然发出 `Predicate::not(Predicate::is_null(..))`（上游 `orc_exec.rs` 大约在 679、687、703、721、746 行）。
- 上游已改用 `expr.downcast_ref::<T>()` 的写法，rebase 会冲突，需要手工合并。
- [ ] 读一遍 vendored orc-rust 0.7.1 对 `Predicate::Not` 的求值代码，确认"对 may-match 取反"这个根因。目前只凭 commit 里的复现结果，还没读过源码。
- [ ] 确认 `NOT IN` 列表里包含 NULL 字面量时，改写成一串 `!=` 后语义仍然正确。

### 1.5 float hash：只保留 -0.0

- 上游 `spark_hash.rs` 的 `float32_bits` 和 `float64_bits` 只规范化 NaN，不处理 -0.0（Spark 3.2 之后由 SPARK-35207 引入）。
- [ ] `shimVersion().compareTo("spark-3.2")` 是字符串比较，改成按版本号比较。
- [ ] `OnceLock` 按进程缓存配置，加注释说明这样做为什么成立（同一个 executor 的 Spark 版本不变）。
- [ ] 上游 #2730 说明里提到 SQL 的 `xxhash64` 仍然走 DataFusion 的实现，要确认这个分支的测试覆盖到了。

---

## 2. 路线图

总体思路：Auron 是"Spark 规划、native 执行"的结构，真正能做出差异的地方有三处：**算子之间的边界、shuffle、运行时的自适应决策**。

### Phase 0：测量基础（1～2 周，必须先做）

- [ ] **基准测试工具**：TPC-DS SF100，parquet 和 orc 各一份，三组对比：vanilla Spark、上游 Auron、fork + 开关。每次运行自动输出每个 query 的耗时、shuffle 字节数和对比表。
  - 可以复用 `warrenzhu25/Tpc-benchmark` 和 Spark-Insight（MCP）。
- [ ] **fallback 地图**：每个 query 记录哪些算子没有转成 native（`neverConvertReasonTag` 和 `convertToNonNativeReasonTag`），以及插入了多少个 ConvertToNative / C2R。
  - 入口：`AuronConvertStrategy.scala`、`AuronConverters.convertSparkPlanRecursively`、`AuronPlanDiagnostics.scala`。
- [ ] **native 热点**：对 native 进程用 `perf record` 生成 flamegraph，按算子拆开看。
- [ ] 产出：一张"Auron 比 vanilla 慢的 query 和原因"表。这张表决定后面各项的优先级。

### Phase 1：Shuffle（最快出可量化结果）

已有基础：#1782 保序之后，TPC-DS SF10 的 shuffle 写入量少了 20%。

- [ ] **spill 路径也保序**：补上 1.2 的最后一项。
- [ ] **按分区自适应压缩**：根据数据特征选 codec 和 level，或者先用字典或 delta 编码再压缩。
  - 入口：`shuffle/buffered_data.rs`、`datafusion-ext-commons/src/io/ipc_compression.rs`。
- [ ] **shuffle 时顺带按 key 排序**：输出对 partition 内的 key 有序，并把这个有序性暴露给 Spark 的 `outputOrdering`，让下游的 sort-merge join 和 agg 省掉一次排序。
  - 难点：要和 `requiredReservedOrder`、AQE 分区合并兼容。
- [ ] **RSS（Celeborn）**：push-based shuffle 和分区合并，减少小文件和随机读。
  - 入口：`shuffle/rss*.rs`。

### Phase 2：Native 感知的优化器（差异化最大）

- [ ] **基于代价的 fallback 边界**：现在的 `AuronConvertStrategy.removeInefficientConverts` 是规则式的（比如"非 native 子节点上面不用 NativeFilter"）。改成按代价判断：把一段子计划转成 native 之前，先估算"转换开销 + native 收益"，避免出现 native、JVM、native 来回转换的夹心计划。
  - 第一步：用 Phase 0 的 fallback 地图和 C2R 统计做一个简单的代价模型（行数 × 列宽 × 转换系数）。
  - 这是最适合写成文章的一项。
- [ ] **运行时 join 策略切换**：根据 build 侧的实际大小，在 hash join 和 sort-merge join 之间切换。上游已有 hybrid join，先读 `broadcast_join_exec.rs` 的 `collect_lazy_build`，搞清楚它和 AQE 怎么分工。
- [ ] **native runtime filter**：bloom filter 或 min-max 的动态过滤下推到 native scan。先确认上游对 Spark `InjectRuntimeFilter` 产生的 `BloomFilterMightContain` 支持到什么程度。
- [ ] **延迟物化**：上游已有 `auron-2759-lazy-materialization` 分支，先跟进它的进度，避免重复。
- 已存在，不用做：partial agg skipping（`PARTIAL_AGG_SKIPPING_*` 配置）。

### Phase 3：分布式执行

- [ ] **native Storage-Partitioned Join**：对分桶或按分区布局的 Delta/Iceberg 表直接免 shuffle join。和 Delta SPJ 的 PR 是同一条线。
- [ ] **AQE 和 native 统计打通**：把 native 算子的真实行数和字节数回传给 AQE，让 skew join 和分区合并的决策更准。
- [ ] **BNLJ 的两遍执行优化**（接着 #1807）：第一遍 bitmap 用 treeReduce 合并，并评估能不能复用第一遍的 probe 结果，避免把 probe 侧计算两次。

---

## 3. 结果记录

| 日期 | 分支 / 开关 | 数据集 | 指标 | 基线 | 优化后 | 变化 | commit |
|---|---|---|---|---|---|---|---|
| 2026-10 | #1782 shuffle 保序 | TPC-DS SF10 | shuffle 写入总量 | 78.85 GB | 63.05 GB | −20% | bfa40d4e |
| 2026-10 | #1782 shuffle 保序 | TPC-H SF10 Q4 | lineitem shuffle B/row（有序源） | 2.84 | 2.37 | −16.5% | bfa40d4e |

---

## 4. 建议顺序

1. Phase 0 测量基础，包括 fallback 地图
2. 清理分支：删除已合入或已被覆盖的分支，rebase ORC 和 float hash 两个分支
3. Phase 1 shuffle：spill 保序，然后自适应压缩
4. Phase 2 或 Phase 3 二选一主攻：代价式 fallback 边界，或者 native SPJ
