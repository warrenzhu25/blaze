# 04. 自定义 DataFusion 算子与 Spark SQL 语义兼容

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
