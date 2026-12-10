# 06. Apache Auron vs Apache DataFusion Comet 深度对比与架构启示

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
