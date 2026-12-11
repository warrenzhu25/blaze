> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/auron-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/auron-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](auron-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](auron-study-guide-zh-CN.epub)

# Apache Auron 原理与核心源码深度导读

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
