# 第 00 篇：为什么需要 Apache Auron——超大规模生产 Spark 加速之路与竞品全景

如果你把 Apache Spark 比作一支覆盖全国的超级物流车队，那么它最引以为傲的能力是**全局分布式调度**：把几百 TB 的海量数据切分成几万个分片（Partition），分派给几千台机器并行处理，任何一台机器中途宕机，调度器都能依据血缘关系（Lineage）精准重算丢失的分片。

但当每一个包裹真正到达单台 Executor 机器、进入“拆箱扫描、过滤、聚合、关联”的最后一公里计算阶段时，运行在 Java 虚拟机（JVM）之上的传统 Spark 就会撞上一堵看不见却极其坚硬的物理墙：**CPU 算力被行式布局、虚函数调用和垃圾回收（GC）吃掉了一大半，而容器内存也在对象膨胀和堆外失控之间摇摇欲坠**。

**Apache Auron（Incubating）**（前身为快手开源并于 2025 年捐赠进入 Apache 孵化器的 **Blaze**）要解决的，正是这笔横亘在所有超大规模数据平台面前的算力与内存账单。本书所有版本细节、算子清单与配置默认值均基于 **Apache Auron `10.0.0-SNAPSHOT`**（内置定制 DataFusion `v55.2.0-auron` 与 `arrow-rs v59.2.0-auron`）核验。作为开篇，我们将从零建立底层硬件与执行模型的直觉，看清传统 Spark 的性能天花板在哪里，横向拆解 Auron、DataFusion Comet、Gluten 与 LakeSail 四大路线的核心差异，并俯瞰 Auron 的分层架构与一次真实查询的全生命周期。

---

## 一、零门槛前置背景：传统 JVM Spark 的性能天花板在哪里？

很多工程师听说过“列式向量化”和“原生引擎更快”，但往往只停留在概念层面。要真正理解 Apache Auron 为什么能带来 2 倍到 4 倍的端到端提速，我们必须把镜头拉近到 CPU 缓存行（Cache Line）和字节排列的微观世界。

### 1. 行存（`UnsafeRow`）vs 列存（Arrow）：一次算得清的缓存带宽账

早在 Spark 1.5 时代，Spark 社区就推出了著名的 **Tungsten（钨丝计划）**，放弃了用普通 Java 对象（`Object[]`）表示每一行数据，转而采用紧凑的二进制行存格式 **`UnsafeRow`**。`UnsafeRow` 把一行的所有字段连续排布在同一块内存里：开头是 Null 位图（Null Bitset），紧接着是定长字段区（每列固定占 8 字节，变长字段在此存放偏移量和长度），最后是变长数据区（如 UTF-8 字符串字节）。

`UnsafeRow` 确实大幅减少了 Java 对象头开销，但它在现代分析型查询（OLAP）里有一个无法回避的硬伤——**按行排布对 CPU 缓存极度不友好**。

假设一张电商订单宽表有 100 列，平均每行占 1024 字节，其中 `amount`（订单金额，8 字节 `Double`）只是第 17 列。现在我们要执行一条极普通的汇总 SQL：`SELECT SUM(amount) FROM orders`。

我们来算一笔精确的硬件带宽账（现代 x86/ARM CPU 每次从主存搬运数据到 L1/L2 缓存的最小单位是一个 **64 字节的缓存行 Cache Line**）：

- **在 Spark `UnsafeRow` 行存模型下**：第 1 行的 `amount` 和第 2 行的 `amount` 在内存里相隔整整 1024 字节。每读取 1 个 8 字节的 `amount`，CPU 都必须把包含它在内的 64 字节缓存行整个加载进 L1 缓存，其中其余 56 字节全是隔壁无关列的数据（缓存利用率仅 `8 ÷ 64 = 12.5%`）。处理 1 亿行数据，CPU 至少需要从内存搬运 `1 亿 × 64 字节 ≈ 6.4 GB` 的数据（在开启相邻缓存行硬件预取的现代 x86 CPU 上，单次常拉取 128 字节，实际带宽消耗更高，6.4 GB 只是下界），且跨步访问（Stride = 1024 B）会让预取效率大打折扣。
- **在 Apache Arrow 列存模型下**：所有行的 `amount` 被紧密拼接在同一块连续内存中，旁边没有任何其他列。一个 64 字节的缓存行里正好装满 **8 个连续的 `Double` 数值**（缓存利用率 `100%`）。处理同样 1 亿行数据，只需搬运 `1 亿 × 8 字节 ≈ 800 MB` 的连续内存——内存带宽消耗降至原来的 **1/8**。

```text
  [ 行存 UnsafeRow: 按行拼接, 求 SUM(amount) 时跨步跳跃 ]
  Row 0: [id|uid|...|amount_0|...|remark]  <- 每 1024B 才取 8B
  Row 1: [id|uid|...|amount_1|...|remark]  <- Cache Line 利用率 12.5%
  Row 2: [id|uid|...|amount_2|...|remark]

  [ 列存 Arrow RecordBatch: 同列紧凑连续, 契合缓存行与 SIMD ]
  id     列: [id_0 | id_1 | id_2 | id_3 | id_4 | id_5 | id_6 | id_7]
  amount 列: [a_0  | a_1  | a_2  | a_3  | a_4  | a_5  | a_6  | a_7 ]
              +-------- 1 条 AVX-512 指令同时累加 8 个 --------+
```

### 2. SIMD 向量化与 CPU 流水线停顿

光省下内存带宽还不够，算力本身的差距同样惊人。现代服务器 CPU 普遍支持 **SIMD（Single Instruction, Multiple Data，单指令多数据流）** 硬件扩展，例如 Intel/AMD 的 AVX2（256 位宽寄存器，单条指令同时计算 4 个 64 位整数或 8 个 32 位整数）和 AVX-512（512 位宽，单条指令处理 8 个 64 位数值），以及 ARM 服务器的 NEON/SVE。

原生 Spark 虽然通过 **全阶段代码生成（Whole-Stage Codegen，简称 WSCG）** 把 `Filter -> Project -> HashAggregate` 拼成一段紧凑的 Java 字节码交由 JIT（Just-In-Time，即时编译器）编译执行，消除了传统火山模型（Volcano Model，每次迭代仅拉取一行的拉模型）的虚函数调用，但它依然是**逐行（Row-at-a-Time）处理的编译执行模型**，而不是按批（Batch-at-a-Time）的列式向量化执行：

1. 循环体里混杂着大量的空值判断（`if (isNull)`）、行偏移解析、哈希表探测和跨列读取，存在大量不可预测的条件分支。一旦 CPU 分支预测失败（Branch Misprediction），一次流水线冲刷就会损失 15～20 个时钟周期。
2. JVM 的 C2 即时编译器（JIT）面对带有复杂边界检查和 `Unsafe` 指针偏移的行式循环，很难将其自动向量化为 AVX2/AVX-512 指令。

反观基于 Rust + Apache Arrow 的原生向量化引擎：它以**批（`RecordBatch`，Auron 默认 10000 行）**为单位在紧凑的列数组上运行紧凑内核循环。空值判断被拆成独立的位图掩码（Null Bitmap）按位运算，数据数组本身是连续无空洞的原始数值切片。对定长数值计算内核（过滤、算术、聚合累加），LLVM（主流底层编译器后端框架）自动向量化与显式 SIMD 内核可以带来接近 SIMD 宽度量级的吞吐提升；而对哈希探查、变长字符串处理等不易自动向量化的算子，核心收益则主要来自更高的 CPU 缓存局部性、更少的分支预测失败以及零 GC 分配开销。

### 3. JVM 垃圾回收（GC）与双倍内存税

在 TB 级离线数仓作业中，JVM 的内存模型还会带来两笔沉重的“隐形税”：

- **对象膨胀税**：虽然 `UnsafeRow` 尽量避免创建对象，但一旦涉及字符串处理（`UTF8String` 转 Java `String`）、正则表达式、JSON 解析、复杂集合（`Array`/`Map`）或自定义 Hive UDF，JVM 堆内瞬间就会涌现数以亿计的短生命周期对象。在 64 位 JVM 中，哪怕一个只有 10 字节的字符串，加上对象头（12～16 字节）、引用指针和对齐填充，实际占用内存往往高达 48～64 字节，膨胀 4～6 倍。
- **GC 停顿与长尾毛刺**：当 Executor 堆内存配到 16 GB 甚至 32 GB 时，一旦并发运行多个重聚合或大 Shuffle 任务，G1GC（JVM 的 Garbage-First 垃圾回收器）很容易触发长时间的 Mixed GC 甚至 Full GC（Stop-The-World，全局暂停所有业务线程），导致某个 Task 卡住几十秒，拖慢整个 Stage（Spark 调度阶段）的完成时间（长尾效应），甚至引发心跳超时被 Driver（Spark 调度总控进程）误判为 Executor 失联。

而 Rust 编译出的原生机器码完全没有运行时 GC：每一块 Arrow 缓冲区、哈希表槽位、排序暂存区都通过确定的所有权（Ownership）和作用域生命周期（RAII）在逻辑上确定性释放，彻底消除了 GC 停顿毛刺。需要注意的是，逻辑释放并不等于操作系统物理常驻内存（VMRSS，常简称为 RSS）立即同步回落——底层高性能原生内存分配器（如 jemalloc / mimalloc）通常会缓存已释放的内存页以加速后续复用，这也正是第 04 篇 Auron 专门引入 `procfs` 物理 VMRSS 水位监控的核心原因。

### 4. 为什么不干脆抛弃 Spark，换一个纯 Rust/C++ 新引擎？

既然 JVM 有这么多历史包袱，为什么各大互联网公司不直接把 Spark 拆掉，全量迁到纯 Rust 或纯 C++ 的全新分布式引擎？

答案非常现实——**存量生态的迁移引力是天文数字**。一家中大型企业的数据平台往往沉淀了：

- 数十万条经过多年业务打磨的 Spark SQL / PySpark（Spark Python 接口）ETL（数据抽取、转换与加载）任务；
- 成千上万个用 Java/Scala 编写的历史 Hive UDF、UDAF（用户自定义聚合函数）、UDTF（用户自定义表生成函数，内含风控规则、业务解密、私有埋点解析）；
- 深度定制的 YARN / Kubernetes 资源调度队列、血缘治理、权限鉴权（如 Apache Ranger / Sentry），以及与开源湖仓表格式 Iceberg / Hudi / Paimon 和 Hive Metastore（Hive 元数据服务）的集成链路。

让全公司几百个业务团队重写 SQL 和 UDF 是绝对不可能完成的任务。于是，行业不约而同走向了一条最务实的演进路线——**外挂式原生加速（Plugin-based Native Acceleration）**：

> **保留 Spark 最擅长的分布式控制面（SQL 解析、Catalyst 优化、AQE 动态调度、Task 容错重试与周边生态），只把单机 Executor 内部最耗 CPU 与内存的物理计算算子，无感下沉到 Rust 原生向量化引擎中执行。**

---

## 二、从 Blaze 到 Apache Auron：超大规模生产熔炉与竞品全景

### 1. 出身决定基因：从快手 Blaze 到 Apache Auron

Apache Auron（Incubating）并非实验室里的纸面原型，它的前身是快手在超大规模生产集群中长期打磨并开源的 **Blaze** 项目（2025 年捐赠进入 Apache 软件基金会孵化器并更名为 **Apache Auron**）。在每天处理数十 PB 数据、几十万个核心离线与实时作业的真实集群里，工程师面对的绝不是干干净净的 TPC-H（国际标准决策支持型 SQL 基准测试）SQL，而是最严苛的生产现实：

- 动辄上百列的超级宽表 Join，且统计信息经常失真（优化器以为小表只有 10 MB，运行时实际数据量却暴涨到数百 MB）；
- 超过一半的核心 ETL 脚本里夹杂着历史遗留的 Java / Hive UDF；
- 计算节点普遍走向云原生与存算分离，全面依赖 **Apache Celeborn** 或 **Apache Uniffle** 等远程 Shuffle 服务（RSS）；
- 容器内存配额卡得很严，一旦堆外内存失控就会被 Kubernetes cgroup（Linux 控制组，负责容器资源隔离与配额限制）OOM Killer（内核内存超限强杀机制，Exit 137）或 YARN NodeManager（YARN 节点管理守护进程，`-104` / `143`）强制终止。

正是这种出身塑造了 Apache Auron 极具辨识度的工程基因：**不追求学术洁癖，一切架构决策服务于生产一线的四个硬指标——稳（防 OOM、降低进程崩溃风险）、快（吃透向量化与 RSS）、省（压低集群核时与内存成本）、全（不因 UDF 断链、兼顾 ORC / Parquet 主流列式文件格式与多引擎）**。

### 2. 四大主流原生加速路线深度横向对比

目前在 Spark 原生加速赛道上，有四位极具代表性的选手：**Apache Auron（Incubating）**、**Apache DataFusion Comet**、**Apache Gluten（Velox / ClickHouse）**，以及纯 Rust 重写派 **LakeSail（Sail）**。以下对比基于 **截至 2026 年初** 各项目公开主线（Auron `10.0.0-SNAPSHOT`、Comet `1.3.x`、Gluten `1.x`、Sail `0.x`），拆分为两张紧凑对比表便于阅读：

#### 表 1：内核架构、稳定性与多引擎定位

| 对比维度 | Apache Auron（原 Blaze） | Apache DataFusion Comet | Apache Gluten（Velox） |
| :--- | :--- | :--- | :--- |
| **底层内核** | Rust（定制 DataFusion `v55.2.0-auron` + 大量自研算子） | Rust（紧跟上游 DataFusion + `datafusion-spark`） | C++（Meta 开源向量化库 Velox 或列式数据库引擎 ClickHouse） |
| **核心哲学** | 超大规模生产实用主义，专治 OOM / UDF / RSS 痛点 | 上游优先（Upstream-First），紧贴社区标准反哺 | 多后端抽象，复用大厂 C++ 向量化底座 |
| **内存安全与稳定性** | 高（Rust 内存安全 + `catch_unwind` 拦截 panic，**显著降低**但不能完全消除进程崩溃风险） | 高（纯 Rust，内存安全） | 较低（C++ 工具链重，越界易导致 Executor Core Dump 崩溃转储） |
| **多引擎方向** | 多前端对一内核：Spark（主力）+ Flink 扩展 | 专注 Apache Spark | 主线为 Spark（近期也在孵化实验性 Flink/velox4j 路径） |

> 注：**LakeSail（Sail）** 走了另一条路线：同样基于 Rust + DataFusion，但彻底去除 JVM 与 JNI 边界，用纯 Rust 重写分布式执行引擎并兼容 Spark Connect（Spark 客户端-服务端解耦远程协议），因此无法直接复用 JVM 进程内的历史 Java/Hive UDF。

#### 表 2：生产核心能力对比（UDF、内存溢写、RSS 与文件格式）

| 对比维度 | Apache Auron（原 Blaze） | Apache DataFusion Comet | Apache Gluten（Velox） |
| :--- | :--- | :--- | :--- |
| **Java/Hive UDF** | 原位回调 JVM（支持 `grouped_fused` 融合代码生成），不断链 | 不支持表达式通常触发父算子回退 JVM | 支持 `ColumnarPartialProjectExec`（仅 UDF 列回 JVM），其余情况回退算子 |
| **防 OOM 溢写** | `offHeap=false` 管 `memoryOverhead`；**堆外 → JVM 堆内 → 磁盘**两级溢写目标 + 进程 RSS 兜底 | `offHeap=true` 对接 Spark `TaskMemoryManager` → DataFusion 落盘 | Velox Memory Arbitrator 对接 Spark 堆外配额 → 落盘 |
| **远程 Shuffle（RSS）** | 一等公民集成 Celeborn（0.5/0.6）与 Uniffle，Spill 即直推 | 以本地原生 Shuffle 为主，RSS 能力逐步演进 | 支持 Celeborn / Uniffle |
| **ORC 与湖仓** | 原生 Parquet + **原生 ORC**；SPI 支持 Iceberg/Hudi/Paimon | 强于 Parquet + Iceberg-rust，几乎无原生 ORC 扫描支持 | 支持 Parquet/ORC 及 Iceberg/Delta |

这张对比揭示了三个清晰的行业分水岭：

1. **为什么不用 C++（Gluten/Velox）？** Velox 的单机算力很强，但 C++ 编译依赖重，线上遇到空指针解引用或内存越界会导致整个 Executor 直接发生段错误（SIGSEGV）崩溃。Auron 选择 Rust，靠编译期借用检查消灭绝大多数内存安全缺陷，再辅以 JNI 边界的 `catch_unwind` 防火墙拦截可展开的 Rust Panic（注：`catch_unwind` 无法拦截 `panic=abort`、栈溢出、JNI/Arrow FFI 等 `unsafe` 边界或 LZ4/Zstd 等高速无损压缩 C 依赖库中的段错误，也无法拦截分配器 OOM abort，但已将进程级崩溃概率大幅压低）。
2. **为什么不直接照搬上游 DataFusion（Comet 路线）？** Comet 坚持上游优先非常优雅，升级维护负担轻。但上游 DataFusion 最初是按单机 OLAP 引擎设计的，面对超大规模 Spark 集群里常见的“广播表统计估算偏小暴涨”、“几百列宽表高基数 Partial 聚合”、“大量历史 Hive UDF”和“闲置 JVM 堆内内存借用”等问题，很难要求上游社区为了 Spark 的历史包袱大改架构。Auron 选择了一条更硬核的路：**保留 DataFusion 的 `ExecutionPlan` Trait（Rust 接口特征）与 Arrow 底座，但果断通过定制分支和 `datafusion-ext-plans` 重写核心重算子**。
3. **为什么不直接彻底去 JVM（LakeSail 路线）？** 彻底抛弃 JVM 虽然消除了 JNI 边界，但也同时割断了与存量 Spark 调度器、YARN/K8s 插件、以及海量历史 Java/Hive UDF 的无缝兼容性。对于已经重度投入 Spark 生态的企业来说，Auron 这种“不改一行 SQL、不换调度器、随时可灰度回退”的外挂模式，落地阻力小了两个数量级。

---

## 三、Apache Auron 全景架构：模块划分与三大核心权衡

### 1. 四层全景架构与代码仓库地图

为了让你在不打开源码的情况下，也能在脑海里清晰定位 Auron 每一个组件的位置与职责，我们把整个系统的四层架构与核心模块一一对应画出来：

```text
  +----------------------------------------------------------------+
  | 第一层: 上层引擎适配层 (Scala / Java)                          |
  | +----------------------------+  +----------------------------+ |
  | | spark-extension + spark-ui |  | auron-flink-extension      | |
  | | - AuronSparkSessionExt     |  | - AuronStreamPlanner       | |
  | | - AuronConvertStrategy     |  | - OperatorFusionProcessor  | |
  | | - SparkOnHeapSpillManager  |  | - FlinkNodeConverter       | |
  | | - thirdparty (Celeborn/    |  +-------------+--------------+ |
  | |   Uniffle/Iceberg/Hudi/    |                |                |
  | |   Paimon)                  |                |                |
  | +-------------+--------------+                |                |
  +---------------+-------------------------------+----------------+
                  +---------------+---------------+
                                  v  Java SPI (AuronAdaptor)
  +----------------------------------------------------------------+
  | 第二层: 引擎无关核心层 (auron-core, 纯 Java)                   |
  | JniBridge | AuronCallNativeWrapper | AuronConfiguration        |
  | OnHeapSpillManager 接口 | AuronUDFWrapperContext 接口          |
  +-------------------------------+--------------------------------+
                                  | 控制面: Protobuf (auron.proto)
                                  | 数据面: Arrow C Data Interface
                                  v
  +----------------------------------------------------------------+
  | 第三层: Rust JNI 桥接与运行时层 (native-engine/)               |
  | - auron            : JNI 入口、catch_unwind、NativeExecutionRT |
  | - auron-jni-bridge : JavaClasses 缓存、LocalRef RAII、配置回调 |
  | - auron-memmgr     : MemManager、双水位协调器、两级 Spill Trait|
  | - auron-planner    : auron.proto 解码 -> DataFusion 执行计划树 |
  +-------------------------------+--------------------------------+
                                  v
  +----------------------------------------------------------------+
  | 第四层: 定制向量化执行层 (基于 DataFusion + Arrow)             |
  | - datafusion-ext-plans     : Agg/BHJ/SMJ/Sort/Shuffle/RSS/Scan |
  | - datafusion-ext-exprs     : TryCast/BloomFilter/UDFWrapper    |
  | - datafusion-ext-functions : Spark_* / Flink_* 专有向量化函数  |
  | - datafusion-ext-commons   : 紧凑 IPC 编解码、SIMD/排序工具    |
  +----------------------------------------------------------------+
```

仔细看这 8 个 Rust Crate（Rust 编译包单元）和外围 Java 模块的分工，你会发现 Auron 的边界切得极其干净：

- **Java/Scala 侧只管“翻译、调度与协同”**：拦截 `SparkPlan`（或 Flink `ExecNodeGraph`）、做成本剪枝与回退决策、把计划序列化成 Protobuf（Protocol Buffers，Google 开源的高效二进制序列化协议），并在 Rust 需要时提供 JVM 堆内溢写池、Hadoop 文件流或 RSS 客户端推送通道。
- **Rust 侧只管“极致算力与确定性内存”**：反序列化计划树、在独立的 Tokio 异步运行时里跑 SIMD 向量化算子、通过双水位内存管理器严控容器 RSS、把结果按批通过 Arrow C Data Interface（Arrow 官方跨语言 C 级零拷贝数据接口，即 Arrow FFI）递回 JVM（或在 Shuffle 阶段直接落盘/推向 RSS）。

### 2. 贯穿全局的三大架构权衡

任何优秀的工程系统，本质上都是对矛盾需求的清醒取舍。Auron 在架构设计上做了三个极具代表性的权衡：

#### 权衡 1：自定义 Protobuf 计划协议（`auron.proto`），而非通用标准 Substrait

Apache Gluten 选择了开源跨引擎计划标准 **Substrait** 作为 JVM 与 C++ 之间的中间表示，好处是社区通用性强。但 Auron 选择直接维护一套紧耦合的 **`auron.proto`**（在 `PhysicalPlanNode` 里精确定义了 27 种物理算子，以及 `PhysicalSparkUDFWrapperExprNode`、`BloomFilterMightContainExprNode` 等专属表达式）。

- **付出的代价**：无法直接拿其他引擎生成的 Substrait 计划丢给 Auron 跑。
- **换来的收益**：极致的表达精度与零信息损耗。Spark 独有的分区属性、压缩算法、`RssShuffleWriterExecNode` 的远程推送句柄、`BroadcastJoinBuildHashMapExecNode` 的共享缓存键、以及 `required_reserved_order` 保序标志，都可以直接在 Protobuf 里一比一精确编码，不需要在通用标准的扩展字段里“削足适履”，解析器（`auron-planner`）也因此极其精简高效。

#### 权衡 2：禁用 DataFusion 默认 `DiskManager`，全面接管内存与溢写

在 Rust 侧初始化 DataFusion `SessionContext` 时，Auron 显式传入了 `DiskManagerMode::Disabled`，直接关掉了 DataFusion 自带的落盘管理器。

为什么放着现成的不用？因为 DataFusion 默认的 `MemoryPool` 和 `DiskManager` 是在**单机纯 Rust 视角**下设计的，它既看不见同进程里 JVM 占用的 DirectByteBuffer（Java NIO 直接堆外字节缓冲区）和操作系统真实 RSS，也无法利用 JVM 堆内大片闲置的执行内存。Auron 选择自研 `auron-memmgr`，把逻辑内存、JVM Direct 内存、进程物理 RSS 以及 Spark `TaskMemoryManager` 拧成一股绳，才成就了独创的“堆外 → JVM 堆内 → 本地磁盘”两级联动溢写（我们将在第 04 篇彻底拆解）。

#### 权衡 3：宁可保守回退、绝不算错结果，且全程可观测

在企业生产环境里，**“跑得快但算错了”是一级事故，“跑得慢一点但结果 100% 准确”只是性能待优化**。Auron 从第一天起就坚持严格的语义白名单校验：哪怕某个算子名字匹配，只要其中包含尚未完全对齐 Spark 语义的选项（例如某些特殊时区日期函数、Iceberg 带有 `schema.name-mapping.default` 的历史别名表，或默认关闭的 Decimal 算术运算），就果断触发回退，并把精准的回退原因写入 `auron.never.convert.reason`，直接暴露在 Spark UI 的专属 **Auron** 诊断标签页中。业务方和运维人员不需要翻几百 MB 的日志，打开网页就能一眼看清加速率与每一个回退点。

---

## 四、跟着一条真实 SQL 走完完整生命周期

为了让你把上面所有模块串联成一幅动态画面，我们跟踪一条典型的数仓聚合关联 SQL，看看它在启用 Auron 后，从提交到输出结果的每一步到底发生了什么：

```sql
SELECT u.city, SUM(o.amount) AS total_amt
FROM orders o
JOIN users u ON o.user_id = u.id
WHERE o.dt = '2026-12-01' AND o.status = 1
GROUP BY u.city;
```

1. **阶段一：Driver 端计划拦截与改造（第 01 篇核心）**
   - Spark Catalyst 先完成 SQL 解析与逻辑优化（对 `dt = '2026-12-01'` 做分区裁剪，列裁剪只读 `user_id`/`amount`/`status` 与 `id`/`city`，谓词下推 `status = 1`），并生成标准两阶段物理计划树：`orders` 与 `users` 两条扫描分支各自经 `ShuffleExchange`（按 `user_id`/`id` 重分区，或小表走 `BroadcastExchange`）进入 `SortMergeJoin`（或 `BroadcastHashJoin`）→ `Partial HashAggregate` → 按 `city` 做第二次 `ShuffleExchange` → `Final HashAggregate`。
   - `AuronSparkSessionExtension` 强制开启 AQE，并在 `preColumnarTransitions` 中调用 `AuronConvertStrategy`：先自底向上试转换打标，再传播排序约束、剔除得不偿失的细碎转换，最后将整棵树改写为连续的原生算子（`NativeParquetScan -> NativeFilter -> NativeShuffleExchange -> ...`）。
   - 同时，`postColumnarTransitions` 将本次转换快照与算子覆盖统计发布到 Spark UI 的 `/auron/` 页面。
2. **阶段二：Task 启动与 Protobuf 下发（第 02 篇核心）**
   - Executor 拿到 Map Stage 的一个 Task 分片，调用 `NativeShuffleWriter` 触发 `NativeRDD.compute()`。
   - 连续的 `NativeParquetScan -> NativeFilter -> NativeShuffleWriter` 早已融合成一棵完整的 Protobuf `PhysicalPlanNode` 树，连同 `stageId / partitionId / taskId` 打包进 `TaskDefinition` 字节数组。
   - Java 通过 `AuronCallNativeWrapper` 发起唯一一次 `JniBridge.callNative(...)`。Rust 侧若是进程首次调用，则通过 `OnceCell` 完成日志、`JavaClasses` 反射缓存、全局 `MemManager` 与 `SessionContext` 初始化；随后用 `PhysicalPlanner` 把 Protobuf 还原成 DataFusion `ExecutionPlan` 树，并拉起该 Task 专属的 Tokio 异步运行时（同时通过 `on_thread_start` 把 Spark 的 `TaskContext` 和 `ClassLoader` 透传给 Tokio 线程）。
3. **阶段三：原生流式计算与原生 Shuffle（第 03 篇核心）**
   - Tokio 后台线程通过 JNI 回调 JVM 侧的 Hadoop `FileSystem` 输入流（`FSDataInputWrapper`）按需读取 Parquet 列块字节范围，在 Rust 堆外内存中直接解码为 Arrow `RecordBatch`（默认 10000 行），经 SIMD 向量化过滤后送入 `ShuffleWriterExec`（本地模式）或 `RssShuffleWriterExec`（Celeborn/Uniffle 模式）。
   - Rust 使用与 Spark 完全逐比特一致的 **`pmod(Murmur3Hash(user_id, seed=42), num_partitions)`**（Murmur3 为高速非加密哈希算法）计算目标分区号（确保分桶表、AQE 与混排 JVM 算子语义一致），将同分区数据紧凑重排并用 LZ4/Zstd 压缩为 Arrow IPC 帧。如果开启了 Celeborn，一旦缓冲区触及水位，直接推送给远端 Shuffle Worker 且跳过二次压缩，本地盘 0 字节写入。
4. **阶段四：Reduce 端大表 Join、聚合与两级溢写（第 04 篇核心）**
   - 下游 Reduce Task 通过 `IpcReaderExec` 流式读取并解压压缩 IPC 帧，直接构造 Arrow `RecordBatch`（全程避免额外的行列转换与 JVM 对象化），喂给定制的 `SortMergeJoinExec`（或自动退化为分桶 Hybrid Join 的 `BroadcastJoinExec`）和 `AggExec`。
   - 如果聚合阶段内存水位突破 L1（80%），`RuntimeSpillCoordinator` 精准选中最大内存消费者，将其压缩溢写到闲置的 JVM 堆内执行内存（`OnHeapSpill`）；若堆内也告急，Spark `TaskMemoryManager` 记账并触发回调，由 `SparkOnHeapSpillManager` 通过 Spark `DiskBlockManager`（或堆内一开始即满时由 Rust `FileSpill`）将数据刷写到本地磁盘，稳稳跑完。
5. **阶段五：Arrow FFI 零拷贝回传与资源回收（第 02 篇核心）**
   - 最终结果阶段，JVM 线程循环调用 `JniBridge.nextBatch(ptr)`，Rust 从 `sync_channel(1)` 取出计算完成的 `RecordBatch`，导出 `FFI_ArrowArray` 裸指针回调 `importBatch(ptr)` 零拷贝交付给 Java。
   - 流耗尽后，Java 调用 `finalizeNative(ptr)`，Rust 将全部原生执行指标（行数、扫描字节、溢写量、耗时）一次性刷回 Spark UI 的 `SQLMetric`，并销毁 `NativeExecutionRuntime` 释放所有堆外资源。

---

## 五、真实性能收益与适用边界

### 1. 公开基准与生产环境的典型收益区间

结合快手公开的 Blaze/Auron 生产落地实践分享，以及项目仓库内公开的 TPC-DS（国际标准大数据决策支持复杂查询基准测试集）基准测试报告：

- **端到端查询耗时**：包含多表 Join、大分组聚合、排序与宽表扫描的典型数仓 ETL 和分析查询，在公开生产报告与 TPC-DS 测试中通常可获得 **2 倍至 4 倍** 的加速比；部分纯计算密集型算子（如高基数哈希聚合、宽表外部排序、复杂 JSON 提取）单算子收益更为显著。
- **集群 CPU 核时消耗**：由于大幅减少了 `UnsafeRow` 反序列化、Java 临时对象分配与 GC 停顿，配合高压缩比的列式原生 Shuffle，公开生产落地案例中整体 CPU 核时消耗普遍可降低 **30% 至 50%**（具体收益高度取决于查询计算占比、I/O 比例及 UDF 回退率）。
- **作业稳定性提升**：在同等容器内存规格下，受益于双水位 RSS 监控与两级联动溢写，原先频繁触发 Full GC 或堆外 OOM 的超大表任务，失败重试率明显下降。

### 2. 清醒认识适用边界（哪些场景收益有限？）

再强大的加速引擎也遵循物理规律，遇到以下四类负载时，切勿盲目期待数倍加速：

1. **秒级微批或极小数据量查询**：如果一条 SQL 只扫几 MB 数据、总耗时不到 2 秒，启动原生上下文、下发 Protobuf 计划、拉起 Tokio 运行时的固定开销可能与计算本身相当，甚至略微变慢。
2. **纯 I/O 瓶颈且无过滤聚合的透传作业**：例如只是把几十 TB 未压缩文本原样从慢速远端对象存储拷贝到另一个目录（`INSERT INTO ... SELECT *`），瓶颈完全卡在网络带宽与存储吞吐上，CPU 原本就是空闲的，原生向量化无从发力。
3. **重度依赖高耗时 Python UDF 或超大嵌套对象 Java UDF**：虽然 Auron 的原位 UDF 回调保住了流水线不断链，但如果 90% 的 CPU 时间都消耗在一个极其复杂的外部模型推理或巨型 Map/Array 对象的 Java UDF 内部，受限于阿姆达尔定律（Amdahl's Law），整体端到端加速比必然受限。
4. **冷门行存数据源与暂未支持压缩的 ORC 写出**：目前原生加速红利最大的是 Parquet、ORC 读取以及 Iceberg / Hudi / Paimon 湖仓表；如果底层是自定义行存文件格式，数据必须先在 JVM 读出再经 `ConvertToNative` 转成 Arrow；此外，原生 ORC 写出（`spark.auron.enable.data.writing.orc`）因当前版本暂不支持压缩而默认关闭，生产中需保持默认回退给 Spark 写出。

---

## 本章小结

- 传统 JVM Spark 的单机性能天花板，根源在于行式 `UnsafeRow` 导致的 CPU 缓存带宽浪费、难以利用 SIMD 向量指令、以及高并发下的对象膨胀与 GC 停顿。
- **Apache Auron**（原 Blaze）脱胎于超大规模生产集群，选择了 **Rust + 深度定制 DataFusion + 自定义 Protobuf 协议 + 两级联动溢写 + RSS 一等公民集成** 的务实路线，在稳定性、UDF 覆盖率与存算分离场景下与 Comet、Gluten 形成了鲜明差异化。
- 全链路采用清晰的四层架构：上层引擎适配层（Spark/Flink）→ 引擎无关核心层（`auron-core`）→ Rust JNI/内存/计划运行时 → 定制向量化算子与函数层。

理清了全局蓝图之后，下一篇我们将正式切入第一道关口——**第 01 篇：执行计划无缝接管与回退**，拆解 Auron 如何在不改一行 SQL 的前提下，精准改写 Spark 物理计划树、避免“乒乓效应”负优化，并用“原位 UDF 回调”解决企业数仓的存量函数难题。
