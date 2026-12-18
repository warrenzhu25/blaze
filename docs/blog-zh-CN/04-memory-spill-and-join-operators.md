# 第 04 篇：超大表 Join、外部排序与两级内存溢写——扛住 TB 级生产任务不 OOM 的硬核机制

如果说列式扫描和过滤只是原生加速引擎的“热身基本功”，那么 **TB 级超大表 Join、百亿行高基数聚合、全量外部排序，以及高压并发下的统一内存管理与防 OOM 溢写**，才是决定一个引擎能不能扛住企业核心生产数仓的真正试金石。

很多在 TPC-H 100 GB 跑分榜上表现亮眼的原生引擎，一放进真实互联网公司的百亿行大宽表集群，往往撑不过半小时就会因为堆外内存失控，被 Kubernetes 的 cgroup OOM Killer（Exit Code 137）或 YARN NodeManager 物理内存监控（容器状态 `-104` / 进程退出码 `143`）强制终止。

这一篇，我们深入 Apache Auron 最具含金量的两大底座：**`auron-memmgr` 双水位协调与两级联动溢写架构**，以及 **`datafusion-ext-plans` 中为 Spark 生产极端场景深度重写的三大核心算子家族（`AggExec`、`BroadcastJoinExec`、`SortMergeJoinExec`）**。

---

## 一、零门槛前置背景：阻塞算子与“双内存空间割裂”难题

### 1. 什么是“阻塞型算子（Pipeline Breaker）”？

在查询执行流水线里，算子按内存特性可以分为截然不同的两类：

- **流式算子（Streaming Operators）**：如 `Filter`（过滤）、`Project`（投影）、`ParquetScan`（扫描）。它们像流水线上的质检工人，来一批数据（10000 行）算完立刻送走，内存里永远只留当前这 1 批（几 MB），哪怕处理 100 TB 数据也不会涨内存。
- **阻塞型算子（Pipeline Breakers，囤货大户）**：必须把输入数据全部或大量囤积在内存里，才能产出结果。主要有四大天王：
  1. **Hash Join（哈希连接）**：必须先把构建端（Build Side）整张表读进内存建完哈希表，才能拿探测端（Probe Side）逐批查表匹配；
  2. **Hash Aggregate（哈希分组聚合）**：按 `GROUP BY` 的 Key 在内存里维护每个分组的累加状态，一旦 Key 基数高达几千万，哈希表瞬间膨胀到数 GB；
  3. **Sort（外部排序）**：必须把所有行攒齐排完序才能吐出第一行；
  4. **Sort-Merge Join（排序归并连接，SMJ）**：先对两张表按 Join Key 外部排序，再用双指针像拉拉链一样顺序归并。它的最大优势是**只要排序能溢写落盘，归并阶段内存占用近乎恒定**，是 TB 级两张大表关联的定海神针。

### 2. 跨语言加速器的死穴：双内存空间割裂

在一个运行 Auron 的 Spark Executor 容器里，操作系统的 cgroup 内存上限（例如 `16 GB`）被硬生生切成了互不相通的两块领地：

- **JVM 堆内内存（On-Heap）**：例如 `-Xmx6g`（`-Xmx` 为 JVM 最大堆内存启动参数），由 JVM GC 和 Spark `TaskMemoryManager` 管辖；
- **原生堆外内存（Off-Heap / `memoryOverhead`）**：剩余的约 `10 GB`，由 Rust 底层分配器（jemalloc 或系统 C 库 `malloc`）、Arrow 缓冲区、JVM `DirectByteBuffer`（Netty 网络缓冲）、以及进程代码段/线程栈共同瓜分。

如果缺乏全局协同，就会同时爆发两个荒诞的现象：

1. **盲人摸象式 OOM Kill**：JVM 的 `TaskMemoryManager` 完全看不见 Rust 侧申请了多少堆外内存；反过来，如果 Rust 内存池只盯着自己记的账，看不到 JVM Netty 占掉的 2 GB `DirectByteBuffer` 和分配器内存碎片，两边各自觉得“我还很安全”，加起来却悄无声息突破了 16 GB cgroup 红线，容器瞬间被内核直接杀掉！
2. **旱的旱死、涝的涝死**：绝大多数算子下沉到 Rust 后，JVM 堆内执行内存池（`onHeapExecutionMemoryPool`）其实是**大片空闲**的。虽然 Comet 和 Gluten/Velox 都会对接 Spark 的堆外 `TaskMemoryManager` 来触发溢写，但它们溢写时直接落到本地磁盘，无法利用隔壁闲置的 JVM 堆内执行内存。Auron 则把闲置的 **JVM 堆内执行内存**变成了压缩溢写的纯内存缓冲层。

Apache Auron 用一套极其老道的工程组合拳，把这两个死穴一举打穿。

---

## 二、统一内存管理与双水位协调：`auron-memmgr`

### 1. 精准的内存预算公式

在进入 Rust 执行之前，JVM 侧的 `NativeHelper` 会先替容器算清一笔总账：

```text
  totalMemory  = executorMemory + executorMemoryOverhead
  nativeMemory = totalMemory - Runtime.getRuntime.maxMemory()
```

（细节注：`totalMemory` 不包含 `spark.memory.offHeap.size`，这也是官方要求设 `spark.memory.offHeap.enabled=false` 的原因；另外因 JVM `Runtime.maxMemory()` 不含一个 Survivor 区即年轻代幸存者区而略小于 `-Xmx`，`nativeMemory` 实际会略大于 `executorMemoryOverhead`。）

进入 Rust `callNative` 首次初始化时，全局内存管理器 `MemManager` 根据配置 `spark.auron.memoryFraction`（默认 **`0.6`**）划定原生算子的逻辑内存预算池：

```text
  MemManager.total = nativeMemory × memoryFraction (默认 0.6)
```

为什么要留出 40% 的余量（默认 `0.6` 而不是 `1.0`）？因为原生堆外空间里除了受控的算子缓冲区与计入逻辑水位的 DirectBuffer，还住着无法被算子精确记账的“隐形租客”：分配器内存碎片（jemalloc/malloc 缓存页）、未追踪的临时 Arrow/Parquet/ORC 解压缓冲、Rust 线程栈以及动态库代码段（第 06 篇给出完整配比范例）。

所有阻塞型重算子（`AggTable`、`SortShuffleRepartitioner`、`ExternalSorter`、`BroadcastJoin` 哈希表构建器等）全部实现 **`MemConsumer`** Trait，注册到全局 `MemManager`，每次内存增长都必须向 `MemManager` 上报。

### 2. 双视角水位监测：逻辑账本 + 操作系统物理 RSS 兜底

`MemManager` 评估当前内存压力（`watermark`，范围 `0.0 ～ 1.0+`）时，绝不轻信单一指标，而是同时计算**逻辑水位**与**物理水位**，取两者最大值：

1. **逻辑水位（`logical_watermark`）**：
   `logical_watermark = (MemManager.total_used + JVM DirectByteBuffer 用量) ÷ MemManager.total`
   注意！Auron 把 **JVM `DirectByteBuffer` 用量** 也直接计入了逻辑预算的分子，防止 Netty Shuffle 缓冲、RSS 推送缓冲与 Arrow Java Direct 内存把堆外挤爆。
2. **物理水位（`physical_watermark`）**：
   通过 Linux `procfs` 直接读取当前 Executor 进程真实的操作系统常驻内存（**VMRSS**），与容器进程总内存上限乘以 `spark.auron.process.vmrss.memoryFraction`（默认 **`0.9`**）对比。只要进程真实 RSS 触及容器 90% 的生死线，`physical_watermark` 直接拉满至 `1.0`，强制全员紧急放血，**成为防止容器 OOM 击杀的最后一道铁闸**。

### 3. 三区间并发限流调度：`RuntimeSpillCoordinator`

当多个并发 Task 的内存消费者同时撞上水位线时，最蠢的做法是“大家一窝蜂同时写盘”——不仅瞬间把磁盘 I/O 打死，还让很多只占几 MB 的小算子产出海量碎片溢写文件。

Auron 的 **`RuntimeSpillCoordinator`** 采用极优雅的**双水位三区间状态机**（默认 `L1 = 0.8`，`L2 = 0.9`，最大并发溢写数 `maxSpillingConsumers = 2`）：

| 当前综合水位 `watermark` | 协调器决策动作 | 背后工程意图 |
| :--- | :--- | :--- |
| **`watermark < L1 (0.8)`** | `SpillAction::DoNotSpill` | 内存充裕，零溢写开销，全速冲吞吐 |
| **`L1 (0.8) ≤ watermark < L2 (0.9)`** | 若当前没有正在溢写的消费者，则动态选举**当前内存占用最大的单个可溢写大户**执行 `DoSpill`，其余算子继续运行 | **精准放血**：只挑最肥的单个大户释放大块内存，避免小算子产生碎片溢写文件，也不阻塞其他正常 Task |
| **`watermark ≥ L2 (0.9)`** | 若当前活跃溢写数 `< maxSpillingConsumers (2)`，上报者立即 `DoSpill`；否则返回 `WaitAndRetry(oneshot)`（`oneshot` 为 Tokio 一次性异步唤醒通道）将该 Task **异步挂起等待** | **紧急限流防 I/O 风暴**：一旦逼近红线，允许最多 2 个算子并发放血，同时把其余试图继续要内存的 Task 温和挂起，等内存降下来再唤醒，彻底刹住内存暴涨车头 |

---

## 三、独创“两级联动溢写”：把闲置 JVM 堆内内存变废为宝

当 `RuntimeSpillCoordinator` 下达 `DoSpill` 指令后，数据往哪儿写？这就是 Apache Auron 相比其他原生引擎极具创造力的设计——在原生堆外计算层之下，设置**两级溢写目标**（第一级 JVM 堆内 `OnHeapSpill`、第二级本地磁盘 `FileSpill`），共同构成三层存储阶梯：

```text
  +----------------------------------------------------------------+
  | 计算层: Rust 原生堆外内存 (最快, 直接参与 Arrow SIMD 计算)     |
  +-------------------------------+--------------------------------+
                                  | 水位 >= L1/L2, 压缩 (LZ4/Zstd)
                                  | try_new_spill() 查堆内可用性
                                  v
  +----------------------------------------------------------------+
  | 一级溢写目标: JVM 堆内执行内存 (OnHeapSpill, 零磁盘 I/O)       |
  | 由 SparkOnHeapSpillManager (继承 Spark MemoryConsumer) 托管    |
  | 门槛: 堆内执行池与 JVM 堆使用率均 < 0.9                        |
  +-------------------------------+--------------------------------+
                                  | JVM 堆内告急!
                                  | TaskMemoryManager 回调 spill()
                                  v
  +----------------------------------------------------------------+
  | 二级溢写目标: 本地磁盘 (FileSpill, 按块从大到小刷盘兜底)       |
  +----------------------------------------------------------------+
```

让我们走一遍这段严丝合缝的跨语言联动协议：

1. **统一 `Spill` Trait 与透明压缩**：所有可溢写算子在 Rust 侧只需调用 `try_new_spill(&spill_metrics)` 拿到一个 `Box<dyn Spill>`，并套上压缩流（默认由 `spark.auron.spill.compression.codec=lz4` 控制，支持 Zstd）。先花极少 CPU 做 LZ4 压缩，能让每一份内存池多装下 **2 到 3 倍**的中间数据，极大推迟触碰磁盘的时机。
2. **一级溢写——优先借用 JVM 堆内（`OnHeapSpill`）**：`try_new_spill` 通过 JNI 询问当前 Task 的 `SparkOnHeapSpillManager.isOnHeapAvailable()`。只要 Spark 堆内执行内存池与 JVM 总堆使用率低于 `0.9`，Rust 就把压缩后的字节块写入 JVM 堆内缓冲区——**全程内存拷贝，0 字节磁盘 I/O**！等后续需要归并回读时，依然以内存速度秒级读回。
3. **二级溢写——无缝纳入 Spark 全局账本（`TaskMemoryManager` 刷盘）**：妙就妙在 `SparkOnHeapSpillManager` 本身继承了 Spark 原生的 `MemoryConsumer(MemoryMode.ON_HEAP)`！它申请的每一字节堆内内存都老老实实记在 Spark `TaskMemoryManager` 的全局账本上。一旦同进程里的某个 JVM 算子或另一批溢写块也需要堆内内存，Spark `TaskMemoryManager` 就会自动回调 `SparkOnHeapSpillManager.spill(size, trigger)`；后者把当前暂存在堆内的所有溢写块**按体积从大到小排序**，优先把最大的块刷写到本地磁盘（避免产生大量零碎小文件）并释放堆内存！
4. **直写兜底（`FileSpill`）**：如果一开始 JVM 堆内就已经紧张（或在 Driver/Flink 环境下），`try_new_spill` 则直接创建 `FileSpill`，向 Spark 请求本地临时文件路径由 Rust 直写，并在 `Drop` 时自动汇总 `disk_spill_size` / `disk_spill_iotime` 指标并 `fs::remove_file` 清理残余文件，绝不留垃圾文件撑爆磁盘。

---

## 四、深度重写的生产级算子：`AggExec`、`BroadcastJoinExec` 与 `SortMergeJoinExec`

内存底座稳如泰山之后，我们来看看 Auron 为什么没有直接复用 DataFusion 上游自带的聚合和 Join 算子，而是在 `datafusion-ext-plans` 中亲手重写了整套核心重算子。

### 1. `AggExec` 与 `AggTable`：特化哈希表、Partial Skipping 与基数排序归并

聚合（`GROUP BY`）是离线数仓里最容易打满 CPU 和内存的算子。Auron 的 `AggExec` 做了四层精准手术：

- **按分组 Key 形态分派特化哈希表**：不搞“一刀切”的通用泛型键编码，而是按场景特化出三种哈希表：
  - `AggPrimHashMap`：单列基础数值类型（如 `Int64` 用户 ID），直接按原生定长整数做哈希探查，极致缓存友好；
  - `AggBinaryHashMap`：单列字符串或二进制 Key，零额外包装；
  - `AggRowBasedHashMap`：多列复合 Key，将其编码为 `OwnedKey = SmallVec<[u8; 24]>`（`SmallVec` 为小体积栈内联数组）——**长度 ≤ 24 字节的复合 Key 直接内联在栈/数组槽位里，零堆分配**！
- **Raw Accumulator 原始累加器访问**：消除上游通用累加器大量的虚函数动态分发和 `ScalarValue` 装箱拆箱开销，直接在紧凑的字节槽位上做原地累加。
- **Partial Skipping（局部聚合智能跳过）**：Spark 的聚合通常分为 Map 端 `Partial`（局部预聚合）和 Reduce 端 `Final`（全局汇总）两阶段。但如果遇到按 `order_id` 或 `device_id` 去重这类**超高基数场景**（100 万行输入有 98 万个唯一 Key），Map 端死磕建哈希表根本压不下 Shuffle 流量，反而白白烧光 CPU 并触发频繁溢写！
  `AggTable` 在处理完 `spark.auron.partialAggSkipping.minRows`（默认 `batchSize × 5 = 50000` 行）后，自动计算去重比例：
  - 若 `唯一 Key 数 ÷ 总行数 > spark.auron.partialAggSkipping.ratio`（默认 **`0.9`**），立即抛出内部信号 `AGG_TRIGGER_PARTIAL_SKIPPING`，将 Partial 聚合切换为**直通模式**，直接把数据透传给 Shuffle 交给 Final 聚合处理；
  - 若开启 `spark.auron.partialAggSkipping.skipSpill=true`（默认 `false`），当 Partial 聚合内存使用率超过 80% 时也会直接跳过，用极小网络带宽换取零溢写稳定运行。
- **按哈希桶 ID 基数排序（Radix Sort，按位分桶的非比较型线性时间排序算法）的外部归并 + 原位 UDAF**：当不可跳过的 Final 聚合触发 `spill()` 时，`AggTable` **并不是对原始 Key 做昂贵的通用比较排序**，而是用 `radix_sort_by_key` 按**哈希桶编号（`bucket_id(key, num_spill_buckets)`）**对内存里的聚合条目做线性时间基数排序，压缩写入 `Spill`（走两级溢写）；回读时用多路归并队列（`RadixQueue`）按桶号顺序流式合并、逐桶重聚合输出最终结果——既比全 Key 比较排序便宜得多，又把归并内存死死锁在单桶范围内！遇到自定义 Spark UDAF 时，则通过 `SparkUDAFWrapper`（配独立 UDAF 内存追踪器）原位完成聚合。

### 2. `BroadcastJoinExec`：预建原生 HashMap 与自动退化的分桶 Hybrid Join

在传统 Spark 和基础向量化引擎里，BroadcastHashJoin 有两大经典痛点：第一，广播出去的是原始小表数据，每个 Executor 上的所有 Task 都得各自重新解析一遍建哈希表；第二，一旦构建端数据量超出预期（例如 ShuffledHashJoin 某分区膨胀，或广播表解压建表后膨胀），Executor 建哈希表极易触发 OOM！

Auron 对 Hash/Broadcast Join 的改造包含两大关键机制：

1. **广播端预建原生 HashMap + Executor 级共享缓存**：
   在 `BroadcastExchange` 阶段，Auron 通过专属算子 **`BroadcastJoinBuildHashMapExec`** 直接把小表数据连同构建好的原生哈希索引一起编码成标准 Arrow 批次广播出去。Executor 收到后不仅省去了重复哈希建表的 CPU，还能通过 **`cached_build_id`** 在同一 Executor 的多个并发 Task 之间共享同一份只读原生哈希表（任务结束后随广播变量生命周期回收）。*权衡提示*：预建哈希索引会略微增大广播包体积，并占用 Driver 内存——如果一张 500 MB 的表被误判为广播表，**它在 Driver `collect`/广播阶段就可能先撞上 Driver 内存或 `autoBroadcastJoinThreshold` 限制**，Executor 端防线只能兜底已经成功下发到 Executor 的构建端膨胀。
2. **构建端超限自动退化为分桶 Hybrid Join（Executor 防 OOM 机制）**：
   无论是在 `BroadcastJoinExec` 还是 `ShuffledHashJoin` 中，只要 Executor 侧构建端（Build Side）行数超过 `spark.auron.hybrid.join.rows.threshold`（默认 **`1 亿行`**）或哈希表内存超过 `spark.auron.hybrid.join.mem.threshold`（默认 **`128 MB`**），且 `spark.auron.hybrid.join.enable=true`（默认开启），Auron 会平滑触发 **Hybrid Join（混合分桶哈希连接）**：

```text
  [ 正常内存 HashJoin ] -(构建端 > 128MB 或 > 1亿行)-> [ Hybrid Join ]
                                                              |
   Build 端 -> BucketRepartitioner: hash(k) % 4096 -> 溢写至 4096 桶
   Probe 端 -> BucketRepartitioner: hash(k) % 4096 -> 溢写至 4096 桶
                                                              |
   按组 (每组 <= 16MB) 依次加载桶 -> 复用高速向量化内存 HashJoin!
   (若 requiredReservedOrder=true, 附加行号重排保证探测端原序)
```

既不用付出全量 `SortMergeJoin` 对两张大表全量排序的昂贵代价，又能把内存占用锁在每组 **`16 MB`**（`spark.auron.hybrid.join.group.mem.threshold`）的安全盒子里。此外，`BroadcastJoinExec` 还原生支持 Spark 特有的 `NullAwareAntiJoin`（处理 `NOT IN` 子查询里的 `NULL` 语义）、`ExistenceJoin`（输出布尔标记列指示左表行是否在右表存在匹配）以及非等值残余过滤条件（`JoinFilter`）。

### 3. `SortMergeJoinExec`：宽表投影下推与流式双指针归并

面对两张均高达 TB 级、完全无法走 Hash Join 的大表关联，Auron 的 **`SortMergeJoinExec`** 同样做了深度打磨：

- **覆盖全部 9 种内部 JoinType**：Auron 原生 `JoinType` 枚举共 9 种——除 Spark 原生的 7 种（`Inner`、`LeftOuter`、`RightOuter`、`FullOuter`、`LeftSemi`、`LeftAnti`、`ExistenceJoin`）外，还包含 Auron 内部因 build/probe 换边引入的 `RightSemi` 与 `RightAnti`；
- **`StreamCursor` 双指针流式归并**：左右两路已排序的输入流按批流式向前推进，仅在当前相同 Join Key 跨批次时暂存窗口（常规分布下内存占用近乎恒定；若遇极端单 Key 倾斜导致同一 Key 在左右两侧各跨越数百万行，等值缓冲会相应增长，需配合溢写或 Spark AQE Skew Join 拆分）；
- **`JoinProjection` 投影下推**：上游 `ProjectExec` 可以直接把最终需要的列索引下推给 `SortMergeJoinExec`，让它在物化输出 `RecordBatch` 时直接跳过所有不会被下游使用的宽表冗余列，大幅减少内存拷贝；
- **多路外部排序协同**：上游 `SortExec` 在做外部 K-Way Merge 多路归并时，自动采用收紧的批次内存上限 `spark.auron.suggested.batch.memSize.multiwayMerging`（默认 **`1 MB`**），哪怕同时归并几十路溢写文件也不会把堆外内存挤爆。

### 4. Spark SQL 语义对齐与原生函数生态

除了重算子，Auron 在 `datafusion-ext-exprs` 和 `datafusion-ext-functions` 中补齐了大量 Spark 生产必需的语义细节：

- **浮点 `NaN`（Not a Number，非数字特殊值） / `-0.0` 归一化（`Spark_NormalizeNanAndZero`）**：在 Join Key 和 GroupBy Key 计算前，将 `-0.0` 统一归一化为 `+0.0`，并遵循 Spark 约定将两个 `NaN` 视为相等（国际浮点数标准 IEEE 754 中 `NaN != NaN`）；
- **精确分区哈希（`Spark_Murmur3Hash`）**：严格复现 Spark 的 `Murmur3Hash(seed=42)` + `pmod`，确保 Rust 侧算出的分区号与 Spark JVM 逐比特完全一致，混排 JVM/原生算子时数据分布绝不错乱；
- **动态布隆过滤器下推（`BloomFilterMightContainExpr`）**：原生支持 Spark 3.3 引入（3.4+ 默认开启）的运行时动态布隆过滤下推，在 Scan/Filter 阶段提前砍掉绝大部分不匹配的 Join 探测行；
- **高性能 JSON 提取（`Spark_GetJsonObject`）**：底层接入 Rust 高性能 SIMD JSON 解析库 **`sonic-rs`**，配合失败自动回退 Spark `UDFJson` 的护栏，在埋点宽表解析场景中提速显著。

---

## 五、性能收益与适用边界

### 1. 典型生产收益表现

- **TB 级大作业的防 OOM 稳定性**：在同等容器内存规格下，凭借“逻辑 + 物理 RSS 双水位 + 两级联动溢写 + Hybrid Join 自动退化”，Auron 能够稳定跑完原版 Spark 频繁 Full GC 甚至 OOM 失败的百亿行宽表关联与高基数聚合任务。
- **重计算算子的显著提速**：在公开 TPC-DS 与生产 ETL 对比报告中，特化哈希表、Raw Accumulator、桶 ID 基数排序外部归并以及预建广播 HashMap，使高基数聚合、外部排序与大表 Join 等重计算算子普遍可获得数倍（典型 3～6 倍区间）的单算子 CPU 加速。

### 2. 适用边界与调优前提

- **极端单 Key 数据倾斜（Single Key Skew）**：如果一张 10 亿行的表里，有 9 亿行的 Join Key 都是 `NULL` 或同一个热点商户 ID，无论是 SMJ 还是 Hybrid Join（同一个 Key 必然落入 4096 桶中的同一个桶），单台机器的单个分区依然会成为物理瓶颈。此类问题必须配合 Spark AQE 的 Skew Join 拆分或业务侧加盐打散。
- **堆内/堆外内存比例不能极端失衡**：如果管理员把 `spark.executor.memoryOverhead` 配得极小（如只有 512 MB），却把 16 GB 全给了 JVM 堆内，Rust 算子几乎每处理几批就会被迫频繁触发一级溢写到堆内，引入大量无谓的压缩与 JNI 往返。合理的内存配比公式我们将在第 06 篇详细展开。

---

## 本章小结

- **双视角防线**：`auron-memmgr` 同时盯着“受控堆外 + JVM DirectBuffer”逻辑水位和 Linux `procfs` 进程物理 RSS 水位（默认 `0.9`），用 `RuntimeSpillCoordinator` 的 L1（`0.8`）/ L2（`0.9`）三区间状态机与并发限流（默认 `2`）优雅化解内存洪峰。
- **两级联动溢写**：`OnHeapSpill` 先借用闲置的 JVM 堆内执行内存做纯内存级高速缓冲，堆内也紧时再由继承 Spark `MemoryConsumer` 的 `SparkOnHeapSpillManager` 按块从大到小刷盘，既省磁盘 I/O 又纳入 Spark 全局风控。
- **三大重写算子**：`AggExec`（特化哈希表 + Partial Skipping + 基数排序归并）、`BroadcastJoinExec`（广播端预建共享 HashMap + 超限自动退化 4096 桶 Hybrid Join + 保序支持）、`SortMergeJoinExec`（`StreamCursor` + 宽表投影下推 + 全 9 种 JoinType），专为超大规模真实生产兜底。

到这里，我们已经把 Apache Auron 加速 Spark 的四大核心支柱彻底讲透。下一篇 **第 05 篇：多引擎演进蓝图与生产选型指南**，我们将跳出单引擎视角，看看 Auron 如何通过 `auron-core` SPI 把同一颗 Rust 心脏无缝复用到 **Apache Flink**，并与 Comet、Gluten、LakeSail 做一次架构师级别的深度选型对决。
