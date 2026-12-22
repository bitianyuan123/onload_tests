# HiSparse Lab　V8 后的冷读、写回与线程优化

适用于 `onload_tests / codex/hisparse-lab-pool-read` 的独立 staged 实验。A 侧使用 GPU，B 侧提供只读历史 KV。查看[原始数据复核](lab-v8-review.md)、[本机验证](lab-v8-next-validation.json)、[现场执行任务](lab-v8-next-field.md)。V8 冻结实验没有源码补丁。本轮包含上一版未在现场执行的[条件图及通知机制](lab-miss-queue.md)，保持原机制作为对照。

## V9 收尾复核与下一版设计

下文第 1 节起保留测试前的设计。V9 已用本分支固定运行时完成 staged 回放。[四种驻留及历次优化](https://gitcode.com/m0_55516326/hisparse-lab/blob/79acee897baa4e61c2a02e40cd4c0908e9737290/docs/experiments/2026-12-22-c4-v9-final.md) · [读写时序、版本状态和验收条件](https://gitcode.com/m0_55516326/hisparse-lab/blob/79acee897baa4e61c2a02e40cd4c0908e9737290/reports/c4-staged-v9/design.md) · [逐轮复算](https://gitcode.com/m0_55516326/hisparse-lab/blob/79acee897baa4e61c2a02e40cd4c0908e9737290/reports/c4-staged-v9/final/README.md) · [一套配套版本](https://gitcode.com/m0_55516326/hisparse-lab/blob/79acee897baa4e61c2a02e40cd4c0908e9737290/reports/c4-staged-v9/README.md)

### 已经验证的机制

GPU 只保存行索引和替换状态。`HISPARSE_LAB_GPU_BYTES` 预算对应 A 锁页主存中的行缓存。B 端的 DataSystem 历史页在会话期间持租并导出，A 端 C++ 发起线程处理真实缺行。提前 READ 可以与旧槽 COPY 并行，回填必须等待槽位释放许可。原池节省 B 的准备复制，仍经 A 主存和 PCIe。本轮不涉及 GPU 直写。

|主组单层路径|活跃 wall p99 µs|含写 p99 µs|128 步关键路径均值 ms|
|---|---:|---:|---:|
|全显存，非图|353.32|353.32|36.86|
|原生框架锁页主存，图执行|268.92|516.33|19.37|
|本地 DS overlap|139.31|5,305.70|150.20|
|远端原池 DS overlap|153.90|10,668.31|299.05|

原生图更新步另取最新行，DS 将其保留在设备槽。不能用 wall p99 排名推断物理搬运速度。主组的 32 次同步增量镜像本地合计 140.72 ms，远端 289.54 ms。仅看 mixed-fence 的 onload p50，原生图、本地和远端依次为 17.85、82.16、99.51 µs。正常四档预算下原生发起线程改善明确，是否提前发通知仍取决于实际冷热分布。限核部署保留退避，纯自旋的线程 CPU 时间在独立原池对照中约为 10 倍。

### 写回和版本可见性

- **可直接对照的同步策略。** 远端单写者追加优先试验 `-base`。独立写组含写 p99 从 10.718 到 9.251 ms，整轮从 302.68 到 256.55 ms。本地区间跨零。一个确认基页占 37,440 B，按活动请求、层及角色预算。缓存键必须包含所有者、作用域和精确页版本。失配或共享时回退。
- **不同承诺的策略。** `-receipt` 仍等待提交结果，但用固定 owner 的私有数据作回执，不承担持久或共享恢复。`-async` 可滞后一个在途提交，`-checkpoints` 和 `-private` 还减少快照数。末次一次封存的 501.23 µs 未计 5.50 ms 终态等待，不能作为同步达标值。
- **下一步先分离回收，尚未实现。** `SnapshotWriter._write` 将 put 与 discard 放入同一 future，原池 async 每轮两者分别为 143.74 和 77.81 ms。普通同步的 `SourceLayer.retry_releases` 也可能阻塞。新版本确认并切换后停止为旧版本发新引用，旧版持有到 users、物理租约和 DMA 全部排空。只有接口允许推迟删除时才可异步退役。队列按字节、年龄和租户限额，批量删除逐项重试，达到上限要背压。退役失败不能撤销已确认的新版本。
- **后续再验证 owner 条件追加。** 请求带授权域、页、代次、预期版本、有效位、行掩码、操作号和摘要。通过版本条件提交不可变增量与去重结果，确认后才切换 Page，失败或超时按同一操作号查证。共享读固定旧视图。抢占和转交须等承诺的水位，完整前缀只在所需层和分片都已封存后发布。现有后端不能提供相应事务保证时保留旧协议。

收尾 `stages.csv` 仅含历史页。增量写需另取 `rounds.csv`，同步原池每轮 293.11 ms 中仍有约 132.71 ms 未被旧基页读取、元数据和确认计时分解。下一次关联 op_id、D2H、commit、可见水位、owner 关闭和物理删除，分别验证严格含写 p99、吞吐、整轮关键路径和退役峰值。现场客户端新增 64 次均通过，服务端仅有 23/24 个排空终态。历史 arena 队列负返回仍缺底层原因。

## 1　性能目标和取舍

V8 中 R9 B089 开启 Worker 槽计划、最新行合并后，关行缓存的活跃步平均约 788 µs，另有 2,461 µs 增量写。前者中约 56.7% 在 attention 提交及排空，36.1% 在 onload，11.7% 在 READ 到达本机可用的区间。最后一项包含在 onload 中。即便把整个 onload 从这条串行路径上移除，含写均值也只能降低约 8.8%。所以本轮同时处理增量写、冷读编排和热点调度。

|优先级|已知约束|本轮改动|现场判据|
|---|---|---|---|
|同步写回|每 4 步产生一个 C4 压缩行，尾页反复读改写|保留最近一次已确认私有镜像，按原频率提交|基页回读量、写步 p99、含写 p99、回收|
|私有写协议|每个版本有数据、意图、回执|可选用 DS 现有双键私有格式，另测异步快照|故障恢复和 ACK 时刻单独验收|
|热步|d256 省了 95% 的字节，活跃 onload p99 却增加 30.63 µs|GPU 目录、最新行留槽、原生 COPY、图内判断|全热零请求，比较等口径 wall 和前置栅栏|
|混合步|晚通知把 READ 排在命中 COPY 后|分流核直接发布，读入独立工作区，收到释放信号才改缓存|同一批混合步的配对 wall、等待分布、CPU|
|冷步|Python 计划和 GIL、调度、CQ 轮询可能占主要开销|C++ 线程直接消费、计划和调用 URMA，统计细分阶段|每冷批核时、有效字节、WR、CQE 和尾延迟|
|长链路|多条路径均有 GC 重合长尾，V8 缺客户端采样|作用域内 GC 实验、退避、客户端按线程和阶段采样|慢步发生率、峰值内存、空闲核时、唤醒 p99|

`native`、`native-graph` 表示原 Lab pinned 数据源。`-issuer` 中的 native 指 C++ 发起线程，两者含义不同。此处的设备目录只保存行号和驻留信息。行缓存和冷读工作区都在 A 的注册 DRAM，命中也要读 PCIe，数据路径没有 RH2D。主分析限定 HS-083 单层轨迹及固定 Worker 绑定，不能外推整模型 TTFT、TPOT 或多租户并发。

## 2　协作与执行顺序

```mermaid
flowchart LR
    DS[DS owner] -->|lease| R[64 ObjectRefs]
    R --> L[local view]
    R --> U[imported URMA segments]
    G[GPU resolve] --> P[partition + post]
    P -->|hit slots| C[native COPY]
    P -->|miss tickets| Q[mapped mailbox]
    Q --> I[issuer]
    L --> I
    U --> I
    I -->|packed ranges| S[scratch]
    S --> F[refill]
    C -->|credit| F
    F -->|ACK| D[scatter]
    S --> D
    C --> A[graph IF]
    D --> A
    A --> T[FlashInfer]
```

准入时固定 64 个完整历史对象的物理租约与所有者，涵盖 4,096 行。逻辑对象不可变不代表物理位置永久有效。`IssuerIO` 保留原绑定、只读视图或已导入的目标段、切分表和本机注册，热路径按页序号查表。禁止共享同一个 session 发起第二个传输、回收或替换它所引用的物理页。条件变化时先排空并重建目录。第 65 个尾页独立更新，最新行保留在设备槽 512。不能将该目录推广成无租约的分布式元数据副本。

```mermaid
sequenceDiagram
    participant G as GPU stream
    participant M as mapped mailbox
    participant I as read thread
    participant D as lease / URMA
    G->>G: resolve + split
    alt miss = 0
        G->>G: native COPY / indices / IF
    else miss > 0
        G->>M: tickets + release(request)
        par hit path
            G->>G: native COPY
            G->>M: release(credit)
        and cold path
            M->>I: acquire(request)
            I->>I: bitmaps + spans
            I->>D: local pack / READ chains
            D-->>I: completion + visibility
        end
        M->>I: acquire(credit)
        I->>I: scratch to admitted slots
        I->>M: status + release(ACK)
        M->>G: acquire(ACK)
        G->>G: validate + scatter / indices / IF
    end
    opt valid
        G->>G: attention
    end
```

纯冷批没有旧槽读者，GPU 先发布同序号 credit，再发布请求。混合批在同一 CUDA stream 的原生 COPY 结束后才发 credit。全热仍有设备分流、COPY、索引翻译、日志与条件节点，省掉 CPU 逐步读 4 B 决策的等待。回放工具仍在整步末端同步做精度验证。`GRAPH_BURST` 可单独验证多次热图提交间没有主机栅栏。

### 字段与实现

|调用点|输入|处理|输出及使用者|
|---|---|---|---|
|`ReplayPath.prefix / MissQueue.capture`|resolver 的 `src,dst,count` 和设备目录|`hisparse_lab_partition_post` 一次分流，记录命中槽与变更后的目录|原 COPY 读命中计划，冷请求送 `mail`|
|`mail`，4160 个 u32，128 B 对齐|`[0]=request, [1]=n, [2]=credit`|GPU 发布和 CPU 取得均用系统可见的 release/acquire|`[32]=ACK, [33]=failed, [34]=stop`，请求与应答分隔 128 B|
|`Plan::build`|`[64+2i]=(s<<16)\|d`，后一字为缓存槽或 `UINT32_MAX`|检重复行、重复目标和回填槽，按页的 64 位图枚举两个平面|`ranges=(page,src,packed,len)`。`mail[1088:]` 写 `(packed,hot,len)`|
|`hisparse_lab_io_read`|本地只读指针表或已导入源段，至多 1024 个区间|验证连续目标覆盖、页边界、总长。按物理分段展开，工作区预分配|A scratch 共 `584*n` 字节。远端经 `hso_lab_issuer_read` 处理 WR、轮询、乱序 CQE 与可见性|
|`Plan::refill / hisparse_lab_queue_finish`|本批序号、许可、已读数据、散射表|许可后才能覆盖旧缓存行。GPU 先核对状态、源覆盖、目标位图及两个平面|本机缓存持有新行，GPU 写 HBM 后置有效位，图条件决定是否执行 attention|
|`NativeIssuer.collect / ReplayPath.verify`|单步完成后的本机记录、序列结束后的设备日志|核对页数、字节、顺序、CPU 阶段、GPU 等待和输出摘要|`steps.jsonl` 及汇总。Python 不参与 pthread 的请求到 ACK 路径|

`s` 为历史行号，`d` 为热槽，`0 ≤ s < 4096`、`0 ≤ d < 512`。`page=s//64`、`off=s%64`。value 段为 `[576*off,576*(off+1))`，scale 段从 `36864+8*off` 取 8 B。物理页步长 37,440 B，末尾 64 B 为 padding。源地址相邻的区间可合并，散射目的仍逐行记录。无跨空洞读取，最坏 512 行需要 299,008 B 冷读空间。缓存从 `slab + scratch` 开始，和冷读写入范围互斥。`read_object_bytes` 是等效逻辑页体积，线上有效载荷取 `direct_bytes`，协议开销另从硬件计数器测。

`-queue` 使用 Python 线程、晚通知，`-early` 仅提前通知，`-issuer` 仅换 C++ 线程，`-overlap` 同时启用。C++ 的改变还包括位图计划、预分配和直接调用 C 函数指针。两组差异无法全部归因于 GIL。READ 保持已有远端连续段、可用本地 SGE、链式 post 和批量 poll 规则。仍要求所有已提交 WR 均有对应完成，不能把一批 poll 写成只生成一个 CQE。分段原池只为命中跨段对象的批次展开地址。C++ 精准模式不支持 WRITE、CPU 行缓存、非固定布局或多路共享同一队列。

### 生命周期与失败

```mermaid
stateDiagram-v2
    [*] --> Bound
    Bound --> Posted: miss
    Bound --> Bound: hit
    Posted --> Visible: READ done
    Visible --> Refilled: credit == seq
    Refilled --> Bound: ACK + scatter
    Posted --> Failed: invalid / timeout
    Visible --> Failed: stale credit
    Refilled --> Failed: invalid ACK / span
    Failed --> Isolated: DMA or stream uncertain
    Bound --> Released: drain + join
    Failed --> Released: proven idle + join
```

每个流最多一个未完成批次。递增序号不回绕。GPU 已预改目录，所以错误在本次会话内保持，禁止复用旧图或错把迟到结果作为下一步成功。已确认错误也不执行 attention。CUDA stream、CQ 或线程所有权无法确认时保留对象与注册。正常顺序为 stream 排空、停止并 join、释放会话占用、恢复原线程所有权、释放物理租约。服务线程没有 CUDA API 调用，避免用等待所在流才能完成的动作来唤醒它。

ARMv9 和 x86 均使用有界忙等与可选休眠。`SPINS` 为每轮轮询数，`PARK_NS` 为初始休眠，`MAX_PARK_NS` 默认为初始值。无通知时休眠按两倍增长至上限，下次请求后复位。两者为 0 使用纯自旋，须有专用核。指定 `HISPARSE_LAB_QUEUE_CPU` 前检查 cpuset、NUMA、IRQ、SMT 兄弟和调度迁移。纳秒参数是请求值，实际唤醒可能远晚于参数。CPU 等待回填许可时每轮检查序号，每 256 次检查截止时间。等待超过 50 µs 后按约 50 µs 间隔尝试让出时间片，避免与释放许可的 CPU 模拟线程争用。GPU 端超时从发出请求开始计，不能靠无限轮询消除错误。

## 3　增量写与可见性

|模式|数据与提交顺序|128 步下的预期|限制|
|---|---|---|---|
|普通同步提交|读取旧尾页 → 新窗口 → 写新增行 → 逐次确认 → 替换页|32 次提交，31 次基页读取|V8 原语义|
|`-base`|复用最近一次确认的字节镜像 → 新窗口 → 写新增行 → 再留镜像 → 同步确认|同为 32 次，31 次基页命中|多一次本机复制、摘要和至多一版常驻镜像，写入中的新窗口另算|
|`-receipt`|非持久私有 `private-d1` 使用 intent 和数据对象作为凭据|含历史 96 个版本，288 键降为 192 键|固定 owner、兼容恢复端，须验证未知结果及冲突，公共前缀和持久数据不切换|
|`-async`|每次追加都冻结快照，单后台写者，前一版确认后才能提交下一版|32 次，末尾排空|确认可能晚于本步，不能承诺同步可见|
|`-checkpoints / -private`|每四次或最后封存|8 / 1 次，最终确认 32 行|故障恢复点改变，单列结果|

`Reader.mirror` 只在独占私有尾页追加时建立 `WriteBase.exclusive`。`PageTransfer.write` 核对 owner、users、binding、父作用域、同一 ref、连续 valid、读取权限和版本。命中才从快照恢复新窗口，缺证据则回到正常读。`write_blocks` 完成后取冻结字节，`commit_confirmed` 成功且回执、摘要和数据长度一致才保留。弱引用不延长旧请求存活。替换 Page 和 valid 仍由 Worker 完成，旧对象照常回收。完整页、共享引用、错版本和写失败不能复用。每个被测会话的容量开关为 `HISPARSE_LAB_WRITE_BASE_BYTES=37440`，缺省 0。没有减少整页提交字节，缓存内存也不能记成零。

`HISPARSE_PRIVATE_DATA_RECEIPT=1` 单独选择 SDK 已有格式。双键模式在存活期抽查首尾 intent 和数据，并验证第三键缺席。回收期同样在两个客户端遍历每版三个候选键。`-base-receipt` 用来测组合。禁止将私有写压缩套到共享 manifest。`SnapshotWriter.writer_tid` 将后台 SDK 读回归入 `async_write`，防止与同时段前台按需读取混淆。同步基页读取在 `direct_update`，后台服务耗时和末次排空在 `tail_write`。写路和读路共用 CPU 与内存带宽，实际重叠需现场测量。

## 4　观测和验收

* GPU 设备日志按序列回读。`gpu_queue_wait_ns` 从发布请求到 GPU 观察 ACK。`gpu_copy_window_ns` 从请求至混合批释放旧槽，包含 kernel 间隙与许可操作。`gpu_exposed_wait_ns` 为两者之差。不能把可重叠窗口当成已节省时间。纯冷窗口为零。
* `issuer_stages=[begin,planned,visible,credit,end]` 使用主机单调时钟。差分为计划、取到可读、等待回填许可、回填。`gpu_credit_wait_ns` 是 CPU 等待。它大于零说明 CPU 已先到达许可点。GPU 和 CPU 时钟不能直接相减，通知和调度需借助同步时间线及对照实验。`lab_client_capture` 直接启动被采的客户端，`lab_phase_samples` 区分各线程与窗口。
* 主指标是无插桩完整 wall、含增量写分布、`critical_path_ns` 含最后排空、`sequence_wall_ns` 与 `process_cpu_ns`。后两项包含预热、验证和可选 GC 边界，不含准入和释放。另列历史写入、目录构建、图捕获和回收。合图的 onload 含 attention 发射，独立 `--fence` 才能比较 attention 前完成点。
* GC 模式默认 `normal`。`collect` 在预热后和排空后各完整收集一次。`freeze` 在前者之后冻结现有对象，退出时解冻并收集，拒绝已冻结的进程。两者均保持自动回收开启状态不变。仅在一次一进程实验使用。记录准备、退出、RSS 高水位、慢步率与延迟分布。监控本身、保留的逐步字典和精度验证都可能影响长链路，不能当成服务进程的原生 GC 频率。
* 使用 [V8 复核](lab-v8-review.md) 中按实际轨迹推演的四档容量。仅比较每步命中和缺失行数一致的混合批。同一轮整体配对重采样，正式 p99 至少八对且有 1000 个有效样本。单独标记转移成本、CPU 与内存回退、未覆盖的失败和功能缺口。


## 5　本地证据与待验收范围

[验证记录](lab-v8-next-validation.json)包含固定代码与 SDK 版本、编译方式、四档回放、写路径与进程内实测。五个 SDK 分别单独加载。V8 所用 Python SDK 通过 373 项测试，跳过 28 项。两套 Lab SDK 另跳过仅 R9 具备的能力。单测要先清除性能组的强制槽计划环境变量。曾用该变量运行整套单测，三项依赖旧计划器或故障注入的对照失败，隔离后五组通过。现场应按[执行任务](lab-v8-next-field.md)中先门禁、后启用开关的顺序执行。

两端 Worker 使用本机已有 B089 二进制与隔离进程，分别加载 Lab、V8 的 Python SDK。数据通路为模拟 URMA。128 行组每个线程方案均有 126 个混合步，共缺 7,437 行，读取 4,343,208 B。双进程原池案例为 12,573 个模拟 WR 和相同数量 CQE，前台控制 RPC 为零。真实端口、GPU cache 可见性、CUDA Graph、硬件 p99 待验收。未把该验证当成完整的现场版本部署。

单核 CPU 模拟的许可等待对照中，128 步累计等待从约 729 ms 变为 29 ms，仅一轮，说明共同绑核引入的调度干扰值得单独检查。开发机客户端 perf record 共记录 4,644 个样本，前台 950、发起线程 212，其中 24 个位于冷服务窗口。stat 与 record 成功，SPE 无 PMU。冷窗口样本量不适于排序各个微阶段。现场仍需用独立核与共享核对照、真实 CQ、SPE、BPF 和 ftrace 确认热点。
