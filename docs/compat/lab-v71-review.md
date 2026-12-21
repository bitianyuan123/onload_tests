# HiSparse Lab 阶段总结与 GPU 命中路径设计

读者可先看第 1、2 节的证据，再看第 3 节的变更。配套资料包括[归档复核数据](lab-archive-v71-stats.json)、[计时与统计](lab-fair-timing.md)、[跨段注册](lab-pool-v71.md)、[本机验证](lab-v71-validation.json)和[下一轮执行说明](lab-v71-field.md)。

## 1　当前可以下什么结论

V7.1 采用 `6e87ec43`、Lab DataSystem B089 `a6a85130e`。V8 的固定实现是 `d39c99e`，执行中，本文没有使用 V8 结果。下列 µs 均按候选减对照记录。归档中的置信区间是现场报告值，本次没有逐步样本来独立重建这些区间。

**持有读租约与精简批次已经解决了主要的毫秒级开销。** 已持租的本地命中不为每个 token 重查 owner。远端 READ 在注册、导入和建立会话之后按本地绑定表发起。准备、增量更新、回收仍有控制面开销。读量小的场景，减少 RPC 数通常比切出更小的行区间重要。

|对照 → 候选|onload p50 平均差 µs|现场 95% 区间|证据与含义|
|---|---:|---:|---|
|本地 SDK 精确 28 → 本地持租|−3,270.20|[−3,298.98, −3,236.31]|`lease_local`，读时仍要查本地表、打包、消费|
|远端 SDK 精确 28 → arena READ|−4,252.39|[−4,300.29, −4,211.92]|`sdk_owner`，包含软件路径和协议差异|
|远端 SDK 整页 28 → 精确 28|+2,058.99|[+2,015.42, +2,103.85]|`sdk_granularity`，不能外推到单边 READ|
|聚合 WRITE → READ|−130.06|[−138.27, −122.82]|`owner_notify`，重放探针 48 批的稳态控制调用从 48 到 0|
|Python 计划 → 原生计划|−263.71|[−267.82, −258.71]|`history_plan2`，pool 同方向 −262.14|
|分片后拆分 → 原生合并规划|−110.75|[−119.69, −101.04]|`history_tiles2`，仅比较同一 tiled 策略|
|arena → 直接注册 B 原池|−6.56|[−15.93, +1.63]|`source_decode`，未检出稳态增益|
|关 → 开本地绑定缓存|+0.05|[−4.90, +5.14]|`history_bind`，不能假设多级缓存一定受益|

来源为 `rounds-sec4-single.csv` 的 `onload_p50`。同一组正文还列有其它统计量，例如 `sdk_owner` 的 −4,303.6，本文没有把它当作 p50。各项消融基线不同，禁止叠加成总收益。V7.1 的 READ 原池记录为 161 批、8,254,256 B、23,975 WR 与等量 CQE。B 源复制从 3,594,240 B 降到 0。A 仍在 pinned DRAM 中转，按需搬到 GPU。WR 与 CQE 等量并不证明减少了完成数。稳态控制 RPC 为 0 也不代表准入免费。

**远端行缓存能够改善读路径，整步含写长尾仍待解决。** 下表用 `rounds-formal-paired.csv` 的 8 轮分位数差均值，均相对各自的 off。s256 为紧凑缓存，m256 为映射消费，d256 为映射加冷行直接落槽。三者均请求 256 KiB。

|组|onload p50|onload p99|wall p99|含写 p99 与区间|
|---|---:|---:|---:|---:|
|sync s256|−56.56|−28.32|−30.35|−67.22 [−462.60, +296.21]|
|sync d256|−74.39|−56.83|−43.46|+28.74 [−267.27, +300.07]|
|tiled d256|−278.56|−249.78|−248.21|−434.45 [−981.87, +2.95]|
|event m256|−73.63|−60.20|−28.59|−126.46 [−270.54, +46.42]|
|WRITE s256|−176.68|−158.91|−136.70|−222.76 [−419.15, −37.35]|

5 组中，onload p50、onload p99、wall p99、含写 p99 的区间全负分别有 5、4、3、1 组。d256 sync 的 onload p99 区间 [−69.34, −42.51]，wall p99 区间 [−63.74, −22.12]。现场正文另列 −55.4 等值，缺少原始轮次与合并分位数，无法说明是同一估计量。tiled 的自身改善最大，绝对时间仍可能更慢。把 d256 sync 作为远端固定策略对照，保留本机 off，不以本轮结果全局切换默认值。

本地 s256 的现场命中率 95.1%，批数 161 → 36、冷读 401,208 B、热行重排 167,024 B，仍报告 +25.0 µs [11.3, 41.6]。本机省下的是内存复制，仍支付 CPU 计划、热行索引、重排、调度和同步。`sec5-findings.md` 将该差值称为 p99，动态表未明确估计量，复验须单列。动态选择在 10 个远端组里没有可信胜出，只有 4 组明确用了固定基准，不能称 10 组全败给最优固定策略。按逐行区间有 7 组显著更慢。保留固定策略，后续用独立变化轨迹检验动态选择的跨阶段收益。

## 2　10.6 与 317.2 衡量了什么

|同轨迹对照|原生 native|通用 pinned|本地持租 local|local − native|local − pinned|
|---|---:|---:|---:|---:|---:|
|V3 final，8 轮 p50 均值|10.59|未采集|317.23|306.64|未知|
|V3 gpu，单轮|10.39|284.47|321.67|311.28|37.20|
|V3 fixed，单轮|9.72|257.63|304.35|294.63|46.72|
|V7.1 history_screen2，两轮筛选，前三列仅为相对共同基准的差值|+9.98|+259.67|+309.05|299.07|49.38|
|V7.1 history_device，基准未列|未列|+252.64|+289.70|不可恢复|37.06|

结论是差距仍在，同一计时字段包含不同的操作与完成边界。V7.1 的 299.07 依赖同组共基准的假设。249.69 µs 的差距已经出现在两个框架 pinned 实现之间，约为 299.07 的 83.5%。这提示优先处理通用计划和同步成本。此比例不是对 DS 直接成本或 GPU 方案收益的因果估计。V7.1 正文的 343.4、648.0、746.8 缺少能与 CSV 一一对应的绝对指标，不能拿来替换这三列。

`lab_staged._step` 中，三条路径都先提交 GPU resolve。之后的时钟如下。

```text
              resolve_submit    plan_export       onload                attention_and_drain    校验
native        resolve ───────→  —             →  newest + copy 提交  →  attention + sync     → 导出计划
pinned        resolve ───────→  D2H + Python  →  通用 gather + wait   →  attention + sync     → 比值与标签
local         resolve ───────→  D2H + Python  →  Worker + pack + wait →  attention + sync     → 同上
local-gpu     resolve ───────→  —             →  分流 + 提交 + 状态    →  attention + sync     → 导出计划
                                                   └ 冷行另走 Worker
```

- `native` 使用原始 C4 映射复制，普通行的计划留在 GPU，计时内只提交，未完成的工作落入下一阶段。最新行 512 有独立处理。`pinned` 在计时内导出计划并走通用消费。`local` 经过持租表、原生打包、GPU 消费，常规同步路径在返回前等完成。`plan_export_ns` 在 `onload_ns` 外。
- 统一比较未插桩 `wall_ns` 和逐步相加后再取分位数的 `wall_ns + incremental_write_ns`。另跑全臂 `--fence`，用 `wall_ns − attention_and_drain_ns` 测提交 resolve 至完成搬移。围栏会改变重叠。CUDA events 可包含等待主机下一次提交的时间，不能将事件差直接命名为 kernel 纯执行时间。
- `sec6-findings.md` 是 100,000 次固定第二步、普通行 108/108 全命中。wall p50 720.6，resolve 18.7，导出 25.4，onload 278.2，attention 加排空 395.0 µs。框架外围 101.4、读路径 175.2、C4 规划 58.6、行缓存规划 15.4、提交 29.1、完成回收 22.6、可见性 3.2 µs 都有各自边界和嵌套。这组无法评估冷 READ、带宽、CQE 或真实 attention kernel 占比。
- 整段回放的步间空隙占 47.4%。`torch.equal` 占记录样本 14.85%，Python 求值 10.27%。步间还含 `hot.cpu()`、输出/标签检查、下一步预备和同步。`--verify-reclaim` 在关闭后另验对象，不能把步间成本全算给它。IPC 2.94、缓存缺失占访问 2.95% 来自整进程。`perf script` 截断，阶段归因退出 77。现有信息不足以将长尾归因到 CPU 调度、GPU 或内存带宽。

## 3　GPU 驻留判断和物理读取

### 3.1 接口与生命周期

本轮实现限定于 Lab HS-074 Worker、HS-083 单层单请求、C4 64 行/页、普通行只选 4096 行不可变历史、512 热槽和单独最新槽。选项默认关闭。`local-gpu`、`read-gpu`、`pool-read-gpu` 分别对应本机持租、远端 arena 与远端原池单边 READ。部署仍使用相同 DS SDK，没有新增数据库接口。GPU 持有的是会话内逻辑行到本机缓存槽的索引。物理租约、远端 MR、密钥、对象版本和回收权仍在 CPU。

```mermaid
flowchart LR
    R[GPU resolve] --> H{HBM}
    H -->|hit| A[Attention]
    H -->|miss| D[GPU row index]
    D -->|hit| N[Native C4 COPY]
    D -->|miss| M[Pinned mailbox]
    M --> W[Worker swap]
    W --> L[Local pack]
    W --> U[URMA READ]
    L --> S[Scratch]
    U --> S
    S --> G[C4 scatter]
    S --> F[Cache fill]
    F --> C[Pinned C4]
    C --> N
    G --> A
    N --> A
```

|调用点|输入|处理|输出与不变量|
|---|---|---|---|
|`Reader.prepare_direct` → `GpuHits`|64 个已写满 Page、DirectGather、1 MiB slab|核对 scope、ref、users、valid 与绑定，创建私有目录，绑定第二份原生 copy 计划|完整页和物理读租约保留至本会话排空，无 token 级 SDK 对象|
|`work.bound.resolve`|selected、lengths、tags、LRU|原生 GPU 先判 HBM 驻留，排除最新槽|`sources:int64[1,512]`、`targets:int32[1,512]`、`counts:int32[1]`|
|`hisparse_lab_partition`|上述三张量、正向索引与反向 owner|单 warp 逐批投票、检查源和目标唯一、先完成整步查找，再按 FIFO 预留替换位置|命中计划的源改为缓存行，目标不变。冷项写入映射状态区|
|`GpuHits.split`|命中计划、CUDA stream|记录分流结束事件，先提交 Lab 原生 `copy()`，只等待分流事件|4 B 状态给出两个计数，每个缺行另需 8 B 的源、目标和预留槽。CPU 无需导出热行计划|
|`_Replay.swap` → `DirectGather`|缺行列表，按需合入最新行|Worker 保留页 0，源和目标先加 64，`destination[1:]` 及 planner 去掉目标偏移|本机 `LocalSession.transfer` 或远端 `DirectSession.transfer`，精确搬移 576 B value 与 8 B scale|
|`C4Consumer.copy` → `hisparse_lab_refill`|scratch 和 scatter 三元组|冷行写入 HBM，同流完成后按目标行号关联 ticket，复制两个分段到缓存尾区|当前步使用原生与冷路的并集。超容量的早期缺行仅完成本次换入，票据槽为 −1|
|`GpuHits.close` → `DirectGather.close`|完成状态、会话 guard|同步原生消费者、解绑目录、释放 session 和 guard|失败时不得执行 attention 或复用未知完成的槽|

```mermaid
sequenceDiagram
    participant G as GPU stream
    participant C as CPU Worker
    participant D as DataSystem
    C->>D: prepare 64 pages
    D-->>C: lease + binding
    loop decode step
        C->>G: resolve, partition, event, native copy
        G-->>C: status + cold tickets
        opt missing rows
            C->>D: local pack / one-sided READ
            D-->>C: scratch ready
            C->>G: scatter
            G-->>C: stream complete
            C->>C: refill C4 rows
        end
        C->>G: attention
        G-->>C: drain
    end
    C->>D: release
```

**完成边界。** 普通行全命中仍有一次 4 B 状态与事件等待。`gpu_notice_calls` 只计有普通缺行的步，`gpu_status_calls` 计每步握手。`gpu_plan_bytes` 是协议有效字节，不含 PCIe 事务开销、D2H 正确性审计或初始化。GPU 不会自己发 URMA。若要真正取消每步状态等待，需要证明请求可访问集合完整驻留，或由常驻代理与流依赖完成通知、失败屏蔽和反压。用上一轮全命中或未来 TopK 直接跳过检查存在错误风险。

**容量与布局。** `page = p // 64`，`row = p % 64`，页内 value 偏移 `576 × row`、scale 偏移 `36864 + 8 × row`，尾部 64 B padding。缓存行号取代 p 后仍用同一公式。256 KiB 预算容纳 7 个完整页即 448 行、262,080 B，剩余 786,496 B 作 scratch。512 KiB 容纳 896 行。GPU 索引含 4096 个正向项、capacity 个反向项和一个游标，另有 6,148 B 命中计划与 4,100 B pinned 状态区。全量参考张量、`work.host`、验证副本和框架工作区仍存在。上述缓存预算不能代替进程内存实测。冷行每次准入多一次 584 B CPU 复制，无额外 READ。

**一致性。** `empty → reserved → filled → readable → evicted`。分流时 GPU 在同一条流内提前写好下一步目录，CPU 在冷数据就绪前禁止第二次查询。命中计划已经捕获旧槽，热读和冷 scatter 在同流，完成前 CPU 不能覆盖旧槽。错误、跨流、过期版本、未完成填充一律拒绝；无法确认完成就隔离。历史页不允许会话中迁出；通用多请求实现要在退役前按请求 epoch、层号、TP 分片与对象版本失效，再等引用清零。不能把单请求槽号用作跨请求共享身份。

### 3.2 最新行与写回

`*-gpu-keep` 仅用于上述历史集合确定的连续 decode。预填最后一行仍通过现有路径安装。每 4 步发生一次 C4 追加，`_Replay.mirror` 在 `_enqueue_row_dma` 后、清空 Worker 临时页 0 前，把 value 和 scale 同流写入物理页 9 的第 0 行，即热槽 512。其成本进入 `incremental_write_ns`。只有页身份和 latest 位置匹配才跳过本步回读。第 65 页仍按原有 commit 语义写入、校验、跟踪、回收，省略的是仅用于回读的 prepare 与 retire。若模型允许旧 decode 行成为普通缺行，需要按版本补充尾页读取或回到常规路径。当前候选会显式拒绝该越界计划。没有关闭写回，没有使用未来的索引器输出。

### 3.3 原池分段

V7.1 固定 256 KiB 注册块时，追加对象可能跨越已注册边界。按对象编号推算每第八页越界并不可靠，起点由分配器决定。整段方案记录 16 个映射，共 22,026,387,456 B（约 20.51 GiB）计费，注册约 679 ms。初始 64 页有效数据仅 2,396,160 B。不能把重复映射的 VA 数量当作去重后的锁页容量。协议 4 在不重叠 MR 间按实际地址拆分，保留一个对象身份和读租约，仅在物理读取跨界时增加区间。详见[注册与读范围](lab-pool-v71.md)。

## 4　哪些结果可以支撑下一步决策

- 先看正常调度下的 wall 与含写 p99，再看带围栏的 attention 前完成时延。全命中、部分命中、冷启动、最新行、远端真实 READ 必须分组。用同轮 native、local、local-gpu 算差距缩小比例及区间。真实时延是否缩小一半以上仍待 GPU 硬件验证。
- 本地读管理优先比较 GPU 目录、原生 copy 与普通 CPU 计划。若全热仍慢，分离状态等待、Python 提交、GPU 映射带宽与 attention 调度。远端优先做高 miss、低命中压力组，观察每次 READ 的字节、WR、CQE、post/poll 和锁页。含写仍慢时拆 commit、旧页读取、准备/退役及排空，不能用少写或延迟发布冒充等价性能。
- `versions.txt` 声明未使用 vLLM，但固定版本的 `lab_campaign` 会传 `--worker` 并装配 Lab 中的 Worker 代码。`commands-sanitized.txt` 的 formald 记录含 `--sequence second`，正文写 decode，部分变体用逗号而 CLI 要求空格。原件索引为空，缺少配对表、Worker 指纹和逐步原始记录。以上冲突不会消除趋势，却阻止把它直接升级为真实框架验收。
- 现场 R9 仅验证了独立软件路径，不能与 Lab 的 C4 SM89 结果合并。这里没有真实模型 TPOT/TTFT、10 GB 请求容量、多端口归因、RH2D 或生产服务吞吐结论。V8 的原始结果留待其封存后单独复核。


## 5　本机验证与已知差距

代码 `52b0d2608f3136e8e37b977f4ec5be72479c83c0`。以下每行是一次 128 步真实 Lab Worker 适配层回放的全序列计数，含首步，合入最新行。两个本机 DataSystem 进程使用 Lab B089 SDK，配套本地 etcd。GPU 分流用 CPU 参考实现，C++ 执行实际填充。远端组使用本地 mTLS、真实 SHM 读租约和 C 模拟 provider。不能用本机墙钟推断现场节省的微秒数。

|路径|取数批次|源字节|租约准备页次|WR / CQE（模拟）|
|---|---:|---:|---:|---:|
|local|128|8,254,256|96|无|
|local-gpu|37|421,064|96|无|
|local-gpu-keep|5|402,376|64|无|
|pool-read v4|128|8,254,256|96|23,972 / 23,972|
|pool-read-gpu|37|421,064|96|784 / 784|
|pool-read-gpu-keep|5|402,376|64|720 / 720|
|arena READ + GPU + keep|5|402,376|64|720 / 720|

- 14,101 个普通缺行中，13,413 命中，688 冷行只出现在 5 步。前者相对 HBM 是缺行，相对本机缓存是命中。命中率 95.12%。`421064 = (688 + 33) × 584`，`402376 = (688 + 1) × 584`。默认 448 槽，首次冷批大于容量，累计填充 625 行。`6016 = 128 × 4 + 688 × 8` 是预计状态与冷票据字节，完整计划每步 6,148 B，二者均不含步后核验。状态读取仍有 128 次。
- 同一组 7 条路径与另外 4 条兼容验证均输出相同 SHA-256，40 次镜像调用，96 个对象版本与 288 个键回收，剩余 0。原池基准 256 KiB 分段在该次分配下登记 4,456,448 B，2 页跨段，命中跨段页的两个批次调用原生展开，实际所选范围没有跨过切点。专项替换页测试才覆盖了必须拆开的连续范围。该数字不能与现场整段注册的约 20.51 GiB 直接作比。
- Lab B089 和 mainline 的测试各 313 项通过、9 项跳过。R9 两个 SDK 工作树各 314 项通过、8 项跳过。每组另有 222 个子测试。套件为 `test_lab*.py` 加 `test_packed_reads.py`、`test_write_pipeline.py`、`test_cache_groups.py`。跳过项涉及 GPU 硬件及 Lab SDK 不具备的 R9 扩展。R9 实际双 Worker 另用已建好的 `5c50cdd14` SDK，未据此声称新的 R9 服务端已运行。
- SM89 CUDA 13.0.88 离线编译与链接、host CTest、Armv9 读分片和 CPU 规划/填充交叉编译、UMDK ABI 模拟测试通过。未在开发机执行 GPU 内核、FlashInfer 或物理 URMA。V8 结束后必须看到真实 device partition 测试、原生 COPY、物理完成与同轮统计，才能决定是否采用。
