# HiSparse Lab 的 V3 复核与持续 decode 优化

[逐项复算数据](lab-archive-v3-stats.json) · [Lab 与 R9 源码对照](lab-r9-read-parity.md) · [本机复验](lab-after-v3-validation.json) · [下一轮现场任务](lab-v3-next-field.md)

## 结论与适用范围

**先解决主机端组装和写回，再判断互联是否饱和。** V3 的原始跨机读使用 B 的复制池 `arena`。A 从已授权的段单边 READ 到主存，随后由 GPU 消费。相同基线从本地持租换为跨机 READ，onload p50 多 54.5 µs。原始 READ 换为 B 发起的 WRITE 又多 138.8 µs。两项差值都包含软件路径变化，不能直接解读为网卡或一次 RPC 的时延。

**写回收益与读取收益分开判断。** 历史 4,096 行只建一次，连续 128 步每 4 步新增一行压缩 KV。同步臂为这 32 行逐次生成不可变版本。组合臂在本地维护私有尾页，每 4 个新增行提交一次检查点，并开启 event 与 mapped。组合臂的含写 p99 降幅大，读侧 p99 没有同步下降。只有在允许延后远端可见、恢复点和最终排空代价可接受时才能采用该写策略。此处没有测量真实故障恢复时间。

**已实现的范围。** 运行入口为 `onload_tests` 的 `codex/hisparse-lab-pool-read`。使用 Lab 的 HS-074 vLLM Worker 源码与 HS-083 调度回放、HS-023 C4 轨迹。现场 CUDA 路径包含 GPU 热槽解析、真实换入及 SM89 FlashInfer 解码。单请求单层回放不代表完整模型的 TTFT、TPOT、并发服务吞吐或其他布局的收益。V7.1 仍在执行，本报告没有引入该轮的性能结论。

## V3 的可复核证据

数据源为现场脱敏目录 `archive-v3`，实现为 `66a6b874cbc89f159358dae812300a71f9958643`。使用 [lab_archive_v3.py](../../onload_tests/lab_archive_v3.py) 对逐轮 CSV、分层慢步、版本及归档索引复算。可以在受控目录运行 `python -B -m onload_tests.lab_archive_v3 "$ARCHIVE"`。仓库只保留聚合值、分轮差和指纹。`rounds-decode.csv` 实际为空，目录索引写有 10 行。未拿到现场原始运行目录，不能用别组填充。

下表取 `rounds-final.csv` 的八个独立进程对。每进程去掉第一步，保留 127 步。每列是**各轮统计值的算术平均**，单位 µs。最后一列是包含第一步、逐步检查和最终尾页排空的序列时间除以 128，不含历史构建和退出回收。

|路径|onload p50|onload p99|整步 p99|含写 p99|序列均摊|
|---|---:|---:|---:|---:|---:|
|全量 HBM|0.1|0.3|373.6|373.6|304.2|
|框架原生 pinned，GPU 计划|10.6|211.5|615.7|879.3|461.0|
|本地 DS 持租|317.2|529.8|1,090.3|6,386.5|2,047.3|
|本地 DS 组合|271.1|570.8|1,146.0|1,681.7|931.9|
|跨机 arena READ|371.7|613.0|1,195.1|12,106.2|3,372.3|
|跨机 arena READ 组合|321.1|626.9|1,186.1|1,727.3|1,006.2|
|跨机 arena WRITE|510.6|935.3|1,531.4|12,261.8|3,531.1|
|跨机 arena WRITE 组合|459.8|777.0|1,356.4|1,883.5|1,159.9|

- **含写 p99 有一处不可兼容的报道值。** 最近秩定义下，每轮 p99 排第 126，合并 1,016 步排第 1,006。每轮至少两项大于等于该轮 p99，故合并值至少为八轮 p99 中第六大的值，且至多为最大值。`read-combined` 的可行范围是 **1,684.529–1,857.119 µs**。现场摘要写的 848 µs 落在范围外。1,727.3 µs 是分轮均值，不能代替精确的合并 p99。两轮留出组所报 1,716 µs 在其可行范围内。用 [lab_v3_audit.py](../../onload_tests/lab_v3_audit.py) 在现场校验原始哈希、日程、输出和逐步数据，取真实秩样本。
- **远端组合对原始 READ** 的配对平均差及 95% 区间为 onload p50 −50.7 [−54.5, −47.3]，onload p99 +13.9 [+1.0, +28.3]，整步 p99 −9.0 [−35.6, +20.1]，含写 p99 −10,378.9 [−10,596.3, −10,161.5] µs。留出组 onload p99 分轮均值为 603.4 → 627.2 µs。本地组合 onload p99 也增加 41.0 µs，8/8 轮变慢。按完整进程对重采样 2,000 次，种子 4090。这里的区间衡量分轮差，不能替代对合并分位数的重采样。
- **确认计时边界。** [`_step`](../../onload_tests/lab_staged.py) 的 `resolve_submit_ns` 是热槽解析提交，DS 元数据请求另计。`native` 直接消费 GPU 计划，`copy()` 之后仍有工作留在流中。`onload_ns` 默认量主机可见区间，`attention_and_drain_ns` 含解码、同步与剩余工作。单测 GPU 搬移需在相同映射和目标下配 CUDA 事件与 fence 对照。`with_write = wall + incremental_write` 不含最终排空。`torch.equal` 等逐步校验主要在 wall 之外，仍可能影响下一步和整进程采样。不能直接用 12.36% 的 equal 样本扣减产品时延。

### 瓶颈排序

|观察|证据|下一步|
|---|---|---|
|反复从 SDK 获取对象代价高|单轮宽度 28，本地整页/精准/持租 p50 为 2,558.7 / 3,604.0 / 326.6 µs，远端整页/精准/READ 为 2,505.3 / 4,631.0 / 368.2 µs。远端精准宽度 2 高达 17,795.2 µs|按页批量持租，按缺行读。首次、更新、退役与热读分账。对无法持租的批次单测 packed、定位提示命中、原生调用数、对象锁和物化。V3 不能单独解释是哪一个 futex 或哪段 RPC|
|同步写回制造周期性慢步|单轮远端含写 p99 同步 12,030.8，逐次后台 3,303.8，4 次一封 1,723.2，末尾封 1,494.8 µs|单独改变提交频率。并报最坏未提交行数、队列高水位、阻塞、失败可见时点、后台 CPU、末次提交与注销|
|主机逐行装配留有空间|V3 交叉对照原生规划 −261.2 µs、融合分块 −106.9、固定形状 −27.4，均 8/8。融合 H2D −6.3，5/8。远端绑定 MRU 仅两轮，READ −2.35、WRITE −5.93|缩短 Worker 输出到原生规划的路径，按绑定版本预编码源描述。分别复验已有开关，不把不同基线的改善量相加|
|拆分会增加批次|单轮 READ 的同步/event/tiles p50 为 374.0 / 323.8 / 674.1 µs。探针 READ 673 WR，WRITE 129 WR，均逐 WR 完成。48 批热读控制调用分别为 0 和 48|先比较单批和 event。按唯一冷字节、WR、SGE、doorbell、CQE、空 poll 和 CPU 核时解释转折。CQ 批收割不会减少硬件 CQE 数|
|固定负载仍有异常尾部|重复第二步 50,000 次，108 行、28 页、63,072 B，无新增写。onload p50/p99/最大为 349.99 / 420.31 / 42,493.101 µs。14 个大于 1 ms 的步中，13 个分成两段相邻间隔 3,840 步的序列，另一个在序号 24,918|改变 GC 阈值或对象分配行为须独立对照。先对齐 Python GC、wall、线程 CPU、调度和 GPU 时间线。时间序列本身不能证明因果|

50k 固定组的均值为热槽解析 20.14、计划导出 26.86、onload 354.63、attention 及排空 410.64 µs，合计 wall 812.27，线程 CPU 805.27 µs。不同窗口的 BPF 长调用、off-CPU 数量无法解释单个慢步。前台样本含未归类部分，整进程 IPC 2.65、cache miss 比率 3.01%，Python 求值和字典热点值得验证。仅按 CPU 采样占比不能排除硬件等待、队列阻塞或 GPU 依赖。

## 实现变化与移植取舍

|版本|已有能力|未证明的部分|
|---|---|---|
|V3 · `66a6b87`|跨机 CTP 的复制池 READ、WRITE，固定和连续回放，原生 C4 计划、event、部分绑定复用与异步尾页对照|同机 CTP 导入返回 −40，borrow 未通过。不能据此判定 pool 失败或成功。V3 无法证明原池零复制或端口独立贡献|
|V7.1 · 代码 `6e87ec4`|原池映射、固定或按需分段注册，行池紧凑复制、mapped、连续落槽、hybrid 与动态切换|等待现场记录。核对配置、真实计数和最终回收，不依据计划表认定执行|
|V8 · `48e166b`|原生描述符复用、快速行索引、合并最新行、mapped 热行与冷传输重叠|不在固定的 V7.1 代码内。是否真实重叠、是否增加 WR 和慢步均需实测|
|本次增量|Worker 物理槽直达原生规划，compact READ 源描述复用，冷热访问粒度检查，SDK 单区间对照、慢步与冷批分析|面向 GPU 的新增路径默认关闭。CPU 验证仅支撑软件正确性、主机成本与计数判断|

### 数据流与接口

```mermaid
flowchart LR
  W[Worker slots] --> P[worker_plan]
  P --> M[block mask]
  M --> V[Page + scope]
  V --> R[ObjectRef]
  R --> H{row hit}
  H -->|yes| S[DRAM slot]
  H -->|no| T[Binding + ranges]
  T --> L[local SHM]
  T --> B[B MR / READ]
  B --> A[A slab]
  L --> A
  S --> C[GPU gather]
  A --> C
  C --> E[event]
  E --> D[attention]
```

1. **页身份和行选择分离。** C4 一页 64 行，步长 37,440 B。页内 value 偏移为 `576*r`，scale 为 `36,864 + 8*r`。每行有效载荷 584 B，页末 64 B 对齐。Worker 源和目标都保留第 0 块。物理 `src` 取 `block = src // 64`、`r = src % 64`，目标相对 `destination[1:]` 为 `slot = dst − 64`。仅允许 1..65 源块与 0..512 目标槽。历史和新增版本用不可变页标识，瞬时行号不进入分布式目录。
2. **`HISPARSE_LAB_WORKER_SLOTS=1`。** [WorkerSource.gather](../../onload_tests/lab_worker.py) 在持有 source guard 时调用 [worker_plan](../../hisparse_onload/native/lab_c4_plan.cpp)。输入为原始整数对列表、目标长度、策略、允许多读的基点及分块大小。输出为有序 `(block, required_mask)` 和原有计划格式。原生层完成去重、扇出校验、范围与目的描述。重复同一映射只执行一次，不同来源写同一槽直接拒绝。按整个计划分配多读预算。[DirectGather.gather_slots](../../hisparse_onload/lab_ranges.py) 对每个触及页核对 `users`、`valid`、存活绑定与 store，再进入共同执行函数。私有尾页、重复共享源回原路径。失败在提交前阻断，不能把无效页当成普通 miss。`read_worker_slot_batches` 统计实际采用次数。
3. **`HISPARSE_LAB_FAST_BINDINGS=1`。** [DirectSession](../../hisparse_onload/lab_direct.py) 从 B 的租约取得不可变来源与段偏移。在会话内记录由表持有的对象身份，等值但不同实例仍可按值查找。退役先排空、删除身份索引和相关 MRU，再释放段和租约。A 端 [Endpoint.transfer](../../hisparse_onload/lab_fabric.py) 只对 compact READ 复用预编码源描述。仅当完整、只读、对齐的四列 `uint32` 区间表确实由不可变 bytes 支撑时才能借用。其他输入先复制，C 端继续校验源、目的、长度和完成状态。免复制的是描述表，不等同于 KV 数据面零复制。对照 `direct_fast_read_calls`、`direct_borrowed_plan_calls`、`direct_identity_batches` 和 MRU 命中，后者命中时不再查身份表。
4. **并行访问的前置条件。** R9 的设备访问粒度检查已移植到 [C4 行表](../../hisparse_onload/native/lab_c4_rows.cpp)。开启 overlap 必须显式给出已确认的 `HISPARSE_LAB_ROW_GRANULE`。用真实主存基址分别计算所有热 value/scale 与本次连续冷写区间触及的粒度。冲突时保持同一份计划，先完成冷传输再统一消费。`row_cache_overlap_candidates = row_cache_overlap_tiles + row_cache_overlap_conflicts`。粒度未知则不开启，不能用 CPU cacheline 猜测。热消费或设备完成未知时隔离关联资源。
5. **SDK 与直接读取分流。** [lab_sdk_packed](../../onload_tests/lab_sdk_packed.py) 让 Lab 直接使用配套 R9 的 SDK、原生客户端和 Worker，对比传统接口、每对象多区间打包、单区间也打包。单区间指同一批中每个对象都只有一段。C4 的 value、scale 通常不连续，真实轨迹可能从未走到新增分支。先用受控形状验能力，再以真实绑定调用和 SDK 计数验覆盖。`UNEXERCISED` 说明没有可归因的样本。此开关不作用于已持租的 READ，后者稳态无需重进 SDK。
6. **可观测性。** [lab_row_cost --tails](../../onload_tests/lab_row_cost.py) 对 exact 按实际 `direct_bytes / 584` 将每步分成 0、1、2–8、9+，同时报告冷传输次数、累计字节、WR 与全局慢步归属。0 表示该步没经会话取数，私有尾页和纯热命中仍要区分。大于等于全局 p99 的同一批步才用于慢步分解。诊断模式下 [lab_gc](../../onload_tests/lab_gc.py) 可记录每代 GC 的起止、线程和与各阶段的交集。默认不安装回调。不开启全局禁用 GC、不改变阈值，不把时间重叠当因果。

### R9 没有整体移植的部分

- 两套方案都是 B 在应用进程用本机 SDK 租约固定内容、持有 SHM 映射，再把受控注册段提供给 A。Lab `arena` 需要 B 先复制，`pool` 才是 B 原对象注册。A 仍走主存和 GPU 消费。R9 通过许可、代次和 session 管理共享用户，具备多布局、跨口和设备目标抽象，现场另需 provider。Lab 内置可建链的 CTP/RTP 端点，服务范围是隔离的单请求回放。`pool_isolated` 不能提供对象级的设备权限隔离。两端均没有直接复用 DataSystem Worker 内部的 MR 和队列。
- **保留分支边界。** 两套 DS 均有 `ReadLease.shm_region()`。Lab 不再复制一份 R9 的 Worker 端 packed、owner 提示与单区间实现，用相同 Lab 驱动分别加载两套配套版本。不得混装 SDK 与原生库。通用的 SDK 原生解包只在有紧凑中间租约时有用。直接 READ 到消费槽的路径不需要它。
- **接入多请求前**需要可信授权表、撤销与重连代次、跨请求引用及批量退役。必须覆盖旧票据重放、最后引用释放、丢失确认、跨租户隔离和后端迁移。不能把单请求的本地指针缓存扩展为永久全局副本。
- **多口与 GPU 直写**需要每端每口的受控映射、完成与可见性证明。先用同一 GPU 消费方式定位单口排队，再做固定总深度与固定每口深度的双对照。未得到证据前不替换现有传输协议。当前任务对比的是主存中转。


## 开发机复验

本次 [实现提交](https://github.com/bitianyuan123/onload_tests/commit/d39c99e26f628cec944d4c50f77d669213047a71) 在 4 核虚拟机上分组验证。未运行现场 V7.1，未据此选择硬件默认值。

### Worker CPU 配对

每个处理臂使用独立进程，交替 AB/BA，单核亲和，单线程计算库。`--fixture` 仅用于 CPU 时间对照，使用参考解析、CPU scatter 和参考 attention。没有计入真实 DS 网络成本。每臂 8 × 127 个活跃步，单位 µs。

|同一配置只切换 Worker 规划|各轮 p50 均值|配对差 95% 区间|合并 p99|合并 p99 差的配对区间|
|---|---:|---:|---:|---:|
|本机持租，无行缓存|264.28 → 190.03|[−84.19, −63.12]|526.46 → 344.12|[−229.31, −142.98]|
|本机持租，s256，合并最新行|277.00 → 203.27|[−101.92, −49.52]|527.31 → 392.26|[−391.30, −19.89]|

两组各自 8/8 轮的 p50 均下降。第二组候选的 1,016 步中有 744 步未经过会话取数，256 步只取一行，16 步取至少九行。全局最慢的 11 步中分别占 6、3、2 步。即使全部热命中，主机组装、消费和调度仍可能进入慢尾。传输绑定的单核模拟补测中，28 页 184 区间、16 组源顺序轮换、关闭 MRU 且区间表不可变时，transfer p50 为 35.47 → 26.59 µs。固定顺序、MRU=8 且输入可变时为 24.81 → 25.56 µs。后者仍要复制区间，故保留开关。传输微测仅作探索。

```bash
"$PY" -B -m onload_tests.lab_campaign --fixture --cases local --rounds 8 --steps 128 \
  --ablate worker-plan --out "$PRIVATE/worker"
"$PY" -B -m onload_tests.lab_row_pair --fixture --case local --rounds 8 --steps 128 \
  --variants s256 --join 1 --ablate slots --out "$PRIVATE/rows" --run
"$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/rows" --json --tails
```

### 真实 DataSystem 与模拟设备

- B089 两个真实 Worker 在本机不同回环地址运行，使用真实对象和 SHM、隔离的证书及模拟的 URMA provider。两套 DS 共七次 128 步回放，输出摘要一致。Lab B089 配置中，arena READ/WRITE 的累计源复制均为 3,594,240 B，pool 为零。未分块模式曾在 2 GiB 预算内申请 2,753,232,896 B，按设计拒绝。固定 256 MiB 预算、1 MiB 分段模式实际计费 16 MiB。按页对象只占约 2.4 MB 并不代表整段映射也这么小。
- 相同 Lab B089 的 tiled READ 中，exact 的 8,254,256 B / 23,975 WR 变为 adaptive 的 8,645,928 B / 16,810 WR。多读约 4.75%，少约 29.9% WR。按整批计，若额外 391,672 B 的带宽和消费代价低于节省 7,165 个 WR 的实际边际代价才有利。不能把 WR、post 和 CQE 的节省按三个独立收益相加。
- 用匹配的 R9 B089 原生库运行同一 Lab 回放，保持逐次同步提交、合并最新行、原池 READ 和同一输出。关闭行池到 256 KiB mapped 模拟直填，传输从 8,254,256 B / 128 批 / 23,972 WR 变为 402,376 B / 35 批 / 724 WR。13,445 命中，689 冷行中只有 140 行直接落槽。两组均有 128 次 Worker 原生计划、33 次合并，稳态 READ 控制调用为 0。节省传输量与是否改善现场 p99 分开验收。
- R9 配套 SDK 的本机和回环远端受控形状共 18 组通过。真实 Worker 各跑 8 步、两种批宽和单区间开关共 8 臂。每臂累计 226 个键、1,715 个区间，实取 738,176 B，按整页计 8,461,440 B。批宽 2 → 28，原生调用 116 → 12，纯单区间批次为 0。归类为 `UNEXERCISED`。不能将批宽收益归给单区间开关。
- 复现两种版本错配。新 Python 配旧客户端会拒绝全单区间 packed，普通 Worker 回放仍可能通过。新生成的 `worker_object.pb.h` 与旧归档混用还导致普通 `BatchGetObjectRemote` 进程崩溃。隔离重建相关 Protobuf、引用单元、原生库和 Worker 后复验通过。新增功能必须先通过普通远端冷读和实际符号、库哈希检查。没有证据要求改变线上协议。
- 两个 C++ 扩展通过 CPython 3.11 / 3.13 本机构建和 Armv9-A 交叉编译，交叉结果仅为目标文件。CTest、UMDK 头文件下的模拟端点和 300 组通用与紧凑计划对比通过。Lab B089/mainline 的 Python SDK 各 285 项通过，R9 B089/mainline 各 286 项通过，均含另 201 个子项。每组 7 项依赖 CUDA，Lab 旧 SDK 另跳过 1 项 R9 测试。R9 B089 另过 139 项 SDK 测试。mainline 未运行真实 Worker，未做 GPU、跨机 URMA、多口、RH2D 或大模型性能声明。
