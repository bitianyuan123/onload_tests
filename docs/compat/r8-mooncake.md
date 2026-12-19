# R8　Mooncake 位置快照、生命周期和上游协作

[框架会话](../../hisparse_onload/session.py) · [Store 适配](../../hisparse_onload/mooncake.py) · [快照管理](../../hisparse_onload/mooncake_snapshots.py) · [注册与设备租约](../../hisparse_onload/mooncake_transport.py) · [双客户端探针](../../onload_tests/mooncake_snapshot_probe.py) · [并发与故障测试](../../onload_tests/test_mooncake_snapshots.py) · [R7 注册接口](mooncake-transports.md)

## 1　现状与决策

2026-12-19 核实 [Mooncake 官方 main](https://github.com/kvcache-ai/Mooncake/commit/5370adc8975ad6971fc1fa35938d3ae5beef39e8) 与本地用于对照的源码一致。开发机实测使用 0.3.14 的 Python 3.11 wheel、配套 master 和 TCP，二进制与 main 分开记载。以下状态以此次核验为准。

| 上游证据 | 对接决策 |
|---|---|
| [总路线图 #1883](https://github.com/kvcache-ai/Mooncake/issues/1883) 涉及张量和副本、TENT、多轨、UB 与昇腾。[#5169](https://github.com/kvcache-ai/Mooncake/issues/5169) 讨论 TENT 元数据准备和提交成本 | 把模型语义、行选择和层级驻留保留在推理侧。Store 接受不可变键和通用字节区间，传输层独立选择路径。不能根据路线图认定某项硬件能力可用 |
| [#4095](https://github.com/kvcache-ai/Mooncake/pull/4095) 已合入可复用读快照。[#5464](https://github.com/kvcache-ai/Mooncake/issues/5464) 记录快照让已关闭客户端的副本继续可见，[#5479](https://github.com/kvcache-ai/Mooncake/pull/5479) 已合入修复 | 在适配层限制快照存量、清除关联项、关闭前排空。显式销毁本进程所有快照，再关闭原生 Store。旧 wheel 不假设包含新的弱引用修复 |
| 给另一个读取入口增加偏移的 [#6544](https://github.com/kvcache-ai/Mooncake/pull/6544) 关闭未合。[RFC #6617](https://github.com/kvcache-ai/Mooncake/issues/6617) 转向优化 get_into_ranges 和 SubmitScatterNative | R8 沿用公开 API，不给 Store 新增 HiSparse 专用接口。把子集读取和跨租约暂停的可复现实验提交给现有讨论更容易形成共识 |
| [#5247](https://github.com/kvcache-ai/Mooncake/pull/5247) 关闭未合。[#6256](https://github.com/kvcache-ai/Mooncake/pull/6256) 和 [#6643](https://github.com/kvcache-ai/Mooncake/pull/6643) 尚开放，后者还涉及注册区索引与快照互斥锁范围 | 不在适配层复制原生查询逻辑。独立度量准备、应用层等待和实际主目录 RPC。合入后复测多线程共享同一快照的尾延迟 |
| [owner-push 设计 #6377](https://github.com/kvcache-ai/Mooncake/issues/6377) 及已合入的 [#6428](https://github.com/kvcache-ai/Mooncake/pull/6428) | 原生 GatherRead 可作为经典 RDMA 的对照和协作点。R7 的 URMA 站点 provider 继续负责受限 GPU 目标、完成和可见性。不能凭已合入 WRITE 功能认定平台直通 |
| [TENT 注册生命周期 #4576](https://github.com/kvcache-ai/Mooncake/issues/4576) 与 [终止回执 #4816](https://github.com/kvcache-ai/Mooncake/issues/4816) 仍在讨论 | 失败或超时后不可根据逻辑任务已结束就释放注册。保留未决内存，禁止猜测 CQ 已排空 |
| 经典 UB 的 [自动发现 #6454](https://github.com/kvcache-ai/Mooncake/pull/6454)、[唤醒 #6059](https://github.com/kvcache-ai/Mooncake/pull/6059)、[异步事件排空 #6436](https://github.com/kvcache-ai/Mooncake/pull/6436)、[提交线程 RPC #6187](https://github.com/kvcache-ai/Mooncake/pull/6187) 和 [OBMM #6160](https://github.com/kvcache-ai/Mooncake/pull/6160) 均为开放 PR | 先查实际构建和运行时 transport。保留设备选择、连接首包、空闲唤醒、单轨中断和端口计数对照。不能把候选补丁或 OBMM 当作现有设备直写凭证 |

### 从源码辨认读路径

- [Python 绑定](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-integration/store/store_py.cpp#L628-L673) 对同一个快照加互斥锁并可能在提交前更新快照。当前锁范围覆盖数据调用。同一快照让更多并发请求共享时，节约查询与新增排队可能方向相反。
- [PyClient 的快照刷新](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/include/pyclient.h#L283-L335) 根据最早租约计算刷新时机。[prepare 和 refresh](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/include/pyclient.h#L423-L435) 使用整组 batch_query。扩大快照会增加续租范围，应用层命中次数无法换算成实际免 RPC 的次数。
- [RealClient](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L5608-L5673) 按当前请求中的键读取元数据，原生快照读通过 [allow_query_refresh=false](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L6088-L6101) 限制内部再查询。这与 Python 在调用前更新整个快照属于不同阶段。子集命中时只向原生传输提交本次键和本次区间，未选择对象不进入数据流。
- [SupportsGatherRead](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/include/client_service.h#L322-L325) 要求经典 RDMA，排除 TENT。[服务建立](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/client_service.cpp#L4530-L4558) 还限制为 CPU 存储段。区间规划只在兼容时尝试 [gather](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L5961-L6038)。普通 GET 强制经 WRITE 与允许区间 gather 是 [两个独立选项](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/gather_read.cpp#L65-L85)。禁止在不满足条件时用启用开关作为物理链路证据。
- [经典 UB 的构建脚本](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/src/transport/kunpeng_transport/CMakeLists.txt#L11-L25) 允许在找不到 URMA 库时编入模拟实现。验收需要真实 liburma、排除模拟文件、实际注册区间、每口硬件计数增量和错轨实验。

## 2　变化的缺页集合如何复用位置

原先缓存的身份是整组已排序对象键。即使两个相邻步骤有大量共同缺页，只要组合发生变化，精确匹配就失败。现在可以在准入阶段预热一个有界的原生元数据工作集，允许同一客户端下的后续子集在使用原生 API 时复用它。它不保存应用层物理地址、原始 KV 或持久化凭证。原生返回句柄仅证明准备过程返回，实际读取仍须逐块验长和验摘要。

~~~mermaid
flowchart TD
  A[准入绑定完整前缀和逻辑引用] --> B{启用元数据预热且预算足够}
  B -->|是| P[准备原生键组快照]
  B -->|否| D
  P --> D[每步只组装真实 miss 区间]
  D --> E{精确键组存在}
  E -->|是| G[原生快照读取本次区间]
  E -->|否| S{允许且找到有界覆盖组}
  S -->|是| G
  S -->|否| C{同组正在准备}
  C -->|是| J[共享准备完成或异常]
  J --> G
  C -->|否| W{可预留预算}
  W -->|是| N[淘汰最近最少使用组 再准备新组]
  N --> G
  W -->|否| F[原生普通范围读]
  G --> V[逐项验长验摘要 返回只读租约]
  F --> V
~~~

| 输入和边界 | 处理 | 输出 |
|---|---|---|
| `mooncake_options.snapshot_keys` 默认为 0，上限 1048576 | 以键次计量长期缓存和正在准备的键组。重叠组分别占预算，按组淘汰。忙时无法预留就沿用普通范围读 | `mooncake_snapshot_keys` 和 `mooncake_snapshot_pending_keys`。使用中被逐出的原生句柄由当前调用保活，不能用键预算推算精确字节峰值 |
| `snapshot_cover_factor` 默认 1，范围 1 至 256 | 大于 1 时需要正预算。先查完全相同的键组，再选择成员候选最少的键，最多查 8 个候选，验证所有请求键均在同一个组中且大小之比不超过阈值 | 未覆盖则按原有计划取数。限制只影响复用率，不能放宽授权或校验。保留原始逻辑输出次序 |
| `prepare_read_ranges(refs)` | 校验命名空间与 ObjectRef，去重和排序，只准备原生元数据。空集合或预算不足返回 0，原生异常传给调用方 | 返回准备覆盖的唯一键数。调用者须已持有有效授权和引用。高层可用 `admit_prefix(..., warm_ranges=True)` 与 `request.prepared_keys` |
| 同组并发冷查 | 锁内预留一次，锁外只由首个请求执行 prepare，等待者复用 Future。准备失败归还预算后可重试。每次数据传输单独持有目的缓冲和读租约 | `mooncake_snapshot_joins`、`mooncake_snapshot_busy_bypass`。只合并元数据准备 |
| 同会话回收与填槽 | 操作期间保留受保护键组，冲突删除立即失败，不相关键可以清理。反向索引只删除与回收键相交的快照。重叠主机填充和有在途写时的注销均拒绝 | `mooncake_snapshot_invalidations`、`mooncake_snapshot_evictions`。单对象设备租约直到 release 成功才解除键保护。可能已提交的数据失败继续隔离 |

以上同步只覆盖一个 MooncakeClient。跨进程删除仍需要全局协调和离线排空。触发快照准备不等于持有不可迁移的物理副本。不能用它给外部队列直接导出原生存储指针。B 仍保留经验证的原生物化，A 的冷页直写仍由 verified provider 管理。纯 required 由实际读取分片的 B 配置快照，A 的 `admit_prefix` 不会帮远端 B 预热。R8 共用协议默认由包内提供，可选 `HISPARSE_PROTOCOL_FILE` 仅指向可信的配套实现。

~~~python
from hisparse_onload import PageTransfer, ReadPolicy, admit_prefix, open_store

settings = dict(cfg, backend="mooncake", rh2d_mode="staged",
                mooncake_options=dict(ranges="required", snapshot_keys=8, snapshot_cover_factor=4))
store = open_store(settings)
tx = PageTransfer(store, profile=True, read_policy=ReadPolicy("auto"))
with admit_prefix(tx, storage, hot, prefixes, device="cuda", warm_ranges=True) as request:
    prepared = request.prepared_keys
    for step in steps:
        request.gather(step.misses, step.destinations, stream=step.stream)
        step.attention()
store.close()
~~~

这里 `cfg` 使用[已有配置](mooncake-store.md)，各步骤的 misses 和 destinations 来自框架。写入端须在 **发布前** 配置分块摘要，例如 `HISPARSE_SPARSE_CHUNK_BYTES=576`。旧页或代价过高的选择仍按整页读取，预热本身不会触发区间传输。若准入集远大于多数实际 miss 集，优先按授权工作集显式准备或仅由访问形成小组，避免在续租阶段反复刷新无用键。对稳定高并发使用同一键组的情况，先比较精确复用和分组共享的排队情况。

## 3　开发机实测

选取 8 个不可变对象，每个 16 行、行宽 576 B。每步取 2 个对象的第 0、3、8 行，共 3456 B。rotating 模式在固定随机排列上轮换相邻两键，刻意覆盖整组缓存容易失效的情况。fixed 使用相同两个键作反证。每种配置独立消费客户端，只有生产客户端贡献 16 MiB 全局段。绑定单个逻辑 CPU，MC_STORE_MEMCPY=0，缓存预算 8 键，启用时覆盖倍率为 4。每轮预热 32 步，计时 512 步。中间暂停 300 ms，跨过临时 master 配置的 250 ms 读租约，暂停本身不计入时延。CPU 计时仅覆盖调用线程。SDK acquire 的墙钟包含原生读取和摘要校验，应用外部逐字节验证、释放、预热及准入单列。

| 工作集 | 快照策略 | 每轮准备次数含预热 | p50 / p95 / p99 μs | 线程 CPU p50 μs | 快照预热 μs |
|---|---|---:|---:|---:|---:|
| 轮换 | 关闭 | 0 | 564.45 / 707.90 / 801.99 | 235.74 | 无 |
| 轮换 | 精确集合 | 544 | 488.81 / 522.93 / 665.36 | 227.96 | 无 |
| 轮换 | 准入覆盖 | 1 | 372.68 / 405.61 / 432.94 | 176.30 | 402.02 |
| 固定 | 关闭 | 0 | 599.84 / 839.33 / 938.18 | 255.54 | 无 |
| 固定 | 精确集合 | 1 | 390.72 / 463.71 / 540.64 | 189.27 | 无 |
| 固定 | 准入覆盖 | 1 | 388.38 / 544.00 / 674.63 | 187.75 | 397.99 |

每组独立六轮。先逐轮求 nearest-rank，再取各轮分位数的中位数。下表按关闭、精确、覆盖的固定列顺序给出逐轮 p99。轮换与固定两套实验跑在不同逻辑核心，固定组另有其他测试进程，不能跨两套实验比较绝对延迟。

| 实际执行顺序 | 轮换 p99 μs | 固定 p99 μs |
|---|---|---|
| 关闭、精确、覆盖 | 1005.1 / 553.8 / 406.5 | 837.7 / 519.8 / 495.6 |
| 精确、覆盖、关闭 | 820.6 / 703.5 / 529.1 | 779.5 / 561.5 / 747.7 |
| 覆盖、关闭、精确 | 806.9 / 676.1 / 421.5 | 1010.4 / 517.0 / 874.6 |
| 覆盖、精确、关闭 | 640.3 / 654.6 / 444.4 | 1153.2 / 437.9 / 530.3 |
| 精确、关闭、覆盖 | 797.1 / 989.9 / 492.9 | 902.5 / 641.7 / 601.6 |
| 关闭、覆盖、精确 | 615.2 / 567.2 / 419.5 | 973.8 / 1886.1 / 858.0 |

两种轨迹中，三种策略每轮分别选中 1769472 B，计入预热后为 544 批、1088 键次、3264 段、1880064 B，SDK 无额外拼接。轮换轨迹的整输出 SHA-256 是 `d244608226bf19649897e9fce7fa9777d58c3b7fb7909e4f0db41f597fbe5f65`，固定轨迹是 `e27c5bb74652a76addd77fe30740fa0fbd4e54e0588efe10cbac4d16f778d380`。每组 18 个结果内部一致，窗口排空。

**取舍。** 轮换轨迹中精确集合只能保留四个组合，出现 540 次淘汰。覆盖模式提前准备 8 键一次，随后命中 544 次，所有轮次均比精确匹配快。固定轨迹中两种缓存各准备一次，精确组只需 2 键。覆盖与精确各有三轮 p99 更低，覆盖的 p99 中位数更高，故覆盖默认关闭。该实验验证的是组合变化对应用快照缓存的影响，无法区分原生内部续租和传输等待各占多少，不能外推到 GPU、UB 或服务级 TTFT/TPOT。

本机在包内协议、B089 协议与主线协议下分别运行下列 48 项测试，各自全通过。包含有真实 master 的双客户端案例、框架适配、模拟设备传输和并发故障。性能表使用较新开发线的 Python 页协议，实际存储客户端是 Mooncake。

~~~bash
export MOONCAKE_TEST_MASTER="$MOONCAKE_MASTER"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
unset HISPARSE_PROTOCOL_FILE
python -B -m unittest -q onload_tests.test_mooncake_snapshots onload_tests.test_mooncake \
  onload_tests.test_mooncake_transport onload_tests.test_mooncake_frameworks onload_tests.test_portable_onload_probe
for pattern in rotating fixed; do
  python -B -m onload_tests.mooncake_snapshot_probe --master-bin "$MOONCAKE_TEST_MASTER" \
    --steps 512 --warmup 32 --seed 917 --rounds 6 --pattern "$pattern" --pause-ms 300
done
~~~

需在 CPU 环境指定可用的原生包和独占的临时 master 可执行文件，限制到合适的一个逻辑 CPU。两版外部协议另设 `HISPARSE_PROTOCOL_FILE="$DS_TREE/python/yr/datasystem/hisparse.py"` 后重复。若需针对不同包验证，避免混用 master、Python 绑定和 TE 动态库。程序的 `with_warmup` 包含预热计数。每次真实区间读取都检查原始坐标、选中字节、只读性和回收，除非能独立取得 Master 侧计数，否则只报告显式准备次数。

## 4　按社区边界拆分改动

1. **应用仓库先交付。** 发布共享包中的 Store 工厂、会话、内存预算和本次适配器。保留 ranges、snapshot_keys、snapshot_cover_factor、provider 和错误语义，框架不新增 Mooncake 的依赖项。在应用方验收固定、轮换、冷热混合、准入后不再读、租约暂停、并发回收和晚到完成。
2. **优先补充已有上游讨论的复现。** 先对 [#6617](https://github.com/kvcache-ai/Mooncake/issues/6617) 与 [#6643](https://github.com/kvcache-ai/Mooncake/pull/6643) 验证子集读取、续租跨界、并发相同快照及动态注销。候选 PR 只提交通用 Python/C++ 行为与回归测试，覆盖任意子集是否受支持、过期和缺键行为、关闭前后资源归还。若维护者不承诺子集兼容，部署保持 factor=1。等待原生批量和锁优化后再比较适配层预热收益。
3. **独立讨论 owner-push 后端。** 以已有 GatherReadService 为边界，先提交支持设备和内存种类、对端授权、注册世代、最大 SGE/WR、完成回执及设备可见性的能力表和测试。确定协议以后再拆成经典 UB 主机目的、受限 GPU 目的和多轨恢复。真实合入以前，已有 provider 继续处理 RH2D，无 provider 就关闭该模式。TENT 需另对齐注册和终止回执，不能直接复用经典 RDMA 的结论。
4. **保留未解决的真正依赖。** 取消 B 端物化仍需要原生副本的可撤销读租约、地址范围和跨传输排空保证。跨集群回收需要分布式协调。现场以硬件计数、超时与失联测试验收，联动上游前不发布物理零复制结论。PR 遵循 [贡献规范](https://github.com/kvcache-ai/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/CONTRIBUTING.md)，包含按模块归类、面向大架构变化的先行 RFC、针对修改文件的检查、人审及作者 DCO。此轮未向上游发布 issue 或 PR。
