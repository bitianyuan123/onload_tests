# R9 · 在 staged 消费端和 RH2D 源端复用读租约

[后续实现与本轮数据](r9-direct-read-design.md) · [现场完整任务](r9-lease-field.md) · [48 组逐项记录](r9-lease-results.jsonl) · [等待相关性摘要](r9-lease-waits.json) · [精准读取](r9-exact-reads.md) · [原有 staged 方案](r9-staged-design.md)

## 1. 需求和决策

长上下文的历史 KV 由 B 端 DataSystem 管理。A 端 GPU 每步每层先解析 HBM 热槽，只有真实缺行进入本方案。目标是在固定 DRAM、SDK 窗口和锁页额度下，减少必须同步等待的本地 Get、跨请求重复读取和整页物化，保留准确的 offset、独立授权和安全回收。全量 A 端镜像与目标冲突。

本轮以 hisparse-lab 独立分支 `e06c7d90` 的本地借读、按批观察和 IPC 归因为参考。R9 把这些能力放在实际调用 SDK 的一端。B089 和主线已有 `shares_read_session`、`acquire_scoped_reads`、`acquire_scoped_sparse_reads`、私有读保护和版本检查，复用其现有接口。未修改 Worker 线协议、CUDA 内核和模型页编号。缓存默认关闭，B 同会话 page/exact 冷读合并默认开启，提供关闭对照。每个工作进程需实际共享一个 reader 和读窗口，独立客户端之间无此收益。

| 工作负载 | 首选验证的路径 | 主要限制 |
|---|---|---|
| 多请求冷启动或无复用 | 先按会话聚合，扫描获取宽度和 GPU 提交宽度 | 能减少固定调用成本，冷字节未必变少 |
| 重复访问同页中不断改变的行 | 整页租约，比较首触与二次访问准入 | 占用 SDK 窗口并延迟 Worker 回收，首读含整页放大 |
| 少量固定行反复入选 | A 紧凑选区副本，B 紧凑选区租约 | A 有复制，B 保留底层缓冲。需绑定对象版本 |
| 同一页滑窗部分重叠 | A 只读差集，重组不可变紧凑副本 | 可能减少传输却增加 CPU，并且每批仍需一次冷读 |
| 无可信 B 端对象授权或只有单对象传输接口 | 保持原有路径，单独报告功能缺口 | 禁止用来证明已启用 B 端租约 |

## 2. 架构和协作

```mermaid
flowchart LR
    T[TopK] --> M[HBM miss]
    M -->|staged| A[A PageTransfer]
    A --> AC{A cache}
    AC -->|cold| AR[SDK batch]
    AR --> AW[A Worker]
    AW <-->|URMA| BW[B Worker]
    AC -->|hit| H[gather_rows]
    AR --> H
    H --> G[HBM]
    M -->|required| X[GPU export]
    X -->|grant + spans| S[B OwnerGatherService]
    S --> P[OwnerMetadata]
    P --> BC{B cache}
    BC -->|cold| BR[B SDK batch]
    BR --> BW
    BR --> Q[SGE / WR / CQE]
    BC -->|hit| Q
    Q -->|RH2D| G
    G --> F[visibility / attention]
```

A 本地 DS 对照将存储端指回 A。staged 命中可省 A SDK 获取，仍需把选中行交给 GPU。required 即使 B 全热，也要在 A 导出目标、执行 A→B 授权调用、B→GPU 写和可见性确认。B 留住的是源视图。此路径不会顺便在 A 生成 DRAM 副本，亦不复用目的地址、permit、WR 或 CQE。

| 调用点 | 输入字段 | 处理 | 输出和消费方 |
|---|---|---|---|
| 框架 → `PageTransfer` | store、`ObjectRef(key,size,digest,...)`、源/目标布局、`(row,slot)` | 同步检查真实 miss，`compile_spans` 展开多平面地址 | `(src_offset,dst_offset,nbytes)` 供 A 或 B 规划 |
| A → `LeaseCache.acquire` | 每项 `(ref,((0,size),))`、scope、读回调 | 按 scope 身份、ref 和版本查找，先借用所有命中项，再给冷项腾空间 | 按原序返回只读视图，`gather_rows` 完成后退借用 |
| A → `RangeCache.acquire_intervals` | 已按对象合并的 `(ref,ranges)` 和作用域 | 查同版本覆盖，计算差集，整批请求冷段，重组排序并合并相邻区间 | `RangeMap.offset(src_offset,nbytes)` 给出紧凑视图地址，目标 offset 不变 |
| A → B 服务 | `call, grant, entries, destination_bytes`，v2 带策略和完整性约定 | `claim` 核实授权范围、连接和目的子区间。`OwnerMetadata.acquire` 按 key、size、digest 取本地版本并验证 | `(store,ref)[]`、逐项 permit、原对象字节区间 |
| B → `acquire_verified_sources` | permit 对应的授权代次、`source_ranges`、取数上限 | 先查同代次租约，按 reader 合并剩余项。`acquire_scoped_sparse_reads((scope,ref,ranges),...)` 保留每项私有生命周期 | `_PinnedSource`、覆盖映射、read/reuse 计数。映射同时作用于全热、混合与全冷批 |
| B → 传输 → A | 已校验的源视图和计划、经授权目标、各 rail 上限 | 校验 permit，绑定，按连接提交，检查所有完成和长度，解绑，退源，再退 grant | 回执中 `call` 对应请求，`objects` 对应条目数，A 校验并建立消费流可见性 |
| 回收 | 旧 ref、token、未完成借用 | A 先去除可查缓存，B 先撤授权再排空。物理释放成功后才允许清理对象 | 用量、仍借用项、隔离字节、可删除版本 |

```mermaid
sequenceDiagram
    participant A as A / GPU
    participant B as B / Owner
    participant C as B / Leases
    participant W as B / Worker
    A->>B: export + gather(grant, spans)
    B->>B: claim + acquire permits
    B->>C: find(entry, coverage)
    C-->>B: hits + mapping
    opt cold keys
        B->>W: scoped batch(keys, ranges)
        W-->>B: readonly leases
    end
    B->>A: registered writes
    B->>B: drain CQ + unbind
    B->>C: return / admit
    B-->>A: release grants + receipt
    A->>A: visible → attention
```

### 页表和精确寻址

准入时一次 `resolve` 取已发布页的各角色 ObjectRef。解码沿用本地页表，新增或替换页按提交结果更新。预取是可选提示。每批都要验证仍有权读当前版本，冷项才向 Worker 取字节。保留元数据不能替代 ReadLease，也没有跨进程无限期缓存裸地址的许可。

C4 每页 64 行，共 37,440 B。`p → (p//64,p%64) → ref,row`。读行 r 时 value 为 `(576*r,576)`，scale 为 `(36864+8*r,8)`，末尾 64 B 填充不参与。比如 r=7，原页两个起点是 4,032 和 36,920，单行紧凑缓冲的起点是 0 和 576。读取多行时必须由当前覆盖表换算，不能继续在紧凑缓冲上使用原页步长。原始逻辑页和目的热槽布局均未改变。对象级授权、共享可见性和索引仍以页为单位。

`exact + standard` 按 data3 的原始字节取区间，检查身份、长度和覆盖，不承诺发现提交后静默损坏。`exact + strict` 需要可验证分块，可能向校验边界扩读。整页 strict 校验覆盖整页。不能把 standard 相对 strict 的差值全部算给精确读取。在同一完整性策略下比较 page 与 exact，并报告冷需求并集、计划字节、SDK 实际物化、端口字节和 GPU 有效字节。

## 3. 实现与生命周期

```mermaid
stateDiagram-v2
    [*] --> Cold
    Cold --> InFlight: scoped Get
    InFlight --> Borrowed: valid view
    Borrowed --> Idle: completed / admitted
    Idle --> Borrowed: version + coverage
    Idle --> Releasing: evict / revoke
    Borrowed --> Retired: invalidate
    Retired --> Releasing: last completion
    Borrowed --> Releasing: bypass
    Releasing --> Cold: confirmed
    Releasing --> Quarantine: unknown
    Borrowed --> Quarantine: unknown CQ
```

**A 的整页租约。** `HISPARSE_STAGED_LEASE_BYTES` 为持有字节上限，`HISPARSE_STAGED_LEASE_RESERVE_BYTES` 为冷读/写回预留。准入容量为 `min(预算, W−max(预留,本批最大对象))`，W 是同一 reader 的窗口。超大对象可以旁路，后续批按自己的对象大小计算。LRU 只驱逐空闲项。`HISPARSE_STAGED_CACHE_ENTRIES` 默认 512，`HISPARSE_STAGED_CACHE_ADMISSION_HITS` 为 1 或 2，二次准入的历史也限制条目数。首次冷读借用原始只读视图，命中重新取得 guard 并核对版本。`PageTransfer.trim_read_leases(target_bytes)` 清理空闲租约，返回仍占用的量。共享内存映射不意味着 CUDA 已注册，GPU 提交、注册和等待需独立计量。

**写回与前缀。** 私有页替换仍先生成新对象。若基页已借读并且窗口足够，直接将基页写入 `begin_write` 返回的独立窗口，再写新增行。空间不足时保留原有临时副本策略，禁止原地改已发布对象。仅在确认 commit 后换页，公共可见性由 publish 控制。`write_lease_base_pages/bytes` 记录直接复用基页的次数和字节。`discard_ref` 先移除原始租约，再删除私有对象。vLLM 的 `PrefixWorker` 用可选 `retain_read_cache(refs)` 记录同一 transfer 下的公开 source/indexer 绑定。最后一个 `PrefixBinding` 调用回调后才释放 LogicalRef。逻辑释放失败可重试，不能重复扣本地计数。只清本地视图，不删除公共前缀。其他框架需自行接入等价回调或在请求排空时显式清理。

**A 的精确副本。** `HISPARSE_STAGED_CACHE_BYTES` 复用相同选区，`HISPARSE_STAGED_RANGE_CACHE_BYTES` 允许部分重叠。后者只接受 exact、standard、packed、非持久且无分块的数据，按首次访问准入。先固定整批已命中区间，避免前面的冷页驱逐后面的热页。新旧副本并存时均计入容量。合并前超过 256 段、容量或条目不足则只读本次所需区间，跳过扩充。填充复制后可提前释放 SDK 窗口，设备仍持有副本引用。三种 A 缓存互斥，不能再叠加 host_cache 或 Worker 整页提升。合批使用 `HISPARSE_SCOPED_READS=1` 和 `HISPARSE_BATCH_ACQUIRE=1`。独立扫描 `HISPARSE_STAGED_ACQUIRE_PAGES` 与 `HISPARSE_STAGED_SUBMIT_PAGES`，提交宽度不超过获取宽度。

**B 的源租约。** `OwnerGatherService` 接受 `source_lease_bytes=0`、`source_lease_reserve_bytes=0`、`source_lease_entries=512`、`admission_hits=2` 和 `coalesce_scopes=True`。首触实验显式传 1。`source_cache_bytes` 必须为零，策略限 page/exact，必须有真实 `OwnerMetadata`。`max_source_bytes` 限制单批在用源和临时空间，独立于常驻预算。每个授权版本至多保留 4 个最近使用的紧凑计划，仍受总条目与字节上限约束。一个视图覆盖全部请求区间才命中。多份视图仅部分覆盖时，对本次完整选区发起精确读，不跨视图重组 WR。命中超集过大影响批预算时，放弃该批借用并按较小的原始需求重算。B 缓存不跨服务或授权代次共享。

**并发和回收。** A、B 通过短临界区更新索引、借用数和代次，冷 RPC 不持缓存索引锁。淘汰按 LRU 扫到够用为止。释放回调在索引锁外串行完成。回收时 `releasing_bytes` 仍占额度，返回异常或未确认释放的租约进入 `quarantined_bytes`，后续不能报告排空。未知 DMA 完成由传输层另行隔离，保留绑定、目标和源。授权撤销先屏蔽新借用，等现有 permit 退出，清理缓存后才允许对象删除。超时不得提前复用槽位。`OwnerMetadata.install/append/discard/revoke/close` 必须由现场可信的控制面驱动，仓库不提供站点鉴权服务。停服先停止接入并排空，再关闭服务与对象表。`trim_read_leases(0)` 可主动降水位，不能代替撤权。

**内存边界。** 缓存只对持有视图长度、紧凑副本和条目做限额。SDK 窗口、在途临时区、共享内存分配器整段映射、注册缓存、Worker 本地副本、Python 元数据和私有尾页各有独立成本。按进程与会话合计，不得将视图字节等同于物理 RSS 或推理可用 DRAM。容量测试还要观测 PSS、锁页、Worker 水位、驱逐和回收滞后。SDK 允许的同会话多键批量仍会因整页与区间混合、批量/区间上限、窗口、不同授权和底层传输分开。`native_calls` 统计 SDK 原生入口次数，实际 Worker RPC、线上的 WR、doorbell、CQE 分开观测。

## 4. 本地验证与取舍

开发机为小规格 CPU 虚拟机，双 Worker 在同一台机器上回环运行。B089 使用真实原生客户端和 Worker。主线运行对应 Python SDK 回归，未据此认定主线 Worker 已验收。staged 计入 CPU 版行搬运，owner 只测 B 授权取源与 CPU 字节核对。两者计时范围不同，不用于推导 GPU 直写速度。

[回放明细](r9-lease-results.jsonl)的前 32 组是双 Worker，随后 12 组为本机 IPC 对照，最后 4 组验证重叠滑窗。所有组通过 value、scale、哨兵、输入输出摘要、窗口归零与私有对象回收。种子 917，width=4，窗口 336,960 B，缓存 0 或 149,760 B。mixed 轨迹共 24 步、6 个私有对象、96 次页需求、56,064 B 选中行、18 个回收键。均值包含冷启动，未预热，每组样本不足以作为 p99 结论。

| mixed 策略 | 原生调用 | 键次 | 物化 B | 整步热命中 | A 平均 ms | B 取源平均 ms |
|---|---:|---:|---:|---:|---:|---:|
| page strict，拆分 | 96 | 96 | 3,594,240 | 0/24 | 7.664 | 7.312 |
| page strict，合批 | 24 | 96 | 3,594,240 | 0/24 | 3.227 | 3.179 |
| page strict，合批和租约 | 12 | 26 | 973,440 | 12/24 | 1.812 | 1.439 |
| exact standard，拆分 | 96 | 96 | 56,064 | 0/24 | 11.659 | 6.123 |
| exact standard，合批 | 24 | 96 | 56,064 | 0/24 | 3.333 | 2.067 |
| exact standard，合批和选区复用 | 3 | 8 | 4,672 | 21/24 | 0.759 | 0.386 |

上表最后一行 A 为相同选区副本，B 为紧凑租约。page 组命中 70/96，完全消除冷读的步骤仅 12/24。exact 组为 88/96 和 21/24。`full_hit_batches / batches` 是探针的整步口径，`cache_lookup_full_hits / cache_lookup_batches` 是实际查缓存的子批口径。拆分时分母可能相差数倍。现场另外记录每层每步所有子批是否同时为热，禁止由页命中率直接推算。

反例一，shift 单行每步变化，精准选区 0/24 整步命中，整页可达 23/24，但整页首批需 149,760 B，精确读累计只需 56,064 B。反例二，`--rows 2 --pattern shift` 每页两行、每次滑动一行。A 使用差集后有 92 次部分命中，物化从 112,128 降至 58,400 B，仍有 24 次调用。本地重组累计写入 756,864 B，平均耗时从 4.569 到 4.657 ms。该结果不足以宣称时延获益。保持可选，复测时把重组开销和节省的链路时间一起计算。

### 本地 Worker 命中仍可能慢

[两轮 Linux perf 采样](r9-lease-waits.json)来自 B089 本地页读取，单轮 1,152 步 × 4 个独立 Get，无缓存、无合批。共享连接完整覆盖 790 次调用，其中 14 次超过 3 ms，合计 46.496 ms。能关联到 `RecvConnReply` 的 futex 等待共 39.710 ms，占这些慢调用的 85.4%。该线程等待回复交付。仅凭这个栈无法区分 Worker 调度、排队、业务处理、回复分发和唤醒。独占连接的 1,089 次完整样本各有 6 次接收，首次 32 B 接收累计 545.251 ms。完整窗口内无超过 3 ms 的调用，但整轮 4,608 次中仍有 1 次。不能将两个窗口直接作为优化 A/B。两轮命令、统计口径见现场手册；探针扰动下的数据只用于归因。

### 现场决策

按同一轨迹先比较拆分与合批，再在固定宽度和完整性下比较缓存；第三步才改变粒度、连接和传输。看整批全热率、冷批键数分布、原生调用数、冷字节放大、CPU/有效行、稳态层 p99、ITL 和内存峰值。热批已消除 Worker 调用但延迟仍高时，转查 A 的计划与 H2D，或 B 的控制 RPC、授权、注册、提交和可见性。全热轮不能证明冷链路或物理口传输有效。需要独立冷读正对照。

## 5. 复现版本与测试范围

| 组件 | 提交 | 开发机结果 |
|---|---|---|
| onload_tests | `4b4c973ad36a36827186aa70ba6681accb342406` | 公共实现、B089 SDK、主线 SDK 三次独立测试各通过 887 项及 661 个子测试，19 项跳过，1 条源码树缺少 vLLM 生成版本号的告警 |
| vLLM | `dc04679cddbfe6b9966956670a22ed2f51adc46f` | 两套 SDK 各通过 433 项及 11 个子测试，2 项 drafter stub 缺少 max_swap_rows 的既有预期失败 |
| DataSystem B089 | `0d7f0353c8870fad21423f55273389f60b22f1d4` | 复用本机已有原生制品和该版 Python SDK，双 Worker 上述 48 组通过，另有两轮本机 IPC 跟踪 |
| DataSystem 主线 | `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4` | 按对应 Python SDK 运行；未运行该版原生 Worker |

测试集合为 `pytest -q -rs onload_tests`，vLLM 为 `tests/v1/kv_connector/unit/test_hisparse_*.py` 与 `tests/v1/core/test_prefix_caching.py`，后者使用 CPU 平台及关闭 pinned memory 的开发机测试配置。跳过项包含 CUDA 和需另启 Mooncake master 的测试。三套实现运行同一集合，不合并计算通过数。配对配置生成器的 13 组策略均通过 smoke 与 origin 五路径计划校验。开发机未进行现场 R5/R9 切换、物理 URMA、真 GPU 直写或模型时延验证。

48 组原始回放后修复了容量竞争时冷项可能先驱逐同批热项的问题。最终提交在 B089 双 Worker [额外复测 10 组](r9-lease-final.csv)，同轨迹输出摘要一致，混合单行仍为 12/3 次原生调用，双行滑窗仍为 58,400 B。另加 8 行滑窗、37,440 B 容量的压力组，三种策略峰值均为 37,376 B，最终窗口为零。A 的区间合并将 448,512 B 降至 387,192 B，仍有 24 次原生调用。这十组仅作功能和计数复核。
