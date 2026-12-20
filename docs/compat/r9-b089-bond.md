# B089 的 WR list 移植与多独立 UDMA 分流

> 本文记录此前的 provider 和 bonding 方案。当前 R9 的 DS 原生 packed Get 已支持显式独立多设备，无需改 UMDK。请先读[原生多口实现](r9-native-rails.md)和[短测](r9-fast-field.md)。

[现场执行任务](r9-lease-field.md) · [两级聚合](r9-urma-aggregation.md) · [B089 版本复原](urma-b089.md) · [补丁](../../compat/umdk-b089/0001-bond-rw-list.patch) · [本地验证记录](r9-bond-checks.txt)

## 一、需求和建议

同一条 KV 稀疏读取轨迹应能在原版 B089 bonding、移植版 bonding、独立单口和独立双口之间切换。比较对象是相同源版本、相同缺行和最终热槽、相同总在途额度下的正确性、持续 decode p99、A/B CPU 和有效吞吐。每次只改变一个调度或聚合变量。

**建议保留两条实现。** 已有 B089 虚拟设备可保留原版和移植版作为专项对照。需要明确选择 GPU 邻近的物理口、按字节分片、确保同批多口并行时，优先试独立 UDMA。软件多口需要真实的多套设备资源，相关路由只在已接入 R9 的传输实现中生效。两者都不改变 KV 对象、校验、读租约及 A/B 控制协议。

最容易误判的是把一条应用链直接送到一个物理 SQ。它有利于降低提交开销，却可能让另一个口闲置。选不同的子链长度可观测这一取舍。对一次 32 WR 的孤立批，原版可以在两个口分别投递 16 次，移植版可以在两个口分别投递两条 8 WR 链，或在一个口投递一条 32 WR 链。持续并发时，单批单口也可能通过不同批次的调度达到总体双口利用，须分别统计批内和时间窗内的使用情况。

## 二、源码对照

基线是 openEuler `src-openeuler/umdk@a3326ec4de8fba5abf6a1aff5e03161e5564c54a` 的 Source0 和 198 个顺序补丁。对照 UMDK `cc31636d34bd4c5e443e6f2400d9104eeef44062`。表中路径相对 `src/urma/lib/urma/bond`。现场需确认 RPM、实际加载映射和驱动，DataSystem 版本不等于 UMDK 版本。

| 处理点 | B089 | 较新 UMDK | 对本次移植的影响 |
|---|---|---|---|
| 入口 | `bondp_datapath.c:233–285,358–387`。standalone 用线程本地数组保留链。多设备逐 WR 进入 `send_lock` | `:897–918,1177–1203` 分普通链、提示和上下文处理，校验与生命周期不同 | 只改多设备 Jetty 普通 READ/WRITE，原有 standalone、JFS 及特殊操作保持旧入口 |
| 选路 | `bondp_datapath_schedule.c:23–146,180–205`。balance 在有效本地口中选最少在途 WR，平局随机，按对应位置选对端。端口级支持源芯片提示，active-backup 取首个有效口 | 调度文件 `:157–193,345` 一带增加本地与远端可用对、绑定与更细计数 | 复用 B089 调度，每连续子链调用一次。旧版按 WR 计负载，并不了解 KV 字节或热槽 |
| 复制与保存 | `bondp_datapath_convert.c:46–96,212–231` 深拷贝源、目的 SGE 数组，复制出来的 WR 的 next 为空。`bondp_wr_buf.c:64–98` 循环找空槽 | `bondp_wr_buf.c:264–293` 等增加批量管理和代次，数据路径维护的长期形态也变化 | 预留原有槽位，保存可单独重发的物理 WR，临时描述符才串链。可按槽复用 SGE 描述符内存 |
| 提交 | `bondp_datapath.c:80–92,289–355` 单发成功才给 `sqe_cnt` 加一，底层拒绝指针可能指向内部副本 | `:1029–1035,1125–1168` 在同一调度结果下重建链并处理部分提交 | 不能只把旧函数的参数改为链头。计数须逐 WR，拒绝位置须映射回原链 |
| CQ 与恢复 | `bondp_datapath.c:666–686,768–870,996–1052` 按 wr_id 找记录，异常时遍历在途槽位逐条重发。物理 JFC 每次最多取 16 项 | 较新代码重发前断链，引入槽代次。每设备回收上限在该快照为 32，balance 仍需轮询多个队列 | 批量 post 与 CQE 数分开。比较时增设 `cq_batch=16`，保留逐 WR 完成 |

源码演变可以用 `git show <commit> -- src/urma/lib/urma/bond` 复核。`6d19f504` 引入同路链表发送，`216009d0` 修复重发断链，`b58a11ff` 优化数据面，`97fef150` 处理拒绝位置，`74c8d105` 处理并发，`d3684822` 处理重发和槽复用，`0b98cd7b` 改变持久 WR 的保存形态。仅挑第一条会遗漏关联的正确性修复。B089 的内部组件、锁、索引和段恢复方式与较新版本不同，本次保留原包 ABI 与编译环境，按语义移植所需部分。

### 一次逻辑 post 到底触发几次提交

```mermaid
flowchart TB
  A["32 WR / 1 logical post"] --> B{B089}
  B -->|stock| C["32 × schedule + lock"]
  B -->|batch 8| D["4 × schedule + lock"]
  B -->|batch 32| E["1 × schedule + lock"]
  C --> F["SQ0 × 16 + SQ1 × 16"]
  D --> G["SQ0 × 2 + SQ1 × 2"]
  E --> H["one SQ × 1"]
  F --> I["32 completions"]
  G --> I
  H --> I
```

图中数值来自两个有效口、同样大小的 WR、balance、前一条链尚无完成的 CPU 测试。物理 UDMA 的 `hw/udma/udma_u_jfs.c:907–946` 仍逐条构建 WQE，普通路径对非空前缀执行一次设备屏障和 SQ 通知。单 WR 可能走直接 WQE，还有延迟通知等分支。下层调用次数不能直接换算为 MMIO 门铃、DMA 事务数或硬件时延。SGE 合并则可能减少 WR 和 CQE。两个层级的因果关系见[聚合设计](r9-urma-aggregation.md)。

## 三、B089 移植实现

代码 `f5fca85` 随 onload_tests 交付。B089 是发行包准备后的源码树，独立补丁便于在原包之上应用和撤销。只重建用户态 ubagg 插件，不更换现场内核、GPU 驱动、UDMA 驱动或 liburma 核心。必须重新编译整个插件，禁止混用旧插件的内部对象文件。

| 配置 | 作用 | 默认与边界 |
|---|---|---|
| `URMA_BOND_RW_BATCH` | 进程加载 provider 时读取，每个连续子链最多包含多少 WR | 关闭时使用旧调度。1 是新实现逐条提交的对照。2–32 启用有界链。超范围或非法值关闭 |
| `URMA_BOND_RW_SGE` | 每个发送槽预留的本地 SGE 数量，另加一个远端 SGE | 默认关闭，可选 1–13。仅 batch 开启的非 standalone Jetty。超出段数、超预算或申请失败时沿用逐条分配 |
| 应用 `post_chain` | 每个连接向 URMA 提交的最大 WR 数 | 决定上游已有的链长。provider 不等待或合并不同调用。上游每次只交 1 条时，调大 provider 上限不会产生长链 |
| staged `--hisparse_packed_chain / --hisparse_packed_sge` | DS Worker packed WRITE 的上游链长、每 WR 本地段数 | 仍有单链 256 段与每子批等待约束，须单列等待时间 |

**准入条件。** 同一 Jetty 调用内所有 WR 同 opcode、同一目标 tjetty，普通 READ 或 WRITE，flags 只有 complete_enable。含 fence、顺序约束、驱动扩展芯片提示、inline、通知、混合操作或混合目标时整批保留原路径。新路径要求真实注册切片，检查目标 Jetty、源和目的的物理映射、反向指针以及远端单段约束。映射有误时拒绝该子链。使用有明确逐条完成、单 CQ 消费者和独立目的区间的业务队列。

```mermaid
sequenceDiagram
  participant V as Virtual Jetty
  participant S as B089 scheduler
  participant R as WR buffer
  participant U as Physical UDMA
  participant C as CQ
  V->>V: validate + split in original order
  loop each sublist
    V->>S: send_lock + schedule_send
    S-->>V: local, peer
    V->>R: reserve N slots and references
    R-->>V: tagged IDs + saved WR
    V->>V: link temporary descriptors
    V->>U: reserve N credits, post once
    U-->>V: status, bad_wr
    V->>R: rollback only known rejected suffix
    U-->>C: per-WR completion
    C->>R: check ID, recover user_ctx, release
  end
```

### 数据和失败处理

1. `bondp_post_rw_list` 按原链顺序取有界子链。每段只对一个物理口发起一次 post。已投递的子链和本子链的确定成功部分共同构成原链的连续前缀。不能先把偶数 WR 全发给口 0 再发奇数 WR 给口 1，否则单个 `bad_wr` 无法表达实际接受集合。
2. `bondp_rw_prepare` 在 `send_lock` 下选路，短持 `send_wr_lock` 一次预留 N 个原有槽。保存上层 user_ctx、目标、路径和引用，每个持久 WR 的 next 始终为空。栈上仅链接至多 32 个浅拷贝描述符。内存紧张时按子链回滚，修复旧版第一侧 SGE 分配失败后另一侧仍指向调用方的释放风险。
3. `sqe_cnt[local]` 在提交前按 WR 数一次原子预加，拒绝后缀一次扣减。成功 WR 由 CQ 逐条扣减。CQ 可能先于 post 返回，成功返回后不再修改已接受槽。故障重发以独立 WR 进行，重新检查新路径和段映射，失败后保留未确认引用并封锁后续提交。
4. 物理 user_ctx 使用 `epoch × max_wr_num + slot`，slot 从 1 开始。保留 bit 63 给健康检查，代次超界拒绝。取模能恢复原槽，CQ 必须命中完整 ID。恢复扫描按占用槽而非低位 ID 枚举。保护范围限于本次新路径、同一队列生命周期。它不能代替卸载或重建前的硬件排空。
5. 仅失败且 `bad_wr` 精确指向本次临时链时，映射至原虚拟 WR 并释放拒绝后缀。空或外来指针、成功同时返回坏指针、重发失联时进入不确定状态。应用必须停止使用相关源、目的、映射和队列，完成可验证的排空与撤权后再销毁。不得重试整批或把超时当作已终止。原生故障重发仅为 B089 内部机制，没有向应用提供跨节点恰好一次的保证。
6. 可选 SGE 存储在 Jetty 建立时分配，整队列上限 2 MiB，每个槽独享，不复制 KV。需求为 `depth × enabled_count × (local_sge + 1) × sizeof(urma_sge_t)`。例如每槽 3 个 32 B 描述符、深度 1024、两个设备约 192 KiB。按 Jetty 数累加，测试时同时关注 NUMA 首触、锁持有时间和缓存未命中。关闭时仍保留 B089 原有的描述符分配。

## 四、独立设备分流与 bonding 的取舍

| 比较项 | B089 bonding 加链表移植 | 多个独立 UDMA |
|---|---|---|
| 集成 | 现有虚拟设备、目标、注册和 Worker API 可以复用，需维护版本匹配的插件 | 在支持多连接的 R9 transport 上配置。无需替换系统插件，每个设备需要自己的上下文和对端资源 |
| 调度依据 | 物理 SQ 在途 WR 数、有效路径和上下文模式。看不到完整 KV 计划 | 可以用请求 ID、层内所有对象、实际字节、热槽连续性和业务队列预算。当前未引入实时拥塞或带宽反馈 |
| 分流和聚合 | 子链越长下层调用越少，但单批可用路径越少。active-backup 不提供正常双活吞吐 | 先分配互不重叠的区间，再在每个 SQ 聚合。可要求同批双活或按请求保持局部性 |
| 控制面 | 虚拟 Jetty 便于原有握手。内部仍有段映射、引用、选路、队列锁与 CQ 转换 | 初次需要多 Jetty、导入、注册和撤销。热批复用有效资源，能减少虚拟层转换。B WRITE 仍有一次缺行和目标授权请求 |
| 占用 | 虚拟注册背后也可能各物理设备分别注册。增加保存槽与可选描述符缓存 | 独立 SQ/CQ 和映射会增加注册、固定页、线程及轮询成本。相同 backing 不能按口重复算实际 KV 容量，注册配额分别记 |
| 故障 | 保留历史健康检查、选路和单条重发。未知结果隔离，真实恢复须复验 | 任何一口错误使整批不可见。须排空其余在途，验证撤权后才能换连接重试。未提供透明自动跨口迁移 |
| 物理归因 | 需下探虚拟层以下，bond 名称和 active 数不足以证明双口 | 可单独测设备、EID、SQ、CQ 和流量，但两个逻辑连接仍可能共享物理端口、IODIE 或 PCIe 根 |
| 适合场景 | 复用 DS Worker 或管理环境明确要求虚拟设备，口间波动较大 | 关注低时延、单批并发、拓扑可控和可归因，允许维护设备资源及失败边界 |

### 已落地的软件路由

- **B WRITE** 在 A 侧 `rh2d_multirail` 配 `batch_routing="contiguous"`、`device_gather_limit>0`，配合与 B 一致的 `owner_aggregation`。入口 [DeviceGatherClient](../../hisparse_onload/owner_gather.py) 的 `_route_entries` 先处理本就超过阈值的大对象，其余对象按批累计。小于阈值按请求亲和，无 ID 时整批轮转。达到阈值则按首个目标偏移排序，[连续分组算法](../../hisparse_onload/rail_plan.py) 将完整对象切在靠近累计字节目标的位置，保留原 entry 序号。B 继续使用 `entries[].rails`，按连接、目标连续性和设备限额合并，不增加 wire 字段。跨口写要求所有参与连接声明支持独立区间写。不同对象的目标交错时，按首偏移排序只是一种近似。
- **A READ** 在 [open_read_session](../../hisparse_onload/urma_pull.py) 显式选 `batch_routing="contiguous"`。小批采用同样的请求亲和与无 ID 轮转。大批按远端连续源形成完整 WR，尝试按源顺序划分。最重口不超过 `ceil(total/N) + floor(ceil(total/N)/8)` 才保留，超过则尝试整 WR 再均衡或精确按字节分条。例子中 9 B 和 7 B 的两个离散段可用两个 WR，严格 8:8 分配需三个。15 B 与 1 B 会退回 8:8。12.5% 是已实现的初始启发式阈值，待实测调整。
- **应用边界** 两侧均默认 `legacy`。独立口不通过同一个虚拟 SQ。每个连接有独立的提交信用、完整源与目标授权、物理注册切片及 CQ。A READ 多源不能把远端不连续区域合成一个 WR。既有 B WRITE 直写证据不能证明 A READ 直达 GPU，也不能证明虚拟设备能注册相同 GPU 映射。
- **旧版本 staged 边界** B089 DS `urma_manager.cpp:1546–1665` 的一次 `UrmaGatherWrite` 取得一个连接、Jetty 和目标后提交。主线 `BuildGatherWriteRequests → PostGatherWriteRequests` 同样按已选通道提交。本次软件分流覆盖 R9 多连接 provider 的主存或设备目的，以及显式 READ 会话。原生 DS packed Get 不会因为多填两个设备名就自动跨设备条带化。其原版和移植版 bonding 可以直接对照。独立双口主存实验若走外部 provider，要单列路径，不作为同一 Worker 原生 Get 的测量结果。

### 从计数到决策

1. 区分业务有效字节、DS 实际物化、网络净字节、物理口流量、CPU 复制、PCIe 字节。对重复扇出只统计实际传输次数，不能通过扩大读取量提高报告带宽。
2. 用 `WR / logical_post` 判断上游链长，用 `WR / lower_post` 判断是否保链。匹配硬件通知分支后再讨论门铃收益。`max(port_bytes) / sum(port_bytes)` 表示字节偏斜。例如双口 0.5 为均分，1 表示只用一口。
3. 两口的总带宽还受最慢路径、B 源内存、A 入站 PCIe、GPU BAR 映射、CPU 组装、IRQ 和 CQ 等制约。A/B 互联和 GPU 的公共瓶颈会让单端吞吐已饱和的配置无从获益。采用相同总深度和相同 CPU 预算作公平比较，再测各自最优。
4. 对短请求以整批 p99 和 CPU 时间优先。若单口已足够，小批保持亲和。若整批已足够大但第二口闲置，先缩短子链或降低软件分流阈值。若 WR 数反而增加，先核对是否破坏连续性。追求单次极限带宽与持续 decode 低尾时延可分别给出配置。

## 五、本地验证和限制

| 项目 | 实际结果 |
|---|---|
| 版本、构建与隔离 | 11 个关键文件 SHA-256 通过，新副本应用补丁，重复应用被拒绝。AArch64 编译并链接 `urma_ubagg`，和同基线原插件的 124 个动态导出名称相同。QEMU 装载 core 和插件，解析 38 个 DataSystem 历史调用。私有 mount namespace 用两份测试 ELF 验证子进程替换与外层哈希不变 |
| C 故障与数据测试 | [测试代码](../../compat/umdk-b089/test_bond.c) 使用真实 B089 调度、映射、保存、CQ 处理及重发，替换物理 post、外部依赖和段引用回调。x86-64 ASan/UBSan 与 AArch64 QEMU 均通过。包括 10 个拒绝位置、前缀立即完成、8 个分配失败点、毒字节、乱序、缺映射、槽不足、三种未知结果、代次复用、重发和重发失败 |
| 计数 | 32 WR，两个空闲口无中途回收。旧版下层 32 次。子链 4/8/16 时分别 8/4/2 次，均衡 16:16。子链 32 时一次提交到单口。每 WR 仍有独立完成。每 WR 两个本地段，缓存容纳 2 段时，1,000 批 × 4 WR 的 SGE 复制函数内动态分配计数为 0 |
| 独立口软件计划 | [32 对象 C4 测试](../../onload_tests/test_owner_gather.py)，每对象 576+8 B，合计 18,688 B，64 SGE，阈值与 WR 上限 8192 B，SGE 上限 4。旧版同请求只用一口、16 WR，无 ID 逐对象轮转则两口各 16 WR。新策略两口各 9,344 B、8 WR，未打包 |
| Python 回归 | 公共、B089 和主线 SDK 各 988 项通过、796 个子测试通过、19 项跳过，1 项 vLLM 版本告警。跳过项依赖 CUDA 或 Mooncake TCP 进程 |

开发机没有真实 UB、GPU 或两机硬件环境。符号名一致不代表源包或所有行为都可互换。现场尚须测试物理下层调用、单路故障、真实带宽、CPU、持续 decode p99、设备同步及功能回归。结果分析器保留 `physical_path_verified=false`，物理证据必须独立审计。
