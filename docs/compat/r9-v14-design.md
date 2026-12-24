# R9 v14 ｜Worker 授权，客户端发起 URMA READ

> [v15 更新](r9-v15-design.md) 增加了 B 端原池隔离分配与可选预注册，保留快照对照。新一轮现场验收使用 [v15 任务书](r9-v15-field.md)。

[现场任务](r9-v14-field.md) · [回放计数](r9-v14-cpu.jsonl) · [v13 Worker READ](r9-v13-design.md) · [上游边界](r9-upstream-boundaries.md) · [聚合策略](r9-urma-aggregation.md) · [BAR1](r9-bar1-read.md) · [写回](r9-v12-design.md)

## 1　需求分析

A 为推理主机，B 为 DS 远端池。v13 把物理读租约放进 Worker，避免热页反复查询目录。每次 miss 仍需 Client 发 Get 给 A Worker，A Worker 读 B 并返回数据。若多数请求只缺几行，队列、进程切换、打包与返回的成本可能比 DMA 更高。A 进程本来就持有 GPU 张量和消费流，应让这一进程控制目标和完成。B 只授权本次请求可以读取的不可变对象。

v14 适用于固定 B、易失的 HiSparse 对象、同一信任域和已鉴权的 DS 集群。安全边界涵盖租户、对象版本、源权限、DMA 完成和目标复用。主存和 HBM 两个目标共用一套读授权。新增路径默认关闭。

| 实际执行路径 | 数据命令从哪里发起 | 稳态取数 | B 端额外资源 | 定位 |
|---|---|---|---|---|
| 普通 Get / packed | A Worker 或 B Worker，取决于实际后端 | 本地 Get，目录与远端分发依命中情况而定 | 原有 DS 对象 | 基线 |
| v13 Worker READ | A Worker | 本地 Get 与 payload 返回，命中租约时可省远端取数 RPC | 原池物理 pin | 无需 A 推理进程接入 URMA |
| v14 client staged | A 推理进程内原生 issuer | READ 到本机 pinned/URMA 双注册槽，再经 PCIe 写 GPU | 隔离快照 | 允许 A 保留行缓存 |
| v14 client RH2D | 同上 | READ 写入 GPU 的本机 BAR1 映射，CQ 后执行可见性检查 | 同上 | 无强制 A 主存中转 |
| 旧 provider B WRITE | B 端 sender | A 发地址计划，B 发 WRITE | 原 provider 租约 | 保留反向对照和回归 |

目标是**已授权历史页的命中区间内，每批读取无同步元数据或取数 RPC**。持续 decode 依旧有 D2H 写回、DS 提交、封页、首次授权及退出。v14 没有消除这些操作。旧模型的某一步耗时无法直接推演为 v14 时延。

## 2　实现思路与架构

```mermaid
flowchart LR
  subgraph A[Host A]
    F[vLLM / SGLang] --> P[PageTransfer]
    P --> C[DirectControl]
    C --> K[KVClient]
    K -->|4 / 5| W[Worker A]
    P -->|miss| L[DirectImports]
    L --> I[NativeIssuer]
    I --> R0[UDMA 0]
    I --> R1[UDMA 1]
    D[Pinned slab] -->|H2D| G[GPU slots]
    M[BAR1] --> G
  end
  subgraph B[Host B]
    W -->|LeaseRpc| O[Worker B]
    O --> S[Versioned object]
    S -->|copy once per grant| T[Read-only segment]
  end
  W --> Q[DS directory]
  R0 & R1 -. READ .-> T
  T ==>|staged| D
  T ==>|RH2D| M
```

控制 RPC 走已认证的 DS 连接。返回的 48 字节描述符是带权限的敏感信息。只有 A 的本地 SDK 及其受信任的进程内传输组件接触，不能进入 manifest、普通日志、上游框架的页表或测试归档。v14 无独立 B owner 服务。C++ 提交器和 GPU 注册代码随 `hisparse_onload` 交付，部署时与 DS Client 同进程，尚未打进通用 DS SDK 动态库。

### 使用场景和模块分工

| 调用者 | 操作与输入 | 处理 | 输出、下一调用者 |
|---|---|---|---|
| 框架 / 前缀适配 | `admit_prefix`、schema、前缀键 | resolve 已完整发布的角色集合，保留逻辑引用 | `ObjectRef` → `retain_read_cache` |
| 写回编排 | `PageTransfer.prepare_reads(refs, origin)` 或 `prepare_scoped` | 历史页和写后新对象分开记录，按 scope 固定版本 | `(scope,ref)` → `PullTransport._install` |
| DS Client | `prepare_direct_reads(keys, rails, session)` | mode 4、保序、验证回执，丢失响应时追踪已尝试的键 | 有序 grant → `DirectControl` |
| A Worker | `GetPacked → LoadPacked → FetchLeased` | 鉴权、查目录或有效路由、按 owner 组批 | `LeaseRpc` → B 的 `ManagePackedLeases` |
| B Worker | 对象键、版本、大小、serial、session、rail 数 | 固定源、计费、复制、只读注册，生成各口凭证 | `DirectReadGrantPb` → A Worker → Client |
| A 传输 | `ClientLanes`、`DirectImports`、`NativePullBinder` | 校验 peer，创建 Jetty/JFC，导入只读段，注册目的窗口 | `ReadWindow` 和本地队列 → `RegisteredReadSession.read` |
| 原生发起器 | `(index, src, dst, bytes)` | 路由、切片、WR 链、轮询、逐 WR 核验 | 完成字节、逐口计数、目标可见性 → gather / attention |
| 生命周期 | `discard`、最后一个 retain 回调、`close_reads` | 停发、排空、解除本地导入，mode 5 退役 | B 注销并确认，A 释放 guard 和引用 |

```mermaid
classDiagram
  PageTransfer --> PullTransport
  PullTransport *-- DirectControl
  PullTransport *-- DirectImports
  ReadPoolImports <|-- DirectImports
  DirectControl --> KVClient
  DirectControl --> ClientLink
  ClientLink *-- ClientLanes
  ClientLink *-- NativeReadPoolImporter
  ClientLink *-- NativePullBinder
  NativePullBinder --> Bar1ReadPool
  NativePullBinder --> RegisteredReadSession
  RegisteredReadSession --> NativeIssuer
  KVClient --> WorkerA
  WorkerA --> WorkerB
  WorkerB *-- ReadExportSnapshot
  ReadExportSnapshot --> UrmaReadExport
```

## 3　实现设计

### 3.1　字段链与路由

`read_transport.provider="datasystem"` 在 `providers.open_pull_transport` 内选中内建实现。`PageTransfer` 要求 `exact + standard`，禁止 durable、auto、隐式更换目标或转用旧 provider。`negotiate(..., require_client_read=True)` 要求 `read_authority=datasystem-client, intervals=pull, preauthorize=true`。严格直达另需 `require_direct=True`。能力协商只能证明代码路径，不能证明传输已经发生。

| 字段 | 来源 → 使用点 | 约束 |
|---|---|---|
| `ref.key, size, digest` | 已验证 scope → SDK keys → DS 租户物理键 → 回执原逻辑键 | 仅内存 data2/data3。键内含命名空间、操作标识、大小及内容绑定。拒绝重复、错序、短批、过期本地版本 |
| `session` | Client 产生 128 位随机数 → mode 4/5 → A 会话和 B 租约 | 32 个小写十六进制字符。绑定客户端、租户、Worker 身份、注册代次、端口数。与本地 request ID 分开 |
| `owner, epoch, version, token` | Worker 返回 → SDK、控制器检查 | 验证对象身份与本次授权。一个 ClientLink 只接受同一 B 代次和相同端点，漂移拒绝，不拼接跨代批次 |
| `rails[i]` | B 的 PackedRail(i) → SDK → A 同序设备 | `index, eid, uasid, jetty_id, jetty_token, segment`。A 按本地配置键字典序匹配序号，独立物理设备，1–4 口 |
| `segment` | B 注册 → A 导入 | 网络序 `!16sIIQQII`，依次为 EID、UASID、token ID、源 VA、注册长度、权限属性、段 token。多口的源范围相同，禁止写和原子权限 |
| `ReadSlice` | 本地 ticket → 导入段与 `[0,ref.size)` | 只允许逻辑字节，页尾补零不可通过 gather 访问。授权映射与 GPU 目标映射分开 |
| `release_direct_reads(keys,session,rails=...)` | ticket 分组 → mode 5 → 原 A/B | SDK 每 RPC 最多 1024 键。重试使用原参数，返回成功后才能解除逻辑 guard |

```mermaid
sequenceDiagram
  participant F as Framework
  participant C as Client + issuer
  participant A as Worker A
  participant B as Worker B
  participant G as GPU
  F->>C: resolve / prepare history
  C->>A: Get(mode=4, keys, session, rails)
  A->>B: LeaseRpc(version, size, serial)
  B->>B: pin / copy / register READ
  B-->>A: grants
  A-->>C: ordered grants
  C->>C: import + bind
  loop step × layer
    F->>C: missing rows
    opt miss > 0
      C->>B: URMA READ WR list
      B-->>C: DMA + local CQEs
      alt staged
        C->>G: gather / H2D
      else RH2D
        C->>G: visibility fence
      end
    end
    F->>G: attention
    G-->>C: new KV rows
    opt committed new object
      C->>A: prepare new keys only
    end
  end
  C->>C: stop / drain / unimport
  C->>A: Get(mode=5, keys, session, rails)
  A->>B: revoke
  B-->>A: ACK
  A-->>C: ACK
```

图中 READ 后 B 的回箭头表示硬件数据返回。CQE 在 A 本地产生，B Worker 不参与每次命令。`standard` 不对部分字节重算整页 SHA-256，依靠受信任的 DS 对象身份、授权和完成检查。需要独立逐块内容证明时继续使用支持严格校验的分块路径。

### 3.2　传输、聚合和完成

```mermaid
flowchart LR
  T[token p] --> X[divmod p,B]
  X --> K[page / off]
  K --> V[role / ObjectRef]
  V --> U[ReadSlice]
  U --> S[src + offset]
  J[hot slot j] --> D[dst + stride]
  S & D --> P[exact spans]
  P --> H[split / coalesce]
  H --> R[per-rail WR list]
  R --> C[JFC poll]
  C --> F[consumer fence]
```

- 页表仍按 `p // B, p % B` 定位。C4 每 64 行一个 37,440 B 源页，值位于 `576*off`，scale 位于 `36,864+8*off`。选一行请求 584 B，保留 padding。线性和双平面 KV 走各自的 ShardLayout。目标由热槽而非源页号确定，staged 的紧凑缓冲保存本批目标映射。
- `PullTransport.gather_scoped` 支持同进程跨请求组批。先按请求和引用核验，再按源区间、目标重叠及布局编译。一次窗口最多 64 个源段，超过时分窗，每块最多 4,096 个区间。大块按阈值和 WR 长度切分，小块按策略分流。不同 MR 之间保留逻辑间隙，不能合并为一条跨段 READ。
- 单个 READ WR 对应一个连续远端范围及 1–6 个本地目的 SGE，受设备限制。只有远端连续且本地目的允许分散时才合并。非连续源使用 WR list，同一 Jetty 每次最多 32 个 WR；它减少提交次数，不保证减少 DMA 次数。单次 JFC 轮询可返回多条完成，`cq_batch` 为 1–64；每个已接受 WR 仍须核验完成，禁止凭尾 CQE 推断其余成功。
- `NativeIssuer` 复用 C++ planner、按 rail 的剩余深度、部分提交处理和多队列轮询。可选常驻线程、GPU miss 队列、行缓存、冷热重叠、独立后台队列及带宽限流保留。客户端默认原生发起，矩阵的串行对照用环境变量明确选 Python。前台与后台不共享 CQ 消费者。Python 仍参与批次装配、授权和目标栅栏。
- staged 首次绑定固定 pinned slab，再由 URMA 注册，后续不做一次 SDK payload 回传或整页 CPU 中转。RH2D 由 A 为自己持有的 GPU 张量建立别名，先等旧消费者让出，CQ 完成后执行可见性屏障才进入 attention。直达不自动留下 DRAM 副本。选择行缓存时，后台走另一组受限 READ；单独记账，不得计成免费命中。
- 历史实验的单窗导入模块可能在下一次导入时替换旧映射。`dmabuf-single` 仅用于独占单窗口，核对当前 GPU PCI 地址、resource1、分段线性、长度及对齐。`dmabuf-mmap` 需要 CUDA 驱动报告并实际支持相应能力。也可安装本地 `hisparse_onload.bar1_mappers`。默认 `flush`，不支持时直接报错。`stream-sync` 仅限现场已独立验证该方法的硬件组合。回放先分配对齐的整块自有窗口，在首批源授权到达后、第一轮 decode 前注册，不把相邻未知分配向外取整。

### 3.3　容量、批量退役和失效

```mermaid
stateDiagram-v2
  [*] --> Preparing
  Preparing --> Imported: authenticated grant
  Preparing --> Reclaimed: confirmed rollback
  Imported --> Reading: local version valid
  Reading --> Imported: CQE + visibility
  Imported --> Draining: last reference
  Draining --> Revoking: unimport confirmed
  Revoking --> Reclaimed: mode 5 ACK
  Reading --> Quarantined: unknown completion
  Draining --> Quarantined: unimport error
  Revoking --> Quarantined: lost ACK after retry
  Preparing --> Quarantined: unknown rollback
```

直接分发 DS 全 arena 的通用 MR 会授权相邻对象及额外操作。B 在对象版本受保护时建立独立匿名映射，复制逻辑字节、尾部保持零，释放原 SHM guard，按口注册只读段。A 不需要常驻这些整页。对同一进程内共享的前缀，引用计数共用一份授权；跨客户端各有物理授权，避免单个客户端撤权影响另一方。

| 资源 | 计费或限制 |
|---|---|
| B 额外物理内存 | `Σ ceil(size/P)*P`，P 是两端一致的 OS 页长。原对象仍可能存在，必须同时计入 B 容量 |
| B 注册和 A 导入预算 | 上式乘端口数，另查设备 MR 条目、锁页、每进程映射上限及 BAR1。A Worker 记逻辑大小，B Worker 的直接导出按注册成本扣费 |
| A 显式目标 | staged slab 或 GPU 注册窗口；行缓存与后台读取另扣预算。GPU BAR1 上限按口计费，非 holder 回放用 2 MiB 对齐的独立分配 |
| 元数据 | 每个授权对象一个本地 ticket、版本 guard 和导入句柄；提交时按缺行临时组装，释放前不再查询 DS。凭据在导入后不额外保留整份 wire |
| 准入成本 | 默认每 128 键一个模式 4，最多 1024。A Worker 再按来源分组，B 当前在 direct 事务锁内复制与注册。一次准入可能包含多个 RPC |
| 长连接 | Worker A 上限 262,144 个会话标记，包括为拒绝迟到请求而保留的已关闭标记。正常断连清除已排空的标记。长期运行监视压力，不能靠到时回收授权 |

`group_retire=true` 默认合并尚未进入退役的多批授权。Grant 仍按键独立，最后一个使用者释放哪个对象就退役哪个对象。第一次 mode 5 关闭该 session 的新增权限，后续仍可释放其余键，新的准入使用新随机 session。共享的长前缀不会阻碍其他对象解除导入。回执超时时只在本地排空已获证明的前提下，按相同键、会话和端口数重试一次。未知完成不进入这一重试。

失去客户端心跳、Worker 换代、断流或旧会话残留都不能证明硬件 DMA 排空。客户端不依靠每次 RPC 续命。跨代端点、无效凭证、缺失 CQE、设备错误和 GPU 栅栏失败必须屏蔽该步输出；无法确认时保留相关内存和额度并停止复用。离线处置需要独立排空或设备撤销证据。单纯 TTL 不足。生产化仍需可审计的失联恢复、凭据机密性和长期运行的会话标记压缩。

## 4　详细设计与开发验证

| 仓库路径 | 变更和审阅重点 |
|---|---|
| DS `src/datasystem/protos/{object_posix,worker_object}.proto` | 沿用 Get 和 Worker RPC，新增 direct 会话、端口、按序 grant 与 ACK。避免新开端口。旧二进制无确认则拒绝 |
| DS `src/datasystem/client/object_cache/client_worker_api/{packed_read_mode,direct_read_grant}.h`、`object_client_impl.cpp`、`pybind_register_kv.cpp`、`kv_client.py` | 构造空区间控制请求，限制键、顺序、权限、长度和代次。Python 暴露能力检测、准备和退役 |
| DS `worker_oc_service_get_impl.cpp`、`worker_oc_service_read_lease.cpp`、`packed_read_lease.h` | 沿用租户鉴权和目录分组。消费端跟踪 session、版本、重复和迟到请求、额度和退役 |
| DS `worker_worker_oc_service_impl.cpp`、`packed_read_export.h`、`urma_read_export.h` | 生产端独立 RM 端点、只读快照和撤销。开启 `hisparse_owner_hint_trace` 可看 `direct_prepare/direct_export`；B 成功批次报告锁等待、复制、注册、注销、字节和总时间 |
| 共享 `hisparse_onload/ds_direct.py`、`client_lanes.py`、`native/urma_client_lanes.c`、`client_gpu.py` | 接收授权、建链、按对象导入与回收、注册 CPU/GPU 目的区。Python fork 后继承的授权不能再使用 |
| `pull_transport.py`、`pull_native.py`、`urma_pull.py`、`session.py` | 版本 guard、按组复用绑定、原生默认路径和能力协商。原有 provider ABI 保留 |
| `onload_tests/r9_client_probe.py`、`r9_fusion_grid.py`、`read_replay.py` | 固定前缀核对与增长回放分开。`client` 矩阵同时比较 packed/Worker、A READ 主存、A READ GPU，不依赖旧 owner 服务 |

**上游适配。** B089 保持部署基线。较新线合并了本次读取的 `origin/master d880fd19a8bd521b595d2c0a6b8e1dff7337b42e`。四处冲突分别保留 Client 传输策略与 packed 跳过通用接收缓冲、独立物理口与主口 Pipeline 初始化、拓扑感知的 PeerTransportEntry，以及 owner hint 和缺源处理。未重新修改 vLLM / SGLang。本版本不把 device 指针、算子或队列策略放入 Worker。上游建议按通用授权与隔离测试、可选 URMA 导出、独立 Client 后端分批提交；实验对象键识别和硬编码的协议字段仍须与社区协调。历史 B WRITE、v12 私有 WRITE 预授权及异步封存继续单独测试，未向只读权限授予写能力。没有声称原生 Worker WRITE 或私有追加协议已迁移。

### 4.1　开发机可复验结果

- `onload_tests` 对两版 SDK 各运行 `python -B -m pytest -q -rs onload_tests`。启用本地行引擎和对应 UMDK 头，每版 1,410 通过、27 跳过、1,173 子测试通过。跳过包括真实 CUDA 和外部服务。唯一警告是源码树没有生成 vLLM 的版本模块。
- `test_ds_direct_native.py` 用真实头和 C 模拟 provider，运行真实 C++ issuer 线程、队列注册导入与轮询。两个目标各 128 轮，逆序完成，每轮双口各 16 B、2 次提交、4 WR、8 SGE、4 CQE；首次 bind 后复用 127 次。`test_ds_direct.py` 验证公共前缀四页、两个请求共享、128 步 C4 每步取四行，合计 299,008 B，首次一次授权，稳态没有新增位置查询、SDK Get 或授权，最后分两次退役。覆盖预算、复用、短批、跨代、部分导入、回执丢失及隔离。
- 增长回放 `python -B -m onload_tests.r9_client_loopback --steps 128`，另加 `--ungrouped` 做 A/B。4 请求、2 并发、2 层、split-kv、4 行页。两版每条路径各 1,048 次 miss、544 个对象均退役。默认分组使模拟 session 数 132 → 2，释放 SDK 调用 260 → 4，准备调用仍为 132。数据只说明调用次数，异步封页时机可改变读取字节，不能换算为硬件加速或实际远端 RPC 次数。
- 两版 DS 各运行 `python3 scripts/ai_context/validate_module_metadata.py`、`python -m unittest test_kv_cache_client.TestReadIntervalBatches`（22 / 23 项）、`g++ -std=c++17 -Isrc tests/ut/client/packed_read_mode_test.cpp tests/ut/worker/object_cache/packed_read_{lease,cleanup}_test.cpp -lgtest_main -lgtest -pthread` 后执行测试（各 26 项）。另以 `g++ -std=c++17 -Wall -Wextra -Werror -Isrc -isystem "$URMA_INCLUDE_DIR" tests/ut/common/rdma/urma_read_export_cpu.cc` 构建并运行模拟出口。单、双、四口描述符互操作和撤销失败重试通过。
- 按既有编译数据库重新生成协议，`-fsyntax-only` 检查客户端、Worker、pybind 等关键单元，ARM64 开 URMA 及 x86 无 URMA 分别检查适用文件。对上游合并点额外复验远程 Client、URMA 资源及 Worker Get。共享 C 文件用两套头 `aarch64-linux-gnu-gcc -std=gnu11 -march=armv9-a -Wall -Wextra -Werror` 交叉编译，B089 使用真实 liburma 做 `-Wl,-z,defs` 严格链接。

**验证边界。** 未在 4C8G 开发机全量编译链接 DS 或启动双机，未实测设备权限、物理多口归因、GPU 可见性或 p99。v14 的收益需比较准入、稳定阶段、写回和回收全周期。单次提前复制是否划算取决于每个对象的重复访问、有效工作集、B 端内存和注册开销。若几乎不复用且 B 容量紧张，v13 或 packed 可能占优。
