# HiSparse R9 融合主线设计与证据

> 更新　p2r23 已验证 A 主动 READ 至 GPU 的单口硬件路径。R9 新增同上下文 non_pin 注册与有界窗口复用。[详细设计和验证范围](r9-bar1-read.md) · [封页验收后执行](r9-bar1-field.md)

[行缓存 p99 与 C++ 优化](r9-row-engine.md) · [CPU 配对数据](r9-row-cost.md) · [现场测试与优化](r9-pull-field.md)

[本机页与行缓存设计](r9-row-design.md) · [等容量回放](r9-row-history.md) · [现场 Agent 完整任务](r9-pull-field.md) · [B 端借读](r9-pull-shm.md) · [授权与退役](r9-pull-control.md) · [原生注册和提交](r9-pull-native.md) · [异步回填](r9-pull-cache.md) · [基线逐段分析](r9-decode-read.md)

## 需求分析与分支选择

让计算节点 A 在 HBM、本地内存都装不下全部历史 KV 时，仍能只为当前层补齐真正缺失的行。基准条件是相同模型布局、请求轨迹、热槽淘汰顺序、每步校验结果、设备资源和总内存预算。分别最小化首步准入、稳态每层阻塞时间、CPU 时间、总流量及长尾。将传输代价移入准入、后台或释放时，生命周期总成本仍需单列。

| 仓库 | 分支和对照点 | 职责及后续安排 |
|---|---|---|
| onload_tests | `compat/hisparse-abbfde3-b089` · `b528dd7` | 早期 URMA 池化与 staged 对照。沿用现场原工作树 |
| onload_tests | `codex/rh2d-onload` · `be94a74` → `codex/rh2d-multirail` · `6f9b2a3` | 早期直通及多口融合，保留历史验收和重放 |
| onload_tests | **`codex/hisparse-r9-compat`** · 原生规划、解包及 C4 对照 `7c45b1b` | staged + RH2D 长期研究入口。包含 SDK 桥、通用算子、A READ、B WRITE、缓存、原生 URMA 适配和测试。旧主工作目录可能仍在 multirail |
| onload_tests | `codex/hisparse-lab-staged` · `f6e23d6` → `codex/hisparse-lab-archive02` · `a06aa93` → `codex/hisparse-lab-pool-read` · `48e166b` | 另一位开发者维护的短期路线，保留独立实验。R9 与该线的合并基点为 `51c8583`。仅迁移经过分析的机制 |
| yuanrong-datasystem | `codex/hisparse-r9-compat-b089` · `5c50cdd14`，`codex/hisparse-r9-compat-mainline` · `b308c674a` | 两种配套 SDK、Worker、原生 packed、对象及只读 SHM 租约。选择其中一套配对构建 |
| vllm | `codex/hisparse-r9-compat` · `bc0c5ce6da` | 框架页表、缺行、私有写回及池关闭排空。设备地址授权由独立 provider 提供 |
| sglang | `codex/rh2d-multirail` · `381a7c1405` | 现有适配基线。此次没有迁移到新的 READ 准入和回收协议，不能据共享库用例宣称框架已验证 |

提交号记录审阅时的来源。[Lab 现场归档 02](https://github.com/bitianyuan123/onload_tests/blob/7d71439/docs/compat/lab-archive02.md) 的同机 owner、固定第二步、两对独立进程对照中，onload p50 从 966.10 降到 444.40 µs，p99 从 1092.54 降到 520.96 µs。结果包含多项优化，无法直接分配给单个机制。另见[Lab 池读取设计](https://github.com/bitianyuan123/onload_tests/blob/7d71439/docs/compat/lab-pool-read.md)。这两个记录不能证明跨机 GPU READ 或 R9 同幅提速。

## 实现思路与路径选择

原 R9 的 manifest 快照、驻留表、owner 提示、短句柄和有界读租约已能减少重复查询。packed 精准冷读仍可能经过 A Worker 和跨机取数。WRITE 路径即使 B 已命中全部对象，仍需 A 通知本批地址和缺行。此前的主动 READ 已有队列、单对象导出、原生提交和独立方向探针，缺少共享内存源池、稳定的多对象导入及在框架换入时使用它们的路径。本轮将这些路径接到同一 `PageTransfer`，保留所有原有默认值。当前主动 READ 是显式启用的实验路径。

```mermaid
flowchart LR
  M[HBM miss] --> T[PageTransfer]
  T --> H{A DRAM hit}
  H -->|yes| G[GPU gather]
  H -->|no| R{cold route}
  R -->|packed| D[A Worker / packed Get]
  D --> G
  R -->|READ staged| P[A pinned slab]
  P --> G
  R -->|WRITE required| W[B service / WRITE]
  R -->|READ required| U[A UDMA / READ]
  G --> V[HBM visible]
  W --> V
  U --> V
  W -.hot.-> Q[low priority READ]
  U -.hot.-> Q
  Q --> C[A DRAM cache]
  C --> H
```

| 路径 | 准入后每个冷批的控制 | 载荷和拷贝 | 适用场景 |
|---|---|---|---|
| 原生 staged packed | 可能仍有位置查询或 Worker 调用，按实际计数 | 按对象聚合多段，检查中间缓冲、pack 和 H2D | 有现成 SDK、无法长期固定 B 对象 |
| A READ staged | 已授权时本地算偏移，无 B 取数请求 | B 原 SHM → A 同一块 URMA 注册、CUDA 锁页的紧凑区 → HBM。无 A 整页 CPU 复制，仍有 PCIe 读 | A 主存能当 READ 目的，较多消费者共享一行 |
| B WRITE required | 冷批请求 B 执行 WRITE，保留短句柄与批量优化 | B → A HBM，实际是否重排和复制由 provider 记录 | 已有直通路径的首要对照 |
| A READ required | 同一代次的就绪授权只在 A 查询，设备完成仍需等待 | B 原 SHM → A 本地 GPU，A DRAM 不承接 payload | 单口 p2r23 已验证，框架热槽及消费流仍须单独验收 |
| 两种 required + 后台 READ | 冷批控制同各自前台。后台读命中本地授权，命中 A DRAM 时只换入所需行 | 额外整页 READ → 双注册槽，之后可重复使用 | 高复用、HBM 反复逐出且链路有空闲 |

初始目标“CPU 零拷贝”限定为 KV payload 不经软件另拷一份。身份描述符、SGE 和索引仍由 CPU 处理。GPU READ 避开 A 的 DRAM 写和再读，省去前台 H2D 提交，有机会降低时延。两条路线都可能受 PCIe 速度限制。散布目的、重复源、小 WR 固定开销、GPU 映射成本和消费屏障都可能抵消收益。比较时还要看本地 pinned 算子是否能以一次 UVA kernel 完成 gather。

## 实现设计

### 逻辑引用、物理租约和授权

```mermaid
sequenceDiagram
  participant F as Framework
  participant A as A reader
  participant B as B owner
  participant S as B SDK
  participant U as A UDMA
  F->>A: admit_prefix / prepare_reads
  A->>A: resolve_snapshot or committed ref
  A->>B: prepare(identities)
  B->>S: locations + acquire_scoped_reads
  S-->>B: lease + shm_region
  B-->>A: segments + tickets
  A->>A: install imports
  loop step / layer / true misses
    F->>A: refs + row pairs + destination
    A->>A: guard + layout + offsets
    A->>U: post READ list
    U-->>A: CQEs + visibility
    opt staged
      A->>A: gather_cached_batch + wait
    end
    A-->>F: ready
  end
  A->>A: drain bindings
  A->>B: retire(tickets)
  B->>S: release leases
  A->>A: unimport
  A->>B: close
```

| 上游输出 | 组件内处理 | 下游输入和完成条件 |
|---|---|---|
| page key、层、role、TP 与布局摘要 | `resolve_snapshot` 批量确认完整 manifest，重复前缀持有逻辑引用。私有写入从已提交结果得到引用 | `ObjectRef(key,size,digest,durable,op_id,chunk_bytes,chunk_digests)` 不包含地址。每个实际准入进程独立计数 |
| 可信的源身份与作用域 | `retain_read_cache` 合并共享页使用者，`prepare_reads` 用于私有对象。B 从本地授权索引获取 `(scope_token,ref,handle)` 后再次核对权限、版本、容量与本机放置 | `OwnerReadPool.prepare` 对同 SDK 会话分组。B 持只读租约，`shm_region()` 返回映射首址、长度、载荷偏移和保活对象 |
| 受保护的 B→A 增量描述符 | `segments[index,size,descriptor,binary]` 仅新增段，`bindings[ticket,index,offset,key,size,digest]` 按对象。A 校验连接代次、顺序、范围和身份后导入 | `ObjectRef → ReadSlice(region, offset, size, generation, index)`。ticket 对应单个对象，连接代次另计 |
| `p, j, layout, pairs` | `divmod(p, page_rows)` 查页与源行，按真实分段展开。目的热槽号 j 独立算块步长、偏移。`ReadWindow.spans` 加对象基址，禁止重叠目的 | `(local_segment_index, src_off, dst_off, n)`。staged 先按对象求区间并集，经 `RangeMap` 映射紧凑槽。GPU 直达保留各目的，允许重复源 |
| 已校验 spans 和同代目标 | `NativePullBinder` 借用设备映射或注册固定锁页 slab，`RegisteredReadSession.read` 本地检查代次、等消费屏障，按设备、WR、SGE 限额切分 | WR list、逐 WR CQE、实际字节及设备可见性。未确认时隔离，禁止把结果交给 attention |
| 新 token 行或封满的尾页 | `write_blocks` 完成后 commit。私有写回在安装 ref 前准备新授权，异步封页在提交任务中进行。私有未封尾行仍走已有短尾读取 | 页替换后才能使用新身份。旧页按引用归零退役，最后关闭源池。计时分开计算封页和首次准备 |

### 控制面与数据面的并发

已准备的读取默认不取控制请求锁。单连接串行化授权变更，网络等待期间已有页仍能读。安装新段要进入本地导入表临界区。退役时先在两条执行队列上排空相关绑定，再撤本地表，最后发退役通知。新增对象、跨请求首次授权、连接轮换和回收仍会发生控制交互。`demand_prepare=True` 会引入首用阻塞，只用于对照。每个连接前台有一个串行生产者，多口并行发生在一次提交内。高并发时测锁等待，再按独立连接或每 GPU 执行流划分生产者，不能让多个消费者争抢同一 CQ。

B 上持有的租约计入 SDK 窗口并保留周转空间。按源对象总字节、对象数、注册字节、段数分别设硬限。A 保存导入表及有界固定槽，单绑定至多 64 段，每轮最多 4096 条 span，默认缓存 4 个目标绑定。连接内已注册段持续到关闭，因此长时间 churn 可能先耗尽段数或注册预算。此时应排空后换代或预先缩小准入集合。当前不会自动驱逐活跃授权，也不保证对所有活跃长上下文实现无准入开销。跨代、跨租户、源地址迁移、共享段失去隔离时必须撤权并排空。禁止在仍可能有 DMA 时靠 TTL 释放对象。

共享段只供隔离 Worker 和同一信任域。单对象 ticket 退役不等于硬件对子区间撤权。完整性采用 volatile + standard + exact，前台稀疏读取依靠可信不可变源、注册权限、范围、版本和逐 WR 长度校验。没有对每次小读重新计算全页 SHA。后台完整页在可见前校验。需要严格全页校验的部署沿用原路径。GPU READ 和 staged CUDA gather 暂需 eager 模式。

### 聚合与冷热调度

READ 的一个 WR 在当前实现取连续远端源，送往多个本地 SGE。远端空洞保留多个 WR，可把同口多个 WR 用链表一起 post。轮询一次可取多条 CQE，当前逐 WR 核对 id、状态和长度。不能把 post 次数直接当门铃或 CQE 数。按请求散列或轮转小批，大批优先保持完整 WR 并按字节均衡。每口分开记录完成字节。详见[聚合约束](r9-urma-aggregation.md)。

一页 C4 示例为 64 行 × 576 B value，加 64 行 × 8 B scale 及 64 B padding，共 37,440 B。读取第 i 行只取 `[576i,576i+576)` 与 `[36864+8i,36864+8i+8)`。后台补一页约等于 64.1 次单行 READ，若此后只少读 64 个这样的行，按字节仍未回本。应按将来实际减少的冷字节和节约的固定时延决策，不把 admission_hits=2 视作回本保证。

开启 `row_cache` 时，[行缓存](r9-row-design.md)在同一对象内分开处理命中行与冷行。staged 按冷行填充，RH2D 仅为符合重复条件的行另做 READ。以下说明原有 `host_cache` 整页模式。两者互斥。

A 本机命中优先，冷页仍在同一步走选定直通路径。跨前台轮次的重复访问才有资格后台回填。默认按缓存容量限制复用距离。待填队列和令牌桶限制排队与吞吐，前台活跃时停止新后台投递，已发的一页不能被抢占。分离 Jetty 和 CQ，前台不等待后台同页。多进程仍需按端口总预算分摊，当前没有跨进程全局仲裁和硬件 QoS 保证。[策略、参数和反例](r9-pull-cache.md)。

## 详细设计和验证入口

| 维护位置 | 主要职责和边界 |
|---|---|
| [框架桥](../../hisparse_onload/bridge.py) · [准入](../../hisparse_onload/session.py) · [异步封页](../../hisparse_onload/async_seal.py) | 新增 `read_transport`，未配置继续使用原 provider。公开绑定计数、私有写回、替换和释放 |
| [双端控制](../../hisparse_onload/pull_control.py) · [源池](../../hisparse_onload/read_segments.py) | 授权、只读 SHM、增量注册、窗口和回收。现场提供有鉴权的交换通道和可信 B 端授权表 |
| [READ 换入](../../hisparse_onload/pull_transport.py) · [目标绑定](../../hisparse_onload/pull_native.py) · [原生适配](../../hisparse_onload/urma_read_segments.py) | 按目标和导入段复用绑定。实际 GPU slice、消费流可见性和连接失效通知由现场实现 |
| [后台调度](../../hisparse_onload/background_read.py) · [主存池](../../hisparse_onload/host_cache.py) | 有界热度跟踪、令牌桶、回填、消费和取消。默认关闭 |
| [无缓存、页池及行池对照](../../onload_tests/r9_pull_compare.py) · [CPU 回放](../../onload_tests/r9_pull_loopback.py) | 轨迹、保护区、首次与稳态、分路径字节和回收，禁止从软件计数推断物理 DMA |

[128 步 C4 软件回放](r9-pull-loopback.jsonl) 每步四个对象各取一行。三条路径逐步检查 value、scale 和未触及区域，得到同一输出摘要。每组单次准备、单次导入，稳态无新增控制请求或 B SDK Get。纯 staged 与 GPU 模拟各 299,008 B，1,024 个 WR、256 次 post、1,024 个 CQE。混合组在第二步后特意等回填完成，之后 504 次命中，前台 4,672 B 加回填 149,760 B 共 154,432 B。它是有利于复用的确定性例子。相反，只有 16 步且只用一个热页时，主动回填会把 9,344 B 增至 38,608 B。现场计时必须移除人为等待。

[真实 B089 本机 Worker 检查](r9-pull-shm.md) 验证了 SDK 只读借用和回收，四个映射的模拟注册范围从 688,308,224 B 收窄到 262,144 B。没有物理锁页和网络性能结论。[CPU 提交微基准](r9-read-submit.jsonl) 使用 C 软件设备，32 WR × 2 SGE 的每次提交线程时间中位数从 89.852 降至 56.826 µs，不能外推端到端收益。双机、双口、GPU 实际消费、并发下 p99、真实模型性能均需现场复验。

### 本轮开发机复验

`onload_tests` 的代码提交为 `e39ec3ab0568bcdac19953fb7a804ac36b278964`。单 CPU 依次使用共享、B089、主线三种 Python SDK 回归，每套 1,074 通过、19 跳过，另有 812 个子测试通过。跳过项包括 CUDA 设备、CUDA Graph 和需要外部服务的 Mooncake。vLLM 的 HiSparse 单元和前缀回归在两版 SDK 各 434 通过、2 个已知预期失败，另有 11 个子测试通过。两版 DataSystem 各 139 项 SDK 与区间单元测试通过。B089 已做真实 Worker 检查，新版原生整套重新链接和运行仍需现场完成。

核心反例包括在 prepare 或 retire 回复挂起时，已授权源仍能读取。对同一行双目的，staged 读取 584 B 后散布两次，GPU 模拟直读 1,168 B。重叠目标、过期授权、重复控制消息和错误 CQE 均不能成功返回。测试见[换入集成](../../onload_tests/test_pull_transport.py)、[控制协议](../../onload_tests/test_pull_control.py)、[物理目标绑定](../../onload_tests/test_pull_native.py)和[后台回填](../../onload_tests/test_background_read.py)。
