# R9 v11　逐步写入、原生 READ 和框架设备页表

[现场数据与计量边界](r9-v10-return.md) · [现场任务](r9-v11-field.md) · [CPU 逐组记录](r9-v11-cpu.jsonl) · [原有 READ、行缓存和多口方案](r9-read-fusion.md) · [页块和布局图册](../hisparse-r8-layout-atlas.html)

## 需求与决策

对长上下文、多请求 decode，A 的 DRAM 不足以持有全部活跃 KV。目标是在给定 HBM、主存、注册和 CPU 预算内，提高含写回、授权和排空的吞吐，并保持同一请求的可见性与批 p99。B 保存不可变历史和已提交增量。A 可以只保留有界槽位及句柄。本地 SHM 映射是数据已经在 A 的专项对照，不能把全量历史拉回 A 来证明池化有效。

v10 归档 152 行均为探索数据。每轮 40 请求 × 128 步 × 4 层，batch 4。跨请求 READ、设备队列与原生提交一起开启后，pull-host 层 onload p99 从 3.22 降到 1.23 ms，pull-gpu 从 2.01 降到 1.23 ms。两路有效载荷均为 26,962,944 B，前台按需授权次数为 0。GPU 路径批 p99 却从 60.64 升至 69.16 ms。第 5 轮批 p99 达 111.19 ms，层 onload 仍是 1.22 ms。需保留异常轮，用慢批跨线程时间线检验归因。

| 每轮，先 host 后 GPU | 当前证据 | 工程处理 |
|---|---|---|
| 进入请求 | 历史发布 41.63 / 42.28 s | 完整历史可采用内容绑定，按窗口和 256 键上限分组 |
| 每步 ACK | 前台等待 59.07 / 60.38 s，占活跃 decode 89.28% / 89.55% | 优先去 intent、合并固定 owner 写入、重叠早层与后层，保留独立回执 |
| 后台 | commit 51.52 / 52.70 s，prepare 7.35 / 7.44 s | 上述等待已包含大部分后台工作。按组、键、RPC、读回确认、授权拆开计量 |
| 缺行 | 回放上传、构造、生产与消费合计约 0.67 s | 真实 Indexer 直接供给。局部设备路径去掉导出。远端测事件、流有序信号、原生执行线程 |
| 混合命中 | 另一短跑 80.1% / 73.0% 行命中，完全命中 32 / 20 个批，共 1,024 批 | 保留 bypass。混合批仍有固定提交与小消息成本，GPU 回填另耗 357,120 B |
| 系统 | 异步减引用有 cycles 样本，原 BPF 只看主 TID，SPE 有采样器干扰 | DS 释放按版本合批，加队列与 RPC 计数，按 TID 和上下文切换跟踪，因果仍待验证 |

**实施顺序**先复现相同语义写入，测变更协议后的端到端上限。随后固定写协议，独立测读与框架。已有 GPU 队列的全部四段即使归零，在 v10 活跃 decode 中也仅约 1%。真实模型有不同的计算重叠和 miss 分布。该比例仅约束当前回放。

## 实现思路与边界

```mermaid
flowchart LR
  I[Indexer / top-k] --> R[Residency]
  R -->|hit| AT[Attention]
  R -->|local DS| T[Device table]
  T --> G[UVA gather]
  R -->|remote| Q[Miss records]
  Q --> L[Scope + leases]
  L --> N[READ WR / CQ]
  N -->|host| H[Registered slab]
  H --> G
  N -->|GPU| V[Visibility]
  V --> AT
  G --> AT
  AT --> D[New KV]
  D --> W[StepWriter]
  W --> S[DS owner]
  S --> P[Prepare grant]
  P --> J[Journal ACK]
  J --> L
```

图中列出可选组件的关系。真实框架使用自己的 mirror 和页替换，合成持续 decode 使用 StepWriter。两者通过同一个 SDK 和读取接口协作。原生 staged Get、packed、B WRITE、A READ→A DRAM、A READ→A HBM 仍然是五条独立远端路径。`required` 只约束禁止回退中转，实际发起方向必须由 provider、注册、WR opcode 和完成证据确认。只有显式注册的 A READ 会使用新增 READ 线程。

| 场景 | 数据与控制 | Graph 边界 |
|---|---|---|
| vLLM 本地 DS | 调度层保留逻辑块、Page.users、CoW、released_sources。worker 增量安装 CUDA 别名和有效位 | 非默认 copy stream 上的固定指针 gather 子图。形状、步长或地址不符走 eager。录图外装表、写回、回收 |
| SGLang 本地 DS | DSA 的驻留算子产生缺行，按请求槽、层、逻辑页查 GPU 表。完整页持有租约，部分页暂存 HBM | 支持专用本地映射的 decode 图。捕获屏蔽 dummy，重放以 raw_bs 为准。请求生命周期仍在图外 |
| 两框架远端 | 使用已有缺行输出，按请求和来源绑定票据，eager 读回。A READ 需要另行配置已授权的 provider | 仍有一次设备就绪依赖、Python 作用域管理及可见性确认。不能捕获网络、Python 或动态租约 |
| 持续回放 | CPU 产生可复现轨迹，设备判定命中。可选 READ 合批、行槽、设备写目标、逐步增量 | 只量化相应组件。没有经过框架的完整模型和网络服务调度 |

Lab 的常驻线程使用专用 C4 计划与固定邮箱。R9 借鉴固定存储、按缺行输出和线程复用，保留跨请求、跨段、变长行、双平面、撤销与多口约束。对远端真正由 GPU 决定的 miss，CPU 必须在记录可读后才能发出精确 WR。无事件通知可以消除 CUDA Event API 和部分 GIL 交接，不能消除依赖。进一步做长驻 GPU 等待远端完成，要有可撤销的设备授权、可靠完成写入、GPU 可见性协议和失败退出保障。本轮没有用自旋 kernel 阻塞整个 GPU。

## 实现设计与接口

### 真实 Indexer 到传输的字段关系

| 调用与输入 | 处理 | 输出与下一使用者 |
|---|---|---|
| vLLM `HostPlanExporter.decode(MissRows, requests, states)` | resolver 已判定驻留，按 `counts[b]` 取前缀，真实标识来自 `states[requests[b]]` 或请求索引 | `(state, source_row, hot_slot)` 传给既有外部数据源。同组 follower 共享计划 |
| SGLang `RecordMissPlan` 产生源、目的、数量和请求槽 | 按 `req_pool_indices[b]` 选择活动请求。保留 req_to_token、req_to_host_pool 与 req_to_device_buffer 的各自语义 | 远端 `(slot, logical_row, physical_dst)`。本地直接消费 GPU 张量 |
| `IndexerQueue(device,max_batch,width).submit(src,dst,counts,slots=...,states=...)` | 源 int32/64、目的 int32 形状 [B,K]，允许行尾 padding。counts 是连续 int32[B]。一请求一 CTA，只发布有效前缀 | 固定 pitch，每请求一个 int64×2 头，后接 n 个 int64×2 记录。有效传输 16×(B+Σn) B，预留容量另外算 |
| `take(grouped=False)`、`export` 和 `pairs` | 事件或序号就绪后由 `index_rows` 校验并解包。CPU 参考实现同语义，空请求不解引用无效槽 | 三元组列表，或每请求二元组列表。保留负目标哨兵由调用方屏蔽，错误计数、状态索引越界、重入、线程变化拒绝 |
| 回放 `MissQueue.produce(..., group=(page_rows,limits))` | 按 HBM 槽去重，冲突报错。C++ `split_batch` 一次校验 B 个头并按每请求的历史上限拆分 | 8×(B+Σn) B 的 int32 格式，返回 `(n,pages,journal)`。验证与计时走同一分组实现，验证额外比对独立 oracle |
| `PageTransfer` / `PullTransport` | 查本地来源表，按已授权段的偏移拼装 WR。连续源和可用目的 SGE 合成 WR，多 WR 组链 | host 先落双注册 slab 再 CUDA scatter，GPU 路径直接写授权目标。CQE 确认后还要完成 provider 可见性检查 |
| `MappedHistoryPool.bind_addresses(store,refs)` | 对本地不可变页取得租约，验证 SHM 范围、对齐及预算，复用已注册区间 | `binding.addresses[i]` 按输入顺序提供 CUDA 别名。最后一个设备读完成后才可 close |

```mermaid
sequenceDiagram
  participant G as GPU
  participant A as A control
  participant I as Native issuer
  participant B as B owner
  A->>B: prepare(scope, op_id, ref)
  B-->>A: generation, tickets, segments
  loop decode step / layer
    G->>G: index + resolve residency
    alt local mapping
      G->>G: lookup + gather
    else remote misses
      G-->>A: count, rows, ready
      A->>I: authorized ranges, deadline, generation
      I->>B: READ chains
      B-->>I: DMA / CQE
      I-->>A: accepted, completed, status
      A->>G: visible + ready
    end
    G->>G: attention
  end
```

### 寻址和引用

```text
vLLM   s → divmod(s,P) → block, off → table[block] → (alias, valid masks)
       src = alias + off × row_bytes        valid = bit(off)
       d → divmod(d,H) → hot block, row → dst = hot_base + block × stride0 + row × row_bytes
SGLang b → req_pool_indices[b] → slot → tables[layer,slot] → active page array
       p < lengths[slot] → page, off → SHM alias or HBM tail → source address
remote p → page/off or committed delta → ObjectRef → grant + segment + byte ranges
       layout.segments → WR list + SGE → registered destination → completion
```

P 表示源页行数，H 表示热区块行数。vLLM 块 0 保留，逻辑克隆共享 Page，最后一个用户退出才放入 FIFO 退役列。同批共享 last-use event，设备用户未排空时不撤销映射。跨层预算不足时排空待退役项，重试一次。设备目标按 generation 和源行检测异源冲突，跨图重放更新 generation。SGLang 先检查行、槽、唯一目标和有效长度，出错屏蔽索引并异步断言。故障批结果作废，若 CUDA 上下文异常则重建 worker。

SGLang 每活跃请求每层最多额外一页 HBM 尾部。退役时事件和旧表、尾部、租约及请求状态一起排队，设备顺序由流交接保证。平时 query，队列满时等待最旧一项，预算紧张才排空后重试。注销和 SDK close 仍在调度线程执行。分别记 payload、页对齐注册、设备页表、尾部、在途版本和 SDK 写窗口。不得以 payload 代替实际常驻上限。

### 原生通知和 READ 发起

`HISPARSE_MISS_SIGNAL=0` 默认用事件。非零为 1 至 65,536 次轮询预算。CUDA 在同流以 `cuStreamWriteValue32_v2(...,flags=0)` 将新序号写到独立 256 B pinned 区。完成字通过 CUDA 别名获取，序号从 1 开始，单槽只允许一次在途。C++ 对齐的 acquire 读取，ARM64 用 yield，x86 用 pause，预算耗尽后短睡，2 秒超时进入失败处理。支持性由现场驱动、映射和实测决定，平台拒绝时记录并切回独立事件对照。信号不证明目标 HBM 数据已可见。失败保留未排空引用，禁止复用未知状态的槽。

`HISPARSE_READ_ISSUER=native` 调用 C++ `issue`。最后一串全部被接收且未超时，保持 GIL 释放直接完成首次 CQ 扫描。空轮询后进入 provider 等待。部分接受排空已接收前缀，重复、异轨、异常长度和完成不明均不得发布。当前每 WR 校验，未从 WR 数推导实际硬件门铃数。

`HISPARSE_READ_THREAD=1` 为每个提交线程复用一个 C++ 工作线程 `hso-read`，单邮箱，空闲用条件变量。调用者释放 GIL 等本次返回，保留所有注册与输入。工作线程带入调用方 ContextVar，逐链检查存活，调用 provider 等待或异常处理时仍可进入 Python。使用主解释器，禁止跨 fork 继承。可见性确认回到调用线程，避免 CUDA 上下文迁移。此模式没有自动并行下一层，短批额外唤醒可能更慢。默认保留内联路径。

### 写入和回收

```mermaid
sequenceDiagram
  participant L as Decode
  participant W as StepWriter
  participant S as DS
  participant B as Owner
  L->>W: layers [0,g), new rows
  W->>S: frozen payloads + NX
  L->>W: layers [g,2g), new rows
  W->>S: independent NX
  S-->>W: ordered refs / reconcile uncertain
  W->>B: prepare_scoped(refs)
  B-->>W: tickets
  W-->>L: append journal + ACK(t)
  L->>L: allow step t+1
```

1. 历史在准入装配一次。`HISPARSE_HISTORY_BOUND=1` 限定新建、单写者、非持久、固定 owner、私有 D1、标准完整性和页对齐。按 SDK 窗口和每批最多 256 个对象切分。冻结 payload 到响应结束。共享前缀仍按原 manifest 发布，私有绑定不改变共享页规则。
2. `begin_bound_write` 把 scope、逻辑身份、长度及摘要绑定到 op_id。`commit_sealed_batch` 写数据并确认内容与放置。B 可通过 `bound_ref` 推导预期对象，省去 intent 的写、确认与目录读取。保留权限检查、数据摘要、owner 证明及真实租约。传输身份不能单独作为授权。
3. `SEAL_MULTI_PUBLISH=1` 允许在 step 模式使用固定 owner 的 `SetImmutableGroup`，后端走多键发布。`SetImmutableBatch` 是另一接口。组内各键有独立结果，未知回执逐键 `query_commits`，缺一项整步不可见，未完成租约终止。禁止把一次 SDK 调用计作一次物理 RPC。
4. 每层取新增设备行。按层组装入有界双缓冲，拷贝流等待 producer，D2H 完成后提交。`DELTA_WORKERS>1` 必须延迟到步末统一授权，线程数不超过 ring 深度，禁止嵌套 NX 池。不同组可乱序完成，按序收回，全部成功再更新 journal。取消会排空后续在途任务，无法确认时隔离。
5. DS 客户端 `DATASYSTEM_ASYNC_RELEASE_BATCH=0` 沿用原路径。1 为单项观测，2 至 64 只合并还没开始执行、同 worker 版本且同类型的待释放项，不加等待定时器。仅首次协商出的固定 RPC 路径可用，SHM 队列及不适用连接走原流程。先判换代，再逐项减本地引用，发送前复查连接和版本。发送结果不明时禁止整批重试。线程池提交报错也只执行一次，退出排空并打印 `async_release_summary`。需重编客户端并实测重连、退出、部分失败和保留引用，不能凭 perf 符号认定是现场瓶颈。

## 本地验证与现场取舍

两版 SDK 各通过共享测试 1,320 项、1,045 个子测试，跳过 27 项。vLLM 各 440 通过、11 个子测试、2 个既有预期失败和 1 个 CUDA 跳过。SGLang 各 53 通过、6 个子测试和 1 个 CUDA 跳过。两版 DS 各 7 个 C++ 单测，ARM64 Neoverse N2 + USE_URMA 单翻译单元语法检查通过。CUDA 12.8 和 13 工具链离线编译共享 SM89 库，12.8 采用本地 glibc 声明兼容头。vLLM 4 种行宽和 SGLang 12 组 Triton 组合离线编译。未做完整 DS 链接部署、真实 GPU/UB、模型推理或线上性能验收。

在已选择 SDK、构建本机原生扩展和配置 UMDK 头后运行下列命令。记录文件含 SDK 摘要、轨迹和对照组。

```bash
python3 -B -m onload_tests.r9_write_loopback
python3 -B -m onload_tests.r9_native_issue_probe
python3 -B -m pytest -q onload_tests/test_{bound_history,indexer_queue,step_delta,native_read_issuer,r9_pair_trials}.py
```

两版、两条 A READ 目标均用 4 请求 × 128 步 × 4 层、batch 2、split-kv。每组验证 2,048 行及 attention 输出、1,024 个原生分组批，零残留对象。软件夹具在组内逐键模拟 NX，仅验证逻辑操作和失败语义。

| 写策略 | decode intent set | data set | 其中 group | 写后授权 | B 读记录，含历史 |
|---|---:|---:|---:|---:|---:|
| group | 1024 | 1024 | 0 | 256 | 260 |
| both-bound | 0 | 1024 | 0 | 256 | 0 |
| both-batch | 0 | 256 | 256 | 256 | 0 |
| both-concurrent | 0 | 512 | 512 | 256 | 0 |

两个并发层组多一次提交，可能通过早层重叠获益。先测整步最少提交，只有端到端时间线支持时再保留分组。C 队列模拟单路 16 个 64 B WR 的中位 wall 为 Python 66.55 µs、内联 C++ 9.91 µs、独立线程 35.80 µs。双路相同工作为 85.06、10.80、32.74 µs。没有真实硬件等待。独立线程和流信号均为可撤销实验，正式策略以含退出吞吐、CPU/token、p99 和实际内存为准。
