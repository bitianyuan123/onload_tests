# R9 v12　请求私有 KV 的预授权追加与异步封存

[现场复核](r9-v11-return.md) · [双版 SDK 约束](r9-append-sdk.md) · [URMA 接口及 ABI](r9-append-urma.md) · [现场任务](r9-v12-field.md)

## 1　需求与判断

v11 上 A 主动读的两条路径，诊断轮写回等待为 46.33 和 47.48 ms/批，分别占稳态批时间 82.85% 和 82.56%。其中后台 intent 和 data 两项约 30.84 和 31.65 ms/批。89% 属于 v10。若仅消去这两项且它们完全落在关键路径上，按原 wall 计算上限约 2.23× 和 2.22×。假设整个等待都能消去，算术上限约 5.83× 和 5.73×。两组数均忽略新开销、重叠和瓶颈转移，不是预测或实测收益。完整生命周期还包括准入和释放。v11 决选的 45.15 与 44.97 tok/s 来自另一组实验。

### 原实现为何逐步等待

1. [StepWriter](../../hisparse_onload/step_delta.py) 为本步每层组、每请求和每个分片创建不可变对象。普通 D1 路径写意向、数据并核对回执。内容绑定模式可去掉独立意向。合批只减少交互次数。
2. 新对象没有沿用旧页的读授权。commit 后需要 B 固定映射、分发新的 READ 范围。即使连接、历史授权和 owner 信息均已驻留，本步的新对象仍需处理。末层收齐本批回执和授权后才推进各请求水位。不能从这里推出每步重做历史 resolve。
3. 该约束来自回放所选的对象协议。通常因果 decode 要求下一次选择能读到已接受的 K/V。当前步参加 attention 的本行还可由框架保留在设备热区。无需让每个 token 都成为可跨请求发现的对象。若服务承诺逐 token 容灾、外部消费者可见、跨进程无损迁移，仍需对应的复制、持久化或交接确认。

### 工作负载与边界

| 场景 | 合同与选择 |
|---|---|
| 复用的 prefill、公共前缀、共享 CoW 基页 | 继续使用不可变 ObjectRef、manifest 与原授权。共享页完成后才可见 |
| 单请求、单写者、继续在同一实例 decode | append-private。每步写 B，A 保存可读长度，结束回收。无新增 DS 对象，无崩溃恢复 |
| 希望 B 分段封存并衡量后端开销 | append-owner。另建 B 本地 D1 scope，异步封存连续已写区间，末尾不足一段也要确认。退出即回收，未发布 manifest，不提供续接或容灾 |
| 逐步提交、强制每步可交接 | group / bound / both-batch 等原路径作强约束对照。提交 D1 仍不等于公共持久化 |
| 共享历史不满页、投机解码、beam 分叉、跨 rank | 本轮矩阵用页对齐历史。实际接入时冻结共享历史，只追加 accepted 行。各分支各自租约，拒绝重写可见行。跨 rank 必须汇合所有分片再向调度器报告成功 |

实现位于共享库和连续 decode 回放。两个框架的真实调度与索引专项独立验收，本轮没有把模型执行器的写回默认切到追加协议。真实模型的每层 K/V 产生时刻、同一步本行位置和投机接受长度须由适配器提供。回放用合成张量、稀疏选择和 attention 校验，不能外推模型 TTFT/TPOT。

## 2　实现思路与架构

把请求身份、可写容量和物理地址的授权放在准入。把可读长度留在 A，完成 WRITE 后只在本地推进。把对象创建挪到 B 已经拥有字节之后。请求全程持有独占窗口。B 不参与每次缺行寻址。

```mermaid
flowchart LR
  subgraph A[推理主机 A]
    I[Indexer] --> M[miss]
    M --> J[Joined READ]
    J --> H[GPU 热槽]
    J --> S[pinned slab] -->|scatter| H
    H --> K[本步各层 KV]
    K -->|D2H| P[pinned 源]
    W[可读步数] --> J
  end
  subgraph B[远端主机 B]
    D[历史对象]
    V[独占追加槽]
    V -->|异步 seal| F[私有 D1 对象]
  end
  D -->|READ| J
  V -->|READ| J
  P -->|WRITE| V
  V -. CQ 与可见性 .-> W
```

A 主动 WRITE 是新增 KV 的写回方向。pull-host 与 pull-gpu 区分随后在 A 发起的 READ 的目的地。此前 required 的 B WRITE 是 B 向 A 的回填路径，方向和语义不同。单次追加只传有效字节，不执行历史页读改写。A 仍有 GPU 行打包和 D2H，B 封存仍可能经过 DS 复制与校验。不能称整个链路零拷贝。

### 地址与容量

令 R 为一层一个 token 的有效字节，L 为层数，T 为准入允许的最大新增步数，P 为主机系统页大小，C 为同时活跃请求上限。对本次四维布局，行按 K 后 V 的逻辑顺序连续存放。历史保持原来的 linear、padded、split-kv、plane-major 或 head-major。两种表示只在目标 hot slot 汇合。

```text
p < context   -> page,off = divmod(p,page_rows) -> ObjectRef -> 已授权历史段
p >= context  -> t = p - context                -> 0 <= t < committed
stride        = L * R
B.src_offset  = t * stride + layer * R + part * (R / parts)
A.dst_offset  = slot * R + part * (R / parts)   # 目标层内
A.write       = (src_offset=0, dst_offset=t*stride, bytes=stride)
B[step 0]     [layer 0 K,V] ... [layer L-1 K,V]
B[step 1]     [layer 0 K,V] ... [layer L-1 K,V]
B[unused]     [committed * stride, T * stride)  # 拒绝读取
B[padding]    [T * stride, ceil(T*stride/P)*P)  # 禁止传输
```

每请求 A 保留一份 stride 的 pinned 源和一份设备 scratch。总体由 HISPARSE_DELTA_BYTES 限制 pinned 部分。B 物理槽至少为 ceil(T×stride/P)×P，每个不同设备上下文分别注册只读、读写两次。plan.append_capacity 给出有效字节下界，实际按 B 的系统页和容器 slot 大小核算。read_capacity 仅计算历史。B 的 owner 模式需要为已封存副本另计至多 C×T×stride 的有效数据、DS 对齐、索引及临时窗口。它当前保留原窗口至请求结束，省去重新授权，代价是封存区间两份共存。

例如 L=40，R=512 B，T=128，单请求源为 20 KiB，B 增量为 2.5 MiB。T=32768 时增至 640 MiB。长历史本身的 10 GiB 级容量仍在远端。准入按可用预算限制 T，超限在写前拒绝。未实现无限增长和自动换槽。若平均提前结束率很高，先测已用/预留和阻塞分位，再考虑后台提前申请下一段和按段撤销。静态预留对长尾输出可能降低并发。

## 3　实现设计与 API

| 调用方 → 模块 | 输入 | 处理 | 输出与下一使用方 |
|---|---|---|---|
| GrowingHistory.admit → AppendWriter.journal | 新建 D1 writer、步数、布局 | 验证专属 pull、环境、固定内存预算，分配源 | AppendRange，关联 A 的源 scope |
| AppendProvider.reserve → AppendOwner | scope、session、nonce、size=T×stride、mode | 现场认证，B 校验 ACL，arena.reserve，B 独占登记 | ticket 含 generation、logical_bytes、capacity、rails、两个描述符，nonce 对应请求 |
| AppendProvider.bind → Binding | ticket、A 源、独占 WRITE 队列、READ importer | 只在准入导入，按目标与流复用读绑定 | writer.write、view、binder。连接代次和窗口代次独立 |
| AppendWriter.append | layer、[(journal,step,src)] | 验证层序、请求集合、连续步和实际行宽，打包至按层偏移，末层一次事件等整批 D2H | 各请求 pinned 源可复用至本轮 WRITE 完成 |
| AppendRange.write → URMA | (0,t×stride,stride)、generation | 建 WR，提交、收齐、确认远端可见，复查授权 | WriteResult 写入量、WR、SGE、post、CQE、各 rail 与计时 |
| publish → items → gather_scoped | 全批成功、t、layer、dst、slot | 本地推进 committed。按逻辑行生成 RowLayout、分片和目标范围 | 已授权的可见前缀，历史与新增范围共用目标检查和 scatter |
| AppendRange.read → Binding.read | (region=0,src,dst,n)、kind、stream | 每次检查 scope、代次、上界、完成数、字节与消费栅栏 | pull-host 或 pull-gpu 数据，随后允许 attention |
| 后台 seal → B lease.seal | offset、size、generation | 对冻结范围做 CPU 可见性确认，绑定不可变对象，核实结果 | sealed、digest、commit_ns，A 对账，B 私有账本保留 ObjectRef |
| retire → release | length、verify、abort | 收尾、停读写、注销、校验、B 批量回收 D1、清槽 | 成功后才可复用。未确认完成的源、目标、租约留在隔离状态 |

上表 publish 是本地方法，未调用 DS 的公共前缀 publish。SDK 两版的租约与提交接口、部分失败、版本约束见[SDK 说明](r9-append-sdk.md)。硬件 ABI、驱动约束和 callback 见[URMA 说明](r9-append-urma.md)。

```mermaid
sequenceDiagram
    participant A as A 调度器
    participant G as A GPU
    participant Q as A WRITE 队列
    participant B as B 注册槽
    participant S as B DS
    A->>B: reserve(scope, size, mode)
    B-->>A: grant(generation, READ, WRITE)
    loop t = 0 .. T-1
        loop layer = 0 .. L-1
            G->>A: miss rows
            A->>B: READ(history or t' < committed)
            B-->>G: staged scatter / GPU
            G->>G: attention + pack(layer)
        end
        G-->>A: D2H event
        A->>Q: post(0, t*stride, stride)
        Q->>B: WRITE
        Q-->>A: CQE + visible
        A->>A: all requests OK → committed = t+1
        opt owner and chunk ready
            A-)B: seal(offset, size)
            B->>S: commit_append_batch
            S-->>B: ObjectRef
            B-->>A: sealed, digest
        end
    end
    A->>A: tail + drain + unimport
    A->>B: release(length)
    B->>S: close(batch_size=64)
    B-->>A: released
```

## 4　详细设计与故障边界

- **前台控制**。单一调度线程拥有一个 AppendWriter。一次 batch 的请求和层序固定，末层前不发布。任一请求已发成功但同批另一请求失败，整个批次失败，拒绝继续读取。可读水位不依赖封存进度。推理服务可以此为依据释放本步源，但不能以它承诺故障接管。
- **数据提交**。每个请求每步一次连续 WRITE 调用。下层按大小和策略分片，单 WR 可选 C 端 post 加有界 poll，未见完成转回常规等待，禁止重投。多 WR 使用链提交，SGE 仅用于满足连续目的地的源片段。各请求独占目的地，默认串行。可选 2/4/8 个常驻发起线程并行等待不同请求。全部发起者排空才推进水位。实际每请求可能有多个 WR，严禁用调用次数代替 WR 数。
- **可见性**。显式检查 WRITE 完成和远端 READ 可见性。B CPU 在摘要或封存前调用 acquire_visible。缓存一致主机的 acquire 屏障不能替代设备或平台要求的同步。A 消费 GPU 映射还需流序和可见性。未取得平台保证时停用组合。只读票据限制硬件地址范围，动态长度依赖受信单写者和 A 端 gate。
- **后台工作**。每个有封存任务的请求一个按需启动的串行执行器。HISPARSE_APPEND_DEPTH 限制在途任务，不为排队再复制一份页。队列满时等待最旧回执，重叠后续步的 GPU 和其他请求。chunk 单位是连续步，和模型的逻辑页大小独立。当前 B 每次 seal 只提交一个对象，SDK 同时支持最多 256 个被冻住的范围。已确认的最近一次相同范围可重放。未收到合法回复的请求终止，不能把任意超时认作失败可重投。
- **生存期**。先停发、等待所有后台任务和设备访问，A 依次释放读绑定、只读导入、WRITE 组，B 注销两种授权，回收私有对象再释放窗口。断连时 B 调用 disconnect(fenced=False) 隔离，只有外部证实旧队列已撤销并排空才允许 fenced=True。销毁失败或未知 DMA 不得仅靠世代号重用。控制 RPC 应设置超时并保证会话防重放。
- **真实系统的限制**。私有槽与 DS Worker SHM 隔离。新增 READ 只对同一个已授权推理实例有效。现有逐步提交路径仍可单独运行。禁止在中途悄悄回退。append 与行缓存、延迟关闭、历史绑定、逐层组并发提交暂不混用。当前原生提交和轮询覆盖单 WR 短路径，调度、授权发放、封页队列和部分规划仍有 Python。跨请求 READ 共用目标计划，新增区按各自授权分别发起。
- **CPU 与 Arm**。正式测量先固定 NUMA、分离 CQ 与 DS 工作线程，避免多个 poller 操作同一个 JFC。用空轮询次数、切换、唤醒及每 token CPU 成本确定短自旋上限。无证据时不强制绑核或提高实时优先级。先用串行基准，线程并发与单 WR 原生路径各自对照，再组合。若高并发线程栈、调度或 GIL 饱和，优先改成少量共享队列并保留同一请求的提交顺序。

## 5　复验入口

```bash
python3 -B -m onload_tests.r9_append_loopback --steps 128 --chunk 33
python3 -B -m pytest -q onload_tests/test_{append_decode,append_policy,append_urma,r9_append_profile,r9_pair_trials,r9_v11_evidence}.py
python3 -B -m onload_tests.r9_append_profile --result "$trial/r1-pull-gpu.json" --trace "$trial/r1-pull-gpu.jsonl"
```

每请求控制调用数的期望值为 private 的 2 次，owner 的 2 + ceil(T/chunk)。provider 对内部 exchange 计数，外部回调用 step_rpc_count 汇报额外同步 RPC 的单调累计值。缺失独立计数标为 unaudited_append_provider。热路径证据需同时核对 A/B 进程、逻辑控制通道和实际收发，不能单靠字段为零。对照全生命周期必须包含 reserve、首次绑定、尾封和注销。墙钟、线程服务总和及异步任务的计量关系见现场任务书。

## 6　开发机验证记录

| 版本或试验 | 已验证范围 |
|---|---|
| B089 59ad3d39e、较新线 902acd810 | 各运行共享测试 1,361 项通过、27 项跳过、1,102 个子用例通过。两次均有 vLLM 源码树缺生成的版本文件警告。SDK 独立测试分别 149 / 148 项通过，另各 65 个子用例 |
| vLLM 1e6d8931b3 | 适配旧版 split_module 单输出分区，两组回归合计 28 通过、5 项 CUDA 跳过。SGLang 保持 ae2a15c985，现场缺完整失败栈 |
| Armv9 | 两套 UMDK 头文件下交叉编译 urma_writes、urma_host_cache 和 urma_post_probe，B089 还完成共享库链接并拒绝未解析符号。较新头文件来自本地 UMDK cc31636d，未据此断言当前远端最新版已部署 |
| CPU 端到端 | 两版各 4 组。每组 4 请求、2 路并发、128 步、2 层、8 B/行，写 512 次、8,192 B、校验 1,024 个 attention 输出、再读 1,016 行。private 仅 8 次控制交换，owner 在 chunk=33 时共 24 次。另以 12 步验证 5 种历史布局、两条目标路径和最后一行损坏 |
| 故障 | 过期、越权、拒绝留洞、部分接受、乱序、未知完成、失联隔离、回收失败、最近一次封存重试、排队背压与慢封存期间下一步继续 |
| 任务书 | Bash 语法、矩阵计划、实际 CLI 参数和 140 次模拟启动分派通过。未启动现场 Worker 或执行 140 次真实压测 |

### 单 WR 本地成本

命令为 `python3 -B -m onload_tests.r9_append_bench --pairs 5`，预先设置 HISPARSE_URMA_INCLUDE_DIR。单 CPU 亲和性，按组交错，预热 512 次，每轮 4,096 个 8 B WRITE。同一进程内以 C 夹具复制并立即返回 CQE，逐轮核实完成数和最终字节。下表给出五轮各自分位数的中位值，单位 µs。CPU 列为每轮线程 CPU 均值的中位数。逐轮数字与两版回放见[本机记录](r9-v12-cpu.jsonl)。

| 头文件 | 路径 | p50 | p99 | 线程 CPU/次 |
|---|---|---:|---:|---:|
| B089 | 通用 | 24.650 | 36.459 | 25.008 |
| B089 | C 单 WR | 13.320 | 15.370 | 13.566 |
| 较新线 | 通用 | 24.760 | 40.360 | 25.238 |
| 较新线 | C 单 WR | 13.389 | 17.580 | 13.625 |

这里测的是 Python 与 C 的发起、完成处理开销。空 CQ、实际 DMA、设备可见性和调度竞争可能显著改变结果。开发机无法测出真实 URMA、GPU、模型端到端收益或 p99。现场仍需完成同址双注册、远端可见性、额外控制流量、异常排空和真实主机 CPU 代价验收。
