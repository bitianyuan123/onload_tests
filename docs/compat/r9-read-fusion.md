# R9 多请求 READ、GPU 缺行队列与本机映射

[当前现场任务](r9-v11-field.md) · [v11 写回和设备页表](r9-v11-design.md) · [开发机逐组记录](r9-read-fusion-cpu.jsonl) · [逐步提交和退役](r9-step-write.md) · [私有授权协议](r9-private-decode-read.md) · [页块与布局图册](../hisparse-r8-layout-atlas.html)

## 1　需求与证据

长上下文并发 decode 的目标是用有限的 A 端 HBM 和 DRAM 服务更大的 B 端历史池。在每步可见性、注意力输入、写回与回收相同的条件下，减少每层的主机调用、重复搬移和尾部等待。以批 p99、进程 CPU/token、包含退出的 token/s 和总内存预算一起判定收益。支持 B089 和新版 DataSystem 的 R9 SDK，硬件能力由现场 provider 提供。

| 来源 | 可以验证的现象 | R9 采用的做法与边界 |
|---|---|---|
| 上游 hisparse-lab 的 [HS-101 至 HS-105，90513c2](https://gitcode.com/weixin_43325008/hisparse-lab/tree/90513c24bada8b1e1aa17d0b1514a6fb6418ace2) | [池化读取](https://gitcode.com/weixin_43325008/hisparse-lab/blob/90513c24bada8b1e1aa17d0b1514a6fb6418ace2/integrations/onload_tests/hisparse_onload/pooled_read.py) 将多请求 READ 与 scatter 合并。4 本地加 28 远端的一组记录中调用数 9,240 → 264，WR 同为 1,351,400 | 复用接收池、跨请求提交和一次 scatter。只合并同一会话已授权的操作。保留独立私有页、写入和回收。拒绝跨请求复用私有身份。HS-105 的本地尾页成本不能代表远端逐步确认 |
| 自有 Lab 开发分支 79acee8 及 [onload_tests 58c110a](https://github.com/bitianyuan123/onload_tests/tree/58c110af443a38c89eac8798746095ce5483a741)，运行代码 b9602e7 | [缺行分流](https://github.com/bitianyuan123/onload_tests/blob/b9602e791f5eca28beca7d0e2a8910b9cc7cc717/hisparse_onload/lab_gpu_hits.py)、[原生发起](https://github.com/bitianyuan123/onload_tests/blob/b9602e791f5eca28beca7d0e2a8910b9cc7cc717/hisparse_onload/native/lab_issuer.cpp)、长租约与并发。单层远端 overlap 的 wall p99 为 153.90 µs，含写后 10,668.31 µs，[统计口径](r9-lab-v9-evidence.md)差异很大 | 设备驻留判定、批量队列、C++ 提交和轮询、原池页表、冷热分流。用 R9 的多层、动态槽和多设备注册协议，保留逐步 ACK。避免为每个请求常驻一条轮询线程 |
| [本项目 v8](r9-v8-return.md) | 表 09 的 pull-gpu / pull-host 稳态为 357.90 / 267.77 token/s，批 p95 为 63.32 / 15.80 ms。两组 sealed 来源相差 4,608 B | 同轨迹对比逐请求、限宽合批、整批和缓存。核对来源与写入相位，避免直接推断总线快慢 |

这些数字来自三个独立实验。R9 新实现仅完成开发机验证。外部上游的原始 feat/hisparse-ds-4090d 停在 e60af94，本次参考的是其 refactor/hisparse-private-reads 后续工作。

## 2　实现思路和架构

```mermaid
flowchart LR
  I[Indexer / replay] --> Q[MissQueue]
  Q --> P[PageTransfer]
  I -->|CPU pairs| P
  P -->|ds-local| L[ReadLease + 页表]
  P --> D[行目录]
  P -->|无行缓存| J[多请求规划]
  D -->|cold| J
  J --> N[RegisteredReadSession]
  N -->|READ| B[(B DRAM)]
  B -->|staged| A[(A pinned)]
  B -->|BAR1| G[(A HBM)]
  B -.->|独立限速 READ| A
  D -->|hit| A
  A --> S[scatter]
  L --> T[Triton gather]
  S --> G
  T --> G
  G --> C[attention]
  C --> W[step delta + ACK]
  W --> P
```

图中的 READ 命令从 A 发出，数据从 B 流回。下表中的名称也是矩阵的实际 arm。主试验使用固定槽位，单次运行只启用所列路径。前台请求混合按本地与远端自动放置暂未纳入本轮回放。

| 场景 | 源、处理和完成条件 | 适用边界 |
|---|---|---|
| hbm / pinned | 全量设备历史 / 框架原生 pinned 换入 | 资源充足时的对照，容量超限单列 |
| ds-local | A 原生 SDK 或批租约加只读 SHM 映射，设备页表 gather | 整个活跃不可变历史能容纳在本地、SDK 窗口和注册预算内 |
| staged / packed | DataSystem 常规区间 / 原生打包获取后 H2D | 兼容控制组，保留原 Worker 逻辑 |
| pull-host | A 主动 READ 到同一块 URMA 注册的 CUDA pinned 内存，再散写 HBM | 新增 staged 多请求、行槽直接接收、GPU 缺行与原生提交 |
| required | B 接收请求后 WRITE 到 A 的 GPU | 保留 B WRITE 的对照和回执 |
| pull-gpu | A 主动 READ 到授权的本机 BAR1 目标，确认设备可见 | 复用缺行与原生发起，后台主存回填可选，另计流量 |

### 一步与多步时序

```mermaid
sequenceDiagram
  participant R as ReplayKV
  participant Q as MissQueue
  participant P as RowCache / PullTransport
  participant A as NativeIssuer
  participant B as Owner
  R->>B: admit(scope, refs, generation)
  B-->>P: leases + segments + grants
  loop 每一步
    loop 每一层
      R->>Q: rows, slots, layer, limit
      Q-->>R: event + counts + pairs
      R->>P: scopes, refs, layouts, pairs
      par 安全的热行
        P->>P: side stream scatter
      and 冷行
        P->>A: ranges, targets, generation
        A->>B: one-sided READ
        B-->>A: data
        A-->>P: CQE + visibility
      end
      P-->>R: staged scatter / direct ready
      R->>Q: complete
      R->>R: attention + D2H 增量
    end
    R->>B: commit + 增量授权
    B-->>R: ACK
  end
  R->>P: drain + retire
  P->>B: revoke + release
```

未命中才发前台 READ。热区全部命中时仍执行 attention 与写回。准入查找共享前缀可调用 resolve，私有历史则可由写入回执直接建立目录。稳态根据本地 ObjectRef、版本、段偏移和 generation 检查授权。新对象、重连和撤销仍有控制面操作。按需 prepare 数为零描述已有授权的读路径，不能推导整步无 RPC。页封存策略另保留可读尾页，按页完成的策略单独与逐步提交策略测量。

## 3　接口、字段与组件协作

| 入口 | 输入 | 处理 | 输出与下游 |
|---|---|---|---|
| [MissQueue.produce](../../hisparse_onload/miss_queue.py) | CUDA 连续 int32[B,K,2]，每项为逻辑行 p 与目标槽 j，layer，bindings 的 request_slot 与 exclusive_limit | 每请求一个 CTA，检查范围，用 atomicMin 选同槽首项，冲突拒绝。标签按请求槽、层和目标槽索引。warp ballot 稳定压缩 | 每请求一个 int2(count,error) 和 count 个 int2(p,j) 写映射主存，事件完成后消费 |
| [ReplayMisses.fill](../../onload_tests/replay_misses.py) | 设备队列视图、请求的 journal、page_rows 和历史边界 | 对照独立缺行计数，验证轮再逐项比值。原生 split_misses 分出历史与增量 | pages[page] 中的 (off,j) 和 journal 的 (p,j) 交给 ReplayKV._fill |
| [ReplayKV._fill_joined](../../onload_tests/replay_kv.py) | 请求内页表、每层各分片、目标视图和 pairs | 按请求装配私有引用，分组上限只在请求之间切分。私有尾页走原本地路径 | 每项为 (scoped_transfer,request_id,(ref,dst,src_layout,dst_layout,pairs))，另传共享目标和流 |
| [RowCache.gather_scoped](../../hisparse_onload/row_cache.py) | 多请求项、scope、缓存版本 | 同一目录批查，命中保护，冷行预留，不能将同一私有 ref 归入两个 scope | 热行槽到 scatter，冷行到前台 READ，重复访问可进入后台回填 |
| [PullTransport.gather_scoped](../../hisparse_onload/pull_transport.py) | 同一授权会话和方向下的多请求项 | 检查锁、所有权、版本、有效区间和目标无重叠，持读保护直至完成。按源段组装精确区间 | staged 输出紧凑接收计划和扇出描述符。直通输出具体 GPU 目的偏移 |
| [RegisteredReadSession.read](../../hisparse_onload/urma_pull.py) | segment、remote_offset、local_offset、length、generation | 切 WR、分流、组 SGE、按信用提交、批轮询、逐 WR 核验、等待可见 | 传输字节、逐口计数、完成及阶段时延。失败禁止消费 |
| [MappedHistoryPool.bind](../../hisparse_onload/mapped_history.py) | local store 和不可变 (layer,page,shard) → ref | 批租约、SHM 证明、对齐区间去重、只读 CUDA 注册、上传地址表 | 请求绑定对象提供 gather / contains / close，未覆盖的页走常规读 |
| [增量写入](r9-step-write.md) | 设备新行、请求及层、步序 | 预留、D2H、封存、确认并安装新引用，异步退役旧版本 | 下一步 journal.items 产生相同读取元组，未确认对象不可消费 |

### 地址与实际搬移

```text
p ── divmod(p, page_rows) ── page,off ── (scope,layer,page,shard) ── ObjectRef
                                                        │
      remote = region_base + object_offset + seg.start + off × seg.stride
      local  = device_table[base + shard]  + seg.start + off × seg.stride
      target = request_layer_base + dst.start + j × dst.stride

staged       [B ranges] → [A compact offsets] → (offset,target,n)[] → HBM
staged cache [B ranges] → [A slot × stride + plane] → scatter → HBM
RH2D         [B ranges] ──────────────────────→ [BAR1 + target_offset]
ds-local     [DS SHM] ─────────── device_table + int32[base,off,j] → HBM
```

同一逻辑页仍可有多个对象。只读取各 segment 的有效长度，保留 K/V 双平面、padding 和分段步长。举例，64 行页内选 1、2、60 三行，连续行宽 576 B，无间隙的源区间为 [576,1728) 和 [34560,35136)，共 1,728 B。两个不同目标可复用接收的同一源区间，目标重叠拒绝。staged 统计源并集字节，直通扇出按实际写入的所有目标计量。间隙合并、整页提升和跳过授权都没有用于本轮对照。standard 完整性沿用原协议，区间读取没有新增逐区间的端到端摘要保证。

## 4　详细设计和故障边界

### 合批和原生提交

[原生合批规划](../../hisparse_onload/native/joined_plan.h) 先按目标检查冲突，再按对象与源地址合并相邻或重叠区间。单目标且单个接收池能容纳时使用 C++。多独立目标或超容量时走 [Python 分片](../../hisparse_onload/joined_staging.py)，可在 segment 内切分。每片 READ 完成后提交一份 int64[N,3] 设备描述符和一个 CUDA scatter，等该片完成才复用槽。超出池容量增加轮次，源并集字节保持不变。已注册池不再做整页 CPU copy。若缺 CUDA 符号，兼容路径可走旧实现，正式矩阵拒收回退结果。

[NativeIssuer](../../hisparse_onload/native_read_issuer.py) 只接受 RegisteredReadGroup 和真实 CDLL 接口。复用原有 lane、源段与目标绑定、generation 和 deadline。[C++](../../hisparse_onload/native/read_issuer.h) 在调用线程执行，提交与轮询时释放 GIL。小请求保留亲和，大请求按可用口分流。一个连续源范围可对应多个目的 SGE，离散源使用不同 WR，WR 链减少 post 调用。一次 poll 读取多条 CQE，仍逐一检查 id、队列、状态、长度和重复。不能用 post 调用数代替门铃数。零长度成功只在已验证设备显式开启推定长度。

```mermaid
stateDiagram-v2
  [*] --> Prepared
  Prepared --> InFlight: validate + post
  InFlight --> Drained: all CQE
  Drained --> Ready: visible + version
  InFlight --> Rejected: known accepted prefix drained
  InFlight --> Quarantined: unknown / timeout / invalid CQE
  Drained --> Quarantined: visibility unknown
  Ready --> Prepared: reuse
  Rejected --> Prepared: new operation
  Quarantined --> [*]: retain leases and targets
```

部分拒绝只排空已接受前缀，整次操作失败。未知完成禁止释放或复用目标。支持有界空轮询和 provider 活动等待。Arm64 上先同 NUMA 放置发起线程和内存，避免与 IRQ、回收线程抢核。用实际 poll、空转与唤醒延迟选自旋次数。主机只在事件或完成协议后观察设备写入，不能用普通标志位代替设备可见性。该实现没有常驻 C++ 发起线程，Python 仍管理授权、页对象、回放编排和等待回调。

### 缺行队列、缓存与内存上限

- [设备队列](../../hisparse_onload/native/miss_queue.cuh) 固定上限 K ≤ 65,536。每次单流一个未完成批。标签为试写，成功后 complete(True)，失败整队列停用。请求槽复用前重置标签。每批有效输出为 8 × (B + M) B，M 是去重后的实际 miss 总数，不含边界、事务对齐及设备读流量。M 接近 B×K 时可能更贵。回放仍从 CPU 上传 8×B×K B，真实 GPU Indexer 可直接传入 plan。当前要求 eager，未消除全部主机同步，也未在 vLLM/SGLang 模型执行器替换驻留算法。
- 请求槽数 S、层数 L、热槽 H 时，设备标签和临时所有者约为 4×S×H×(L+1) B。映射主存为每槽 8 B 边界和按 16 个 int2 向上对齐的 K+1 条队列。回放另有输入双端缓冲。设备标签只描述逻辑行，不能跨请求生命周期复用。
- A 端行键包括作用域、不可变对象与版本、布局和页内行。容量按实际分片槽步长扣减。staged 直接写注册槽，避免额外缓存复制。启用 [批量行 scatter](../../hisparse_onload/row_io.py) 后，原生 remap 的 N×3 数组直接组装描述符，避开逐行 Tensor.copy_。同一读者串行复用描述符，侧流发起后返回 Completion，冷读期间保持热行与工作区，完成再复用。若热槽与冷写在主机或 GPU 的可见粒度上冲突，退回串行。统计候选、冲突、实际并发和每次 scatter。
- RH2D 的前台冷读只写 HBM。至少重复访问才允许独立队列再次 READ 到 A DRAM。后台用令牌桶和有界待办，前台优先。限速不构成硬件抢占保证。总线流量为前台加回填，必须同时报告命中字节和额外流量。无法注册独立 Jetty/CQ 时关闭该变体。
- 映射只覆盖请求准入时的完整不可变历史页。按系统页对齐，同一 SHM 映射中的区间复用，检查连续设备别名。注册字节和租约有效字节分别限额，另计设备表、双缓冲和 SDK 在途窗口。映射可能覆盖相邻对象所在系统页，仅限受信隔离池。缺 SHM 证明、注册失败、预算不足均拒绝。增量、部分尾页和 CoW 保留原协议。关闭时等待相关流，按引用卸载，再释放租约。长期映射会限制 DS 驱逐，只用于本地对照，远端池化场景维持有界行缓存。
- [原池 gather](../../hisparse_onload/mapped_history_kernels.py) 使用每请求、每层 int32[N,3] 的双缓冲计划。正式轮异步提交，主机 onload_ns 只覆盖提交到返回，后续执行可落入 attention。诊断轮 HISPARSE_READ_TIMING=1 另以事件包围计划 H2D 与 gather，并等待完成。mapped_history_device_ns、fence_ns 和 gather_submit_ns 分开统计，禁止相加当作关键路径。最终以相同完成边界的层、批、ITL 和含退出吞吐比较。

## 5　配置、验收和开发机结果

[矩阵生成器](../../onload_tests/r9_fusion_grid.py) 生成显式策略，[策略与计量检查](../../onload_tests/fusion_policy.py) 拒绝 CPU 队列冒充 GPU、静默回退、未清理映射和计数漂移。[READ 验证](../../onload_tests/read_replay.py) 要求真实稳态冷读，全热组只做正确性和本地开销验证。新增路径按需启用。下表省略 HISPARSE_ 前缀。

| 配置 | 含义 |
|---|---|
| PULL_JOIN，PULL_JOIN_REQUESTS | 1 开启，0 个请求上限表示整批。按请求分组，不能保证单组只发一个 WR |
| READ_PLANNER=native，NATIVE_READ=1 | 前者启用 C++ 计划，后者选择 READ_ISSUER=native 并要求原生路径有实际提交证据 |
| MISS_QUEUE_WIDTH | 0 关闭，启用时不得小于 top-k |
| JOIN_ROW_BYTES，JOIN_SLOT_ALIGN，JOIN_ROW_SCATTER | 缓存容量、槽对齐和批量 scatter 开关。批量 scatter 需要 ROW_ENGINE=native |
| JOIN_OVERLAP_GRANULE，JOIN_FILL_BPS | 0 关闭重叠，启用使用现场确认的 32 至 4096 的二次幂。GPU 回填必须给正的字节速率 |
| MAPPED_HISTORY_BYTES | ds-local 专用，0 关闭，不与第二个页缓存或异步历史写竞争 |
| READ_TIMING | 1 仅用于分段诊断，包含映射路径额外同步 |

两版 SDK 的代码点为 B089 的 4db9395d3 与新版 4fcd2cf66。直接复用 acquire_reads、缓存版本、SHM 证明和私有提交协议。本次仅变更共享 onload_tests，未改 Worker ABI、UMDK、框架或 DataSystem 分支。开发机用真实 SDK Python 代码和内存夹具，URMA 为 C 软件队列，GPU 使用 CPU 参考、离线编译与 Triton 解释器。下表均为开发机结果。

| 试验 | 结果 | 能验证的范围 |
|---|---|---|
| 每版 4 请求、2 并发、2 层、128 步 | staged 和 direct 各 1,024 → 512 次逻辑 pull_calls，需求均为 8,384 B，1,024 行和 1,024 个 attention 输出通过，遗留授权为零 | 同轨迹。此处合批并开启 CPU 队列参考，未测硬件 WR 减少 |
| 两版 C 队列和两口原生发起 | 额外 12 步联调每路径 96 次 attention 及增量写入验证，随机分流与 Python 对照，拒绝、撤销、乱序、异常隔离 | 注册 ABI、状态机和回收 |
| C4 源区间规划，40 组 ABBA | 4 请求 × 4 页 × 8 行中位 951.86 → 74.55 µs，28 × 8 × 8 为 14,396.72 → 959.77 µs | 仅 CPU 规划 |
| 64 WR × 64 B，每轮 128 次 | B089 单/双口线程中位 242.30 → 18.84 / 285.54 → 20.20 µs，新版 241.07 → 18.77 / 281.07 → 20.24 µs | 相同原生规划，比较 Python 和 C++ 发起。无 DMA |
| mixed，4 请求 16 步 | staged 3,056 B 需求中命中 1,832 B，远端 1,224 B | 小型 split-kv 软件数据，不能外推真实命中率 |

两套环境各通过 1,303 项 pytest 与 1,024 个子测试，25 项条件跳过，包括真实 CUDA、外部 Mooncake 和默认关闭的 Triton 解释器。另开 Triton 解释器复测映射，两版各 12 项通过、1 项真实 CUDA 跳过。vLLM 源码环境缺生成的版本模块，产生一条版本告警。host_copy 的 CTest 通过。CUDA 13 的 SM89 共享库离线构建通过。CUDA 12.8 直接构建遇到宿主 glibc 的 sinpi/cospi 声明冲突，使用临时兼容头屏蔽这两条重复声明后也编译通过。未修改系统头文件，12.8 原生工具链兼容性与设备执行仍待现场确认。Triton 设备页表内核通过 SM89 离线编译。现场任务的 11 段 Bash 已做语法检查，29 个运行配置完成离线参数解析与计划检查，未启动现场 provider。

复现步骤、硬件前提、正式配对、异常注入和最终交付见[v10 历史任务](r9-v10-field.md)。软件夹具对 128 步使用 CPU 版队列和规划器的组合控制实验。可选计数器未出现时，归档只对确知未启用的项填零。新代码尚无双机性能结论。
