# R9 持续 decode 的查表、取数与 GPU 换入

接续版本见[私有页授权和持续 GPU READ](r9-private-decode-read.md)与[现场测试任务](r9-bar1-field.md)。

> 本文保留此前基线。当前融合分支已接通主动 READ 换入与后台回填，参见[最新设计与验证边界](r9-pull-design.md)和[当前现场执行任务](r9-pull-field.md)。沿用本文工具时使用新任务固定的提交。

[现场完整任务](r9-lease-field.md) · [Worker 查表](r9-worker-read.md) · [RH2D 规划与授权](r9-owner-read.md) · [GPU 同输入对照](r9-hbm-path.md) · [128 步原始计数](r9-decode-128.jsonl)

## 目标和证据

长上下文并发推理时，HBM 只保留热行，A 的 DRAM 只保存有预算的缓存和在途数据，B 保存历史 KV。目标是降低**每层最后一行可供 attention 读取的时间**，同时限制常驻、临时和待退役字节。所有优化都必须维持同一步补齐、命中行不改、失败不可见、解绑后无迟到写。

| 环节 | 可以省掉 | 仍在关键路径 | 如何确认 |
|---|---|---|---|
| 前缀准入 | 同一快照每步重复查 manifest | 每层 HBM 驻留判定和本地索引 | 分开看 admission 与 steady 的 `resolve_calls` |
| staged 路由 | A 的不可变对象 owner 提示可跳过目录 | 本地探测、冷查、B 请求及完成。默认提示槽为零 | 按 trace 看 `query_keys`、`owner_calls` 和时延 |
| staged 取数 | 同批相同源只物化一次，A 差集缓存只补缺口 | 非空冷批仍进 Worker。缓存重组和 H2D 仍耗时 | SDK、B WR 字节和 A GPU 目标字节分别相加 |
| required | B 授权表、读租约和几何缓存可分别命中，纯直写省 A 中转 | A 发控制请求，B 验权、绑定和 WRITE，A 验证可见性 | 本地命中、回调、B SDK、WR、控制 RPC、GPU 可见性分项 |
| 本机 GPU 换入 | 已锁页多段可用一次 UVA kernel 省去逐段提交和 CPU 打包 | 源准备、计划装配、PCIe、完成屏障 | 与原生 vLLM 比同源、同目标、同流，再比较接入 DS 的全链路 |

**本轮开发机结论**。在可重复的 CPU 轨迹中，128 步只有一次准入解析，整页改为 exact 后源物化量降至 1/16。分批流水能重叠取数与消费，但会增加批次。真实 URMA 带宽、GPU 时延、双口收益、是否追平原生以及模型 TPOT 仍待现场测量。既有 R4/R5 数据不能替代本轮对照。

### 历史证据决定本轮的优先级

[此前 R4 原始记录复核](residency-r4-review-and-r5.md)能解释为何先处理控制路径。运行 22 的 onload 为 250.196 / 266.539 s，占活跃 decode 的 93.87%。另一诊断运行 2 有 28,951 个直通源对象、46,871 个 WR、51,368 个源 SGE，写入 13,233,408 B，平均每源对象约 457 B。2,304 个稳态层样本中，时延与对象数的相关系数为 0.957，与有效字节为 0.437。按对象均摊的释放约 2.56 ms，导出和绑定 1.75 ms，取源与校验 1.60 ms，包含控制等待的 CQ 阶段约 1.25 ms。该样本无法分离硬件 CQ 延迟、B 的 SDK 取数与线程排队。

在另一组 64 请求结果中，staged / required 的换入层 p99 为 14.837 / 138.951 ms，而全生命周期吞吐为 5.87 / 8.13 token/s。两次写回提交数为 20,480 / 1,280，尾页策略不同，无法将吞吐差归因于直通。本轮先单测无写回换入，再用相同尾页及回收策略复验完整请求。

[既有 B089 本地 perf 记录](r9-lease-waits.json)中，14 个超过 3 ms 的共享连接调用累计 46.496 ms，其中 39.710 ms 位于等待回复交付的 `RecvConnReply` futex。它只能指向等待 Worker 回包的调用线程。判断锁争用、Worker 排队或唤醒延迟仍需两侧时间线。[差集缓存实测](r9-leases.md)也有反例，滑窗物化从 112,128 B 降至 58,400 B，仍调用 24 次，本地重组 756,864 B，均值从 4.569 到 4.657 ms。因此选型先看能否消除整批冷调用，再看减少的传输能否覆盖重组与持有成本。

## 一次准入，逐层按需取数

`A` 为计算节点，`B` 为远端内存节点。图中 staged 和 required 是相同缺行输入的两个选择。HBM 全命中时跳过整段取数。

```mermaid
sequenceDiagram
    participant F as Framework
    participant S as SDK
    participant A as Worker A
    participant M as Master
    participant B as Owner B
    participant G as GPU
    F->>S: resolve_snapshot(keys) + retain_group
    S-->>F: page → role → ObjectRef
    loop step × layer
        F->>G: top-k + residency
        G-->>F: miss pairs
        opt misses
            F->>S: group(ref, src, dst)
            alt staged cold
                S->>A: GetPacked(keys, counts, offsets, sizes)
                opt local miss and route miss
                    A->>M: QueryMeta(cold)
                    M-->>A: owners + versions
                end
                opt remote
                    A->>B: grouped read
                    B-->>A: WRITE + receipts
                end
                A-->>S: compact views
                S->>G: gather + event
            else A cached
                S->>G: gather + event
            else required
                S->>B: grant + entries
                B->>G: WRITE
                B-->>S: completion receipts
                S->>G: visibility
            end
            S-->>F: all ready
        end
        F->>G: attention
        F->>S: append new rows / seal on demand
    end
    F->>S: release + retire
```

### 元数据的层次与一致性

| 调用方与 API | 输入 → 处理 → 输出 | 生命周期 |
|---|---|---|
| 框架准入 [admit_prefix](../../hisparse_onload/session.py) | 页键、模型/TP/层与布局 → 校验兼容性和连续命中 → 前缀页序列 | 请求或迁移后重新绑定。全新私有页不需要先找公共前缀 |
| SDK [resolve_snapshot](../../hisparse_onload/page_store.py) | `page_keys` → 去重、取已有活跃记录、批读 manifest → `_ResolvedPages[page_key][role]` | 只读映射。`_read_records` 最多 1000 键一组。一次 API 可以有多次 RPC |
| `retain / retain_group` | 页面 → 验证快照代次，按需复核、对依赖键增逻辑引用 → `LogicalRef` 或按组持有的映射 | 组内依赖去重，释放时减引用。共享的已封页可供多个请求各自持有。`Page.users` 是框架进程内计数 |
| 框架每步 | 行号、层、role、物理块映射 → 取当前页表的引用 → `(ref, dst, src_layout, dst_layout, pairs)` | 只取真实 miss。新尾页、CoW、失效和交接可能改变引用 |
| SDK `acquire_reads / acquire_sparse_reads` | 引用及区间 → 预留窗口、合并在途、取数并核对 → `ReadLease.view` 或紧凑视图及偏移映射 | 物理借用到最后一次消费完成。`_ReadPool` 合并在途，不自动保留所有历史数据 |
| Worker A → B | 租户键、区间、位置提示 → B 校验版本、长度和当前状态并固定地址 → 本次可读源 | 提示过期、迁移、淘汰或冲突时重查。旧提示失败只在允许的错误上刷新，不能对完成未知的写入盲重试 |
| RH2D 控制 | 可信准入安装 `request_id + generation`、对象表 → 可选短 ID → 本批 permit、目的授权和回执 | 撤销后禁止新借用，存量排空再解注册。物理地址和 DMA 权限从不从页键推导 |

`ObjectRef` 是不可变描述符。`key` 是含命名空间的对象键，`size` 是对象物理长度，`digest` 是完整内容摘要，`durable` 表示持久化属性，`op_id` 关联提交操作。`chunk_bytes/chunk_digests` 是可选的分块校验描述，`_binding` 是本地派生的绑定值。它不包含 token 表、owner 地址、远程指针、rkey 或有效期承诺。不同层、TP 分片和角色可以是独立对象。同一对象的多个读者可具有不同目标地址和结束时刻。

真实 [vLLM external_prefix](https://github.com/bitianyuan123/vllm/blob/dc04679cddbfe6b9966956670a22ed2f51adc46f/vllm/v1/hisparse/external_prefix.py) 还区分调度侧查候选与执行侧持有。一次准入的计数应按进程、并行分片、请求代次归组，不能外推为整个集群一次网络往返。decode 生成的行先更新私有尾页，直接提交模式在 `begin_write → write_blocks → wait → commit` 后替换引用。启用延迟封页时，尾部行在有界写窗口可用，封页提交并确认后才对外切换。只有满足完整可见性条件的可复用前缀才发布 manifest。写回、封页、引用回收及重准入另计。

**本地副本的边界**。稳定身份适合放在请求本地。A Worker 缓存的是当前租户下部分对象的版本和位置。本轮把直接映射扩展到最多四路组相联，命中不续期，已确认的本地缺失也不再构造两层错误状态。默认 `entries=0`，冷键仍同步到目录。`4096/4/10000 ms` 是待测起点。缓存提示不会将 B 内存永久钉住。整个 KV 的分布式读锁会延长回收等待并串行化无关层。这里依靠不可变版本、逻辑持有、每批短期 pin 和条件失效。若需要 A 真正无控制 RPC 地读取，还需有时限的源导出、可撤权的远程 READ 权限、完成排空及 A 侧目标设备支持。既有 B WRITE 验证只覆盖另一种操作方向。

## 从逻辑行到实际字节

```mermaid
flowchart LR
  P[token p] --> T[page / off]
  T --> R[role → ref]
  T --> S[segment offsets]
  R --> U[union by ref]
  S --> U
  U --> C[cold intervals]
  C --> M[RangeMap]
  M --> V[lease + offset]
  J[hot slot j] --> D[block / row]
  D --> A[dst + offset]
  V --> W[gather or WRITE]
  A --> W
  W --> I[ready → attn_idx]
```

1. 页内行由 `divmod(p, page_rows)` 得到。页号经当前请求页表得到角色对象。对于多页物理区，段地址为 `base + physical_page * page_bytes + segment.offset + off * segment.stride`。vLLM 内置池可直接使用全局物理行 `g`，外部池用 `ObjectRef` 定位对象。选定的 GPU 热行由 `j → blk,slot → d` 映射，目标是 `hot_base + blk * block_stride + slot * row_stride + dst_segment_offset`。源页步长与热区块步长可不同。
2. [compile_spans](../../hisparse_onload/layout.py) 将源、目的与行对展开成字节三元组。线性布局通常每行一段，MHA 可有独立的 K/V 平面，C4 的 value 和 scale 分开。按不可变对象合并重叠或相邻的源段，保留所有消费者。物化 `[(a,n),(b,m)]` 后，`b+x` 在紧凑视图的位置为 `n+x`。读租约加 `RangeMap.offset` 恢复地址，原逻辑页号不变。超出已返回范围直接失败。
3. [exact](../../hisparse_onload/sparse_reads.py) 对可精确寻址的内存对象只取并集，不填洞。`standard` 仍检查授权、身份、边界、长度与回执，缺少选中 payload 的独立端到端摘要保证。`strict`、抽检、块对齐及旧对象可能扩大物化或拒绝组合。整页可见决定可读版本，不要求整页重复传输。按行建独立对象会放大目录、租约和回收开销。
4. 每个读取批有自己的并集。相同源跨批、跨 owner、跨代次或不同授权域时可能重复取数。原生 packed 对每键最多 256 段、总计 10,000 段和 64 MiB，超限需拆分。整页读取 `get_read_only_buffers` 每批最多 10,000 键。超大区间、分片拼装和普通多请求路径都要按实际结果计费。
5. SDK `prefetch(ref, executor=...)` 将完整读取交给执行器，交还 `Future[ReadLease]`。调用者必须消费并释放。[PageTransfer.prefetch](../../hisparse_onload/bridge.py) 在 exact 或无主机缓存时不提交。新 [staged_pipeline](../../hisparse_onload/staged_pipeline.py) 对已确定的缺行才提前一批取数。没有假设下一个 token 的 top-k 已知。

## 传输、聚合和读放大

### 源与目标分别计量

设 `U` 为本步本层按不可变对象合并的唯一源字节，`C` 为扣除已覆盖区间的冷源并集，`P` 为策略计划，`M` 为 SDK 实际物化，`W` 为各口成功 WRITE 的 payload，`D` 为 GPU 目标总字节。分母为零时报告无冷读，禁止用 0/0 推导效率。

- `P/C` 显示填洞、页化和分块校验放大。`M/C` 还受批间合并、重试和在途共享影响。`M/U` 展示跨步缓存带来的净流量，可能小于 1。分别统计完整页、临时窗口、B 端读物化、CPU 复制和失败重传。
- `W` 从成功 WR 明细核对。staged 的紧凑目标通常接近冷源并集。required 扇出写多个独立 GPU 槽时，W 可以接近 D 并大于 U。另一种选择是先写 GPU 紧凑区再 scatter，需要临时 HBM 和额外 kernel，须按同轨迹实测。设备计数器还包含协议等流量，不能从 SDK 字节或分段数推断线速。
- `D / T_ready` 是换入有效吞吐，`W / T_dma` 是数据面 payload 吞吐。用相同端口、NUMA、块长、分散度、在途上限的独立测量作参照。对 tiny miss 同时列每批固定微秒、每秒批数和每核有效字节。2,336 B 即使按 25 GB/s 假设也只需约 93 ns 的纯串行化时间。几微秒固定开销已足以让孤立单批远离峰值。增加独立请求并发或跨请求同授权合并时必须同时检查排队 p99、截止等待和内存峰值。DDR 对照需区分单向有效字节和读写双向流量。

### DataSystem 原生 staged

`acquire_sparse_reads → read_intervals → ReadPackedIntervals → GetPacked → LoadPacked`。A 本地命中仍要探测、锁定和 `packed::Copy`。当区间多且稳定重复时，A 上层命中缓存可以避免整个 Get。远端按 owner 分组发 `BatchGetObjectRemote`，B 的 `ReadPackedSources` 读锁固定源，以多 SGE WRITE 直接落到 A Worker 的紧凑目标。接收端转移 guard 给消息，再将 payload 交给客户端。紧凑切片可通过 `compact_view` 借用，跨碎片拼装可能复制。普通 Worker 共享内存不承诺客户端与 CUDA 均可直接访问同一块注册内存。

本轮修复了一个路径差异。每键恰一段时旧 SDK 默认走普通 `ReadIntervals`，绕过 packed 的路由优化。两版现在可在内存对象上显式设置 `HISPARSE_PACKED_INTERVALS=1 HISPARSE_PACKED_SINGLETONS=1`。C++ `GetParam.packedIntervals` 保留显式选择，线上沿用 counts 全为 1 的 packed v1。核对 `read_packed_singleton_calls/keys` 和 Worker 日志。默认保留旧行为，不能假设单段一定更快。客户端、绑定和 Worker 要配套重建。

| C4 示意，所有目标紧凑 | 每步有效载荷 | 原始源段 | 4 SGE/WR，链长 8 的单口模型 | 双口、每口链长 4 |
|---|---:|---:|---|---|
| 4 对象各 1 行 | 2,336 B | 8 | 2 WR，1 次 post | 8192 B 阈值下整批轮转，强制均分时两口各 1 WR |
| 28 对象各 1 行 | 16,352 B | 56 | 14 WR，2 次 post | 每口 7 WR，2 次 post |
| 32 对象各 1 行 | 18,688 B | 64 | 16 WR，2 次 post | 每口 8 WR，2 次 post |

C4 页长 37,440 B，行 r 的 value 在 `576*r`，scale 在 `36864+8*r`，末尾 64 B 为 padding。1 行只要 584 B，整页读为 64.11 倍。表按无相邻源折叠、无额外设备限制、未拆目标且无重试计算，忽略协议头。4 键 128 次冷读为 299,008 B 和 1,024 个原始区间。连续目的才能把分散源组成同一个 WRITE。目的有洞时可在一条 WR list 内提交多个 WR，不能用一次跨洞写覆盖其他行。链长、SQ 信用和字节上限可能增加 post 次数。一次 post 也不能证明设备只响一次 doorbell。

两条路径分别在 `urma_manager.cpp` 与 [urma_writes.c](../../hisparse_onload/native/urma_writes.c) 启用逐 WR 完成。正常 14 个 WR 对应 14 个完成记录，批量 poll 降低轮询与通知成本。原生 Worker 一次轮询配置 1–16 条，RH2D 按各队列和 credit 排空。逐条核销 ID、状态及路径支持的长度检查。只让链尾完成需要传输层提供顺序和故障语义，当前没有开启。部分提交或超时导致的未知写入保留目的区间、源 pin 和注册，不能返回成功或直接复用。

### 本地 DRAM → HBM 与 RH2D

| 路径 | A 的额外工作 | 零拷贝边界 |
|---|---|---|
| 原 vLLM | GPU miss 计划直接索引全量 pinned pool | GPU 读映射主存并写热槽，仍走 PCIe |
| DS 冷 staged | SDK 读取、紧凑地址换算，可能 CPU 打包至 pinned、H2D、scatter | URMA 已落 A 主存并不意味着 CPU 中转为零 |
| DS 已注册缓存 | 受限整页双注册槽或已有 pinned 源，按布局定位 | 本轮增加 `HISPARSE_UVA_MIN_SPANS`。最多 128 段，一次 CUDA launch，按 warp 处理，支持多源地址。只借用持有锁页生命周期的源。未注册、超界或目的重叠保留原路径 |
| RH2D required | A 组装缺行与目标授权，等待 B 回执并确认 GPU 可见性 | B 直接 WRITE GPU 可省 A 的中间数据区。B 精准取数、pack、注册仍可能复制。B 直写不会自动在 A 留热副本 |

原生 vLLM 的 GPU 计划、固定池和连续行给它不同的 CPU 工作量。R9 的计划在 CPU 装配，可能需要从 GPU 导出真实 miss，执行范围检查、CUDA 别名查询、事件记录及等待。比较 `vllm_device / vllm_upload / uva_preplanned / torch_copy / uva` 后才能分辨差异。上线要分别给出预先准备好的算子和包含计划导出的端到端结果。新 UVA 路径仅限 eager，未实现 CUDA Graph 内动态地址更新。

直写的潜在收益为省下的 A 端 CPU 复制、注册和 H2D 串行等待，扣除新增控制、目的绑定、更多目标 WR 和可见性屏障。比较关键路径并扣除原有重叠，不能简单相加各阶段 p99。A 侧热命中高或多扇出时 staged 可能更合适。大批、低本地复用、B 源已注册且目标连续时优先比较 required。新增的几何缓存只保存已验证的偏移、分流与设备限制，以段数和条目数限额，绝不缓存授权、实际指针或完成结果。

## 开发机复核与取舍

```bash
python3 -B -m onload_tests.r9_decode_read_audit --simulate
python3 -B -m pytest -q onload_tests/test_r9_decode_read_audit.py onload_tests/test_staged_pipeline.py \
  onload_tests/test_owner_gather.py onload_tests/test_r9_packed_trace.py onload_tests/test_hbm_pair_probe.py
```

[运行入口](../../onload_tests/r9_decode_read_audit.py) 使用真实 SDK 控制逻辑和模拟 KV，20 个线性页，64 行/页、576 B/行，固定 917 种子。128 步无预热，每步 4 个对象，每对象 2 份引用各取 3 行，其中 2 行重合。每步唯一源 9,216 B，目标 13,824 B。累计目标 1,769,472 B。五组校验输出摘要一致、全命中不提交、退出后窗口及对象清空。每组 `admission_resolve=1`、`decode_resolve=0`。无真实目录事件，所以 `directory_queries=null`。

| 配置 | SDK 读调用 | 源物化 B | M/U | 额外观察 |
|---|---:|---:|---:|---|
| page | 128 | 18,874,368 | 16 | 不含发布和回收 |
| exact 全批 | 128 | 1,179,648 | 1 | 相同源去重 |
| exact 每 4 个逻辑条目串行 | 256 | 1,179,648 | 1 | 每步两次取数 |
| exact 每 4 个条目流水 | 256 | 1,179,648 | 1 | 异步提交 128，窗口重试 0 |
| exact 差集缓存 4 MiB | 61 | 304,128 | 0.2578125 | 受固定轨迹局部性影响。预算大于本例历史总量，另测小预算 |

流水默认关闭。通过 `HISPARSE_STAGED_PIPELINE=1` 和 `HISPARSE_STAGED_ACQUIRE_PAGES=4` 选择提前一批的路径。开启时已知的下一批只在单个后台线程规划、取数和校验，主线程消费当前批并等待 GPU 完成。只允许一批预取，窗口不足时释放当前批后串行重试。消费者失败排空后台租约，部分目标不得用于 attention。只对 staged、exact、packed、指定 acquire 宽度且无驻留缓存的配置生效。实测应先选全批基线，再看同批宽串行与流水的差。`read_pipeline_service_ns` 包含首次同步服务，`read_pipeline_wait_ns` 为调用端等待 future，二者有重叠。

另有三组不同口径的证据。

- [此前本机双 Worker 记录](r9-metadata-events.jsonl) 中，24 步 shift 的目录查询键次由 96 降为 4，取数仍有 24 批、56,064 B。mixed 加 A 缓存后 21/24 批全命中，剩 3 批、4,672 B。日志中 `dma_batches=0`，不能据此报告 URMA 收益。
- [本轮 Worker 表回放](r9-worker-read.md) 固定 512 槽、28 键滑窗，单槽映射有 128 个冷查批，四路降为 1 个。此项只测路由冲突，不能当作在线 RPC 实测。
- [本轮 RH2D CPU mock](r9-owner-read.md) 完成预借后，128 次换入的逐对象解析回调和 B SDK 取数均为零，仍有 128 次控制调用与新授权。32 对象双口的单端规划耗时中位数从 360.17 µs 到 206.45 µs，重复几何命中时为 90.58 µs。这里只测 CPU 规划，缺行变化频繁时缓存可能失去收益。

共享 SDK、B089 和主线 SDK 各跑 onload_tests，分别 1,025 项通过、19 项跳过，另各 798 个子测试通过。跳过含 CUDA、部分原生集成与外部服务。两版各 35 个 Worker C++ 定向测试，SDK 区间用例分别 12 和 13 个。完成两版 client/worker 关键翻译单元 AArch64 交叉编译、协议往返和 CUDA 13 sm_89 编译检查。本轮未完整重链现场两机集群，未在开发机运行真机 UDMA、GPU 或大模型。详细现场验收及优化迭代见[任务手册](r9-lease-field.md)。
