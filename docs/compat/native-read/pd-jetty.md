# 单 Worker 单个 batch 的多 Jetty READ

## 1　问题和证据

目标是在一次 forward 已经拿到缺行表时，让一个 SDK 调用将多条 READ 链同步放到不同发送队列，并允许提交下一条链时上一条仍在传输。适用场景为同一个 D、同一会话、同一 B 上的历史 KV。A Worker 代理和受信任 D Client 直读共用调度器。没有新服务、额外的按行 RPC、Python 线程池或跨步投机读取。

B089 基线 `9acaef6a3` 的同一连接和同一设备沿用一条发送 Jetty。增加调用线程可以提前准备计划，设备仍从同一 SQ（发送队列）取工作。同一个 bonding 设备下，能否按 Jetty、传输路径或其他字段分散流量由实际 provider 和组网决定。新增 SQ 增加了可同时发起的工作，不能指定它经过哪个物理口。若要求路径可控，需要各口独立可达、注册和导入，再由 `Build` 跨显式设备分片。

[此前双机记录](pd-bandwidth.md)中，4×64 每批只有 149,504 B，累计有效字节除以 READ 计时约 0.42–0.45 GB/s。即使完全占用 50 GB/s 链路，净数据时间也只有 2.99 µs，100 GB/s 下为 1.50 µs。缩短 CPU 提交、通知与回收更可能改善这个场景。大批离散读取才适合检验队列与链路扩展。运行中的上一轮 `9acaef6a3` 尚未计入这些结果。

[KVAF 源码和大页证据](kvaf-jetty.md)中，8,192 × 656 B 用四个核、每核一条 Jetty，增加第二个远端 FE 后平均 30.29 → 40.93 GB/s。KVAF 的核负责独立下发，按组限制在途，按参与队列确认有序完成。本实现借用前两项，在主机端继续按已提交 WR 确认完成。CPU 侧合并等待不会减少硬件 CQE；没有依据跨 Jetty 的顺序提前释放目的内存。KVAF 的 NPU Event 计时和 SDK 调用墙钟不能直接比较。

## 2　框架与传输的调用关系

```mermaid
flowchart TD
  V["vLLM · SourceLayer._gather"] -->|"pairs = (logical, dst)"| T["PageTransfer.try_native_rows"]
  S["SGLang · DataSystemPageSource.gather"] -->|"plan = (slot, logical, dst)"| T
  T -->|"RowIndex + layout + bounds"| I["row_batch.gather / _indexed"]
  I -->|"acquire_indexed_rows"| D["D · ReadIndexedRows"]
  D -->|"ReadNativeWindow RPC"| A["A Worker"]
  A -->|"ReadNativePlan 的代理执行"| R["UrmaReadRanges"]
  D -->|"PullNativeRanges · 已预绑定"| R
  R -->|"Build / Schedule"| Q["Execute · 每路分链"]
  Q -->|"PostNativeReads"| J0["SQ 0"]
  Q -->|"PostNativeReads"| J1["SQ 1 … J−1"]
  J0 -->|"READ · B 的已注册源"| W["A 或 D 注册窗口"]
  J1 -->|"READ · B 的已注册源"| W
  W -->|"WaitNativeReads + 屏障"| L["ReadLease → gather_rows"]
```

| 调用点 | 输入和处理 | 输出与限制 |
|---|---|---|
| vLLM `vllm/v1/hisparse/external_source.py`，SGLang `python/sglang/srt/managers/hisparse_page_source.py` | `_try_native_rows` 选择本次的请求页表、层、布局和目标张量。vLLM 的单源用 slot 0，可合并兼容层。SGLang 可由多个 slot 共同提交 | 框架 batch 不保证恰好一次 SDK 调用。私有尾页、层组合、布局、源归属和分片上限会改变调用次数。只给真实缺行发起 READ |
| `hisparse_onload/bridge.py`、`row_batch.py` | 由本地常驻索引解析逻辑页、切片和偏移，C++ 校验授权及目的边界、去重并生成紧凑区间 | 当前有效授权内不重新查询目录。失效、换代、封页、重绑另计。核对 `read_index_batches`、`read_native_calls` 和真实字节 |
| DS `native_row_plan.h`、`object_client_impl.cpp` | interleaved C4 的 576 B value 和 8 B scale 为一个连续源，分平面源仍算两段。按真实源段检查 10,000 段限制，保留双目的检查和宽偏移表示 | 合规的 8,192 行交错页可在单计划中读取 4,784,128 B。单父对象仍有区间上限。65,536 行需多计划 |
| `ReadNativePlan`、`worker_oc_service_get_impl.cpp` | D 在授权允许时直接调用本地传输层，或把计划交给 A 执行。按对端实例和已导入段校验 | 单一 B、单计划的稳定窗口里，D 直读为 0 次本地 READ RPC，代理为 1 次。这里不含准入、释放和异常控制 |
| `fast_transport_manager_wrapper.cpp`、`native_read_plan.h` | `Build` 形成每条可用路径的 Piece 列表，只有源、目的都连续且段相同才直接合并。`Schedule` 在各路径内选队列 | 生成优先队列数、链宽、轮转起点。只划分已授权字节，不读间隙 |
| `urma_manager.cpp`、`urma_resource.cpp` | `PostNativeReads` 生成 WR，取得发送资源，登记完成并提交。`WaitNativeReads` 收割，检查完成数并执行可见性屏障 | 全部成功才交给算子。出错隔离尚可能发生 DMA 的目标区间，等待排空或销毁确认 |

## 3　负载分配

将设备路径数、每条路径的队列数、每批在途链数、CPU 并行度和同时调用数拆成独立参数。以一条路径压缩后的区间数 R、有效字节 B、进程当前活跃读取数 A 为输入。用 R 反映实际缺行压力，避免重复命中、相邻合并和分平面造成错误估计。A 是进程级近似值，无法单独识别某个 B 的压力。

```text
J = DS_NATIVE_READ_JETTIES                  # B089 默认 1，显式 1..8
P = DS_NATIVE_READ_PIPELINE                 # 每路最多 1..64 条在途链
q = min(P, ceil(J / max(A,1)), max(1, R // 64, B // 32768))
if R == 1 and contiguous and single_dst and B >= 4096*q:
    split_exact(q)                         # 64 B 对齐分界，末片保留余数
q = min(q, actual_piece_count)
width = min(CHAIN, actual_piece_count // q)
parallel_posts = min(SUBMITTERS, q, free_slots, remaining_chains)
```

- 上式用于非空路径。`DS_NATIVE_READ_JETTY_AUTO=1` 为默认，`JETTY_RUNS`、`JETTY_BYTES` 均带 `DS_NATIVE_READ_` 前缀。设为固定模式 0 时从 `min(P,J)` 开始。与旧的 `DS_NATIVE_READ_AUTO` 选路、深度调整独立。默认深度可能只有 1，实验须显式提高 P。阈值是可验证的起点。
- 例如 J=P=8，单调用，交错页 4×64 个不连续行，R=256，B=149,504，选 4 条队列。CHAIN=16 时有 16 条链，可先挂 8 条。相同工作而 A=4 时优先选 2 条。8,192 个离散行选 8 条，共 512 条链，仍受 8 条在途链限制。单行只需一条队列。多目的 C4 的 value/scale 不被任意切开。
- B089 `PrepareNativeReadJettys` 在连接导入校验或首次提交时构造额外 J−1 条独立发送 Jetty。保留原 Jetty，共用远端 target 与注册段，校验双方均为 RM，创建中途失败不发布半池。按连接、设备付出队列内存；大量对端需预算 `连接数 × 路径数 × (J−1)`。多队列拒绝 RC 和无真实能力信息的内建 URMA mock。
- `ReserveNativeReadJetty → ReadCredits::TryTakeLeast` 轮转首选窗口，在允许范围内选未归还 WR 最少且可容纳整链的 SQ。首选满时允许借用池内其他 SQ。接纳同时检查 SQ 及共享 JFC（完成队列）原生 READ 配额，保留约四分之一余量。发送锁和配额检查是短临界区，发包和完成等待在锁外。普通业务仍可带来争用。
- 主线 `UrmaResource::PreFillSendJettyPool` 已有独立发送池。复用 `AcquireSendLaneFromConnection`、`UrmaSendLaneLease` 和对端故障状态。显式 J 限制本计划每路径同时使用的链，实际可用量还受 `urma_send_lane_count_per_peer` 与 `urma_send_jetty_lane_pool_size`、其他调用、半开试探限制。默认 J=0 保持主线原生调度，不对主线再建第二套池。

## 4　提交、完成和失败

```mermaid
sequenceDiagram
  participant E as Execute
  participant P as SubmitParallel
  participant Q as SQ / JFC
  participant C as CompletionGroup
  E->>P: tasks[0..n) + deadline
  par lane 0
    P->>Q: PostNativeReads(chain 0)
  and lane 1
    P->>Q: PostNativeReads(chain 1)
  end
  P-->>E: count / status / blockedCredits
  E->>E: track 已接收前缀
  Q-->>C: CQE 逐 WR 路由
  E->>C: Ready / WaitNativeReads
  C-->>E: completed / error
  E->>E: 归还额度，补链或排空
```

`DS_NATIVE_READ_SUBMITTERS=1` 时调用线程可以连续投递多个 SQ。设为 2–8 且不超过 J 时，`native_read_submit.h` 使用有界 TBB arena 并行 post 独立链，按剩余截止时间建任务。每组等待 CPU 提交任务归并，任务自身不等待 CQE。组间仍有调度开销和同步点，小批可能退化。TBB 使用现有运行时资源，不承诺给每个任务独占 CPU。配合 REFILL、GROUP_WAIT、READY_FIRST 可优先收割已就绪链。

仅重试未接收任何 WR 的额度缺口。有自身待收割链时先回收；没有时 B089 观察共享额度变化或超时，主线保留原生许可等待。链被部分接收后必须追踪已接收前缀。任一不可恢复错误停止新任务并排空已接收链，禁止把部分结果交给 attention。B089 错误重建按 Jetty 身份替换对应槽，迟到事件不能替换新对象。超时本身不能释放未知 DMA 的配额。

## 5　观测、验证和启用条件

| 问题 | 证据 | 不能据此推断 |
|---|---|---|
| 是否选择了多队列 | `jetty_limit`、`selected_jetty_sum / batches`、`effective_chain_sum / batches` | SQ 已有并行流量 |
| 一次计划是否有多条 SQ 未收割 | `observed_jetty_sum / batches`、`multi_jetty_groups`。单次统计取单路径不同 SQ 的未收割峰值 | 物理端口数、DMA 精确重叠时间 |
| CPU 是否并行 post | `parallel_post_groups`、`parallel_posts` 与 `parallel_overlap_groups`。最后一项按有重叠的记录计数。并行 post_ns 为组墙钟，trace CPU 为各任务 CPU 累计 | 多核同时执行指令，或多个口满载 |
| 是否多口获益 | 同时窗两端物理口字节、空闲背景、共同墙钟、有效 GB/s、p99 和 CPU。硬件计数缺失时写明未知 | 逻辑 rail、bond 设备或进程数不能替代物理口证据 |
| 是否改善地址翻译 | `DS_URMA_WORKER_HUGEPAGE_MB` 控制实际大页 Worker arena，`DS_URMA_CLIENT_HUGEPAGE_MB` 控制直读进程接收池。独立比较普通页、2 和 1024 MiB，观察 UMMU PMU | CPU HugeTLB 页型本身不能证明 UDMA 映射粒度或 TLB 命中 |

大页默认沿用原配置。Worker 还需要 `--enable_huge_tlb=true`，memfd 设置目标页型并核对 fstatfs。直读池用显式匿名 HugeTLB 映射后注册。长度须整页对齐，配置错误或没有合适资源时拒绝，不扩大逻辑授权。进程内全部相关池都会受影响，先检查 NUMA、锁页和退出回收。现场执行顺序见[第 2J 节](field.md)。

开发机已完成两版各 7 个生产翻译单元的 AArch64、USE_URMA 语法检查和 protobuf 兼容回读。B089 / 主线分别通过计划 48 / 45、行计划各 20、会话与提交各 36、SDK 180 / 179、回放工具各 37 项。C++ 行绑定与 CPU 内存替身各过 67 个窗口，含两条路径 8,192 行单调用。vLLM 页源和 SGLang 页源使用 CPU 回放，SGLang 两种路径另跑 128 步及 63 次封页。会话单测用轻量日志替身。尚未验证真实 RM、bonding、实际 1 GiB 页、CUDA 或模型吞吐。分支隔离，保留原默认单队列作为对照。
