# BW10　预绑定单边 READ 的提交、完成与队列利用率

目标是让一次真实 decode batch 的缺行计划在本机直接发起 READ，找出每行 584 B 时限制吞吐与 p99 的环节。优先级按以下顺序执行。

1. **P0 为已授权的 DS Client 单边 READ**。先建立裸机上限与逐 WR 正确性对照，再测同进程、同一会话、同一调用内的多 SQ 补发。授权或拓扑失效时终止本批，重新获得有效引用后才能重试。首次绑定、续约、封页、释放和 P/D 交接另计。
2. **A Worker 代理 READ** 用于普通信任域和分解本机 RPC 成本。保持相同源、目标窗口和精确字节。不给 Client 暴露未授权的物理范围。
3. **远端 WRITE 仅作反证和备选**。B 端分别做离散 SGE 直接写连续窗口、先在 CPU 打包再连续写。只有精确 READ 在匹配资源下持续受限，且计入请求、排队、处理、通知和回收后仍有明确收益，才考虑在明确选择的负载启用。禁止自动切换，禁止在部分 READ 已发出后混用另一条路径。

## 版本和证据边界

| 仓库 | 独立分支 | 起点和适用范围 |
|---|---|---|
| onload_tests | `codex/bw10-read` | 从 `b4c0c850` 继续。两端锁同一 SHA，记录本地补丁。新脚本在 `docs/compat/pd-snapshot` |
| DataSystem B089 | [codex/bw10-read-b089](https://github.com/bitianyuan123/yuanrong-datasystem/commit/20124679940b5cd005cefd06351019dc51a0c252) | `20124679940b5cd005cefd06351019dc51a0c252`，BW9 起点 `d81f5533e`。现场只跑本版 |
| DataSystem 主线适配 | [codex/bw10-read-mainline](https://github.com/bitianyuan123/yuanrong-datasystem/commit/6a03b664eb57cb358d6f4fb1112856cee46480b4) | `6a03b664eb57cb358d6f4fb1112856cee46480b4`，BW9 起点 `c3320b6a5`。仅开发环境 |

[部署版本脚本](../pd-snapshot/bw10-checkout.sh) 固定框架与 DS。保留 BW9 的 `checkout.sh` 和旧服务，完成 BW9 后再切换新目录。现场 UMDK 可以是与设备匹配的不同发行版，与 DataSystem 发布号分开记录。此次未要求更换推理框架或新增常驻进程。

[电组网 BW8 复算](bw9-results.md) 中，裸单设备 WRITE 从 1 到 13 个源 SGE，11.68 变为 11.30 GB/s，BALANCE 则从 0.73 变为 6.43 GB/s。两条路径受限因素可能不同。旧表 t9070 的 24.71 GB/s 是两流数值之和，在等载荷假设下共窗上界只有 23.43 GB/s。旧表不能决定新分支默认配置。BW9 正在执行，以下计数来自源码与 mock，尚无 BW10 现场提速结论。

## 两个 KVAF 调度对照

对照 [KVAF 历史记录](bw7-kvaf.md) 和本地 `kvaf_boostkit@7209193` 的 `access_operator/algorithms/get/direct/urma_aiv/include/batch_get_schedule.h`、`kernel/execute_batch_get_aiv.asc`、`runtime/src/cpu_pull_urma.cc`。历史 656 B、8192 个 miss、两核各两队列、两个 FE 的 Direct 平均 139.717 µs，即 38.463 GB/s，最短 119.164 µs 对应 45.097 GB/s。相同字节量、均值与最短值要分开。584 B 要达到 40 GB/s 需 68.49 M 行/s，656 B 仅需 60.98 M 行/s。FE 数和物理端口数分别验证。

[探针入口](../pd-snapshot/urma_sparse_probe.c) 在计时前准备注册区、索引、SGE、WR、线程与每条 SQ 的发送 JFC。[调度实现](../pd-snapshot/bw10_schedule.h) 在 CPU 上复现平衡分片、组序、轮转和等待规则。以下均按一个设备、8192 行、一行一个 READ 计。

| 模式 | 工作分配 | 提交与等待 | 单批预计 post / 成功 CQE |
|---|---|---|---|
| `base` | 每条 SQ 取固定连续计划片段 | 各 SQ 独立推进，复用 BW9 调度 | 作为相同链长、组宽和队列配置的对照 |
| `aiv` | 2 个线程各 4096 行，各有 2 条 SQ。128 WR 为一链，按链轮换 | 每线程每组 512 WR，各 SQ 每组 2 链。连续发两组，等最老组的所有参与 SQ，释放该组再补一组。线程互不等待 | 64 / 32。逐 WR 对照为 64 / 8192 |
| `pull` | 单线程 4 SQ，逐行轮转。每 SQ 每波 1024 WR，32 WR 一链 | 逐 SQ 发完本波所有链，轮转起始 CQ，等全部完成再发下一波。8192 行共两波 | 256 / 8。逐 WR 对照为 256 / 8192 |

```text
AIV    issue(G0) → issue(G1) → wait_all(G0) → issue(G2) → wait_all(G1) → ... → drain
Pull   issue(SQ0..3, W0) → poll_round_robin(W0) → issue(SQ0..3, W1) → drain
```

`bw10_row` 重排的是 WR 描述符，目标地址保留原始行序。`bw10_post` 在每次发布前检查组内预算和环形缓冲复用距离。`bw10_poll` 按 SQ、方向、序号、状态确认完成，`bw10_wait` 维护组边界。最后不足一组时按实际参与链收尾。限原生 CTP、独占 SQ、固定回放、单个远端源、整链均分，行数须为 `J×L` 的整数倍。非均分、变化 TopK 和共享队列仍用常规路径。AIV 额外预留 SQ 空位。小批 256 行不可能同时占满 2048 WR，在报告中标注实际链数。CPU 未复制 AIV 向量编码、片上局部存储、NPU 端 DMA、源表容量或多 FE 拓扑。Pull 的固定回放复用预制计划，真实多波构造与缓存成本需另测。

### 组尾完成的适用条件

在 `--exclusive` 且通过裸设备、RM/CTP、非 bonding、无乱序、独立 JFC 检查后，比较 `--order-group K` 与 `--cqe-group K`。两者都设 `comp_order=1`，组尾强放置序，多条 WR 时组尾带 fence。前者逐 WR 完成，后者仅末项 `complete_enable=1`。每条 SQ 独立确认，不允许一条 SQ 的 CQE 推断另一条。AArch64 在取数前执行读屏障。组宽为 `链长 × K`。必须同时报告实际 CQE 和推断 WR，成功尾项没有给出前序每条状态。

对照 [UMDK 与内核源码路径](bw8-design.md) 和 [隔离 provider](bw8-provider.md)。普通链已批量发门铃，软件 post 次数不能直接当硬件 DB 次数。`--template` 单独对照预编码路径，只允许匹配的私有 provider，不安装为系统库。在相同调度下比较普通提交、模板、逐项通知、尾通知。BW10 参考调度禁止合并不同组的门铃。BW9 的 DB 合并仍可在 base 单独试验。

真实共享 JFC、bonding 重分流、部分 post、前序错误、队列冲刷和超时晚到均可能破坏“最后成功即全部成功”的假设。DataSystem 仍拒绝 `DS_NATIVE_READ_CHAIN_CQE=1`。仅对软件唤醒分组，保留逐 WR 状态与释放凭证。现场若出现错误、重复、漏项、尾项提前或数据污染，停用该组尾配置。异步转移未确认终止前不得复用缓冲或发布数据。

## 真实 DataSystem 路径

```text
P/D 交接 → 本地页表及切片授权 → 预绑定物理租约 → 连续 decode
TopK → HBM 驻留检查 → 缺行清单 → SDK indexed 入口 → 精确 Piece[]
    Client   → 本进程 PostNativeReads → B 已注册源 → A 已注册窗口
    Worker   → 本机 RPC → A Worker PostNativeReads → 同一目标窗口
逐 WR 完成 → 验证范围与状态 → 行地址映射 → GPU gather → attention
```

客户端的本地索引命中须以本批的新增计数为证，`rpc_calls / binds / refreshes / rpc_write_batches` 均为零，预绑定另计。没有计数的版本用 SDK、Worker 和进程采样交叉检查，缺项保留未知。Worker 代理单列本机 RPC。数据读完仍有共享窗口交付及 H2D，H2H 成绩不能替代 GPU ready 或模型 TPOT。

| 调用点 | 输入与处理 | 输出和约束 |
|---|---|---|
| `fast_transport_manager_wrapper.cpp` → `Build` | 已授权源、目标容量、切片、精确区间。紧凑计划不合并间隙 | 每 rail 的 `Piece`、链宽、有效 SQ 数、实际 fanout。默认旧路径 |
| `PipelineConfig::Select` → `RunPipelines` | 一条活跃 rail、固定 SQ、至少两个提交者。按完整链划分，每个任务独占自己的片段、SQ 子范围和深度。B089 按 Jetty 子区间选队列，主线继续走原生队列池 | 单次 SDK 调用内的 TBB 任务。每个任务独立 post、回收任意就绪链、补发。分配不丢余数，不增加总额度。多个任务间没有每一轮统一等待 |
| `native_read_submit.h` / `native_read_plan.h` | 隔离 TBB 任务组，共同超时截止，按 SQ 和共享 CQ 申请额度。收不到额度先推进已有请求 | 共享取消标志与在途计数按链更新。失败停止新增，所有已接受前缀走回收。未确认的 DMA 保留租约、窗口和额度 |
| `native_read_trace.h` → `QueueCapture` | 同一进程时钟记录 post 开始、返回、首末 CQE、逐项时间差与软件回收 | 每批每 SQ 的占用、供给间隔和首尾开销。多线程 CPU 相加，post/wait 取最后结束任务的统计，不能从中扣除所有线程的等待 |

`DS_NATIVE_READ_SQ_PIPELINE=1` 配合 `SUBMITTERS=2..8` 且不大于 `JETTIES`，固定计划，`READY_FIRST=REFILL=GROUP_WAIT=1`，`POST_BURST=REAP_BURST=1`，关闭 `AUTO/JETTY_AUTO/FAIR_SHARE/RAIL_PARALLEL`。短名均有 `DS_NATIVE_READ_` 前缀。`SQ_MIN_PIECES` 是拆分后的 Piece 门槛，默认 0。低于门槛、只有一条有效 SQ 或多 rail 时沿用原调度，原调度仍可并行提交。`[URMA_NATIVE_READ_SQ_PIPELINE] active` 采样核对实际选择。预期并发要同时查 `parallel_overlap_groups`、`peak_posters`、实际 Jetty 和线程 CPU，不能仅凭开关认定。生产默认关闭新流水，具体启用阈值由 4×64、16×64、1×8192 及独立保留集决定。

## 可选 WRITE 对照

A Worker 仅在显式设置 `DS_NATIVE_READ_RPC_WRITE_MIN_RUNS` 后走远端 RPC。B 的 `worker_worker_oc_service_impl.cpp` 将离散源按目标偏移拆为连续窗口。`packed_multirail.h::SubmitRailPipeline` 预填每 rail 的多个槽，`WaitAny` 返回完成槽，逐 WR 验收，再立即补发该槽。部分提交、未知 token 或超时停止发新链，清理所有活跃槽。计入请求至可见的全程。异步仅覆盖同一 RPC 内部，未引入每链一个 RPC。其他路径保持原语义。

| 限制 | 默认 | 对照上限 |
|---|---:|---:|
| `--hisparse_packed_sge`，每 WR 本地源片段 | 13 | 13，受 provider/队列能力限制 |
| `--hisparse_packed_chain`，每 post 的 WR | 20 | 64 |
| `--hisparse_packed_post_sge`，每 post 的片段 | 256 | 832 |
| `--hisparse_packed_pipeline`，每 rail 未回收链 | 1 | 8，受额度约束 |

8192 个独立源、每行 584 B、无附加拆分时，`13/20/256` 每批有 32 次 post、640 WR。`13/64/832` 预计 10 次 post、631 WR。每 WR 一个连续远端目的。增加本地源 SGE 会增加 WQE 编码和 SQ 存储，不能只看 WR 降幅。未收到实际 `peak_depth>1` 的样本只证明启用了配置。

[CPU 打包对照](../pd-snapshot/bw10_pack.h) 仅在裸探针运行。B 每轮把同一随机索引的行复制到独立的连续区，写屏障后 1 个源 SGE 发送 13、64 或 112 行。112×584=65,408 B，共 74 WR，链长 32 时 3 post。每轮另有 4,784,128 B CPU 复制和相应读写流量。`pack_ns + transport_ns = elapsed_ns`，报告 `pack_cpu_ns` 和总 CPU。固定窗口、单线程单 SQ 与 `read-batch`、`write-batch-g1/5/9/13` 对照，不可把纯传输段或预先打包的成绩用于决策。这组没有 DS RPC 成本。

## 观测和试验判据

- [矩阵](../pd-snapshot/bw10_cases.py) 分别固定总深度改变 SQ 和线程，固定 SQ 改总预算，固定有效预算改 JFS/JFC，固定每组 WR 数改 post 宽度。`T≤J`，J 条 SQ 不代表 J 个物理口。单设备最多 8 SQ，探针总预算可测至 32768。实际可用量取计划、软件额度、注册资源、队列容量和硬件能力的共同限制。深队列仅在批次足够且上游持续供给时有效。`bw10_caps.py` 预检静态设备能力，未知字段需查实际建队列结果。
- 裸探针 `--stats` 单列诊断。`Σ pending_wr_ns / 外包时间` 为软件已提交、未观察完成的时间加权 WR 数。活动 SQ 均值按 SQ 活跃时间加权。分母取总预算得到填充率。`starved_ns` 只统计仍待发时软件待完成数归零到下一个 post 返回的间隔，首发另记。`max_group_skew_ns` 是组内不同 SQ 观察完成的最大偏差，包含轮询顺序。组尾模式把前序 WR 计到尾项，可能高估物理在途。
- DS 单独开启 `TRACE=QUEUE_STATS=1`，用 [bw10_queues.py](../pd-snapshot/bw10_queues.py) 复算。`held_wr_ns` 从 post 返回到软件回收，`cqe_lo/hi_wr_ns` 用门铃发生于 post 调用内给出到软件观察 CQE 的积分界限，`gap_ns` 取上一个已知末 CQE 到下一次提交开始之间的空隙。它与裸探针的终点不同。未取得设备计数器时，以上都不能证明硬件队列空闲或包在链路的真实时间。
- 逐层查证。加深预算后均值不升，先查链数、额度、缓存、供给和等待。均值升且空档下降但速率不升，再看 CPU/行、轮询核、NUMA、地址工作集、大页和双端口计数。只有大包、连续小包和离散小包均有同一限制且具备计数器证据才判断链路瓶颈。时延以独立 batch 的 p50/p95/p99 及分段分布报告，吞吐取共用墙钟。诊断和排名分开。
- 现场按 [电组网任务](bw10-electric.md) 与 [光组网任务](bw10-optical.md) 执行。工具不允许外传数据，关键结论需有输入、配对编号、分子、分母和反例。

## 已完成的开发机验证

两种 UMDK 前端分别交叉构建 AArch64 探针。两版 DataSystem 的 URMA 相关变更做 AArch64 语法检查、无 UB 编译检查、主机 C++ 计划与会话测试。B089/主线计划套件分别通过 79/75 项，真实 TBB 加模拟设备的额度竞争与截止时间用例在单核和双核两版共重复 400 次。packed 测试翻译单元已编译，独立回归仅运行可脱离完整 Worker 链接的集合。两套 SDK 各通过 191 项本地测试。探针与矩阵 14 项通过 ASan/UBSan，含错序、超时、部分提交、尾通知错误、复制污染与边界检查。两端九种代表计划已核对形状哈希。开发机没有 UB、GPU 或 NPU，未完成全量 DS 集群链接部署，未测真实 CQE 顺序、物理带宽、推理 p99 或 TTFT/TPOT。

在编译了 mock 的机器上，从 `docs/compat/pd-snapshot` 目录执行以下命令可复现调度和队列检查。`PROBE_DIR` 是 `build_urma_tail_probe.sh` 的输出目录。完整扫描共 135 个参数组合，按单个进程执行缩小工作集的发起侧逻辑。多设备计划仅对照各进程形状，不模拟物理互联。

```bash
HS_BW10_SWEEP=1 HS_BW10_TEST_BIN="${PROBE_DIR:?}/sparse_test" \
  python3 -B -m unittest test_bw10_probe test_bw10_matrix
```
