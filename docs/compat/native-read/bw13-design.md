# BW13　一个 Worker 的多队列 READ 如何回收完成

**先确定最慢环节。** BW12 在一个 SDK 调用内增加多设备和发送线程，却把同一上下文所有发送完成交给一条 JFC 和一个轮询线程。8192 行、每行一个 WR、每秒 71 GB 的有效载荷要求每秒处理约 1.216 亿条完成。若两设备均分，每个线程仅有 16.45 ns 处理一条，包含 provider、分发、原子更新和通知。这个预算提示单消费者存在风险。71 GB/s 来自光侧两个原生进程，BW10 没有同配置 DS 的完成线程样本，仍需实验确认哪一步先达到上限。

[逐项结果与档案位置](bw13-results.md) · [UMDK、UDMA、KVAF 和故障语义](bw13-ordering.md) · [试验清单](bw13-common.md) · [裸 URMA](bw13-raw.md) · [单会话 DS](bw13-session.md)

## 从证据到实现

| 证据 | 判断 | 可推翻判断的试验 |
|---|---|---|
| 光侧两个进程的 584 B 流，逐项通知仍达 70.24–71.29 GB/s。一次 poll 约 64 条，原配置约 2.8 条 | 轮询批量、可用在途数与队列调度可能比 CQE 数更重要 | 固定每 SQ 在途、顺序和通知，分别改变 poll 上限、JFC 数、每线程管理的 SQ 数 |
| 光侧双组流水改组尾后 24.253→20.345 GB/s，Pull 为 16.384→20.655 | 组尾改变了可见进度、补发节奏和空查次数。相同优化在两种调度中效果相反 | 逐 SQ 分开计实际完成、推断 WR、断供和最晚组完成。再看连续流与排空批的差异 |
| 电侧单会话大批 p50 2184→1429 µs，小批 151→194 µs | 调大链和增加 Jetty 有固定成本，小批可能反而多 post | 固定轨迹和额度，依次改链、J、线程数 T、JFC 数 K。单独保留 J1，小批串行阈值只改提交者数量 |
| 电侧 8192 行裸读约 424 µs，SDK 最优约 1.4 ms | 两组输入、调度和计时范围不完全一致 | 先对齐行集合、地址、NUMA 和实际 WR。分开测准备、post、在途、分发、等待者恢复和返回。不能直接相减归因 |
| 光侧裸流 profile 中 post_one_wr 与 poll_jfc 约占 39.7% 与 33.7% | 发端和完成端都有改进空间，样本来自短 stock 诊断 | 在最快和退化配置分别采样，不把旧样本比重外推到 DS |

## 开发和运行视图

| 版本 | 起点 | 本轮代码 |
|---|---|---|
| DataSystem B089，唯一现场版本 | `72fb0d03d` | [codex/bw13-completion-b089 · 94f58a3cc](https://github.com/bitianyuan123/yuanrong-datasystem/commit/94f58a3cc38c5c5e3fde0cf5a2f6234646717200) |
| DataSystem 主线兼容，仅开发机 | `99702c2cd` | [codex/bw13-completion-mainline · 7995a9054](https://github.com/bitianyuan123/yuanrong-datasystem/commit/7995a90549cbf0b2f631d27517a2ced433b9c9ab) |
| onload_tests | `70244e8` | `codex/bw13-completion`，按现场任务中的固定提交检出。其余版本见[检出脚本](../pd-snapshot/bw13-checkout.sh) |

D 是推理进程，A 是同机 Worker，B 维护远端 KV。沿用 BW12 的 PageSlice、请求租约、预导入远端段、Compact 计划和双注册窗口。不改变对象格式、协议和可见性。D 直读和 A 代理复用下图中间部分。每一层只提交一个 batch，冷行读取不额外请求 B 的元数据。

```text
D  indexed rows ── Client direct ──────────┐
D  indexed rows ── one local RPC to A ────┴─ UrmaReadRanges(spans, localBase, localSize)
    PackedRail(r).PostNativeReads(endpoint, pieces, n, submitted, posts)
        SQ[lane].jfs_cfg.jfc = SendJfc(shard)     READ B.registered → A/D.window
        post WRs with user_ctx                   kick Poller(shard) if spin=2
    ServerEventHandleThreadMain(shard)           one thread per JFC
        PollJfcWait → CheckCompletionRecordStatus(status, local_id, user_ctx)
            DispatchRun / DispatchBatch → CompletionGroup::CompleteMask
            NotifyPolled → event / failure / legacy callback
    WaitNativeReads → drain + visibility barrier → return window to D → GPU gather
                    ↘ incomplete or late DMA → retain lease and isolate destination
```

- `src/datasystem/common/rdma/urma_resource.cpp`、`.h` 负责上下文、队列和 Jetty 生命周期。R 个上下文各建 K 个发送 JFC，编号 0 沿用原 JFC 并保留接收。B089 按 `lane % K` 绑定，主线按发送 Jetty 创建次序轮转。绑定后核对 provider 返回值。接收 JFR 不随发送迁移。K=J 在单对端、J 条实际 SQ 各命中一片时达到每 SQ 一条发送 JFC。重连、多对端和主线动态建池要以实际映射为准。多个会话可共享，不能承诺物理独占或独立端口。
- `native_poll.h`、`urma_manager.cpp` 按上下文和分片建立固定的 CompletionPoller。每条 JFC 只被一个线程消费。线程持有完成集、错误集、定时、休眠通知和统计。优先复用原线程和 JFC 0。轮询线程启动之前安装所有分片。启用模式 2 时成功提交唤醒对应分片，空闲时限时自旋再休眠。ARM64 优先同设备 NUMA，轮询、提交、调用者分开，避免兄弟线程争用。热路径不创建新线程、不增加 KV 拷贝。新增成本为每上下文 K−1 条 JFC 及线程、栈、工作集与额外空查。B089 维持原共享完成额度，未借增大 K 提升在途上限。主线仍需关注 `CompleteActiveSendLane` 的锁和传统回调串行区。
- `native_read_routes.h` 在一批实际返回的成功记录中尝试 `DispatchRun`。至少 8 项、逐一验证 ID 严格连续，按 32 位路由块发布已观察的位。短批、乱序、有缺口或错误走原路径。未匹配 ID 返回普通事件处理。任何尾项都不能替其他项补位。逐项完成仍在，节省的是 CPU 组织位图和分发的部分工作。原 `DispatchBatch` 已能合并同块成功位，新增路径有额外扫描成本，需按命中比例和 ns/CR 决定去留。
- 每个线程只处理所属 JFC。不同线程通过原路由表及完成组同步，仍需保障等待者看到错误后再返回。关闭时先停止接收新业务、排空或隔离接受的工作，停止并唤醒轮询者，join 后释放 Jetty、JFC 和上下文。初始化失败回收已启动的线程。主线在无法安全销毁 Jetty 时连同额外 JFC 一并保留。局部失败不得释放不明状态的目的区或提交第二次 DMA。进程重启按原流程重新导入和授权，无新增持久化状态。
- `fast_transport_manager_wrapper.cpp` 与 `native_read_trace.h` 记录实际每条 SQ 的 shard。
- `indexed_bandwidth.py` 从已有 SDK 快照保存整个计时区间的计数起止值，缺项留空。`bw13_completion.py` 把启动配置、分片、线程、SDK 窗口、WR、post 和完成量关联起来。缺失、混批、额外批、分片错配、绑核失败或全部 SQ 未实际参与时，不能声明完成多队列验收。

## 三种聚合应分别验证

1. WR 链一次 post 多条 READ，减少调用次数。连续源区间才有合并空间。保持 584 B 精准行，不跨间隙扩读。链长不等于 doorbell 次数。
2. CQE 逐项生成、批量 poll、按位发布、整组唤醒。生产默认。可拆分 JFC 并行消费。高吞吐时预期减少单核饱和和队头等待，低负载时更易出现碎批、空查和跨核通知。
3. 每条 SQ 的组尾才请求 CQE。只在独占保序裸探针试验。`comp_order`、`fence`、`complete_enable`、`multi_path` 控制不同语义。UDMA 更新 SQ 消费指针不提供逐项错误证明。部分 post 可能根本没有尾项，flush、错误 CQE 的延迟与销毁清理也影响恢复。缺少错误传播和最后一次 DMA 的可证明边界时，DS 不能将静默项视作成功。裸探针新增每线程共享 JFC 与每 SQ 独立 JFC 对照，实际 CQE 和按组推断的 WR 分开报。主机双组调度仅模拟 KVAF 的提交节奏，CPU、设备、布局和可见性域仍有差异。

## 参数、观测和回退

| 开关 | 默认值和边界 | 诊断 |
|---|---|---|
| `DS_NATIVE_READ_JFC_SHARDS` | 1。K≤min(J,8)，R≤4。K>1 禁用 bonding、事件模式和 spin=1 | 每片一条 `URMA_POLL_CONFIG`，实际 CPU、pin_ok、队列覆盖 |
| `DS_URMA_POLL_CPUS` | 脚本分片时要求 R×K 个可用独立核，顺序 `shard * R + rail` | 与签发核、应用线程分离，确认 CPU 实际运行位置 |
| `DS_URMA_POLL_BATCH`、`DS_URMA_POLL_SPIN` | 0 沿用原批量，覆盖 1–64。spin=0 原模式，2 定向通知 | 同批查看空查、满批、poll 次数、运行等待、睡眠和 CPU |
| `DS_NATIVE_READ_CQE_RUNS` | 0。显式设 1 才尝试连续 ID | `run_cqes/cqes`、dispatch_ns/CR、失败和回退 |
| `DS_URMA_POLL_STATS` | 0。诊断设 1 | 按 rail/shard 区分的 `URMA_POLL_TOTAL`，用两个快照的差值，分母为该进程该 JFC 收到的全部 CR |
| `DS_NATIVE_READ_TRACE`、`DS_NATIVE_READ_QUEUE_STATS` | 诊断同开，正式均关 | `URMA_NATIVE_READ_QUEUE` 和 `URMA_NATIVE_READ_ROUTES`，核对时间窗、实际 SQ、首发偏差、空档与有效在途 |

按[电侧](bw13-electric.md)或[光侧](bw13-optical.md)独立执行。先用原配置和 K=1 做 A/A，再做同二进制 ABBA 两组以上。区分固定提交资源与固定总核数两种成本。只在提升超过漂移、小批 p99 和每行 CPU 可接受、故障与留出集通过时保留。开关均在进程启动前设置，回退先排空退出，恢复 K=1、runs=0、spin=0、batch=0 和原 CPU 列表。若仍异常回原 BW12 目录和原二进制。

## 本地验证范围

- 两套 SDK 分别执行 `python3 -B -m unittest discover -p 'test_*.py'`，使用已构建 CPU 探针、参考 SDK 和单线程 BLAS，各通过 238 项。NumPy 2.4.6 下 `large_random --pattern random` 两个种子均只生成一次调用，首批摘要前缀分别为 `68c388ba` 和 `01338940`。同时修复计时后内容复验覆盖线程 CPU 统计、统计开关字符串误判和数值序列化问题。
- C++17 定向编译和执行 `native_read_plan_test.cpp`，B089 91 项、主线 84 项。三项新增配置、成功位和并发错误隔离测试各重复 100 次。两版 AArch64 生产头语法检查覆盖 `urma_manager`、`urma_resource`、`fast_transport_manager_wrapper`，另查禁用 UB 的 wrapper。两版 `python3 -B scripts/ai_context/validate_module_metadata.py` 和 `git diff --check` 通过。
- 参考 UMDK B089、B131 头和资源源码交叉构建 ARM64 探针。CPU mock 和 ASan/UBSan 覆盖交错、跨组、轮换及错误路径。用 `audit_bw10.py` 复算两份原始归档与仓内 CSV 逐字节一致。
- 开发机没有 UB、GPU 或 NPU。未运行完整 DS 双机服务、真机多 JFC、设备异常、端口归因、真实推理及性能回归。BW13 无硬件提升实测值。
