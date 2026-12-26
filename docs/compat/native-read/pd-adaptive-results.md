# 历史对照 · B089 自适应流水与紧凑 READ 提交

以下是 `delivery-b089-adaptive.log` 的历史判断。常驻索引已完成新一轮现场验证，详见[最新复核](pd-512-results.md)。

本次现场归档把同一形状的样本从 8 个增加到正反序各 512 个。**单批先合并，长链按需增加在途深度**有充分的现场依据。对 4×64，旧 SDK 在深流水下的剩余大头已经转到原生调用以外，最慢一批还要排查 Python 回收及调度干扰。新开发的页表、提交和完成计时尚未通过现场验收。以下分别列出真机、开发机和待验证的结论。

## 1　现场到底计了什么

现场版本为 B089 `8d94ed285e`。`adaptive_decode.run` 从四个已获得 P/D 授权的请求取前 N 个，每个请求有 128 张 C4 页。每行 576 B 数据和 8 B scale。离散轨迹每个 miss 落在不同逻辑页上。`shared_decode.plan_step` 创建输入、参考字节和页内区间，调用 `measure` 前已完成。旧路径从准备好的区间列表开始计时，到进程拿到可用的 DRAM 租约为止。生成轨迹、结果序列化、字节比对、归还、H2D、attention 和封页不在此 wall 内。D CPU 是进程 CPU 时间，Worker 另计。新 `row_decode.measure` 从缺行矩阵开始，包含原生选页、索引和计划。两个年代的绝对值不能直接相减作新版本收益。

`delivery-b089-adaptive.log` 的文件摘要为 `58c921d4458f0e2e434603a2c4ffdaa0a0a05db32bc60ef4ae7a747ab9a680d6`。归档共 10 节，其中 JSONL 包含正式 48、筛选 72、共享会话 30、单变量 42、GC 60 行。用 [审计脚本](audit_adaptive.py) 检查组合、载荷、调度深度、共享会话 RPC 和完成数，重建 [48 组正式汇总](adaptive-formal.csv)。汇总没有逐步轨迹、原始调用栈和独立的 A/B 端口流量，无法重算分位数或配对置信区间。

### 双机 Worker 代理，单线程

表内均为同轮 wall p50，单位 µs。斜线前为正序，后为反序。legacy 把区间展开，grouped 改为按父对象分组输入，二者在途深度为 1。deep 固定深度 4。auto 上限 4，每批独立选取。四组 chain 均为 16。

| 请求 × 每请求 miss | 字节 | legacy | grouped | deep | auto |
|---|---:|---:|---:|---:|---:|
| 1×1 | 584 | 397 / 447 | 382 / 416 | 389 / 439 | 377 / 421 |
| 4×1 | 2,336 | 458 / 517 | 441 / 467 | 445 / 509 | 430 / 474 |
| 4×8 | 18,688 | 953 / 1,042 | 885 / 930 | 729 / 801 | 719 / 765 |
| 1×32 | 18,688 | 959 / 1,052 | 879 / 940 | 701 / 840 | 705 / 747 |
| 4×16 | 37,376 | 1,459 / 1,605 | 1,362 / 1,419 | 1,035 / 1,144 | 1,019 / 1,065 |
| 4×64 | 149,504 | 4,757.8 / 5,180.5 | 4,427.9 / 4,569.8 | 3,008.2 / 3,259.9 | 2,973.9 / 3,083.3 |

- 4×64 的 grouped 比 legacy 快 6.9% / 11.8%，deep 比 grouped 再快 32.1% / 28.7%。auto 相对 legacy 降 37.5% / 40.5%，相对 deep 仅降 1.1% / 5.4%。主要收益来自允许多链在途。8 样本时 grouped 变慢、小载荷 deep 明显变慢的判断均被推翻。
- auto 每轮 1×1、4×1 各 512 批选深度 1，其余均选 4。`auto_striped=0`，全部形状 `credit_stalls=0`。没有测到跨口条带收益，也没有证据支持简单扩大队列或抢占更多 CPU。每批 149,504 B 除以中位时延仅约 48–50 MB/s，是离散有效载荷的完成速率，不能当作物理链路峰值。
- 4×64 的 p99 分别为 legacy 10.562 / 18.947 ms、grouped 9.610 / 9.879 ms、deep 8.509 / 14.567 ms、auto 10.061 / 9.527 ms。auto 只在一轮的 p99 优于 deep，不能称为稳定尾延迟赢家。
- 每轮 3,072 步 D 进程 CPU 从 legacy 2.77 / 3.06 s 降到 auto 2.28 / 2.33 s。A Worker 对应 1.75 / 2.06 s 与 1.85 / 2.02 s，含启动与就绪期，无法断言 A 的 CPU 同样下降。现场归档把 RPC 写成 `8·cycles`，与六形状且每步一次代理调用的测试定义不符。正式 JSONL 没有逐步 RPC，按已记录的计数和脚本约束分列，不外推出该轮总数。

### 权限、缓存及并发边界

| 对照 | 实测 | 可用结论 |
|---|---|---|
| P/D 热读 128 批 | 1,024 区间，299,008 B。Worker 128 次 RPC，可信 Client 0 次，两者均无新 BIND | 本地页表、逻辑许可和物理读租约在会话有效期内复用。代理保留本机 RPC |
| Client 冷页与封页 | lazy 131 次绑定，预取 32 后 99，全预绑 129 后还需 2。封页回授后热段为 0 | 预绑成本移到准入，新增两页需要写端确认。归还后 dropped=131，held、grant_sets、resident、pending 均清零 |
| 4 请求冻结历史页 | gather_host p50 从 24.8–26.7 ms 到 64 MiB 映射的 9.6–11.5 ms | 沿用映射。注册、复制、提交各自贡献尚未隔离 |
| 单变量大载荷冻结组 | 深度 1/2/4 的六段 p50 中位约 21.4/20.3/20.0 ms | 数据量约 2.4 MB，增益约 6.5%。链长 32 没有稳定额外收益，A CPU 可能变高。保留逐链补发和分组等待 |
| 同一 D 会话，深度 2、A 上限 4 | 4×1 的 batch 418/461 µs，sharded 588/569 µs。4×16 分片快 45/79 µs。4×64 从 3637/3662 降至 2852/2916 µs | 大批分片在此配置快 21.6% / 20.4%，代价为 128 步 128→512 次代理 RPC。小批优先单次合并，真实 forward 默认仍为单线程 |
| A 与 D 并发配置 | A 上限 1 时乱序控制被拒，A 上限改为 4 后通过。部分多调用者组峰值为 3–4 | 不放宽序列号和会话校验。要证明传输重叠还需要下文的 CQ 时间证据 |

这组共享会话实验只验证脚本多调用者。它与单线程 auto 的深度、上层计划、RPC 数和计时入口不同，不能据此将 150 KB 作为所有机器的固定分片阈值。现场尚未完成框架共享层、真实模型 TTFT/TPOT、10 GiB 高并发、HSP3/HSP4 配对、三种写入确认、异常恢复、多物理口及可信 Client 正式性能矩阵。实际测试未提供现场代码补丁。

## 2　从 p50 和 p99 分别找原因

| 正序 4×64，µs | wall | SDK 原生段 | wait | post | D CPU | 原生段外 |
|---|---:|---:|---:|---:|---:|---:|
| legacy | 4758 | 2995 | 1717 | 273 | 2661 | 1764 |
| grouped | 4428 | 2696 | 1852 | 393 | 2111 | 1732 |
| deep | 3008 | 1249 | 425 | 371 | 2090 | 1759 |
| auto | 2974 | 1243 | 426 | 359 | 2060 | 1731 |

最后一列来自现场逐步残差汇总。每列独立取 p50。wait 和 post 属于 READ 内部，不能再与 SDK 原生时间相加。auto 的 wait 比 legacy 少约 1.29 ms。原生段外仍约 1.73 ms，须先减少切片遍历、Python 租约和分配，再定位控制面。`_slice_reads` 在旧路径为每个逻辑页生成子租约、区间和视图，4×64 可有 256 份。新索引把这部分合成一份窗口和一批授权。现场脚本的 `measure` 并不逐项区分这些成分，无法给出它们各自的实机占比。

4×64 auto 的两次正式轮和一次 perf 诊断均有 16/512 步原生段外时间超过 5 ms。现场先 collect 和 freeze 再提高阈值，测得 p50/p99 为 2.705/3.034 ms，超 5 ms 步数归零。先清理冻结再停用 GC 的两次 p99 为 3.422 和 2.963 ms。legacy 即使关闭 GC，p99 仍有 7.407 ms。旧诊断 JSONL 内部分位字段标为 `_us`，值却按毫秒保留一位，小数 3.0 对应约 3 ms，`wall_max_us` 仍为 µs。这里引用 `data-summary.md` 第 4 节与正式轮交叉核对后的数值，未对混合字段整体乘 1000。

这些干预说明长尾对回收策略敏感。它们同时改变了存量对象、代际状态与触发阈值。**不在 SDK 或长驻框架进程中冻结、关闭 GC 或修改默认阈值**。现场 perf 样本为进程 5.88 s、task-clock 4.42 s、122,261 次上下文切换、905 次迁核、4,019 次缺页、IPC 2.64，且主机负载较高。汇总不足以指认哪次切换对应慢步。新回放单独改变阈值，在独立诊断轮用 `gc.callbacks` 记录与各阶段相交的停顿、代际、RSS 和分配块趋势。计时边界不含核验，GC 发生在核验或日志输出时另列。回放结束及异常退出都恢复现场解释器原设置。

## 3　部署和调用变化

每个进程仍各自持有映射和授权。`HiSparseStore` 不把请求级元数据复制到每个 WR。下面是 4×64 的固定分散例子。数字为这个输入的计数，其他布局、共享前缀或同页相邻行会改变合并结果。

```mermaid
flowchart TB
  A["vLLM / SGLang"] -->|"export miss rows"| B["int64 rows[256]"]
  B -->|"PlanIndexedRows"| C["Select · Snapshot"]
  C -->|"grant id + offset"| D["Build · Compact"]
  D -->|"8 keys / 512 ranges"| E["ReadNativePlan"]
  E -->|"Worker · NativeReadRpc"| F["PreGet · AppendIntervals"]
  F -->|"GetReqPb"| G["A Worker"]
  E -->|"Client · PullNativeRanges"| H["Execute"]
  G -->|"Execute"| I["UrmaReadRanges"]
  H -->|"borrowed grants"| I
  I -->|"completed == wrs"| J["ReadLease · 149504 B"]
  J -->|"gather + fence"| K["HBM"]
  K -->|"release"| L["unpin + return window"]
```

| 处理点 | 输入与处理 | 输出和约束 |
|---|---|---|
| `HostPlanExporter` 和 SGLang 页源 | 已导出的 counts、src、dst 和请求槽。有效长度一致且达到数组阈值，直接按列填充连续 int64；vLLM 还要求无需请求重排、无负地址 | 省掉 mask、nonzero 和中间选取数组。变长、重排等保留原语义，计 `uniform_miss_plans`。仍有设备计划导出的依赖 |
| `Select / Indexed::Snapshot` | 稀疏页号哈希查表。目的容量小于等于 4 倍输入行数时用数组查冲突，否则用稀疏表。锁内将授权指针去重、校验 live 位并保存授权序号和偏移 | 同一目的不接受不同源。只按不同授权保活，锁外映射到父键，不跨 I/O 持锁。共享键可合并字节，不能跨请求复用权限 |
| `Build / Compact` | 对每个选中行按布局计算段。C4 源偏移为页内 `576r` 和 `36864+8r`，加上切片在父对象内偏移 | 精确并集和按原目标顺序排列的 spans。保留 10,000 区间、每键 256、64 MiB 和有效长度检查 |
| `ReadNativePlan` | 以前先生成 512 个带字符串的 ReadParam，再还原父键。现在直接消费同一份 `keys/sizes/ranges`，检查分组、重复、重叠、总长度和溢出 | `DS_NATIVE_READ_COMPACT_PLAN=0` 可按进程恢复展开模式。只改变行计划提交。普通 Get、物理权限和 HSP4 保持原语义 |
| Worker 代理 | `NativeReadRpc` 在同步 Get 生命周期借用计划，`AppendIntervals` 填充原 `object_keys/read_interval_counts/read_offset_list/read_size_list` | 仍为 v1 编码，一次本机 RPC。A 校验会话、分配 SHM 并向 B 的已授权源发 READ |
| Client 直读 | `PullNativeRanges → Execute` 在已预绑定的会话查 `bindings[key]`。按 `grant.size` 复查每段 | 授权有效时不经 A。缺绑定、换代、撤权和隔离仍走控制逻辑。绝不从任意地址直接读 |
| `reserve_plan / acquire_plan` | 独占窗口同步返回，取消每批没有等待者的 Future、共享字典项和二次租约。旧切片读共享同父对象的释放锁 | 活跃计数覆盖引用归还。满窗提交前可拒绝，已提交后失败不重读。回调即使抛错也只扣账一次。可合并的普通读取仍共享 Future |
| `UrmaManager` | 按当前链长初始化 WR 和 SGE，组内共用完成组持有的 peer 地址和实例字符串 | 每个 WR 仍有独立完成和失败处理，未排空保留目标与源。没有削减硬件 CQE，未改变数据内容 |

vLLM 共享层首层读取失败时，清除本微批对应的缺行计划和各层 staged 状态，阻止同一 forward 的 follower 重放失败 READ。可恢复错误在下一次 forward 重判驻留。SGLang 的故障测试现在覆盖真实 scoped 与 native 提交点。映射内核改用 `tl.where` 和定长 `tl.static_range(GROUP)` 加有效行保护，避开 Triton 3.3 解释器的布尔反转和动态 range 问题。vLLM 的 `test_pd_worker_cold_and_seal` 可在缺 pydantic 时直接装配 Worker 快照，不能代替 Request 和 Scheduler 路径。

## 4　把长尾拆到提交、轮询和唤醒

```mermaid
sequenceDiagram
    participant D as Decode
    participant A as READ issuer
    participant Q as JFC poller
    D->>A: ReadNativePlan
    A->>A: PostNativeReads / credit admission
    A->>Q: post_jetty_send_wr
    A->>A: WaitNativeReads
    Q->>Q: poll_jfc / CheckAndNotify
    Q-->>A: NotifyAll / CompleteReadGroup
    A-->>D: Window + NativeReadReplyPb
```

代理在 A Worker、直读在 D 设置 `DS_NATIVE_READ_TRACE=1`。计时版关闭，诊断版另跑。Client 汇总成功批次的增量，默认不取每链时间戳。新 proto 只加可选统计项。缺计数拒绝声称已获得新证据。

| 字段 | 定义 | 用途 |
|---|---|---|
| `trace_chains / posts` | 完整采到最后一个 CQE 的链 / 成功 post | 必须一致。`trace_wait_ready + trace_wait_pending = trace_chains` |
| `trace_post_call_ns`、`trace_credit_wait_ns`、`trace_lane_acquire_ns` | provider 调用、额度等待、发送槽获取 | 分别核查提交和背压。B089 没有主线的发送槽时，不把零值解释为无竞争 |
| `trace_post_to_poll_ns`、`trace_poll_to_notify_ns` | post 返回至读到最后完成的 poll 返回、poll 返回至通知前的观测点 | 包含设备、轮询间隔和批内处理。`trace_early_cqe` 对应 poll 返回早于 post 返回的情形 |
| `trace_pending_ns`、`trace_notify_to_return_ns` | 已进入等待但通知未到的时间、等待入口与通知取较晚者至返回的时间 | 完整覆盖时两者之和等于 `wait_ns`。后者含检查、通知和调度，不等于内核唤醒延迟。已就绪积压 `trace_ready_backlog_ns` 另计 |
| `trace_windows / trace_overlap_batches / trace_overlap_ns` | 每批至多保存前 16 个 post 返回至对应最终 CQE 所在 poll 入口的正区间。同会话与最近 8 个完成批次逐一比较，排除同批兄弟链 | 每批至多记一次严格相交和首个相交长度。正数证明软件观测窗口相交，不能证明硬件 DMA 同时执行。零可能漏报 |

阶段统计是多个链的累积服务量，流水可使其超过 wall。使用单调时钟在单机内部做差，跨主机按批次匹配。设备端口计数、独立通道开关与流量守恒再用于物理归因。

## 5　开发机配对结果

x86_64 单核、CPython 3.11、C++17 `-O1`。每个版本、路由和形状各预热 8 步，正式 512 步，旧索引→新索引展开→新索引紧凑，反向再跑一次。两版共 49,152 份计时样本，逐步源字节校验和窗口归零，跨三臂复核轨迹、摘要和区间。表内为从矩阵到 DRAM 租约的进程 CPU p50，单位 µs。旧索引指上一版 B089 `b6999cb4d`、主线 `14020f32a`。两条路由均使用内存替身，区别只在接口分支。没有实机 RPC、网络、真实 DS 分配器或 GPU。

| 路由和形状 | 旧索引 | 新索引展开 | 新索引紧凑 |
|---|---:|---:|---:|
| B089 Worker 1×1 | 29.8 / 29.9 | 24.8 / 25.2 | 25.0 / 24.9 |
| B089 Worker 4×1 | 33.8 / 33.2 | 27.9 / 29.0 | 28.8 / 27.9 |
| B089 Worker 4×16 | 107.3 / 103.7 | 89.9 / 88.8 | 84.2 / 80.4 |
| B089 Worker 4×64 | 314.1 / 316.8 | 270.1 / 276.8 | 243.1 / 239.4 |
| B089 Client 4×64 | 308.4 / 314.9 | 269.2 / 268.0 | 236.6 / 227.3 |
| 主线 Worker 4×64 | 317.8 / 318.3 | 272.4 / 271.7 | 259.7 / 238.9 |
| 主线 Client 4×64 | 305.0 / 307.4 | 272.6 / 262.9 | 235.3 / 229.8 |

B089 Worker 4×64 的 CPU p50 同轮降 22.6% / 24.4%，其中紧凑提交相对新版展开再降 10.0% / 13.5%。小批两种提交接近。两轮 wall p99 从 414.1 / 400.8 降至 309.7 / 379.7 µs，但小批、主线 Client 等组的尾延迟有反向波动。旧版内存替身包含逐段查找和复制，新版保留同一模拟操作。该替身不执行真实 RPC 编码或地址导入。结果表、工具在 `docs/compat/pd-snapshot/compact_cpu.csv` 和 `ROWS.md`。

单独的框架主机导出微测用 CPython 3.13、CPU torch、单线程，交替 6 轮各 250 次。等长 4×64 的 vLLM 由 22.83 降到 10.39 µs，SGLang 由 26.64 降到 15.04 µs。变长 16×256 则分别为 55.96→55.56 和 60.78→60.54 µs。不含 GPU→CPU 等待，不能加到上述 SDK 收益。

### 系统观测与可信边界

- 额外对 B089 Worker 4×64 单核热循环采样，预生成矩阵，计划、读取、归还共 1,024 批。两轮 perf stat 为 16.91 / 16.91 亿条用户态指令，7.23 / 6.50 亿周期，通用 cache-misses 为 655 万 / 576 万，约占通用 cache-references 的 12.33% / 11.29%，切换 5 / 4 次，迁核 0。虚拟化 PMU 不能替代 ARM L1/L2/LLC 事件。
- `perf record -e cycles:u -F 399` 的 1,202 个样本中，`std::vector<unsigned char>::_M_range_insert` 占周期权重 40.37%。`perf annotate` 在本机退出异常，改用 `perf script` 统计热点 IP，配合 `objdump` 还原字节循环。该符号内 487 个样本，326 个落在目标字节写、126 个在索引自增。解释器 5.17%，排序主循环 4.81%，Build 4.08%。这里最热的是模拟器，不能把这段复制当作实机的冗余中转。
- BPF 对单个回放 PID 观测 3 秒。95 次离开 CPU，94 次短于 256 µs，最长落在 256–512 µs。系统调用计数仅见用于管理采样子进程的 wait4 共 189 次。另轮 perf 调度与 futex tracepoint 共 37 条，均为 sched_switch。此处没有 A Worker 和 CQ 线程，不能据此外推现场的 futex 等待。开发机无 ARM SPE，访存来源和缓存层级留给现场。

### 开发验证和后续次序

两版均通过原生行计划 11 项、真实 protobuf 与读会话 29 项。传输计划 B089 26 项、主线 24 项，另有乱序重复测试。Python SDK 为 208 / 207 项，快照和回放每版 30 项，适配层各 74 项含 2 项跳过。两版 scoped 开关各取 0 和 1，vLLM 每组 119 项及 11 个子测试通过，SGLang 每组 81 项通过、1 项需实机。vLLM 低依赖路径 9 项通过。两个框架的冷页与封页联调共 12 组，各 128 批、257 行、150,088 B。Triton 3.3 和 3.9 各离线生成 5 个 SM89 CUBIN。两版 DS 的客户端、请求装配、pybind、URMA manager 和 wrapper 做了 ARMv9、USE_URMA 语法检查。没有完整链接部署双机服务。

现场先做 [B089 复测](field.md) 的独立变量对照。若 indexed 已压低 GC 相关残差，优先查 A 的 post、完成处理与调度。若 proxy_rpc 仍占主导，在同权限和轨迹下对照已预绑的 Client。若 GPU 就绪拖尾，分别量 D2H 计划、原生算子与事件等待。最后用共享层、封页和容量压力验证收益是否保留。以整体 wall、CPU、内存和失败屏蔽共同决定是否保留改动。[版本与历史结果](pd-results.md) 和 [页表与授权](pd-index.md) 记录前序实现。
