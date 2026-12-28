# BW5　从 URMA 调用到物理发送队列

**14.22 M WR/s 不能归为 UDMA 上限。** [BW4 复核](bw4-results.md)里的这一数字来自 BW2 合并间隙后的直读，平均每 WR 约 1681 B。同一历史归档的 584 B 精确直读已经达到 20.72 M WR/s。BW4 八进程测的是 A Worker 代理。尚未用同样的请求流分离提交线程、bond provider、UDMA provider 和硬件。

本章给出源码证据、对照配置和判据。下文的计算是描述符成本模型，命令是待执行实验。现场数据才能确定收益。

## 1　先确认实际执行的版本

- UMDK 使用 `src-openeuler/umdk@a3326ec4de8f` 的 B089 发行源码（25.12.0，应用 198 个发行补丁）。用户态路径相对 `src/urma/`，未使用未打补丁的同名目录或 `*.orig`。
- 内核参照历史配套 `openEuler/kernel@1c4ae507d1ee`。内核路径相对 `drivers/ub/urma/hw/udma/`。该提交用来解释接口，不代表新现场已运行该版本。
- A、B 两端分别记录内核发行号、软件包版本、固件版本、实际映射的 core、bond、UDMA 动态库和测试程序的 build ID。provider 可能延迟加载，须在建立上下文后查测试进程的 `/proc/<pid>/maps` 再用 `readelf -n` 核对。仅查 `ldd` 或本地头文件不足以确认路径。归档仅保留别名、版本、build ID 和能力值。

## 2　一次提交在什么地方拆开

下图以普通 Jetty 单边 READ 为例，括号内是成功且无重试时每条长 L 的应用链预计到达下层的调用数。物理端口的选择还取决于底层多路径配置。

```text
                         urma_post_jetty_send_wr(jetty, head, &bad_wr)
                                      |
              +-----------------------+-------------------------+
              | raw UDMA                                        | bondp_post_jetty_send_wr
              |                                     +-----------+------------+
              |                                     | STANDALONE             | BALANCE / ACTIVE_BACKUP
              |                                     | schedule_send(head)    | for wr in chain
              |                                     | copy_jfs_wr × L        |   schedule_send(wr)
              |                                     | rebuild next           |   copy_jfs_wr(next=NULL)
              |                                     | comp_post_send(1)      |   comp_post_send(1) × L
              |                                     +-----------+------------+
              |                                                 | urma_post_jetty_send_wr(child, ...)
              +------------------ udma_u_post_jetty_send_wr <---+
                                          |
                                 udma_u_post_sq_wr
                             for wr: udma_u_post_one_wr
                             dmb st → DSQE / SQ DB / defer
                                          |
                             udma_u_poll_jfc → urma_cr_t[]
                              bondp_poll_jfc (bond only)
```

| 路径 | 代码 | 对吞吐的影响 |
|---|---|---|
| core 分发 | `lib/urma/core/urma_dp_api.c:250–265,360–376` | 根据 JFC 或 Jetty 取得 provider ops。bond 会再次调用 core，按 API 符号计数会把父调用与子调用混在一起 |
| STANDALONE | `lib/urma/bond/bondp_types.h:30–31,303–306`，`bondp_datapath.c:233–287,358–388` | 只在这个模式走 no-store。按首 WR 选一次路径，使用线程局部 WR、SGE 数组转换整链，再提交一次。数组长 300，但自增后检查 `index >= 299`，本函数最多放行 298 条。不要把这个边界推广为所有 SQ 的上限 |
| BALANCE、ACTIVE_BACKUP | `bondp_datapath.c:80–94,289–388`，`bondp_datapath_convert.c:46–94` | 每 WR 取得 `send_lock`，在 `send_wr_lock` 下分配表项。深拷贝两个 SGE 列表时会调用 malloc、memcpy，复制的是描述符。每个 WR 单独映射目标和段并向子队列提交。应用一次 post 32 条可能产生 32 次底层 post |
| 选路 | `bondp_datapath_schedule.c:24–146,177–201` | BALANCE 在有效候选中选择在途 `sqe_cnt` 最少的路径，同值随机。计量单位是请求数，不能保证按字节均衡。ACTIVE_BACKUP 优先取有效主路径。候选还受可用的源、目标配对及设备提示限制 |
| 完成及重发 | `bondp_datapath.c:768–873,996–1053` | 轮转查询子 JFC，用物理 CR 找回表项，恢复虚拟 user_ctx，扣减计数并释放描述符、引用和表项。故障转移可能重发且暂不向上交付该 CR |

**最有判别力的对照**是相同 CTP、相同页分布、相同总在途上限与 CPU 预算下，依次测裸设备、同一路径 STANDALONE、BALANCE、应用显式使用多个裸设备。统计 `物理 post 次数 / 应用 post 次数` 和 `成功 WR 数 / 物理 post 次数`。把 L 从 1 增至 32 后，前者如从 1 变为 32 且后者仍为 1，说明批量被拆开。还要看 cycles/WR、物理口增量、队列空闲、吞吐随独立提交核数的变化，才能估算这部分开销对整体的影响。

应用分片、多个 Jetty、虚拟 bond 设备、活跃子设备、物理链路是不同层级。端口证据至少需要同一窗口内两端逐口收发字节、包数、错误与重试、空闲背景和拓扑映射。B→A 载荷看 B TX 与 A RX，另记反向请求及响应。不可将两端相加，也不可用两端的一个逻辑聚合计数复原四个物理口。仅有 IODIE 计数就把结论停在 IODIE。

## 3　WR、WQEBB、门铃和完成通知

### 3.1　584 B 离散行如何编码

`hw/udma/udma_u_jfs.c:379–429,513–611` 中，普通 WRITE 遍历本地 `wr->rw.src.sge[]`，远端地址和段取自 `dst.sge[0]`。READ 遍历本地 `dst.sge[]`，远端地址和段取自 `src.sge[0]`。因此在这个 provider 上，一条 READ 可以把连续的远端行分散写入多个本地目的地。离散远端源要拆 WR、改变存储布局，或由源侧发起多本地源 WRITE。不能把多远端 SGE 传给该实现并假设它会逐段处理。

WQEBB 是 SQ 的基本存储块。`udma_u_common.h:27,37` 和 `udma_u_jfs.h:81–88` 定义 64 B 块、16 B SGE 和普通 48 B 控制段。正长度、非 inline、普通 READ/WRITE 的每 WR 占用为 `ceil((48 + 16 × 本地非空 SGE 数) / 64)`。下表假定连续源行已按 584 B 存放，WRITE 目的窗口按到达顺序紧凑排列，每 WR 均产生完成记录。

| 8 行有效载荷 4672 B | WR | 每 WR 的本地 SGE | 总 WQEBB | 预计正常 CR |
|---|---:|---:|---:|---:|
| 逐行 READ 到紧凑槽 | 8 | 1 | 8 | 8 |
| 逐行 READ 分散到 576 B 和 8 B 两个平面 | 8 | 2 | 16 | 8 |
| B 端每 4 行聚合 WRITE | 2 | 4 | 4 | 2 |
| B 端每 8 行聚合 WRITE | 1 | 8 | 3 | 1 |

这解释了为什么行紧凑后减少 WR 不一定等比例减少 SQ 流量。多源 WRITE 的 8 行示例只在实际设备、SQ 和段约束允许时成立。源端须知道请求范围、目的授权和顺序。分别比较预置计划的纯数据面与包含请求通知、源端查表、完成可见性、目的重排、消费及回收的完整路径。后者才可以和直接 READ 做方案选择。

`udma_u_jfs.c:192–215,765–824` 按深度及每项块数预留 SQ，预留计算以 `MAX_SQE_BB_NUM=4` 为界，接近满队列时按操作重新估算。普通 READ 还限制本地 SGE 数不超过 6 和 SQ 配置上限。按 `urma_query_device` 的 `max_jfs_depth/max_jfs_sge/max_jfs_rsge`、实际建队参数及操作类型取允许交集，先测 1、2、4、8 个 WRITE 源。不要凭 SGE 数组大小假定支持 16 或 32 个源，也不要将 WR 链长、深度、在途 WR 与 BB 数混用。内核能力来自 `udma_main.c:125,138–139`。

### 3.2　提交与轮询

| 阶段 | 代码及边界 |
|---|---|
| 生成 SQE | `hw/udma/udma_u_jetty.c:462–475` → `udma_u_jfs.c:827–945`。每条物理链进入一次 `udma_u_post_sq_wr`，加一次可选自旋锁。每 WR 检查操作、信用及 SGE，编码并按块登记 user_ctx，按块推进 PI |
| 通知设备 | 已接收前缀非空时执行 `dmb st`。若 DB 暂停，设置 `need_ring_db`。否则仅接收一条、占一块、支持 DWQE 且 `pi-ci==1` 时调用 `udma_write_dsqe`，其余调用 `udma_update_sq_db`。见 `udma_u_jfs.c:368–377,890–939`、`udma_u_jfs.h:129–133`、`udma_u_common.h:272–273` |
| 完成解析 | `udma_u_jfc.c:632–665,692–769` 检查 owner 位，执行 `dmb ld` 后解析 CQE。发送完成依 entry_idx 找回 user_ctx 并推进 CI，flush 有独立状态。一次物理 poll 最多取 cr_cnt 个，取到记录才更新一次 sw_db。空轮询、非空轮询、返回 CR 数、解析错误分别计数 |
| 驱动参与 | 内核 `udma_jfs.c:187–234` 建立队列缓冲，`udma_ctx.c:186–225,326–350` 负责映射，`udma_dfx.c:386,503,548,746` 提供资源查询。稳态 busy poll 与 post 可以完全在用户态执行。只跟踪系统调用会漏掉 SQE 构建、内存屏障、门铃和 CQE 解析 |

post 失败时已接受的前缀可能已经通知设备。原生路径用 `bad_wr` 定位首个失败项，保留已接收项的源和目的引用直到完成。bond 子路径的内部 WR 指针未必能在调用方数组中定位。归属不明时隔离整批，排空或完成可证明的撤销后再复用。单次 post 返回、超时或首个错误都不能作为释放窗口的依据。

`lock_free` 对 SQ 和 CQ 分开设置，见 `udma_u_jfs.c:192–196,917–943`、`udma_u_jfc.c:76–77,751–766`。仅在每个 SQ 有唯一提交者、每个 JFC 有唯一消费者，并且重试、健康检查、取消和退出不引入第二个并发访问者时对相应队列启用。多个 SQ 共用一个 CQ 时须单独核实消费权。开关不消除 bond 的两把锁，也不能替代设备屏障。

### 3.3　四种容易混淆的聚合

| 操作 | 可直接减少 | 仍需验证 |
|---|---|---|
| WR 链 `next` | 应用 post 次数 | provider 是否保留物理链、实际 SQ DB 与直接写次数 |
| `urma_poll_jfc(jfc, cr_cnt, cr)` 批量取回 | 非空 poll 次数、软件 CI 更新 | 仍可能每 WR 一条 CQE，空轮询开销单列 |
| `flag.bs.complete_enable`，perftest 的 `-Q` | 请求生成正常完成记录的频率 | 同 SQ 顺序、静默项错误、flush、前缀接收、回收及超时语义 |
| `moderate_count/moderate_period` | 配置 JFC 合并阈值和周期 | `lib/urma/core/include/urma_types.h:439–440` 中周期为 µs，内核 `udma_jfc.c:1011–1111` 检查并把配置写进 JFC 上下文。是否减少中断、改变 CQE 到达时间或改善 busy poll 必须分别测量 |

B089 BALANCE 与 ACTIVE_BACKUP **保持每 WR 通知**。正常完成按 WR 回收，跨 SQ 也不存在单一虚拟链尾覆盖所有子队列的证明。裸设备的稀疏通知只作隔离实验，详见[完成顺序审计](bw-order-audit.md)。任何性能样本都要验证正确性，不能以吞吐提升替代静默失败检查。

## 4　B089 的 urma_perftest 对照

实际 CLI 来自 `tools/urma_perftest/perftest_parameters.c:63–145,481–589,891–903`。先在两端核实安装的 `urma_perftest read_bw -h` 和 `urma_perftest write_bw -h`，比对解析后的配置与两端库版本。以下为 Bash 模板，双方的 DEV、EID_IDX 分别取本端值，PORT 为同一空闲控制端口。先启动不带 `-S` 的服务端，随后在另一台机器启动发起端。两项测试分开运行。

```bash
# 两端分别设置 DEV、EID_IDX、PORT，发起端另设对端的控制地址
args=(-d "$DEV" --eid_idx "$EID_IDX" -P "$PORT" -p 0 -s 584
      -n 1048576 -J 1 -T 512 -C 4096 -l 32 -Q 1 -N --sge_num 1)
path_args=()                               # 裸设备 RTP
# path_args=(--ctp)                        # 裸设备支持 CTP 时另测
# path_args=(--ctp --aggr_mode balance)   # DEV 也要切到对应 bonding 设备

# READ 数据 B → A
# B
urma_perftest read_bw "${args[@]}" "${path_args[@]}"
# A
urma_perftest read_bw "${args[@]}" "${path_args[@]}" -S "$B_CONTROL"

# WRITE 数据仍为 B → A，交换发起者
# A
urma_perftest write_bw "${args[@]}" "${path_args[@]}"
# B
urma_perftest write_bw "${args[@]}" "${path_args[@]}" -S "$A_CONTROL"
```

- `-P` 是控制端口，`-p 0` 选 RM，`-p 1` 选 RC，UM 只支持 SEND。保持单向，不传 `-B`。`perftest_run_test.c:3004–3055` 中无 `-S` 的一端做单向同步，发起端给出带宽。`-N` 关闭 peak 计算。1048576 条只适合探测，正式对照延长样本并验证稳态。
- `-T` 是 JFS 深度，`-C` 为 JFC 深度，`-l` 为每次 post 的链长，`-J` 为 Jetty 数。常规带宽循环在同一线程遍历 Jetty，不能把 `-J 8` 写成八线程。`-L` 同时影响发送和完成队列。见 `perftest_run_test.c:1729–1769`、`perftest_resources.c:347,418,507,538`。多线程要由专用程序显式创建并核实亲和性。
- `perftest_parameters.h:30–37,52–56,67–68` 定义默认 T=128、Q=100，CLI 的 T 上限 15000。显式设 `-Q 1`，避免把默认稀疏通知带入实验。按固定次数测长链要求 `n % l == 0`、`l <= T`、`l % Q == 0`、`T <= C × Q`，见 `perftest_parameters.c:1093–1109,1138–1163,1272–1279`。还要检查所有 Jetty 的总量。BW 共用发送 JFC，脚本要求 J × T ≤ C × Q。即使参数合法仍须检查设备上限和实际建队结果。
- `perftest_run_test.c:718–739,1812–1848` 给链上每第 Q 项设置 complete_enable，并按 Q 推进计数。该算法不能验证每条 READ 的数据、静默错误和引用回收。切换 `-e` 进入 JFCE 事件路径也要另列。
- `perftest_resources.c:183–216,231–247,507–528` 根据 RTP 或 CTP 能力选择优先级。在名称匹配 `bonding` 的设备上用 `BONDP_USER_CTL_SET_BONDING_MODE`，`--aggr_mode` 支持 `standalone`、`active_backup`、`balance`。默认按 IODIE，`--single_path` 用 PORT 且清除 multi_path。帮助声明它与 `--aggr_mode` 互斥，分开测试。`perftest_parameters.c:1034–1057` 对匹配 `bonding_dev` 的设备在非 single_path 下要求 `--ctp`。`-z/--use_bonding` 只增加预留 SGE，不能代替设备选择和模式设置。记录控制调用结果、模式读回能力及真实流量。没有可用的同协议裸设备对照时，明确保留 CTP/RTP 混杂因素。
- `--sge_num` 对两端配置相同数量，受本地及远端 SGE 上限和整除规则约束。每 WR 等分连续地址，小消息按页内规律步进，见 `perftest_resources.c:82–95`、`perftest_parameters.c:1362`、`perftest_run_test.c:742–844`。它不产生真实离散源，也无法模拟 `576+8` 或只在源端做多 SGE。后两者要用显式构造地址并校验目的内容的原生程序。
- `perftest_run_test.c:37,2513–2529` 和 `perftest_parameters.h:96–99` 显示输出虽标 MB/sec，实际除数为 2²⁰。统一按 `GB/s = BW_average × 1048576 / 10^9` 换算，单向 584 B 时交叉检查 `GB/s ≈ MsgRate[Mpps] × 0.584`。Mpps 表示逻辑消息率，不能作为物理包数、CR 或门铃数。多进程分别跑出的最大值不能相加。

## 5　何种观察能区分软件开销和设备时间

### 5.1　受控埋点

B089 源码自带进程内分层计时器，定义见 `lib/urma/core/include/urma_perf.h:17,56–70`、`urma_perf.c:169–216,239–295,327–399`。BW5 的原生探针已接入这三个 API。用 bw5_native.py 的 --provider-perf 在签发端预热后开始计数，最终确认后停止，保持热路径默认关闭。原始表与解析后分层计数都在现场。先确认动态库导出三个 API 并与头文件匹配。它们作用于**调用进程**，不能从外部启动另一个工具去读取目标进程。该版本 perftest 没有调用这些 API 的命令行开关。

```c
/* 只放在独立诊断版中，控制线程在工作线程静止时切换。 */
char report[8192];
uint32_t length = sizeof(report);
if (urma_start_perf() != URMA_SUCCESS) return -1;
/* 启动已预热的固定窗口，等待所有线程停止提交并排空完成。 */
if (urma_stop_perf() != URMA_SUCCESS) return -1;
if (urma_get_perf_info(report, &length) != URMA_SUCCESS) return -1;
/* report 是以 NUL 结尾的统计文本。 */
```

`urma_private.h:72–103` 的 UDMA 计时跳过外层 bond 设备。bond 插件自己记录 `BOND_JETTY_POST_SEND` 和 `BOND_POLL_JFC`，它们包含子调用时间。底层 `UB_JETTY_POST_SEND` 和 `UB_POLL_JFC` 统计实际进入子 provider 的 API 调用。输出按类型聚合样本数、均值、最小、最大及直方图估计的分位数。每次 start 会重置记录，使用单调时钟且线程槽上限为 128。注意线程初次登记、预热遗漏和埋点本身的开销。

在独立进程、固定目标 Jetty、没有其他访问的窗口中，比较以下计数。若混有其他业务或失败重发，需按测试线程、设备和队列分组，在 provider 入口另记每链已接受数量。

| 值 | 解释 |
|---|---|
| `UB_JETTY_POST_SEND.samples / BOND_JETTY_POST_SEND.samples` | 每次虚拟提交触发多少次子提交，失败和重试单列 |
| `UB_POLL_JFC.samples / BOND_POLL_JFC.samples` | 平均每次虚拟 poll 探测多少子 JFC。还需记空 poll 和每次成功取回的 CR 数 |
| `calls × avg_ns / accepted_WR` | 各层累计调用墙钟成本摊到 WR，含锁等待和被抢占。上、下层有包含关系，不能相加 |
| `post_enter → sq_db → first_CR → last_CR → consumer_ready` | 使用同一端单调时钟，关联 batch、SQ 和 WR 序号。首尾 CR 间隔反映完成分散程度。并发 poll 时首条 CR 可能早于 post 返回 |

只有在一一匹配、同一线程且窗口完整时，才可用父调用总时间减对应子调用总时间估算外层自耗时。直接相减两组 p99 没有这种含义。物理门铃数还需在 `udma_update_sq_db`、`udma_write_dsqe` 和延迟补敲位置分别计数。采用每线程独立缓存行的累加器，窗口结束再汇总。观察到的门铃分支执行次数仍不同于总线事务计数。

### 5.2　CPU 与操作系统证据

1. **无探针基线**。固定 NUMA、核、频率策略、注册段、页大小、随机种子和总在途量。对比同线程 post/poll、独立 poller、不同 SQ 拆分。记录 A、B 两端每线程 CPU 秒、migration、错误、吞吐和 p99。仅比较同样热度与授权条件的结果。
2. **perf**。用 `perf stat` 分组看 task-clock、cycles、instructions、cache-references、cache-misses、context-switches、cpu-migrations、page-faults，核验 PMU 支持和运行比例。分母用成功 WR、有效行和有效字节。用 `perf record -F 199 -g -p "$PID"`、`perf report --stdio`、`perf annotate --stdio` 检查 SQ 编码、内存屏障、`copy_jfs_wr`、`schedule_send`、malloc/free、spin、`udma_u_poll_jfc` 与解析热点。按 D、A Worker、B Worker 分开统计。动态库剥离或内联时用同 build ID 的符号文件和反汇编确认。
3. **BPF 与 ftrace**。先核对实际挂载符号。对公开入口 `urma_post_jetty_send_wr`、`urma_poll_jfc` 按 TID 和嵌套深度匹配 entry/return，避免 bond 递归覆盖时间戳。按返回值区分空 poll、有效 CR 和错误。配合 `sched_wakeup`、`sched_switch`、IRQ/softirq、futex、ioctl 的时序，分离运行队列等待、阻塞和在核运行。高频 uprobes 只跑短诊断窗，优先低频采样或源码计数，前后重放无探针基线。
4. **Arm SPE**。以现场 `perf list` 和内核开放事件为准，观察 CPU 访问 SQ、CQ、描述符、跨核共享计数的加载延迟和数据源。按线程、指令与 NUMA 对比，公开结果去除地址。CPU cache miss 和 CPU dTLB 不能证明设备 TLB miss。若比较 4 KiB、2 MiB、1 GiB 页，分别核实真实映射、注册范围、NUMA 与设备侧计数。缺少设备计数只能报告映射方式和性能的关联。
5. **对齐长尾**。按本机同一时钟保留慢窗口及其相邻正常窗口的提交、排空、调度切片和计数增量。两端若未经时钟同步校验，仅按窗口 ID 关联两端局部耗时。不要把平均 CPU 开销解释为某个 p99 的主因。

### 5.3　归因边界

| 对照结果 | 可以支持的判断 | 还需排除 |
|---|---|---|
| 同一轨迹下，原生直读快于 DS Client，Client 快于 A 代理 | 上层计划、授权、队列或本地 RPC 存在可测增量 | 工作集、burst、提交核、CQ 数、源段分布、实际在途量不同 |
| BALANCE 下每 WR 一次子 post，描述符分配和锁占比高，显式多设备分流明显更快 | 软件 bond 是当前配置的重要限制 | 选路覆盖、协议和 NUMA 不同，故障转移能力不同 |
| 裸设备随独立发起核数继续扩展，CPU cycles/WR 高或 SQ 常空 | 提交、回收或调度不足 | 仅加线程但仍争同一 SQ、同一远端热点或共享 poller |
| 充分供给后，584 B 进入平台，增大连续消息字节仍提高 GB/s | 当前路径存在每操作固定成本或并行度上限 | 软件、设备、远端内存和链路均可能限制，仍需更多证据 |
| 所有可用端口持续有载荷、设备忙或队列占用计数趋饱和，换核、换 provider 配置、增深及增加独立队列都无增益 | 可以限定为当前拓扑、版本、消息形状和资源预算下的实测平台 | 归到某个硬件单元还需要对应 UDMA、互联和内存控制器计数或厂商诊断 |

从 SQ 门铃到 CPU 看到完成之间还包含排队、远端取数、互联、完成写回、等待下一次 poll、锁和调度。仅有 CPU 埋点不能分解这段时间。没有设备侧证据时，应给出已排除的因素、未排除的因素和可重放的条件，保留对硬件极限的判断。
