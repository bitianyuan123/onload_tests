# KVAF 小包 READ 与 BW14 主机探针对照

**能复核的 50 GB/s 级结果来自 656 B 的 NPU 算子计时。** 950DT 归档中同一组主机调用约 21 GB/s。另有远端单图测试记录了 4 核、4 条 SQ、双 FE 时图回放 40.93 GB/s，核内 48.75 GB/s。现有记录无法证明 2 核 4 SQ 在单物理口持续完成 584 B 离散 READ 达 50 GB/s，也无法单独归因于组尾 CQE。

下文将历史提交的实测表、现场原始记录、源码推导分开。行号基于 `kvaf_boostkit/main1@7209193` 和 `onload_tests@1d9944b`。前者路径相对 KVAF 仓库，后者的探针路径相对 `docs/compat/pd-snapshot/`。提交正文行号用 `git show -s --format=%B <commit> | nl -ba` 复查。带宽为十进制有效 GB/s。

## 实测的边界

`e71eb4d` 提交正文 L31–46 给出远端 A+K AIV Direct BatchGet。请求 32,768 行，一次缺 8,192 行，656 B/行，5,373,952 B/次，128 行/块，源表 1,277,952 块，容量 99.9375 GiB，全批在途预算 2,048。每格依次为**图回放均值 / 核内均值**。图时间用同一 stream 的 NPU Event 包围一次 replay。

| AIV 核 × 每核 Jetty | 单 CPU FE | 双 CPU FE | 三 CPU FE |
|---|---:|---:|---:|
| 2 × 2 | 28.871 / 32.459 | 38.463 / 45.097 | 38.014 / 45.002 |
| 4 × 1 | 30.290 / 34.243 | 40.934 / 48.753 | 40.941 / 48.654 |

两组均为 4 条 SQ。4 × 1 从单 FE 到双 FE，图带宽提高 35.1%，再增至三 FE 几乎不变。改变核数会同时改变每核工作量和组宽。该表没有逐物理口计数，也没有开关组尾通知的配对试验。

| 证据 | 有效载荷与计时 | 可以确认的结果 |
|---|---|---|
| `result/kvaf_950dt_results.log` L46430–37 | `a_get_aiv`，4096 × 656 B，50 次 | 主机 137 µs、19.56 GB/s，核内 59.459 µs、45.19 GB/s |
| 同档 L46765–81 | `h_aiv_tb656_both`，4096 × 656 B，30 次 | 主机 127 µs、21.11 GB/s，首条核内 50.015 µs、53.72 GB/s。另一条核内 50.351 µs、53.36 GB/s，缺单独的主机时间 |
| `b88c2b4` 正文 L28–35、43–75 | 4 × 1，预算 2048，源表 16384 块，2048 / 4096 / 8192 行，每行 656 B | 单图 23.144 / 28.147 / 40.105 GB/s。源表与上一张表不同 |
| `3db2d97` 正文 L18–26、31–42 | 8192 × 656 B，单图，远端服务参与 | 8 核 SGL Push 41.16，8 核 Gather-Push-Scatter 47.42，2 核 Gather Read 33.41 GB/s。都包含地址清单与远端处理，须与 Direct 分列 |
| [光侧 BW10 双端记录](bw13-audit.csv) 41501 | 主机间固定计划，2 进程、2 设备、共 4 线程 8 SQ，每 WR 一 CQE | 134,217,728 × 584 B / 1,103,988,015 ns = 71.00 GB/s，121.58 M 行/s。逐批排空另测 57.75 GB/s，见[现场复核](bw13-results.md) |

950DT L48734–47 将系统计时器校正为约 1 GHz。核内用所有 AIV 的最晚结束减最早开始，沿用早期 1650 MHz 会把带宽抬高约 65%。主机带宽从原始 GiB/s 换算，表中主机时间已舍入。原档缺精确构建版本和逐例队列回读，不能按当前默认值补写 53.72 GB/s 的核数、FE 或端口。见[复算明细](bw12-kvaf.csv)与[时钟核查](bw12-kvaf.md)。53.72 GB/s 对应 81.89 M 行/s，同一行率在 584 B 下为 47.82 GB/s。584 B 达到 50 GB/s 要求 85.62 M 行/s。

## Direct 的两个流水与完成边界

下表中 H、K、S 位于 `access_operator/algorithms/get/direct/urma_aiv/`，分别为 `host/batch_get_host.cpp`、`kernel/execute_batch_get_aiv.asc`、`include/batch_get_schedule.h`。FE 为主机侧暴露注册内存的前端设备，SQ 为发送队列，CQ 为完成队列。

| 位置 | 真实控制项 | 对主机对照的含义 |
|---|---|---|
| `common/include/execution_config.h` L46–63，`access_operator/include/direct_hccp/direct_hccp_remote_transport.h` L82–110 | 默认远端 4 × 1，本地 2 × 2，预算 2048。远端 FE 选 `(core*J+slot)%FE`，本地路径选 `(slot*C+core)%local_paths` | 2 × 2、双 FE、256 行时每核只投一个 post，两个核均用 FE0。队列、EID、设备与物理口应分别计数 |
| H L27–33、526–624，`access_operator/transports/direct_hccp/direct_hccp_remote_transport.cc` L61–94、273–283、318–354 | 每实体独立 SQ/CQ，设备 UserCtl，SQ 申请 8192，按每项 4 × 64 B 预留，CQ 16384，共享 JFR、RQ 256。RM、CTP 扩展导入、错误暂停、优先级 15、RNR 重试 7、错误超时字段 16 | 32768 是可寻址的 64 B 环位置数。实际可用 WR、路由、优先级和在途深度需另核实 |
| `runtime/cpu_service/backends/urma_cpu_backend.cc` L80–85、1202–1237 | 主机 JFS 8192、JFC 16384、JFR 256，RM，`max_sge=1` | 一次单边 READ 不消耗一个远端接收 WR。JFR 深度不能推得 READ 并发上限 |
| K L20–32、302–356、398–544 | 每行一条 64 B READ WQE，源 `address_table[indices[i]] + remote_address_bias + offsets[i]`，目的 `output + output_indices[i]*token_bytes`。128 个 SIMT 工作项，两块 8 KiB 片上缓冲交替构造，MTE3 搬描述符到 SQ，标量侧写门铃 | 每次 post 最多 128 条独立 WQE。行数据由引擎搬运。post、SGE、线上包数量分开核对 |
| S L16–109，K L625–641、698–798 | 每核两个 FIFO 组，按 post 轮转 SQ。逐 SQ 检查旧组和新组占用，SQ 留一项，CQ 为每个参与组留一项。最老组全部参与 SQ 成功才回收 | 这层流水控制已提交且尚未回收的行数，与描述符双缓冲独立。软件记录不代表引擎瞬时未完成数 |
| K L302–356、462–579、739–810 | 普通项 placement=1，检查点取 2，bit18 置位，bit21 只在每组每条参与 SQ 的末项置位，未显式置 bit19。轮询 owner、status、sub_status，更新 CQ 门铃。20000 为轮询次数 | 私有 WQE 位不能直接换算为主机 provider 的 fence 契约。超时或出错且仍有未决项时隔离队列，禁止推断其余 SQ 已完成 |

**多 SGE 属于另一条路径。** `access_operator/algorithms/get/gather/urma_aiv/include/gather_batch_get_abi.h` L33 和同目录下 `../kernel/execute_gather_batch_get_aiv.asc` L443–484 允许从远端连续 staging 读取到 1–6 段本地目的，按 `ceil((48+16*n)/64)` 占用 1–3 个 64 B 单元。连续源由远端 CPU 聚合形成。6 是该实现的限制，不能外推为通用设备上限。

## 从一批行计算 post 与 CQE

令 `N` 为全批行数，`C` 为核数，`J` 为每核 Jetty 数，`B` 为全批预算。第 c 核处理 `[floor(N*c/C), floor(N*(c+1)/C))`。仅在 `0<B<N` 时按核分配预算，余数优先给前几核，各核交替使用预算的一半向下、向上取整。否则先尝试整片，`B=0` 时仍受队列容量限制。每组 g 行，累计 `ceil(g/128)` 次 post，成功 CQE 数为 `min(J,ceil(g/128))`。以下是无故障的源码推导。

| N | C × J | B | 每核每组行数 | 全批组数 | 全批 post | 全批 CQE |
|---:|---:|---:|---:|---:|---:|---:|
| 8192 | 2 × 2 | 2048 | 512 | 16 | 64 | 32 |
| 8192 | 4 × 1 | 2048 | 256 | 32 | 64 | 32 |
| 8192 | 4 × 2 | 2048 | 256 | 32 | 64 | 64 |
| 2048 | 4 × 1 | 2048 | 512 | 4 | 16 | 4 |

前两行各 SQ 在每组内接收 256 条 READ，两组同时未回收时各占 512 项。增加到 8 条 SQ 而保持全批预算，每 SQ 仅占 256 项，完成通知翻倍。固定总预算与固定单 SQ 预算回答不同问题。

**CPU Pull 的方向和调度另计。** `runtime/include/offload_protocol.h` L13–14、37 和 `runtime/src/hbm_read_client.cc` L552 限制每次最多 4096 个 span。按每个离散行一个 span、一个 WR 计算，8192 行至少要两次调用。主机读 NPU HBM 时一个提交者驱动 4 条 SQ，每 SQ 每轮最多 1024 条，每 post 32 条。两次满批共 256 次 post、8 个成功 CQE。先发满各 SQ 再轮询，`comp_order=1`，尾项强序，多项时尾项加 fence。见 `runtime/src/cpu_pull_urma.cc` L21–22、209–236、442–478、533–578。探针跨批连续流不含两次 API 的调度成本。

## BW14 能对齐到哪一步

- [bw14_floor.py](../pd-snapshot/bw14_floor.py) L20–74 的 `aiv --size 656 --rows 8192 --threads 2 --queues 4 --depth 2048 --tail-only` 表示单上下文 2 × 2 的调度参数片段。改为 4 个线程得到 4 × 1。默认深度为 4096。线程、SQ 和预算均按上下文配置，行数按全局配置。双上下文各 1 线程、2 SQ、深度 1024 即使总量相同，每线程也只驱动本地两条 SQ，与 KVAF 每核跨 FE 的映射不同。
- [bw10_schedule.h](../pd-snapshot/bw10_schedule.h) L6–54、78–90、139–160、191–221 的 AIV 固定双组允许连续流跨批重叠。2048 行、4 × 1、预算 2048 时每批摊到 8 个组尾，KVAF 单次调用为 4 个。独立 CQ 下组尾模式每次 poll 的 AIV 上限 1、Pull 上限 8。命令中的 `--poll 64` 不保证每次可收 64 项。
- [urma_sparse_probe.c](../pd-snapshot/urma_sparse_probe.c) 的 `check_group` 和 `stamp` 采用主机保序与尾项屏障。[BW14](bw14-design.md) 的 AIV/Pull 调度走系统 provider，预编码 WQE 和批量门铃另用普通环。BW15 允许双组和 Pull 在[预填 SQ](bw15-sq.md)上运行，进一步减少主机提交工作，尚缺同一调度、同一排空边界、同一工作集下两者同时启用的现场证据。固定地址流的上界也不能直接代替逐批 TopK、租约校验及推理同步后的有效吞吐。
