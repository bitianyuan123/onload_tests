# 光组网现场任务　判断四路 110 GB/s 能持续多久

在光侧 BW10 完成、留档并清理自有实例后继续。结合 [BW11 通用执行协议](bw11-common.md)、[双端计数](bw11-counters.md)。本侧使用 61000–69999 的新试次区间，试次号不作为 TCP 端口。先验证裸 URMA 的持续能力及限制。完整 DataSystem 实验由电侧负责。若结论依赖四个端口，必须给出同窗证据。

## 1. 重建输入

优先复用 BW10 确认的本机信息。BW9 光侧为 UMDK B131、64 KiB 内核、priority 0。两端重新查 `ubctl ls`、`urma_admin show topo`、设备能力和路由。旧别名 u0/u1 对同一设备两 EID，u2/u3 对另一设备两 EID。n1/n3 表示 A 端放置，不能自动推断 B 的内存放置或物理口。确认两端配置和时间界。先各取单路，重复同别名两上下文，再取同设备两别名、跨设备两别名和四别名。每个实际进程和提交线程都要有专用物理核，设备编号、节点和端口以当前实测为准。

```bash
pair=u0n1,u2n3
four=u0n1,u1n1,u2n3,u3n3
python3 -B "$PD/bw6_matrix.py" --root "$RAW" --config "$CFG_RAW" --side "$SIDE" \
  --trial 61001 --paths u0n1 --case pt-584-32 --pt "$PT" --port "$PORT" \
  --priority "$PRIORITY" --placement cpu --plan-only
bw9 plan 61002 u0n1 check --queues 1 --threads 1 --depth 512
bw9 plan 61003 u0n1 rate --layout linear
bw9 plan 61004 u0n1 bulk
bw9 plan 61005 "$four" bulk
preview11 "$pair" anchor-8192 61006
preview11 "$four" anchor-2048 61007
preview11 "$four" long-2048 61008
```

检查后原厂工具去掉 `--plan-only`，其余由 plan 改 run。例如两端先后运行 `bw11 run "$four" long-2048 61008`。同一主机多进程使用发起端 barrier，禁止各流 GB/s 求和。两端各自核对物理口计数与两个 PMCG，做背景、单向已知负载和联合负载。额外选择 Primary EID 与口 EID 对照。当日若仍无 bond 成员，记不可用，不改路由。若有成员，分开测 `bw9 plan 新编号 bond bond --route standalone`、iodie、port 的单流及多 SQ，确认成员实际分配与吞吐变化。绝对禁止在 bond 上使用组尾、私有 WQE、强制跳过 provider 校验。

## 2. 四个流为何有两个速度区间

1. 两设备 `anchor-8192` 对照 t22911 的 55.64，四路 `anchor-2048` 对照 t22913/14 的 110.6。均为 seed 2024、burst 4、每进程 2 SQ/2 线程、每 SQ 512、逐 WR 通知。核实容量、真实线程、EID、CPU 位置。重复起进程至少 5 次，再以同形状 `long-2048` 将 4096 轮延至 65536 轮。四路每进程 512 行，目标每流 134217728 WR，全局 313532612608 B。再对照 `long-8192`。若只在短时达到峰值，优先找发生变化的流与时刻。
2. 每个关键形状分开跑无插桩、`--stats`、`--trace` 和 PMU。每 SQ 的 `retire_ns_wr` 给出自本 SQ 启动的累计时间和回收量。按相邻点计算 M WR/s，报告首四分之一、中段和最后四分之一。列出最慢 SQ 的真实深度、slot_stalls、跨环次数、平均未回收 WR、断供、空轮询、重试、post 和调度。组尾回收的突发不等同于数据到达时刻。
3. 比较单流、双流与四流的 `fixed-total-4` 和 `fixed-total-8`，每档全局 SQ、线程、额度、总行数、批数和总源槽数固定。然后保持每进程参数不动再增加上下文。将“多进程增加总预算”和“更多设备分摊同一批工作”分开。同比对同一设备两个 EID 和两个设备同一口号。若四个逻辑流中只有两个在物理上承载，不能声称四口满载。
4. 分别看 t22902/3/6 同类负载的 73.10/95.95/51.82。先查三次实际优先级、线程和时间，保留慢试次。只改进程启动顺序、EID 组合、一个端点位置或 CPU 集合。执行前后用同样的 bulk、单路和双路检验环境漂移。确认是否为稳定的两组结果，还是路由、端点、CPU 干扰或窗口长度差异。

## 3. SQ 退化区间和可行动的优化

- 单设备 `u0n1` 的 `knee-q4-d256-c128` 与 `knee-q4-d384-c128`，`knee-q8-d192-c128` 与 `knee-q8-d256-c128`，再对 q2、q4、q8 补 c64 和 d128/320/512。此组 T=Q，和 BW9 对齐。d 是每 SQ 软件预算，JFS/JFC 建队列深度仍单列。按 `--factor depth` 对照。预算不是整链倍数时看每次回收后腾出的可用空间，关联实际有效深度和 device 计数。
- 在固定两提交者时，测试 `sq4-d256/384/512` 和 `sq8-d128/256/512`。固定每 SQ 512，`sq4-t2-r0/1/2/4`、`sq8-t2-r0/1/2/4`，r 是访问每条 SQ 最多连续 post 几链，0 保留原策略。用 `--factor refill_posts` 检查是否改善首轮填充偏斜、冷队列断供和慢流。`refill_limit_hits=0` 时视为未触发。只有在证据表明有效时才考虑在 DS 迁移。真实 JFS/JFC 在最优和退化点分别用 `--jfs 1024/2048/8192`、`--jfc 8192/16384` 单改。先校验实际回读深度，若厂商舍入需说明。
- `long-2048-each` 对 `long-2048-tail`，`wide-656-each` 对 `wide-656-tail`。查每个 SQ 的 WR 与 CQE 算术，隔离异常后再用相同命令单独加 `--template`。只使用与本机版本匹配且 BW10 已经安全通过的独占 CTP 私有 provider。O t22908/12 实际逐条 CQE。禁止沿用“组尾持续 62.41”标签。调度比较按共同协议做。健康或隔离证据不足则保留逐 WR。
- 在每个关键退化点用获准 CPU 采样和线程级调度轨迹做反证。查 `udma_u_post_one_wr`、`udma_u_poll_jfc`、`transfer` 和 issuer 线程，归一到 cycles、instructions、miss、poll、CPU ns/行。观测丢样、锁/屏障、futex 调用者、迁移、上下文切换、运行队列时延、IRQ、SPE 数据源与负载延迟分位。把 CPU 热函数与真正限制吞吐的资源分别列证。

## 4. 与 KVAF 的同形状比较

复验两设备 656/1968、8192 行、1024 批，分别跑 `wide-656-batch`、`compact-1968-batch`、`wide-1968-batch`。同设备、跨设备各测。核对 99.46/185.48/300.38 µs 批均值和 106.69/190.18/308.76 µs p99。对照每个流分别固定 16384 槽的 `local-1968`，复验四流 105.1 GB/s。`compact-1968-stream` 固定全局 32768 槽，四流每流只有 8192 槽，需要单独列出。

每种行宽补 `repeat-656/1968` 与 `rotate-656/1968`，并按 `batch-repeat-656`、`batch-rotate-656` 等复核 p99。先保持内存放置固定再单改 B，使用 PMCG0、PMCG1 校准和整段交集。设备 TLB 与 CPU dTLB、源容量与唯一字节分开。对照 KVAF 图/算子时，报告核数、FE、源容量、提交者、设备落点、输入准备和图开销。数值接近不能替代真实 NPU 验证。

优先完成上述试验和至少三轮有反证的单变量优化。按共同协议保留补丁、回滚项和保留集复验。若现场另有可用的独立 DS 资源和时间，按 `bw11-electric.md` 第 3、4 节复验 B089 单批 4×64、1×8192，选择最优调度与反例各一点。缺资源记录原因，禁止测试主线。
