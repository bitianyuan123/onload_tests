# 光组网任务　验证真实端口、KVAF 调度和多核 READ 上限

与 [BW10 执行协议](bw10-common.md) 一起执行。建议复用本环境的 BW9 会话，完成并封存 BW9 后继续，编号从 41000 起。你负责验证原生单边 READ 的上限、可重复性和归因。电组网负责系统性 DS 对接，不必重复完整 DS 矩阵。新环境先重新识别拓扑和可用路径，禁止从另一套环境照搬设备、IP、优先级或结论。

## 1　确认真实并行资源

1. 核对两端 `ubctl ls`、`urma_admin show topo`、EID/TP、物理口协商速度、可用原生设备、bond 实际成员、CPU/NUMA 以及 PCIe/UB 路径。以 `(端,chip,die,port)` 为键。四个 up、四个 EID、四个 Jetty 和四条有效承载链路是不同观测。用 `python3 -B "$PD/bw8_ports.py" candidates "$INV_A" "$INV_B"` 结合 `bw8-ports.md` 建立候选，不在交付物暴露标识。
2. 每个候选做单路小包校验和大包基线。再比较同一设备重复别名、同芯片两路、跨芯片两路、四路、裸口多 SQ、STANDALONE、BALANCE/IODIE、BALANCE/PORT。按图册 sample、solo、joint 对照本次测量前后背景，关联实际 A RX 和 B TX、丢包与重试。`--require 4` 仅在双端计数完整时使用，`--rates` 用实际速率。需要共同授时的原脚本遵循图册的 `--start`，BW9 的单机屏障不能替代跨机时钟。计数器缺权限或不可用时保留错误与逻辑多路结果，物理利用率记未知。
3. 单向有效 GB/s 除以验证的承载口总标称 GB/s。四口均为独立且同方向可用的 400 Gb/s 时名义总量才为 200 GB/s。分开报告小包、连续 READ 和大包利用率。判断设备内部多口、跨设备共享 IODie 和两端 NUMA 瓶颈时都需要反证。

```bash
python3 -B "$PD/bw6_matrix.py" --root "$RAW" --config "$CFG_RAW" --side "$SIDE" \
  --trial 41001 --paths u0 --case pt-584-32 --pt "$PT" --port "$PORT" \
  --priority "$PRIORITY" --placement cpu --plan-only
bw9 plan 41002 u0 check --queues 1 --threads 1 --depth 512
bw9 plan 41003 u0 rate --layout linear
bw9 plan 41004 u0 bulk
bw9 plan 41005 u0,u0 stock --threads 4
bw9 plan 41006 u0,u1 stock --threads 4
bw9 plan 41007 u0,u1,u2,u3 stock --threads 4
bw9 plan 41008 u0,u1,u2,u3 bulk
bw9 plan 41009 bond bond --route standalone
bw9 plan 41010 bond bond --route iodie
bw9 plan 41011 bond bond --route port
```

以上先双端计划，原厂工具去掉 `--plan-only` 运行，其余将 plan 换 run。仅执行有条件的组合，选择实际可达的别名。保留原厂工具给出的 iterations、MsgRate、Jetty、post list、CQ moderation 和单位，额外测 `pt-584-1/8/32`，不要把固定连续地址带宽当作稀疏验数。对 bond 另加独立 `--provider-perf` 检查 child post 和轮询放大。所有 bond 案禁用独占 SQ 实验选项。

## 2　复现双组和 CPU Pull

```bash
preview10 u0 aiv-aiv-each-656 41101 --steps 16
# 双端审核后先 B 后 A
bw10 run u0 aiv-aiv-each-656 41101 --steps 16
```

按相同方式展开名称并分配新编号。每台用 `bw10 list u0` 查看所有 flag。先逐 WR 后尾通知，顺序或隔离校验失败则停止该尾通知组合。输入带宽主要以 584 B 为准，另测 KVAF 同行宽的 656、1968 B。逐轮对齐有效 miss 数、工作集、是否有准备时间、FE 数、源和目的介质、核数及均值/最小值。

- `aiv-{base,aiv}-{each,tail}-{584,656,1968}`。每进程两提交核，每核两 SQ。每组每核 512 WR，双组上限合计 2048。期望每批每进程 8192 行时 64 次 post、32 个尾 CQE。`pull-{base,pull}-{each,tail}-{584,656,1968}` 每进程一个核、4 SQ、每 SQ 每波 1024 行，32 WR 一链，整波收齐。8192 行为 256 次 post、8 个尾 CQE。逐项对照都是 8192 CQE。分四格测同样顺序下通知成本和同样通知下调度成本。
- 另跑 `aiv-aiv-{each,tail}-p99-{256,8192}`、`pull-pull-{each,tail}-p99-{256,8192}`。短批和大批都取 p99。`--stats` 查有效预算、初始填充、断供、最长空档、最慢队列和组内偏差。分开加 `--trace`、`--perf stat/record/cache/spe`。每轮核对`实际 WR / 实际 CQE / 推断 WR`，包含 burst、steps。固定 `--poll 1/8/32/64` 做等待开销对照，说明算法内每次的有效 poll 上限。
- 若库身份吻合，按 `field.md` 2I.3 在 A 单独构建检查私有 provider、配置本地 `bw8_provider` 路径。复测 `--template`，同版私有普通提交作对照。BW10 参考循环没有跨组 DB 合并，单独使用 `bw9 plan 新编号 u0 stock --exclusive --order-group 2 --db-group 2 --wqe-replay` 验证合并条件，并以 `--db-group 1` 对照。不得以普通 post 数量冒充实际门铃计数。严禁全局安装替换。若 UMDK 不匹配，仅运行系统路径。

## 3　分离在途、供给、核数和端口

优先小样本筛选平台期及退化点，再对拐点做正式 ABBA，避免全笛卡尔积。一次仅换一项。固定行数和总预算的组与按设备增加资源的组分表。

| 变量 | 名称与操作 | 需要验证的现象 |
|---|---|---|
| Jetty、提交者 | `sq-q{1,2,4,8}-t{1,2,4,8}`，T≤J，总深度 4096 | 固定 T 改 J，再固定 J 改 T。检查实际并发、每核 CPU、核迁移、NUMA 与单队列独占性 |
| 有效请求预算 | `depth-d{1024,2048,4096,8192,16384,32768}` | 加深后软件平均在途和实际吞吐是否同时增加。低负载时以可发 WR 为分母补充填充率 |
| 建队列容量 | `jfs-{512,1024,2048,4096,8192}` 和 `jfc-{1024,2048,4096,8192,16384}` | 固定有效预算，确认设备实际深度、回压、队列内存、cache footprint、空轮询和满轮询 |
| post 宽度 | `chain-c{16,32,64,128,256}`，均为每 256 WR 一个有序边界 | 看 WQE 构造、门铃和 post CPU。用 `--factor post_width` |
| 通知间隔 | `group-{each,tail}-g{1,2,4,8,16}` | 每个 K 保持强序与 fence 一致。比较真实 CQE 与每条推断占用和发流停顿 |
| 调度敏感性 | `aiv-q{2,4,8}-t{1,2,4,8}` 及 `pull-q...`，T≤J | 固定全局预算时组宽也变，属组合对照。另与相同资源的 base 复核 |
| 两路、四路 | `bw10 list u0,u1`、`bw10 list u0,u1,u2,u3`，`scale-{base,aiv}-{each,tail}-t{1,2,4}` | 每设备 4 SQ 并按设备增加额度。全局仍为每批 8192 行，核对每设备行数。`u0,u0` 另作相同设备多上下文控制 |

同一批全局固定预算用 `bw9 plan 新编号 别名列表 stock --queues 4 --threads 4 --depth 2048`，依次传一个、两个或四个别名。与按设备扩容对照。分开测进程对齐和 `--no-align`。固定资源时小批每路链数过少会限制双组，单列每路可并发组数。多路只报签发机共窗总量、各流单独速率和工作量，不用速率之和作为总量。

把小工作集、随机离散源、线性、`bw9 plan 新编号 u0 span` 的 10 GiB 注册足迹和实际触及页数分开。先评估资源，不对所有设备同时扩 10 GiB。已有专用大页且额度允许时，分开变更 `--source-huge-mib 1024` 或 `--dest-huge-mib 1024`，匹配注册范围、源槽、步幅、热点和 CPU，检查实际 hugetlb 页型。禁止临时修改系统页池。CPU dTLB、UDMA 地址转换和链路带宽分别给证据。使用 `--placement bind` 时必须验证全段位置。

## 4　反证与交付

READ 组完成后，单设备用 `write-g1/5/9/13` 再做 `read-batch`、`write-batch-g1/5/9/13`、`pack-r13/64/112`。核对 SGE 及单消息字节上限，B 每轮 CPU 打包耗时和复制字节都要计算，A 逐字节核对目的行与保护区。bond 仅用常规 `bw9 plan 新编号 bond write --group 13 --route iodie --steps 128` 与 G=1 同工况对照。没有 RPC 请求与反馈成本，所有这些数字只作对照。若光侧已有独立获准 DS 资源，再按 `bw10-electric.md` 第 2、3 节，固定 B089 `20124679940b5cd005cefd06351019dc51a0c252` 复核预绑定 Client 的单次大批和小批，不部署主线。

按共同协议自主完成三轮以上有证据的优化。优先验证提交侧 CPU 与在途、轮询与完成、物理端口与远端内存三个相互独立的假设。给出带宽随实际平均在途、J/T、post 宽度和物理口的曲线表，标清均值和最佳值。要求回答 656 B 在什么条件能否达到 KVAF 同口径结果，584 B 可持续最高是多少，瓶颈转移到哪里，还有哪些因素不能区分。如果多核反降，给出最慢组轨迹、运行队列、CPU 热指令和同设备双上下文反例。无法证明饱和时只报已验证下界。最终仅在现场保留复验材料、脱敏摘要和补丁，禁止外传。
