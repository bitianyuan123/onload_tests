# B089 双机 URMA 拓扑、负载均衡与物理口验收

## 1　现场记录能支持的判断

`delivery-b089-bw.log` 第 326–416、418–436、715–740 行显示，原测使用两个裸设备，代理启用双 rail 后报流失败。没有完成 bonding、物理口计数、聚合 WRITE 或框架 CUDA 对照。单独跑通两条路径证明存在两个可用的设备选项，还需双端拓扑与同时窗流量证明路径独立性。两口与四口的上限都应根据新一轮实测接线重新求和。旧档案中“两端各两个 400 Gbit/s 口”只对应 B→A 100 GB/s。每口 x4 通道、双向和 bond 设备都不能重复计算。

B089 源码路径以下相对于配套 UMDK 25.12 的 `src/urma`。运行时先核对安装包、实际动态库和构建版本。主干 provider 的调度行为已有变化。

- `tools/urma_perftest/perftest_parameters.h:94–99` 和 `perftest_run_test.c:2520–2545` 用 2²⁰ 换算 MB/sec，用 10⁶ 换算 Mpps。按归档的 17 条记录重算，全部通过行宽乘消息率的单位检查。2 MiB 单流分别为 47.326、47.320 GB/s。双流两个平均值相加为 57.235 GB/s，四流合计约 66.10 GB/s。旧档案未保留各流完全重叠的时间边界，后两数只能视作独立均值之和。
- 584 B 单条提交为 1.011 GB/s，`-l 16 -Q 16` 为 9.798 GB/s，`-l 32 -Q 32` 为 9.856 GB/s。前两档同时改变了链长与完成通知频率，实测无法分配两种优化各自的贡献。旧记录未留单条提交的实际 CQ Moderation，B089 默认值为 100。需要明确指定 `-Q 1` 重测。以单口 50 GB/s 为例，584 B 负载达到该速率需要 85.62 M WR/s，未扣协议开销。容量压测应同时报告 M WR/s 和有效 GB/s。
- 历史 `RH2D-final-delivery-v2-20261217` 中双流 bond 有 67.9 和 27.8 GB/s 两个窗口。[hisparse-host 现场工作树快照](bw-host-evidence.md) 的早期文档记载跨机 bond send 失败。业务类型、模式和驱动版本均须复核。以上记录不能决定本轮 bond READ 的可用性。

## 2　面向真实 provider 的测试设计

| 入口 | B089 行为 | 测试约束 |
|---|---|---|
| `tools/urma_perftest/urma_perftest.c:161`、`perftest_parameters.c:891–904`、`perftest_resources.c:231–249` | 配置清零，bond 创建后调用 SET_BONDING_MODE。枚举 0 为 standalone | 仅指定 bond 名和 `--ctp` 不能证明启用 balance。两端都显式传 `--aggr_mode balance`，对照 standalone、active_backup。检查版本是否识别参数 |
| `perftest_resources.c:427–434,520–526` | `--use_bonding` 增加 SGE 预留，`--single_path` 改变调度层次及 multi_path | 此轮使用 RM、CTP、IODie 级，禁用 single_path 与 tp_aware。SGE 配置另测 |
| `lib/urma/bond/bondp_datapath.c:235–286,289–386`，`bondp_types.h:303–306` | standalone 可将整链转为物理 post。多设备分支逐 WR 获取 send_lock、调度、暂存、转换和投递 | 1 次应用层 post 不一定是 1 次物理 doorbell。分别统计应用 post、provider 物理 post、CQE 和各口字节。多设备下保留逐 WR 完成 |
| `bondp_datapath_schedule.c:24–66,98–147,177–202` | balance 以双方可用数量、有效设备、IODie 或端口范围选择最低 sqe_cnt，平局随机。active_backup 选择首个有效设备 | 不强求每个小批恰好 50/50。多个 Jetty 可能降低锁争用。一个 Jetty 也可能覆盖多个物理口 |
| `hisparse-host/hisim/probes/dualhost/urma_probe.c:600–746` | sg2read 以 31 个远端 SGE 和一个本地连续目的组成 WR，计算申报数据量。B089 `hw/udma/udma_u_jfs.c:578–609` 只编码第一个远端源地址和本地目的列表 | 先用三个乱序且非连续的不同 marker、间隙哨兵、非重复目的槽，逐字节核验结果和保护区。缺少该证据时，历史约 26 GB/s 不能作为多远端源精准 READ 的基线 |
| KVAF Direct BatchGet | 按核、Jetty、远端 FE 分配在途任务，单组按参与队列确认完成 | 固定总负载和总在途预算，再各自放宽。分别记录同进程多 Jetty、不同进程、不同远端设备的增益 |

## 3　清点物理链路

以下命令只在获准的现场双机执行。所有路径、地址、EID、设备原始输出和映射表只留当地受控目录。两边分别设置 `SIDE=A` 或 `SIDE=B`，每次运行使用新 RUN。A 发起 READ 时，数据由 B 流向 A。

```bash
set -euo pipefail
umask 077
: "${SIDE:?A or B}" "${PD:?pd-snapshot directory}" "${RUN:?new run directory}"
T="$PD/urma_topology.py"
rpm -qf "$(command -v urma_admin)" "$(command -v urma_perftest)"
uname -r
getconf PAGE_SIZE
lscpu -e=CPU,NODE,SOCKET,CORE,ONLINE
numactl --hardware
urma_admin show --all --whole > "$RUN/$SIDE.admin.local"
urma_admin show topo > "$RUN/$SIDE.topo.local"
python3 -B "$T" inventory --admin > "$RUN/$SIDE.inventory.json"
```

`inventory` 读取 ubcore 或旧 uburma 的设备、非零 EID 下标、队列能力、NUMA、端口状态、速率和宽度枚举、fwctl 候选设备。对照 `admin_cmd_show.c:1022–1085` 解析 IODie、物理 Port、peer、聚合成员及 EID 在本机的匹配，输出中去除 EID 值。默认的 `urma_admin show` 可能只列出 bond。B089 的 active_speed=12 表示 SP_400G，active_width=4 表示 x4。若版本或名称格式不同，按现场表头和对应头文件复核。未知 NUMA、空 EID 或空成员列表均不得写作节点 0 已绑定。

在允许双机共享的受控工作区用两份结果匹配反向边。若机器之间只允许传递脱敏计数摘要，按授权方式在现场核对。禁止外传。

```bash
python3 -B "$T" pair "$RUN/A.inventory.json" "$RUN/B.inventory.json"
```

每条候选记录 `(A.IODie, A.Port) ↔ (B.IODie, B.Port)`，同时登记两端 UDMA 名称、EID 下标、NUMA、实际协商速率、链路状态和计数器别名 p0、p1 等。不同宿主机的同名设备不自动配对。有向边不对称、多个设备共用同一物理口、peer 缺失或拓扑陈旧时，保留错误并逐一验证。对实际授权的每一对端点先各跑短 READ 和 WRITE，再做双方向内容测试。先确认每条底层链都可用，再测聚合。每个别名单独施加负载，其余口保持空闲。记录两端目标口与其他口的净增量，完成计数器校准。

## 4　可复现的传输对照

B089 的 `-P` 是控制连接端口，`-p 0` 才是 RM 模式。仅客户端传 `-S`。使用现有空闲、获准端口并为并发流分配不同的端口。不要按进程名批量清理。每次记录两端退出状态、启动结束时刻、实际参数、stderr，单个失败不能将其余流冒充完整组。

```bash
run_urma_bw() {
    local tag=$1 dev=$2 idx=$3 ctrl=$4 mode=$5 op=$6 size=$7 iters=$8
    local depth=$9 j=${10} chain=${11} cq=${12}
    local extra=() file="$RUN/$SIDE.$tag.log"
    [[ ! -e "$file" ]] || return 1
    if [[ "$SIDE" == A ]]; then extra+=(-S "${B_CONTROL:?approved B address}"); fi
    if [[ "$mode" != bare ]]; then
        [[ "$dev" == bonding_dev_* ]] || return 1
        extra+=(--aggr_mode "$mode")
        [[ "$mode" == standalone || "$cq" == 1 ]] || return 1
    else
        [[ "$dev" != bonding_dev_* ]] || return 1
    fi
    timeout -k 5 90 urma_perftest "$op" -d "$dev" --eid_idx "$idx" -P "$ctrl" \
      -p 0 --ctp -s "$size" -n "$iters" -T "$depth" -J "$j" -l "$chain" -Q "$cq" \
      -N "${extra[@]}" > "$file" 2>&1 || return 1
    if [[ "$SIDE" == A ]]; then python3 -B "$T" perftest "$file"; fi
}
# 逐组在 B 启动，等待控制端口就绪，再由 A 启动对应一组
run_urma_bw bare01 "$P0" "$E0" "$CTRL0" bare read_bw 584 400000 128 1 1 1
run_urma_bw bare16 "$P0" "$E0" "$CTRL0" bare read_bw 584 400000 128 1 16 1
run_urma_bw bare16q "$P0" "$E0" "$CTRL0" bare read_bw 584 400000 128 1 16 16
run_urma_bw bond_s "$BOND" "$EB" "$CTRL0" standalone read_bw 584 400000 128 1 16 1
run_urma_bw bond_b "$BOND" "$EB" "$CTRL0" balance read_bw 584 400000 128 1 16 1
run_urma_bw bond_j4 "$BOND" "$EB" "$CTRL0" balance read_bw 584 400000 128 4 16 1
```

变量 P0、P1、BOND 是已校准的本机设备名，E0、E1、EB 是各自有效 EID 下标，CTRL0/1 为双端对应的控制端口。脚本条件是 A 为工具客户端，READ 流向 B→A，WRITE 流向 A→B。比较 DataSystem 的远端聚合 WRITE 时换成 B 发起 WRITE，使负载方向也为 B→A。确认安装版支持所有参数，缺失参数须标为受限并保留版本，不得静默去掉 `--aggr_mode` 或切换设备。

| 顺序 | 固定条件 | 单变量与判定 |
|---|---|---|
| 1 | 每一裸口、RM+CTP、Q=1、J=1 | READ、WRITE 各测 64/584/1152/7592/16 KiB/256 KiB/2 MiB。先测链长 1，按 1/16/32 递增。大消息显式 Q=1，记录内存占用 |
| 2 | 584 B，裸口，J=1 | 对照 (l,Q)=(1,1)、(16,1)、(16,16)、(32,1)、(32,32)。单列通知频率收益。只有裸设备工具层可用降频诊断，禁止将此作为 SDK 数据正确性证明 |
| 3 | 单进程、固定设备和固定总在途预算 | 裸口、bond standalone、active_backup、balance 各测 J=1/2/4/8。先令 J×T 相等且 T≥l，再固定 T=128/256/512；记录 JFC 深度和总 WQEBB 消耗 |
| 4 | 同一机器、同一方向、各流独立端口、单流已过正确性 | 双流同裸口、双流不同裸口、双流同 bond、4 流每口 2。启动 B 各进程后同时释放 A，分别保存所有 PID 并逐个 wait。做相同核数、NUMA、本地与跨 NUMA 对照 |
| 5 | 相同已验收拓扑与页型 | DS 单 D 单会话单批、再到多请求、多进程。按 4×64 与 8192 行、热/冷、连续/乱序分组，比较代理、直读、RPC WRITE，选优后回到真实框架 |

`-n` 在固定迭代方式中以每个 Jetty 计数，工具报告中已乘 J，切换 J 时按目标总量除以 J，并保证迭代数整除链长，链长不超过深度且是 Q 的整数倍。B089 `perftest_parameters.h:51–67` 限制迭代数最多 100,000,000、JFS 深度最多 15,000；工具校验失败不能推断硬件上限。较大的测试用 `-N` 关闭峰值搜索。工具的 MB 标签换算和 Mpps 交叉检查由 `perftest` 子命令完成，每份输入仅含一个单向 BW 结果。长时稳态另测，不能把多流各自的平均带宽之和当共同窗口速率。

## 5　两端采样和归因

`kernel@b348f069274e` 的 `drivers/ub/urma/hw/udma/udma_main.c:227–259` 在 UBL 上将 show_stats 的两个字节字段置零，包数字段来自 DL 统计。IF 的 IP 字节、逻辑 bond 与成员口之和、查询一次所得零值都不适合作为物理字节证据。

| 数据源 | 采集方式与限制 |
|---|---|
| UB DL 累计字节 | 已核实内核 ABI、获授权并完成映射后才启用 `--fwctl`。使用 FWCTL_INFO 验证设备类型，再以只读 scope 调用 QUERY_DL_RT_BANDWIDTH。每个 fwctl 设备一次查询 32 位端口位图，按驱动返回的 port_id 和有效位取字节。驱动中按 flit×20 换算，用户态不再重复乘。输入是物理 DL 位号，不能用 UDMA 后缀或 EID 下标替代 |
| 其他已校准累计字节 | 使用 `--bytes p0=/本机对应方向的物理累计字节文件`。A、B 端根据数据方向分别选择 RX 或 TX。检查单位、独立来源和单调性。不要使用软件收发统计 |
| 只有 UDMA 包数 | 两端改用 `--admin p0=udmaN`，按现场映射重复传入其他口。内部运行 `urma_admin show_stats --dev udmaN --resource_type 8 --key 0`。只说明包活动，不能换算字节利用率。多 UE 共用计数器时拒绝归因 |
| 缺失 | 记录实际能力、errno 和空闲基线。允许保留 SDK 有效速率与 provider 调度证据，物理口流量写未知 |

内核依据为 `include/uapi/fwctl/{fwctl,ub_fwctl}.h`、`drivers/fwctl/ub/{main.c:31–61,ub_common.h:50–55,ub_cmd.c:1381–1494}`、`drivers/ub/ubase/ubase_stats.c:361–503`。此版本 K0/K1 明确禁用该 DL 查询。不同 ABI 或无权访问时跳过该来源。工具不尝试提权、改变设备配置或调试写入。开发机只验证了协议字节布局与模拟应答。

```bash
# 两机先核对时钟并设成同一个未来整秒 START、相同 TAG。A/B 的 F0/DL0 等分别取自各自校准表
sources=(--fwctl "p0=$F0/$DL0" --fwctl "p1=$F1/$DL1")
# 仅有包数时两端替换为 sources=(--admin "p0=$P0" --admin "p1=$P1")
python3 -B "$T" sample --side "$SIDE" --trial "$TAG" --flow B-A --at "$START" \
  --bin-seconds 1 --bins 8 "${sources[@]}" > "$RUN/$SIDE.$TAG.stats.json" &
counter_pid=$!
# 使用独立前台任务在两端执行发流和等待。最前与最后各保留完整一秒空闲
wait "$counter_pid"
# 以下在现场授权工作区处理两端同组证据
python3 -B "$T" compare "$RUN/A.$TAG.stats.json" "$RUN/B.$TAG.stats.json" \
  --physical-map-verified --payload "$ACTUAL_BYTES"
```

- 先用无流量和单口校准，再固定负载。绝对时钟需独立验证偏差小于采样间隔的 1%。采样在 START 前一个间隔开始，活跃区间为 [START, START+8s)，最后再采一秒空闲。至少提前 10 秒启动采样。用本轮短测时间反推迭代数，将实际发流放入中间 4–6 秒，必要时拉长采样时间。目标为多个区间同时捕获流量。过早结束、跨过边界、重建、后台业务变化、时钟跳变、采样过慢都应隔离重测。
- `ACTUAL_BYTES` 为采样覆盖内全部受控传输的单向字节。固定迭代单向工具按报告 iterations×size 计算，核对额外的预热或重复传输。DS 预先完成准入、建连，单列诊断组，在稳态窗口内只发受测数据。不得将 8 秒采样区间除以某一批的字节，也不允许把混入 P/D 写入、预热或其他请求的计数强行归因给目标负载。无准确覆盖数据就省略 payload，保留未知结论。包数模式不需要 payload。
- `compare` 以实际单调时钟时长换算各段速率，扣除两侧空闲中较高值；同一物理链取 A、B 两端较小净量算份额，不将 TX 与 RX 相加。示例采用保守的筛选条件，单口背景超过总净量 5%、合计超过 10%、两端明显不一致、字节与载荷之比在 0.90–1.75 以外时均返回未知。小负载协议开销很大时需另做报文校准。空闲既有业务不稳定时，即使自动检查通过也要撤回归因。
- 两端已校准且至少两条链各占 10% 以上，并且至少两个采样段内都观察到对应的两条链活动，才标出 multi_link_bytes 或 multi_link_packets。Jain 指数按同速口份额计算。多口同秒有流量不能证明逐周期重叠或吞吐提升。另需同窗有效字节除以首发到末完成的墙钟，并与同总工作量单口最优组配对。按实际物理速率报告各自的净计数速率与应用有效速率，二者的时间边界分别记录。
- 若 bond 不扩展，先定位候选成员、双端激活、逐 WR 路径分配、线程与锁，再看独立双设备是否扩展。用 perf、SPE、调度跟踪和可用的 BPF 对照应用调用数、`bondp_post_send_wr_and_store`、`comp_post_send`、实际 UDMA 提交和完成线程。每组说明哪些符号被内联或不可见。只在诊断构建增加有界的每物理设备计数，不在正式结果中逐 WR 记录。

## 6　按发起进程核算轮询成本

诊断组启动前设置 DS_URMA_POLL_STATS=1。每份输入只含一次启动、一个进程、同一稳态区间，保留该区间所有 rail 的原始计数行及现场时间戳。D 直读取 D，代理取 A。避免长时间混入空闲、预热和退出阶段。

```bash
python3 -B "$PD/urma_topology.py" poll "$LOCAL_POLL_EXCERPT"
```

按 rail 分开计算首末快照之差，输出摘录行号、CPU ns/完成、空轮询率、非空轮询满批率、每次非空取得的记录数和每次休眠的墙钟。无完成时单位成本为空。每路少于两次有效采样、计数重置或有轮询错误，不能用作性能对照。共享 CQ 包含其他业务，只有独占条件下能与同窗口应用计数配对。时间范围以原日志为准，工具不将线程时间换算成全机 CPU 利用率。
