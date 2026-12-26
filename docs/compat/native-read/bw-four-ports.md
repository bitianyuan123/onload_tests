# 双机 2 个 IODie、4 个端口的复验方法

## 1　先确认两个设备能否对应四条链路

管理员提供了“每端 2 个 IODie，每个 IODie 2 个端口”的新环境信息。上一轮 `delivery-b089-bw.log` 第 355–363、408–416、715–740 行未给出双端物理计数，也未运行 bonding。现阶段可按四条候选链设计试验。旧环境的 100 GB/s、新环境的 200 GB/s 都需要现场核实实际连线、协商速率和方向。

| 观察位置 | 源码行为 | 现场含义 |
|---|---|---|
| kernel `b348f069274e`，`drivers/ub/urma/ubagg/ubagg_ioctl.c:90–146` | 先按每个 UE 的 primary EID 查设备，再遍历该 UE 的端口 EID，在同一设备的 EID 表内查不同下标 | 两个 udmaN 设备可能覆盖四个端口。仅按设备名计数会漏掉它们。有效 EID 也可能是别名，需逐口验证 |
| B089 UMDK 25.12，`src/urma/lib/urma/bond/bondp_provider_ops.c:455–531`、`bondp_types.h:33`、`utils/topo_info.h:25–27` | IODie 上下文用 primary EID，内部槽号为 i。PORT 上下文用 port EID，槽号为 2 + 9 × i + j | 若实际端口下标为 0 和 1，两 die 上相应的 PORT 槽为 2、3、11、12。它们与 EID 下标和 DL 计数位分别记录 |
| 同目录 `bondp_api.c:434–455,1487–1513`、`bondp_datapath_schedule.c:97–147` | JFR 查询返回已创建的本地候选。BALANCE 选择还取决于对端有效路径、健康状态和在途负载 | IODIE 级的两个 active 与 PORT 级的四个 active 表示不同资源。二者均需验证实际流量 |
| kernel `drivers/ub/urma/hw/udma/udma_main.c:103–125,227–259` | 查询速率及 lanes 时写入 port_status[0]。UBL 模式的 show_stats 字节字段固定为零 | 不能将一个设备的 port0 速率复制给所有候选边。x4 是通道宽度。双端每条链的速率应另由端口级资料核实 |
| B089 `tools/urma_admin/admin_cmd_show.c:1022–1088`、UMDK `cc31636d` 同路径 1097–1121、kernel `drivers/ub/urma/ubagg/ubagg_topo_info.h:18–59` | B089 记录具体 peer Node。较新工具可输出不带 peer Node 的连通矩阵，一个端口可匹配多个对端 | 带 peer 的拓扑先做双向校对。矩阵中的可达边数不能直接换成链路数。对端范围和各边需要独立确认 |

两端分别记录 `(Node, IODie, Port) ↔ (UE, device, EID index) ↔ 物理计数器`，将一条实际路径标为 p0、p1 等。使用 `pair` 返回的 endpoints 检查每条候选边及其 bond 成员。UE 下标取自 topo 的 IODie 循环变量，不能以 Chip id、Die id、设备名后缀或 EID 后缀代替。若设备存在多个候选 EID，逐个测试路由。两个方向分别校准，READ 的请求方向与载荷方向相反。

## 2　正在运行的实验应如何接续

保持当前实验二进制、流量、工作树不变。先在新目录离线处理已保留的 A/B 同时窗快照。若上轮只采了两口，只说明这两口，用新一轮独立试验补齐。使用新版 `docs/compat/pd-snapshot/urma_topology.py`。原始拓扑、路径、数值地址和 EID 只留现场。以下命令均在现场授权目录运行。

```bash
set -euo pipefail
umask 077
T="${PD:?}/urma_topology.py"
# 仅在上轮已独立确认双方 p0..p3 映射时使用。N 为本采样区间内实际传输的唯一有效字节
python3 -B "$T" compare "$OLD_A" "$OLD_B" --payload "$N" --physical-map-verified --require-links 4
```

旧数据可以判定同一组四个端口活跃与否，结果中 calibrated 为 false，不计算容量。只有两个别名、计数不可信或证据不足时工具会返回非零。保留该结果，进入后续独立测试。`joint_packets` 只反映包活动。

## 3　新环境逐口校准

1. 按[拓扑、裸测和计数器说明](bw-topology.md)的第 3 至 5 节清点 A 和 B，生成两份 inventory 和 pair 结果。先手工核实候选路径。每次改动接线、端口组合、计数映射、驱动或重启后重新校准，使用新的 SESSION。保留现场原始软件版本、端口速率和计数单位。
2. 在两端分别设置相同的 SESSION、TAG、START，按数据方向选择各自的计数器。校准与正式组使用同一套采样配置。在每条候选链单独发流的同时采集所有四口。不可只读选中口。每次确保时钟已校准，开始前和结束后各空闲一段。建议 1 秒一段、8 个活动段，至少有 4–6 秒受控流量。根据试跑调整迭代数和时窗。
3. 逐轮将 TAG 设为 solo0 至 solo3，对应 p0 至 p3。每次只选择已核实的单一端口 EID、单路径、同一方向的大块传输。核对数据和状态。发流结束后等待两个采样器退出。将受控载荷总字节记作每轮的 N0 至 N3。若软件只能绑定 die 或转发可能经多个端口，尝试核实每个端口专属 EID，暂时无法隔离时保留该限制。

```bash
# 每端各自设置。RXn 或 TXn 为经过单位和方向核实的本地物理字节源
if [[ "$SIDE" == A ]]; then
    sources=(--bytes "p0=$RX0" --bytes "p1=$RX1" --bytes "p2=$RX2" --bytes "p3=$RX3")
else
    sources=(--bytes "p0=$TX0" --bytes "p1=$TX1" --bytes "p2=$TX2" --bytes "p3=$TX3")
fi
# 已核准且该内核支持 DL 查询时，可以改用以下形式。F 和 DL 下标按各自映射填写
# sources=(--fwctl "p0=$F0/$DL0" --fwctl "p1=$F1/$DL1" --fwctl "p2=$F2/$DL2" --fwctl "p3=$F3/$DL3")
python3 -B "$T" sample --side "$SIDE" --session "$SESSION" --trial "$TAG" --flow B-A \
    --at "$START" --bins 8 --bin-seconds 1 "${sources[@]}" > "$RUN/$SIDE.$TAG.json"
```

在独立终端或进程发流，按[同一调用多设备实验](field.md)的采样方式避免准入、建连、P/D 写入及释放流量污染。若使用 SDK 的 --capture-at，时间参数须与采样端相同。裸测须另核实工具的附加流量。调用下方命令时，每一项 Ax、Bx 为本端拓扑中已经确认的 IODie/Port，例如 1/0。RAx、RBx 为各端该链路的速率，单位 Gbit/s。两机只在获准的本地工作区处理配对信息。

```bash
python3 -B "$T" calibrate "$RUN/A.inventory.json" "$RUN/B.inventory.json" \
    --link p0 "$A0" "$B0" "$RA0" "$RB0" "$RUN/A.solo0.json" "$RUN/B.solo0.json" "$N0" \
    --link p1 "$A1" "$B1" "$RA1" "$RB1" "$RUN/A.solo1.json" "$RUN/B.solo1.json" "$N1" \
    --link p2 "$A2" "$B2" "$RA2" "$RB2" "$RUN/A.solo2.json" "$RUN/B.solo2.json" "$N2" \
    --link p3 "$A3" "$B3" "$RA3" "$RB3" "$RUN/A.solo3.json" "$RUN/B.solo3.json" "$N3" \
    > "$RUN/calibration.json"
```

- B089 明确指定 peer 时要求反向边吻合。较新工具只有无节点号的 peerless_candidates 时，必须由现场拓扑管理记录独立证明两份矩阵恰好对应这两个端点，才可添加 --peer-scope-verified。多个可达边共用端点时只选经过校准的互斥集合。没有拓扑证据时将物理容量记为未知。
- 校准要求所有端点唯一、时间不重叠、流向相同。每轮各端目标口承载至少 90% 净字节，至少两个活动段仅它满足阈值。程序复核两端字节、背景、载荷和速率。session 和 counter_id 用于检查配置是否一致，不会自动辨认现场换线。校准结果只适用于原采样配置。
- 仅有包计数时继续按上节做活动筛查。某些内核禁用 DL 查询，禁止修改驱动和全局配置以规避限制。无法核实每一条链路时可以另建仅含两条已核实链的实验，不能据此推断其他两条不可用。

## 4　四口同窗、负载比例与速率

完成校准后再采相同会话和计数源的正式组。每个组重新设置 START 和 TAG。N 取此次全部被测调用实际传输的有效字节，不能用请求的逻辑行数乘行长代替去重后的传输量。

```bash
python3 -B "$T" compare "$RUN/A.$TAG.json" "$RUN/B.$TAG.json" \
    --calibration "$RUN/calibration.json" --require-links 4 --payload "$N"
```

| 输出 | 判定 |
|---|---|
| joint_links、joint_bins | 同一组四个口，每口在全窗份额至少 10%，且至少两个相同采样段内各占该段净量 10% 以上并超过全窗平均总速率的 2%。按每段 A 与 B 对应计数较小值匹配。两两交替和短促毛刺不通过。共同活动只精确到采样粒度 |
| capacity.nominal_GBps | 各独立已校准边取双方速率较低值，求和再除以 8。4×400 Gbit/s 对应单向名义 200 GB/s。共享交换路径和内存带宽还可能降低实测上限 |
| capacity.payload_GBps、payload_fraction | 受控 payload 除以双方较长的完整活动采样窗，再与名义总和比较。时间包含活动窗内不发包的间隙。SDK 活跃时间、持续时间、长窗平均值三者单列 |
| capacity.ports、weakest | 每口的双端净字节速率、容量占比、预期流量份额及相对偏差。异速端口按各自速度归一化，weakest 为归一化占用最低者。即使四口都有流量，也可能只有少量有效吞吐 |
| evidence、reasons | 缺失、背景或双端差异超限、单口超过已录速率 110%、不足四路同时活跃等均不能通过。保留未知原因及现场原始计数。门限是本次筛查规则，需同时审阅原始各段 |

## 5　定位多口收益消失的位置

先在同一端口分别测大块和 584 B，随后依次测同 die 两口、跨 die 两口、四条物理路径独立并流、单 bond 的 IODIE 与 PORT、DS 多 Jetty 和显式多设备。保持单向有效总量、链长、通知策略和地址工作集可比，另做每路等压力容量组。IODIE 下按 die 检查成员，PORT 下按四个成员检查，均须再看实际双端字节。无法启用四条显式路径时，继续独立流和 bond 试验。

- 独立流可扩展而单 bond 不扩展，比较每 SQ 在途压力、每物理队列实际投递次数、软件锁与 CPU 成本。B089 `bondp_datapath.c:358–387` 在多设备分支逐 WR 获取发送锁并调用调度，应用层链长无法说明物理门铃数。
- 裸测可扩展而 DS 不扩展，核对实际请求的缺行数、有效字节和每次 SDK 调用的链数。分别对 D 和 A 发起进程收集 poll、perf、SPE、BPF 或 ftrace 诊断。对照线程与内存所在 NUMA、CQ/SQ 资源、跨 die 访存和唤醒到运行延迟。单独报告绑定失败和采样扰动。
- 四条链高负载而有效字节低，检查方向、单位、重放或重试、协议头、后台业务和校验窗口。若活跃速率高而长期平均低，检查发流空洞、SDK 调用间隔和 CPU 提交。单因素修改后以同一采样口径做 AB/BA 和留出输入复测。
