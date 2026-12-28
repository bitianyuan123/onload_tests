# BW8　从 ubctl 端口状态到双机四口实测

**现场提供的 `ubctl ls` 能确认该主机上有 4 个处于 up 状态的 UB 端口。** 两个控制器的 die 编号都是 1，chip 不同。全局记录用 `(主机侧, chip_id, die_id, port_id)`，单机表用 `chip/die/port`。一个 EID、一个 UE、一条 Jetty、一次成功 READ 都不足以确定走了哪个物理口。

| ubctl_id | chip_id | die_id | up，十进制复合键 | down |
|---:|---:|---:|---|---|
| 0 | 1 | 1 | `1/1/4`、`1/1/5` | `1/1/6`、`1/1/7` |
| 1 | 0 | 1 | `0/1/4`、`0/1/5` | `0/1/6`、`0/1/7` |

每个控制器的 `port_count=4` 包括 down 口。只按 `die_id/port_id` 去重会把四个 up 口合成两个。按 `ubctl_id=chip_id` 查找会把两个控制器反过来。该输出没有对端、实际速率、数据方向、经过哪些交换机或哪些端口参与了这次读取。若双方确有四条独立、各 400 Gbit/s、可同时承载 B→A 的路径，单向名义合计才为 200 GB/s。584 B 一条 READ 对应 342.47 M WR/s，协议开销另计。

### 用第二份现场记录交叉检查

`urma_admin show topo` 在这个节点下给出的表如下。横纵坐标均用管理表的 `IODie/Port` 下标，1 表示表中列出该关系。

| 源 / 目标 | 0/4 | 0/5 | 1/4 | 1/5 |
|---|---:|---:|---:|---:|
| 0/4 | 1 | 0 | 1 | 0 |
| 0/5 | 0 | 1 | 0 | 1 |
| 1/4 | 1 | 0 | 1 | 0 |
| 1/5 | 0 | 1 | 0 | 1 |

B131 `admin_cmd_show.c:1113–1136,1691–1708` 默认选当前节点。代码从 `links[iodie * PORT_NUM + port][remote_idx]` 逐个打印真值。每个源口只在首个目标前打印 `Port p:`，缩进的下一行继续使用这个源口。共 4 个源口、8 条关系。B131 `lib/urma/bond/utils/bondp_topo_info.c:290–357` 用目标 EID 查目标节点的矩阵，再生成端口与 primary 的候选关系。本机打印的一行不含目标节点号，也不指明一条 READ 实际选了哪条路径。

对 4 号口，两个源分别去目标 0、1 或 1、0，5 号口同理。若两侧关系互相印证，恰有四种两端均不重复占口的配对。分开验证 4 和 5 号口的同序、交叉配对，再试同序/同序、同序/交叉、交叉/同序、交叉/交叉。**这是试验覆盖表。** 设备未提供选路能力时，记录观测到的配对和未覆盖项，禁止用队列号或 EID 序号冒充选路结果。同一源能换对端时，每个组合用独立的一组单流校准，不能把互斥关系同时交给 `joint`。

`IODie 0/1` 与两控制器的 `die_id=1` 分属两种编号。先查 `Dev → UE → Chip id / Die id → Primary eid / Port eid → 本机 sysfs 下标`，再对照 `ubctl`。工具只输出地址匹配后的候选下标。匿名化配置下映射若仍有多个候选，用短流校准，不按设备名猜测。

## 一、历史测量与源码证据

BW5 的 `b089-bw5-archive.log` 第 18、9341–9344、9467–9471、9530–9533、10575 行分别记载了 2 MiB 连续 READ 约 47.31 GB/s、头文件差异、导入失败和未取得物理字节计数。两组 e2 设备的跨机传输成功。部分 e3/e4 组合、bond 的失败发生在 Jetty 或段导入阶段。已有记录缺少逐设备、逐 EID、双端参数与逐口字节差分，无法证明只有两个物理口可用，或其他组合在不同路由和优先级下一定不可用。旧环境、旧试验别名和本次主机清单应分别存档。

| 观察对象 | 源码和字段 | 能得到什么 |
|---|---|---|
| UDMA 名称 | openEuler kernel `b348f069274e`，`drivers/ub/urma/hw/udma/udma_main.c:533–538,786–790` | `udmac%ud%ue%u` 拼接 chip、die、UE。也可使用 `udma%hu`。设备另存 `port_id` 与 `port_logic_id`。例如 e2 只表示 UE 2。旧脚本按 `udma[0-9]+` 过滤时会漏掉 BW5 的全部六个新式设备名 |
| 设备状态 | 同文件 103–125、227–252 行及 `include/ub/urma/ubcore_types.h:560–575` | 这个内核枚举 12 对应 400G。驱动只填 `port_status[0]`，宽度取 lanes。UBL 下查询逻辑端口包数，`tx_bytes/rx_bytes` 写 0。不能把这个 0 当作无流量，也不能把设备速度复制到每个 DL 端口 |
| 逻辑拓扑 | B089 UMDK `src/urma/tools/urma_admin/admin_cmd_show.c:1022–1088`、B131 同文件 1113–1136 和 1173–1199 行，较新 `cc31636d` 同文件 1097–1118、1157–1184 行 | `IODie`、`Port` 在拓扑表内使用数组下标。UE 另有 chip、die、primary EID 和 port EID。新版可输出同一源口对应多个目标的矩阵。双向匹配后仍只是管理面候选 |
| bond | B089 `src/urma/lib/urma/bond/bondp_provider_ops.c:455–531`、`bondp_datapath.c:236–385`、`bondp_datapath_schedule.c:97–147` | IODIE 以 primary EID 建上下文，PORT 使用成员的 port EID。BALANCE 按可达状态和在途量调度。JFR 查询到的 enabled、active 是逻辑成员状态。即使只有一个可用 UE，也应测该 UE 的不同合法 EID、队列与路径是否分流 |
| 控制器身份 | 内核 `include/uapi/fwctl/{fwctl.h:39–69,85–92,112–137,ub_fwctl.h:16–44,385–412}`，`drivers/fwctl/ub/main.c:220–254,269,324–362` | `FWCTL_INFO` 核实设备类型 5。只读 `QUERY_DEV_INFO=0xAAAA` 用 8 B 匹配结构，返回实际 chip 和 die，即使输入提示值不匹配。多个 fwctlN 报同一 chip/die 时，自动归因停止 |
| DL 累计字节 | `drivers/fwctl/ub/ub_cmd.c:1381–1492,1820–1855`、`ub_common.h:50–55`、`drivers/ub/ubase/ubase_stats.c:13,388–471` | `QUERY_DL_RT_BANDWIDTH=0x1c` 输入 32 位端口位图。对本例每个已核实的控制器各查一次 `(1<<4) \| (1<<5) = 0x30`。输出最多 64 条 `port_id, is_valid, tx, rx`。按返回的 ID 查找，内核已做 flit × 20，直接对累计字节差分 |
| 适用条件 | `drivers/fwctl/ub/main.c:14–63,94–133,140–174,184–205` | 有硬件版本、命令频率和权限限制，部分硬件明确禁用该 DL 查询。BW5 的 B089 指 DataSystem 版本，现场 URMA 头和库为 B131。开发机核对的源码不能代替当前机器的 ABI、权限和实际有效值 |

## 二、只读清点与试验准备

脚本使用标准库和同目录的 `urma_topology.py`。`bw8_ports.py` 不设置路由、建连接、改配置或发业务包。数据面由原有 `bw5_native.py` 或 DS 试验独立提供。A 是接收数据的机器，B 保存源。READ 由 A 发，WRITE 由 B 发，载荷方向均为 B TX → A RX。

两个终端设置相同的 `SESSION`，每端设置自己的 `SIDE=A` 或 `SIDE=B`。用新现场目录 `RUN`，令 `PD` 指向同一提交的 `docs/compat/pd-snapshot`。原始日志、IP、EID 内容、详细配置和诊断文件留在现场。命令约定所有输入路径都指向现场授权位置。

```bash
set -euo pipefail
umask 077
P="$PD/bw8_ports.py"
mkdir -p "$RUN"
python3 -B "$P" scan --side "$SIDE" --session "$SESSION" > "$RUN/$SIDE.list.json"
# 先核对内核和 fwctl 只读 ABI，确认权限。未核实则只执行上一条
python3 -B "$P" scan --side "$SIDE" --session "$SESSION" --probe-fwctl > "$RUN/$SIDE.inv.json"
```

`scan` 读取 `ubctl ls`、`urma_admin show topo`、ubcore/uburma 两套 sysfs。保留设备、NUMA、EID 下标和候选关联，省略原始地址。可用 `--ubctl-log ubctl.txt --topo-log topo.txt --sysroot saved-root` 离线重放，后两项可省。离线清单不能用于实机采样。两份清单在现场同一分析位置可见后执行

```bash
python3 -B "$P" candidates "$RUN/A.inv.json" "$RUN/B.inv.json" > "$RUN/pair.json"
```

- `matrix.source_ports`、`relation_count` 按唯一端点和唯一关系计数。`port_labels_agree` 只检查 4、5 各出现两次这类端口号及重数的一致性，不会确认芯片对应。`admin.peerless_candidates` 取双方无节点标记的矩阵交集，`admin.four_way_candidates` 在四对四且端口号与本端清单相符时枚举端点不重复的组合。缺少对端清单时不能据此宣称两端已互通。
- `up` 是本端物理口。两端的 `endpoints` 是可进一步核查的设备与非零 EID 值对应的下标，**下标 0 可以有效**。两表之间没有按数组位置生成的对应关系。`admin` 中的候选边不参加流量结论。
- `ready=true` 只表示所有 up 口有唯一的 fwctl 控制器且一次 DL 读取返回有效。出现 `counter_errors` 时核对内核、权限、设备类型及输出。若另有已验证的逐口累计字节文件，可用在线清单加 `sample --byte-file 0/1/4="$RX04" ...`，逐一列出本端全部 up 口。A 取 RX，B 取 TX。必须独立确认单位、方向和物理覆盖范围。禁止使用聚合设备、IP 字节、包计数、设备速度或 SDK rail 计数替代。缺证据仍继续逻辑性能试验，物理分流留为空。
- 先确认管理员允许的两端设备和互联范围。对同一允许的 A/B 组合，按已配置的 CTP/RTP、优先级和 EID 下标做最小双端验数，记录控制连接、导入段、导入 Jetty、post、完成、校验分别是否成功。只在成功组合上跑长窗。按单设备多个合法 EID、不同 UE、同 chip、跨 chip、独立多进程、bond STANDALONE 和 BALANCE 的 IODIE/PORT 依次核查。不要因某个 EID 的失败就判定该设备的其他成员失败。

## 三、逐条路径单独发流，双端完整采样

1. 给每次试验分配新的正整数 `T`。记录两机时钟状态，取覆盖整个采样期的相对时差上界 `SKEW_MS`。未核实时不能填 0。双方共用一个将来整秒 `AT`。采样前启动接收端，随后启动发起端，预留充分的建连和预热时间。采样和发流应在**每端同一 shell** 连续执行。需要对比不同模式时保留相同 CPU、NUMA、数据量、地址轨迹与在途预算。
2. 默认采样包含 `[AT-1,AT)` 空闲段、`[AT,AT+8)` 测量段及之后一个空闲段。发起端在 `AT+1` 发流。至少 2 个采样段有持续信号，建议稳定负载 3–6 秒并留出尾部校验时间。先试跑估计用时。8192×584 B、burst=4、2048 步共 39,191,576,576 B/流。10 GB/s 时约 3.92 s。速度偏低就增大 `--bins`，偏高就增加步数或 burst，确认接收窗口足够。不要让预热落入前空闲段。

```bash
# 每端分别设置 CFG、BIN、RUN。两端用相同的 T、AT、BASE_PORT、PATHS
python3 -B "$P" sample "$RUN/$SIDE.inv.json" --trial "$T" --at "$AT" --bins 8 \
    > "$RUN/$SIDE.$T.json" &
sampler=$!
python3 -B "$PD/bw5_native.py" --config "$CFG" --binary "$BIN" --side "$SIDE" \
    --out "$RUN/t$T-$SIDE" --port "$BASE_PORT" --trial "$T" --start "$((AT+1))" \
    --tool sparse --op read --route ctp --priority 0 --paths "$PATHS" \
    --rows 8192 --bytes 584 --pattern sorted --stream --burst 4 --steps 2048 \
    --chain 32 --depth 512 --jfs 1024 --jfc 4096
wait "$sampler"
```

优先级 0 是 BW5 的示例，两端按实际许可和支持配置。单独试验的 `PATHS` 只填一条路径别名。短验数需另测关闭 stream 的逐窗校验。取二进制哈希、两端 `summary.json` 和 `local-*.log`，在现场运行以下命令。这里 `AR`、`BR` 为两端输出目录，`ACFG`、`BCFG` 是当次原始配置。可省略 `--configs`，此时仅记录路径别名。配置给出的设备和下标是声明值，须保留当次路径映射的可信证据。

```bash
python3 -B "$P" solo "$AR/A.$T.json" "$BR/B.$T.json" --skew-ms "$SKEW_MS" \
    --native "$AR/t$T-A" "$BR/t$T-B" --configs "$ACFG" "$BCFG" > "$RUN/solo.$T.json"
```

只有 `evidence=observed_endpoint_pair` 才能用于后续配对。例如发现 A `0/1/4` 对应 B `1/1/5`，是该次受控发流对应的两端口活动，不能由此断定有一根直连线。若一条成功逻辑流同时使用多个物理口，`solo` 会保留各口份额并返回 `unknown`。此时可用 `joint` 不带 `--solos` 复算两端各自的多口活动。重复两次、交换提交核及队列数，检查口对是否稳定。

## 四、四口共同活动与容量

用相同会话、相同采样配置，重新设置 `T` 和 `AT`。可让一个 native 试验含四个路径别名，也可各自发起四组独立试验。后一种方式只启动一对全口采样进程，`--trial` 取第一个试验号，各数据进程的 CPU、端口范围和输出目录要分开。以下示例每个 `--native` 对应一个完整的双端试验。一个试验已有四个别名时只给一对目录。

```bash
python3 -B "$P" joint "$AR/A.810.json" "$BR/B.810.json" --skew-ms "$SKEW_MS" \
    --native "$AR/t810-A" "$BR/t810-B" --native "$AR/t811-A" "$BR/t811-B" \
    --native "$AR/t812-A" "$BR/t812-B" --native "$AR/t813-A" "$BR/t813-B" \
    --solos "$RUN/solo.801.json" "$RUN/solo.802.json" "$RUN/solo.803.json" "$RUN/solo.804.json" \
    --require 4 > "$RUN/joint.810.json"
```

- `--require 2` 可测同 chip 两口、跨 chip 两口。无校准时 `joint_endpoint_windows_only` 仅说明双方各有同一组口在相同时间段内活跃。启用校准后 `joint_paired_DL_windows` 还要求同一组对应口同时满足双端净量一致。两个结论都只精确到采样段，无法排除同一秒内的时分复用。
- `--rates` 可提供 JSON，分别按 `A`、`B` 下的复合键填写双方各口实测协商速率，单位 Gbit/s，例如 `{"A":{"0/1/4":400},"B":{"1/1/5":400}}` 是单条边的格式示意，实测必须补齐所有选中端口。只在已校准、各口分段速率不超过名义值 110%、未选端口份额不超过 2% 时计算，逐边取较慢一端再求和除以 8。缺少逐口证据时省略参数。
- 复算 DS 可把 `--native A_DIR B_DIR` 换为 `--payload "$N"`。N 是落在此窗口的单向传输字节，成功重试、读放大、预热与故障另列。必须保留同窗的开始、结束、真实传输量和验数证据。外部数量按 `external_byte_count` 标记，不能和脚本验证过的 `paired_sparse` 混用。DS 可复用同一采样的单口记录，另以外部字节方式复核。不能把未经内容校验的 perftest 当成正确性证明。

## 五、复算规则与剩余不确定性

| 输出 | 算法与判据 |
|---|---|
| `source` | `bw5_ladder.load_pair` 重读两端日志，确认 trial、形状、实际优先级和验数。逐段读取签发端 `SPARSE_WINDOW/STREAM`，用同机单调时钟算所有流活跃时间交集。禁止跨机相减或混合 READ/WRITE 签发端。`common_series_fraction` 包括中间空隙，`common_active_fraction` 使用 dispatch 窗交集。后者不是所有 SQ 同时有在途的证明 |
| 样本与时间 | 采样前后再查 `ubctl ls`、控制器身份，记录会话和引导周期相关的计数源摘要。试验内每次采样耗时加时点偏移 ≤ 段长 2.5%，相邻单调时长偏差 <5%，双端时钟误差上界 ≤ 段长 2.5%。原生日志的计时起止必须在两端有效采样范围内，所有流活跃交集至少 1.5 段。重启、换端口、设备、驱动或拓扑后新建会话并重做校准 |
| 物理流量 | 各端口按前后空闲速率较大者扣减，保留 `delta`、`idle_per_s`、`net_per_s`、`share`。计数回退拒绝。单口背景量超过总净量 5%、总背景超过 10%、任一侧总净字节/实际传输量不在 0.90–1.75 或两端总量相差超过较大值 15% 时不作归因。DL 包含协议流量，不能从中精确反推出 KV 字节 |
| 口对 | 单独试验两端主口各占 ≥90%，至少两个对应段各只有该口显著活跃。多口试验每口全程净量份额 ≥10%，同一组至少两个段分别 ≥ 当前段总量 10% 且 ≥ 全程平均总速率 2%。校准口对全程及入选各段两端净差 ≤ 两者较大值的 15%。校准不得重叠、跨会话、重用试验号或一端多配 |
| 带宽 | `transfer_window_GBps` 用正式期传输字节除以较长的完整采样时长，含空隙。`source.series_GBps` 用有效字节除以最早开始至最晚结束。每侧的 `DL_GBps` 单独报，A RX 和 B TX 不相加。固定计划回放的最后复验另有一步，记录 `postflight_bytes`，超过正式量 5% 拒收。它可能计入 DL，不能加到正式载荷。容量比以采样时窗的传输速率为分子 |

上述百分比是试验的筛查规则。保留每段值、两端时间、各流交集及失败原因。退出 0 代表完成当前层面的观测，清点时仍要看 `ready`。退出 1 表示证据不足。退出 2 表示输入、权限或采集失败。对于观测不足的组，先检查时间、计数器、背景和互联配置，保留负结果，再继续独立性能对照。

本地回归在 `PD` 目录运行 `python3 -B -m unittest -q test_bw8_ports.py test_urma_topology.py`。测试覆盖双控制器顺序颠倒、十六进制口号、同号不同 chip、B131 设备名、FWCTL 命令布局、响应歧义、计数重置、时钟偏差、交替发流、多进程时间交集和非同号口对。开发机验证限于解析、ABI 模拟和算术。设备可达、控制器支持、实际端口利用率仍需现场实测。
