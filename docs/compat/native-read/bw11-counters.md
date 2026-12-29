# BW11 现场诊断 · UMMU 命中率与 UB 逐口包计数

在电、光组网各自完成 BW10 的无插桩基线后单独执行。目标是用同一输入和配置复验源跨度、队列深度、NUMA、端口分流与性能之间的联系。使用独立编号和目录，禁止在性能排名时启用这套采样。仅在获准的专用机器上运行，保持原有的设备与用户权限，禁止更改系统 perf 权限、全局追踪、路由、固件和页池。不要将原始记录、设备标识、配置、日志或补丁传出现场。

## 先校准接口与时钟

双端使用已经配对验证的 BW11 工作树。`PD` 指 `docs/compat/pd-snapshot`，`RAW` 为本机探针新输出根目录，`RUN` 为新诊断目录。沿用该环境的 `CFG_RAW`、`PROBE`、`PORT`、`PRIORITY`。两端 `SESSION` 使用相同脱敏别名，`SIDE` 分别为 A、B。每次运行使用新编号，命令的编号、签发方向和输出目录应与包裹它的采样器一致。以 `umask 077` 保护原件。实际采样前两端各查一次。

```bash
export PD RAW RUN SIDE SESSION CFG_RAW PROBE PORT PRIORITY
umask 077
ubctl -h >"$RUN/ubctl-help.private" 2>&1
ubctl ls >"$RUN/ubctl-ls.private"
for d in /sys/bus/event_source/devices/ummu_pmcg_*; do
    test -e "$d/events/tbu_tlb_cache_hit_rate" || continue
    printf '%s\n' "${d##*/}"
    cat "$d/cpumask" "$d/events/tbu_tlb_cache_hit_rate"
done
perf stat -a --no-scale -x ';' \
  -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/ -- sleep 1
```

- PMCG 序号按本机发现值填写。系统级事件会混入同一 I/O 路径上的其他流量。先单设备发流校准两个 PMCG 与实际设备的对应关系。`cpumask` 指负责 PMU 的 CPU，不足以推定所选 UDMA 的归属。
- 端口键为 `chip_id/die_id/port_id`。命令 `-c` 用 chip_id，`-d` 用 ubctl_id，`-p` 用物理 port_id。电侧旧复现记录曾把 `-d` 写成 die，不能照抄。脚本复用 `bw8_ports.parse_ubctl`，枚举所有 up 的 UB 口，即使两个控制器的 die_id 相同也会分开。带宽位图和端口索引的语义不同。
- **端口读取可能清空全机计数器。** 先取得该时段所有相关端口的独占采集许可，确认没有管理程序或其他 agent 同时读同组寄存器。没有许可只测 PMU，使用 `--module none --run`。有许可后按现场版本确认 NL、DL 各自的清零语义。先做空闲、已知单向负载、立即再读两次的校准。若负载后连续读数回到背景，设 `--semantics clear`。若保持累计值且只增不减，设 `--semantics cumulative`。混合、空值、读数始终为零、回绕或不明确时停止该组归因。
- NL 默认查询 `ubctl -c CHIP -d CTL -m nl -p PORT -f pkt_stats`，匹配 `ub_umoc_ctph_cnt(TX/RX)` 和 `ub_umoc_ntph_cnt(TX/RX)` 四个字段。只有确认现场版本需要且允许读取整组时才加 `--full-nl`，对应不带 `-f` 的原始命令。不要与 DL 采样混用相同编号。CTPH/NTPH 需分开看，未证实两者覆盖全部数据前禁止汇总为总线路包数。
- DL 用 `--module dl`，命令带 `-f pkt_stats`。本地取一份获准的原始输出，用 `python3 -B "$PD/bw11_counters.py" fields "$RUN/dl.private"` 查看可解析的规范化字段名及出现次数。发布版字段有差异时加 `--labels "$RUN/dl-labels.private.json"`。文件为 JSON 对象，键固定为 `rx_pkt`、`tx_pkt`、`rx_flit`、`tx_flit`，值是对应的四个真实标签。可替换 `--ubctl` 和 `--perf` 的可执行文件路径。字段缺失、重复、脱敏占位和输出格式不符均须单独定位，禁止填零。

## 围住一次真实回放

示例使用同一个已验证的 BW10 调度形状。按环境从独立诊断编号段选取 id，替换示例中的 59001。两端先分别预演并比对输入形状。`capture` 默认仅做预演，读取拓扑和 PMU 属性，不查询包计数、不执行负载。

```bash
id=59001
args=(u0 aiv-aiv-each-584 "$id" --steps 4096)
python3 -B "$PD/bw10_cases.py" plan "${args[@]}" >"$RUN/$id.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.plan" "$CFG_RAW"
cmd=(python3 -B "$PD/bw10_cases.py" run "${args[@]}")
sampler=(python3 -B "$PD/bw11_counters.py" capture --trial "$id" --side "$SIDE"
         --module nl --semantics clear --sample-ms 200 --idle 1 --out "$RUN/$id.counters")
"${sampler[@]}" -- "${cmd[@]}"
```

如到场确认该项是累计计数器，先修改数组再预演。系统不具备 UMMU 事件或 perf 无权时使用 `--no-perf` 保留端口实验。只测 UMMU 时将 `--module nl --semantics clear` 换成 `--module none` 并移除下方的 `--exclusive-counters`。PMCG 只有一个时显式指定 `--pmus 0`。扩展事件可用 `--events tbu_tlb_cache_hit_rate,ummu_req_rate,tbu_ptw_latency,tcu_tptw_cache_hit_rate`。先核对事件文件和 ID。字段为 null、ID 与本地内核不符、事件不可用或复用率不足时，保留证据并按可用配置另跑。

取得独占许可后，READ 先 B 后 A，WRITE 先 A 后 B，确认接收侧开始监听后再启动另一侧。每端各执行一次，待两端退出再开始下一编号。切换设备前先检查单路是否可达与实际端口关系。

```bash
"${sampler[@]}" --run --exclusive-counters -- "${cmd[@]}"
```

`cmd` 也可以替换为 `bash "$PD/bw9_run.sh" run "$id" u0 stock ...` 或现场新增的兼容入口，需生成 `$RAW/t编号-侧/summary.json`，命令以参数数组传递。采样器只接入真实裸探针结果，校验本端实际方向、试验号、配置哈希、完备流数和最终内容确认。真实数据另用 `bw9_evidence.py` 做原件合验。脚本拒绝覆盖旧输出。回放时异常退出的文件保留 status=failed 和已完成的观测，不能拿来做排名。若一端启动失败，另一端按原设备测试规程停止、排空并用新编号重测。

## 解释数据

在两端原件都可通过获准现场路径读取时执行。若没有可靠的双机时钟偏差界，不传 `--skew-ms`。仅当已验证相对最大误差时再加这个参数，单位毫秒。不要用 0 代替未知误差。

```bash
python3 -B "$PD/bw11_counters.py" pair "$A_JSON" "$B_JSON" >"$RUN/$id.pair"
```

1. `snapshots` 留存逐口计数与读取起止时刻。连续读取四轮，依次围住前空闲、整次回放和后空闲。读清模式直接取右端读数，第一轮仅清除遗留计数。累计模式对左、右端做差，计数变小则拒绝。按每口的读取时长计算时间上下界，再用前后空闲速率估计 `net_min/max`。这是背景假设下的估计区间。额外并发流量、其他读者清空计数、连接建立和预热都会影响结论。`--idle` 可延长到 30 秒。
2. `ports` 给出各字段的三段分子与时长。`pair` 核对两端身份和输入哈希，对每个 A RX/B TX、A TX/B RX 字段计算净计数区间的差距 `gap` 及相对差距。默认只比全口总计。有两端单路校准证据时可加 `--links MAP.json`，给出覆盖全部 up 口的 A→B 端口键一一对应表。多对多、未知或未承载口保留原始分布，禁止按端口序号猜配。即使总数一致也不能证明四口均衡，零流量的 gap_fraction 为 null。没有链路编码和协议证据不把 flit 或 packet 换算成 GB/s。有效带宽用同签发机回放的真实公共墙钟。
3. 每个 PMU 样本独立执行一次 `perf stat -a --no-scale -x ';' ... -- sleep 0.2`，不用 `-I` 对累计比例相减。每个样本保存原值、事件运行时长、调度占比及采样进程时间范围。只保留事件齐全、显示运行比例 100% 的有效窗口。`running_pct` 是 PMU 运行占比，`hit_pct` 才是设备命中率。零值可能表示无请求、零命中或整数截断，标 null 并保留 raw。端口和 PMU 的采集范围不同。前后各一段空闲 PMU 用作背景对照，命中率不可做背景减法。
4. `pair.ummu` 只认可完全落在签发侧所有流共同活跃区的完整采样。签发侧用单调时钟，另一端用已经扣除双机偏差界的墙钟窗口。`clock_bound_required` 表示远端样本只有原值。时钟跳变、窗口过短、缺少有效样本不能给出稳态归因。若采不到至少三个稳定样本，先延长负载，再将 `--sample-ms` 降至 100。必要时在专用辅助核采样并比较采样开销。不要将按时间取均值的百分比称为全量请求加权命中率。
5. 反证实验至少四组。固定布局与队列只改源槽数，固定有效字节只改步长，固定注册跨度改变实际触及页数，固定源工作集只改 SQ 供给。源和目的 NUMA 分开改变。已预留专用大页时再用同输入对照页型，记录两个 PMCG 在两端的方向、命中率、实际在途、CPU/行、有效 GB/s 和各口计数。保持相同轨迹和明显超出启动时间的测量长度。关联变化可说明命中率相关，无法单独排除缓存行拆分、内存控制器负载与路由影响。

## 核验依据

- 本地内核 `b348f069274e` 的 `drivers/perf/hisilicon/ummu_pmu.c` 第 79、106、115、668–714 行将 `0x20` 命中率算作整数 `100 × cnt0 / cnt1`，任一计数为零则返回零。`event_update` 直接写入该比值。`ummu_req_rate`、`tbu_ptw_latency` 也由比例计算，未经单位和分母校准，不能当请求总量、纳秒延迟或带宽。`Documentation/admin-guide/perf/ummu-pmu.rst` 限定同时至多 8 个事件。
- `drivers/fwctl/ub/ub_cmd_reg.c` 第 24、78、886 行分别处理 NL、DL 和 PORT_PKT_STATS。命令为读操作，寄存器是否读清仍须现场确认。用户提供的 `-d ub_ctl_id` 语义依现场 `ubctl -h` 核实。UMDK `cc31636d34bd` 的 `src/urma/hw/udma/udma_u_jfs.c` 第 596、676 行区分本地 WRITE 源 SGE、READ 目的 SGE 与单个远端起址。WR、链路包与 flit 不可等同。
- BW9 电侧原件第 207–360 行部分计数为 `<hex>`，单路 B 侧记录缺失。光侧第 1248–1274 行的两个负载样本在 PMCG0 给出 99 和 44，PMCG1 同时从 0 至 16。缺共同窗口和原始事件分母，不能据这两个值独立确认设备饱和。以上命令用于补齐这些证据。
