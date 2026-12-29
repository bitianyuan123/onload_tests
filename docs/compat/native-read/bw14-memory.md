# BW14 双端 NUMA、UMMU 和 CPU 对照

本节接续 [BW12 原生 READ](bw12-raw.md) 和 [BW13 完成队列](bw13-session.md)。先使用已通过内容检查的程序跑无采样基线。用 [bw14_memory.py](../pd-snapshot/bw14_memory.py) 包住同一命令做诊断轮，随后关掉采样再复测。每次使用新编号和新文件。复用已确认的设备别名、CPU 及内存节点，禁止在节点切换后照抄上一套拓扑。电侧仅测 B089 DataSystem，光侧测原生 READ。

## 归因范围

| 观测 | 时间和空间范围 | 需要同时满足的条件 |
|---|---|---|
| 原生 READ | A 端所有流最早开始至最晚结束。采样只取所有流共同活动区间内的完整窗 | 双端程序通过验数，另用原有双端证据工具复核各 SQ、WR、CQE、交叠和重放结果 |
| DS | D 在 A 机启动。用实际 `indexed_bandwidth.py` 输出中计时循环的起止，包含生成输入、统计、验数和释放。另报仅 SDK 调用的带宽 | A 上的命令产出全新 JSON。B 上只观察已在运行的源 Worker。每个调用都落在计时循环内 |
| UMMU | 两台机器分别读取 PMCG，默认 0、1。每个样本独立运行一次系统级 perf stat | 先用单设备发流校准归属。别的进程可以产生流量，PMCG id、CPU 归属和 UDMA 名称之间不能按序号推断 |
| CPU | 独立选择 `--cpus C0,C1,...` 的核集合或 `--pid PID` 的存活进程。CPU 和 UMMU 各自独立取样 | 核集合含该核所有任务。固定一个覆盖最宽方案的专用核集合，避免改变 JFC 数时一起改变采样范围 |
| 物理放置 | 裸探针用 mbind、预触页和只查询的 move_pages，报告整个已注册区的驻留节点、页型、跨度、触页集合。DS 可额外读常驻进程的 numa_maps | 进程驻留统计包含其他 VMA，不能据此确定 DS 某个对象或 UDMA 页表映射。大页只用现场已有的专用配额 |

脚本不访问读清寄存器，不改变亲和性或内核参数。若需物理端口计数，单独按 [BW11 计数规则](bw11-counters.md) 执行。不要让两个采集器同时读清同一计数器或争用同一组 PMCG。

## 两端采集

以下命令使用现场既有的环境变量。会话名为不带路径的共同实验别名。每侧 `RUN` 为独立私有输出路径，`SIDE` 为 A 或 B。每个试次的 `id`、源形状、队列几何和种子在两机相同。`MEASURE_CPUS` 使用当前机器的十进制 CPU 编号，以英文逗号分隔，不能填范围。机器上的 PMU 编号按实际情况传入。先查两个事件的描述和 CPU 支持情况。

```bash
umask 077
mkdir -p "$RUN"
export SESSION PD SIDE CFG_RAW RAW PROBE PORT PRIORITY
for p in /sys/bus/event_source/devices/ummu_pmcg_* ; do
    test -r "$p/events/tbu_tlb_cache_hit_rate" || continue
    echo "${p##*/}"
    cat "$p/events/tbu_tlb_cache_hit_rate" "$p/cpumask"
done
perf stat -a --no-scale -x ';' -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/ -- sleep 1
perf stat -a --no-scale -C "$MEASURE_CPUS" -x ';' -e cycles,instructions,cache-misses -- sleep 1
```

### 裸 READ

从一条已核准的路径开始。生产计分和诊断分别使用未占用的新编号。实验前在各端确认 `CFG_RAW.path_cpus` 和 `path_nodes`。若第一轮只做可达性验证，使用原有 checked 流程。下面给出连续流示例，先执行两端预演，正式诊断先启动 B，等监听后再启动 A。

```bash
id=186101
args=(u0 stream-584-wide-repeat "$id" --placement bind)
python3 -B "$PD/bw12_cases.py" plan "${args[@]}" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
work=(python3 -B "$PD/bw12_cases.py" run "${args[@]}")
observe=(python3 -B "$PD/bw14_memory.py" capture --kind raw --side "$SIDE"
         --trial "$id" --session "$SESSION" --sample-ms 100 --pmus 0,1
         --cpus "$MEASURE_CPUS" --result "$RAW/t$id-$SIDE/summary.json"
         --out "$RUN/$id.$SIDE.cap")
"${observe[@]}" -- "${work[@]}"
"${observe[@]}" --run -- "${work[@]}"
```

可将 work 数组换成 BW14 的单进程多设备或分进程命令，指向同一次启动的本地原始 summary.json。要验证源 NUMA，只在 B 修改 `path_nodes` 的一个别名，A 的内存节点和两侧 CPU 均不动。反向验证目的 NUMA 时只改 A，并恢复 B。不要对已注册内存做迁移操作。无权读回实际驻留、结果为混合节点或只记录了期望节点时，工具会保留原始证据，拒绝把这次试验列入受控对比。

### DataSystem

沿用已核验的三端启动条件和授权，读取端仅限 B089。每台机器为稳定的硬件和部署条件提供 `--inventory` JSON。建议纳入软件构建标识、端点、CPU 池、内存策略与启动配置，排除试次号、会话随机数及本次唯一实验变量。工具仅保留指纹。默认裸测用 CFG_RAW，排除经实际读回核实的 path_nodes，DS 用 CFG5。两端各自的指纹在不同轮次必须一致，不要求跨主机相等。

先在 B 运行以下采样，`SOURCE_PID` 是已运行的本地源 Worker。选择足以覆盖 D 端启动、准备、四段回放和结束的时间。若 PID 无访问权限，改用独立核集合，或去掉 CPU 选项。B 不启动额外的 DS 实例。

```bash
id=186201
python3 -B "$PD/bw14_memory.py" capture --kind ds --side B --trial "$id" \
  --session "$SESSION" --inventory "$INVENTORY_B" --sample-ms 100 --pid "$SOURCE_PID" \
  --out "$RUN/$id.B.cap" --run -- sleep 75
```

在 A 的 D 进程环境中启动同批次真实 SDK。先完成小批与程序正确性验证。以下为计划复用与即时建表的同会话交替试验。

```bash
id=186201
output="$RUN/$id.index.json"
python3 -B "$PD/bw14_memory.py" capture --kind ds --side A --trial "$id" \
  --session "$SESSION" --inventory "$INVENTORY_A" --sample-ms 100 --cpus "$MEASURE_CPUS" \
  --result "$output" --out "$RUN/$id.A.cap" --run -- \
  python3 -B "$PD/bw12_ds.py" run large --stage plan-abba --cycle 1 --windows 1024 --out "$output"
```

如果只跑一个阶段，使用 `--stage indexed` 或 `--stage prepared`。对于状态不可重放的输入，保留原始动态 TopK 路径。只在两端确认支持后使用扩展的 `--cpu-events cycles,instructions,cache-misses,context-switches,cpu-migrations`。不支持 UMMU 时可以指定 `--no-ummu` 并提供 CPU 范围，仍可做 CPU 对照。事件名称不符、权限不足、PMU 复用或计数缺失不能补零。

## 现场合验与反证

两端采集原件仅在获准的现场路径读取。B 侧依赖跨机墙钟，`SKEW_MS` 必须是当轮实际测到的相对偏差上界。未核实就省略 `--skew-ms`，保留远端原值，禁止填写 0 代替未知。

```bash
mem14() { python3 -B "$PD/bw14_memory.py" "$@"; }
for id in 186101 186102 ; do
    mem14 pair "$RUN_A/$id.A.cap" "$RUN_B/$id.B.cap" --skew-ms "$SKEW_MS" >"$RUN/$id.pair"
done
mem14 compare "$RUN/186101.pair" "$RUN/186102.pair" --axis src_numa >"$RUN/src-numa.json"
id=186201
for block in 0 1 2 3 ; do
    mem14 pair "$RUN_A/$id.A.cap" "$RUN_B/$id.B.cap" --skew-ms "$SKEW_MS" \
        --block "$block" >"$RUN/$id.$block.pair"
done
mem14 compare "$RUN/$id.1.pair" "$RUN/$id.0.pair" --axis ds_plan
mem14 compare "$RUN/$id.2.pair" "$RUN/$id.3.pair" --axis ds_plan
```

命令中的 186102 表示另一次完整重复、只修改 B 上目标内存节点的试验。普通单阶段结果不传 `--block`。ABBA 的 0、3 为复用计划，1、2 为每次重新组织，例中两次都输出复用相对重新组织的吞吐比。用不同试次再做一次反向次序及保留集检验，报告两轮的方向和范围。不要合并不同测量范围的绝对带宽。

- 原生对照支持 `src_numa`、`dst_numa`、`rotate`、`stride`、`source_huge`、`dest_huge`、`shared_jfc` 和 `processes`。一次只动一个因素。前后注册区大小必须一致，大页按 VMA 实测校验。改变物理页型可能同时改变 UMMU 的访问局部性，不能只凭页型断言设备翻译粒度。优先同一注册跨度下比较 wide-repeat 与 wide-rotate，再检查同一行数的 stride1/8/128。
- DS 对照支持 `ds_plan` 和 `ds_jfc`。后者还要用 [bw13_completion.py](../pd-snapshot/bw13_completion.py) 核对实际 JFC 配置和完成计数。保留 poller 与 issuer 的 CPU 集合。同一进程的 CPU 记录不能对多个上下文重复相加。
- `cost` 区分裸测签发线程 CPU、去重进程 CPU 和 DS 的 D 进程整段 CPU，各按 WR 数归一。D 侧整段 CPU 包含测量与校验，Worker 代理时不含 A Worker CPU。裸测另报每次 poll 的平均 CQE 和空轮询率。开启 `--stats` 后，`mean_unretired_wr` 是各 SQ 提交后尚未回收的 WR 时间积分之和除以总墙钟，`budget_fill` 再除以总预算。结合断供时间占比区分供给不足与回收滞后，不能用它代替真实硬件执行深度。
- 配对输出 `series_GBps` 用整次实测墙钟，`sdk_GBps` 用各次调用耗时之和。诊断采样覆盖整个回放区间，含调用间隙。A 端 `sdk_duty_in_sample` 给出各采样包围区间内 SDK 活跃时间占比，不得将窗口内所有事件都算作 SDK 开销。CPU 的 IPC、Cache MPKI 用完整窗口内的计数之和求比值，保留样本与前后空闲记录。CPU 的每秒计数按外层包围区间归一，包含采集进程启动开销。PID 休眠造成的未计数窗会剔除并单列。
- UMMU 事件 0x20 是整数比率。每个样本重新启动 perf stat，禁止对连续读数做差，也不从百分比中减去空闲值。若出现 0，按无流量、整数截断或零命中均可能处理，保留原值并将该组中位数记空。PMCG 之间不相加。用每个 PMCG 自身的样本分布和时间相关性做对照。
- 受控比较要求每轮至少 1 秒、各流交集至少占包围区间 80%、每个已启用的计数组至少三个完整窗。短批次不足时保留原始结果，另做较长诊断轮。每侧每组最多 2000 个样本。时钟跳变、源端窗口不能对齐、启动或结束阶段未覆盖的样本均需排查。重复观察吞吐差异后再用相同配置的 perf record、SPE 或调度跟踪定位热点，别用插桩成绩替换正式带宽。
- 所有原始证据按现场数据管理约束保存在本地，归档仅整理允许的脱敏文本。关联键为会话别名、试次号、阶段编号、输入和输出摘要。对外摘要去掉 PID、主机名、命令私参和地址。
