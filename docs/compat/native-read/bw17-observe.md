# BW17 现场规程　TLB、THP 与 HugeTLB

按[双端规程](bw17-field.md)建立目录、绑定环境、定义 shell 函数，并完成 checked。电侧承担地址翻译和 B089，光侧承担单进程多路长测及 64 KiB 对照。A 是 READ 发起端，B 是远端源。每次改变页策略都要排空并重新创建内存池、注册和连接。不要迁移仍注册的内存。本文所有记录先留本站，两机都执行本机部分。

## 1　基线、资源与回滚

```bash
vm17() { python3 -B "$PD/bw17_vm.py" "$@"; }
mem17() { python3 -B "$PD/bw14_memory.py" "$@"; }
vm17 inventory >"$RUN/before.$SIDE.private.json"
getconf PAGE_SIZE
ulimit -l
numactl --hardware >"$WORK/numa.private"
grep -E 'Huge|Mlocked|Unevictable|MemAvailable|PageTables' /proc/meminfo
cat /sys/kernel/mm/transparent_hugepage/{enabled,shmem_enabled,defrag,hpage_pmd_size}
cat /proc/buddyinfo
```

记录每个 NUMA 节点的总量、空闲、各尺寸 HugeTLB 池和伙伴系统各阶空闲块。order i 代表 `2**i` 个基页。连续块信息用于解释分配失败，无法保证会分配成功。核实 cgroup、memlock、hugetlb 控制器限制、其他常驻进程和完整预热成本。每路独立池，4 路每端各 2 GiB 需要每端 8 GiB。留出 Worker、页表、JFS、JFC 和系统内存。先存原值，再做变更。调节只在本站 BW15 结束后生效，不改开机配置。

先做常规基线。需要 THP 才用 `enabled=madvise`，Worker 的 memfd 还要支持 `shmem_enabled=advise`。不全局强制 always。先预览，实际写入必须给未存在的本机恢复文件。下例按需逐行执行。监控任务退出或异常时，在排空和注销后按相反次序逐条恢复，包括分配失败的记录。每项变更跨所有对照保持一致。

```bash
vm17 thp enabled madvise
vm17 thp enabled madvise --apply "$WORK/anon.policy"
# 只在需要测试共享池且内核支持时执行以下两行
vm17 thp shmem_enabled advise
vm17 thp shmem_enabled advise --apply "$WORK/shmem.policy"
# 下组独立执行。NODE17 为所在节点，HUGE17 和 FREE17 单位均为 MiB
pool=(reserve --node "${NODE17:?}" --page-mib "${HUGE17:?}" --free-mib "${FREE17:?}")
rec="$WORK/node-$NODE17-$HUGE17.policy"
vm17 "${pool[@]}"
vm17 "${pool[@]}" --apply "$rec"
vm17 inventory >"$RUN/ready.$SIDE.private.json"
```

`--free-mib` 是目标可用容量，必须是页尺寸整数倍。按节点补差额，保守扣除全系统已承诺未分配量，保留至少 2 GiB 或本节点 10% 的较大者。预留完成后再做基页与 HugeTLB 两臂，避免把动态分配、压缩和容量变化混入稳态。大页不足先减池并对两臂重测，再试较小页。记录 `compact_stall/fail/success`、迁移、回收和失败位置。无需为获得 1 GiB 页重启。多节点逐个记录。恢复会核对启动标识、当前设置与占用，一旦拒绝应检查未退出的进程、尚在注册的池与承诺量。禁止把系统池直接清零。

```bash
# 在试验结束且专用进程已退出后执行，仅恢复实际创建的文件
for record in "${rec:-}" "$WORK/shmem.policy" "$WORK/anon.policy"; do
  if [[ -f "$record" ]]; then vm17 restore "$record"; fi
done
vm17 inventory >"$RUN/restored.$SIDE.private.json"
```

## 2　受控小包与大页

`page-kib` 控制地址分组。先用 B 的实际基页 4 或 64，别把 64 KiB 主机上的 4 KiB 逻辑分组当物理页。以单上下文 J1、T1 开始，按下例生成计划。每一行是一个 trial，用共同规程中 `args16`、`preview16`、`run16` 的顺序执行，B 先监听。编号以本站 FIRST17 为起点，不得复用。先用独立编号 8 步 stream 预热、回读和检查保护区，再执行长测。`--mode checked` 只用于普通路径。固定页重放的验数范围为预热及重放结束，不能证明计时中每轮的数据都改变过。

```bash
pages17() {
  local out="$RUN/$2.$3.jsonl"
  test ! -e "$out"
  python3 -B "$PD/bw17_pages.py" "$@" >"$out"
  python3 -B "$PD/bw17_tlb.py" model "$out" >"$out.model"
  test -s "$out.model"
  printf '%s\n' "$out"
}
base17=(--page-kib "${B_BASE_KIB:?}" --reg-mib 2048 --dest-reg-mib 2048 --span-mib 1024
        --placement bind --size 584 --queues 1 --threads 1 --depth 512)
ordinary=(--source-thp off --dest-thp off)
path17=u0
i=$((FIRST17+2000))
f=$(pages17 "$path17" "$i" sweep "${base17[@]}" "${ordinary[@]}" --steps 4096)
args16 "$f" "$i"
preview16 "${args[@]}"
# 校准两端参数后执行 run16 "${args[@]}"，再依次执行余下各编号
long17=("${base17[@]}" --steps 32768 --page-count 2048 --unique-rows 4096)
pages17 "$path17" "$((i+100))" count "${long17[@]}" "${ordinary[@]}" --low 1024 --high 2048
pages17 "$path17" "$((i+200))" bucket "${long17[@]}" "${ordinary[@]}"
pages17 "$path17" "$((i+300))" sorted "${long17[@]}" "${ordinary[@]}"
pages17 "$path17" "$((i+400))" source-thp "${long17[@]}" --dest-thp off
pages17 "$path17" "$((i+500))" dest-thp "${long17[@]}" --source-thp off
pages17 "$path17" "$((i+600))" source-huge "${long17[@]}" --dest-thp off --source-huge-mib "$HUGE17"
pages17 "$path17" "$((i+700))" dest-huge "${long17[@]}" --source-thp off --dest-huge-mib "$HUGE17"
pages17 "$path17" "$((i+800))" count "${long17[@]}" "${ordinary[@]}" --progress
```

- `sweep` 的 11 点只用于找拐点。分组一固定 1024 个唯一源行，触及 256/512/768/896/1024 组。分组二固定 4096 个唯一行，触及 1024/1152/1280/1536/2048/4096 组。每个上下文仍按 4096×2 个 WR/步执行，报告 WR 字节和去重后唯一字节。不能跨组声称只改变了页数。其余命令各产生两组 ABBA，`axis` 即 `bw7_abba.py --factor`。同样的源行集合用 `random/bucket/sorted` 改顺序，先用 J1 排除跨 SQ 重新分工，再以 J4 等最优配置复验。地址模型只作假设，不能代替计数。
- `--reg-mib`、`--dest-reg-mib` 固定注册大小，`--span-mib` 控制可选源地址空间。首轮按对齐的 1 GiB 范围对比，再做 16/256/1024/2048 MiB 中足以容纳 4096 个分组的档位。保留实际 `footprint.span_bytes`。不足 3 s 则换编号全组延至 65536 步。支持的 HugeTLB 档位为 2、512、1024 MiB。512 走本机 perftest 的 ANY，须确认默认页和实际映射都是 512 MiB。只测实际支持的尺寸。HugeTLB 对照的普通臂未显式设置同端 THP，保持系统 madvise 并确认 `thp_coverage=none`。若普通臂已有 THP，单列为 THP 对 HugeTLB，不能归入基页。另一端策略固定。
- 每次正式比较均保存两端 `memory` 内的 `buffer_bytes/region_bytes/kernel_kib/mmu_kib/vma_kib/vma_anon_huge_kib/thp_policy/thp_coverage/hugetlb/placement` 及 B 的 `page_plan/footprint`。VMA 若只有部分 THP，记录部分占比，不纳入全覆盖对照。检查实际驻留、远端源序列标签、跨页数和每 SQ 触页数。`move_pages` 查询失败、混合节点、THP 不足或错误页长时只能诊断。`--placement first-touch` 可作为独立降级组，不能冒充成功绑定。
- `--progress` 单独跑。`--stats` 需在支持的形状下单独追加给 `bw15_limit.py`，验证平均未回收量、队列断供与空 poll。若不支持就沿用同队列几何的 BW15 统计探针。两项均不进入无采样计分。两端成对重放产生的带宽不可与真实 miss 的去重吞吐直接相除。

## 3　注册阶段观察驱动映射

每种页型和节点组合只在独立启动诊断时运行，避免干扰计分。限定 Linux arm64。先核对运行内核源码或 BTF 中 `udma_register_seg` 返回目标段指针，`ummu_map_pages(domain,iova,paddr,pgsize,pgcount,prot,gfp,mapped)` 的第 4、5 个参数为 size_t，第 8 个为 size_t*。检查两个函数能被 kprobe 跟踪。签名、符号或权限不符就跳过，记录原因。

```bash
bpftrace -l 'kprobe:udma_register_seg'
bpftrace -l 'kprobe:ummu_map_pages'
# 先开采集，等 READY 后由另一终端启动一次全新的注册，完成后 Ctrl-C 正常结束
bpftrace -B line "$PD/bw17_map.bt" "${REG_TGID:?}" >"$RUN/$id.maps.private" 2>&1
python3 -B "$PD/bw17_tlb.py" maps "$RUN/$id.maps.private" >"$RUN/$id.maps.json"
```

REG_TGID 优先指定尚未注册的目标 PID，独占且已确认无其他注册活动时可用 0 覆盖本机全部注册。只统计同一线程在 UDMA 注册期间调用 UMMU 映射的操作，核对注册进出、成功返回次数、请求粒度和 `*mapped`。保留启动结果和 `/sys/kernel/tracing/kprobe_profile` 中有关探针的 missed 计数，采集中读回。任何错配、丢事件或负载归属不清都不作为粒度证据。本地和远端映射、多个设备及多次注册可重复计字节。不要将这些值当作唯一物理内存量。共享页表、已有映射重用或异步内核路径可能无该调用，标记未知。仅归档成功的汇总，不导出原始 BPF 输出。

## 4　持续 READ 的 UMMU、CPU 和内存

先用空闲、单流、换设备、恢复空闲校准两端各 PMCG。按本站事件文件和 ID 匹配，一次一组。计时轮不启用这些采样器。`MEASURE_CPUS` 为逗号分隔的十进制核号，`PMCG17` 为实际 PMCG 编号列表。对 `--progress` 重放启用下列步骤，每次换新编号。B 先开。A 和 B 的 PMCG 及 CPU 掩码可不同。

```bash
id=$((FIRST17+2800))
args16 "$RUN/$id.count.jsonl" "$id"
preview16 "${args[@]}"
work=(python3 -B "$PD/bw15_limit.py" "${args[@]}" --run)
watch17=(capture --kind raw --trial "$id" --session "$SESSION" --side "$SIDE"
  --pmus "${PMCG17:?}" --ummu-events tbu_tlb_cache_hit_rate,tbu_ptw_latency
  --sample-ms 200 --vm-ms 200 --idle 1 --cpus "${MEASURE_CPUS:?}"
  --result "$RAW/t$id-$SIDE/summary.json" --out "$RUN/$id.$SIDE.cap")
mem17 "${watch17[@]}" -- "${work[@]}"
# 核对 pmcg_ids_verified、两端空闲状态与计划后
mem17 "${watch17[@]}" --run -- "${work[@]}" >"$RUN/$id.$SIDE.watch"
```

| 专项 | 每次选择一组或降为单事件 | 要回答的问题 |
|---|---|---|
| UMMU 地址缓存 | `tbu_tlb_cache_hit_rate,tbu_plb_cache_hit_rate` | 同一 PMCG 的小工作集和大工作集是否有稳定差异 |
| 页表走查 | `tbu_ptw_latency,tbu_pptw_latency` 或 `tcu_tptw_cache_hit_rate,tcu_pptw_cache_hit_rate` | 命中下降时走查代价是否也恶化 |
| 请求与响应 | `ummu_req_rate,ummu_rsp_rate`，`ummu_req_average_latency,tbu_rab_buf_use_rate` | 慢时是发起减少，还是在途积压 |
| 其他可用事件 | `tcu_pptw_req_num,tcu_cntx_cache_miss_num`，`tcu_tptw_req_latency,tcu_pptw_req_latency`，`tbu_ptw_pack_rate,tbu_pptw_pack_rate` | 校验请求量、上下文和页表缓存变化，不能把其中任意一项称作 TBU miss 次数 |
| CPU | `--cpu-events cycles,instructions,dTLB-load-misses`，另跑 `cycles,instructions,cache-misses` 和 `context-switches,cpu-migrations,page-faults` | CPU 翻译、IPC、MPKI、调度各自占比。必要时在该 CPU 的 perf list 里查真实 refill/walk 名称，单独 perf stat |

有事件缺失、运行率不足 100%、占用冲突时缩减事件组。不支持 UMMU 时去掉其参数改用 `--no-ummu`，若 perf 也受限，去掉 CPU 范围，仅留 `--vm-ms 200`。记录 `thp_*、compact_*、htlb_*、numa_*、pgmigrate_*、allocstall*、pgscan_direct*、pgmajfault、pswp*`，记录每节点页池和内存变化。全局计数可能受其他进程干扰。不要同时运行两个 PMCG 采集器。采样粒度不足时先延长负载。

```bash
# 仅在本站双端证据可联合读取的目录执行。一个进度文件只能有一个试次
python3 -B "$PD/bw9_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" --trials "$id" --out "$RUN/$id.progress"
clock17=()
if [[ -n ${SKEW_MS:-} ]]; then clock17=(--skew-ms "$SKEW_MS"); fi
a="$RUN_A/$id.A.cap"
b="$RUN_B/$id.B.cap"
mem17 pair "$a" "$b" "${clock17[@]}" >"$RUN/$id.pair"
python3 -B "$PD/bw17_diagnose.py" "$a" "$b" "${clock17[@]}" --progress "$RUN/$id.progress" >"$RUN/$id.diag"
# 比较两个独立诊断试次，例中仅改变触及的页组数
# 完成 id+1 的独立采集后再比较
if [[ -s "$RUN/$((id+1)).pair" ]]; then
  mem17 compare "$RUN/$id.pair" "$RUN/$((id+1)).pair" --axis page_count
fi
```

分别为下一试次生成 pair 文件再比较。`SKEW_MS` 只能填写实际测得的相对时钟误差上界，未校准则留空。按 A 单调时钟与 B 有界墙钟筛选完全落在共同活动窗口内的样本。至少三个有效窗才能比较。保留每项计数原值、运行 ns、窗口宽度、前后空闲值、采集开销和不确定性。命中率为整数，0 可能来自无访问或截断，不补为 100% miss。不做百分比差分、跨 PMCG 相加或把 latency 原值直接换成 ns。`retired_GBps_bounds` 对应启动 perf 至返回的包围窗口，来自各 SQ 进度上下界。若上下界过宽则延长采样窗。DS 在单段测量去掉 `--progress`，给出完整落窗调用的样本数、p50 和至少 100 个样本时的 p99。单独报告整个命令和持续区间的 VM 变化。

## 5　DataSystem 池验收，仅电侧 B089

在专用实例启动前按角色设置。先测无配置的原版，然后做相同大小、节点、NUMA 分配策略和预触页配置的配对。切换时排空并退出对应进程。只改一侧，其他角色仍用相同页型。确认 `RegisterFastTransportMemory` 实际注册整池、客户端实际启用 UB 传输池、接收缓冲和返回的请求属于预期的 arena。内存池启动日志不能证明每个请求命中了该池。

| 目标 | 普通对照 | THP 候选 | HugeTLB 候选 |
|---|---|---|---|
| B 源 Worker 或 A 代理 Worker | `--enable_thp=true --enable_huge_tlb=false`，`DS_URMA_WORKER_THP=off` | 相同参数，改 `DS_URMA_WORKER_THP=on`，同时确认 shmem 策略 | 清除 WORKER_THP，`--enable_huge_tlb=true`，`DS_URMA_WORKER_HUGEPAGE_MB` 设为支持值 |
| D 直读 Client | `DS_URMA_CLIENT_THP=off` | `DS_URMA_CLIENT_THP=on`，确认进程未禁用 THP | 清除 CLIENT_THP，`DS_URMA_CLIENT_HUGEPAGE_MB` 设为支持值 |

THP 两臂清除对应 HUGEPAGE_MB，HugeTLB 取 2、32、512、1024 MiB 中内核支持的一种，按每个 arena 的真实字节整除。不要以所有池的总和代替单次 mmap。内核不支持 MADV_POPULATE_WRITE 或分配失败均记录错误，再用基线配置独立重启。检查每个目标池的 `[URMA_PAGE_AUDIT]` 记录，对 Worker 看 `ShmemPmdMapped`，Client 看 `AnonHugePages`，HugeTLB 看 `ht`、`KernelPageSize` 和已触及字节。用 `hugepage_probe.py` 在预热后、长测中及排空前另取快照，并校验节点池差额。混合映射和覆盖不足的区组独立列示。

```bash
# 受测进程启动前导出，ROLE17=worker 或 client，EXPECT17=base、thp、huge:512 等
export DS_URMA_PAGE_AUDIT=1
# 对每个角色、每个不同的 arena 长度执行
python3 -B "$PD/bw17_ds_pages.py" --log "${POOL_LOG:?}" --role "${ROLE17:?}" \
  --bytes "${ARENA_BYTES:?}" --expect "${EXPECT17:?}" --require-full
python3 -B "$PD/hugepage_probe.py" --process "source=${SOURCE_PID:?}" --ummu >"$RUN/$id.pools.json"
```

全覆盖失败时去掉 `--require-full` 取得实际占比。另核对 `numa_maps`、`smaps_rollup`、`VmLck`、`VmPin` 和节点池消耗，注意 RSS 与 hugetlb 记账口径。没有直接映射证据时，最终只能说系统页策略改变且某项性能随之变化。
