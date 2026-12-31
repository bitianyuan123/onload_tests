# BW28 同步开销定位

BW25 的进程级计数能说明 WAKE 中返回 0 的比例。它不能指明发起唤醒的是读线程、轮询线程、写线程、Python 还是其他库。BW27 的 `waitstack` 只看指定线程的长等待。新增 `syncstack` 在一次独立回放中跟踪目标进程全部线程的 FUTEX_WAIT、WAKE 和两种 BITSET 操作。正式计分保持关闭。

## 操作

在 D 端加载 [BW27 环境配置](../native-read/bw27-field.md)。采样工具独占一个空闲 CPU。检查 bpftrace 能实际关联到两个已知调用点，且没有丢失样本。自检不计入应用证据。

```bash
umask 077
python3 -B "$PD/bw27_doctor.py" --kinds syncstack --cpu "$PROBE_CPU" --out "$RAW/pre-sync"
```

SDK 在 [diag_sdk26](../native-read/bw26-topdown.md) 函数加载后执行。每个候选重新启动 D，用不同 case 和目录。下面比较通知方式，先只看完整输入，再对收益或回退明显的组合追加 io=1 预建输入与无采样 ABBA。

```bash
for pair in 00 10 01 11; do
  (
    export DS_NATIVE_READ_LANE_NOTIFY=${pair:0:1} DS_NATIVE_READ_LANE_TICKET=${pair:1:1}
    id=$((2820+10#$pair))
    dir="$RUN/sync-$pair"
    diag_sdk26 "$id" "$dir" 0 syncstack --bpf-seconds 3 --decode-timeout 75 \
      >"$dir.private" || test -s "$dir/compact.json" || exit 2
    python3 -B "$PD/bw26_topdown.py" --scope sdk --case "$id" --kinds syncstack \
      --out "$dir.audit.json" "$dir" || cat "$dir.audit.json"
  )
done
```

Runtime 使用原有 `bw27-probes.sh read` 即自动采集，筛选使用相同 trace 的代表点。单独补采时用下列命令，pressure 11 对应 BW27 的 B256 远端配置，先核对本站 plan。调整通知方式之前核对该版本启用了异步读线程。用独立一轮 `DS_NATIVE_READ_LANE_STATS=1` 和 `read_index_lane_notify_jobs/ticket_jobs/ticket_wakes` 确认路径实际生效。

```bash
CASE27=2840 bash "$PD/bw27-runtime.sh" sample "$RUN/sync-rt" pressure 11 fusion 0 none \
    --kinds syncstack --start-step 3 --seconds .25 --bpf-seconds 3 --crop-tail --decode-timeout 75
python3 -B "$PD/bw26_topdown.py" --scope runtime --case 2840 --kinds syncstack \
    --out "$RUN/sync-rt.audit.json" "$RUN/sync-rt"
```

## 读数和判定

- `observations[].records[].detail` 给出每个线程、调用栈、进入时阶段、返回类别、入口 CPU、同进程内匿名 futex 地址编号。按 `thread` 关联 `threads[]`，按其中的 `worker` 关联本次传感器的 `cpu.threads[]`，核对核占用、可运行队列、迁核和自愿切出。`pin_hint` 基于绑定核，不能代替栈证据。地址只在单进程短窗口内作线索，地址可能重用。跨进程、跨回放不能按编号合并。
- `full_entries` 为完整 BPF 窗口内四类系统调用的实际入口数。按线程检查 `full_entries_*`。SDK 的 `workload.approx_entries_per_wave` 按同窗口完整波次归一化，分子还含首尾不完整波次，需同时报 `partial`。Runtime 裁剪后不输出该比值。不要用正式 128 步或全程波数作此分母。
- 入口随机抽样，默认 `BW28_SYNC_INTERVAL=1024` 约每 1024 次取一次，`BW28_SYNC_CAP=1024` 是单线程上限。每次抽中在返回前汇总调度切出时间，返回时取用户栈。报告 `full_taken`、`full_returned` 和裁剪后 `samples`。窗口结束时可能仍有尚未返回的等待，统计存在右删失。只对完整样本计算返回比例。WAKE 返回 0 表示当时没有唤起线程，正数表示唤醒了至少一个线程，WAIT 返回 EAGAIN 表示值已经变化。三者都不能单独证明瓶颈。
- `top` 按样本数排序，`offcpu_top` 按样本累计非运行时间排序。`cross_phase` 表示入口与退出前的阶段名不同，跨越多步又回到同名阶段时不会增加。后台线程与主线程阶段重叠只代表时间相关。系统调用的经过时间、线程离开 CPU 的时间均不能当作 CPU 成本或直接累加成请求时延。用独立的线程 CPU、perf cycles/指令/缓存、ftrace 调度、SPE、业务步骤和无采样配对结果确认因果。
- 默认对目标阶段 SDK read、Runtime onload 至少要求 20 个完整样本且 70% 有非系统包装函数的调用者。少样本可降低 INTERVAL 或延长窗口。丢失、达到上限、原始文件过大时提高 INTERVAL 或只跟踪已确认唯一绑定的线程。完整栈及映射保存在本地私有目录。缺少符号时核对 ELF 与调试符号，单独以 `-fno-omit-frame-pointer -fno-optimize-sibling-calls -g1` 构建诊断版。若 libc 或上层库仍断栈，可在另一轮相同窗口用 `perf record -e syscalls:sys_enter_futex -c 1024 --call-graph dwarf,8192 -p "$DPID" -o "$RAW/futex.data" -- sleep 2` 独立复核调用者，不能把不同回放的栈与返回值拼成一次调用。未解析的样本保留缺口。禁止导出二进制、进程映射、原始标识与私有日志。

## 本地 SHM 复核

x86 开发机使用 `measure_rows_cpu.build(..., shm=True)` 生成对应版绑定。每版各单次诊断，B16、上下文 16K、每次 1024 行分两个 512 行窗口、两个读线程，采集 2.5 秒。表格给出实际 WAIT/WAKE 入口总数除以完整波次，首尾还有 1 至 2 个不完整波次。两个数字依次对应 NOTIFY、TICKET。

|绑定|00|10|01|11|
|---|---|---|---|---|
|B089|99,439 / 5,256 ≈ 18.92|117,886 / 8,213 ≈ 14.35|52,073 / 3,464 ≈ 15.03|62,779 / 5,482 ≈ 11.45|
|主线|96,478 / 5,146 ≈ 18.75|91,942 / 6,455 ≈ 14.24|48,683 / 3,193 ≈ 15.25|57,841 / 5,460 ≈ 10.59|

开启两项后，抽样 WAKE 中返回 0 的数量与总数在 B089 从 331/564 变为 12/258，在主线从 307/526 变为 11/216。两个版本在本次回放的系统调用次数均减少。此结果不能说明真实网络带宽、CPU 节省比例或请求 p99。优化编译下的应用栈未达 70% 解析门槛，独立保留帧指针的辅助运行能看到 `RowTicket::Wait`、`RowTicket::Retire`、`SubmitIndexedPairs` 等调用，但完整归因仍须现场复核。不能用自检对照进程的符号覆盖率代替应用覆盖率。

复现时 `DS_SRC` 与 `BINDING` 指向同版源码与含 `rows_memory.so` 的目录。每个组合用新输出目录。开发机的核号示例如下。

```bash
export DS_NATIVE_READ_ASYNC_CPUS=1,2 DS_NATIVE_READ_SPARSE_TAIL=1 DS_NATIVE_READ_OWNER_RETIRE=1
export DS_NATIVE_READ_PAIR_SNAPSHOT=1 DS_NATIVE_READ_FUSED_ACQUIRE=1 BW28_SYNC_INTERVAL=128
for pair in 00 10 01 11; do
    export DS_NATIVE_READ_LANE_NOTIFY=${pair:0:1} DS_NATIVE_READ_LANE_TICKET=${pair:1:1}
    dir="$RUN/shm-$pair"
    nice -n 16 taskset -c 0 python3 -B "$PD/bw26_topdown.py" run --scope shm --case 2821 \
      --out "$dir" --kinds syncstack --seconds .5 --bpf-seconds 2.5 -- \
      taskset -c 1,2,3 python3 -B "$PD/bw24_shm_profile.py" "$DS_SRC" "$BINDING" --seconds @SECONDS@ \
      >"$dir.private" || test -s "$dir/compact.json" || exit 2
    python3 -B "$PD/bw26_topdown.py" --scope shm --case 2821 --kinds syncstack \
      --out "$dir.audit.json" "$dir" || test -s "$dir.audit.json" || exit 2
done
```
