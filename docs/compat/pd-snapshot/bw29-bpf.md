# BW29 · 哪些 futex 调用消失了

## 结论及适用范围

开发机上对 B089 的 512 批 SHM 回放，原实现有 4,179 次 `WAKE` 返回 0。按实际 futex 地址和调用点定位，其中 2,048 次来自 `pthread_once`，2,048 次来自读线程在条件变量等待后使用的互斥量。分别打开两个开关时，只剩其中一组。两项同时开启时，两组都消失。主线也复现了这一现象。

这 4,096 次调用中，没有一次唤醒等待者。用系统调用退出与进入时间的差减去线程切出时间，两组合计每批 2.77 µs，主线为 2.58 µs。这个量只描述带探针时的系统调用内部区间，含内核探针开销，未含用户态指令、内核入口和返回的全部成本，也不代表优化可节约的 CPU 时间。

B089 两项都开启后，512 批中仍有 687 次等待 READ 结果时发生线程切出，原先为 708 次。**每批消除 8 次无等待者的唤醒，仍需提交两次读取、两次归还，并等待结果可用。** 这解释了系统调用次数明显下降而整体 CPU 时间和 p99 不一定改善。长尾原因还需用[同一回放的调度数据](bw29-sched.md)、无探针配对和硬件计数交叉验证。

## 调用链和证据

`DS_NATIVE_READ_LANE_NOTIFY` 是第一位，`DS_NATIVE_READ_LANE_TICKET` 是第二位。检查两个 DS 仓库的 `src/datasystem/common/object_cache/native_row_pipeline.h`、`src/datasystem/common/rdma/native_poll.h` 和 `src/datasystem/pybind_api/pybind_register_kv.cpp`。

|事件|定位依据|结果含义|
|---|---|---|
|调用线程提交读取或提交归还|进入 `ReadLane::Submit`，按外层是否在 `RowTicket::Retire(true)` 区分|每轮 2+2 次。八组中这两类唤醒每次都返回 1|
|读线程取任务|默认 `ReadLane::Work → pending_.wait`。记录 `ds-row-reader` 调用 `pthread_cond_wait(cond, mutex)` 的第二个实参。同线程在任务外的 `futex(uaddr, WAKE_PRIVATE)` 要求 `uaddr == mutex`|与条件变量关联的互斥量在解锁时尝试唤醒。返回 0 只说明当时没有被唤醒的线程，不能据此推断锁上有长期竞争。NOTIFY=1 走 `PollDoorbell::Park/Kick`，队列互斥量仍在|
|读线程发布结果|在两类 `Job::Run → packaged_task` 内，要求 `uaddr` 等于活动的 `pthread_once` 首参。libstdc++ 14 的 `future` 在 `_M_set_result` 中执行 `call_once(_M_once, ...)`，之后再通知结果可用|每批读取、归还各触发两次 once 唤醒。TICKET=1 走 `DirectJob::Run → LaneFuture::Result::Publish`，按 `WAITING` 条件通知|
|调用线程消费读取或归还结果|分别记录 `RowTicket::Wait` 和 `RowTicket::Drain` 内的 WAIT，按线程匹配 `sched_switch` 的切出及再次切入|返回 `-11` 表示值已改变。表中的切出数指等待期间至少切出一次的系统调用数，可能包括抢占。没有把所有 WAIT 都计成阻塞|

这些探针解决了 [BW28 优化构建的用户栈缺口](bw28-sync.md) 中的两个具体来源。其余只命中函数范围的记录用 `word=scope` 标记，不猜测具体锁或对象。两个开关保留条件检查和结果发布的内存序。不能直接禁止 `WAKE`，否则真正睡眠的读线程或结果等待者可能失去通知。

## 回放记录

只使用 x86_64 4 vCPU 虚拟机、Linux 6.12.95、glibc 2.41、bpftrace 0.23.2 和 `-O1 -g0` SHM 绑定。沿用 BW28 的 `onload_tests a68411f8`、B089 `02a1633e`、主线 `b4665080`。两个 `rows_memory.so` 的 SHA-256 前缀分别为 `5ff5f795ce2b`、`0bbbe7346aab`。B16，每请求 64 行，行宽 656 B，上下文 16,384，随机种子 2027。准备 512 批输入，先执行末尾 16 批预热，再按顺序重放。每批两个 512 行窗口，校验读取内容与归还数量。使用 SDK 的索引、窗口和读线程，传输及远端服务由 SHM 测试替身实现。

每行一次单独的诊断进程，表中仅“入口/批”按 512 归一化，其余为总次数。两个读线程各有一次等待在观测结束时仍未退出，计入入口，未计入返回和耗时。WAIT EAGAIN 统计全部线程。

|绑定|开关|入口/批|WAKE 0|其中 mutex|其中 once|WAIT EAGAIN|读取等待切出|归还等待切出|
|---|---|---:|---:|---:|---:|---:|---:|---:|
|B089|00|21.10|4179|2048|2048|82|708|516|
|B089|10|17.19|2104|0|2048|56|762|511|
|B089|01|15.20|2161|2048|0|111|693|14|
|B089|11|11.04|83|0|0|83|687|8|
|主线|00|21.42|4161|2048|2048|62|799|526|
|主线|10|17.15|2141|0|2048|91|715|511|
|主线|01|14.60|2122|2048|0|73|579|13|
|主线|11|10.54|64|0|0|62|572|15|

[逐线程汇总](bw29_bpf_local.csv) 按构建、开关、探针、匿名线程、调用范围、地址归类、系统调用操作和返回值分组。`returns` 是计数，`wall_ns` 和 `off_ns` 是该组累计时间。`censored` 和 `raw_sha256` 是整个进程的值，每行重复，不能求和。`reader_0/1` 只在同次观测内有效。

另一组 B089 仅执行 128 批，另加 `pthread_mutex_lock/unlock` 入口和返回探针。00 仍出现各 512 次对应的 WAKE 0，11 两类均消失。但 00 的归还等待切出变为 0 次，轻一档探针中有 516/512 次每批。逐锁插桩本身足以改变线程交接时序。两组结果只能用于判定来源，不能比较性能或推算关闭观测时的归还等待。也不能替代 ARMv9、URMA、GPU 或真实推理验证。

## 复现

在 `docs/compat/pd-snapshot` 下运行。预设 `B`、`M` 为两个 DS 源码路径，`INC` 为包含 `pybind11/pybind11.h` 的目录。优先复用已有的 BW28 SHM 绑定。根据可用拓扑调整探针、读线程和调用线程 CPU。示例的编号和 nice 只用于复现本机测试。

```bash
set -eu
umask 077
export PYTHONPATH="$PWD/../../..:$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 DS_NATIVE_READ_ASYNC_CPUS=1,2
export DS_NATIVE_READ_LANE_BALANCE=0 DS_NATIVE_READ_LANE_SPIN_US=0 DS_NATIVE_READ_RETIRE_DEPTH=0
OUT=$(mktemp -d)
BIND=${BIND:-"$OUT/bindings"}
mkdir -p "$BIND/B" "$BIND/M"
for ds in B M; do
    test -f "$BIND/$ds/rows_memory.so" || python3 -B - "${!ds}" "$BIND/$ds" "$INC" <<'PY'
import sys
from pathlib import Path
from measure_rows_cpu import build
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
    for pair in 00 11 10 01; do
        nice -n 16 taskset -c 0 python3 -B bw29_bpf.py "${!ds}" "$BIND/$ds" "$pair" \
          --cpus 1,2,3 --caller 3 --waves 512 --out "$OUT/$ds-$pair"
    done
done
for pair in 00 11; do
    nice -n 16 taskset -c 0 python3 -B bw29_bpf.py "$B" "$BIND/B" "$pair" \
      --cpus 1,2,3 --caller 3 --waves 128 --mutex --out "$OUT/mutex-B-$pair"
done
python3 -B bw29_bpf_report.py "$OUT" "$OUT/summary.csv"
python3 -B -m unittest test_bw29_bpf.py
```

`bw29_bpf.py` 先检查所用编译器和绑定能否唯一解析目标函数。按进程过滤，回放前后用两次固定长度的 stdout 写入标记范围。按线程分别更新 BPF map，避免两个读线程首次写同一个键时 bpftrace 报 `EEXIST` 并丢计数。审计要求提交、任务执行和消费次数与批数匹配，拒绝缺项及丢事件，允许右侧截断每个读线程的最后一次归还函数返回和空闲等待。在本机 bpftrace 对用户态与内核 tracepoint 提供的地址比较给出 `Addrspace mismatch` 提示，探针只比较数值，不解引用。其他警告须排查。两个开关的单因素对照均命中了预期的两组地址。如换用其他 libc 或编译器导致函数被内联、地址不匹配或符号不存在，保留缺测，不把归类计数为零解释成优化成功。只导出匿名汇总，原始输出及嵌入本机路径的探针保留在本机。
