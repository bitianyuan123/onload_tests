# BW31 · Runtime 从接收窗口搬入 GPU 及私有页追加

## 现场数据指向哪段代码

电组网 BW26 的 `matrix.json` 中，固定 16K 上下文、B256、topk 1024、scatter、128 步、每行 656 B。每步有 262,144 行缺失，远端共 8,192 次窗口提交，即每步 64 窗。下表取 `phases.all` 的累计量除以 128，单位 ms/步。只使用一次 `all`，避免与其子集重复计数。

|驻留|主机 onload|主机追加新行|主机最后等事件|e1→e2|e2→e3|步耗时|另计请求结束等待/128|
|---|---:|---:|---:|---:|---:|---:|---:|
|框架 pinned|0.118|0.469|14.449|14.679|0.352|15.232|0.001|
|本地 DS|2.331|15.006|0.004|17.060|0.274|17.581|3.347|
|远端 DS|73.305|2.961|0.007|73.304|2.959|76.520|10.593|

`bw20_runtime_backend.step` 在 `convert_logical_to_physical_topk` 前后记录 e1、e2，在 `_mirror` 返回后记录 e3，最后 `e3.synchronize()`。同一流的 CUDA 事件间隔还包含 GPU 等待主机提交的空闲时间，不能当作内核忙碌时间。框架 pinned 的主机等待集中于 e3。本地 DS 的 `write_tail_batch` 在有效掩码可见前调用 `done.wait()`，可能同时等前序 H2D。把 15.006 ms 全算成写新行会误判。比较本地差距时，应先解释 17.581 − 15.232 = 2.349 ms 的单步差异，再解释请求结束等待。

远端 onload 中 `read_ds_map_prepare_ns` 为 22.387 ms，其中实际注册只占 0.128 ms。提交为 8.416 ms，内含主机打包约 1.75 ms。另有 `read_row_window_wait_release_ns` 27.428 ms。它含等待、释放和调度，不能作为纯 URMA 延迟。映射准备包含读取租约信息、索引、处理跨块行、地址转换及线程被换出时间。BW26 没有提供同一条慢步的完整子项与调度栈，因而仅能选出需验证的代码，不能把 22.387 ms 整体归因于注册表。

B64 远端 scatter 的 `pair-stream-result.json` 有四组配对、每臂八次。各次均值的中位数从 18.154 降至 14.756 ms，各次 p99 的中位数从 22.877 升至 25.647 ms。每次只保留六个最慢步，剔除 step 0，A 臂 32/40、B 臂 33/40 落在 step 64–79。step 63 刚写完一页，后台提交会与新页分配、下一批读取重叠。这是时间相关性。必须用每步原始记录、提交线程时间轴与对照验证，不能据此宣称封页导致了 p99 回退。

## 同一接收窗口的注册表复用

`HISPARSE_DS_MAP_RUNS=1` 默认关闭。只改动接收窗口到设备的主机计划，不改变 DS 存储、授权、租约和传输字节数。Runtime 的 `row_batch._gather` 将 SDK 的 `lease.spans` 与本次目标布局交给 `CompactSource._native`，经 `gather_registered → ReadMappings.plan` 进入下表路径。

|条件|处理|生效证据|
|---|---|---|
|没有原生转换入口、多层共用接收区、行宽不一致或窗口不紧凑|继续使用已有路径。单块快速路径仍由 `HISPARSE_DS_MAP_DIRECT` 独立控制|检查 DS worker 与算子版本，记录实际布局及窗口尺寸|
|单层线性紧凑窗口，覆盖 2–256 个注册块|首次通过原生窗口函数切分，取得本次实际使用的块。只有全部覆盖、地址和末块长度匹配才建立索引|计数 `read_ds_map_run_misses`，此数不等于 CUDA 注册次数|
|复用且每块 CUDA 地址均连续|按本次 offset 和新 spans 调用 `hisparse_direct_window`，将设备绝对地址、目标偏移和长度一次写进 pinned 描述符。跨块一行可由同一 warp 读取|成功次数为 `read_ds_map_run_batches - read_ds_map_run_fragmented_batches`|
|复用但 CUDA 地址不连续|按新 spans 执行 `hisparse_uniform_window` 和 `hisparse_window_alias`，跨界行保留分段。复用原地址表，省掉重新收集触达块、分配别名数组和逐块字典查询|查看 `read_ds_map_run_fragmented_batches` 和 `read_ds_map_split_rows`|
|GPU 尚在访问或完成状态未知|每次重新持有所有覆盖块，现有 Completion 与 ExitStack 按顺序确认后才减 users。确认异常隔离租约、缓存和映射，禁止复用|检查异常后没有未确认重用，正常归还后 users 全零|

每个设备的 `ReadMappings` 最多保留 64 个区间，键为首块主机地址、块数、末块有效长度。区间仅引用原注册表，另按需保存 uint64 地址。不保留请求行号、目标槽、KV 副本、历史租约或上次数据。每次查找仍检查本次租约的 view、首地址、offset、长度与 guard。所有页的 LRU、引用计数在原锁内更新。移除任一注册块时，同锁清空区间索引，重映射后重新验证。缓存条目本身不计入活跃引用，不改变 pinned 配额。重复目标、越界地址和无效布局在提交之前拒绝。地址连续性只依据 CUDA 返回的地址逐块验证，不能从主机连续性推断。

按 4,096 × 656 B 计算，64 KiB 对齐时每窗覆盖 41 块，偏移 32 B 时覆盖 42 块。8 MiB 注册且完整窗口落于一块内时，优先比较原单块直接路径。两个开关不应在同一组首轮试验同时改变。

## 写入阶段的独立计时

在启用 PageTransfer.profile 的诊断进程设置 `HISPARSE_WRITE_PROFILE=1`。在 `local_tx` 和 `remote_tx` 的 `stats()` 分别保存下列 `write_stage_tail_<阶段>_{calls,wall_ns,cpu_ns}` 增量。每个阶段采用调用线程 CPU 时钟及单调墙钟。正式计分关闭新观测和详细采样。

|阶段|边界|
|---|---|
|plan|验证有效行、目标不重复、私有归属、申请 slab、构造写入计划|
|submit|编制描述符及提交，含 pinned 路径的 pack 和 launch 子项；未走 pinned 时记录普通 write_blocks|
|wait|Completion 完成确认，包含等待事件、占用锁、回调和归还资源|
|wait_event|wait 的子项，只覆盖设备事件 synchronize；无事件的 CPU 完成不会生成此项|
|scatter|仅无 slab 时把临时窗口内容分散到私有页|

`wait − wait_event` 包含锁及释放等其余工作，仍需用采样细分。测量不会提前发布 mask，也不会让完成状态不明的页被后续读取。请求级封存、发布和确认使用独立计数，主机看到新行与共享前缀对其他请求可见分开验证。

## 本地复现及范围

在 onload_tests 仓库根目录运行，使用具备 NumPy、PyTorch、pybind11 和 DS 测试 SDK 的 Python 环境。每个 DS 源码目录单独运行一次，`DS` 指向该目录，`PYBIND_INCLUDE` 指向包含 pybind11 子目录的头文件目录。

```bash
set -eu
p="$PWD/docs/compat/pd-snapshot"
d=$(mktemp -d)
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONPATH="$PWD:$p:${PYTHONPATH:-}"
g++ -O2 -std=c++17 -Wall -Wextra -Werror -fPIC -shared hisparse_onload/native/spans.cpp -o "$d/spans.so"
export HISPARSE_OPS_LIBRARY="$d/spans.so"
python3 -B -m unittest onload_tests.test_bw31_runtime onload_tests.test_bw30_runtime \
  onload_tests.test_packed_reads onload_tests.test_read_stages onload_tests.test_direct_pipeline \
  onload_tests.test_native_reads onload_tests.test_exact_reads onload_tests.test_scoped_reads \
  onload_tests.test_tail_pinned_bw23
for stride in 65536 2097152; do
    python3 -B "$p/bw31_runtime.py" --iterations 1024 --stride "$stride" > "$d/window-$stride.json"
done
python3 -B - "$DS" "$d" "$PYBIND_INCLUDE" <<'PY'
from measure_rows_cpu import build
from pathlib import Path
import sys
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
for runs in 0 1; do
    HISPARSE_DS_MAP_RUNS=$runs HISPARSE_INDEX_GPU_GROUP=2 \
      python3 -B "$p/bw31_runtime_index.py" "$DS" "$d" "$d/spans.so" --steps 32 > "$d/rows-$runs.json"
done
```

[窗口回放逐次结果](bw31_runtime_local.csv)在 x86 开发机限制为两个逻辑 CPU。共享匿名 mmap 和模拟 CUDA 地址，四个窗口轮换，源、目标槽分别置乱，偏移 32 B。按 ABBA、BAAB 执行，表中各项为四次统计值的中位数，单位 µs/窗。包含计划构造、打包及解除引用，无实际 DMA。

|注册单元和模拟别名|原 p50 / p99|新 p50 / p99|原线程 CPU → 新线程 CPU|
|---|---:|---:|---:|
|64 KiB 连续|83.64 / 142.12|33.33 / 53.68|90.44 → 35.05|
|64 KiB 非连续|83.53 / 113.11|62.74 / 82.56|85.12 → 63.39|
|2 MiB 连续|57.79 / 284.65|27.51 / 206.84|65.75 → 32.21|
|2 MiB 非连续|56.47 / 279.74|56.57 / 267.84|62.71 → 63.94|

两块非连续映射复用收益不足。2 MiB 指注册单元，不能推断 UMMU 页粒度。开发机 p99 对调度噪声敏感，不应据此设置现场阈值。

[真实索引和 SHM 回放](bw31_runtime_index_local.csv)使用 BW31 的 B089 和主线源码分别重建行索引 C++ 绑定，B、M 分别指这两个版本。真实 SDK、PageTransfer 和异步窗口调度参与执行，设备事件、注册和 DMA 用软件模拟。两版各在开关两种状态下运行 10 个用例 × 32 步，每臂校验 3,157,154,816 B，涵盖 102、408、4095、4096、4097、6528、32768 行。检查目标红区、返回值、等待前持有、归还后引用归零及索引异步任务确认。

32,768 行、64 KiB 粒度的两个用例，B 和 M 每次均复用 251/256 个窗口。B 的两次全路径 p50 从 8.811、8.911 变为 9.363、8.548 ms；M 从 9.403、9.120 变为 8.904、8.550 ms。两臂顺序运行、各点仅两次，且包括软件复制，不能据此宣称端到端加速。九组 CPU 回归每版本 106 例，102 通过，4 个真实 CUDA 用例跳过。

## 电组网复验顺序

1. 复用 BW26 电组网 B089 的相同 worker、算子、窗口预算和轨迹，分别在新 D 进程运行 `bw25_profile "$pd" bw23` 和 `bw25_profile "$pd" runs`。核实配置只改变 `HISPARSE_DS_MAP_RUNS`。以 B64、16K、topk 1024 的远端 scatter 开始，128 步，完成一组 ABBA。先比较每窗 CPU、映射准备加提交、事件等待、请求末尾确认和完整每步耗时。保留原始轨迹哈希、有效字节、绑定及回收计数、alias 线性比例和实际注册次数。
2. 候选必须满足 `read_ds_map_run_hits == read_ds_map_run_batches > 0` 且 `read_ds_map_fallback_*` 全零。统计命中窗口覆盖率、每次复用块数和跨界切分数。无命中时先查紧凑窗口、实际跨几块、注册表逐出、库符号，禁止报成无收益。B256 与混合仅对方向明确的候选复验。非连续小表成本抵消收益时回到原路径。
3. 以相同 seed 对齐 step 56–88，标出 `step 63` 封页提交和后台线程完成、`step 64` 新页申请、`step 127` 结束确认。比较保持原提交时机、仅把完整页暂存至可见性屏障的诊断、分批后台提交。确认每个新行可见、最终确认完成、资源回收，报告积压字节和等待转移。只比较持续阶段会把延后的等待当成收益。
4. 若本地 DS 追加耗时明显，固定相同数据和轨迹分别开启或关闭 `bw20_runtime_backend` 的 `diagnostic=1`。同步 e2 后观察 `pre_mirror_wait_ns` 增加量是否接近 `write_stage_tail_wait_event_wall_ns` 降低量，并同时比较 e2→e3 与整步。诊断不参与计分。
5. 联合 `HISPARSE_READ_PROFILE=1`、`HISPARSE_READ_TIMELINE=1`、写诊断和 perf 的线程栈，把 map_lock、map_blocks、map_alias、map_pack、map_launch、ticket_event 对齐到窗口与 TID。高墙钟低线程 CPU 用调度切换、唤醒、futex 睡眠与 CUDA 驱动等待区分；高 CPU 用 perf annotate、SPE 的访问足迹、缓存与 TLB 事件区分。按每行和每窗归一化，检查采样损失与未解析比例。观察组与计分组分别保留。
