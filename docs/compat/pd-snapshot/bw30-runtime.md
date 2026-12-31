# BW30 · Runtime 读路径的本地归因与复验

## 能从本机确定的成本

vLLM `SourceLayer._raw` 已将目标层变为保留 storage offset 的一维 uint8 视图。`row_batch._gather` 把 SDK 生成的数组交给 `CompactSource._native`。目标布局、行数组对象和目标长度一致时，`compile_spans` 直接返回该数组。这个分支不重走 Python 逐页查表。分窗会重复调用 `gather_registered → ops._bytes → ReadMappings.plan → _submit`。

|实际路径|旧开销|BW30 与边界|
|---|---|---|
|SDK 接收窗口 → 映射读|每窗重建空 Tensor 并 `set_` 到已有字节视图|单位步长、1D、uint8 才复用。CUDA 取独立 `detach()` 引用保留底层存储，CPU 直接取 NumPy 视图。非连续、类型转换、推理张量在推理模式之外仍走原分支|
|本地 DS 历史页及映射读共用的 `_submit`|即使复用同一 pinned 槽，每次仍调用 `narrow().numpy()` 和 `data_ptr()`|只在私有槽保存全长 host view 和指针，每次仅取当前计划的有效前缀。历史页预检发现未映射时，未提交的槽可归还。驱动拒绝映射、发射错误或完成未知均不复用|
|混合驻留 `ResidentSource.split`|每行按运行时 page_rows 除法、求余|设置 `HISPARSE_ROUTE64=1` 后，64 行页在循环外分派到定长模板。默认关闭，进程首次调用时读取。其他尺寸继续使用通用路径。目标唯一、越界、地址溢出校验保持，int32/int64 都覆盖|
|写入新行 `ResidentSource.mirror`|把多个层能共享的计划逐层重新拆成列表|只有显式声明 `replayable_mirrors` 且归属同一层才可转交原计划。每次仍检查所有目标页的 shm/cache 状态。跨页、多驻留及一次性迭代器仍先完整校验再分组|
|CUDA 描述符地址查询|同一槽重复 `cudaPointerGetAttributes`|候选 `HISPARSE_PACK_ALIAS_REUSE=1`，默认关闭。新入口只缓存私有描述符分配的 device alias，DS 数据地址和当前长度仍随计划更新。CPU 验证了接口及生命周期，真实驱动耗时待验证|

地址别名缓存限定同一进程、设备、stream 和槽生命周期。未完成的事件持有槽，退出时设备完成不确定则隔离。替换映射和复用不同 DS 页不会复用旧数据地址。重置 CUDA context 前须停止 Runtime 并按正常生命周期关闭、清理槽。老算子库没有新符号时沿用旧入口。不要按裸指针建全局字典。

## 本地测量的可重复步骤

在 onload_tests 根目录执行，`VLLM` 指向配套 vLLM 源码。若关心真实提交和网络完成，应另用现场 GPU、UB 工具；本脚本不发起 DMA。

```bash
set -eu
p=docs/compat/pd-snapshot
d=$(mktemp -d)
export PYTHONPATH="$PWD:$PWD/$p:${PYTHONPATH:-}"
git show 403836d0bf0e1568df7aa3ab057818deada8759f:hisparse_onload/native/spans.cpp > "$d/old.cpp"
for kind in old new; do
    src="$d/old.cpp"
    if [ "$kind" = new ]; then src=hisparse_onload/native/spans.cpp; fi
    g++ -Ihisparse_onload/native -std=c++17 -Wall -Wextra -Werror -O2 -fPIC -shared "$src" -o "$d/$kind.so"
done
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 python3 -B "$p/bw30_runtime.py" "$d/old.so" "$d/new.so" --vllm "$VLLM"
python3 -B -m unittest onload_tests.test_bw30_runtime onload_tests.test_packed_reads onload_tests.test_native_reads onload_tests.test_native_pinned onload_tests.test_batch_transfer test_bw20 test_bw23
```

[本地测量汇总](bw30_runtime_local.csv)包含各工作量的对照臂和候选臂。三组 ABBA，各臂 480 次，byte view 各 3840 次。线程 CPU 包含指令执行和内存停顿，不含离开 CPU 的时间。x86 开发机只允许进程在 2 个逻辑 CPU 间调度。下表每格为 p50 / p99，单位 µs。各行测量边界不同，不能相加。

|工作|对照|改造|
|---|---:|---:|
|B256 × 64 miss，50% 本地，仅分流|100.12 / 118.70|90.79 / 149.88|
|B256 × 128 miss，50% 本地，仅分流|166.55 / 273.70|145.48 / 166.07|
|B256 × 64 miss，100% 本地，强制分流|92.45 / 108.44|86.29 / 125.13|
|1D CPU byte view，保留偏移|6.05 / 7.80|2.53 / 3.07|
|本地历史页 256 行，准备描述符至模拟完成|20.80 / 31.64|17.42 / 24.19|
|本地历史页 4096 行，同上|33.48 / 49.90|28.16 / 37.78|
|本地历史页 16384 行，同上|72.85 / 96.12|66.79 / 84.74|
|B256，镜像分流及单行计划，连续 8 层|1667.07 / 2441.23|507.66 / 861.33|
|B256 × 8 层，已复用计划，标量对向量校验|504.49 / 855.64|131.56 / 169.19|
|B64 × 8 层，已复用计划，标量对向量校验|138.29 / 151.30|61.05 / 73.28|

`bw21_routes.case` 的请求归属、随机逻辑行和空洞目标槽给两种本机编译库使用，结果与 NumPy 基线逐元素比对。100% 本地强制分流只用于隔离算法，已启用纯历史页直读的全命中批不会经过它。历史页使用实际 `ResidentSource.gather → _HistoryPlan → hisparse_mapped_pairs → _submit` 和 CPU Torch，以 host 分配、空发射和事件替代 CUDA，检查最终描述符地址、长度和内容。镜像实验使用实际 vLLM `MirrorRuns`，比较每层重组和同一步转交，省去的工作不含 KV 数据写入。`bw20_runtime_backend._mirror` 关闭计划时传入生成器，开启时传入 `MirrorRuns`，两种情况均只测一层。

64 行模板经 GCC Armv9-A 交叉编译，在循环中按移位、掩码定位；通用行数分支保留除法。NVCC 13.0 已编译 sm_89 对象。分流及描述符的中位数下降，但多个分流点 p99 反向，4096 行描述符预跑和复跑的 p99 改变方向。单机数据不支持设备端尾延迟改善结论。B089、主线还各执行 `HISPARSE_INDEX_GPU_GROUP=4 python3 -B "$p/bw26_replay.py" "$DS" "$ROWS_BINDING" "$d/new.so" --steps 8`，各 10 组、789288704 B 全内容比对，256 个异步原生窗口。模拟 288 个完成标记，80 次等待。此项以 SHM 替换 UB，以 CPU 回调替换 `gather_registered`，专门验证索引、分窗、事件合并和租约归还顺序，不给别名缓存记功。

## 现场最小对照

1. 不打断正在执行的长任务。B089 和有 CUDA 的站点重建算子，确认动态符号中有 `hisparse_copy_registered_reuse`。每臂启动新进程，固定输入、槽数、复用预算、线程分配。先固定 `HISPARSE_PACK_ALIAS_REUSE=0`，对照启动前的 `HISPARSE_READ_VIEWS=0/1`。再固定视图优化，单独对照别名复用 0/1。保证 `HISPARSE_PACK_REUSE_BYTES` 至少容纳每个候选槽；设置过小等于未触发。
2. 分开测本地直读、混合分流、远端分窗。包含稳定同尺寸、交替大小、少量私有尾页和封页边界。打开 profile 的诊断样本核对 `read_pack_alias_hits/misses`、`read_pack_reuse_hits`、`local_direct_declines`、实际路径、校验和失败项；旧库、未复用、无记录都不能认定已命中。关闭 profile 独立复测每步及 128 步全周期。
3. 同时记录 CPU 线程时间、off-CPU、GPU 事件和流上前后依赖。把 `local_pack/map_pack`、`local_launch/map_launch`、等待事件、SDK 调用和最后一次写入完成分开，观察等待是否移到下一阶段。用 CUDA API 轨迹确认指针查询次数，perf 先查 CPU 时间和迁移再定位调用栈、调度、访存；仅出现等待长不能判定 CPU 或链路饱和。别名失效、错误计数、占用增长或反复 p99 退化均关闭候选。
4. 多层通过实际传递 `MirrorRuns` 的 Worker 单独验证 `HISPARSE_MIRROR_PLAN=0/1`，固定成功写入行数、各层 seal 和最终可读性。不要用单层回放推算多层收益。用同一配置复验 B64/B256，保留正反样本与实际 CPU 拓扑。
5. 当 `HISPARSE_MIRROR_PLAN=1` 且收到跨层计划，单独试 `HISPARSE_RESIDENT_VECTOR_MIN=0/64`。默认 0 关闭向量校验，正整数是切换时的唯一目标页数。该候选用 NumPy 按本层页号一次检查所有不可改写页和归属，不复用上一层校验结果。小批向量构造的成本可能比标量高，按 Arm 实测再决定门槛。纯 NumPy 运算无 CUDA 依赖；脚本中 `mirror_vector` 两臂都已复用 `MirrorRuns`。上表两项镜像计算不能叠加成端到端收益。
