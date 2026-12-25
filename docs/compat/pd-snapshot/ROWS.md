# B089 单线程 C4 缺行读取对比

目标是测量同一个进程从缺行矩阵到可消费的 DRAM 读租约所需的时间。各组都从真实 P/D 票据取得四个请求的逻辑页表，使用 HSP4、每请求 128 页、每 Extent 64 页和预绑定的 8 个物理授权。只比较组装读取计划、调用 DS、生成返回视图及释放租约。脚本没有运行 GPU 计算、Attention 或完整推理。

| 比较臂 | 输入相同 | 成功返回 |
|---|---|---|
| `grouped` | `int64[N,3]` 转为 Python 的请求作用域、页引用、value/scale 区间 | `acquire_scoped_sparse_reads` 每个逻辑页一个读租约 |
| `native_rows` | `select_native_rows` 选页，按 `selection.pages` 查同一份请求页表 | `acquire_native_rows` 返回一个紧凑窗口和源到目标的字节偏移表 |
| `indexed` | 每个请求在接管后建立一份 SDK 行索引。直接输入缺行矩阵与各层的槽位索引 | `acquire_indexed_rows` 返回同样的紧凑窗口和偏移表 |

## 请求页表

`HISPARSE_ROWS_TABLE=local` 为默认值。D 端接管票据、预绑定物理读租约后，在预热前对每个请求执行一次 `tuple(claim.shards[role(i)] for i in range(128))`。持续读取直接按整数页号查 `PageSlice`，对应 vLLM 和 SGLang 导入后使用框架本地页表的方式。元组只保存逻辑引用，作用域、授权和回收仍由原请求管理，没有复制 KV 数据。

`HISPARSE_ROWS_TABLE=compact` 保留按次查 HSP4 紧凑页表的对照。两臂每次选页后从本机 `claim.shards[role(i)]` 解码所需引用。此操作消耗本机 CPU，无需重新查询远端目录。两种表都继续验证 scope 和已授权的物理区间。

`compare.json` 的 `runs.<arm>` 分开记录一次性展开耗时 `materialize_ns`、进程 CPU 时间 `materialize_cpu_ns`、页数 `materialized_pages` 和 `materialized_shallow_bytes`。本场景共 512 页。浅大小只计 4 个元组和每个槽位的页引用对象，未递归计入父对象、整数、键字符串或分配器开销。紧凑模式上述增量均为零。此处未计 P/D 发布、接管和预绑定时间。

## 执行

沿用 [P/D 现场准备与故障恢复](README.md) 的 B089 Worker、wheel 和脱敏配置规范。安装同一轮包含行计划接口的 SDK。A、B 必须是不同的 URMA Worker。先检查 EID 和端口健康，确认实例已就绪。不要混用主线 wheel、第三方集群和未排空的旧实例。

沿用上一轮 `deep` 设置。Worker 代理模式须在 **启动 A Worker 之前** 设置以下变量。两臂使用相同策略，可共用同一个已就绪的 A Worker。Client 直读由脚本给独立 Python 进程设置。两臂均禁止用 Python 线程切分请求。

```bash
export DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=4 DS_NATIVE_READ_AUTO=0
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_STRIPE_BYTES=16384 DS_NATIVE_READ_DST_SGE=1
```

在当前目录执行。每次试验使用新目录，两个臂写到同一个目录。首轮可用 8 个周期检查正确性，再用 128 个或更多周期观察长尾。复测交换两臂顺序。脚本沿用当前环境的 `python`，如需指定解释器，设置 `PYTHON` 为其绝对路径。

```bash
export DS_NATIVE_READ_PROFILE=1 HISPARSE_ROWS_TABLE=local
out=$(mktemp -d)
bash run_rows.sh "$out" "$CONFIG" worker grouped 8
bash run_rows.sh "$out" "$CONFIG" worker native_rows 8
python -B row_decode.py compare "$out" > "$out/compare.json"
```

若要复核紧凑页表成本，在另一目录运行同一组输入。配对比较会拒绝同一目录两臂使用不同的页表。对照两个目录相同臂的 `plan_ns`、`wall_ns` 和单次展开成本，可估算给定请求长度下的净收益。

```bash
compact=$(mktemp -d)
HISPARSE_ROWS_TABLE=compact bash run_rows.sh "$compact" "$CONFIG" worker native_rows 8
HISPARSE_ROWS_TABLE=compact bash run_rows.sh "$compact" "$CONFIG" worker grouped 8
python -B row_decode.py compare "$compact" > "$compact/compare.json"
```

仅在已批准 Client 导入远端内存池且 B Worker 已开启可信模式时执行直读。未授权则记录跳过原因。

```bash
direct=$(mktemp -d)
bash run_rows.sh "$direct" "$CONFIG" client native_rows 8 --trusted-client
bash run_rows.sh "$direct" "$CONFIG" client grouped 8 --trusted-client
python -B row_decode.py compare "$direct" > "$direct/compare.json"
```

`DS_NATIVE_READ_PROFILE=1` 是脚本默认值。另开新目录并置为 `0` 可测客户端细分打点开销。Python SDK 的计数仍然开启。单臂内置上限 512 周期，每份 JSONL 至多 3072 个测量步骤。失败时保留本机 `.private` 用于恢复，禁止外传或提交。仅在确认 DMA 排空、授权和对象已安全释放后重试，使用新目录。

## 计时和验收

- 每周期依次重放请求数 × 每请求缺行数 `1×1, 4×1, 4×8, 4×64, 1×32, 4×16`。前 12 步预热且执行同样的正确性校验。轨迹与 `adaptive_decode.py` 对齐。这里的冷访问指每一步均需从已授权的远端对象读取实际字节，行可能跨周期重复。脚本不证明远端 CPU 缓存是否冷。
- `wall_ns` 从相同的 `(slot, logical_row, dst_row)` 矩阵就绪开始，到租约可用结束，等于 `plan_ns + acquire_ns`。前者包含从矩阵选页及本地查表，排除一次性展开成本，后者包含 SDK 内部规划、DS 读取及生成返回视图。上一轮 `adaptive_decode.py` 已在计时前建好 Python 计划，历史值只宜与 `grouped.acquire_ns` 做量级比对。
- 按 `(紧凑源偏移, 目标偏移, 长度)` 恢复目标行，检查偏移完整覆盖、无重叠、所有 value/scale 字节及行序。校验和统计采样不进入 wall。租约校验后释放，`release_ns` 单列，`wall_plus_release_ns` 为两段之和。`cpu_ns` 及 `release_cpu_ns` 只覆盖 Python 所在进程，A Worker 和 B Worker 的 CPU 需单独采样。
- 每步严格检查一次批读、每行恰好 584 B 两个区间、所有 WR 完成、无重绑定或刷新、窗口归零。Worker 模式恰好一次本地 RPC，Client 模式零 RPC。拒绝静默回退和未生效的深度设置。整轮结束校验授权和 P/D 对象回收。
- `{arm}.jsonl` 保留每步计时及 SDK、原生计数器差分。`{arm}.json` 在回收成功后记录输入、结果和 JSONL 摘要。`compare` 核对输入、输出、步骤、配置和摘要，按形状给出分位、总计与同一步差值 `native_rows − grouped`。差值的分位数与两臂分位数之差需分别解释。样本数少于 100 时 p99 即本组最大值。
- `client_total_ns` 等于客户端九个互斥阶段之和。`read_ns`、`post_ns`、`wait_ns`、`queue_wait_ns` 是各自父区间中的观测，禁止叠加计费。以实际有效字节、WR、doorbell、完成数和 RPC 复核策略是否可比。硬件传输、调度和 CPU 归因需要另行采样。

轻量检查可在未安装 DS 和 URMA 的开发机执行，不产生性能结论。

```bash
PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}" python -B test_row_decode.py
```

## 常驻索引与逐批计划

`HISPARSE_ROWS_PAIR=grouped` 是原有的 grouped 与 native_rows 对比。设置 `HISPARSE_ROWS_PAIR=indexed` 后，脚本按 native_rows、indexed、indexed、native_rows 依次运行。两组都在预热前展开同一份本地逻辑页表，只允许 `HISPARSE_ROWS_TABLE=local`。这里直接调用 SDK，框架开关 `HISPARSE_NATIVE_INDEX` 不影响实验分组。现场只安装配套 B089 wheel，确认 SDK 和原生扩展都包含索引接口。

```bash
set -euo pipefail
root=$(mktemp -d)
export HISPARSE_ROWS_TABLE=local HISPARSE_ROWS_PAIR=indexed
DS_NATIVE_READ_PROFILE=1 bash run_rows_pair.sh "$root/worker-check" "$CONFIG" worker 8
DS_NATIVE_READ_PROFILE=0 bash run_rows_pair.sh "$root/worker-timing" "$CONFIG" worker 128
python -B row_decode.py compare "$root/worker-timing/ab" --pair indexed
# 仅限已获授权的直读部署
DS_NATIVE_READ_PROFILE=1 bash run_rows_pair.sh "$root/client-check" "$TRUSTED_CONFIG" client 8 --trusted-client
DS_NATIVE_READ_PROFILE=0 bash run_rows_pair.sh "$root/client-timing" "$TRUSTED_CONFIG" client 128 --trusted-client
```

- `row_indexes` 为四个请求各建一个 `new_row_index(64)`，按逻辑页号写入请求作用域、PageSlice 和 64 位有效行掩码。本例 512 个完整页共用原有 8 个 Extent 授权。读完先清索引，再回收请求。索引不分配 KV 副本。每个作用域仍受原租约限制。
- `index_build_ns` 和 `index_clear_ns` 分别计构建和清理。构建完成后读取各索引的 `storage_bytes` 并合计为 `index_chunk_bytes`。它只计 C++ 表块净大小，排除授权、容器、分配器及 Python 引用。不能用它替代 RSS，或和 `materialized_shallow_bytes` 相减推算节省的总内存。
- 每步两组都从同一份 `[slot,logical_row,dst_row]` 矩阵起计，直到租约可读。indexed 没有外部选页步骤，`plan_ns=0`，计划时间包含在 `acquire_ns` 内。对比 `sdk.ns` 下的 `read_row_*_ns` 和 `read_index_*_ns`，勿重复加上重叠的 `read_native_ns`。索引组每步必须有一次 `read_index_batches`，行数、作用域数、区间数、字节和输出都须吻合。接口缺失或回退出错时不生成有效配对结论。
- 同步看 `paired_indexed_minus_native_ns`、逐组 `read_release_sum_ns` 和 `with_setup_sum_ns`。末项在采样步读与释放之和上加一次逻辑表展开和索引建立、清理，不含预热、P/D 发布和接管。对短请求须先看能否摊销一次性成本。

### 开发机 CPU 复现

需 C++17、Python 开发头文件、NumPy、pybind11。选用进程允许的一个 CPU，按需用 `--includes` 指定包含 `pybind11/pybind11.h` 的目录。

```bash
out=$(mktemp -d)
PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}" OPENBLAS_NUM_THREADS=1 \
  taskset -c 1 python3 -B measure_rows_cpu.py "$DS_B089" "$out/cpu.jsonl" --cycles 128 --indexed
```

程序从指定源码提取 SDK、原生计划和绑定方法，使用 `-O1` 构建临时模块。两种路由均用本进程内存替代数据传输。每种形状和顺序预热 8 步，统计快照、校验和输出均在计时外。首行记录 CPU、版本和采样列，其余行含 `samples`、`profile_columns`、`profile_samples`、分位数及内容摘要。这里能比较本地计划开销，无 RPC、URMA、CUDA 和模型推理，不能当作现场性能。

## 区分计划开销与 Python 循环垃圾回收

现场 B089 的 `adaptive_decode` 在 auto、4 请求 × 64 行、每形状 512 步时，正逆序 wall p99 分别为 10,061 和 9,527 µs，两轮各有 16 步 `wall − sdk_native > 5 ms`。一次同时执行 `collect`、`freeze` 和提高阈值后，p99 为 3,034 µs，超过 5 ms 的残差降到零。这组观测支持进一步验证 GC 与长尾的关系。它没有隔离冻结、阈值、预先清理三项变化，也没有记录每次回收的时段。报告中 `gc-tail-diagnosis.jsonl` 的部分分位数字与汇总表的单位相差约 1,000 倍，上述数字取自现场报告 §4 的微秒表。不能把它们当作本轮 indexed 或固定深度的成绩。

### 现场分组

保持 A Worker 的 deep 配置。单独开新进程比较，先核实 C++ 计划提交，再选相同策略做 GC 对照。两套表上的 C++ 紧凑提交、进程内常驻索引和 Python GC 是三个独立变量。

```bash
set -euo pipefail
root=$(mktemp -d)
export HISPARSE_ROWS_TABLE=local HISPARSE_ROWS_PAIR=indexed HISPARSE_CHECK_COMPACT_PLAN=1
export DS_NATIVE_READ_PROFILE=0
unset HISPARSE_GC_THRESHOLDS HISPARSE_GC_TRACE
for compact in 0 1; do
  DS_NATIVE_READ_COMPACT_PLAN=$compact bash run_rows_pair.sh "$root/plan-$compact" "$CONFIG" worker 128
done
export DS_NATIVE_READ_COMPACT_PLAN=1
for trace in 1 0; do
  HISPARSE_GC_TRACE=$trace bash run_rows_pair.sh "$root/default-$trace" "$CONFIG" worker 512
  HISPARSE_GC_TRACE=$trace HISPARSE_GC_THRESHOLDS=1000000,1000,1000 \
    bash run_rows_pair.sh "$root/high-$trace" "$CONFIG" worker 512
done
```

- 在受信环境中独立替换为 `"$TRUSTED_CONFIG" client 512 --trusted-client`，更换输出目录。复核历史 Python 组装开销时设 `HISPARSE_ROWS_PAIR=grouped`。每个目录为同一配置下的 AB、BA。首次短测 8 周期只校验接口和字节。若有新的长尾结论，交换默认和高阈值两组的执行顺序再复核。
- `DS_NATIVE_READ_COMPACT_PLAN` 默认 1，进程首次调用后固定。`HISPARSE_CHECK_COMPACT_PLAN` 默认 0，现场新构建设为 1。输出 `compact_plan`、`check_compact_plan` 为请求配置。开启强校验后，native_rows、indexed 开紧凑提交时每步必须有 `native.compact_plan_batches=1`、正数 `compact_plan_keys` 和 `compact_plan_ranges=2×请求数×行数`。关闭时及 grouped 组这三项都必须为零。计数器差分中未列出的键按零解释。
- `HISPARSE_GC_TRACE=1` 只在预热结束后到采样结束安装进程级 `gc.callbacks`。默认关闭。`HISPARSE_GC_THRESHOLDS` 为空时沿用解释器阈值。显式填写三个正整数只影响这一段回放，结束或异常时恢复。两种开关独立，脚本不主动回收、冻结或关闭 GC。只能在独立的测试进程里运行。高阈值用于反证，长期运行可能积累循环引用。
- `gc_policy` 保存 Python 版本、阈值、是否覆盖、启用、已有冻结对象和采样状态。配置不匹配则拒绝配对。旧结果可按原分组复算。无 GC 采样的纯测比较 wall 和 CPU，开启采样的输出只用于解释现象。采样回调本身也会造成开销。

### 判读观测值

| 字段 | 时间边界与用途 |
|---|---|
| 每步 `gc` | 关闭观测时无此字段。开启后，null 表示没有 GC 与计时阶段重叠。列表逐项记录代号、回调起止间隔 `pause_ns`、已回收和不可回收对象数、各段重叠 `phase_ns`。按已有计时点区分 `plan`、`acquire`、`release`，内容校验不计入三者 |
| `gc_summary.by_generation[0..2]` | 按代合计 `collections/pause_ns/timed_ns/collected/uncollectable`。`phase_ns` 是各阶段重叠总和。`outside_ns` 是采样期间发生在所有计时段外的回收时长，例如生成输入、验证或记录结果 |
| `by_shape["4x64"].<arm>.gc_coincidence` | 按 `plan` 或 `acquire` 有无重叠分组，各列步数、wall p99、`wall_ns − sdk.read_native_ns > 5 ms` 的步数。仅 release 发生 GC 不算 wall 命中。原生读只有累计时间，不能断定 GC 就发生在原生读之外。回调间隔还可能包含抢占，不应直接从 wall 中减去 |
| `gc_summary.memory` 和 `growth` | 在计时外记录初值、每 128 步和末值。Linux 当前 RSS 来自 `/proc/self/statm`，单位 B。`allocated_blocks` 为解释器已分配块数。报告末值减初值和采样最大值。进程 RSS 包含映射、内存分配器和诊断记录，不能直接认作泄漏或 KV 驻留量 |

同程观察 GC 代际与慢步重合度，再用关闭观测的独立进程比较 p50、p99 和 CPU。高阈值只有在多轮样本可复现、内存无持续增长、关闭与回收正常时才有继续评估的价值。若非重叠步依然有较多尖峰，单独打开 `DS_NATIVE_READ_PROFILE=1` 做客户端分段和调度分析。

## 常驻索引上的单变量复测

固定 `DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=4 DS_NATIVE_READ_CONCURRENCY=1`。代理在 A Worker 启动前设置。先跑 `run_rows_pair.sh` 的 indexed 对照确认两种 SDK 路径均实际生效。以下每行是四个独立进程，正序 A/B 后反序 B/A。默认关闭回收和完成时间观测，输出原始 JSONL 与每轮比较，重跑须用新目录。

```bash
export DS_NATIVE_READ_PROFILE=0 DS_NATIVE_READ_TRACE=0 HISPARSE_GC_TRACE=0
bash run_indexed_pair.sh "$RUN/compact-worker" "$CONFIG" worker 512 compact
bash run_indexed_pair.sh "$RUN/threshold-worker" "$CONFIG" worker 512 gc
HISPARSE_GC_TRACE=1 bash run_indexed_pair.sh "$RUN/gc-worker" "$CONFIG" worker 512 gc
```

`compact` 仅切换提交表示，`gc` 仅调整回放进程的回收阈值。已授权的隔离环境可以把模式改成 `client` 并在最后加 `--trusted-client`。`diagnose_reads.py` 校验摘要、计数、时序和唯一自变量。需要完成计时时，真实发起端和上述命令同时打开 `DS_NATIVE_READ_TRACE=1`。用 `python -B diagnose_reads.py shared "$SHARED_DIR"` 检查打开计时的同会话多批读取。报告中区分 `trace_overlap_batches` 和 `peak_inflight`，其含义见[设计与实测](../native-read/pd-adaptive-results.md)。

## 开发机内存对照

仅从源码提取 Python、行计划和 pybind，窗口由进程内存替身提供。旧版与新版运行同一个回放脚本，源码分别取两份独立检出。B089 旧索引为 `b6999cb4d`。设定本机可用的 CPU 和 Python，依赖 numpy 及 pybind11 头文件。若头文件不在默认路径，导出 `PYBIND11_INCLUDE_DIR`。用于开发机主线对照时，末尾的 B 改成 M，使用主线对应的旧 SDK。现场无需运行内存对照。

```bash
taskset -c 1 bash run_compact_cpu.sh "$PREVIOUS_SDK" "$CURRENT_SDK" "$NEW_OUTPUT" B
```

每形状预热 8 步，默认正式 512 步。`old` 为旧常驻索引，`expanded` 为新索引和旧提交方式，`compact` 为新索引与紧凑提交。每个计时样本在退出计时后校验完整字节、释放窗口，另保留归还耗时。生成的 `report.csv` 分版本、模式、形状、顺序和实现列出分位值，单位 ns。双版本汇总见 [compact_cpu.csv](compact_cpu.csv)。性能计数原始汇总见 [compact_perf_stat.csv](compact_perf_stat.csv)。这些数据不能用于估算真实代理 RPC 或直读延迟。
