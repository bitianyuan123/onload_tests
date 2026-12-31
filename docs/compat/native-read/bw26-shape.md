# BW26 · 将 Runtime 缺行集合与 SDK 窗口逐步对齐

在本站 B089 的 D 进程运行。已有的 SDK 每请求 64 行回放不能说明真实 decode 的工作量。此处固定 16K 上下文、每请求 1024 个候选、1024 个热槽、656 B 单行、128 步。两个输入必须分开报告。

- 光站 `logical` 使用 `bw20_runtime.trace` 的逐请求 top-k，取本轮相对上轮新增的逻辑行，目的槽按请求和列号生成。这只验证相同逻辑访问形状下的 SDK 处理，不能声称拿到了实际 GPU 缺行表。
- 电站 `captured` 从真实 vLLM HiSparseRuntime 的 `acquire_indexed_rows` 或 `submit_indexed_rows` 调用录制源行、目的槽、顺序与窗口边界。保留 Runtime 原报告及字节校验结果。只在本站用新的对象和授权重放。记录 `differing_steps`，表示实际缺行集合与逻辑差集不同的步数。真实采集缺失时标记缺测，不能用逻辑样本顶替。

两组都按原形状发起 SDK 读取，逐字节验证，释放读租约并检查读窗口归零。重新分配后的物理地址可能变化。SDK 结果不含 H2D、attention、写回或 GPU 争用。不能将两组相减当作 GPU 时间。SHM 只用于开发机验证，不能代替 URMA 实测。

## 光站优先完成的三组

复用 BW26 现场环境中的 PD、RUN、ONLOAD、CFG5 和 BW24_CPUS。确认 D 已在受信域连接到本机 Worker，远端对象在另一台 Worker，4 个读者核与签发、轮询核互不重叠。新建目录，首轮只做一组 ABBA，不重复预热调优。

```bash
set -euo pipefail
umask 077
: "${PD:?}" "${RUN:?}" "${ONLOAD:?}" "${CFG5:?}" "${BW24_CPUS:?}"
export PYTHONPATH="$PD:$ONLOAD:${PYTHONPATH:-}"
export CFG5 BW24_CPUS BW5_TRUSTED=1 DS_NATIVE_READ_CLIENT_RANGES=1
test "$BW12_MODE" = client
unset BW26_SHM_BINDING BW26_SHM_DS BW26_SHAPE_ORDER BW26_SHAPE_READ BW26_SHAPE_REFILL BW26_SHAPE_MIN
x="$RUN/shape"
mkdir "$x"
for spec in 'scatter 4' 'reuse90 64' 'scatter 64'; do
    read -r kind batch <<<"$spec"
    bash "$PD/bw26-shape.sh" logical "$x/$kind-$batch" "$kind" "$batch" 2027
done
```

| 输入 | 首步窗口数 | 后续每步窗口数 | 128 步窗口数 | 每腿有效 B | 诊断目标 |
|---|---:|---:|---:|---:|---|
| B4 scatter | 1 | 1 | 128 | 343,932,928 | 独占单窗，不应临时降级 |
| B64 reuse90 | 16 | 2 | 270 | 586,852,352 | 两窗是否值得唤醒原生线程 |
| B64 scatter | 16 | 16 | 2048 | 5,502,926,848 | 宽流水、在途量和回收 |

按 `row_batch._stripe(rows,4096,32)` 重排行。4097 行分成 2080 和 2017，6528 行分成 3264 和 3264。只在需要缩窄拐点时补 B8、B16、B32 scatter，依次对应 2、4、8 窗。每腿都重建 P/D 引用与读者，使用相同的输入摘要、端点和 t1 配置。A 使用本轮构建上的 BW23 对照，B 使用 `compact+wide+scope+shared+native+balance+defer+tail`。两者都保留客户端超 256 区间修复。单窗同步读取，B 默认少于 4 窗由 Python 执行器调度，否则由 C++ 读者执行。B64 reuse90 若变化明显，只改 `BW26_SHAPE_MIN=2` 再跑一次，核对 steady.executors。B64 scatter 若空档明显，另试 `BW26_SHAPE_REFILL=1`，要求窗口池可同时持有该步全部数据。它按读完成补位，不模拟 GPU 释放。需要倒序复核时用 `BW26_SHAPE_ORDER=BAAB`，须分别指定新目录。

## 电站采集并重放实际缺行

在已通过单层 Runtime 基本测试的 D 终端执行，沿用上述环境检查。采集时以原生读者从调用线程按序提交，固定 `BW26_THRESHOLD=1`，避免 Python 工作者返回顺序改变窗口。采集属于单独诊断，不能把带采集的 Runtime 时延加入主分数。

```bash
source "$PD/bw25-env.sh"
app=(--config "$CFG5" --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}"
     --gpu-mib "${BW20_GPU_MIB:?}" --host-mib "${BW20_HOST_MIB:?}" --reserve-mib "${BW20_RESERVE_MIB:-2048}"
     --width 656 --high 256 --sample 0 --export packed --seed 2027)
capture26() (
    set -euo pipefail
    umask 077
    local group=$1 number=$2 dir="$RUN/actual-$1-$2"
    mkdir "$dir"
    unset BW23_DISABLE BW23_WINDOW_DIR BW23_SOURCE_STAGES HISPARSE_BW23_DIAGNOSTIC
    export BW20_ARM=t1 BW23_WIDTH=4 BW23_CHUNK=4096 BW20_STRIPE=32 BW23_STAGES=4 BW25_PIPE_DEPTH=4
    export BW26_THRESHOLD=1 DS_NATIVE_READ_CLIENT_RANGES=1 DS_NATIVE_READ_FAST_ROWS=1
    export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_ROW_MASK=1 DS_NATIVE_READ_DENSE_PLAN=1
    bw25_profile "$PD" stream
    BW23_RECORD_PAIRS="$dir/pairs.npz" python3 -B "$PD/bw20_runtime.py" one "$group" \
        --only "$number" --out "$dir/runtime" "${app[@]}"
    local reports=("$dir"/runtime/*.json)
    test "${#reports[@]}" -eq 1
    bash "$PD/bw26-shape.sh" captured "$dir/replay" "$dir/pairs.npz" "${reports[0]}"
)
capture26 focus 15
capture26 pressure 5
```

分别为 B64 reuse90 和 B64 scatter。缺少 GPU 时只能在本站记录缺测。若诊断需要检查单窗，补一次 `capture26 batch 7`，对应 B4 reuse90。读取方复核 Runtime 报告、NPZ 摘要、128 步每个请求的缺行数、源行属于该步 top-k、目的槽唯一、窗口切分一致、总字节和真实原生 READ。一次失败保留原始目录和私有恢复账本。排查静默回退、窗口大小或版本错误，修复后另开目录。

## 审核与解释

`bash "$PD/bw26-shape.sh" audit "$x/scatter-4"` 从每腿原始记录复核。输出 `summary.json` 中的每腿 cold 为首步，steady 为后 127 步，mean_us、p99_us 按各步读取加归还的墙钟计算，cpu_ns_per_row 使用整个 D 进程的 CPU 时间，按行数归一。逐字节验证在读和归还两段之外。GBps 为有效字节除以这两段耗时，peak_jobs 为并发执行的读任务数。它们不能表示物理链路占用率或 SQ 的实际在途 WR。检查 `read_index_async_calls/owner/retired` 三者相等、每批 WR 完成数、SDK 和原生字节一致、绑定及回退为零，结合独立在途采样解释结果。只在相同输入、配置和资源预算下比较两对 B/A。单次 ABBA 只作诊断，不能单独决定晋升。

每个窗口去除每请求前的 64 行保留区和 128 行新增长度，依据请求、每 4096 行的 extent 及段内排序行号统计连续区间。即使源行在边界两侧相邻，跨 extent 也分开计。记录 `first_max_ranges_per_extent`、`max_ranges_per_extent`、`windows_over_256`。它们描述输入的物理区间需求，实际提交数须查 WR 统计。16K B4 scatter 首步达到 266，最高 278，所有 128 窗均超过旧上限。B4 reuse90 仅首步超限。B64 两组最高均为 30，不能用这个修复解释大批性能变化。BW23 对照只复用历史执行器，若要重现旧限制，仅在本地负测使用 `DS_NATIVE_READ_CLIENT_RANGES=0`，B1 scatter 首窗应拒绝。不得在正式记录中隐式重分窗。

开发机可对 B089 或主线对应的 SHM 绑定执行 `BW26_SHM_DS="$DS_ROOT" BW26_SHM_BINDING="$BINDING_DIR" bash "$PD/bw26-shape.sh" logical "$RUN/shm-b4" scatter 4`。每次只跑一个实例，SHM 同时最多 8 个槽。所有 NPZ、指针、密钥、原始轨迹和恢复账本只留本站，汇总仅保留脱敏的文本、计数和摘要。
