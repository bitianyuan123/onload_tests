# BW18 持续 decode、封页和框架适配器验收

仅电组网使用 B089。先按 [应用测试](bw18-application.md) 设置 `PD`、`LAB`、`PYTHONPATH`、`RUN`、`CFG5` 及三端的角色、绑定和队列。沿用本站同一个私有账本 `LEDGER18`。各段使用新目录及唯一试次别名，保留原文件直到最后一次审计。登记时自动读取输入、推导覆盖项并复核，审计时再次计算。检查失败时保留原件和隔离日志，修正原因后以新编号重跑。

```bash
set -euo pipefail
umask 077
: "${LEDGER18:?}" "${PD:?}" "${RUN:?}" "${CFG5:?}"
flow18() { python3 -B "$PD/bw18_flow.py" "$@"; }
add18() { python3 -B "$PD/bw18_app.py" add "$LEDGER18" "$@"; }
python3 -B "$PD/bw18_app.py" plan
```

## 1. 先检查授权与回收

使用专属的空闲 A、B、D。与带宽测试、调度采样及任何生产业务分时执行。**B 仍关闭直读信任时**执行一次下列命令。这里 Client 显式申请直读，拒绝应来自 B 的 `BIND`，SDK 本地参数拒绝、任意超时或鉴权失败不能代替。

```bash
faultdir=$(mktemp -d "$RUN/fault18.XXXXXXXX")
flow18 fault-run --mode client --trusted-client --case untrusted --config "$CFG5" --output "$faultdir/deny.json"
add18 "${faultdir##*/}-deny" fault "$faultdir/deny.json"
```

父进程持有独立快照，子进程经 `KVClient.native_read_intervals` 读取一字节。核对 `bind_rpc_calls` 增量、B 返回的 `Direct Client READ disabled`、零有效 WR、零驻留键和物理授权。B089 的 `PullNativeRanges` 失败后调用 `Invalidate`，子进程本地可能保留 `pending_drops`。工具记录该数值，等子进程退出后才撤销和清理父端快照。未确认拒绝、退出、隔离或硬件排空时，停止这一会话，保留 `.private` 恢复记录，不可强制 purge。

先在代理模式运行下面各段。结束后排空，按应用文档启用 B 的直读信任，再以 Client 运行。每次切换模式都重设 `trusted` 数组。负例和后续正例各建独立 namespace。晚到 CQE、部分提交、异常退出及 DMA 隔离恢复仍需现场专门验证，记录故障点、已提交 WR、完成或隔离依据、旧代不可读和回收后重用。单测、正常关闭及本节三个负例不能代替这组证据。

```bash
trusted=()
if [[ ${MODE:?} == client ]]; then
  [[ ${BW5_TRUSTED:-0} == 1 ]]
  trusted=(--trusted-client)
fi
faultdir=$(mktemp -d "$RUN/fault18.XXXXXXXX")
for problem in stale revoked; do
  path="$faultdir/$problem.json"
  flow18 fault-run --mode "$MODE" "${trusted[@]}" --case "$problem" --config "$CFG5" --output "$path"
  add18 "${faultdir##*/}-$problem" fault "$path"
done
```

- `stale` 检查错误代拒绝后仍可领取原快照。正确代预绑四页、ACK、读取并复算 584 B，再清理。
- `revoked` 在持有视图时尝试 abort，要求被拒绝。释放视图后再次 abort，旧 reader 的读取不得产生新 WR。检查本机窗口、授权集合和待回收键。这里的在用对象是已完成读取的视图，不能用于推断 DMA 超时安全性。

## 2. 同批多请求与行索引

使用 [应用测试第 3 节](bw18-application.md) 的行索引命令，在每个 `rdir` 完成后登记一次。每模式需要 interleaved/scatter 的 8、512 轮，c4/scatter、interleaved/hot、interleaved/mixed 各 512 轮。使用单机同一单调时钟，按顺序分别起四个 D，AB 为 native_rows、indexed，BA 为 indexed、native_rows。禁止拷贝原文件填补反向顺序。

```bash
add18 "${rdir##*/}" rows "$rdir"
```

工具复算 `ab/ba` 两个目录各自的 `native_rows.json[l]` 和 `indexed.json[l]`。逐步重建六档行号、去重后字节和输入输出摘要，核对事件模式、WR、完成、post、批次、RPC 与封存时间。分别给出 SDK 外计划、读取、释放、D 进程 CPU、安装和删除索引成本。进程 CPU 覆盖 D 的所有线程，代理模式下不含 A。旧版缺少运行顺序和回收快照时需重跑。保留 `pair.json` 便于性能分析，登记时无需提交该派生文件。

## 3. 快照、私有尾页和回收

按应用测试配置运行以下各组。先核实本机窗口、B 池、总物理内存、分片配额和各进程核集合。下例 10 GiB 每请求一组，另按预算逐级扩至并发 2、4。容量不足时保留失败与未测原因，禁止通过减小请求冒充 10 GiB。每 10 GiB 约需 4482 个父对象键，先在相关进程启动前统一设置 `DS_NATIVE_READ_WINDOW_KEYS=32768`。

```bash
extent18() {
  local size=$1 n=$2 pattern=$3 limit=$4
  shift 4
  local dir
  dir=$(mktemp -d "$RUN/extent18.XXXXXXXX")
  python3 -B "$PD/extent_decode.py" --config "$CFG5" --mode "$MODE" "${trusted[@]}" \
    --parallel-publish --extent-pages 64 --index-format hsp4 --policy all --steps 128 \
    --mib "$size" --concurrency "$n" --pattern "$pattern" --max-live-mib "$limit" \
    --output "$dir/extent.json" "$@"
  add18 "${dir##*/}" extent "$dir/extent.json"
}
extent18 64 2 mixed 140
extent18 640 2 cold 1300
if [[ $MODE == client ]]; then extent18 64 2 mixed 140 --commit-bind; fi
extent18 10240 1 mixed 10250
```

工具按 rank 和步号重建 576 B value 与 8 B scale，复算摘要，核对整组发布与 P/D 预绑、读取、封页、关闭、retire 和 purge。输出第 63/64/65、127/128 步的边界记录。旧页读取阶段，Client 要求零控制 RPC，代理要求一次本机 RPC。普通封页的新授权单列。启用 `--commit-bind` 后还要求确认安装成功且取数无额外绑定。计时中 `payload_copy_ns` 属于测试程序读取视图验数，`lookup_to_release_cpu_ns` 为从计划生成到释放的 D CPU，含该次拷贝。生成与哈希另算。此负载每 64 步提交一张已生成的新页。`bytes_per_sum_rank_ns` 的分母为各进程 READ 时间之和。并发组吞吐按 `cohort_GBps` 的同组墙钟计算，其中也包含非传输阶段。逐行 mirror 的代价由适配器测量。旧结果缺少 CPU、关闭前快照或窗口占用时重跑。

## 4. 已安装框架与 GPU 验数

按应用文档切换到对应的框架环境，在同一环境内运行并登记。登记 `probe` 每模式只需一次。下面的 `--trusted-client` 会同时运行 worker、client，故两端均须正确配置。若此前已在仅代理环境登记了 worker，保留新的 worker 作为独立对照。每个 `paired` 阶段均交三份独立原始输出。

```bash
export HISPARSE_PROFILE=1 HISPARSE_READ_POLICY=exact HISPARSE_SCOPED_READS=1
export HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_INDEX=required HISPARSE_NATIVE_ROWS_MIN=1
adapter18() {
  local phase=$1 write=$2 dir mode
  local -a files modes=(worker)
  if [[ $MODE == client ]]; then modes+=(client); fi
  dir=$(mktemp -d "$RUN/adapter18.XXXXXXXX")
  python3 -B "$PD/../native-read/run_matrix.py" "$phase" --lab "$LAB" --config "$CFG5" \
    --framework "${FRAMEWORK:?}" --native-only --requests 4 --capture-steps --writeback "$write" \
    --output "$dir/data" "${trusted[@]}"
  for mode in "${modes[@]}"; do
    files=("$dir/data/$mode-1.json")
    if [[ $phase == paired ]]; then files+=("$dir/data/$mode-2.json" "$dir/data/$mode-3.json"); fi
    add18 "${dir##*/}-$mode" adapter "${files[@]}"
  done
}
adapter18 probe append
adapter18 smoke append
adapter18 paired append
adapter18 paired frozen
adapter18 rollover append
```

`probe` 只证明 SDK 冷读、热读和回收。vLLM 与 SGLang 各自要求模块摘要、CUDA、四请求 HS-023 行轨迹、逐步 `delta` 和真实索引命中，核对输入、完成、回收、GPU 验数、CPU 与 mirror/export/gather/fence 分段。HS-023 轨迹中每请求前两步缺 512、108 行，之后缺 107 个历史行，append 模式每 4 步额外新增一行，第 256 步跨页。smoke 和 rollover 每步验数，paired 只在最后一步验数。工具要求三次 paired 输出摘要一致，实际 GPU 比对由 `native_read.py::verify` 执行。旧结果没有 `--capture-steps` 时重跑。轨迹回放不计为模型 TTFT 或 TPOT。

仅查看一份证据时可运行 `flow18 rows "$rdir"` 等独立命令。最终按应用账本执行 `python3 -B "$PD/bw18_app.py" audit "$LEDGER18"`。未覆盖、被拒绝和需人工检查的项目逐一处理。原始结果、进程日志和私有恢复信息只留现场。
