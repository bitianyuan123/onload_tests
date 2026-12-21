# 交给现场 agent 的完整任务　R9 staged 真实 URMA、合批和缓存

请在现有授权的双机环境中独立完成环境核验、功能测试、性能基线、瓶颈定位、代码优化、配对复测、保留集验证和本地归档。只验收 **A 本地 DRAM 中转的 staged 路径**。A 为带 GPU 的推理端，B 为远端历史 KV 所有者，B 经 URMA 到 A 的本机内存，A 按选行通过 PCIe 搬到 GPU。不要启动或依赖 RH2D。可以在新会话执行，没有历史记录也能从本页重建上下文。

要回答三个问题。跨请求合批和减少 GPU 等待能否分别缩短真实持续 decode 的 p99？相同本机 DRAM 预算下哪些请求值得缓存、缓存哪些字节？历史 KV 达到每请求 10 GiB 及以上时，提高远端并发能否抵消中转开销，改善相同请求流的吞吐和排队？

对照 [hisparse-lab 源码审阅](r9-lab-review.md)、[本轮实现和开发机验证](r9-staged-design.md)、[读放大和完整性](r9-exact-reads.md)、[环境与 UB 基础](rh2d-environment.md)、[B089](urma-b089.md)、[原生多区间](r8-datasystem-native.md)、[回放部署](rh2d-residency-field.md)、[本地留档](field-archive.md)。旧文档仅供调用对应子工具，版本、路径、工作范围以本页为准。对方在 `45fe4a1` 的双机脚本关闭了 URMA，HS-090 只有 CPU 分组检查。禁止将其时延、开发机 TCP 或默认 SDK fixture 标为 URMA 结果。

## 1　隔离和版本

只能使用合成数据。现场可从批准的 bty 仓库 clone、fetch、pull，禁止任何对外传输、推送、上传、开外网服务或粘贴原始内容到外部会话。不得覆盖在途验收、改变共享安全策略、修改内核或驱动、清理他人的进程或对象。使用独立工作树、端口、私有配置、命名空间和日志目录。先检查现有 GPU、UDMA 口、CPU、内存与共享服务占用。硬件告警、Xid、超时后完成未知、错误数据或迟到写触发相关路径停测和隔离，保留源、目的、注册及未决租约，按现场规程排空。能安全独立执行的其他工作继续。

在每台机器上定位 bty 的 `onload_tests`、`yuanrong-datasystem`，A 还要有 `vllm`。都在 `https://github.com/bitianyuan123/` 下。用现成克隆或单独新增只读拉取的克隆。设置下列变量为已核对的绝对路径，`RUN_ROOT` 必须尚不存在。从 HTTPS 地址直接拉取，无需配置远端别名。先 B089 再视配套验证主线，每个版本新建目录，不混搭。主线无法加载时单列依赖及错误，完成 B089。

```bash
set -euo pipefail
umask 077
: "${RUN_ROOT:?}" "${ONLOAD_REPO:?}" "${DS_REPO:?}"
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT"
case "${DS_FLAVOR:-b089}" in
  b089) dsrev=0d7f0353c8870fad21423f55273389f60b22f1d4 ;;
  mainline) dsrev=adc5e55691079823cca0fc8b9b4f92bd64ba5ce4 ;;
  *) exit 2 ;;
esac
checkout_staged() {
  local src="$1" branch="$2" rev="$3" dest="$4"
  local project
  case "$src" in
    "$ONLOAD_REPO") project=onload_tests ;;
    "$DS_REPO") project=yuanrong-datasystem ;;
    "${VLLM_REPO:-}") project=vllm ;;
    *) return 2 ;;
  esac
  GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$src" fetch --no-tags --no-recurse-submodules "https://github.com/bitianyuan123/$project.git" "refs/heads/$branch"
  git -C "$src" merge-base --is-ancestor "$rev" FETCH_HEAD
  git -C "$src" worktree add --detach "$dest" "$rev"
  test "$(git -C "$dest" rev-parse HEAD)" = "$rev"
}
checkout_staged "$ONLOAD_REPO" codex/hisparse-r9-compat c05063c2eb081c28480bfe3a08b1f96db5f88174 "$RUN_ROOT/onload"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
checkout_staged "$DS_REPO" "codex/hisparse-r9-compat-${DS_FLAVOR:-b089}" "$dsrev" "$RUN_ROOT/ds"
if [[ -n "${VLLM_REPO:-}" ]]; then
  checkout_staged "$VLLM_REPO" codex/hisparse-r9-compat 31c9d6cc8950172e767c019109c39cbb39944166 "$RUN_ROOT/vllm"
fi
cd "$RUN_ROOT/onload"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

脚本固定的是代码。后续文档在 `$RUN_ROOT/docs/compat`。对照起点为共享层 `d4c4ac5`、vLLM `2f33941`、DS B089 `eb84ea9` 或主线 `82402aa`。基线和候选先用同一新版二进制做开关消融。再用相同输入的旧版回放核对默认行为。旧版没有 C4 新工具，不要编造旧版结果。SGLang 可用既有 `codex/rh2d-multirail` 的 `381a7c1405e0832916fd4ac6c0cdde321259204a`，需先确认实际 revision。切换框架时核对实际加载文件，避免同名安装包。

## 2　先证明硬件与 SDK 能力

沿用已验收的 openEuler、GPU 驱动、CUDA、UMDK 和 DataSystem 配套。只变更本轮工作树和私有环境。重建或校验 R9 的原生 binding、worker 和 Python SDK。此轮 DS 差异为 Python 层，只有二进制与原 R9 的来源、摘要、编译参数及依赖都能对应时才可复用。两端核验进程实际参数、so 映射与 SDK 源码。检查 PyTorch、protobuf、DataSystem 在同一进程的导入和最小读写。不要照搬外部实验对 protobuf 二进制符号的改动。

- 先单口 URMA 写主存，核对两端口计数、连接、字节、CPU、NUMA、PCIe 协商速率和宽度、IRQ、频率、GPU 温度与时钟。再测同口多连接、双物理口或 bonding，分别列证。无可靠物理口计数就标记归因未证实。
- 双端使用独立测试 worker，检查有效 `--enable_urma=true`、注册成功与真实流量。保留 A/B 空闲噪声和单独负对照，检查数据面回退、消息阈值和端口计数增量。两机可通信、URMA 已启用、对象仅在 B、数据实际通过 URMA 是四项独立判据。小区间可能经 RPC 返回。若无法证明实际 URMA，保留功能结果并继续定位，不能发布 URMA 性能结论。
- A 端准备 `DS_STAGED` 私有 JSON，`local` 为 A 客户端地址，`owner` 为 B 地址，`window_bytes` 起步 2 MiB，`durable=false`，`rh2d_mode=staged`，无 host_cache、promotion、强制完整性策略或自定义分块。`A_ID/B_ID` 应为实际且不同的 worker ID。另备矩阵使用的基础配置 `DS_BASE`，不要写死 expected_owner_id，保证 ds-local 可选 A 为 owner。参考 `onload_tests/replay_evidence.py` 及现有环境流程生成 `DEPLOYMENT_MANIFEST` 和 `EVIDENCE_KEY_FILE`。二者留在受控目录。
- A 编译共享算子。运行以下命令前激活匹配环境，B 若只运行 DS 不要求 CUDA。先记录环境变量，清除遗留的实验开关，以免污染对照。命令失败要保留现场原因，修正后新建输出名。

```bash
cd "$RUN_ROOT/onload"
cmake -S hisparse_onload/native -B "$RUN_ROOT/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_CUDA=ON -DHISPARSE_WITH_URMA=ON
cmake --build "$RUN_ROOT/build" --parallel 1
ctest --test-dir "$RUN_ROOT/build" --output-on-failure
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/build/libhisparse_copy.so"
python3 -B -c 'import torch,yr.datasystem.hisparse as s,hisparse_onload as h; print(s.__file__,h.__file__); assert torch.cuda.is_available() and hasattr(s.HiSparseStore,"acquire_scoped_sparse_reads")'
python3 -B -m pytest -q -rs onload_tests/test_{staged_ranges,staged_c4_probe,staged_c4_sweep,scoped_reads,packed_reads,exact_reads,sparse_reads,residency_extensions}.py
: "${DS_STAGED:?}" "${A_ID:?}" "${B_ID:?}"
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
python3 -B -m onload_tests.exact_interval_probe --config "$DS_STAGED" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$OUT/exact-native.json"
```

核查两个对象 6 段共 86 B、单对象 259 段拆批、严格整读对照、旧 worker 拒绝与窗口归零。另跑 vLLM `tests/v1/kv_connector/unit/test_hisparse_external_source.py`、SGLang `test/manual/mem_cache/test_hisparse_datasystem_cpu.py` 以及具备条件的真实设备测试。验证私域、CoW、最后引用释放、异步封页、短读、错域、OOM 和未知完成。错误不得进入 attention。若原生 vLLM 拒绝 V4，保留该限制，分别记录通用接口和合成 C4 能力。

## 3　分离 SDK 读宽、GPU 提交宽和缓存

```bash
run_c4_suite() {
  local label="$1" study="$2" warm="$3" n="$4" rounds="$5" seed="$6"
  python3 -B -m onload_tests.staged_c4_sweep --config "$DS_STAGED" \
    --owner-id "$B_ID" --consumer-id "$A_ID" --device cuda --study "$study" \
    --warmup "$warm" --iterations "$n" --rounds "$rounds" --seed "$seed" \
    --output "$OUT/$label.jsonl"
}
run_c4_suite cold all 0 4 1 917
run_c4_suite screen all 16 128 2 1301
```

先检查 cold 再运行 screen。返回码 77 表示环境能力不足，1 表示失败，失败行之前的部分结果不构成整轮验收。每轮 all 必须有 46 条 VERIFIED，widths 为 21 条、reuse 为 27 条，二者有两个共同控制组。每个候选重新生成私有对象并检查 B 独占起点，同轮同 pattern 的轨迹和输出摘要必须一致。预热后及结束再核对 A 完整副本数，计时区剔除初始化、哨兵核对、位置检查和 D2H 验证。若曾有 A 副本，不能以“远端持续冷读”命名，应用独立单步冷读、轮换对象或额外逐步旁路查证。三次位置快照不能证明每个 GET 的来源。

- 固定 28 页、108 条压缩行，每步 63,072 B。精确模式等价于 standard 易失内存下的真实区间并集。整读 1,048,320 B，strict 整读另设控制。默认提交组仅是计划，查 `width_split`、`packed_gpu_confirmed`、`read_pack_fallback_*`、`read_pack_h2d_calls/bytes`、`read_pack_fences`。确认原生 scatter 可用且未回退后才报告合并 GPU 提交的收益。不能用 `read_staged_submit_batches` 推断 GPU fence 或 CQE 数量。
- 先取分域与跨域控制。然后比较 2×2、4×2、4×4、8×2、8×8、14×2、14×14、28×2、28×28。在窗口足够、全部缺失且未拆分时，exact 每步原生批读应分别为 14、7、7、4、4、2、2、1、1。若不符，追查实际 SDK/worker 批次、窗口、跨域合组和分片上限。14 页附近仅作观测点，不能把非 URMA 的 512 KiB 夹带上限解释成 URMA 限制。
- 比较固定、逐步平移、每两步切换热点，缓存 0、63,072、126,144 和 1,048,320 B。另测首次或二次准入。记录命中项、命中字节、填充/延迟准入字节、CPU copy、锁等待、条目淘汰、窗口和 RSS。低重用不应强制开启。用旧整页缓存、双注册和按预算提升作独立竞争组，不能和本次缓存叠加。
- 正式候选用下列入口单独复测。确认所有设置由当前进程读取，按随机或 ABBA 顺序交错运行基线和候选，调优至少 3 轮，冻结后独立 seed 再测 5 轮。保留原始冷读的单独分布。重复固定轨迹无法代表业务。

```bash
trial_c4() {
  local label="$1" pattern="$2" seed="$3" acq="$4" submit="$5" bytes="$6" threshold="$7"
  HISPARSE_READ_POLICY=exact HISPARSE_INTEGRITY_MODE=standard HISPARSE_PACKED_INTERVALS=1 \
  HISPARSE_BATCH_ACQUIRE=1 HISPARSE_SCOPED_READS=1 HISPARSE_PACK_READS=1 HISPARSE_MAP_HOST=0 \
  HISPARSE_STAGED_ACQUIRE_PAGES="$acq" HISPARSE_STAGED_SUBMIT_PAGES="$submit" \
  HISPARSE_STAGED_CACHE_BYTES="$bytes" HISPARSE_STAGED_CACHE_ADMISSION_HITS="$threshold" \
  python3 -B -m onload_tests.staged_c4_probe --config "$DS_STAGED" --device cuda \
    --private-scopes --owner-id "$B_ID" --consumer-id "$A_ID" --pattern "$pattern" \
    --warmup 64 --iterations 2048 --seed "$seed" --output "$OUT/$label.json"
}
trial_c4 baseline-fixed fixed 2201 2 2 0 1
trial_c4 batch-fixed fixed 2201 28 2 0 1
trial_c4 merged-fixed fixed 2201 28 28 0 1
```

以上是一个起始对照。使用新输出名复查 shift、switch、实际候选、不同预算和独立保留集。用间隔采样记录慢步序号与分布，原生工具只输出汇总时在诊断副本增加有界逐步事件，不得从分位数还原原始样本。


## 4　回到持续 decode 与容量约束

不要只跑 C4。用 `residency_matrix` 的路径子集绕开 required，保留全 HBM、框架原生 pinned、DS-local、远端 staged。先检验合成多层 attention，历史 prefill 只发布一次，decode 逐步逐层只产生新增行，页内改写、封页、发布和回收单独计量。核实新增的逻辑字节与实际写回、基页读和写放大。小批和大批使用同一请求集合与到达序列。注意原生 pinned 对照要求线性、对齐的行和已加载的 vLLM 原生算子，不具备条件时单独用 `--pinned-copy spans` 辅助排查，不能命名为框架原生。

```bash
: "${DS_BASE:?}" "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
python3 - "$OUT" <<'PY'
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
for name, scope, width, submit, budget, threshold in [
    ("separate",0,0,0,0,1), ("batch",1,28,2,0,1), ("merged",1,28,28,0,1),
    ("reuse",1,28,28,63072,1), ("repeat",1,28,28,63072,2)]:
    env = dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1, HISPARSE_PACKED_INTERVALS=1,
               HISPARSE_BATCH_ACQUIRE=1, HISPARSE_PACK_READS=1, HISPARSE_SCOPED_READS=scope,
               HISPARSE_STAGED_ACQUIRE_PAGES=width, HISPARSE_STAGED_SUBMIT_PAGES=submit,
               HISPARSE_STAGED_CACHE_BYTES=budget, HISPARSE_STAGED_CACHE_ADMISSION_HITS=threshold)
    (out / (name + ".json")).write_text(json.dumps({"staged":{"env":env}}))
(out / "grow.json").write_text(json.dumps({"decode_writeback": True}))
PY
run_decode_group() {
  local name="$1" workload="$2" rounds="$3" label="$4" arms="$5"
  shift 5
  local args=(--case "$workload" --rounds "$rounds" --arms "$arms"
              --policies "$OUT/$name.json" --workload "$OUT/grow.json")
  python3 -B -m onload_tests.residency_matrix plan "${args[@]}" "$@" > "$OUT/$label-plan.json"
  python3 -B -m onload_tests.residency_matrix run "${args[@]}" "$@" \
    --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
    --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE" \
    --out "$OUT/$label" > "$OUT/$label-review.json"
}
for name in separate batch merged reuse repeat; do
  run_decode_group "$name" smoke 1 "smoke-$name" hbm,pinned,ds-local,staged
done
run_decode_group separate origin 3 origin-base hbm,pinned,ds-local,staged
run_decode_group merged origin 3 origin-merged hbm,pinned,ds-local,staged
run_decode_group merged origin 1 diag-merged staged --diagnostic --system-interval-ms 50
python3 -B -m onload_tests.residency_breakdown --out "$OUT/diag-merged" > "$OUT/diag-summary.json"
python3 -B -m onload_tests.replay_diagnose --result "$OUT/diag-merged/r1-staged.json" \
  --trace "$OUT/diag-merged/r1-staged.jsonl" --metric itl --limit 10 > "$OUT/diag-tails.txt"
```

以上配置给出初始消融。DS-local 保留默认对照，另以 `ds-local` 独立配置同一完整性和读策略，剔除跨域开关和 staged 专有参数，分离版本/校验因素。远端 staged 在筛选后改用实测候选，复跑所有组合和同条件基线。先验证 `read_scoped_batches` 和 `read_staged_*` 确实生效，必要时使用同一读线程，单请求或多目的张量可能令合组缩小。若始终只有单项则调整并发和缺页分布后复测。检查窗口分裂、pack 回退和 A 上的完整副本。容量试验不能依赖完整副本长期驻留。

1. split 等非线性布局请用仅含 staged 的矩阵，或去掉原生 pinned 对照。场景按 `smoke → origin → split → capacity` 推进。区别原生 C4 探针和回放支持的 linear、split-kv、padded、plane-major、head-major。改变 page_rows、heads、head_dim、dtype、payload、miss_count、热点比例、工作集长度、请求并发、batch、层数、步数。不要用全部 TopK 代替实际 miss。配一组全命中、受控缺失、热点平移和随机。配合独立的 page、sparse、auto、exact 读策略以及 owner 提示开关，完整性单独固定。不能用去掉校验的收益解释合批。
2. 把 `grow.json` 复制为各场景的新文件，再修改函数中的 workload 路径，别覆盖旧数据。用 plan 核算每请求历史字节 `ceil(context_rows/page_rows) × page_bytes × layers`。先一请求试探，逐级提高到单请求约 10 GiB、总规模超过 A 可用 DRAM。按现场授权用单独资源组或明确容量预算约束 A，避免耗尽机器和 swap。统计去重物理内存，含 Worker、客户端、缓存键和字节、私有尾页、临时锁页及在途窗口。相同预算比较本地 pinned 降低并发和排队、DS-local 可容纳并发、远端 staged 提高并发。HBM 放不下时保留可容纳规模作为下界，超出容量记不可运行，不强行分配。
3. 画固定单请求 KV 下总 KV/并发与吞吐、排队、onload p99、ITL p99 的曲线，以及固定并发下 payload、miss、热点和预算的变化。SLO 前先冻结到达分布。回放缺少真实服务队列时用同一到达序列做离线队列仿真并明确假设。分开报告单次准入、首步、稳态、排空、有效 tokens/s 和全生命周期。只有真实模型服务才能给真实 TTFT/TPOT。

## 5　定位、修改、反证和复测

- 保存独立无诊断计时轮，诊断轮用同一轨迹。记录 `run / round / step / layer / request / batch / scope` 的脱敏关联。按调用树拆出框架驻留与导出、区间规划、缓存查找与复制、scope 校验、预留、SDK、Worker、QueryMeta、owner 命中或失效重查、注册、URMA 发送/接收、CQE、校验、CPU pack、CUDA 提交、GPU 可见、等待释放、attention 和增量写回。父子段不能相加，重叠段按关键路径计算。列出未覆盖残差和丢样率。
- 对热点进行独立采样。A/B 分开采 `perf stat` 的 cycles、instructions、cache 和切换，`perf record/report/annotate` 的函数/指令热点，Arm SPE 的访存地址归属和延迟，BPF/ftrace 的 syscall、futex、调度、IRQ 和唤醒延迟。GPU 用 CUDA event 或可用的系统时间线定位。使用短时、限进程、获准的探针，报告每种采样的额外成本，无法使用的工具明确记录。遇到跨路径周期尖峰同时检查全 HBM 和 pinned。对照空闲噪声、绑核、NUMA、频率及后台进程，不凭相关性下结论。
- 核对应用逻辑项、唯一对象、冷并集、SDK 实际物化、A Worker 副本、两端 URMA 有效载荷/端口字节、H2D 有效字节和附加描述、SGE/WR/doorbell/CQE。真实独立证据缺失用“未测”。无法确认 QueryMeta 是否含 payload 时不要归为纯元数据时间。先实测 owner 提示命中率和失效回退。验证单口、多连接及多口时固定总并发，对比吞吐、p99、CPU 及乱序和单路失败。
- 每轮选择证据最强的可控瓶颈，记录假设、反例、唯一主变量和回退条件。允许在现场隔离树中独立开发修复和补测，先尝试读批与提交宽度、窗口、按字节准入和热点变化；再依据证据优化有界 pipeline、元数据局部性、压缩计划复用、scratch、CQ 聚合和中断/轮询。若增大读批加剧首批等待，应对照更窄读批和跨组流水。不能牺牲同一步补齐、作用域校验、整页可见性、引用回收或强制校验。补测试后重跑正确性、故障、同轨迹基线和独立配对轮，记录负结果并只回退自己的失败修改。
- 每个稳态组合争取至少 1,000 个独立间隔，关键 p99 优先 10,000 个样本。每轮单独计算分位数，用独立轮次的配对变化、离散度和区间报告，不平均或加总分位数。先做 A/A 并冻结阈值。可用默认门槛为吞吐下降不超过 3%，CPU/token 及 ITL p99 回退不超过 5%，关键指标跨轮 CV 不超过 5%，收益须超过基线噪声且满足内存上限。固定轨迹跑赢不够，必须在未参与调优的种子、热点迁移、低复用、并发和布局上验证。保留修改后重新定位瓶颈，直到没有可信净收益、触达现场资源边界或受真实依赖阻塞。最后从干净基线依序重放保留补丁并复验。

## 6　现场本地归档与交付

原始数据只暂存在现场获准的私有区域。合并 A/B、所有轮次、所有补丁及报告后最终留档 **总计不超过 50 个 UTF-8 文本文件，单文件最多 5,000 行，单行最多 16 KiB**。不得包含二进制、Base64、perf.data、trace、密钥、地址、真实路径、真实对象名或未审查日志。禁止外传。使用 `onload_tests.field_archive` 的 plan/build/verify 处理其支持的矩阵，另为本轮 C4 证据、分析和补丁预留名额。核对合并后的总数和行限，不能只核查单个目录。

保留运行清单与源码提交、可复现命令、依赖和配置摘要、覆盖与缺失项、功能和故障结果、每轮定量记录、完整轨迹/输出摘要、时延分布或直方图、配对对比、代表性正常步和最慢步的脱敏分段样本、系统热点摘要、阈值、扰动、失败试验、每轮假设与取舍、逐仓可应用的文本补丁、干净重放结果与文件摘要。压缩数据时留下抽样规则、总数、丢失数、单位、分母、时间范围和关联 ID。最终在现场说明哪些功能已证实、何种条件获益/退化、尚未证实什么、下一个可反证的瓶颈是什么。不推送、不外传。
