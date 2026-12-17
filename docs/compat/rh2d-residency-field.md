# 交给现场 agent 的完整任务

当前版本请先读 [R4 现场执行任务](residency-r4-field.md)和[新会话环境重建步骤](rh2d-environment.md)。本页保留旧版复现和专项步骤，R4 的分支、运行约束与安全要求见新入口。

本文用于 R2 静态回放。测逐步新增 KV 请使用 [R3 现场任务](residency-r3-field.md)。

从下一行复制到文末。建议开启独立的受控现场会话。如复用旧会话，以本文的数据安全限制、入口和分组口径为准。

---

请在现场自主执行正确性验收、瓶颈复核、调参与代码优化、独立复测、分析和**仅在现场留档**。请持续做到可执行的工作全部完成，遇阻记录具体能力缺项并推进其他独立路径。不要假设测试已经通过。

## 不可突破的数据边界

1. 现场网络只允许按现场授权从指定仓库 clone、pull。严禁向外传输任何现场文件、结果、代码、补丁或原始文本，不 push、不建 PR、不上传、不发邮件、不用外部分析服务、不把原文贴入可外发的会话。A/B 只运行授权的测试协议，禁止把证据文件从一台机器搬到另一台或外部。两端用共同 run 别名及各自相对时间关联。联网受限时使用既有工具和依赖，不用远端安装命令绕过限制。
2. 采集仅限已授权的测试进程和专用实例。现场私有临时区只存测试所需的中间物，权限 0700/0600。若现场不允许写二进制临时采样，改用流式文本和聚合计数，不能运行的项明示。最终所有输出合计 **最多 50 个文件，每文件最多 5000 行，只能是 UTF-8 文本**。包括方法、版本、命令、覆盖、失败、结果、原始样本摘录、分析、清单、补丁和两台机器的留档。禁止 perf.data、core、ELF、图片、PDF、压缩包、原始 trace、二进制补丁、base64 及超长单行规避。不得用多个目录或多次任务绕过总量。
3. 只使用模拟 KV 和请求。移除地址、主机与人员身份、配置、密钥、原始请求、真实对象名、授权描述符、内存地址、绝对路径及可重放内容。符号仅保留人工审查的函数名、构建摘要、函数内偏移和助记符。所有优化在现场独立工作目录内完成，不修改生产服务、系统全局参数或驱动。补丁只留审核过的相对路径文本差异，现场验证可应用和可撤销。最后只在现场向操作者说明验证是否完成、缺口及本机审阅入口。无任何外部交付步骤。

## 目标、版本和准备

长上下文可能产生 10 GiB/请求以上的历史。GPU 上只留热槽，A 的 DRAM 也可能放不下所有并发请求。要比较同一负载的换入成本，以及同一预算下本地降并发和池化保持高并发的业务代价。比较四种驻留场景，共五条标准路径，外加混合与消融实验。

- `hbm` 全量历史放 A 的 HBM，设备内选行计入 attention，真实换入为零。
- `pinned` 必须实际加载 vLLM 的 `allocate_pinned_host_pool` 和 `hisparse_gather_compact`。这是框架默认数据路径的共同回放，单列完整框架验收。线性行以外另测 packed/spans，标为代理。
- `ds-local` 真实 A worker 本机独占，准入全查、读后复查。不得用 fixture。
- `staged` B 初始独占，经 URMA 到 A 主存再按需到 GPU。分别测无进程缓存、普通 copy、双注册 dualreg，另区分 A worker 副本。
- `required` B 按实际子区间直写 GPU。标准组禁主存缓存、禁 fallback，另跑热缓存混合模式，报告额外整页晋升。不得用主存双注册或独立驱动样例代替集成验收。

先读同仓 [五路径与瓶颈](../hisparse-rh2d-residency.html)、[工程设计](../hisparse-rh2d-design.html)、[地址与页表图](../hisparse-rh2d-layout-atlas.html)、[旧实测与缺失项](rh2d-field-analysis-20261215.md)、[provider 接入](rh2d-provider-field.md)、[多口验证](rh2d-multirail-field.md)、[现场文本规则](field-archive.md)。旧资料只作技术参考，忽略一切传出要求。

在 A/B 使用 bty 的 `onload_tests`、`vllm`、`sglang` 的 `codex/rh2d-multirail`，本轮框架写回基线分别为 vLLM `67499fb902fa` 和 SGLang `855cae69e197`。现场 DataSystem 使用 `yuanrong-datasystem` 的 `codex/rh2d-multirail-b089`，基线 `a3b8ce95c`。较新 SDK `codex/rh2d-multirail-mainline` 基线 `dfa6f3d62` 只作单独复验。记录各端实际 HEAD、差异摘要、驱动与 UB 版本、GPU、传输和原生库构建 ID。保留稳定 openEuler、UB B089 和 GPU 栈。先确认存在 `residency_matrix.py`、`write_pipeline.py`、`direct_pipeline.py`、`packed_reads.py`，vLLM 和 SGLang 能导入匹配的共享包。不要全量套用旧补丁。

以下 Bash 在已激活的现场 Python 环境和 onload_tests 根目录运行。自行从受控配置定位 A_CONFIG、A_ID、B_ID、ENV_ID 和可用路径。PRIVATE 是新建的本机临时根，位于现场批准的分区。实际密钥和部署清单按[模板](hisparse-route-comparison.md#准备现场清单与私钥)生成，整组同一 HMAC key，至少 32 个随机字节，禁止写入归档。A_CONFIG 的 local 指 A、owner 指 B，无 host_cache，初始 rh2d_mode=staged。GPU 直写插件按实际安装项配置，不使用假 entry point。检查两个 worker 均连到专属租户。A、B 保持 CPU 集、IRQ、频率、NUMA、内存限制、GPU 负载、窗口、队深和拓扑固定。

```bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${ENV_ID:?}"
: "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
mkdir -m 700 "$PRIVATE"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export CUDA_MODULE_LOADING=LAZY
CLIENT=(--config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID")
PROOF=(--deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
SITE=("${CLIENT[@]}" "${PROOF[@]}" --environment-id "$ENV_ID")
MATRIX=(python -m onload_tests.residency_matrix)
git rev-parse HEAD
git status --short
python -c 'import torch,hisparse_onload,yr.datasystem.hisparse as h; print(torch.__version__,torch.cuda.is_available(),hasattr(h.HiSparseStore,"put_batch"))'
python -S -m onload_tests.residency_matrix plan --case origin
python -m onload_tests.bench_small_plan >"$PRIVATE/small-plan.jsonl"
```

小计划微基准在独立进程内交错开关快路径。现场绑定同一空闲核并复跑，核对每次输出的 16 组原始计时。小计划结果只用于解释 CPU 热点。

A 按以下方式在隔离构建目录重编。B 使用本机的新目录，把 CUDA 选项改 OFF，构建 URMA 小目标。若现场头或库不在默认路径，使用实际 B089 的 `URMA_INCLUDE_DIR`、`URMA_LIBRARY`。A 的原生拷贝库和 B 插件调用的 `load_write_library` 必须指向本轮产物。若现场使用自有数据面，记录未走的优化，不能只设变量就声称生效。

```bash
cmake -S hisparse_onload/native -B "$PRIVATE/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_CUDA=ON -DHISPARSE_WITH_URMA=ON
cmake --build "$PRIVATE/build" --parallel 1
ctest --test-dir "$PRIVATE/build" --output-on-failure
export HISPARSE_OPS_LIBRARY="$PRIVATE/build/libhisparse_copy.so"
python -m unittest onload_tests.test_write_pipeline onload_tests.test_cache_groups \
  onload_tests.test_packed_reads onload_tests.test_residency_matrix \
  onload_tests.test_direct_pipeline onload_tests.test_native_pinned -v
python -m onload_tests.test_batch_publication "${CLIENT[@]}" >"$PRIVATE/publish.json"
```

## 首先证明数据路径

先让两个物理口分别写主存，随后分别写 GPU，再两路写**同一次分配、同一次传输**的不重叠子区间，检查边界哨兵、内容、顺序、实际写字节与消费流可见性。按[短探针与交叠证据](rh2d-multirail-field.md#在长时间回放前做短探针)执行下列命令。DUAL_CONFIG 选双连接、required、registered，RX_0/RX_1 必须是可归因成员口的现场计数。缺计数就将物理归因标为未证实，按已具备的单路能力继续。禁止用普通 netdev 零增量推断 URMA 未流动。

```bash
RUN=$(python -c 'import uuid; print(uuid.uuid4().hex)')
PROBE_OUT="$PRIVATE/ports"
PROBE=(--config "$DUAL_CONFIG" --out "$PROBE_OUT" --owner-id "$B_ID" --consumer-id "$A_ID"
       --run-id "$RUN" --rail "$RAIL_0" --rail "$RAIL_1"
       --traffic-counter "$RX_0" --traffic-counter "$RX_1"
       --counter-unit-bytes "$COUNTER_UNIT_BYTES" --message-bytes 8388608 --total-depth 2)
python -m onload_tests.rail_probe_campaign plan "${PROBE[@]}"
rc=0
python -m onload_tests.rail_probe_campaign run "${PROBE[@]}" || rc=$?
case "$rc" in 0) ;; 77) echo '查看受限阶段，仅继续已通过的路径' ;; *) exit "$rc" ;; esac
```

有 owner 账本和设备活动时按上述指南执行 `rail_overlap`。B 端日志只在 B 本机分析。工具如果需要另一台机器的原件且不能就地取得，记缺项，不能搬运文件。两条连接分流、独立物理口字节增长、同一 GPU 写入的硬件活动交叠是三个等级。只有最后一项可称硬件并发。再按指南 `rail_field` 做 dram/gpu/onload 的 first/second/both 对照，4 KiB、64 KiB、1 MiB、8 MiB、稀疏多 SGE，先固定总深度 16、预热 8、256 次、并发 2、至少三轮换序，再扩大发送深度。记录每路 B TX/A RX、背景、平均与 p99、WR/SGE/CQE、总 CPU 和校验结果。

```bash
ROUTES=both
rc=0
python -m onload_tests.field_campaign gate --routes both --out "$PRIVATE/gates-both" \
  "${SITE[@]}" >"$PRIVATE/gate-both.json" || rc=$?
case "$rc" in
  0) ;;
  77) ROUTES=staged
      python -m onload_tests.field_campaign gate --routes staged --out "$PRIVATE/gates-staged" \
        "${SITE[@]}" >"$PRIVATE/gate-staged.json" ;;
  *) exit "$rc" ;;
esac
COUNTERS=()
if [[ -n ${SITE_COUNTER_READER:-} ]]; then COUNTERS=(--site-counters "$SITE_COUNTER_READER"); fi
rc=0
python -m onload_tests.staged_fill_probe "${CLIENT[@]}" "${COUNTERS[@]}" \
  --output "$PRIVATE/slots.json" || rc=$?
case "$rc" in 0) ;; 77) echo '跳过双注册，保留其他路径' ;; *) exit "$rc" ;; esac
```

正式双模式先要求 PAIRED_FUNCTIONAL_READY，按模式核对 256 B 选行、320 B 哨兵、B 初始独占，staged 物化 1024 B、纯 required 零 SDK 物化、零回退、无抽样 A 副本，前缀连续 24 token、私有 decode、attention 与释放通过。双注册另查 4 × 4 KiB 槽复用和一次注册注销。返回 77 先查缺失入口、导出、授权、来源和消费流，能在隔离环境补齐就修复、重跑。发现坏数据、超时未知完成、重复 CQE 或泄漏，立刻停相关会话、隔离租约与区间、对账排空；不能重发或复用不确定目标。允许其余安全路径独立推进。

## 五路径、独立选优与保留集

先做一次 A/A，使用全新的 KV 命名空间、相同算法开关和稳定 worker 状态。每个矩阵创建新目录，脚本按 check 后 r1/r2/r3 分别正序、逆序和轮换，每臂新进程。check 逐字节及 attention 校验，正式轮关闭参考计算。`compare` 会拒绝重复、缺轮、调度或轨迹不同、路径和租约计数不符。逻辑通过仍需物理证据。切换部署、worker、二进制、传输配置、硬件拓扑或环境必须重做相应准入和对照。

以下命令在同一 Bash 会话执行。默认使用真实 vLLM 线性 pinned。若原生库或匹配运行时无法加载，先在现场修复。仍受限则从 ARMS 暂去掉 pinned，独立运行 `--pinned-copy packed` 的代理并在报告保留原生缺口。不能以代理填补原生行。若 GPU 直写受限则去掉 required，列阻塞项。

```bash
ARMS=hbm,pinned,ds-local,staged
DS_ARMS=ds-local,staged
if [[ $ROUTES == both ]]; then
    ARMS=$ARMS,required
    DS_ARMS=$DS_ARMS,required
fi
function run_residency_trial() {
    local label=$1
    shift
    "${MATRIX[@]}" plan "$@" >"$PRIVATE/$label.preview"
    "${MATRIX[@]}" run "$@" "${CLIENT[@]}" "${PROOF[@]}" \
        --out "$PRIVATE/$label" >"$PRIVATE/$label.summary"
    "${MATRIX[@]}" compare --out "$PRIVATE/$label" >"$PRIVATE/$label.recheck"
    cmp "$PRIVATE/$label.summary" "$PRIVATE/$label.recheck"
}
run_residency_trial smoke --case smoke --arms "$ARMS" --rounds 1
run_residency_trial control --case origin --arms "$ARMS"
run_residency_trial control_aa --case origin --arms "$ARMS"
printf '%s\n' '{"seed":14731}' >"$PRIVATE/train.json"
printf '%s\n' '{"seed":86243}' >"$PRIVATE/holdout.json"
cat >"$PRIVATE/candidate.json" <<'JSON'
{
  "ds-local": {"io_workers":2,"env":{"HISPARSE_PACK_READS":1}},
  "staged": {"io_workers":2,"host_cache_bytes":262144,"host_cache_admission_hits":2,
             "host_cache_group_lookahead":false,
             "env":{"HISPARSE_PACK_READS":1,"HISPARSE_CACHE_BATCH":1}},
  "required": {"io_workers":2}
}
JSON
TRAIN=(--arms "$DS_ARMS" --case origin --workload "$PRIVATE/train.json")
run_residency_trial train_base "${TRAIN[@]}"
run_residency_trial train_probe "${TRAIN[@]}" --policies "$PRIVATE/candidate.json"
```

以上 candidate 是初始筛选，不代表最优。先用单臂 `--rounds 1` 快筛，按以下顺序做单因素消融，检查真实生效计数，定位后对通过项组合复验。矩阵会清除它管理的 HISPARSE 调参变量，**每个 DataSystem 臂把整数开关写入自己的 policies.env**。窗口、B 插件、profile 和原生库等仍用现场配置。控制组用当前默认值。复现旧实现需单独指定旧开关或另建等价工作区，不能称默认值为旧版。

| 范围 | 逐项试验 | 验证点 |
|---|---|---|
| CPU 与批读 | `HISPARSE_SMALL_PLAN`、`HISPARSE_CACHE_OBSERVE`、`HISPARSE_BATCH_ACQUIRE`、`HISPARSE_MAP_HOST` 各 0/1，单线程 BLAS 与原配置 | 小行占比、每个真实 miss CPU、lookup 时间、SDK GET 次数、映射命中和注册失败。映射与 pack 分开测 |
| staged 冷读和热读 | `HISPARSE_PACK_READS`、`HISPARSE_CACHE_BATCH` 分别 0/1，再组合 | read_pack_batches/pages/fences、read_pack_h2d_bytes、read_pack_cpu_ns、回退次数、host_cache_batch_pages/fences，拆出有效载荷与计划开销 |
| 三级缓存 | host_cache_bytes 取 0、热槽总字节 1/2/4/8 倍，增加 256 KiB 历史点。host_cache_admission_hits=1/2/3，reuse_window_bytes=0/容量/4 倍容量。group lookahead 与 next-layer 单独启用 | 仅 hits≥2 才启用 reuse window。用 `host_cache_group_lookahead` 布尔值与 `host_cache_hint` 取 none/next-layer。记录就绪命中、等待合并、晋升、无用预取、淘汰、A worker 已有副本和 B 净流量 |
| 双注册 | staged 且 host_cache_fill=copy/dualreg，fill_workers=1/2/4/8。1 先 serial，已证明独占时可用 exclusive，独立 CQ 才用 per_group。B 支持后试 owner_fill | 槽探针先过。比较 CPU 整页复制、SDK 校验、A RPC、B 取源/绑定/队列/传输/释放，实际注册页和 H2D。无实际填槽的单元不算 dualreg 实测 |
| 生命周期 | HISPARSE_PUBLISH_WORKERS=0/1/2/4，HISPARSE_CLOSE_BATCH_SIZE=1/64/256。再试 HISPARSE_ASYNC_WRITE_BYTES=0/一组整页/8388608、HISPARSE_ASYNC_CLOSE_DEPTH=0/1/2/4 | 异步写需 put_batch、发布线程数至少 1，写预算在单页和可用窗口内。比较 active=batch 和 active=2×batch，每个点有同步对照。记录实际重叠、前台等待、回收积压、窗口退回、峰值与最终零残留 |
| 多请求与直写 | io_workers=1/2/4/8；纯 required 可确认多组非阻塞绑定、导出独立、CQ 隔离或分发后，才设 HISPARSE_DIRECT_CONCURRENT=1 和 HISPARSE_DIRECT_DEPTH=2/4/8，对照深度 1 | 观察 read_direct_peak_depth、read_direct_reserve_ns、read_direct_queued_ns、拆分原因、信用和目的区间。单 credit、缺请求身份、重叠区间应安全串行。混合臂禁多对象直写开关 |
| 通知 | A 的 rh2d_multirail 设置 batch_control=true，grouped_post=false/true。B 的 open_registered_pool_endpoint 设置 post_chain=1/4/8/16/32、cq_batch=1/16/32/64、spin_polls=0/2/8，stats=OwnerQueueStats() | B089 bond 未证明支持链式提交时固定 1。按会话安全释放前后 snapshot 差值统计。软件提交次数不等于 doorbell。一个 WR 必有可核终态，零长度 CQE 不得凭空补字节 |
| 传输 | 总深度 2/8/16/32/64，单路、双路固定总深度，再扩总深度。调整 max_src_sge、max_wr_bytes、stripe_threshold_bytes 至设备实际允许值 | 阶段分开测。报告每路 WR/SGE/字节、空轮询、批次、唤醒、失衡、post 到 CQ 和 CQ 到可见。多路要有足够并发与在途字节，不允许只换端口名 |

把稳定候选在同训练负载下重新跑 **至少三轮**。以下为选优示例，继续追加每一个经过筛选的完整训练矩阵 `--matrix`。也可给每个臂分开选优后合并 policies。选优要求同一部署与传输配置，若改变 B 参数或拓扑，另做整套受控实验与基准，不能混入同一候选。混合 required 与纯直写分开选优。若所有候选退化，保留基准。若多个候选同处 A/A 噪声区间，选择更少线程、更少注册或更低内存的方案。

```bash
python -S -m onload_tests.residency_tune --arms "$DS_ARMS" \
    --matrix "$PRIVATE/train_base" --matrix "$PRIVATE/train_probe" \
    --save "$PRIVATE/frozen.json" >"$PRIVATE/selection.txt"
HOLD=(--case origin --workload "$PRIVATE/holdout.json" --arms "$ARMS")
run_residency_trial hold_base "${HOLD[@]}"
run_residency_trial hold_best "${HOLD[@]}" --policies "$PRIVATE/frozen.json"
run_residency_trial diag "${HOLD[@]}" --policies "$PRIVATE/frozen.json" --diagnostic --rounds 1
python -S -m onload_tests.residency_breakdown --out "$PRIVATE/diag" >"$PRIVATE/breakdown.txt"
for arm in ${ARMS//,/ }; do
    python -S -m onload_tests.replay_diagnose --result "$PRIVATE/diag/r1-$arm.json" \
        --trace "$PRIVATE/diag/r1-$arm.jsonl" --metric itl --limit 10 >"$PRIVATE/tails-$arm.txt"
done
```

默认筛选约束为每轮 ≥1000 个稳态批层和间隔，换入 p99、稳态 ITL p99、吞吐跨轮 CV 各 ≤5%，A 端 CPU ms/token 不增超 5%，吞吐不降超 3%，ITL p99 不增超 5%。这些是实验建议值，按现场 SLO 和 A/A 噪声预先记录，不能在看到结果后放宽。基准不稳先查热机、抢占、内存、水位、时钟，再以新目录跑 5 轮。复测优先看稳态 ITL、换入 p99、SLO 内请求/s 和 A+B CPU。某项明显退化或改善未超过噪声时不推广。冻结后不得在保留集继续挑冠军，若改代码或策略，重新划分训练与验证种子。

## 工作负载、容量与真实框架

- 每一点先 `plan` 核算资源，适配缓存至少容纳一个物理分片。正式比较同几何、相同 active/batch、相同 seed 和同一选择轨迹。固定线性 fp16 首轮为 512 行、16 行/页、2 头×32 维、4 层、32 请求×80 步、active=batch=4、16 热槽、top-8、热点 0.9，预热 8 步。稳态 2304 批层、2272 个 ITL。`--case split --pinned-copy packed` 对齐历史几何，旧 #39 为 2 KiB/分片，旧 copy/dualreg 含 miss 的 p99 为 61.21/85.81 ms，不能与新定义直接拼接。
- 修改 workload JSON 覆盖 linear/padded/plane-major/head-major/split-kv、fp16/bf16、heads×head_dim 1×144、2×32、8×128、页长 16/64/256、topk 4/8/16、hot_rows 至少容纳去重后的 topk。分别做 controlled 的 0/1/半数/全 miss、uniform、window、hotspot 0.5/0.9/0.99、repeats、locality_rows。批 1/2/4/8/16，active=批量和 2 倍批量。覆盖首步、连续 80/256 步及运行中途准入回收。按需分块执行，不盲跑笛卡尔积。先单因素，找拐点，再补布局×页长、热点×缓存、miss×并发、深度×payload 和写回×读竞争。每个组合都有准确的完成、跳过或失败记录。
- 用以下命令演示受控缺失与容量规划。`--case capacity` 默认 10 GiB/请求，active=4 时仅历史就需 40 GiB，严禁在 4090D 硬跑超额全 HBM；同一图上将不可行点留空并标注原因。改变 active/batch 的结果只进容量策略图。容量曲线另外增加 2.5/5/10 GiB，触及内存阈值前加密。先在预算内测 pinned 单请求串行、可行并发和本机 DS，同样请求数对比远端低并发及高并发。始终把 A worker 副本、进程缓存、已注册未释放的页、内存窗口、排队回收和非 KV 占用计入。B 单列可用池、峰值与限额。若现场只有 v1 进程限额，就写清覆盖范围，禁止据此声称整个 A 端只用了 32 GiB。

```bash
printf '%s\n' '{"pattern":"controlled","miss_count":1,"max_active":8,"batch_size":4,"seed":86243}' \
  >"$PRIVATE/miss1.json"
run_residency_trial miss1 --case origin --workload "$PRIVATE/miss1.json" \
  --arms "$ARMS" --policies "$PRIVATE/frozen.json"
"${MATRIX[@]}" plan --case capacity --arms "$DS_ARMS"
mkdir "$PRIVATE/capacity"
python -S -m onload_tests.capacity_sweep plan --out "$PRIVATE/capacity" \
  --host-limit-bytes 34359738368 --a-non-kv-reserve-bytes 5368709120 \
  --pool-budget-bytes 51539607552 --pool-window-bytes 67108864 \
  --context-rows 16384 --context-rows 32768 --context-rows 65536 \
  --active-high 2 --active-high 4 --requests 8 --steps 8 >"$PRIVATE/capacity/plan.json"
```

上例容量值须先与现场实际批准预算核对。能创建独立 cgroup v2 且有授权 scope runner 时按[容量方案](hisparse-capacity-field.md)执行 capacity_campaign。v1 只在已批准的隔离组执行等价试验，启动前纳入相关进程，核对 memory.stat、限额、failcnt、内存压力、回收、swap、OOM 事件。按组验明实际 CPU 集与 GPU 显存余量。旧 capacity 工具的 local-copy 是代理，另用本矩阵原生 pinned 与 ds-local 补齐。提前停止预计越界点，记录最小不可行容量、峰值及原因，不能拖垮运行机。

真实框架必须独立验证 `HISPARSE_WRITE_PIPELINE=0/1/2/4`，新进程生效。以下两个脚本路径以现场实际 checkout 为准，运行前确认 PYTHONPATH 与同一 SDK、共享包、CUDA 扩展一致。先跑 CPU，随后在支持的专用 GPU 上用真实 DataSystem 配置和现场依赖复验，检查实际设备与跳过项。不要将适配器替身、CPU 测试和真实 CUDA 组合混为一谈。

```bash
for depth in 0 1 2 4; do
    HISPARSE_WRITE_PIPELINE=$depth HISPARSE_TEST_DEVICE=cpu python -m pytest -q \
      "$VLLM_SRC/tests/v1/kv_connector/unit/test_hisparse_external_source.py"
    HISPARSE_WRITE_PIPELINE=$depth python -m pytest -q \
      "$SGLANG_SRC/test/manual/mem_cache/test_hisparse_datasystem_cpu.py"
done
```

真实 vLLM eager 单 rank MLA 的镜像要覆盖同一层多个私有块和共享 CoW；SGLang 检查同页多层、未满尾页、发布边界、前缀导入、同一步补缺。记录 D2H、基页回读、窗口等待、commit/query_commit、回执完整率、旧页释放、实际峰值深度与窗口回退。注入单项已知失败和不确定完成，旧引用不变、未知区间隔离、禁止误读。真实模型若能启动，依[流式客户端](hisparse-request-timing.md)测真实 TTFT、TPOT、ITL 与 SLO 内完成率。4090D 无法容纳时保留缺口。回放仅有固定历史、实际稀疏搬运和小型 attention，TTFT 是代理，没有完整 prefill、模型层计算或每步新增 KV，异步历史发布不能代表真实尾行写回。

## 分段、系统剖析和自主优化

每条可用路径保留无额外追踪的主测、相同配置的单独诊断轮与一轮 A/A。选择原点、最慢配置、wide-cold、active-eight 和一个容量临界点。采用相同任务的不同重复轮分别开探针，记录额外 CPU 与时延扰动、时钟来源、采样窗口和损失。分析 A 客户端、A worker、A 插件、B owner、B 插件以及专用 CQ 线程。先核实 PID/TID、build-id 与实载 DSO。只采授权进程，使用现场允许的 perf、BPF、SPE 和 ftrace，禁止调低系统安全设置。

1. 从 `residency_breakdown` 的最长 ITL、稳态最慢 1% 批层及相同 miss、batch 近邻入手。核对 run、请求序号、step、layer、线程、事件相对时间、累计计数前后差。拆出排队、准入、计划、版本查表、取源、绑定、post、CQ、可见、校验、pack、H2D、attention、写回、回收、其他请求和未覆盖残差。对比非尾部。异步 worker 时间会与墙钟交叠，共享计数跨层时需注明，不能将分段 p99 或累计线程时间相加。A/B 未校时不得相减。
2. perf stat 分小组采 cycles/instructions、task-clock、context-switches、cpu-migrations、page-faults、分支、cache、L1D/L2D/LLC 与 TLB。先 perf list 确认 Arm 实机事件及分母。按相同 PID/时间对照，报告 PMU running%、复用、IPC、CPU ms/token、每千次有效行和每 MiB 的开销。perf record/report/annotate 用匹配符号保留函数及指令偏移，分 user/kernel/线程。SPE 先确认 arm_spe 设备、权限和丢样，投影 load/store、延迟、cache level、refill、远端访问、TLB 及符号内偏移。SPE 样本占比与 PMU miss 率分别定性。
3. BPF 或 ftrace 独立实例过滤测试线程，关联 futex、clock_nanosleep、poll/epoll、send/recv、ioctl 的次数、等待时长和调用栈，分解 sched_switch 出队、sched_wakeup 到再次运行、CPU 迁移、off-CPU 等待、IRQ 干扰与重试。跟踪器输出不留地址和参数内容，区分睡眠与已唤醒未调度。禁止全机长时间无过滤采样。采不到就记录权限、替代观测和无法下的结论。strace 只能作计数诊断。
4. 允许临时二进制采样且有对应权限时，以下为单进程短窗例子，PID、窗口和符号改为现场已核实的值。按轮次单独执行，边跑边核实时段覆盖，不能把不同负载或时钟拼成同一事件。所有原件仅在生成端受控临时区处理，按现场销毁策略清理自己的中间物。

```bash
: "${PID:?}" "${SECONDS_WINDOW:?}" "${PROFILE_TAG:?使用唯一短别名}"
P="$PRIVATE/$PROFILE_TAG"
perf stat -p "$PID" -e task-clock,cycles,instructions,context-switches,cpu-migrations \
  -o "$P.stat" -- sleep "$SECONDS_WINDOW"
perf record -o "$P.cpu.data" -F 199 -e cycles -g -p "$PID" -- sleep "$SECONDS_WINDOW"
perf report --stdio -i "$P.cpu.data" --sort comm,dso,symbol >"$P.functions"
perf annotate --stdio -i "$P.cpu.data" --symbol "$SYMBOL" >"$P.instructions"
perf record -o "$P.spe.data" -e arm_spe// -p "$PID" -- sleep "$SECONDS_WINDOW"
perf report --stdio -i "$P.spe.data" >"$P.spe"
```

5. 结合数据确定一个最大可改善项及反证。主导项若为小分片控制，先减少控制往返、复用已授权连接、优化对象批长，再试多页在途。若主导项为缓存等待，比较立即命中、等待填入、晋升和无用预取后再改准入。若为唤醒或访存，按 CPU、NUMA 与 IRQ 分布调整测试线程，限制空轮询，优先去除共享写热点和重复触发。若为带宽，计算在途字节与实测带宽时延积，再提高并发。每次改变一项，写出预期变化的计数和风险，先复现、补测试、局部改动，重做校验、同点配对、相邻点与反向负载。未通过的改动只留现场负结果，不带入最优组合。不要以取消校验、延迟可见、隐式回退、超额内存或丢弃慢请求换分数。
6. 最终以场景图、流程图、时序图和分段表说明数据流。每种路径报告全部计时轮、样本数、p50/p95/p99、CV、吞吐、CPU、网络和内存。请求数少于 256 时不宣称请求级 p99 精确。报告绝对差和基准非零时的配对相对差。区分 onload 全批层、仅含 miss 批层、层总时延、稳定 ITL、轮转 ITL 与整轮墙钟。对比 HBM→pinned、pinned→ds-local、ds-local→staged/required、staged→required。用纯文本表、Mermaid 或文本折线保留横轴为总 KV、每请求 KV、有效 payload、miss、active、batch 的曲线数据。分出固定条件、各自最优和容量策略三组。每项判断要能查到原始分母或标为待验证。

## 在原机留存证据并结束

**A 最多 38 个文件，B 最多 12 个文件，两端合计不超过 50，清单也算。** 若只在 A 有输出，可在开始前重新分配为 50+0。每个文件最多 5000 行，每行不超过 16384 字节。只允许经本机复核的文本证据。每端只保留一套最终目录，不能把逐次实验目录当交付物。原始二进制等中间物限获准临时区，不得出现在输出中。

在 A 端用以下命令生成选择计划。每新增矩阵追加一个相对 PRIVATE 的 `--matrix`。涵盖基准、正式结果、消融正负例、边界、诊断和失败。未运行或失败的项保留原因。超过总体积先保全每项运行的摘要、校验、方法、失败点与证据索引，压缩重复成功样本。不能只留好看的几轮。完整参数点如太多，可把次要相同类型的测试汇总为逐点文本表，保留各自分母及原始摘要哈希。

```bash
python -S -m onload_tests.field_archive plan --plan "$PRIVATE/retain.json" --max-files 38 \
    --matrix smoke --matrix control --matrix control_aa --matrix train_base --matrix train_probe \
    --matrix hold_base --matrix hold_best --matrix diag --matrix miss1
```

按 [field-archive.md](field-archive.md) 充实 retain.json。B 端使用文中的 PROFILE_ONLY 计划，配额 12，指向 B 自己按授权采集的文本投影，不需要 A 原件。用受控的短别名和阶段顺序对齐，不复制文件。`revisions` 写确切提交。`reviewed` 必含复核通过的 method、commands、coverage、analysis，改过代码再含 patch。手写材料记录源文件摘要、行号或采集区间、工具与命令模板、采样频率、进程角色、时钟、丢失、筛选、负结果和恢复方式。`profiles` 按工具、角色、负载和事件族分开，给出总样本数、lost、原始摘要和排序依据，函数和指令热点保留相对偏移与权重。不放地址或指针。真实测试计数、原始投影、估计值和推断分开。

在各自机器生成最终文本并重算。工具对大样本保留按序系统抽样与高分尾部，带原始行号或序号、样本母数、保留量和哈希。分位数由完整记录计算，严禁直接用偏向尾部的子样本重新估计总体 p99。核对最慢 token 与对应层、通知和调用栈能否按相同 run 追溯。抽查至少一个正常点、一个尾部、一个回退或失败及一个新补丁。扫描不能替代人工脱敏。拒绝输出时修正受审输入并在新的私有目录重建，禁止放宽上限或绕过检查。

```bash
python -S -m onload_tests.field_archive build --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
python -S -m onload_tests.field_archive verify --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
```

在现场记录是否验证通过、各端文件数量与最大行数、四种场景五条路径各自能证明的能力、未覆盖范围、性能拐点、保留及撤销的优化和后续建议。确认两端配额之和符合限制。所有文件和结论仅在现场审阅，不执行任何对外传输。
