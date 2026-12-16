# R3 现场任务 · 测清持续 decode 的读取、写回与长尾

当前版本请先读 [R4 现场执行任务](residency-r4-field.md)。本页保留旧版复现和专项步骤，R4 的分支、运行约束与安全要求见新入口。

建议新开受控现场会话。复制下方分隔线之后的内容，或让能读取本仓的现场 agent 直接执行本页。与 R2 共用部署和数据准入步骤，实验目录和证据另建。

---

请在授权的双机测试环境独立完成 HiSparse R3 功能验证、性能归因、现场代码优化和独立复测。目标是在相同选择轨迹和内存预算下，分别提高持续 decode 性能和全生命周期吞吐。A 有 GPU，B 提供远端主存。先读 [R2 实测复核](residency-r2-evidence.md)、[R3 增量与失败语义](residency-r3-incremental.md)及 [R2 现场步骤](rh2d-residency-field.md)。85.9% 是旧回放的整轮历史私有写和退役，不能用来估计模型每步成本。R2 已测 HBM、框架 pinned、本机 DS、远端 staged。GPU 直写 required 当时缺端到端 provider 证据。

**数据只留现场。** 仅可按授权 clone、pull。禁止 push、外发、上传、建 PR 或搬运文件，不能把原始内容发到外部会话，不改变生产服务和全局内核设置。仅对专用实例采样。临时工作区按现场规定控制和清理。最终 A+B 合计最多 50 个 UTF-8 文本文件，建议 A 38、B 12，每个最多 5,000 行，清单、验证回执、方法、失败、补丁和摘要都计入。禁止二进制、图片、压缩包、perf.data、原始 trace、base64、超长行变通。去掉地址、主机标识、用户、绝对路径、密钥、配置原文、真实请求、可重放载荷及敏感符号。只在现场向操作者交代结论与本机审阅入口。

## 1　版本和下限

在隔离工作区更新 bty。onload_tests、vllm、sglang 都用 `codex/rh2d-multirail`，框架分别至少包含 `c24b3466bc` 和 `73e935f35b`。DataSystem 对应现场 UB B089 用 `codex/rh2d-multirail-b089`，至少包含 `6f505f9cd`。主线 `codex/rh2d-multirail-mainline` 的 `142b635fe` 另组复验。记录实际 HEAD、构建摘要、已安装 SDK、原生库与插件摘要。不要重复套 R2 兼容补丁。两端沿用匹配的稳定栈。读写改动可以先更新相同基线的 Python SDK。测 B089 通知模式才需要新编译并加载带环境变量支持的客户端，不能用 Python 覆盖证明事件生效。

按 R2 现场步骤中“目标、版本和准备”和“首先证明数据路径”执行，完成独立命名空间、PRIVATE、CLIENT、PROOF、MATRIX、ROUTES 的准备，复核 worker 归属、写读、前缀、哨兵、释放，先验证单路和多路直写。required 需 GPU 目的区导出、注册、授权、B 实际写、完成与消费流可见、零 staged 回退、物理字节证据。只验证 CPU 槽双注册不能过关。无法支持的项明示阻塞并继续其他路径。数据错误、超时未知完成或泄漏时停相关路径，保留租约及目的区间，核实排空后才能重新使用。

以下命令在 A 端同一 Bash 会话、onload_tests 根目录执行。保留 R2 的 CLIENT 和 PROOF 数组。以下默认先做四臂，原生 pinned 依赖缺失时先修复，不能拿 packed 冒充框架内核。

```bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${CLIENT[0]:?}" "${PROOF[0]:?}" "${MATRIX[0]:?}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
unset DATASYSTEM_CLIENT_URMA_EVENT_MODE
python -c 'from yr.datasystem.hisparse import HiSparseStore as S; assert hasattr(S,"acquire_scoped_reads") and hasattr(S,"shares_read_session")'
python -m unittest onload_tests.test_private_tail onload_tests.test_scoped_reads \
  onload_tests.test_growing_replay onload_tests.test_decode_windows onload_tests.test_replay_index
ARMS=hbm,pinned,ds-local,staged
DS=ds-local,staged
function run_incremental_trial() {
    local label=$1
    shift
    "${MATRIX[@]}" plan "$@" >"$PRIVATE/$label.preview"
    "${MATRIX[@]}" run "$@" "${CLIENT[@]}" "${PROOF[@]}" --out "$PRIVATE/$label" >"$PRIVATE/$label.summary"
    "${MATRIX[@]}" compare --out "$PRIVATE/$label" >"$PRIVATE/$label.recheck"
    cmp "$PRIVATE/$label.summary" "$PRIVATE/$label.recheck"
}
cat >"$PRIVATE/append.json" <<'JSON'
{"decode_writeback":true,"context_rows":16,"page_rows":4,"topk":4,"hot_rows":4,"pattern":"window","locality_rows":4,"requests":4,"steps":8,"layers":2,"cache_warmup_steps":1}
JSON
cat >"$PRIVATE/tail.json" <<'JSON'
{"ds-local":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608}},"staged":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608}},"required":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608}}}
JSON
cat >"$PRIVATE/batch.json" <<'JSON'
{"ds-local":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608,"HISPARSE_WRITE_PIPELINE":2,"HISPARSE_SCOPED_READS":1}},"staged":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608,"HISPARSE_WRITE_PIPELINE":2,"HISPARSE_SCOPED_READS":1}}}
JSON
SMOKE=(--case smoke --arms "$ARMS" --rounds 1 --workload "$PRIVATE/append.json")
run_incremental_trial static_control --case smoke --arms "$ARMS" --rounds 1
run_incremental_trial every_row "${SMOKE[@]}"
run_incremental_trial seal "${SMOKE[@]}" --policies "$PRIVATE/tail.json"
run_incremental_trial grouped "${SMOKE[@]}" --policies "$PRIVATE/batch.json"
if [[ ${ROUTES:-staged} == both ]]; then
    run_incremental_trial direct_static --case smoke --arms "$ARMS,required" --rounds 1
    run_incremental_trial direct_growth --case smoke --arms "$ARMS,required" --rounds 1 \
        --workload "$PRIVATE/append.json" --policies "$PRIVATE/tail.json"
fi
```

每次从 check 开始。确认全部写入的 `verified_decode_rows` 和 `verified_attention_outputs` 都等于 requests × steps × layers，计时轮为零。核对末行、无效行、分叉后旧版本、满页、结束尾页、回执丢失、取消及窗口归零。上述线性增量例每组新增 64 行、16,384 B。逐行提交 64 次，尾页命中策略下应为 16 次，最终未封存为 0。窗口选择会读上一行。再测 10 步、prompt=17、极小预算、durable、128 行位图，未封存字节与回收显式列出。required 增量只测对齐、非 durable、预算足够的情形，已封存页走直写，私有尾页本地读取。与纯直写分表。

## 2　控制选择轨迹，分开优化

1. 复做 R2 原点的静态四臂与已冻结 staged 组合，重复 A/A。用 controlled、miss_count=0、同种子对照静态与增长并核对 trace_id 和 batch_schedule_id。再用单请求回放 CLI 的 recorded 模式输入同一份只访问历史的可公开合成行号，横向隔离写回成本。window、hotspot、controlled 非零缺失在增长模式下可访问新行，**同种子不保证同轨迹**，不同轨迹只能分组报告。
2. 每个增量组只改一项。依次测逐行确认、仅尾页、仅写深度 1/2/4、尾页加写深度。观察普通批层和包含封页的批层，写满页占比、回读、payload、commit、线程等待、前台替换及回收分开。测试每页 4/16/64 行，非整页结束不得与完全封存的策略混选。需要逐行持久化的工作负载单独给结果。
3. staged 无缓存并固定 io_workers=1 时测试 scoped 0/1，再加 pack。核对 read_scoped_batches/pages/window_splits 和 GET 次数、键数、字节。另测 io_workers=1/2/4 与 cache=0/256 KiB/热槽总量 1、2、4 倍，copy 和双注册、一次与二次准入、下一层提示、pack、缓存批量搬运分别测。区分进程命中、A worker 副本、B 真实流量。不能把每次逻辑缺页等同于网络搬运。
4. 对生命周期以发布线程 1/2/4、关闭批量 1/64/256、新进程内 ASYNC_WRITE_BYTES=0/一页/可用窗口内预算、ASYNC_CLOSE_DEPTH=0/1/2 做对照。完整变量加 HISPARSE_，写在各 DS policy.env。比较 active=batch 与 active=2×batch。查 history_window_bypasses、前台等待、实际交叠、线程 CPU、待退役峰值与排空时间。同步历史才按计数拆分增量与历史的 SDK 元数据，异步同时跑时先报 SDK 合计，再做关闭异步的配对诊断。
5. 增量之外，按 R2 的“工作负载、容量与真实框架”对照布局、头数、头维度、字节、miss_count、热点、并发、内存压力和小 batch 排队。框架 pinned 原生只认对齐线性行，其他布局用标明的代理。单请求 10 GiB 级要先按 plan 预估历史、热槽、预制输入、双注册、尾页和安全余量，不够的臂标容量不足。比较固定到达序列下的完成率、SLO、排队和吞吐。模型 TTFT/TPOT 只有真实框架和模型运行后才能出具。

下列候选用于启动训练。小规模快筛后换成有证据的策略。训练组和保留组分别用不同种子。64 请求 × 80 步、预热 8、active=batch=4，若始终满批可得 1,136 个不重复的稳态间隔。先量单轮成本，预算不足保留探索结论。重复不稳定时用新目录重跑 5 轮并核查干扰。校验、诊断、单轮都不能参与选优。

```bash
printf '%s\n' '{"requests":64,"seed":42601,"decode_writeback":true}' >"$PRIVATE/train.json"
printf '%s\n' '{"requests":64,"seed":93143,"decode_writeback":true}' >"$PRIVATE/hold.json"
cat >"$PRIVATE/candidate.json" <<'JSON'
{
 "ds-local":{"env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608,"HISPARSE_SCOPED_READS":1}},
 "staged":{"io_workers":2,"host_cache_bytes":262144,"host_cache_admission_hits":2,"host_cache_group_lookahead":false,
           "env":{"HISPARSE_PRIVATE_TAIL_BYTES":8388608,"HISPARSE_PACK_READS":1,"HISPARSE_CACHE_BATCH":1,"HISPARSE_WRITE_PIPELINE":2}}
}
JSON
TRAIN=(--case origin --arms "$DS" --workload "$PRIVATE/train.json" --rounds 3)
run_incremental_trial train0 "${TRAIN[@]}"
run_incremental_trial train1 "${TRAIN[@]}" --policies "$PRIVATE/tail.json"
run_incremental_trial train2 "${TRAIN[@]}" --policies "$PRIVATE/candidate.json"
HOLD=(--case origin --arms "$ARMS" --workload "$PRIVATE/hold.json")
run_incremental_trial hold0 "${HOLD[@]}"
for goal in decode lifecycle; do
    if python -S -m onload_tests.residency_tune --goal "$goal" --arms "$DS" \
        --matrix "$PRIVATE/train0" --matrix "$PRIVATE/train1" --matrix "$PRIVATE/train2" \
        --save "$PRIVATE/$goal.json" >"$PRIVATE/$goal.selection"; then
        run_incremental_trial "hold_$goal" "${HOLD[@]}" --policies "$PRIVATE/$goal.json"
    else
        printf '未通过选优条件，定位方差或证据缺口 %s\n' "$goal"
    fi
done
```

选优按每臂独立进行。decode 优先稳态 ITL p99，其次稳态批吞吐和 CPU，lifecycle 优先整轮吞吐。默认 A 进程 CPU 不增超 5%、吞吐不降超 3%、ITL p99 不增超 5%、规定指标跨轮 CV 不超 5%。另核对 A+B 总 CPU、p50/p95/p99/max 与峰值内存。未超过 A/A 波动不宣称改善。门槛不通过先调查，不能事后调宽。保留集不参与选优。若 required 已通过，按相同训练与保留种子另起同构组，固定已验证尾页参数，分别测试纯直写、尾页和热缓存混合、单口与双口，禁 fallback。

## 3　长尾、CPU 和现场迭代

对 270 ms 周期慢层先做不采样对照。以下探针没有 DataSystem 流量，hot 与 hbm 分别对比逐次建索引、pinned 批传、设备驻留索引、预选好 KV；再加 `--gap-us 8000`。用批大小 1、4、8 重做，CUDA Events 只用于诊断。全矩阵的两个回放变量必须对所有臂一起设置，分别以 `HISPARSE_REPLAY_BATCH_INDEX=0/1` 和 `HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0/8388608` 做正交对照。每组有自己的基准、证据和冻结策略，不把不同环境混合选优。检查索引 H2D 调用、计划缓冲、attention_index/compute_submit/wait，单请求和大批量都不能漏。

```bash
for layout in hot hbm; do
    for source in host pinned device selected; do
        python -m onload_tests.attention_probe --source "$source" --layout "$layout" --seconds 8
        python -m onload_tests.attention_probe --source "$source" --layout "$layout" --seconds 8 --events
    done
done >"$PRIVATE/attention-probe.jsonl"
DIAG_POLICY="$PRIVATE/decode.json"
if [[ ! -s $DIAG_POLICY ]]; then DIAG_POLICY="$PRIVATE/tail.json"; fi
run_incremental_trial diag "${HOLD[@]}" --policies "$DIAG_POLICY" --diagnostic --rounds 1
python -S -m onload_tests.residency_breakdown --out "$PRIVATE/diag" >"$PRIVATE/breakdown.txt"
for arm in ${ARMS//,/ }; do
    python -S -m onload_tests.replay_diagnose --result "$PRIVATE/diag/r1-$arm.json" \
        --trace "$PRIVATE/diag/r1-$arm.jsonl" --metric itl --limit 10 >"$PRIVATE/tails-$arm.txt"
done
```

按 R2 “分段、系统剖析和自主优化”在相同负载的独立轮采 perf stat、按线程的函数和指令热点、SPE、调度与系统调用、BPF/ftrace。保留各事件的分母、采样损失、有效时间、CPU 秒与墙钟，标记测量自身开销。区分主线程、提交、完成、worker、后台写删。关联 GPU 时钟与负载、IRQ、限频、抢占、唤醒到就绪、runqueue、off-CPU、L1D/LLC/TLB 与 NUMA。固定总深度比较 CQ 批取和 WR 链，再改并发。B089 事件模式需确保 JFCE 可用，加入空闲后突发、异常和停机排空。核对 posted/completed WR 和字节、SGE、CQ 批次、超时持有与 GPU 可见性。软件提交数不能代替硬件 doorbell。

对每个真实瓶颈做至少一个能证伪的实验，再改现场隔离工作区，新增正确性测试，保留一次只改一项的基准和回滚方法。优先消除不必要的工作，再尝试并发。严禁省略摘要、租约、owner 校验、共享页整页可见性、读写依赖或把失败静默降级。把每个实验标为通过、退化、无显著变化、受阻之一。给出完整的准入、稳态、退役和容量结果，不得只汇报最佳点。

## 4　现场证据

沿用 [本机归档规则](field-archive.md)。先为实际存在的目录生成清单，按可用性补充单因素、保留组和直写组。按规则填写 revisions、脱敏系统采样、审阅文本及补丁，再 build。以下命令的两个阶段之间需完成本机人工审阅。受限场地先遵从其更严格要求。

```bash
KEEP=()
for label in static_control every_row seal grouped direct_static direct_growth train0 train1 train2 hold0 hold_decode hold_lifecycle diag; do
    if [[ -f $PRIVATE/$label/plan.json ]]; then KEEP+=(--matrix "$label"); fi
done
python -S -m onload_tests.field_archive plan --plan "$PRIVATE/retain.json" --max-files 38 "${KEEP[@]}"
```

```bash
python -S -m onload_tests.field_archive build --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
python -S -m onload_tests.field_archive verify --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
```

全取样本才能用 `python -S -m onload_tests.residency_audit "$PRIVATE" --detail` 精确复算。若超出行数采用有记录的抽样，保留源摘要、行号、总样本、分层覆盖、极值、随机种子和全量聚合，明确不能从抽样精确还原 p99。复核 A+B 最终总量，报告缺口。不要从现场导出任何文件或文本。
