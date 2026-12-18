# R5 现场 agent 完整任务 · 元数据、精准读取、分块成本和双模式性能

> 本页保留 R5 基线。R6 已加入可选的 worker 位置提示。当前版本见 [R6 实测与限制](residency-r6-design.md)，现场执行请按 [R6 任务](residency-r6-field.md) 选择版本和探针。

可将本页从头到尾交给现场 agent。优先继续有 R4 站点插件和运维上下文的会话，另建干净工作树。新会话也可从本页独立开始。以本轮提交和实机检查为准，禁止沿用旧任务中的版本和排名。

## 任务和边界

你负责两台已获准使用的测试机。A 带 GPU，B 提供远端 DRAM。目标是在单请求历史 KV 达 10 GiB 且并发受 A 主存限制时，保持正确性、降低持续 decode 的 p99 和 CPU，用相同负载量化吞吐与容量收益。独立完成部署核验、代码接入、测试、性能剖析、单项修改、故障验证、反证、配对复测、回滚负结果、保留集和脱敏归档。遇一条路径受阻，写明阻碍并继续其他可独立执行的工作。

**只允许在现场操作和留存。** 允许从批准的仓库只读拉取。禁止外传任何文件、日志、补丁、原始数据、命令输出或密钥，禁止 push、PR、上传、粘贴原始日志和远端遥测。最终 A/B 合计最多 50 个 UTF-8 文本文件，单文件不超过 5,000 行，单行不超过 16 KiB。禁止二进制及其文本编码。采集临时区与留档区分开，敏感参数放入权限受控的本地配置，不开 shell xtrace。对话只给获准的脱敏结论、覆盖、数值、风险和现场留存索引。

先读[元数据实测](residency-r5-metadata.md)、[设计与接口](residency-r5-sparse-design.md)、[R4 复核和批量回调](residency-r4-review-and-r5.md)、[会话授权](r5-owner-metadata.md)。环境按[UB 与 RH2D 重建](rh2d-environment.md)、[B089 构建部署](datasystem-b089.md)、[证据清单](rh2d-residency-field.md#目标版本和准备)执行。旧文中版本由本页覆盖。

### 安全与版本准入

- R4 发生过 `nv_dma_buf_unmap_pfns` 崩溃。独占设备、唯一服务实例、映射代次、CQ 排空和退出次序都要核对。须确认平台修复或平台批准的隔离方案后再压测 GPU 直写。禁止自行换内核、驱动、修改平台隔离或强制卸载仍在用的映射。发现旧手册凭据暴露应通知现场负责人轮换，禁止复述或复制。无安全准入时先做 CPU、主存、普通 staged 和允许的 GPU 对照。
- 现场从 bitianyuan123 的同名仓库建新工作树并核验提交。共享仓使用包含本页的发布提交，下面是最小代码版本。核对 `git rev-parse HEAD`、工作树差异和二进制实际加载路径。保护已有站点修改，单列 R4 站点兼容补丁与本轮性能补丁。

| 仓库 | 分支 | 代码提交 |
|---|---|---|
| onload_tests | codex/rh2d-multirail | `5f597e2f594308c6b619723fef476d534f55b57a`，本页在随后的文档提交 |
| yuanrong-datasystem | codex/rh2d-multirail-b089 | `68186989748b005f3b85c3a610cf3fc130f331de` |
| vllm | codex/rh2d-multirail | `baa782ca6cd9fa23e07b1cf8ee120ea622c62a2a` |
| sglang | codex/rh2d-multirail | `381a7c1405e0832916fd4ac6c0cdde321259204a` |
| yuanrong-datasystem 较新开发线 | codex/rh2d-multirail-mainline | `c0380bba4d7939cccb9a70ccc5305c42f147ce04`，另有适配环境时干净构建复验 |

- 保持 B089、openEuler、UB、CUDA 与 GPU 模块现有配套。两端同版完整重建 worker、master、client DSO、pybind、SDK，重建共享 CUDA 库与站点插件，确认 `KVClient.read_intervals`、`supports_read_intervals()`、`SetImmutableBatch`、`hisparse_copy_device` 等实际能力。主线验证启用本机 worker 读路由，与 B089 隔离。新建测试租户或命名空间，全链路升级后才写带块表的 data2，独立验证新读旧对象。勿向生产、共享或旧读者仍在消费的空间写入。
- A 的配置使用 local=A、owner=B、独立命名空间、durable=false。目录 ID 从现场目录取，窗口至少能容纳 64 × 4096 B 及实际最大对象和在途批次。真实平台的 worker 摘要、共同参数、驱动、CUDA、UB、插件构建、拓扑、放置与观测版本填入部署清单。同轮使用同一受控证据密钥。配置、地址、凭据和密钥文件不归档。

## 第一阶段　隔离验证准入、目录和数据

在 onload_tests 根目录激活配套 Python 环境。以下 Bash 变量从现场获准的本地配置取得。PRIVATE 是全新私有临时工作目录。命令失败不要带病继续依赖它的任务，分析后用新目录重试。返回 77 标记受阻或观测不足。

~~~bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
mkdir -p -m 700 "$PRIVATE"
client=(--config "$A_CONFIG" --consumer-id "$A_ID" --owner-id "$B_ID")
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export HISPARSE_REPLAY_FENCE_LAYERS=1 HISPARSE_REPLAY_OBSERVE_EVERY=0
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_READ_TRACK_PAGES
unset HISPARSE_LIVE_MANIFEST_BYTES HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_READ_POLICY
python -m unittest -q onload_tests.test_manifest_probe onload_tests.test_worker_metadata_probe \
  onload_tests.test_sparse_reads onload_tests.test_sparse_probe onload_tests.test_owner_metadata \
  onload_tests.test_owner_gather onload_tests.test_residency_matched onload_tests.test_sparse_compare
python -m onload_tests.sparse_layouts >"$PRIVATE/layouts.jsonl"
python -m onload_tests.sparse_layouts --bps 100 --cost 4096 >"$PRIVATE/layouts-budget.jsonl"
python -m onload_tests.provider_preflight --config "$A_CONFIG" --mode staged
python -m onload_tests.residency_smoke "${client[@]}"
for chunk in 576 4096; do
  python -m onload_tests.sparse_probe "${client[@]}" --chunk-bytes "$chunk" --output "$PRIVATE/read-$chunk.json"
done
for scope in serial overlap; do
  flags=()
  if [[ $scope == overlap ]]; then flags=(--overlap); fi
  for budget in 0 65536; do
    HISPARSE_SPARSE_CHUNK_BYTES=576 HISPARSE_READ_POLICY=2 python -m onload_tests.manifest_probe \
      "${client[@]}" --pages 4 --roles 2 --requests 4 --steps 6 "${flags[@]}" \
      --live-manifest-bytes "$budget" --output "$PRIVATE/prefix-$scope-$budget.json"
  done
done
python -m onload_tests.worker_metadata_probe run "${client[@]}" --chunk-bytes 576 --output "$PRIVATE/meta-run.json"
RUN_ID=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$PRIVATE/meta-run.json")
~~~

- 逐字节、哨兵、非对齐、相同 key 多段、坏摘要、旧版本、时限、超窗、租约和故障测试必须通过。区间后 A 完整副本数为 0，整页后为 2。若提前出现副本，调查 master 顺带返回、SHM 状态、版本和回源。SDK 物化量、worker 预留量、实际 URMA 字节单列。
- 清单探针每组核验 192 行，输出摘要相同。预期仅重叠且预算充足时 GET 清单键从 16 降至 4，仍有 16 次复查共 48 键，decode 清单解析为 0，释放后重取 4 键。另用两个框架配套 CPU 测试和真实准入流验证连续前缀、同页不同读者、缺中间页、错误租户、版本冲突、释放后重连、分叉和取消。用 0、部分容量和全工作集三档记录 GET、存续复核、准入 p99、RSS 和实际复用距离。私有回放不能替代共享前缀实验。
- 只在短探针时开启所需日志并等刷新。A_ACCESS 为本机 worker 的 access 日志，A_INFO、B_INFO 为对应 INFO 文件。按版本核对 QueryMeta 与 pull 的日志级别，必要时短时启用 VLOG 1 或对应 perf trace。轮转日志按原参数重复传入。仅在批准的现场控制通道共享非敏感 RUN_ID，日志始终留在所属机器。

~~~bash
# A
python -m onload_tests.worker_metadata_probe scan --run-id "$RUN_ID" \
  --a-access "$A_ACCESS" --a-info "$A_INFO" --output "$PRIVATE/meta-a.json"
# B，在 B 的本地工作目录独立执行
python -m onload_tests.worker_metadata_probe scan --run-id "$RUN_ID" \
  --b-info "$B_INFO" --output "$PRIVATE/meta-b.json"
~~~

核对两端冷读 trace 摘要相同、两次校准命中、16 次业务 Get、实际阶段事件、A 副本变化。检查 consumer_access_complete、query_controls_complete、remote_get_controls_complete、owner_controls_complete。缺事件、级别不足、丢日志、trace 不一致均不报告零。B089 回环基准五组 QueryMeta 为 5、3、1、0、0，换拓扑后允许有可解释的差异。增加 A 有副本、已淘汰、master 和 owner 分离等可用对照。对齐 QueryMeta 服务时间、等待、批宽、实际网络事件与字节，区分连接重建、权限检查、目录查找和取数据。

## 第二阶段　按级恢复 required

先写单口、双口主存，再做已批准的单口、双口 GPU 小块和大块写，最后接稀疏 onload。每次改变端口、目标内存、插件或模式都重新验收。固定总深度对比后再扫描并发。用物理端口计数器差分检验两路负载，bond 逻辑计数不能证明双物理口。核对乱序、部分提交、单路故障、重复完成、丢回执、CQ 超时、目标区间冲突、流可见性和设备退出顺序。不可安全注入时用 mock 并标明范围。已提交且状态不明时停止消费、保留映射和读保护、隔离会话，禁止自动回退、重放或强行释放。

1. 执行 `python -m onload_tests.provider_preflight --config "$A_CONFIG" --mode required`，再做真实已知字节端到端校验。只有插件入口存在不足以说明能直写。先用 `rh2d_multirail.device_gather_limit=0` 建立旧单对象整页源对照。
2. 在现场插件实现[三个回调](residency-r4-review-and-r5.md#现场插件还需实现的契约)。A 导出器 `export_device_batch`、A 到 B 已认证 `gather_device_batch(request)`、B 的 `claim` 与 `OwnerGatherService`。B 的 resolver 必须从可信作用域返回实际 store 和含完整块表的 ObjectRef。支持紧凑拼接缓冲和原生子视图的注册、持有及排空。禁止凭 A 发来的 key 授权。A 和 B 两端用当前代码，收发校验策略签名。未完成时仅报告旧 required 对照，不能宣称精准 RH2D 已验收。
3. 配置 `device_gather_limit` 为 1、4、8，最多 64，`HISPARSE_DIRECT_DEPTH=1`。先关闭 B 的 source_cache_bytes。通过授权、批次、每路提交/完成和字节对账后，选择稳定批宽并冻结。B 仍逐源绑定和排空。全部传输到 GPU 的选中字节应保持一致，精准读取主要改变 B 物化、校验、拼接和控制成本。
4. 单独使用[本地授权表集成片段](r5-owner-metadata.md)接入 B 请求生命周期。验证 install、append、discard、revoke、close 和本地 is_live，授权 claim 携带可信 owner_scopes。并发测跨会话、同名旧代、缓存命中后撤销、权限拒绝和超时。A 的 `HISPARSE_REQUIRE_OWNER_METADATA=1` 只用作验收开关。该组必须 hits=keys、calls=0。原 resolver 对照要求 hits+calls=keys=device_gather_objects。若仅能提供远端授权，保留原 resolver，单列缺口。

## 第三阶段　同负载对照和成本校准

每次独立进程、空测试空间、固定证据密钥与部署身份。清理上一组须先排空并确认仅涉及测试对象。明确冷启、预热、稳态、卸载边界。不要关闭某一路的 decode 写回。先运行无索引整页，再用相同索引分别测整页、优先区间和自动选择。每种切换前在 B **独立** 以相同的读策略创建新服务或新会话。A 的 runner 只设置 A 子进程，无法设置 B。B 用 `ReadPolicy.from_env()` 或等价的显式参数，冻结同一套阈值并检查回执。基线配置无 host_cache，实际生效策略和权限模式另记。

~~~bash
: "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
common=("${client[@]}" --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
for code in 0 1 2; do
  printf '{"env":{"HISPARSE_SPARSE_CHUNK_BYTES":256,"HISPARSE_CHUNK_INDEX_MAX_BPS":0,"HISPARSE_READ_POLICY":%d,"HISPARSE_READ_MAX_RANGES":8,"HISPARSE_READ_MAX_PERCENT":65,"HISPARSE_READ_RANGE_COST_BYTES":0,"HISPARSE_READ_FIXED_COST_BYTES":0,"HISPARSE_READ_MERGE_GAP_BYTES":0}}\n' "$code" >"$PRIVATE/p$code.json"
done
printf '%s\n' '{"env":{"HISPARSE_SPARSE_CHUNK_BYTES":0,"HISPARSE_READ_POLICY":0}}' >"$PRIVATE/plain.json"
printf '%s\n' '{"seed":42601}' >"$PRIVATE/train.json"
printf '%s\n' '{"seed":93143}' >"$PRIVATE/hold.json"
printf '%s\n' '{"requests":1,"max_active":1,"batch_size":1,"seed":42601}' >"$PRIVATE/cap-one.json"

run_matched_r5() {
  local label=$1 policy=$2
  shift 2
  python -S -m onload_tests.residency_matched plan --shared-policy "$policy" "$@" >"$PRIVATE/$label.plan"
  python -m onload_tests.residency_matched run "${common[@]}" --shared-policy "$policy" "$@" \
    --out "$PRIVATE/$label" >"$PRIVATE/$label.summary"
  python -S -m onload_tests.residency_matched compare --out "$PRIVATE/$label" >"$PRIVATE/$label.recheck"
}
python -S -m onload_tests.residency_matched plan --case smoke --shared-policy "$PRIVATE/p2.json"
python -S -m onload_tests.residency_matched plan --case capacity --workload "$PRIVATE/cap-one.json"
~~~

以下示范按块逐条执行，每次先按注释在 B 确认策略。smoke 先跑通三种策略，再投入长测。实际正式对照交错顺序，另做一次反序复测。不同组使用新标签和输出路径。

~~~bash
# B page
run_matched_r5 smoke0 "$PRIVATE/p0.json" --case smoke --rounds 1
# B sparse
run_matched_r5 smoke1 "$PRIVATE/p1.json" --case smoke --rounds 1
# B auto
run_matched_r5 smoke2 "$PRIVATE/p2.json" --case smoke --rounds 1
# B page
train=(--case origin --workload "$PRIVATE/train.json" --rounds 3)
run_matched_r5 plain "$PRIVATE/plain.json" "${train[@]}"
run_matched_r5 idx0 "$PRIVATE/p0.json" "${train[@]}"
# B sparse
run_matched_r5 idx1 "$PRIVATE/p1.json" "${train[@]}"
# B auto
run_matched_r5 idx2 "$PRIVATE/p2.json" "${train[@]}"
python -S -m onload_tests.sparse_compare --page "$PRIVATE/idx0" --sparse "$PRIVATE/idx1" \
  --auto "$PRIVATE/idx2" >"$PRIVATE/policies.summary"
run_matched_r5 five-auto "$PRIVATE/p2.json" "${train[@]}" --five
~~~

- origin 默认为 64 个总请求、最多 4 活跃、batch 4、4 层、80 步。五路为全量 HBM、框架原生 pinned、本机 DS、远端 staged、远端 required。核对 vLLM 的原生 pinned 内核，限对齐 linear。其他布局用双路主对照，packed 或 spans 代理单列。五路必须使用相同选行、增量写回、调度、数据类型和 shape，DS 使用同尾页预算、封页协议、提交数及结束未封存量。HBM 路径没有换入，照常记录索引与 attention。
- `plain ↔ idx0` 隔离索引构建、intent、receipt 和准入成本。`sparse_compare` 仅接收有索引的三组。留意分块退化整读、稳态零区间、权限或策略不一致、诊断采集、真实 batch 或 ITL 样本不足时的拒绝及 EXPLORATORY_ONLY。总物化、有效行、跨机字节、worker SHM、H2D 字节、B 侧复制分开，计算各自放大率。不要用相减的 p99 解释某个阶段。
- 若 required 被阻，独立运行下列 staged 示例，保留相同历史和增量写回协议。也对无索引、page、sparse 各跑一组。只有一条路径时禁止给双模式排名。显式标记 copy、dualreg 与本机 DS，不把 TCP、普通 CUDA 拷贝或回退归为 URMA 直通。

~~~bash
printf '%s\n' '{"decode_writeback":true,"seed":42601}' >"$PRIVATE/staged-work.json"
printf '%s\n' '{"staged":{"env":{"HISPARSE_SPARSE_CHUNK_BYTES":256,"HISPARSE_READ_POLICY":2,"HISPARSE_PRIVATE_TAIL_BYTES":65536}}}' >"$PRIVATE/staged-only.json"
python -m onload_tests.residency_matrix run "${common[@]}" --case smoke --arms staged --rounds 1 \
  --workload "$PRIVATE/staged-work.json" --policies "$PRIVATE/staged-only.json" --out "$PRIVATE/only-staged"
python -S -m onload_tests.residency_matrix compare --out "$PRIVATE/only-staged"
~~~

### 对照策略与参数扫描

优先验证主效应，再组合有证据的改动，避免无界笛卡尔积。以下策略组需要 `--group strategy`。这时运行和 compare 都要显式指定该组。以自动策略、A 无应用热缓存、B 已启用相同 auto 为例。

~~~bash
printf '%s\n' '{"staged":{"env":{"HISPARSE_READ_PROMOTE_RANGES":2,"HISPARSE_READ_PROMOTE_BUDGET_BYTES":1048576,"HISPARSE_READ_TRACK_PAGES":4096}}}' >"$PRIVATE/promote.json"
strategy=(--case origin --group strategy --workload "$PRIVATE/train.json" --rounds 3 \
  --shared-policy "$PRIVATE/p2.json" --policies "$PRIVATE/promote.json")
python -S -m onload_tests.residency_matched plan "${strategy[@]}" >"$PRIVATE/promotion.plan"
python -m onload_tests.residency_matched run "${common[@]}" "${strategy[@]}" --out "$PRIVATE/promotion"
python -S -m onload_tests.residency_matched compare --group strategy --out "$PRIVATE/promotion"
~~~

| 对照 | 方法和判据 |
|---|---|
| A 的重复定位 | 对比同一 staged 未提升、阈值 2/4/8，固定累计主动整读上限并量化 worker SHM、驱逐、QueryMeta、pull。核对 read_sparse_promoted_pages/bytes、A 完整副本和后续区间命中。不要与应用热缓存同时打开。重复查询量低时优先保留纯区间 |
| B 的绑定与权限 | 固定计划比较逐项 resolver 与会话表，按 required 单独加验收开关。统计首次安装、增量更新、撤销、峰值表大小、owner_resolve_ns、授权 CPU、owner_acquire_ns 和每批对象数。按 0、1、4、8 扫批宽并标清 0 仅适用旧整读协议 |
| 分块与开销 | 对实际行宽、2/4/8 行、4 KiB 以及单份表预算 0/100/300/1000 bps 采样，记录实际块宽、建表率、record_bytes、分块数、覆盖率与分轮。块宽须小于分片大小。默认小页可能无法在 1% 下建表，此时单独报告。对 A、B 分别做同字节数连续与离散实验，将额外耗时乘实测有效字节率校准 F 和 R。扫描 max_ranges 1/2/4/8，max_percent 35/65/90 和 gap，使用实测临界值 |
| 热缓存及流水 | 分离 A 全页缓存、B source_cache_bytes、worker 副本、私有尾页。热点命中按选中字节和对象计，容量按活跃 KV 比例 0/1/5/20%，比较准入门槛、预取、双注册、异步封页、写流水和 I/O 并发。精确读不与 scoped reads 组合。异步计入排空和内存峰值，确保无读旧版或漏写。required 命中 A 缓存需标 hybrid |
| 形状与访问 | linear、split-kv、plane-major、head-major、padded，另用 sparse_layouts 验 C4 字节映射。覆盖 FP16/BF16、头数和维度、page_rows 16/64/256、top-k、重复源、零/少/多 miss、热点比例和滑窗、batch 1/4/8、活跃请求和独立并发。只用 replay_workload 支持的组合，报告实际 miss 数和有效 payload。确认 C4 是否有真实设备核，缺少时只报 CPU |
| 容量压力 | `--case capacity --workload "$PRIVATE/cap-one.json"` 从 1 个 10 GiB 请求起测，先核算两端主存、pinned、HBM、窗口与清理峰值。显式限制 A 的可用预算，按 1、2、4 逐级增加活跃数，确有余量再增。比较同工作量下本地 pinned 降并发和两种远端模式。画总 KV、单请求规模、batch、miss 与 p99、吞吐、排队、峰值的关系。容量不足记不可容纳，禁止触发 OOM。默认容量场景仅 12 步，另延长至越过封页边界后再评估稳态 |

## 第四阶段　分析、迭代与验收

在 B auto 时执行一组短诊断。正式排名必须关闭诊断。若已调参，所有命令一致替换为实际候选。

~~~bash
run_matched_r5 diag "$PRIVATE/p2.json" --case origin --rounds 1 --diagnostic \
  --system-interval-ms 20 --workload "$PRIVATE/train.json"
python -S -m onload_tests.residency_breakdown --out "$PRIVATE/diag" >"$PRIVATE/breakdown.json"
for arm in staged required; do
  python -S -m onload_tests.replay_diagnose --result "$PRIVATE/diag/r1-$arm.json" \
    --trace "$PRIVATE/diag/r1-$arm.jsonl" --metric itl --limit 10 >"$PRIVATE/slow-$arm.json"
done
~~~

1. 画全请求时序和稳态关键路径。拆历史构建、写元数据、数据写、共享准入、读计划、排队、目录、worker 取数、摘要、拼接、通知、CPU 提交、H2D、URMA、CQ、GPU 可见性、attention、增量写回、封页、退出排空和回收。按请求、阶段、层、慢样本和 CPU 时间对账。B 的查引用在 acquire 中，B 服务在 A RPC 内，并行区间取并集。分别报生命周期吞吐、活跃吞吐、稳态层和 batch 的 p50/p95/p99、请求 ITL、模拟 TTFT/TPOT、CPU ms/token 与字节。标注合成请求，不能声称真实模型服务指标。
2. 先 A/A 验证稳定性。分窗口在 A 应用、A/B worker、B 服务采 perf stat/record、函数与指令热点、SPE 访存与 cache miss、BPF/ftrace 的 off-CPU、唤醒、调度和系统调用，关联 CUDA event、GPU 时钟、NUMA、IRQ、CQ 及端口。观察工具分开开关，测扰动与丢样。跨机不得直接减未对齐时钟。若全量 HBM 也出现周期慢层，先隔离 CPU 提交、GPU 排队、GC、频率、抢占和采样干扰。记录缺失权限与替代证据。禁止用压测期间的探针结果排名。
3. 按关键路径贡献提出可推翻的假设，明确预期改变的计数和反例。每次只改一项，先补正确性与故障测试，再用独立 A/B/A 或反序配对。若元数据仍主导，分清准入、对象授权、QueryMeta 与数据回源。评估批宽、合并同键区间、覆盖阈值、缓存准入、减少绑定和独立 CQ 调度。不得绕过校验、可见性、授权和完成来换速度。对每轮记录改动、基线、反例、负结果和回滚，继续分析新的最大项，直到缺少可验证收益、达到现场资源限度或受安全边界约束。
4. 每个正式候选至少 3 轮，必要时 5 轮。稳态层、不同 batch 区间、ITL 每轮各至少 1,000 个。检查吞吐和 p99 的 CV 不超过 5%，配对置信区间按独立运行或请求分组。证据不足时延长或保持探索结论。训练种子 42601，冻结参数和补丁后在独立干净树重放，换 `hold.json` 的 93143 进行独立验收。只保留正确、可复现、有清晰收益且 CPU、p99、内存无不可接受退化的改动。最终分别给同参数路径对照与各自最优策略对照。

## 第五阶段　只在现场留存

按[文本留档规范](field-archive.md)选取对照和候选。选择已完成的真实矩阵名，路径相对计划所在目录，留出额外文件额度。保留一份计划、一份清单与摘要、版本与复现步骤、场景覆盖表、按轮及样本数的结果、归因、控制变量、未通过项、补丁和干净树重放结论。自动留档不会替你保存独立探针、硬件计数与站点源码修改，需另留经批准的脱敏摘要和可审查文本差异。核对**两端及所有额外文件总额**。保留稳定 run ID、采样率、分位数定义、时间窗、丢样、慢层和随机对照、符号+偏移、计数与原始来源摘要，不保留地址、用户内容、密钥、原始配置或二进制。

~~~bash
python -S -m onload_tests.field_archive plan --plan "$PRIVATE/retain.json" --max-files 38 \
  --matrix idx0 --matrix idx1 --matrix idx2
python -S -m onload_tests.field_archive build --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
python -S -m onload_tests.field_archive verify --plan "$PRIVATE/retain.json" --out "$PRIVATE/review"
~~~

结束时分别列出通过、仅 CPU 或模拟验证、受阻、失败、退化与未测。回答共享清单省了多少查询、worker 位置查找是否主导、何时整页更优、B 会话表和合批分别节省多少、两种模式在哪些负载值得使用、容量交点在哪里。给出每个判断的对照编号和证据等级。严格遵守现场禁止外传的要求。
