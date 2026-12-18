# R6 现场 agent 完整任务

整页交给现场 agent 即可。建议继续熟悉现场插件、部署和异常处置的会话，在新工作树重建。新会话也能从本页开始。以下正文可直接作为任务指令。

## 目标和边界

你负责 A 和 B 两台获准的测试机。A 带 GPU，B 提供 DRAM。在保持同一步 attention 正确、限制本机主存的条件下，找出长上下文和高并发持续 decode 的最低可复现 p99、CPU 和最大稳定吞吐。独立执行环境核验、基线、故障验证、性能矩阵、定位、修改、回归、配对复测、回滚和保留集验收，直到主要瓶颈已验证或遇到无法由本机解决的依赖。某一路受阻继续其他独立工作。保持现场已有补丁和数据完整。

**数据只留现场。** 仅可从批准仓库 clone、fetch、pull。禁止外发文件、日志、命令输出、原始数据、补丁或密钥，禁止 push、PR、远端遥测和外部存储。不得为了拼接报告在 A 与 B 之间传输日志或归档。仅用批准的现场控制通道协调非敏感试验号和聚合核对结果。敏感配置留在权限受控的本机，关闭 shell 跟踪。最终两机合计不超过 50 个 UTF-8 文本文件，每个最多 5000 行，每行最多 16 KiB。不得留存二进制、压缩包或其文本编码。perf.data 等仅在现场临时分析区使用。会话只报告获准的脱敏结论、覆盖和留存索引。

阅读顺序为 [R6 设计、证据与限制](residency-r6-design.md)、[现场插件、UB 和 RH2D 重建](rh2d-environment.md)、[双 worker 操作手册](r6-worker-probe.md)、[R5 矩阵命令](residency-r5-field.md)、[B 端本地授权表](r5-owner-metadata.md)。R5 仅复用下文指定的命令和口径，版本以本页为准。R5 的旧位置探针由本轮手册替换。设备直写和 staged 分开准入。

## 1　冻结可复现的起点

以下为 GitHub 的 bitianyuan123 仓库。用全新目录或安全的独立 worktree，记录实际 SHA、编译选项、站点补丁依赖、部署摘要、DSO 与 Python 实际加载路径。不要覆盖现场分支，禁止强制清理。若分支更新，先在给定代码点复现。

| 仓库 | 分支 | 本轮代码 |
|---|---|---|
| onload_tests | codex/rh2d-multirail | `3248b312efb601c655f6e2822ec60720c05d631b`，本指令在下一次文档提交 |
| yuanrong-datasystem | codex/rh2d-multirail-b089 | `7def518cf450359b388f305c6145bb62ce05914c` |
| vllm | codex/rh2d-multirail | `baa782ca6cd9fa23e07b1cf8ee120ea622c62a2a` |
| sglang | codex/rh2d-multirail | `381a7c1405e0832916fd4ac6c0cdde321259204a` |
| yuanrong-datasystem 主线 | codex/rh2d-multirail-mainline | `34696cf15c175905cbe26234cb6abac4525faaa9`，仅在隔离的兼容环境联编验证 |
| Mooncake 源码对照 | 独立实验 | `5370adc8975ad6971fc1fa35938d3ae5beef39e8`，适配器在 onload_tests，无须改 fork |

- 生产配置保持不动。沿用已经稳定的 B089、openEuler、UB、GPU 驱动和 CUDA。A/B 同版完整重建 worker、master、client DSO、pybind、SDK、共享 CUDA 算子与站点 provider。确认 B 具备源端版本拒绝，A 启动参数确实生效。主线 Coordinator 需要配套依赖和本机 worker 路由，禁止与 B089 混装。使用新隔离命名空间、非持久化固定 owner，保持读者保活和清理排空。
- 不自行修改内核、驱动、IOMMU、ACS、固件或安全策略。历史曾在 `nv_dma_buf_unmap_pfns` 异常。先核实批准的导出、回收、drain 和可见性方案。若发生驱动告警、Xid、迟到写、解除映射异常或未知完成，立即停止依赖路径，保留目标和证据，按现场处置流程恢复。不得重用目标或用 fallback 成功冒充直通。
- 盘点 A、B CPU 核/NUMA、GPU 和 PCIe 实际协商、UDMA 设备、端口、bond、队列与链路计数器。优先完成独立单路和双路写主存、写 GPU 子区间的安全短测。先证明每路正确，再加并发与分片，核对两路实际流量、乱序、单路失败、超时和沉默端口。逻辑双连接不能证明双物理链路。未获 GPU 安全准入时保留主存和 staged 任务。

在 onload_tests 根目录准备 A 的本地配置 `A_CONFIG`，其中 local=A、owner=B、durable=false，不配置应用热缓存和整页提升。A_ID、B_ID 从目录读取。PRIVATE 每轮换新目录。下列指令使用 Bash 和匹配 SDK。

~~~bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
mkdir -p -m 700 "$PRIVATE"
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_READ_TRACK_PAGES
unset HISPARSE_LIVE_MANIFEST_BYTES HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_READ_POLICY
export HISPARSE_REPLAY_FENCE_LAYERS=1 HISPARSE_REPLAY_OBSERVE_EVERY=0
export HISPARSE_REPLAY_BATCH_INDEX=0 HISPARSE_REPLAY_HBM_UPLOAD_BYTES=0
client=(--config "$A_CONFIG" --consumer-id "$A_ID" --owner-id "$B_ID")
python -B -m unittest -q onload_tests.test_worker_metadata_probe onload_tests.test_owner_hint_recovery \
  onload_tests.test_owner_hint_bench onload_tests.test_mooncake onload_tests.test_portable \
  onload_tests.test_manifest_probe onload_tests.test_sparse_reads onload_tests.test_owner_metadata \
  onload_tests.test_owner_gather onload_tests.test_sparse_probe onload_tests.test_residency_matched
python -m onload_tests.provider_preflight --config "$A_CONFIG" --mode staged
python -m onload_tests.residency_smoke "${client[@]}"
for chunk in 576 4096; do
  python -m onload_tests.sparse_probe "${client[@]}" --chunk-bytes "$chunk" --output "$PRIVATE/read-$chunk.json"
done
~~~

返回 77、INCOMPLETE、缺失对照或计数不齐必须记录受阻原因，补齐观测后重做。所有字节、未选哨兵、页边界、错版、越权、部分失败、窗口回收和故障隔离通过后再做排名。

## 2　把目录、分轮和副本各自测清

**先做诊断。** 严格按 [r6-worker-probe.md](r6-worker-probe.md) 的命令分别在 A/B 扫描本地日志。普通与批量各跑 entries=0 和 4096，TTL=10000 ms，短时打开两端 `--v=1` 和 A 的 `--hisparse_owner_hint_trace=true`。A 必须走普通 worker Get，关闭内置 RemoteH2D 和专用设备读路由。两台机器都更新。记录 8 次局部读对应的 QueryMeta、pull、offset、size、冷对照和 A 完整副本。若与开发机的 8 → 1、8 → 8、0 副本不同，先核实实际拓扑、过期、驱逐、路由和日志采样，保留真实结果。

在可销毁的新租户按手册运行 `owner_hint_recovery`。只允许清理该探针自己创建并确认排空的临时键。两种入口都核对冷、混合、全热、同键重建、新提示、过期六阶段，要求旧版在 B 提交前被拒绝，目录事件为 1/1/0/1/0/1。加测单槽冲突、不同租户同名、未索引和持久化、过期风暴、混合批一键消失、读者仍在时回收拒绝。仅在专用故障实例做受控源重启或路由失效，不影响其他业务。无可靠撤销和代次协议的环境保持默认关闭。

**再做计时。** 两端关闭提示跟踪和 VLOG，开启批量。每个 entries 设置独立部署和空工作区。先 256 次校准，正式扩大到每轮至少 1000 次。下面是等选行对照。两个 worker 参数组都做，外层按关闭、开启、开启、关闭的顺序交错，至少三对独立进程。设备、频率策略、NUMA、并发和配置均固定。计时与证据诊断分开。

~~~bash
bench=(python -m onload_tests.owner_hint_bench "${client[@]}" --chunk-bytes 576
       --warmup 32 --iterations 1000 --seed 917 --check-every 128)
"${bench[@]}" --objects 1 --batch 1 --ranges 1 --output "$PRIVATE/same.json"
"${bench[@]}" --objects 8 --batch 4 --ranges 3 --output "$PRIVATE/contiguous.json"
i=0
for arm in exact merged merged exact exact merged; do
  i=$((i+1))
  flags=()
  if [[ $arm == merged ]]; then flags+=(--merge-gaps); fi
  "${bench[@]}" --objects 8 --batch 4 --ranges 3 --pattern disjoint "${flags[@]}" \
      --output "$PRIVATE/gap-$i-$arm.json"
done
python - "$PRIVATE" <<'PY'
import json, pathlib, sys
a = [json.loads(p.read_text()) for p in sorted(pathlib.Path(sys.argv[1]).glob("gap-*.json"))]
assert len(a) == 6 and len({x["workload_sha256"] for x in a}) == 1
for x in a:
    merged = x["merge_gaps"]
    assert x["status"] == "VERIFIED" and x["consumer_replicas_observed"] == x["window_used"] == 0
    assert x["selected_bytes_per_call"] == 6912
    assert x["requested_bytes_per_call"] == (11520 if merged else 6912)
    assert x["native_calls_per_iteration"] == (1 if merged else 3)
    print(merged, x["wall_ns"], x["thread_cpu_ns"])
PY
~~~

第一轮还用 `--check-every 1` 核对完整副本，再评估检查本身的影响。每次计时结束后逐字节比对。用 SDK 侧调用轮数、选择字节、请求字节，配合独立的链路和 CPU 观测。分别扫描 1/4/16 键、1/2/3/8 段、1/8/64/256 活动对象及不同目标块宽。汇报 p50/95/99、每秒有效字节、额外字节、CPU/step、SHM、RSS、pinned 和内存高水位。单轮稳定不能作为默认开启依据。

## 3　持续 decode 和完整生命周期

1. 复用 [R5 第一阶段](residency-r5-field.md) 的 manifest_probe 和 sparse_layouts 命令，验证预填只写一次、第二请求得到最长连续前缀、共享只读、私有新行、缺口和提前结束。不要重新使用旧 worker 探针。分别记录 resolve、存续确认和每层真实取数。单请求页表只在 commit 成功后更新。保留写回、排空和退出开销。
2. 依 [R5 第二阶段](residency-r5-field.md) 恢复 required。先独立 provider，再到项目；分别核实授权表、源端批量读取、WR/SGE/CQE、受限目标、CUDA 可见和超时排空。A 的 owner 位置表对绕过 A 普通 Get 的直通没有直接收益。若仅能写主存、provider 拒绝或 A 回退，直通记为受阻，继续其余路径。
3. 复用 [R5 第三、四阶段](residency-r5-field.md) 的 `residency_matched`、`sparse_compare`、`residency_matrix`、`residency_breakdown` 和 `replay_diagnose` 命令。新工作区先生成 plain/p0/p1/p2、train/hold/cap-one，先 plan 再 smoke 再 origin。冻结相同的 workload、部署、证据密钥、种子、形状、选行、attention、增量写回、尾页和排空预算。A、B 独立确认策略回执。严禁修改匹配器跳过差异。required 受阻时执行 R5 的 staged-only 命令。
4. 先用无提升、无应用缓存的冷读基线，分别试只开位置提示、只合并间隙、二者同时开。比较索引成本、整页、精准、自动、间隙 0/一块/两块、F 和 R。再独立测定额提升、双注册缓存、预取、写流水、异步封页、B 的本地授权表、源缓存、并发与多连接。每次只改一个因素，计入常驻和峰值内存。纯直通与 A 缓存命中混合分开。
5. 用各路径验证过的配置追加五路同负载实验，全 HBM、原生框架 pinned、本机 DS、远端 staged、远端 required。原生对照仅在其支持的布局上排名。覆盖 linear、K/V 双平面、C4、padding、不同 dtype、行宽、页行数、top-k、真实 miss、batch、并行度、热点、滑窗、跨请求共享、冷启动和稳定 decode。每个实验核对有效样本，分开报告全生命周期、稳态、代理 TTFT/ITL/TPOT 和真模型结果。
6. 容量对照从 10 GiB 级单请求开始，明确 A 主存、锁页和 HBM 上限，预估两端最大占用，按 1/2/4 活跃逐档上升。保持总工作量一致，对比本机 pinned 降并发排队和池化维持并发，画总 KV、单请求 KV、batch、payload、miss 对吞吐、排队、p99 和容量的曲线。超预算记不可容纳，禁止冒险触发 OOM。

## 4　独立定位和优化

从最大且可干预的关键路径开始。按请求、步、层、对象和批次将墙钟与分段事件关联，分开历史写、写元数据、存续、查位置、锁与队列、回源、验证、拼接、通知、设备搬移、attention、写回和回收。异步重叠计算时间并集，不能相加分位数。诊断轮使用获准的 perf、SPE、BPF 或 ftrace，检查 CPU 调度、上下文切换、睡眠与唤醒、系统调用、锁、cache miss、热点指令、远端 NUMA、GPU 提交间隙和周期慢层。保留无采集的反证轮，标明缺失的权限或硬件事件。

- 若查目录事件下降而 p99 仍高，比较同选行的轮数、每键 protobuf/锁、A/B 线程 CPU 和出队间隔。优先处理批量调用、排队和通知。带宽饱和后重新标定间隙收益。
- 若位置提示收益不足，按工作集和碰撞率扫描容量及 TTL，保持同一主存预算。不要用无限整页提升掩盖成本。若分轮仍主导，可在隔离分支试同键原生向量区间读，先校验版本、地址、逐段状态、局部失败和晚到写保护。
- 若 required 的主要成本在 B，分解会话表、申请租约、合并、注册、doorbell、完成和可见性。只有证明单连接空转时才加并发。每项改动记录预期、反例、版本、测试和负结果。禁止牺牲校验、租约或设备同步换时延。
- 每轮先功能和故障再做 AB/BA。训练 seed 42601，冻结后独立用 93143 和未调参形状复验。至少三对，报告每对差值、方向、离散度、置信区间方法和负收益场景。差异未超过基线波动或容量、尾延迟明显退化则回滚自己的修改。在干净基线依次 `git apply --check`、应用保留的文本补丁、重建和复验。不要动其他人的未提交工作。

## 5　独立扩展与交付

如有获准的 Mooncake 依赖，按 [Mooncake 章节](mooncake-store.md) 单独运行私有 CPU/TCP master 与 whole、区间、快照三组。核对输出和 schema 摘要、13,824 B 连续视图、0 B SDK 拼接、快照 1 次准备和 11 次复用。若具备双机版本，再拆供给和消费进程，验证租约刷新和物理路径。尝试 ub 前要查验 USE_UB、真实 liburma、排除 mock_urma.cpp、观察物理端口。每 WR 一个 SGE 的链式提交与单 WR 多 SGE 分别计数。它是内存型 staged 原型，禁止在共享生产池实验或声称 GPU 直通。无可用构建时报告受阻，保留 mock 和布局验收。NPU 环境若已具备，按[跨栈复核](hisparse-ascend-survey.md)和[页契约](portable-page-schema.md)先测 C8 编码拒绝、跨页空洞和 Host 地址注册，不改上游禁止组合的安全检查。

按[留档规则](field-archive.md)和 R5 第五阶段做本地核验，预留两机探针和补丁的总文件预算。按轮压缩为可追溯的文本表，保留版本、命令、覆盖、工作负载摘要、样本数、分位数、原始慢样本、正常分层样本、调用链及计数器分母、失败案例、补丁顺序、回放和保留集。最终列出哪些结果可归因、哪些待测、哪组配置建议启用及其反例。明确回答位置提示是否值得、何时跨间隙合并、何时整页、何时主存池或直通优于降低并发。
