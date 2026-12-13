# 在同一发布物上对比主存池和 RH2D

现场自动执行、断点接续和生成曲线见[从单口准入到性能报告](rh2d-campaign.md)。第一次对接 required 时，先做[安装预检、GPU 子视图与消费流验收](rh2d-provider-field.md)，通过后再采集下文的配对 p99。

先在 `compat/hisparse-abbfde3-b089` 上完成主存池验收，保存可复现的 staged 基线。再在 `codex/rh2d-multirail` 用同一路径复测，确认迁移影响，最后只切换读路径做 staged 与 required 的配对试验。两项现场工作可使用独立会话、实例和结果目录；在同一对主机上测性能时错开运行。[主存容量试验](hisparse-capacity-field.md) · [RH2D 端点预检与故障处理](rh2d-field-20261213.md)

## 哪些组件可以共用

| 组件 | 主存池发布物 | RH2D 发布物 | 兼容边界与部署选择 |
|---|---|---|---|
| onload_tests / 共享算子 | `compat/hisparse-abbfde3-b089` | `codex/rh2d-multirail` | 两者可按相同的形状、源行和热槽运行 staged。RH 新增设备读、分片、完成与隔离；本指南的路由比较器在 RH 分支。旧 bridge 可能忽略新配置，必须核对实际读计数。 |
| DataSystem 现场 B089 | `compat/hisparse-abbfde3-b089` | `codex/rh2d-multirail-b089` | 已审阅的两支 B089 代码使用相同 worker 原生源；RH SDK 在已有不可变页、私有请求、前缀和主机批读上增加设备租约和能力探测。RH 发布时用配套的 worker、原生 client/pybind、Python SDK。相同版本字符串不足以确认制品。 |
| DataSystem 较新上游基线 | `feat/hisparse-datasystem-phase1-20261211` | `codex/rh2d-multirail-mainline` | 分别构建、测试两套 SDK。B089 使用显式端点和固定写入位置，较新版本可用 placement policy。把相同的页格式、接口及行为用例推进上游；现场选已验证的 B089 驱动和栈。 |
| vLLM / SGLang | 两者均为 `feat/hisparse-datasystem-phase1-20261211` | 两者均为 `codex/rh2d-multirail` | 框架管理前缀和逻辑热槽，RH 适配层另传请求身份以支持读亲和，保留批读、私有请求和异常收敛。双向混用新旧框架 runtime 和共享 bridge 缺少接口兼容保障。端到端框架验收各用一套配套组件。下文 replay 使用共享算子、SDK、真实 KV 页和合成 attention，可独立执行。 |
| 现场设备端点 | host URMA 和本地 PCIe | 同一环境，required 另外需要已安装的设备读 provider | RTX 4090 D 驱动 570.144、CUDA 12.8、openEuler SP3 / UMDK B089 可继续用于 staged。required 必须能注册此次 A GPU 目的分配、授权 B 源、确认 CQE 和 CUDA 消费流可见。CPU fixture 仅检查协议。 |

两支 B089 在本次审阅的 DataSystem 提交分别为 `153e3f226` 和 `9c214434f`；下次部署记录实际 SHA 和加载的制品。新版本的默认 staged 可继续读取主机页；升级 RH 的生产语义仍需重新跑前缀保活、私有写回、首读、失败隔离和流可见性。已有本地页格式与 SDK 对象契约不能证明跨版本 worker/pybind 二进制混装或在线滚动升级可行。[SDK 双版本验证](dual-sdk-tests.md) · [RH 发布配套组件](../hisparse-rh2d-multirail.md)

混装有两个具体风险。较早的 compat 共享包会忽略设备读配置；主存池提交 `b528dd7` 已在连接 worker 前拒绝设备模式或 provider 配置。RH 的 vLLM `external_prefix.py` 处理已排空写错误时从共享包导入 `DrainedWriteError`，旧 compat 包缺少该导出。vLLM `35beec236f → f7870928de` 和 SGLang `cc34151240 → d38692bebe` 的运行时代码改动集中在 Python 适配，需和相应共享包一同安装；原生扩展仍与现场 Torch/CUDA 配套。RH SDK 的设备租约与窗口共享活动状态，私有请求清理也应覆盖仍有未释放租约的情况。

源分支各有独立提交。保留 compat 已验收的 SHA；把共用的 worker/SDK/框架修复逐项移植到 RH B089，保留 staged 默认值、已通过的页与清单语义。设备专有代码留在 provider 后面。对照测到的是两种完整交付协议（含授权、主存或设备交付与 fence）的成本；设备带宽另用裸传输实验测量。

## 哪些调用受 mode 控制

| 调用者 | staged | required |
|---|---|---|
| vLLM scheduler 的前缀目录查询；SGLang HiCache 整页存储 | 创建主机 SDK 会话 | 同样创建主机会话。目录和整页 host API 可与 GPU worker 共用同一配置文件；只要该进程只做这些操作，就不需要设备 provider。 |
| vLLM worker 的前缀 indexer 导入、HiSparse 缺行；SGLang HiSparse coordinator 的同一步精确换入 | 从受限主机窗口按行送入 GPU 热槽，可以合批取页 | 对相同不可变源申请设备读租约，在授权目标范围内交付所选行。缺少 provider/原生能力会报错，已提交的写必须确认消费流可见。 |
| prefill / decode 发布整页、私有尾页和 PD 快照提交 | 使用既有写与交接 API | 写的身份、提交顺序和确认语义相同。读侧的零 A 物化门槛针对被测的 GPU gather。 |

`open_store(config, host_only=True)` 用于只访问主机数据的调用者。真正交付 GPU 行的 worker 使用默认入口，`rh2d_mode` 缺省为 `staged`；`auto` 仍可用于运行时协商。现场微基准可在 `onload_tests.two_host` 用 `--mode staged|required` 覆盖同一份配置；多步请求回放沿用同名选项。两个命令行选项覆盖本次测试进程的配置。服务启动时，vLLM 从 `kv_connector_extra_config.hisparse_source_store`，SGLang 从 HiSparse 配置的 `datasystem` 读取 `rh2d_mode`；要更换服务的读策略，应以新配置重新创建相应会话。两种协议共用同一个页格式和框架热槽坐标。单独的 prepare/purge 阶段可在 CPU 发布或清理页，实际读取发生在 check/bench 等阶段，正向校验 mode 时需给出 B owner 和 A consumer。先安装配套的共享包，再启动新版框架，其 host-only 调用需要新版 `open_store`。

## 现场主存池基线冻结后的迁移验收

1. 在 compat 的独立 checkout 和 Python 环境保存 staged 的真实双 worker 正确性、首读与重复读、长期容量结果及原始 capture。归档四仓提交、有效 worker 参数、队列/NUMA、窗大小、host gather/批读开关、每请求整页与有效字节。先重复同一 staged 版本至少三次估计现场波动。固定各次的测量顺序、冷暖状态和 SLO。保留全部轮次。
2. 在 RH checkout 用同样 fixture 测量页内容、行顺序、缺页、前缀和私有尾页，再用相同的真实 B089 测试部署复跑 staged。复用同一 workload（布局、miss 分布、请求到达文件、相同的 trace_id）、B 的初始独占位置、A 的内存限额和实际并发。核对初始页数和总字节、选中行及 attention、主机物化、释放后的窗口和计数。使用 compat 已支持的公共参数摘取两支结果；compat 的配置固定为 staged。用 `two_host --phase check` 和 `--phase bench` 对齐冷读与重复读入口。[运行示例](field-agent-prompt.md) · [回放形状与轨迹](hisparse-workload-replay.md)
3. 逐轮对比 compat staged 重复间的波动、RH staged 重复间的波动、两个版本的 staged p99 和吞吐。口径或计数不同，先还原该差异；同口径下出现超出现场 A/A 波动和约定阈值的回归，先定位移植改动，重新出基线。单项移植并分别保持两支测试通过。旧 compat staged 与新 RH required 同时含软件版本和路径两个变量，结果仅作迁移记录。
4. 在同一 RH release 内做下文的对照。两组都含远端池，准入相同。评估“本地降并发与池化提高并发”的总业务效果，需要另外跑 local-low、pool-low、pool-high 三组并验明容量约束。[容量实验与双重本地基线](hisparse-capacity-field.md)

## 准备现场清单与私钥

在 A 的 RH checkout 激活已安装配套 PyTorch、CUDA、SDK、provider 的 Python 环境。准备同一个实际 `A_CONFIG`，其 local/owner 分别指向 A/B，含相同的窗口、认证、租户、测试 namespace 和已部署的 RH provider 参数。两臂均通过 `--mode` 覆盖这一份配置，保持其余字段、SDK 环境变量、CPU 亲和性、队列预算、连接列表及观察开关不变。每次回放申请独立的私有 KV 身份。确认 owner 能容纳在途对象及回收积压，A 的上限大于本轮实测的 worker / CUDA runtime / 读窗口及其他必要内存。[provider 配置与能力探测](rh2d-multirail-field.md)

现场保存 schema=1 的 JSON 清单。以下各值由部署人员从实际加载制品、worker 启动记录和部署记录采集，建档后每次启动核对。PID、时间戳和本轮 nonce 可单独记录；公共参数摘要应由同一规范化规则生成并覆盖所有影响测量的参数。变更了 worker、端点软件、拓扑或观察方式就重新生成清单并重测整组。

字段取值和哈希口径见[现场清单模板](hisparse-performance-optimization.md#field-identity)。保留原始 worker 及依赖包校验和，并把计算口径固定到整个实验结束。

在现场私有工作目录执行一次以下命令。将清单中 software 和 deployment 的每个字段以同名**大写**环境变量提供，例如 `WORKER_A_SHA256`、`TOPOLOGY_ID`。变量应已 export，新的一组结果使用新的 `OUT`。保管同一份私钥到全部配对和复核结束，两台机器也可共用同一现场清单；执行比较的 replay 进程在 A 上。

```bash
set -euo pipefail
umask 077
: "${OUT:?使用新的绝对路径}"
mkdir -p "$OUT"
export MANIFEST="$OUT/deployment.private.json" KEY="$OUT/evidence.key"
python - <<'PY'
import json, os, re, secrets
from pathlib import Path
sw = "worker_a_sha256 worker_b_sha256 driver_version cuda_runtime_version ub_version provider_build bindings_build"
deployment = "worker_a_common_flags_sha256 worker_b_common_flags_sha256 topology_id placement_id observer_profile_id"
def collect(names):
    values = {k: os.environ[k.upper()].strip() for k in names.split()}
    if any(not v or (k.endswith("_sha256") and not re.fullmatch("[0-9a-fA-F]{64}", v)) for k, v in values.items()):
        raise ValueError("incomplete artifact/flag evidence")
    return values
data = {"schema": 1, "software": collect(sw), "deployment": collect(deployment)}
with Path(os.environ["MANIFEST"]).open("x") as f:
    json.dump(data, f, sort_keys=True)
with Path(os.environ["KEY"]).open("xb") as f:
    f.write(secrets.token_bytes(32))
PY
```

`software_id` 结合清单和实际加载的 replay、共享包、SDK、原生库等生成。公共配置、稳定位置和本模式路由参数分别产生 `common_config_id`、`placement_id` 和 `route_config_id`。它们使用相同私钥计算 HMAC，保持各轮可比。仅归档脱敏的摘要和结果，将私钥、清单原文、private 配置和端点映射留在现场；修改软件后切勿沿用旧制品记录。[身份计算的实际字段](../../onload_tests/replay_evidence.py)

## 先选负载，再进现场 scope

在开发机可以列出全部 31 个用例，只使用 Python 标准库。每个用例给出形状、轨迹、行宽、准入和 batch 参数；`order` 列出一对独立逐字节校验与三对交错计时的顺序。现场先做 `split`，按瓶颈选择相邻用例。每个端口配置使用各自的结果目录、真实端点参数及清单。容量和物理端口归因另有独立对照。[矩阵实现](../../onload_tests/route_matrix.py)

```bash
python -S -m onload_tests.route_matrix plan
python -S -m onload_tests.route_matrix plan --cell split
```

| 现场要回答的问题 | 用例与判断 |
|---|---|
| 布局还是整对象物化主导耗时？ | `split`、`linear`、`padded`、`plane-major`、`head-major` 固定行选择，改变 K/V 存储方式。对比实际分片、A 物化字节/有效字节、两种 mode 的 miss 批次层 p99。 |
| 同样的 miss 分散到更多页是否增加往返？ | `page16`、`split`、`page256` 只改变每页行数。对相同逻辑轨迹核对 native get、WR/SGE、总有效字节及物化放大。 |
| 工作集中多少是热行？ | `warm` 首步冷、随后全命中；`one-miss`、`split`、`cold` 扫稳定段 1/2/4 个 miss；`repeated` 检查重复 top-k。`hotspot` 和 `window` 比较固定/移动热区，以逐步实测 miss 分布解释时间。 |
| 排队、batch 或读并发影响多少？ | 依次比较 `split → single-reader → batch-one → serial`。每步分别收窄读线程、批大小、准入；检查实际活跃数、批次指纹、请求 ITL/TPOT 和 goodput。 |
| 大 payload 是否真的触发跨口分片？ | `fp32` 将基线行宽翻倍。`wide-cold` 与 `wide-one-page` 对照大行分散/同页；后者按每请求每层 64 行 × 4,096 B，在一个 1 MiB 的不可变源对象中选中 256 KiB；源窗口还须为并行中的整对象保留空间。核对**每次源租约**达到配置阈值、两路 WR/字节闭合；物理并行性还需成员口计数与实际同时在途。 |

以下命令在 A 的 RH 仓库执行。按容量指南，每个 capture 新建专用 cgroup v2，并从启动时将 A 测试 worker 放在该 scope 内；B 先准备匹配的独立测试实例。示例先跑一次 `check staged`。同一用例后续按 plan 依次选择 `check required`、`r1 staged/required`、`r2 required/staged`、`r3 staged/required`。每轮更新 worker PID 与 ID，保留相同端点、绑核、内存限额和已安装制品。两条正式路径用同一个 `A_CONFIG`、密钥及清单。每轮以空输出文件开始，已有结果会被保留。当前主存池任务占用硬件时可以先用 `--print-command` 检查命令。[scope 如何设置](hisparse-capacity-field.md)

```bash
set -euo pipefail
: "${OUT:?}" "${A_CONFIG:?}" "${A_WORKER_PID:?}" "${A_ID:?}" "${B_ID:?}" "${ENV_ID:?}"
CGROUP="/sys/fs/cgroup$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"
CELL=${CELL:-split}
TOPOLOGY=${TOPOLOGY:-port0}
python -m onload_tests.route_matrix run --out "$OUT/$TOPOLOGY" --cell "$CELL" \
  --phase "${PHASE:-check}" --mode "${MODE:-staged}" --config "$A_CONFIG" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --environment-id "$ENV_ID" \
  --cgroup "$CGROUP" --a-worker-pid "$A_WORKER_PID" \
  --deployment-manifest "$OUT/deployment.private.json" --evidence-key-file "$OUT/evidence.key"
```

有业务门限时，在同一用例全部八次运行中同时加 `--ttft-slo-ms`、`--tpot-slo-ms`。多个 A worker 时逐个传 `--a-worker-pid`。基线为 256 个请求 × 8 步、每步 2 层，因此每个计时文件有 256 个 TTFT 代理、256 个请求平均 TPOT 和 1,792 个 ITL。批次层中真正发生换入的样本数由执行结果决定。完整八次运行后汇总。单轮因 scope 或进程启动失败时，可先将该失败文件改名归档，在相同版本和测量条件下用新 scope 补跑这一轮。更换代码、配置、拓扑或计时策略时，为新条件另建结果目录。

```bash
python -m onload_tests.route_matrix summarize --out "$OUT/$TOPOLOGY" --cell "$CELL" \
  > "$OUT/$TOPOLOGY/$CELL-comparison.json"
```

## 解读与性能归因

- 两臂必须都从 B 独占分片开始，完成相同 trace、相同缺行和有效字节。staged 应有 host materialization，并有 staging/mapped/mixed 的 CUDA 读；required 的设备直读分片数等于所有 issued_shards，fallback、A 端 SDK 主机物化和读后抽样发现的 A 副本均为零。物化字节是 A 客户端所取整分片的统计；B 的校验/注册和实际链路字节另行观测。比较抽样覆盖的分片数，同时记录 A cgroup 峰值、B 池占用、GPU 和其他 pinned 分配。释放后窗口为零只证明租约归还。[配对断言与输出](../../onload_tests/route_compare.py)
- `MATCHED_ROUTE_REPLAY` 表示本组的现场证据、独立校验和计时满足配对门槛。按轮展示两臂 p99、实际样本数、requests/s、tokens/s、逐轮差值与波动。看 `required_minus_staged_p99_ms` 是否持续为负，`required_over_staged_tokens_per_s` 是否持续大于 1，并与 A/A 波动及约定 SLO、内存和错误率共同判断。三对中方向相反或差异落在噪声内时，报告“当前无稳定收益”，扩大独立重复。请求回放的 TTFT_proxy 含排队和合成历史准备，TPOT/ITL 基于实际完成的合成 token；服务级 TTFT、TPOT 和端到端吞吐需要实际引擎及模型轨迹另验。[慢请求分析与优化复验](hisparse-performance-optimization.md)
- `FUNCTIONAL_ONLY` 输出可用的轮次数据和缺少的证据；加 `--require-measured` 返回 77。硬冲突（如 release、轨迹不同，重复 capture，残留 A 副本，staged 被误作直读）产生 `INVALID` 并返回 2。执行失败时检查 capture 原始结果与 stderr，单列端点缺失、认证、数据错误或不明在途写，然后修复再测。诊断可另加 `--layer-trace`，计时固定关闭；更改软件、配置或观察条件后复跑完整八个 capture。
- `data.rail_profile` 提供按逻辑连接的计数增量。验证双物理口，先依次完成单口 0、单口 1、双口的 B→A 主存、同一已授权 GPU 分配和稀疏 onload。固定总队列额度、字节及方向，保存两成员口 B TX / A RX 的测量窗口、单位和空载背景，以及端点绑定、WR/CQE、重叠在途、目标内容和消费流 fence。证据缺失时标记相应硬件结论待验，单独报告已成立的路由功能和回放时延。双口与单口请比较同一试验条件；一个 bond 口或两个逻辑连接的数字不足以归因到双物理链路。[硬件命令、物理计数与验收条件](rh2d-multirail-field.md)

### 把一组结果交给负责的开发者

- `batch_schedule_id` 记录每个 decode 批次包含哪些请求及其顺序；其与选行/到达的 `trace_id` 分别核对。两臂实际成批不同，保留服务分布，降低该对路由比较的证据等级。容量实验有意改变准入，允许实际成批随之变化。
- `data.batch_layer_onload_ns` 分别给出有 miss 和全命中批次层的样本数及 p50/p95/p99。每次记录从本批该层的缺行填充开始到各读任务完成的墙钟，包括这一段的主机编排和等待，attention 在其后。一次批次层只产生一个样本。沿用已有时钟读数，每个样本占 8 B，分位数在回放结束后计算。同一配对的批次指纹相同、两侧有 miss 的样本数相等且各至少 256 时，输出 `required_minus_staged_miss_batch_p99_ms`。例如 `warm` 仅每个请求首步发生 miss，若始终为四请求一批、两层，则全轮只有 128 个有 miss 的批次层。样本不足时该差值为 null，仍可查看原始分布与样本数。同一路径调优时，`optimization_pairs` 的 `ab[].miss_batch_layer` 只取相同批次指纹和相同有 miss 批次层样本数的 A/A 配对，列出观测噪声、匹配对数及候选差值。该指标与请求 ITL 以及 `two_host` 一步含 attention 的 p99 分开报告。
- 若 A 端 `materialized_bytes_per_selected_byte` 大幅下降但请求 ITL 没改善，先看 miss 批次层 p99 和竞争批次，再用诊断轮区分 acquire、提交、fence、attention 与历史准备。若多个请求提高了热槽命中，报告实际 miss 分布。若每笔很小而设备控制往返占比高，先看逐源绑定与 CQ 等待，再决定是否继续扩端口。[慢请求定位和候选补丁验收](hisparse-performance-optimization.md)
- 内置 multirail 的 required 回放逐连接核对 posted/completed WR、完成字节、SGE 和 CQ 错误，累计完成字节必须等于所选稀疏字节。空闲的已配置连接可记录为零；这说明该次负载实际只用了其他连接。获得 `MATCHED_ROUTE_REPLAY` 后仍须用物理端口对照才能归因到双口带宽。

## 开发环境验收及硬件验证边界

本地测试均在单核 CPU 上运行。现场 agent 可从 RH 共享仓库根目录单独复跑以下用例；框架用例需要并列检出的配套 vLLM、SGLang，SDK 用例需要可导入 RH/B089 或 RH 较新版本的 `yr.datasystem.hisparse`。

```bash
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 python -m unittest \
  onload_tests.test_rh2d_config onload_tests.test_rh2d_frameworks \
  onload_tests.test_dual_mode_replay onload_tests.test_multirail_integration \
  onload_tests.test_route_matrix onload_tests.test_route_compare
```

| 本轮已核对 | 验证结果及后续现场工作 |
|---|---|
| 真实 B089 双 worker、同一份配置 | 预设 required、双连接和一个未安装的 transport；覆盖为 staged 后，在 CPU 上完成 3 请求、9 token、18 个 attention 输出；29 个主机分片、2,304 B 有效载荷、14,848 B 物化，窗口归零。required 使用同一配置报告缺少该插件。相同配置的 `two_host --mode staged --phase all` 跑通 prefill、连续 24 token 前缀和私有 decode 换入。 |
| 同轨迹双协议 | 5 种实际页布局，各在 staged、单连接 required、双连接 required 完成相同 2 请求 × 3 步 × 2 层；私有读、重复行、跨页和全命中步均核对 attention。测试以 CPU 模拟授权目的和设备完成协议；核对乱序 CQE、单路终态失败后排空、fence 超时保留源和热槽，以及失败后没有发出 token 或 host 回退。正常入口仍要求 CUDA 目的和真实 provider。 |
| 可执行现场矩阵 | 首批 19 个用例的命令均与实际 replay 参数解析及 `--describe` 一致。各保留物理布局与选行、缩至 2 请求 × 3 步 × 2 层后在 staged CPU fixture 共验证 228 个 attention 输出。大行分散/同页两组同选 3,145,728 B，分别交付 48/12 个源分片。单源规模是否转化成双设备并行，要在真实连接上测。 |

现场使用已安装、能授权 B 源并导出**本次框架实际 GPU 分配**的 provider，再验证端到端逐行结果、GPU 消费流 fence、进程间故障排空、真实 A 限额及成员口计数。若端点只支持特定分配，记录受限的分配类型、失败阶段和可用配置。本轮的 CPU 数值用于复验协议、负载和证据采集；带宽、硬件 p99 与容量下的服务收益由独立现场轮次给出。
