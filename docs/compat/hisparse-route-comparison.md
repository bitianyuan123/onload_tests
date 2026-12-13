# 在同一发布物上对比主存池和 RH2D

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

混装有两个具体风险。此前 compat 的共享 bridge 会忽略设备读配置；本轮更新后在连接 worker 前拒绝设备模式或 provider 配置。RH 的 vLLM `external_prefix.py` 处理已排空写错误时从共享包导入 `DrainedWriteError`，旧 compat 包缺少该导出。vLLM `35beec236f → 74e2d19dc0` 和 SGLang `cc34151240 → 3818e9fedd` 在这两对提交间只改 Python 适配和测试，需和相应共享包一同安装；原生扩展仍与现场 Torch/CUDA 配套。RH SDK 的设备租约与窗口共享活动状态，私有请求清理也应覆盖仍有未释放租约的情况。

源分支各有独立提交。保留 compat 已验收的 SHA；把共用的 worker/SDK/框架修复逐项移植到 RH B089，保留 staged 默认值、已通过的页与清单语义。设备专有代码留在 provider 后面。对照测到的是两种完整交付协议（含授权、主存或设备交付与 fence）的成本；设备带宽另用裸传输实验测量。

## 从主存池切换到 RH 发布物之前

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

## 一组可重复的 GPU 路由试验

在 A 建立下列回放脚本。选择 split-K/V、256 个请求、每请求 8 步、2 层，单请求初始历史 64 KiB、每个源分片 4096 B，最多 4 个活跃请求。每个 timing 文件应含 256 个 TTFT_proxy、256 个每请求平均 TPOT、1792 个 token 间隔。这个用例检验路由和尾延迟；达到 10 GiB 级历史的容量结论需使用另外的预算试验。窗口至少容纳最大对象和本轮所需在途读写额度。内存紧张时先用 4 请求做功能预检，再为完整试验开新组。

```bash
cat > "$OUT/route-once.sh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
: "${OUT:?}" "${A_CONFIG:?}" "${B_ID:?}" "${A_ID:?}" "${A_WORKER_PID:?}" "${ENV_ID:?}"
phase=${1:?check or r1/r2/r3}
mode=${2:?staged or required}
case "$phase" in
  check) verification=--verify ;;
  r1|r2|r3) verification=--no-verify ;;
  *) exit 2 ;;
esac
case "$mode" in staged|required) ;; *) exit 2 ;; esac
cgroup="/sys/fs/cgroup$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"
python -m onload_tests.replay_pressure capture --arm pool-low \
  --environment-id "$ENV_ID" --cgroup "$cgroup" --a-worker-pid "$A_WORKER_PID" \
  --output "$OUT/$phase-$mode.json" -- \
  python -m onload_tests.replay --backend datasystem --device cuda \
  --config "$A_CONFIG" --mode "$mode" --owner-id "$B_ID" --consumer-id "$A_ID" \
  --deployment-manifest "$OUT/deployment.private.json" --evidence-key-file "$OUT/evidence.key" \
  --layout split-kv --dtype float16 --heads 1 --head-dim 32 --page-rows 64 \
  --requests 256 --steps 8 --layers 2 --context-rows 256 \
  --topk 4 --pattern controlled --hot-rows 16 --miss-count 2 \
  --max-active 4 --batch-size 4 --io-workers 2 --arrival-interval-ms 0 --seed 2026 "$verification"
SH
```

在 A 每轮用新的 cgroup v2 scope，并在该 scope 内**从启动起**运行 A 测试 worker 和回放。B 使用同配置的冷实例或确认私有源和回收状态与其他轮次一致。下面的 `A_MEMORY_MAX` 按现场已验收的有限上限设置；两臂都禁用 swap，保持相同 CPU 集、内存预算、预热步骤、B 池背景负载和无其他 GPU 作业。每次在新的 scope 内重新 export 实际的 `A_WORKER_PID`、`A_ID`、`B_ID` 和公共 `OUT`、`A_CONFIG`、`ENV_ID`，切到同一 checkout、激活同一环境。部署有多个 A worker 时给脚本添加每个实际 PID 的 `--a-worker-pid`。capture 的 A 子树和 PID 验证通过后才计入证据。

```bash
# 在父 shell 执行，为一项 capture 打开一个新 scope
systemd-run --scope -p MemoryMax="${A_MEMORY_MAX:?}" -p MemorySwapMax=0 bash

# 在新 scope 内，启动现场已批准的测试 worker，设置上述变量后执行本轮
bash "$OUT/route-once.sh" check staged
# 该轮结束后正常关闭测试 worker 并退出 scope。下一次换用表中参数。
```

| 顺序 | 同一行中的两个 capture 各用一次新 scope |
|---|---|
| 校验 | `check staged`，`check required`，保持下列计时组相同形状、请求数和 miss 轨迹，逐层验证字节和 attention |
| 计时 1 | `r1 staged`，`r1 required` |
| 计时 2 | `r2 required`，`r2 staged` |
| 计时 3 | `r3 staged`，`r3 required` |

```bash
python -m onload_tests.route_compare --require-measured \
  --check-pair "$OUT/check-staged.json" "$OUT/check-required.json" \
  --pair "$OUT/r1-staged.json" "$OUT/r1-required.json" \
  --pair "$OUT/r2-staged.json" "$OUT/r2-required.json" \
  --pair "$OUT/r3-staged.json" "$OUT/r3-required.json" > "$OUT/route-comparison.json"
```

## 解读与性能归因

- 两臂必须都从 B 独占分片开始，完成相同 trace、相同缺行和有效字节。staged 应有 host materialization，并有 staging/mapped/mixed 的 CUDA 读；required 的设备直读分片数等于所有 issued_shards，fallback、A 端 SDK 主机物化和读后抽样发现的 A 副本均为零。比较抽样覆盖的分片数，同时记录 A cgroup 峰值、B 池占用、GPU 和其他 pinned 分配。释放后窗口为零只证明租约归还。[配对断言与输出](../../onload_tests/route_compare.py)
- `MATCHED_ROUTE_REPLAY` 表示本组的现场证据、独立校验和计时满足配对门槛。按轮展示两臂 p99、实际样本数、requests/s、tokens/s、逐轮差值与波动。看 `required_minus_staged_p99_ms` 是否持续为负，`required_over_staged_tokens_per_s` 是否持续大于 1，并与 A/A 波动及约定 SLO、内存和错误率共同判断。三对中方向相反或差异落在噪声内时，报告“当前无稳定收益”，扩大独立重复。请求回放的 TTFT_proxy 含排队和合成历史准备，TPOT/ITL 基于实际完成的合成 token；服务级 TTFT、TPOT 和端到端吞吐需要实际引擎及模型轨迹另验。[慢请求分析与优化复验](hisparse-performance-optimization.md)
- `FUNCTIONAL_ONLY` 输出可用的轮次数据和缺少的证据；加 `--require-measured` 返回 77。硬冲突（如 release、轨迹不同，重复 capture，残留 A 副本，staged 被误作直读）产生 `INVALID` 并返回 2。执行失败时检查 capture 原始结果与 stderr，单列端点缺失、认证、数据错误或不明在途写，然后修复再测。诊断可另加 `--layer-trace`，计时固定关闭；更改软件、配置或观察条件后复跑完整八个 capture。
- `data.rail_profile` 提供按逻辑连接的计数增量。验证双物理口，先依次完成单口 0、单口 1、双口的 B→A 主存、同一已授权 GPU 分配和稀疏 onload。固定总队列额度、字节及方向，保存两成员口 B TX / A RX 的测量窗口、单位和空载背景，以及端点绑定、WR/CQE、重叠在途、目标内容和消费流 fence。证据缺失时标记相应硬件结论待验，单独报告已成立的路由功能和回放时延。双口与单口请比较同一试验条件；一个 bond 口或两个逻辑连接的数字不足以归因到双物理链路。[硬件命令、物理计数与验收条件](rh2d-multirail-field.md)
