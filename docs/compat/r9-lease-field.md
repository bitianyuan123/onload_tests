# R9 现场 Agent 完整任务 · R5 结束后接续验收与性能优化

你在独占的双机推理测试环境工作。A 是带 GPU 的计算节点，B 是历史 KV 的远端内存池。请独立完成 R9 的部署、正确性验证、物理路径证明、持续 decode 与生命周期性能分析、多轮代码优化、复测和本地归档。收到本任务即开始处理，不要只输出计划。

## 执行授权和 R5 交接

**在本次任务和独占环境内，唯一需要用户事先确认的动作是重启宿主机。** A、B 任一宿主机都适用。确实必须重启时说明受影响主机、原因、已排除的替代方案、保存点与恢复步骤，取得明确同意才重启。等待时继续所有不依赖重启的工作。停启 DataSystem、现场 provider、容器、进程或用户态服务不属于重启宿主机。

- 如果仍在 R5，先继续完成 R5 测试、优化、保留集复验和归档。新会话先只读检查进程、日志进度、工作区和任务归属，原会话在跑就避免重复启动。保存 R5 提交、脏补丁、构建产物摘要、环境、配置、命令、结论、未决项和恢复方法。在确认 R5 已结束并释放设备前，不切换它的分支，不改其配置、进程、服务或环境，不抢占压测资源。期间可准备隔离目录和阅读资料，自动检查完成状态。交接条件满足后立即进入 R9，不再询问。
- 已授权直接使用现有权限（含可用的 root/sudo）、定位现场参数、拉取源码、建工作树、安装依赖、构建和部署、调整本次环境配置、停启服务、配置 NUMA/IRQ 和 CPU 亲和性、采集 perf/SPE/BPF/ftrace、测试性故障注入、源码修复、重放、回滚、清理本次对象和本地归档。做好可恢复备份并记录改动。没有其他人工确认点。不中途询问“是否继续”“是否切换”“是否执行下一轮”。历史手册若提到等待确认，按本次授权执行。工具或平台硬限制如实记录，尝试允许的替代方法。单项受阻标 BLOCKED，继续能完成的组，最后回查。
- 仅使用合成数据。现场允许从指定仓库 clone/fetch/pull，禁止从现场传出任何文件、日志、数据、补丁、密钥或截图，禁止 push、上传、外部共享或开外网服务。只在现场受控目录保存。不要把配置秘密贴入回复。授权不改变数据边界。
- Xid、未知 DMA 完成、部分提交后失联、迟到写等故障先隔离相关连接、源租约、目的 GPU 区间及注册，按现场程序排空并确认，再恢复。不能确认时停止受影响路径，继续不依赖它的测试。不能依靠超时后盲目复用地址来完成验收。

## 一、固定代码和部署

先读 [本轮设计与开发机实测](r9-leases.md)、[UB/URMA 和 RH2D 重建](rh2d-environment.md)、[B089](urma-b089.md)、[多口实测](rh2d-multirail-field.md)、[原生多区间](r8-datasystem-native.md)、[精确寻址](r9-exact-reads.md)、[回放](rh2d-residency-field.md)、[归档](field-archive.md)。旧手册只取构建、硬件和工具细节，**提交、范围和授权以本页为准**。不要套用 hisparse-lab 的地址、默认关闭 URMA 的脚本或旧分支版本。

在两机查找既有 clone，缺失时从 `git@github.com:bitianyuan123/onload_tests.git`、`git@github.com:bitianyuan123/yuanrong-datasystem.git`、`git@github.com:bitianyuan123/vllm.git` 拉取。按实际路径设置 `ONLOAD_REPO DS_REPO VLLM_REPO`，都指向仓库根。`RUN_ROOT` 取新的绝对路径，`REMOTE` 默认 bty，clone 默认为 origin 时自行修正。以下命令按阶段执行，失败时保存上下文、诊断并继续，不能因 shell 退出而结束任务。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}"
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT"
branch=codex/hisparse-r9-compat
h9=4b4c973ad36a36827186aa70ba6681accb342406
v9=dc04679cddbfe6b9966956670a22ed2f51adc46f
flavor=${DS_FLAVOR:-b089}
case "$flavor" in
  b089) d9=0d7f0353c8870fad21423f55273389f60b22f1d4 ;;
  mainline) d9=adc5e55691079823cca0fc8b9b4f92bd64ba5ce4 ;;
  *) exit 2 ;;
esac
r9_checkout() {
  local src=$1 ref=$2 sha=$3 dest=$4 remote=${REMOTE:-bty}
  git -C "$src" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$src" fetch --no-tags "$remote" "refs/heads/$ref"
  git -C "$src" merge-base --is-ancestor "$sha" FETCH_HEAD
  git -C "$src" worktree add --detach "$dest" "$sha"
  test "$(git -C "$dest" rev-parse HEAD)" = "$sha"
}
r9_checkout "$ONLOAD_REPO" "$branch" "$h9" "$RUN_ROOT/onload"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
r9_checkout "$DS_REPO" "$branch-$flavor" "$d9" "$RUN_ROOT/ds"
if [[ -n "${VLLM_REPO:-}" ]]; then
  r9_checkout "$VLLM_REPO" "$branch" "$v9" "$RUN_ROOT/vllm"
fi
cd "$RUN_ROOT/onload"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

代码固定到上述 SHA，随后的文档提交由 `git archive` 单独提取到 `$RUN_ROOT/docs/compat`，避免读到旧 prompt。先复用现场已跑通的 openEuler、UB 驱动、UMDK、CUDA 和 GPU 驱动。B089 为优先验收版本，主线在独立目录用 `DS_FLAVOR=mainline` 重复，禁止混装 SDK、原生绑定、Worker 和 master。用实际进程加载路径和摘要核对版本。保留 R5 原始状态及其最佳配置作为独立参照，R9 同版内部先做开关消融，避免把升级整体收益归给单项优化。

在 A、B 现场建立独立私有配置，按现有服务自动发现变量。`A_ID B_ID` 是实际 Worker ID。`DS_BASE` 使用 local=A、owner=B、durable=false、足够大窗口和独立 namespace，保留 multirail 参数，无 host_cache，不锁定 owner ID、完整性、读策略和 packed 参数，由矩阵按路径注入。`DS_STAGED` 和 `DS_REQUIRED` 为相同拓扑的专用配置，分别固定 staged 与 required。`DS_LOCAL` 为 local=owner=A。`DS_B_LOCAL` 为 local=owner=B。配置中不要遗留错误的 expected_owner_id。`MANIFEST EVIDENCE_KEY` 按 `onload_tests/replay_evidence.py` 的真实部署字段生成，配对组使用同一密钥并留在现场。每组另记 B 服务配置和运行实例的摘要。

```bash
python3 -B - <<'PY'
import hisparse_onload, yr.datasystem.hisparse as sdk
print(hisparse_onload.__file__, sdk.__file__)
for key in ("acquire_scoped_sparse_reads", "shares_read_session", "acquire_cached_read_guard"):
    assert hasattr(sdk.HiSparseStore, key), key
PY
python3 -B -m pytest -q -rs onload_tests/test_r9_*.py \
  onload_tests/test_{owner_gather,owner_metadata,registered_transport,portable_onload_probe,residency_extensions,residency_matrix,residency_matched}.py
```

## 二、先证明传输与对象位置

1. 确认绑定设备、EID、物理口与 bond 的对应关系、A/B NUMA、IRQ、PCIe 实际速率和位宽、GPU 分配类型、URMA 与 CUDA 注册、内存和锁页限额。记录冷读前后 A/B 的对象位置，进程实际加载的 liburma 和设备 provider，Worker 传输日志及端口基线。分别验证本机 DS、B 独有冷源、A Worker 已缓存、进程内租约命中。配置开关、设备枚举和 SDK 物化字节都不能单独证明 URMA。
2. R5 可能只有单对象回调。先复用已验收的 GPU 导出/导入和可见性方案，在单口上核验主存写、GPU 子区间写、稀疏写。再测同口双连接、独立双 UDMA 和可用 bond。按手册设置 `DUAL_CONFIG RAIL_0 RAIL_1 RX_0 RX_1 COUNTER_UNIT_BYTES`。不具备双口时继续已通过的单口组。

```bash
probe=(--config "$DUAL_CONFIG" --out "$OUT/rails" --owner-id "$B_ID" --consumer-id "$A_ID"
       --run-id "$(python3 -c 'import uuid;print(uuid.uuid4().hex)')"
       --rail "$RAIL_0" --rail "$RAIL_1" --traffic-counter "$RX_0" --traffic-counter "$RX_1"
       --counter-unit-bytes "$COUNTER_UNIT_BYTES" --message-bytes 8388608 --total-depth 2)
python3 -B -m onload_tests.rail_probe_campaign plan "${probe[@]}"
python3 -B -m onload_tests.rail_probe_campaign run "${probe[@]}"
```

每个物理口按同一时窗记录 B TX/A RX、成功 WR/SGE、CQE、有效字节、目标不重叠并集和哨兵。required 必须证明目标是实际 GPU 分配、消费流可见，A 无数据面中转、无隐式 H2D、无 staged 回退。校验读回另计。软件同时在途与两口物理同时传输分别举证。原生路径若存在 UB.MEM 变体单列，不把它当作 URMA 必需条件。

3. 在 A 验原生精确区间读。两对象六段应返回 86 B，单键 259 段应返回 259 B 并按上限拆成两次请求。检查 A 未新增整页副本，另跑完整校验和整读正对照。实际值不符先查加载版本、拓扑、旧对象和回退。

```bash
HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 \
python3 -B -m onload_tests.exact_interval_probe --config "$DS_STAGED" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$OUT/exact-native.json"
```

## 三、定位 A、B 各自的本地 Get 与冷批开销

`r9_lease_probe` 只测 CPU 侧真实 SDK。务必传 `--config`，否则是 fixture。以下函数分别在 A 对本地与远端 staged、在 B 对 B 本地源执行。输出保存在各机现场私有目录，所有轮次使用新路径。第一轮 width=4，seed=917，24 步。之后扩大为 2/4/8/16/28/32/64，预算为 0、工作集一半、1 倍与 1.5 倍；宽度必须为偶数，预算最多两倍宽度。分别扫首触和二次准入。

```bash
r9_read_panel() {
  local side=$1 cfg=$2 label=$3 pattern split
  for pattern in mixed repeat shift; do
    for split in split grouped; do
      local opts=()
      if [[ $split = split ]]; then opts+=(--separate-scopes); fi
      python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" \
        --policy both --cache-pages 0 4 --pattern "$pattern" --steps 24 --seed 917 --width 4 \
        "${opts[@]}" --output "$OUT/$label-$pattern-$split.jsonl"
    done
  done
  python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" --policy exact \
    --rows 2 --pattern shift --steps 24 --width 4 --cache-pages 0 4 --output "$OUT/$label-slide.jsonl"
  if [[ $side = staged ]]; then
    python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side staged --policy exact \
      --rows 2 --range-union --pattern shift --steps 24 --width 4 --cache-pages 4 \
      --output "$OUT/$label-union.jsonl"
  fi
}
# A
r9_read_panel staged "$DS_LOCAL" local
r9_read_panel staged "$DS_STAGED" remote
# B 的独立 shell 中加载同一个函数后执行下一行
# r9_read_panel owner "$DS_B_LOCAL" owner
```

逐组核对 `status=VERIFIED`、同轨迹输入/输出摘要一致、窗口最终为零、私有键全部回收。mixed 对照的开发机参考值为拆分 96、聚合 24、整页租约 12、精准复用 3 次原生 Get。整页 12/24，精准 21/24 整步全热。shift 单行应能展示选区变化时命中下降。两行滑窗只取差集可能降低物化量却不减少冷调用，必须同时报 `partial_hits, fill_bytes, assemble_ns`。若实际偏离，查真实会话共享、窗口、部分读接口、批量上限、版本和对象位置，不为凑数调整计数。owner 探针没有执行设备 DMA。

在 A 本地和 B 本地分别做 B089 `--ipc shared` / `--ipc exclusive` 交错对照，先跑不带采样的重复轮，再单独跟踪等待。核对 Worker 独占连接活动和客户端实际路径。主线若没有该参数，按其真实 IPC 栈观测，绝不能把配置值当作已启用证明。下面每次只附着本次探针。

```bash
r9_wait_trial() {
  local side=$1 cfg=$2 ipc=$3 label=$4 syscall=futex
  local dest="$OUT/$label" pid i rc=0
  [[ $ipc != exclusive ]] || syscall=recvfrom
  mkdir "$dest"
  python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" --policy page \
    --width 4 --steps 1152 --pattern repeat --cache-pages 0 --separate-scopes --ipc "$ipc" \
    --diagnose-dir "$dest/trace" --output "$dest/run.jsonl" &
  pid=$!
  for i in $(seq 1 1200); do
    if [[ -f "$dest/trace/ready" ]] || ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [[ -f "$dest/trace/ready" ]] && kill -0 "$pid" 2>/dev/null; then
    python3 -B -m onload_tests.r9_wait capture --pid "$pid" --duration 1.4 \
      --stack-bytes 16384 --syscall "$syscall" --out "$dest/perf" || rc=$?
  else
    rc=77
  fi
  wait "$pid" || return $?
  if (( rc != 0 )); then return "$rc"; fi
  python3 -B -m onload_tests.r9_wait analyze --capture "$dest/perf" \
    --client "$dest/trace/client.jsonl" --out "$dest/review"
}
# A 执行
r9_wait_trial staged "$DS_LOCAL" shared a-shared
r9_wait_trial staged "$DS_LOCAL" exclusive a-exclusive
# B 执行
# r9_wait_trial owner "$DS_B_LOCAL" shared b-shared
# r9_wait_trial owner "$DS_B_LOCAL" exclusive b-exclusive
```

只用时钟、PID/TID、有效调用窗口、符号和配对完整的系统调用作直接归因。分别报告整轮和采样窗口的 >3 ms 样本分母、等待占比、调度和线程 CPU，核查 dropped/lost、边界截断、首次接收与后续读取。futex 位于 RecvConnReply 只证明线程等待回复，继续下钻到客户端发送/收件、Worker 接收排队、共享内存元数据与引用计数、序列化、唤醒和重新调度。需有同一请求标识或可核实时钟关联才分解跨进程时间。采样工具不可用时自行用对应 tracepoint 和用户态打点补证。

## 四、接通真实 B 端服务并固定 A/B 参数

`r9_lease_matrix` 生成三份 JSON。`policies.json` 由 A 的矩阵消费，`owner.json` 必须由 B 的现场服务读取，`workload.json` 供回放使用。两机可以本地各自生成同名同参文件，核对摘要。脚本不会远程配置 B。下面示例切换策略前必须换新目录。主实验使用增长模式，静态对照去掉 `--tail`。

```bash
profile=page-lease
trial="$OUT/settings-$profile"
python3 -B -m onload_tests.r9_lease_matrix "$profile" --out "$trial" \
  --budget 8388608 --reserve 1048576 --width 28 --tail 8388608
sha256sum "$trial"/*.json
export R9_OWNER_JSON="$trial/owner.json"
```

1. R5 的 provider 若只接受单页，在隔离工作树自行实现或补齐批量 `gather_device_batch` 的请求/回执转发、授权绑定、源区间注册和确认可见性。入口见 `hisparse_onload/owner_gather.py`、`registered_transport.py`、`owner_metadata.py` 与 `onload_tests/test_owner_gather.py`。A 使用 `rh2d_provider=multirail`，`rh2d_multirail.device_gather_limit=8` 起步，`HISPARSE_DIRECT_DEPTH=1`。每个独占 CQ 集合配置一个长期服务，禁止每批重建 reader、对象表和 LRU。
2. 下列为 B 端接线示例。将函数嵌入现场 provider，传入真实连接、鉴权函数和上限。每次换组先排空，退出旧会话，在干净环境启动新进程。保证无旧 HISPARSE 策略变量覆盖。由 B 的 `open_reader` 创建指向 B 本地 Worker 的 staged 读会话。私有 scope 从同一 reader 派生，保留各自独立的版本和授权；不得只按 key 伪造请求。R5 的历史 grant 不能直接复用。

```python
import json, os
from pathlib import Path
from hisparse_onload.owner_gather import OwnerGatherService
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.registered_transport import DataSystemPoolEndpoint
from hisparse_onload.sparse_reads import ReadPolicy

def start_owner(open_reader, limits, bind, claim, rails, transport_limits):
    p = json.loads(Path(os.environ["R9_OWNER_JSON"]).read_text())
    os.environ.update(p["env"])
    reader = open_reader(integrity_mode=p["integrity_mode"],
                         packed_intervals=p["env"]["HISPARSE_PACKED_INTERVALS"] == "1")
    table = OwnerMetadata()
    endpoint = DataSystemPoolEndpoint(limits, resolve_object=table, bind_registered_group=bind)
    service = OwnerGatherService(endpoint, rails, claim=claim, read_policy=ReadPolicy.from_env(),
                                 integrity_mode=p["integrity_mode"], **transport_limits, **p["service"])
    return reader, table, service
```

3. `transport_limits` 提供每 WR 字节上限 `max_wr_bytes`、`max_src_sge`、`queue_depth`、`max_source_bytes` 和与 A 一致的 `batch_limit`。保留已验证的 post_chain、零长度 CQE 约定及目标可见性规程。真实注册、claim 和 release 回调由站点绑定实现。B 只在可信准入或 commit 后 `table.install(scope_id, generation, store, refs, is_live=...)` 或 `table.append(token, refs)`。claim 在 B 本地查出对应的 `grant.owner_scopes`，只能包含该次授权的 token。不得相信客户端提交的对象列表或反序列化本机句柄。不存在可信授权材料时，不能用恒真回调绕过。
4. 必须打通删除前回调。替换旧页前先保证新页已提交并被授权，停用旧版本后执行 `table.discard(token, refs, timeout_s=...)`。结束请求先 `table.revoke(token, timeout_s=...)` 再删私有对象。共享页按最后逻辑引用回收。A 端前缀释放、B 端撤权、未决 CQ、未知释放、私有对象删除需各自有证据。每轮记录 `service.lease_stats()`，包括占用、峰值、active_borrows、releasing_bytes、quarantined_bytes。空闲时测 `service.trim_read_leases(0)`。确保所有请求和传输退出后执行 `service.close()`、`table.close()` 和 SDK 释放。停用服务仅靠进程退出不能证明回收正确。
5. A 的 `HISPARSE_REQUIRE_OWNER_METADATA=1` 和 `HISPARSE_REQUIRE_OWNER_LEASES=1` 是证据校验开关，不能启动 B 端缓存。确认两端完整性、read_policy 签名、协议和作用域一致。strict page 可为 v1，exact 或非 strict 使用 v2。若未走批量 owner 服务、只有历史单对象接口、没有完整授权或没有回执计数，记录该组受阻并继续修复；禁止以旧路径冒充新路径。

## 五、功能、故障与五路径对比

按 `page-batch → page-lease → exact-batch → exact-combined` 先跑 smoke。在 exact-batch 的 B 服务与 GPU 注册就绪后执行同轨迹校验。使用两个专用配置，避免在无缓存正对照中继承其他策略。环境变量只影响下方子进程。

```bash
(
  export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
  export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
  unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
  unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
  for mode in staged required; do
    file="$DS_STAGED"
    if [[ $mode = required ]]; then file="$DS_REQUIRED"; fi
    python3 -B -m onload_tests.portable_onload_probe --config "$file" --mode "$mode" \
      --device cuda --pattern mixed --seed 1 --objects 4 --fanout 2 --ranges 3 \
      --page-rows 64 --row-bytes 576 --warmup 16 --steps 128 > "$OUT/check-$mode.json"
  done
  python3 - "$OUT" <<'PY'
from pathlib import Path
import sys,json
data = [json.loads((Path(sys.argv[1])/("check-"+k+".json")).read_text()) for k in ("staged","required")]
assert len({d["output_sha256"] for d in data}) == 1
for d in data:
    assert d["all_hit_unchanged"] and d["cleanup"] == "purged"
    assert d["unique_source_bytes"] == 128*9216 and d["selected_bytes"] == 128*13824
    print(d["cold_group_bytes"], d["planned_source_bytes"], d["measured_source_bytes"])
PY
)
```

- 用 vLLM R9 的 `tests/v1/kv_connector/unit/test_hisparse_*.py` 与实际 connector 执行前缀共享、授权撤销和新行写回。覆盖 source/indexer 多角色、连续前缀、共享者取消、最后读者、部分失败重试、私有尾页 CoW、异步封页和读取旧版本。用例与入口见 [框架手册](residency-r9-field.md)，仅取测试部分。验证每步先判 HBM 命中，只补缺行，同步完成后消费。无 miss 时无提交。验证 prefill 一次、decode 每步每层仅新增一行，区分逻辑新增量、读基页、整页封存、发布和回收。不能以重复发布历史冒充持续 decode。
- 在独立合成对象上验证异租户、旧代次、错误 offset/长度、短读、分块损坏、配置错配、重复目标、同一源多扇出、冷热顺序颠倒、窗口不足、trim 与撤权并发、单路失败、部分 post、乱序 CQE、超时迟到、释放未知。检查失败没有污染 HBM 可见映射，没有双释放。标准模式的静默数据错误由独立 oracle 发现，strict 的损坏必须在读取阶段被拒绝。结合真实硬件与可控 mock 分开记录。每次压测后检查 SDK 窗口、已退役条目、未完成 seal、连接、注册、读租约和残留键。
- 保存 R5 最佳配置，在新部署复测同语义基线。R9 使用相同轨迹、布局、种子、写回、完整性、散热、绑核和总资源额度。全 HBM、本地框架原生 pinned、DS-local、远端 staged、远端 required 共五条。staged 双注册、混合缓存、bond、模拟 pinned 等单列。实际 vLLM pinned 依赖已编译原生算子和对齐的线性行。缺失时先自行构建，代理成绩不能改名。

| 生成器 profile | 核验目的 |
|---|---|
| `page-split / page-batch` | strict 全页按 scope 拆分或合并。观察 SDK 调用、冷批宽度和实际物化 |
| `page-copy / page-lease / page-second` | 相对 page-batch，A 比副本、整页租约、二次准入。B 在后两组分别使用首触与二次租约 |
| `page-standard / exact-batch` | 完整性一致时改变读取粒度，保持聚合 |
| `exact-split / exact-batch` | 精确模式冷读聚合，预算为零 |
| `exact-selection / exact-union` | A 单选区副本对差集，B 无缓存，区分物化、重组与 H2D |
| `exact-owner / exact-combined` | 前者只在 B 留源租约。后者 staged 用 A 差集，required 用 B 源租约。两路径分别运行 |
| `exact-strict` | 256 B 验证块对照。检查实际索引、校验覆盖、额外元数据和对齐放大 |

以同一路径跨 profile 的配对结果判断单项收益。`--group strategy` 接受不同策略，不能直接归因传输介质。纯路径对照另用 `residency_matched --group path` 的相同策略，禁用双端缓存与特殊优化，在 B 恢复相同读策略和完整性。为每个 profile 重新生成配置并排空切换 B，不能把 A 的 JSON 轮换当成 B 的开关已生效。按 B 导出的运行配置、原生计数和回执验证激活，尤其是读租约开关为零的对照组也要检查。

```bash
r9_five() {
  local settings=$1 case_name=$2 rounds=$3 label=$4
  shift 4
  local args=(--case "$case_name" --five --group strategy --rounds "$rounds"
              --workload "$settings/workload.json" --policies "$settings/policies.json")
  python3 -B -m onload_tests.residency_matched plan "${args[@]}" "$@" > "$OUT/$label-plan.json"
  python3 -B -m onload_tests.residency_matched run "${args[@]}" "$@" \
    --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
    --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
    --out "$OUT/$label" > "$OUT/$label-review.json"
}
# trial、profile 与 B 正在运行的策略一致
r9_five "$trial" smoke 1 "$profile-smoke"
r9_five "$trial" origin 1 "$profile-diag" --diagnostic --system-interval-ms 50
python3 -B -m onload_tests.residency_breakdown --out "$OUT/$profile-diag" > "$OUT/$profile-stages.json"
python3 -B -m onload_tests.replay_diagnose --result "$OUT/$profile-diag/r1-staged.json" \
  --trace "$OUT/$profile-diag/r1-staged.jsonl" --metric itl --limit 10 > "$OUT/$profile-slow.txt"
r9_five "$trial" origin 5 "$profile-clean"
python3 -B -m onload_tests.residency_matched compare --group strategy \
  --out "$OUT/$profile-clean" > "$OUT/$profile-recheck.json"
```

没有 required 或 pinned 时继续用 `onload_tests.residency_matrix plan/run --arms hbm,ds-local,staged` 做子集，按实际可用项增减，使用相同参数并移除 `--five --group strategy`。通过后再补齐正式对比。将诊断、短跑、代理、全热未覆盖冷读、无足够样本和无物理证据的结果单列。`LOGICAL_CHECKS_PASSED` 只能说明逻辑核验，`EXPLORATORY_ONLY` 不能作为正式胜出结论。

## 六、负载、时延和优化闭环

1. **真实访问特征。** 小规模先逐一改变参数，针对交叉点做组合。页 16/64/256 行，连续、padded、head-major、plane-major、split-kv 及独立 C4；FP16/BF16，改变 heads、head_dim、有效载荷和每页选区数。C4 用 `r9_lease_probe` 与 `staged_c4_probe`，后者的 GPU 用法见 [staged 手册](r9-staged-field.md)。多步回放覆盖短长上下文、每层 miss 数、TopK、并发请求、batch、层数、前缀共享率、均匀/热点/滑动/受控访问。固定 HBM 热槽和有效行，分别比低复用、稳定热点、相邻部分重叠和突发换热点。用实际 hit/miss 计数确认命中，不能把零 miss 当成缓存全热。改变 page_rows、层数或并行度时按 `page_bytes × layers × active_requests` 至少预留一轮完整尾页，历史按页对齐。
2. **容量临界点。** 独立限制 A 可用 DRAM，计入进程、Worker、副本、SDK 窗口、锁页、尾页和在途临时区，保留系统空间。先测准入和回收，再逐步扩大至每请求 ≥10 GiB、总 KV 超出 A 预算。先用 `residency_matrix plan --case capacity` 估算，必要时调整形状、请求数和并发。比较同一请求到达流下可驻留的小 batch 本地 pinned 排队执行、DS-local、远端 staged 和 required 更高并发。HBM 或本地装不下时标不可行，另给可比交集。按单请求 KV、总 KV、并行度、工作集/预算、miss 数与 payload 给出 p99、吞吐、排队拐点。禁止用真实 OOM 作为基准。
3. **三种分母。** 分开报告历史构建、一次发布、准入、首步、增量写回、释放与清理的完整生命周期；预热后持续 decode 的每层、每步、请求级 ITL 和有效 tokens/s；纯读阶段的批耗时与 CPU。模型层、attention、流水重叠和写回单列。仅真实模型且有到达、首 token 和逐 token 时间戳时称 TTFT/TPOT。回放给代理值及定义，不能直接从层 p99 相加估算请求 p99。
4. **因果拆解。** 按请求/步/层/批追踪 HBM 判定、规划、查版本、借用、冷读入队/服务、校验、拼装、A→B RPC、授权、绑定、WR/SGE、doorbell、CQE 聚合、可见性、H2D、attention、新行和封页。累计值与关键路径分开，嵌套 RPC 不重复相加。以 `steady_read_staged_cache_{full_hit_batches,batches}` 和 `steady_owner_lease_{full_hit_batches,batches}` 计算 A、B 实际子批全热率。另按同一层所有子批重算整层全热率，缺事件时在现场补打点。报告每批冷键数直方图、零 Get 比例、每冷批实际 Get 次数、合并前后组数、部分命中字节、物化/去重需求、有效 GPU 字节、CPU/行和驻留峰值。B 全热仍付控制 RPC 与设备写，`owner_cached_bytes` 按逻辑页计，`owner_lease_hit_bytes` 是命中视图长度，可因扇出重复累计；物理占用取 B 的 `lease_stats`。结合 B 原生统计判断是否每批都去 Worker。
5. **系统归因。** 双端进程和关键线程分别测 perf stat 的 cycles/instructions、cache miss、context switches、迁核；perf record/report/annotate 定位函数和指令；Arm SPE 聚合访存延迟、数据源、NUMA 和代码归属；BPF/ftrace 采 syscall、sched_wakeup/switch、runqueue、IRQ、futex 与等待。CUDA event 或可用系统时间线区分 CPU 提交、GPU 开始/结束和同步。所有路径的共同周期长尾先与 HBM/no-op、CPU/IRQ 布局、GPU 时钟、后台任务和热降频交叉验证。单独诊断轮记录采样损失和探针扰动；正式轮关闭重探针。
6. **每轮自己优化。** 固定最初基线、当前最佳和独立留出种子。先做 A/A，轮换 A/B 与 B/A，样本不足时扩大 requests、steps 和独立批数。每个候选至少 3 轮，决选 5 轮，每轮稳态层、独立 batch、ITL 各至少 1,000 个有效样本，给逐轮中位数、p95/p99、最大值、配对差、波动和置信区间。检查工具 CV、正确性、物理证据和资源门槛。禁止汇总不同轨迹或把诊断轮混进干净轮。
7. **持续迭代。** 按证据选瓶颈，先写预测与反证条件，再改代码并补回归、故障测试、独立复测。冷调用多就查 scope 共享、窗口拆批与 Worker 排队。物化过高就查区间、校验对齐和选区重用。重组代价高就测试旁路及容量。全热仍慢就看授权、注册、H2D、CQ 等待和提交线程。进一步比较队深、WR/SGE/CQE 聚合、NUMA、唤醒、批量和异步封页。不得削弱授权、校验契约、完成和回收条件换取数字。保留超过噪声且无明显正确性、容量、吞吐、长尾或 CPU 退化的修改，更新当前最佳；否则记录负结果并回滚自己的候选。重新找下一瓶颈，不在首个改进处停止。有效方向穷尽或连续独立复测无法改善时，在干净基线上按顺序重放保留补丁、复测留出集，核验恢复步骤。

## 七、仅在现场归档并汇报

A、B 和所有实验合并后，**最终交付最多 50 个 UTF-8 纯文本文件，每个最多 5,000 行，每行最多 16 KiB**。中间原始数据只在现场私有临时区。不得归档二进制、perf.data、原始 trace、压缩包、编码二进制、地址、密钥、完整环境、可还原对象、原始业务数据。先用 [field_archive](field-archive.md) 做 plan/build/verify，给本轮探针、补丁和负结果预留文件名额，再核对整个交付目录。不可通过超长行、分目录或多包规避总限制。

至少保留版本与变更摘要、可复现命令、环境和配置差异、覆盖/缺测表、回收证据、物理链路、分组逐轮结果、样本量与分位数、直方图、Top 慢样本及普通随机对照、分段与关键路径、热点函数/指令偏移、SPE 分类、等待和调度栈、丢样与时间关联质量、优化假设/反证/复测、原始输入摘要、干净基线可重放的脱敏文本补丁与撤销顺序。汇报中说明 R5 是否完整保存、两模式和各物理口通过情况、最佳策略的适用区间、内存/回收与性能代价、仍受阻的项及归档核查结果。不要传输任何文件，也不要要求用户手工执行下一轮。
