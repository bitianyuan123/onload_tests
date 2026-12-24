# 现场 Agent 任务 · B089 的物理预绑定、持续冷读和封页验收

请独立完成环境核对、正确性、对照测试、瓶颈定位、编码优化、回归和本地归档。**只构建、部署、测试 B089。禁止拉取、构建或复测 DataSystem 主线。** 建议新会话独立执行。旧版 NR 已做完，本轮使用当前 P/D 分支。先读同目录[物理授权和紧凑页表](pd-grants.md)、[请求交接和代码路径](pd-runtime.md)、[现场基线复核和验收指标](pd-results.md)，再读两框架各自的 P/D 小节。当前任务优先级高于历史文档中的测试步骤。

目标是 D 持有可移植的请求逻辑页表，主 KV 按真实缺行精准补齐，P 退役后 D 仍能读。确认原池授权、代理读与直读、批量提交、GPU 映射、尾页 CoW、失败屏蔽和可回收性。使用框架进程内 DS SDK 与 A/B Worker。不得启动 Lab 独立 owner 或 issuer，不使用 RH2D。热读免控制 RPC 仅要求有效授权下的 Client 直读。不能拿适配层回放替代双进程交接或模型端到端证明。

## 1　固定版本，隔离部署

先查本机 NR 的脚本、日志、虚拟环境和依赖缓存，不复用旧二进制作为本轮实现。确认现有服务、端口、CPU、NUMA、锁页限制、GPU、UB/EID 与 Worker 归属。仅操作获准的专用实例。不要重启他人服务，不修改系统驱动、固件、全机调度策略或原有环境。未批准整段授权时跳过 Client 并记录原因，继续代理和普通路径。禁止将凭据、配置、ticket、地址或真实业务数据写入交付目录。

```bash
set -euo pipefail
umask 077
export WORK=$(mktemp -d "$PWD/hs-pd.XXXXXXXX")
export ONLOAD="$WORK/onload_tests" VLLM="$WORK/vllm" SGLANG="$WORK/sglang"
export LAB="$WORK/hisparse-lab" DS_B089="$WORK/ds-b089" RUN="$WORK/run"
mkdir "$RUN"
git clone --single-branch --branch codex/hisparse-pd-snapshot \
  https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export GUIDE="$ONLOAD/docs/compat/native-read" PD="$ONLOAD/docs/compat/pd-snapshot"
git -C "$ONLOAD" rev-parse HEAD
bash "$PD/checkout.sh" "$WORK"
```

若任务附有 onload_tests 固定 SHA，先在新检出中核对并切到该 SHA。配套版本由 `$PD/checkout.sh` 固定。使用 HTTPS。记录五个仓库 SHA、工作树、构建参数、加载模块位置及库哈希。现场新目录不得删除上一轮基线。保留旧软件和旧原始结果供同机交替对照。控制协议新增 session sequence、PREPARE、DROP/TRIM 与 commit_grant。A、B 及全部 Python 和 C++ 客户端必须同时更新。核对实际加载的 so 与 worker 哈希，旧版本混用立即停止。

- 使用现场已验证的 `DS_LOCAL_LIBS_DIR/opensource_third_party` 离线依赖和 cp311 环境。构建入口 `cd "$DS_B089" && bash build.sh -M on -T on -X off -P on -j 2 -i on`。优先沿用已跑通的 B089 构建命令与链接依赖。先看可用内存和磁盘，再决定并发。确认 Worker 可执行文件在对应的 `site-packages/yr/datasystem/datasystem_worker`。
- A 为 GPU 推理侧，B 为数据侧。沿用批准的隔离目录服务、认证、端口与启动参数，B089 用 `--etcd_address`。A/B 加 `--enable_urma=true --urma_register_whole_arena=true --native_read_pool_mb=1024`，容量按资源调整。B 只有在单一专用信任域获批后才启用 `--native_read_trusted_client=true`。保留一轮关闭授权的拒绝验证。确认 A 允许共享内存，B 真正持有对象。
- **两个 Worker 和所有 Client 进程都要显式设置正确的 `DS_UB_DEV_NAME`**。从本机工具查设备，验证实际 EID，避免占位 EBID 与导入超时。先验证真实物理主机间 host→host READ。对齐两端时钟，记录单调时钟与墙钟锚点。多口只在已有可用拓扑上执行，记录每个端口的计数差。
- vLLM 和 SGLang 各自使用干净兼容环境。每次切换框架都重新设置以下变量并检查导入源。SGLang 使用 `FRAMEWORK=sglang` 和 `HS_NATIVE_FRAMEWORK_ROOT="$SGLANG/python"`，vLLM 使用源码检出及匹配的本机扩展。清理旧 `HISPARSE_LAB_*` 覆盖，禁止假成功。

```bash
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export FRAMEWORK=vllm HS_NATIVE_FRAMEWORK_ROOT="$VLLM"
export HS_NATIVE_ONLOAD_ROOT="$ONLOAD"
export HS_NATIVE_SDK_ROOT="$(python -c 'import yr.datasystem as d,pathlib;print(pathlib.Path(d.__file__).resolve().parents[2])')"
export BUILD="$RUN/build-$FRAMEWORK"
cmake -S "$ONLOAD/hisparse_onload/native" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_CUDA=ON -DHISPARSE_WITH_INDEXER=ON -DHISPARSE_WITH_LAB_FIXTURES=OFF \
  -DCMAKE_CUDA_ARCHITECTURES=89 -DPython3_EXECUTABLE="$(command -v python)"
cmake --build "$BUILD" --parallel 2
ctest --test-dir "$BUILD" --output-on-failure
export HISPARSE_OPS_LIBRARY="$BUILD/libhisparse_copy.so"
export PYTHONPATH="$BUILD:$HS_NATIVE_FRAMEWORK_ROOT:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
python -c 'from yr.datasystem.hisparse import HiSparseStore as S; print(S.publish_request, S.claim_request)'
python "$GUIDE/test_matrix.py"
PYTHONPATH="$LAB/scripts:$PYTHONPATH" python "$PD/test_summarize.py"
```

GPU 架构 89 对应 4090D。根据实际设备调整。若依赖或模型不可用，逐个记录未执行原因，继续独立项目，不可把跳过写成通过。

## 2　配置和首轮验收

在现场创建仅本人可读的 `$RUN/base.json`。按 NR 原认证方式设置连接选项和实际端点，使用独立 namespace。示例不含真实环境信息。

```json
{
  "backend": "datasystem",
  "local": {"host": "WORKER_A", "port": 31501},
  "owner": {"host": "WORKER_B", "port": 31501},
  "namespace": "dedicated-pd",
  "window_bytes": 8388608,
  "client_options": {"fast_transport_mem_size": 268435456},
  "integrity_mode": "standard",
  "rh2d_mode": "staged",
  "durable": false,
  "packed_intervals": true,
  "native_read_trusted": false
}
```

```bash
export CONFIG="$RUN/base.json"
export HISPARSE_PROFILE=1 HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact
export HISPARSE_PACKED_INTERVALS=1 HISPARSE_PACKED_SINGLETONS=1
export HISPARSE_DS_MAP_BYTES=0 HISPARSE_DS_MAP_REQUIRED=0 HISPARSE_RANGE_CACHE_BYTES=0
export HISPARSE_PRIVATE_TAIL_BYTES=0 HISPARSE_ASYNC_SEAL_DEPTH=0
export DS_NATIVE_READ_WINDOW_KEYS=4096 DS_NATIVE_READ_CHAIN=32
export DS_NATIVE_READ_PIPELINE=1 DS_NATIVE_READ_GROUP_WAIT=1 DS_NATIVE_READ_DST_SGE=1
export DS_NATIVE_READ_REQUIRE_REGISTERED=0
trusted=()
# 已得到专用环境授权并完成拒绝对照后，设置 trusted=(--trusted-client)
native_matrix() {
    local phase="$1" name="$2"
    shift 2
    python "$GUIDE/run_matrix.py" "$phase" --lab "$LAB" --config "$CONFIG" \
      --framework "$FRAMEWORK" --output "$RUN/$FRAMEWORK-$name" "${trusted[@]}" "$@"
}
native_matrix probe protocol
native_matrix smoke strict --requests 4
python "$PD/probe_pd.py" --config "$CONFIG" --mode worker --output "$RUN/$FRAMEWORK-pd-worker.json"
if (( ${#trusted[@]} )); then
    python "$PD/probe_pd.py" --config "$CONFIG" --mode client --trusted-client \
      --output "$RUN/$FRAMEWORK-pd-client.json"
fi
```

每次换配置使用新后缀。先验未授权和禁池的明确拒绝，再在隔离 B 启用授权后重跑完整三组。需要 `native_read_trusted=true` 的配置仅由脚本为获批 Client 生成。不要让未批准路径悄悄走 off。故障测试不要只调小窗口。至少连续访问超过窗口容量的不同键，确认 rotations 和 releases 增加，再读第一批键并核对重新绑定。检查 probe 热 3 批数据 1,752 B，Client 热提交 0 RPC，worker 共 3 次。双进程探针使用四个独立私有域，P 完成 `finish_request` 后 D 才开始访问。冷批单列，热 128 批应有 1,024 个区间、299,008 B，授权窗口足够时热 bind=0，worker RPC=128、client=0。每批逐字节校验，完成数与 WR 一致。此探针同机两个 Python 进程连接真实双 Worker，无 GPU。

## 3　连续首次触页与封页回授

先运行一次双进程冷页探针。`base.json` 只放公共参数，`integrity_mode="standard"`、`native_read_trusted=false`。实际测试由脚本派生，不要在公共配置里写 `native_commit_bind=true`。指向同一套隔离 B089 Worker，确保 P 与 D 的两个进程各自有可见 UB 设备。脚本不启动额外的服务。

```bash
python "$PD/test_run_cold.py"
python "$PD/run_cold.py" --config "$CONFIG" --steps 128 --rounds 1 \
    --output "$RUN/$FRAMEWORK-cold-smoke" "${trusted[@]}"
python "$PD/run_cold.py" --config "$CONFIG" --steps 128 --rounds 3 \
    --output "$RUN/$FRAMEWORK-cold-pairs" "${trusted[@]}"
```

相同环境、端点和 SDK 的两框架可共用这组纯 DS 数据。未批准直读时只跑两组 Worker。批准后用 `trusted=(--trusted-client)`，新目录重跑全部七组。每次从新进程、全新命名空间开始。P 发布 129 个 37,440 B 的 C4 私有对象，D 先领取、接管、准备、ACK，P 退役后每步读第 0 页和一个从未读过的历史页。第 64、128 步另提交一个完整私有页并在同批读回。这里直接生成整页用于隔离提交成本，逐行追加另由框架用例验证。

| 128 步精确读 | 准备历史键 | 读阶段新增绑定键 | 读阶段 NativeReadRpc |
|---|---:|---:|---:|
| worker lazy / all | 0 / 129 | 131 / 2 | 128 / 128 |
| client lazy JSON / compact | 0 | 131 | 128 |
| client prefetch 32 页 | 32 | 99 | 97 |
| client all | 129 | 2 | 2 |
| client all 加写回授权 | 129 | 0 | 0 |

以上是正常无轮换、无故障的验收值。每组应完成 128 批、258 行、516 区间、150,672 B，内容摘要相同。默认工作集需至少 131 键、4,904,640 B 的来源空间，另留运行余量。检查 `wrs=completed`，记录 `posts / completion_groups / dst_sges`。全部释放后应为 `held_keys=grant_sets=resident_keys=pending_drops=0`、`dropped_keys=131`，再有一次关闭会话的控制调用。禁止用会话关闭后的清零代替增量回收证明。阻断时保留失败目录，记录失败阶段，修复后在新目录复测。

- `summary.jsonl` 每行对应一次独立运行，含顺序、轮次、原始文件名、相同模式 lazy compact 基线和差值。首轮正序，次轮逆序，之后轮换起点。若有差异再加两轮独立确认。逐轮报告普通读、边界读、写、释放和准入。每次仅两次封页，给出两个原始点及相邻步骤。样本足够再讨论边界 p99。
- `read_wall_ns` 包围 SDK 批读，排除字节比对和 `lease_release_ns`。`accounted_ns` 仅合计 D 的准入、循环读、释放读窗口、两次写和最终关闭。P 的 `publish_ns` 单列，不含生产历史页的时间。另采样 P 退役、真正引擎调度和 attention。禁止把这些合计时间命名为 TTFT/TPOT。
- 单独对比 `pre / after / released / closed`。`rpc_calls` 只计 NativeReadRpc。拆开 `prepare_rpc_calls / bind_rpc_calls / read_rpc_calls / trim_rpc_calls / drop_rpc_calls / close_rpc_calls`。Worker 仍有 A→目录、A→B、连接重建、SHM 队列或异步 `DecreaseWorkerRef`。用 A/B 端记录核对，脚本的 Worker refreshes 留空。Client 需核对 `refreshes`、设备首注册和是否绕过 A。`seal_*` 来自写前后原生计数差。两次写各需 `commit_bind_installed=1`、`commit_bind_verified_bytes=37440`，无额外 BIND、DROP 或未确认项。另列 Publish、intent、receipt、普通确认 Get、连接预热和锁等待。
- 补充小窗口、预算不足和拒绝授权实验。`all` 超出容量应在 ACK 前失败，保留原请求。`prefetch` 预留按需键和新封页空间。共享同一公共页的两请求交替释放，检查第一个读者退出时另一读者能继续读取，最后一个退出才 DROP。对比封页回授拒绝、回复丢失、重复提交与首读重绑。禁止将 commit 成功但未安装授权的条目当成已授权，更不能换 op_id 重写。

## 4　真实框架和故障矩阵

每个框架都在自己的环境运行以下命令。先确定 `$FRAMEWORK`、`$PYTHONPATH`、SDK、`trusted` 来自本轮的正确配置。只往 store JSON 写 SDK 参数。独立的 P/D 服务配置中让 P 关闭写回授权，D 启用所测策略。脚本中的真实端点测试会在 P 侧关闭回授。

```bash
unset HS_NATIVE_SDK HISPARSE_PD_SDK_ROOT
(
export HISPARSE_PRIVATE_TAIL_BYTES=1048576 HISPARSE_ASYNC_SEAL_DEPTH=2
export HISPARSE_MERGE_TAILS=1 HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact
export HISPARSE_PROFILE=1
cases=(worker-lazy worker-all)
if (( ${#trusted[@]} )); then
    cases+=(client-lazy client-prefetch client-all client-bind)
fi
for case_name in "${cases[@]}"; do
    export CASE="$case_name" FIELD_CONFIG="$RUN/$FRAMEWORK-$case_name.json"
    python - <<'PY'
import json,os,uuid
from pathlib import Path
c=json.loads(Path(os.environ["CONFIG"]).read_text())
mode,policy=os.environ["CASE"].split("-")
c.update(native_read_mode=mode,native_read_trusted=mode=="client",
         native_read_prebind="all" if policy=="bind" else policy,
         native_read_prebind_bytes=32*37376 if policy=="prefetch" else 0,
         native_commit_bind=policy=="bind",request_index_format="compact",
         profile=True,namespace="pd-"+uuid.uuid4().hex)
with open(os.environ["FIELD_CONFIG"],"x") as f:
    json.dump(c,f)
PY
    if [[ "$FRAMEWORK" = vllm ]]; then
        (cd "$VLLM" && HISPARSE_PD_CONFIG="$FIELD_CONFIG" HISPARSE_TEST_DEVICE=cuda \
          python -m pytest --noconftest -q -s tests/v1/kv_connector/unit/test_hisparse_pd.py \
          -k 'connector_request_handoff or pd_grants_cold_and_seal')
    else
        (cd "$SGLANG" && HISPARSE_DS_CONFIG="$FIELD_CONFIG" \
          python test/manual/mem_cache/test_hisparse_datasystem_cpu.py -k test_pd_adopt_live_workers)
    fi
done
)
```

两个真实框架定向测试都使用 128 个历史页，每页 64 × 584 B。按 `(37*i)%128` 扫过历史，同时追加当前行。核对 128 批、257 行、两次封页，记录 `admitted / decoded / released`。Client 全量预绑加写回授权组应无新增 READ 或 BIND RPC。核对日志确实加载 B089、没有回退到替身。这组强制排空和逐字节核验只用于正确性。另跑独立计时组，检查 63/64/65、127/128/129 和异步排空前后的时延。比较 `HISPARSE_MERGE_TAILS=0/1`、尾页预算 0/1 MiB、异步深度 0/2，保持其他条件固定，冻结源页与追加场景分开报告。


- vLLM 参照 `docs/design/hisparse.md` 末节。实际调用 Connector、Scheduler、KVCacheManager、Coordinator、PrefixWorker、SourceLayer。以上测试在同一进程打开两个 DS 连接，源页走真实设备。另执行该文件全部 CPU 用例，并复核设备专用的 `test_external_prefix_rejects_lazy_mirror_on_startup`、`test_residency_updates_persist_by_state_row`。有合适模型时，P、D 分进程，单 rank 文本 MLA，联合页源、staged、eager mirror、加载失败 fail、`hisparse_pd=true`。P 用独立票据与 `max_tokens=1`。D 接收原样回执和已生成首 token，检查无重复、无漏行，生成 128 步，对照单实例确定性输出。
- SGLang 按 `test/manual/mem_cache/README.hisparse-native.md` 的 disaggregation 配置。上面 live_workers 测试为真实 DS 与 CPU 张量。另在可用的双引擎上对比 `copy/adopt`，保持既有 NIXL 或 Mooncake 交换辅助信息，单 rank CUDA DSA、不启用 Graph 或 draft。验证页对齐时原生空包、非对齐时至多一页兼容流量。日志只记录角色、字节和匿名样本号。
- 两者分别测首尾长度 1、63、64、65、214 及真实页宽前后边界，全部私有、公共加私有、全本地、一页多别名。检查末页有效位、indexer、CoW 首写和持续追加。P 退役后 D 仍可读，D 关闭后私有对象消失、公共仍可复用。无可运行模型时保留适配、交接和双机设备测量，禁止把它命名为真实 TTFT/TPOT。
- 测两个 D 竞争、取消与领取竞争、过期代次、跨作用域越权、索引缺片和损坏、ACK 响应丢失、D 失联、部分投递、错序/缺失 CQE、超时和 Worker 重启。危险故障用隔离实例或受控测试替身，明确区分。不能以超时判定可释放。禁止自动清理不确定读者，不能通过关闭校验或吞掉错误提高成绩。

## 5　配对复测与性能归因

每个框架单独执行以下矩阵。`off` 是常规 DS 远端读，不能代表全 HBM 或框架 pinned。先确认各路径 strict 完成，再执行每组 3 次顺序轮换、每次 128 步、前 8 步预热的 light 回放。核对同轨迹、同输出、相同追加数和选中行字节。每个分支单独记录准入、首读、稳态、边界追加和最终回收。两框架间不混算。

```bash
native_matrix paired frozen --writeback frozen --requests 4
native_matrix paired append --writeback append --requests 4
native_matrix rollover boundary --requests 2
(
    export HISPARSE_DS_MAP_BYTES=67108864 HISPARSE_DS_MAP_REQUIRED=1
    export HISPARSE_MAX_PINNED_BYTES=134217728
    native_matrix smoke mapped-strict --native-only
    native_matrix paired mapped --native-only --writeback frozen --requests 4
    native_matrix paired mapped-append --native-only --writeback append --requests 4
    for r in 1 16; do
        native_matrix paired "mapped-r$r" --native-only --writeback frozen --requests "$r"
    done
)
python "$PD/summarize.py" --lab "$LAB" "$RUN/$FRAMEWORK-frozen" "$RUN/$FRAMEWORK-append" \
  "$RUN/$FRAMEWORK-mapped" "$RUN/$FRAMEWORK-mapped-append" \
  "$RUN/$FRAMEWORK-mapped-r1" "$RUN/$FRAMEWORK-mapped-r16" > "$RUN/$FRAMEWORK-summary.jsonl"
```

比较旧 NR 与本次代码时固定依赖、工作负载、CPU/GPU 亲和性和预热。旧结果只能给出参考量级。保留同机旧版原始对照组，若旧环境不可用，报告同一新版本各开关的配对差值。`summarize.py` 校验每个目录内的模式、步骤、输出和计时恒等式，跨目录比较仍要检查 trace、warmup、样本签名与环境。未授权直读时只报告已运行路径。若加入 HBM、框架原生 pinned、本机 DS，请先实现同轨迹同边界的计时，另列结果。

按以下顺序做单变量实验。先短测，筛出潜在收益后重做独立配对。每轮新建目录。`DS_NATIVE_READ_*` 在实际发起 READ 的进程设置，代理路径切换参数需重新启动获准的独立 A Worker，Client 路径重新启动推理进程。用计数证实开关生效。

| 顺序 | 对照 | 判据 |
|---|---|---|
| 1 | 映射关闭与 64 MiB。固定预算调 `HISPARSE_DS_MAP_STRIDE_BYTES=65536 / 1048576` | 首次与复用分别统计。检查注册、命中、淘汰、CPU 拷贝次数、锁页峰值、是否退回普通路径。不要同时开启 RANGE_CACHE |
| 2 | `DS_NATIVE_READ_REQUIRE_REGISTERED=0 / 1` | 先完成常规对照。严格要求下缺注册应明确失败。分别证明 B 源段、A 目标段 URMA 注册与 A CUDA 映射。区分首次注册与热读，不能仅凭一个配置声称全程零复制 |
| 3 | `DS_NATIVE_READ_GROUP_WAIT=0 / 1`，`DS_NATIVE_READ_PIPELINE=1 / 2 / 4`，`DS_NATIVE_READ_CHAIN=8 / 16 / 32` | 在相同字节数、区间数下比较 posts、WR、完成数、组等待次数、CPU 和尾时延。组等待仍逐条消费 CQE |
| 4 | `DS_NATIVE_READ_DST_SGE=1 / 2 / 4 / 6` | 分别构造连续远端源配离散目的、非连续远端源。比较 dst_sges/wrs、字节和输出。不得跨空洞读取，不能把多个不连续源塞进仅消费首源的 provider |
| 5 | 真实追加和批读压力 | append 固定追加频率，单独对比同步与异步封页，检查第 64 行前后、背压和最终排空。改变冷热、同页密度、miss 数、请求数与授权窗口，报告每次新授权的代价 |

P/D 准入还需测索引大小随页数、层数和 rank 的增长，分别给出发布、领取、构造本地表、ACK、P 退役的耗时和 DS 写入字节。对比 copy 与 adopt，区分主 KV、新写的索引、辅助状态和尾页流量。保留能证实没有重新发布主 KV 的对象身份与字节计数，使用不可逆匿名编号。记录每步请求索引读取次数、bind/hit/rotation、RPC、实际 transfer 字节、区间数、目标行数、WR、posts 与 CQE。读放大以真实唯一缺行区间的并集为分母，所有命中时记录 0 B 并将比率留空。

## 6　定位、迭代与归档

1. 优先检查预绑把多少耗时移入准入、封页回授是否减少读回、目的窗口是否重复注册、Client 发布与 READ 共用会话锁的等待、增量回收是否阻塞下一步。用同一进程相对单调时间关联 request、step、layer 和读取批号。分别统计 p50、p95、p99、最大值、样本数、每次配对差值及分布。按 `sum(gather_host_ns)/sum(ready_ns)` 计算阶段占比。不要把子阶段再加到父阶段。区分写回、计划、查表、bind、RPC、提交、CQ 等待、拆包、注册、GPU 提交与等待、attention 和回收。聚合计数无法给出逐步 p99，必要时在独立诊断版增加有界事件记录。
2. 将纯计时与采样分开。对最优组和退化组分别用 `perf stat` 记录 cycles、instructions、context-switches、cpu-migrations、page-faults、cache-misses。用 `perf record -g`、`report` 和 `annotate` 查热点函数与指令。根据现场权限选用 Arm SPE 采样访存、BPF/ftrace 关联 sched_switch、sched_wakeup、futex 和系统调用。分别采集推理进程、A/B Worker 和 CQ 线程的 on/off CPU、运行队列、NUMA、IRQ、CPU 迁移。GPU 用 CUDA Event 或可用时间线核验 copy、等待与计算重叠。标明采样扰动、权限、缺失指标与替代证据。
3. 至少尝试三轮有证据支持的独立实验，或记录无进一步收益、硬件或时间限制。每轮先写假设、反证指标、控制变量，再在隔离分支改代码和补测试。正确性、丢包/故障、资源释放通过后再用独立样本配对复测。收益超过波动且无显著退化才保留。回退无效修改但保留负结果和补丁。最终在干净基线依次应用入选补丁，以未参与调参的轨迹和请求数复验，比较初始与最终组合。禁止向远端推送。
4. 仅在现场本地归档。禁止向外传文件、上传日志或补丁，禁止提交 GitHub/GitCode。交付目录不超过 50 个纯文本文件，每个不超过 5,000 行。禁止二进制、压缩或编码包装、perf.data、密钥、内部地址、票据、裸指针和原始业务内容。不要直接复制运行目录。仅汇总文本，删除配置和原始路径，将多个运行的摘要合并为 JSONL。保留脱敏环境与版本、命令、开关、执行顺序、测试矩阵、逐组样本分母、摘要校验、分位数、分段计数、代表性逐步数据、最慢步骤及邻近窗口、热点原文摘录、负结果、补丁及基线 SHA、应用顺序、干净复测结果和文件摘要清单。原始大文件只留现场受控工作区。记录筛选算法与丢弃数，不能只交平均值或只留最快一组。
5. 最后给出可复核的结论。哪些流程已经在 B089 真机生效，哪些仅在模拟中通过，哪些未运行。解释剩余 RPC、注册、复制、同步与长尾的具体调用点。给出每项改动对时延、CPU、读放大和内存的净影响，列出继续推进或回退的依据。
