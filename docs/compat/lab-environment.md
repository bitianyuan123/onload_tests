# 复用 hisparse-lab 的双机测试环境

本轮只验证 B 端对象经 A 端 DRAM 中转，再按需补齐 A 端 GPU 热槽。可以复用 Lab 的机器角色、Python 环境、编译工具和输入轨迹。**旧实验主动关闭了 URMA。** 先独立验证当前 SDK、两端 Worker、设备和实际传输，再归类结果。旧轮次与新轮次各自保留一份版本清单。

## 证据与复用边界

以下路径相对于 `hisparse-lab` 的 `feat/hisparse-ds-4090d` 分支，锁定 `45fe4a1ccdae192987f0ef3e867b910e5b80cce5`。表中 `E/` 代表 `docs/experiments/evidence/`，`D/` 代表 `docs/experiments/`。原始回执是摘要，逐批日志留在现场。

| 核验项 | 历史证据 | 本轮处理 |
|---|---|---|
| 角色、版本、GPU | `E/2026-12-19-c4-acquire-placement-wy43hdup-reported.json:3–35,49–72`。读端 A 为 aarch64、Python 3.11.18、PyTorch 2.7.1、torch CUDA 12.6、RTX 4090 D、SM 8.9、逻辑 GPU 0。B 负责原始对象及内置 Metastore | 复核进程可见设备，使用同一张已分配的卡。`direct_kv_client` 仅说明同进程用了原生 KVClient。`zero_copy=false` |
| 工具链与构建 | `E/2026-12-18-c4-paired-latency-vz024luz-reported.json:481–492,536–545`。该轮为 nvcc 12.8.93，`openyuanrong_datasystem-0.8.2-cp311-cp311-linux_aarch64.whl`，DS `153e3f226b2602a402864ca40fbe04332464406a`，vLLM `35beec23`，onload_tests `b528dd75` | torch 编译所用 CUDA、nvcc 和驱动支持版本分别记录。重新查当前内核、驱动、UB 驱动与用户态版本，这些值在 HS-087/089 回执中缺失 |
| 原生运行库 | `D/2026-12-18-ds-cross-node.md:23–25,36–38`。B 的系统 C++ 库曾缺少 `CXXABI_1.3.15` 和 `GLIBCXX_3.4.32`，复测给该 Worker 单独指定了兼容的 libstdc++ 与 libgcc_s | 在各进程的 `maps` 核对实际加载路径和摘要。缺库时使用匹配的私有运行环境，不动系统库 |
| 同进程加载 | `D/2026-12-18-ds-same-process.md:20–27`，HS-082 回执 495–533 行。Conda Protobuf 29.3.0 与旧 DS 25.5.0 曾触发 SIGSEGV/SIGBUS。HS-081 对私有客户端副本改动了 56 个重名 GNU UNIQUE 符号并临时使用 DEEPBIND | 单独子进程预检目标 SDK。旧私有副本只作历史证据，不向新 wheel、Worker 或系统库移植二进制改动 |
| 双机启动 | `scripts/hs078-native.py:20–28,109–119,221–228` 调用 `scripts/hs063-native.py:244–270`。B 和 A 各 128 MiB 共享内存，`--enable_urma=false --use_brpc=false`，诊断额外开慢日志 | 该组合可作为关闭 URMA 的对照。新轮分别记录共享内存预算、进程有效参数、传输回退、实际读路径 |
| 代理与环境切换 | `D/2026-12-18-c4-handle-pilot.md:31–37,94–113`。首次启动的实际连接端点与预期 Metastore 不同。重试指定恢复后的 Conda 环境并补齐 gRPC 和 HTTP 代理例外 | 在现场核对当前 Conda 前缀、路由、代理例外和连接目的地。每端服务进程各自生效，无需改全局代理 |
| 最近一次双机证据 | `E/2026-12-19-c4-acquire-breakdown-0k7ufa87-reported.json:1–36`，`D/2026-12-19-c4-acquire-breakdown.md:7,43–51,55–71`。`ceb32b3` 基准在日志关联阶段报错，`de52491` 复用已核验基准并运行诊断，`bd49e52` 归档 | 记录基准与诊断各自的来源，禁止把两次运行拼成同时测量。`D/2026-12-19-c4-batch-width.md:31–56` 对应 `45fe4a1` 的 HS-090，只有方案及本地检查，双机结果待测 |

## 在现场找回原始参数

在本分支 onload_tests 根目录使用 Bash。`LAB`、`VLLM` 分别指向两个干净的绝对路径，`PRIVATE` 指向本轮在仓库外新建的 0700 目录。旧实验记录含地址和私有路径，仅在现场读取。以下命令交叉核对回执并生成只读参考，**不联网、不启动旧脚本、不执行记录中的命令**。核实授权、角色和占用后才在私有配置中引用地址。历史 Worker ID 已过期。

```bash
set -euo pipefail
set +x
umask 077
: "${LAB:?}" "${VLLM:?}" "${PRIVATE:?}"
test "$(git -C "$LAB" rev-parse HEAD)" = 45fe4a1ccdae192987f0ef3e867b910e5b80cce5
test "$(git -C "$VLLM" rev-parse HEAD)" = 31c9d6cc8950172e767c019109c39cbb39944166
git -C "$LAB" diff --quiet HEAD --
git -C "$VLLM" diff --quiet HEAD --
python3 -I -B - "$LAB" "$PRIVATE" <<'PY'
import json, sys
from pathlib import Path
d = Path(sys.argv[1]) / "docs/experiments"
def evidence(name):
    return json.loads((d / "evidence" / (name + "-reported.json")).read_text())
pair = evidence("2026-12-18-c4-paired-latency-vz024luz")
old = evidence("2026-12-19-c4-acquire-placement-wy43hdup")
last = evidence("2026-12-19-c4-acquire-breakdown-0k7ufa87")
if (old["state"] != "pass" or last["state"] != "pass"
    or last["control_run_id"] != old["run_id"]
    or old["wheel_sha256"] != pair["wheel_sha256"]
    or any(last[k] != old[k] for k in ("reader", "owner", "ds_revision"))
    or pair["ds_revision"] != old["ds_revision"] or old["reader"] == old["owner"]):
    raise SystemExit("Lab provenance mismatch")
ref = {k: old[k] for k in ("reader", "owner", "port", "metastore_port", "ds_revision", "wheel_sha256")}
ref.update(gpu_ordinal=old["gpu_result"]["gpu_ordinal"], worker_sha256=pair["worker_sha256"])
with (Path(sys.argv[2]) / "history-private.json").open("x") as f:
    json.dump(ref, f)
print(old["run_id"], last["run_id"], last["per_step"])
PY
```

在现场的私密终端查看原命令 `sed -n '55,69p' "$LAB/docs/experiments/2026-12-19-c4-acquire-breakdown.md"`。`source`、`conda activate` 和 `--wheel-from` 分别给出初始化脚本、复测环境与旧构建目录。原调用的脱敏形式如下，**仅供核对**。该脚本会通过 SSH 启停无认证的临时服务并分发旧依赖，不适合直接在新集群执行。

```text
"$CONDA_PREFIX/bin/python" -I -B -u scripts/hs089-latency.py \
  --wheel-from "$LAB_WHEEL_RUN" --reader "$A_ADDR" --owner "$B_ADDR" --gpu "$GPU_ORDINAL"
```

如旧构建目录仍在，按 `scripts/hs063-native.py:204–218` 查 `summary.json`、`ds/output/<wheel>`，比较 `sha256sum` 与上一步的 `wheel_sha256`。该摘要只标识历史 wheel。若复用 Conda 前缀，先确认来自可信安装，另建私有环境安装本轮配套 SDK、绑定和原生依赖。不得混用旧 `third_party/hisparse-phase1`、全局同名包和新 SDK。

## 复核本轮软件栈

在两端分别执行基础检查。只将版本、摘要、角色、设备类型、成功与失败原因放进脱敏记录。物理端口、地址、命令行、文件路径和原始日志留在现场。服务启动后在各自机器上设置 `WORKER_PID`，检查目标 PID 和启动时间后再读取对应的进程信息。

```bash
uname -rm
grep -E '^(NAME|VERSION_ID)=' /etc/os-release
command -v rpm >/dev/null && rpm -qa | grep -Ei 'umdk|urma|udma|ubcore' || true
command -v dpkg-query >/dev/null && dpkg-query -W | grep -Ei 'umdk|urma|udma|ubcore' || true
for module in ubcore udma; do
  if test -d "/sys/module/$module"; then
    modinfo -F version "$module" || true
    modinfo -F vermagic "$module" || true
  fi
done
if test -n "${WORKER_PID:-}"; then
  test -r "/proc/$WORKER_PID/maps"
  ps -p "$WORKER_PID" -o pid,lstart,comm
  sha256sum "/proc/$WORKER_PID/exe"
  tr '\0' '\n' < "/proc/$WORKER_PID/cmdline" |
    grep -E '^--(enable_urma|use_brpc|shared_memory_size_mb|oc_thread_num|remote_send_thread_num)=' || true
  awk '/lib(urma|ubcore|stdc\+\+|gcc_s|protobuf).*\.so/ {print $NF}' "/proc/$WORKER_PID/maps" |
    sort -u | while IFS= read -r f; do test -f "$f" && sha256sum "$f"; done
fi
```

缺少命令、内建驱动、配置文件覆盖和延迟加载都可能让以上检查没有输出。应结合启动日志、实际库映射与运行时计数确认。若复用代理例外，只在已核准的测试进程环境中将 A、B、回环及实际 Metastore 端点追加到 `no_grpc_proxy`、`no_proxy`、`NO_PROXY`。切勿把代理 URL、认证值写到报告。

在 A 设置 `PY` 为本轮安装目标 SDK 的 Python 绝对路径。预分配 GPU 后检查 `CUDA_VISIBLE_DEVICES` 的映射，确保逻辑 0 指向测试卡。以下在独立进程中先加载 PyTorch，再加载客户端。`-I` 要求使用私有环境安装的包，不读取 `PYTHONPATH`。只依赖源码路径的现场环境应显式插入经校验的 SDK 根路径，并在实际运行中复核来源。失败时保留退出码和最后阶段，暂停相关组合，其他独立基线仍可继续。

```bash
: "${PY:?}"
nvidia-smi --query-gpu=index,name,driver_version,memory.total,pcie.link.gen.current,pcie.link.width.current --format=csv
nvcc --version
(
  ulimit -c 0
  "$PY" -I -B -u - <<'PY'
import hashlib, importlib, platform, sys
from pathlib import Path
print(sys.version, platform.machine(), flush=True)
import torch
print(torch.__version__, torch.version.cuda, torch.cuda.get_device_name(0), torch.cuda.get_device_capability(0))
if torch.cuda.get_device_capability(0) != (8, 9):
    raise SystemExit("SM89 replay requires compute capability 8.9")
for name in ("yr.datasystem.kv_client", "yr.datasystem.hisparse"):
    print("loading", name, flush=True)
    mod = importlib.import_module(name)
    path = Path(mod.__file__).resolve()
    print(path, hashlib.sha256(path.read_bytes()).hexdigest())
for method in ("acquire_reads", "requires_full_verification", "acquire_scoped_sparse_reads",
               "register_host_cache", "read_into_host_cache"):
    print(method, callable(getattr(mod.HiSparseStore, method, None)))
print(sorted({s.split()[-1] for s in Path("/proc/self/maps").read_text().splitlines()
              if "libprotobuf" in s or "libds_client_py" in s}))
if torch.arange(3, device="cuda")[[2, 0, 1]].tolist() != [2, 0, 1]:
    raise SystemExit("tensor check failed")
PY
)
```

确认子进程正常退出。`acquire_reads` 用于整页，精准取数还要检查原生多区间接口和实际命中计数。主机槽直填单独检查最后两个方法及注册结果。导入成功仅证明加载阶段通过，不能代替写入、借读、逐字节比较与归还测试。

## 在独立目录重建 SM89 算子

按 `scripts/hs082-latency.py:145–152` 仅调用两个构建函数。`standalone/hisparse-core/src/hisparse_core/public_build.py:38–77` 核查 resolver 的依赖和 ABI，`scripts/v4_sm89.py:16–35` 核查 FlashInfer 源码摘要。第三份搬运库使用当前分支。普通 staged 实验中，原生 DataSystem 自行管理 URMA。只有测试主机缓存直填扩展时才在其所在端构建相应 URMA 库，并显式按该端配置接入。

```bash
"$PY" -I -B - "$LAB" "$PRIVATE" <<'PY'
from pathlib import Path
import json, sys
lab, out = map(Path, sys.argv[1:])
sys.path[:0] = [str(lab / "scripts"), str(lab / "standalone/hisparse-core/src")]
from hisparse_core.public_build import build
from v4_sm89 import build_decode
report = {}
print(build(out / "resolver"))
print(build_decode(out / "decode", report))
(out / "decode-manifest.json").write_text(json.dumps(report))
PY
export RESOLVER_LIB="$PRIVATE/resolver/libhisparse.so"
export ATTENTION_LIB="$PRIVATE/decode/libhs038.so"
cmake -S hisparse_onload/native -B "$PRIVATE/copy" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CUDA_ARCHITECTURES=89 -DHISPARSE_WITH_CUDA=ON
cmake --build "$PRIVATE/copy" --parallel 1
ctest --test-dir "$PRIVATE/copy" --output-on-failure
export HISPARSE_OPS_LIBRARY="$PRIVATE/copy/libhisparse_copy.so"
sha256sum "$RESOLVER_LIB" "$ATTENTION_LIB" "$HISPARSE_OPS_LIBRARY"
"$PY" -B -m onload_tests.lab_staged --lab-root "$LAB" --vllm-root "$VLLM" \
  --device cuda --resolver-lib "$RESOLVER_LIB" --attention-lib "$ATTENTION_LIB" \
  --arm hbm --sequence second --warmup 1 --iterations 2 --out "$PRIVATE/sm89-smoke"
```

先确认 `summary.json` 中 `status=VERIFIED`、`resolver=lab_cuda`、`attention=lab_sm89`。这一步只验证 GPU 输入和算子组合。若 SM89 不可用，单列参考实现结果，不混合统计。

## 在独立测试集群确认 A、B 身份

`DS_BASE` 指向 0600 私有 JSON，`local.host/port` 指向 A，`owner.host/port` 指向 B。如需鉴权，通过 `client_options_file` 提供两端共用且已授权的测试凭据，禁止打印配置。先按本轮部署方式准备独立测试集群。下方探针对两端各写入临时随机对象，按位置查目录 ID、检查回读并清理探针对象。仅在允许写入和删除测试对象的实例执行。它不会启停服务。每次重建集群后重新发现 ID。

```bash
: "${DS_BASE:?}"
"$PY" -B - "$DS_BASE" "$PRIVATE" <<'PY'
from pathlib import Path
import json, sys
import torch
from onload_tests.local_cluster import probe_workers
c = json.loads(Path(sys.argv[1]).read_text())
if c["local"] == c["owner"] or c.get("backend", "datasystem") != "datasystem":
    raise SystemExit("need separate A and B DataSystem endpoints")
common = {k: c[k] for k in ("client_options", "client_options_file") if k in c}
configs = {role: dict(common, local=c[side], window_bytes=149760)
           for role, side in (("consumer", "local"), ("owner", "owner"))}
ids = probe_workers(configs, dict.fromkeys(configs))
with (Path(sys.argv[2]) / "worker-ids-private.json").open("x") as f:
    json.dump(ids, f)
PY
A_ID=$("$PY" -I -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["consumer"])' "$PRIVATE/worker-ids-private.json")
B_ID=$("$PY" -I -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["owner"])' "$PRIVATE/worker-ids-private.json")
test -n "$A_ID" && test -n "$B_ID" && test "$A_ID" != "$B_ID"
```

后续调用 `--config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID"`。控制组与候选组都用本轮同一套 SDK 和 Worker，历史代码的移植对照不能标成旧 wheel 原样复测。先验证两端位置，再核对隔离时间窗内的请求、传输日志和设备增量。对象只在 B，也可能由 QueryMeta 携带载荷返回。仅有位置、库加载或开关无法确认物理 URMA。进一步的[分段诊断](lab-rpc.md)、[本地搬运对照](lab-h2d.md)和[系统采样](lab-profile.md)应各自保留未开诊断的计时对照。
