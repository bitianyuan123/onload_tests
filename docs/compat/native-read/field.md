# 现场 Agent 操作手册 · BW9 电组网和光组网

[电组网 BW8 复核](bw9-results.md) · [BW9 实现](bw9-design.md) · [两套环境共同协议](bw9-common.md) · [电组网任务](bw9-electric.md) · [光组网任务](bw9-optical.md)

**BW9 只执行共同协议和所分配的环境任务。** 下文为按章节引用的部署、拓扑、脚本和历史复现实验。新任务、版本和编号优先，禁止直接顺序执行全部旧脚本。

在授权专用环境独立完成原生 URMA 校准、B089 构建、正确性、性能剖析、源码优化、多轮回归及现场归档。仅 HTTPS 拉取。**DataSystem 只检出和运行 B089，禁测主线。所有产物留在现场，禁止外传、上传、推送或向外部服务发送内容。** 只用合成数据。保留旧版只读。禁止更改全机、生产服务、内核、固件、驱动或共享页池。

## 0　前轮 BW8 顺序

先读[BW8 设计](bw8-design.md)、[四口校准](bw8-ports.md)、[隔离 provider](bw8-provider.md)和[BW5 复核](bw5-results.md)。从第 2I 节进入，按 2G.1 构建探针，2G.2 定义函数，先逐口校准，再做 BW5–7 的关键对照与本次试验。原生实验无需等待 DS 和框架。随后完成第 1、2 节，按 2F.4 准备 CFG5，执行 2G.3–2G.4、2H.4 和第 4–6 节。其他旧节按需参考。冲突时按 2I 执行。所有测量注明是否双端核验、硬件路径、时钟和证据缺口。

A 为推理侧、B 为数据侧，载荷 B→A。Lab 仅回放，staged 路径无独立 owner 或 issuer 服务。优先级为确认真实端口和小包上限、区分 provider 与 DS 开销、优化短批就绪和长批有效吞吐。14.22 M WR/s 不能用作停止条件。新设独立命名空间、端口和结果目录，禁止任何覆盖历史文件的脚本。

## 1　固定版本，隔离部署

先查本机 NR 的脚本、日志、虚拟环境和依赖缓存，不复用旧二进制作为本轮实现。确认现有服务、端口、CPU、NUMA、锁页限制、GPU、UB/EID 与 Worker 归属。仅操作获准的专用实例。不要重启他人服务，不修改系统驱动、固件、全机调度策略或原有环境。未批准整段授权时跳过 Client 并记录原因，继续代理和普通路径。禁止将凭据、配置、ticket、地址或真实业务数据写入交付目录。

```bash
set -euo pipefail
umask 077
if [[ -z ${WORK:-} ]]; then export WORK=$(mktemp -d "$PWD/hs-pd.XXXXXXXX"); fi
export ONLOAD="$WORK/onload_tests" VLLM="$WORK/vllm" SGLANG="$WORK/sglang"
export LAB="$WORK/hisparse-lab" DS_B089="$WORK/ds-b089" RUN="$WORK/run"
mkdir "$RUN"
if [[ ! -e "$ONLOAD" ]]; then
    git clone --single-branch --branch codex/hisparse-extent-jetty \
        https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
    if [[ -n ${ONLOAD_SHA:-} ]]; then git -C "$ONLOAD" switch --detach "$ONLOAD_SHA"; fi
fi
if [[ -n ${ONLOAD_SHA:-} ]]; then
    [[ $(git -C "$ONLOAD" rev-parse HEAD) == "$ONLOAD_SHA" ]] || exit 1
fi
export GUIDE="$ONLOAD/docs/compat/native-read" PD="$ONLOAD/docs/compat/pd-snapshot"
git -C "$ONLOAD" rev-parse HEAD
bash "$PD/checkout.sh" "$WORK"
```

若任务附有 onload_tests 固定 SHA，在新检出中先核对并切到该 SHA。仅第一次执行第 1 节。切换框架时复用同一 WORK 和 RUN，容量和配对实验只执行一次。配套版本由 `$PD/checkout.sh` 固定。使用 HTTPS。记录五个仓库 SHA、工作树、构建参数、加载模块位置及库哈希。现场新目录不得删除上一轮基线。保留旧软件和旧原始结果供同机交替对照。控制协议新增 session sequence、PREPARE、DROP/TRIM、commit_grant 和 want_created/created。确认 Master、A/B Worker 和进程加载的 SDK、pybind、C++ 库均为该次构建。A、B 及全部 Python 和 C++ 客户端必须同时更新。核对实际加载的 so 与 worker 哈希，旧版本混用立即停止。

- 使用现场已验证的 `DS_LOCAL_LIBS_DIR/opensource_third_party` 离线依赖和 cp311 环境。构建入口 `cd "$DS_B089" && bash build.sh -M on -T on -X off -P on -j 2 -i on`。优先沿用已跑通的 B089 构建命令与链接依赖。先看可用内存和磁盘，再决定并发。确认 Worker 可执行文件在对应的 `site-packages/yr/datasystem/datasystem_worker`。
- A 为 GPU 推理侧，B 为数据侧。沿用批准的隔离目录服务、认证、端口与启动参数，B089 用 `--etcd_address`。基线 A 启动时显式设置 DS_NATIVE_READ_CONCURRENCY=1、DS_NATIVE_READ_PIPELINE=1、DS_NATIVE_READ_AUTO=0、DS_NATIVE_READ_REFILL=0。A/B 加 `--enable_urma=true --urma_register_whole_arena=true --native_read_pool_mb=1024`，容量按资源调整。B 只有在单一专用信任域获批后才启用 `--native_read_trusted_client=true`。保留一轮关闭授权的拒绝验证。确认 A 允许共享内存，B 真正持有对象。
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

在现场创建仅本人可读的 `$RUN/base.json`。31521 是上轮独立集群示例，使用现场已确认属于本次任务的端口。按 NR 原认证方式设置连接选项和实际端点，使用独立 namespace。示例不含真实环境信息。

```json
{
  "backend": "datasystem",
  "local": {"host": "WORKER_A", "port": 31521},
  "owner": {"host": "WORKER_B", "port": 31521},
  "namespace": "dedicated-pd",
  "window_bytes": 16777216,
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
unset HISPARSE_GC_THRESHOLDS
export HISPARSE_GC_TRACE=0 HISPARSE_GC_PROBE_DIR="$PD"
export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_TRACE=0 HISPARSE_CHECK_COMPACT_PLAN=1
export DS_NATIVE_READ_EVENTS=0 DS_NATIVE_READ_WR_METRICS=1 DS_NATIVE_READ_C4_PLANES=0 HISPARSE_ROWS_LAYOUT=c4
export HISPARSE_NATIVE_ROWS=0 HISPARSE_NATIVE_INDEX=0 HISPARSE_NATIVE_ROWS_MIN=8 DS_NATIVE_READ_PROFILE=0
export HISPARSE_PROFILE=1 HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact
export HISPARSE_PACKED_INTERVALS=1 HISPARSE_PACKED_SINGLETONS=1
export HISPARSE_DS_MAP_BYTES=0 HISPARSE_DS_MAP_REQUIRED=0 HISPARSE_RANGE_CACHE_BYTES=0
export HISPARSE_PRIVATE_TAIL_BYTES=0 HISPARSE_ASYNC_SEAL_DEPTH=0
export HISPARSE_CONFIRM_CREATED=0 HISPARSE_DECODE_IDENTITY=0 HISPARSE_SEAL_BORROW=0
export HISPARSE_PRIVATE_DATA_RECEIPT=0
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_REFILL=0 DS_NATIVE_READ_AUTO=0
export HISPARSE_NATIVE_READ_GROUPS=0 HISPARSE_SGLANG_PLAN_BYTES=0
export HISPARSE_NATIVE_READ_SHARD_BYTES=0 HISPARSE_BATCH_SHARED_LAYERS=0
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

## 2I　BW8 主任务　先证明四口使用情况，再拆开编码、发布和通知

最新双机基线是 BW5。先核查本机是否已有可核验的 BW6/7 结果，缺失时用本次检出补关键对照。**本节只有隔离微基准可使用组尾或 WQE 回放。禁止向 DS、推理程序、bond 或常驻服务注入私有库。** 设备、速率和 EID 按本次环境重新确定。本节、[四口校准](bw8-ports.md)、[原理和预期计数](bw8-design.md)、[私有库边界](bw8-provider.md)共同使用。

### 2I.1　确定两侧端口与运行栈

先按第 1 节的开头设置 WORK、ONLOAD、PD、GUIDE 和两端 SIDE。暂缓启动 DS。每端使用新的本地目录。不要把拓扑取证示例中的 RUN 指向已有结果目录。

```bash
export GUIDE="$ONLOAD/docs/compat/native-read" PD="$ONLOAD/docs/compat/pd-snapshot"
export LINK_RUN="$WORK/ports-bw8"
mkdir -m 700 "$LINK_RUN"
uname -r
rpm -qa | grep -E '^(umdk-urma|libummu)'
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" > "$LINK_RUN/$SIDE.list.json"
```

按四口校准文档第 2–4 节执行。两个控制器均为 die 1，分属 chip 0 和 chip 1，各有 4、5 两口 up 是先前观察。保存这次两端 up/down、端口速率证据和 EID 下标。核准 fwctl ABI 和访问权限才运行 `scan --probe-fwctl`。用 `candidates` 生成清单。只在允许通信的两台机器内做测试。按所有合法 UE/EID 和对端组合列出成功与失败阶段，不能只取 e2:0。显式记录同一 UE 不同 EID、同一 EID 不同 SQ、路径优先级以及 bond 主/成员 EID。按单路、同路双流、不同路 2/4 流和 bond 的顺序，先用大包验证路径，再测 584 B。每个决定性点都需同窗 B TX 和 A RX，保留背景、错误、重试和物理计数不可用的原因。

本次已有一侧 `urma_admin show topo`。IODie 0 和 1 各自的 4、5 号口均列出两个同号目标。先核实两侧 `matrix` 是否各为 4 个源、8 条关系，若不同保留差异。对照 `Dev/UE` 的 chip、die、primary 和 port EID。两端矩阵互相印证时，`admin.four_way_candidates` 预期四组。按 4 号口同序或交叉 × 5 号口同序或交叉校准后分组并发，分别为每组准备互不冲突的单路样本。若不能指定目标或流量动态改道，保留实际逐口占比，报告无法固定的配对。不能把四组候选算作四次实测。无字节计数时继续测逻辑通路。

现场若仍为 openEuler 24.03 SP3 UMDK B131，可用同版发行源包和开发头在新目录构建。优先使用已核验缓存。只从获准的官方源读取，禁止将现场文件外发。以下命令针对 B131，其他版本保持原系统，使用符合本机的路径。

```bash
export SRC8="$WORK/umdk-b131"
mkdir -m 700 "$SRC8"
(
    cd "$SRC8"
    rpmfile=umdk-25.12.0-B131.oe2403sp3.src.rpm
    if [[ -n ${B131_SRPM:-} ]]; then
        cp "$B131_SRPM" "$rpmfile"
    else
        curl -fSL --retry 2 "https://repo.openeuler.org/openEuler-24.03-LTS-SP3/update/source/Packages/$rpmfile" -o "$rpmfile"
    fi
    echo "f4d1bb4b86d8c63f0de21e3e2aa4156540e23265f8624a461b410f6afc3aaffd  $rpmfile" | sha256sum -c -
    rpm2cpio "$rpmfile" | cpio -idm --quiet
    echo "5b8b19bf68c81e82da8e327f0009c201e5c9273a159342d1a99a0ddbee00bb7e  umdk-25.12.0.tar.gz" | sha256sum -c -
    tar -xzf umdk-25.12.0.tar.gz
    test -f src/urma/hw/udma/udma_u_jfs.c
)
export UMDK_PROBE_SRC="$SRC8"
```

在 2G.1 使用 `UMDK_PROBE_SRC` 构建一次，设置 `CFG_RAW`、`PORT`、`PROBE`、`PT`，定义 2G.2 的 `bw6_case`。B131 有 12 份 perftest 源文件固定校验，B089 仍为原始 6 份。安装 SDK 的头和库需同版。若只能复用 BW5 的 B089 perftest 前端配 B131 头和库，须双端同构建、逐项复核配置，不能拿 B089 源构建 B131 私有 UDMA。新旧程序不混跑。先按 2G.2 和 2H.1 做桥接。每个命令先加 `--plan-only`，再两端同号同参数、READ 先 B，再 A。每次计时前做变化地址和固定地址的逐窗完整校验。命令示例中的 p0 必须换为刚才验证过的本地别名。所有试验用新编号，跳过或失败也必须记账。

### 2I.2　先用系统库，逐个打开合批和通知

```bash
bw6_case 8001 large p0 --memory --reuse --pattern strided --source-slots 131072 --source-seed 1337 --source-stride 584 \
    --pool 268435456 --jettys 4 --depth 2048 --jfs 4096 --jfc 8192 --chain 128 --poll 64 --burst 4
bw6_case 8002 sq p0 --jettys 1 --issuers 1 --depth 512 --steps 16
bw6_case 8003 sq p0 --jettys 1 --issuers 1 --depth 512 --steps 16 --order-group 2
bw6_case 8004 sq p0 --jettys 1 --issuers 1 --depth 512 --steps 16 --cqe-group 2
bw6_case 8005 sq p0
bw6_case 8006 sq p0 --order-group 2
bw6_case 8007 sq p0 --cqe-group 2
bw6_case 8008 sq p0 --db-group 2
bw6_case 8009 sq p0 --db-group 2 --cqe-group 2
bw6_case 8010 sq p0 --db-group 2 --cqe-group 2 --poll 1
```

`sq` 是明确启用 `--exclusive` 的裸口连续 READ，默认 2 线程各服务两条 SQ，每条深度 512，每批 8192 行，4 子批，2048 步。测试不齐尾组时单独选 745 行、4 SQ、每链 32，按实际分区核计数。每项先检查数组和保护区、错误及残留。单个失败不再使用该进程和缓冲。四路每 SQ 只有 2 个 256 WR 的组，poll 64 可能全部收空。用 poll 1、增加每路在途或减小组长分别反证。只修改一项。对照 `--order-group K` 与 `--cqe-group K`，避免把强序或 fence 的代价算进通知收益。若系统不支持该顺序或出现未解释的错误，停止组尾，保留逐 WR 及独立拓扑测试。

### 2I.3　同版私有库和固定 WQE

B 不安装私有库。只在 A 的新目录运行下列命令，`UMDK_MATCHED_SRC` 必须与 A 实际安装的 UMDK 对应。B131 可指向 2I.1 的 SRC8。若缺同版头文件、libummu、源、RPM 身份、ABI 或自检失败，不修改系统包，记录失败，继续系统库实验。启动器只对私有组子进程设置环境变量，不能全局 export 库路径。

```bash
export PRIVATE8="$WORK/provider-bw8"
python3 -B "$PD/bw8_provider.py" build --source "${UMDK_MATCHED_SRC:?}" --out "$PRIVATE8" > "$WORK/provider-build.txt"
python3 -B "$PD/bw8_provider.py" check --out "$PRIVATE8" > "$WORK/provider-check.txt"
python3 - "$CFG_RAW" "$PRIVATE8" "$WORK/raw-private.json" <<'PY'
import json, pathlib, sys
cfg=json.loads(pathlib.Path(sys.argv[1]).read_text())
cfg["bw8_provider"]=str(pathlib.Path(sys.argv[2]).resolve())
with open(sys.argv[3],"x") as f:
    json.dump(cfg,f)
PY
export CFG_RAW="$WORK/raw-private.json"
```

两端执行相同参数，依次验证私有库的原始入口、模板逐项、模板有序和模板组尾。先 1 线程、1 SQ 做短验收，再做默认组合。

```bash
bw6_case 8101 sq p0 --private-provider --jettys 1 --issuers 1 --depth 512 --steps 16
bw6_case 8102 sq p0 --wqe-replay --jettys 1 --issuers 1 --depth 512 --steps 16
bw6_case 8103 sq p0 --wqe-replay --jettys 1 --issuers 1 --depth 512 --steps 16 --cqe-group 2 --db-group 2
bw6_case 8104 sq p0 --private-provider
bw6_case 8105 sq p0 --wqe-replay
bw6_case 8106 sq p0 --wqe-replay --order-group 2
bw6_case 8107 sq p0 --wqe-replay --cqe-group 2
bw6_case 8108 sq p0 --wqe-replay --cqe-group 2 --db-group 2
bw6_case 8109 sq p0 --wqe-replay --cqe-group 2 --db-group 2 --poll 1
bw6_case 8110 sq p0 --wqe-replay --cqe-group 2 --db-group 2 --poll 1 --depth 8192
bw6_case 8111 sq p0 --wqe-replay --cqe-group 2 --db-group 4 --poll 1 --depth 8192
bw6_case 8112 sq p0 --wqe-replay --cqe-group 2 --db-group 4 --poll 1 --depth 8192 --trace
```

`8005/8104` 查空控制开销，`8104/8105` 查编码，`8105/8106` 查排序，`8106/8107` 查通知，`8107/8108` 查合批，`8108/8109` 查每次 poll 上限，`8109/8110` 查深度。再用 **相同 D、K、poll、depth 和同一个私有 provider** 比较普通链与模板，普通链也可合并。与 `2H.3` 的 `--dispatch provider` 仅比较最外层开销的试验分开。单次组无收益不能判定原因。按 2H.1–2H.2 扩充 584/656/1968 B、1/2/4 个线程、1/2/4/8 SQ、在途、地址跨度、页型、同 NUMA 与跨 NUMA。先固定总额度，再固定每 SQ 额度。D 取 1、2、4、8，K 取 0、1、2、4、8，先用有区分度的点，避免组合爆炸。多设备使用 `--paths` 的每个别名一个独立进程，锁页和 CPU 预算按进程倍增。每次联合发流都用四口工具复查物理分布。

### 2I.4　配对、归因与多轮复验

所有新编号用 `bw6_evidence.py` 双端复算，保留结果及失败组。以下是两轮 ABBA 示例，每次只启动一个编号，调整参数时双方一致。先用 A/A 做重复性对照。示例使用较深的队列，实际用已通过的配置。两端各自控制下一个编号，确认对端已监听，避免接收端仍在清理导致连接失败。

```bash
bw8_repeat() {
    local id=$1
    shift
    local treatment=(--private-provider)
    case $(( (id-8201)%4 )) in
        1|2) treatment+=(--wqe-replay) ;;
    esac
    bw6_case "$id" sq p0 --depth 8192 --db-group 2 --poll 1 --cqe-group 2 "${treatment[@]}" "$@"
}
bw8_repeat 8201 --plan-only
```

依次执行 `bw8_repeat 8201` 到 `bw8_repeat 8208`。每轮启动全新进程。两机原始目录在现场分析位置可读后运行

```bash
python3 -B "$PD/bw6_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" --trials {8201..8208} \
    --out "$WORK/paired-wqe.jsonl" --require-sustained
python3 -B "$PD/bw7_abba.py" --a-root "$RAW_A" --b-root "$RAW_B" --trials {8201..8208} \
    --factor wqe_replay > "$WORK/abba-wqe.json"
```

再用新号将处理因素分别换成 `--factor db_group` 和 `--factor notification`。后者 A 为 `--order-group 2`、B 为 `--cqe-group 2`，其他设置相同。每块保留均值、B/A、CPU ns/WR、M WR/s、GB/s、占空比、每路交集、实际 CR 与推断数、提交数、模板构建时间和门铃计数。未达到 500 ms、80% 共同活跃或跨轮进度的低供给组单列。不要把长段倒数当成 p99。不能把模板每次节省的 CPU 时间直接当作端到端收益。

在相同配置上另开新编号取 `--trace`、`--perf stat`、`--perf record`、`--perf cache`、`--perf spe`，互斥执行。普通路径另用 `--provider-perf`，去掉 exclusive、WQE、合链及组尾选项。按 2G.4 查函数与指令、调度、CPU 亲和性、IRQ、系统调用、cache、TLB、SPE 和 BPF/ftrace。检查短组是否被频繁空 poll、每轮完全排空、重试或单口偏斜限制。分别报告提交、轮询、回收、屏障、发布和物理流量。没有 PMU 证据时不宣称 TLB 或 UDMA 饱和。

最后按 2H.4、2G.3–4 在未注入私有库、逐项完成、同方向同物理轨迹上复测 DS B089 Client 和 Worker，优先复查单批 4×64 的就绪 p99 以及 8192 行持续吞吐。保持 DS 的租约、撤销、错误隔离和 GPU 可见性。按瓶颈至少独立做三轮诊断、单因素改动、正确性与故障验证、配对复测、回退或保留，胜出点干净复演。现场限制与归档要求沿用第 0 节和文末。

## 2H　BW7 配套对照　先测供给能力，再定位小包瓶颈

按 2G.1 校准版本、拓扑、权限和构建。沿用 2G.2 的 `bw6_case` 函数及双端目录协议。先做 2001–2008、2009–2014 中可运行的桥接组。若现场已经按 BW6 做过，核对哈希、参数和两端记录后只复跑决定结论的对照点。保留旧编号，每次重跑分配新编号。BW7 的握手和结果格式有变化，旧探针只与旧探针配对。没有 BW6 记录时直接使用本次代码。本节是 BW5 后的连续实验，不能把开发机 CPU 结果列为现场带宽。

### 2H.1　同一批、同一口、同一总额度

先用 `--plan-only` 在两端核算 `buffer_per_process`、`total_registered_bytes`、CPU 和端口。内存预算还需计入队列、期望数据、采样及其他进程。脚本按用户批准的专用路径与调度范围运行。READ 先 B，WRITE 先 A。每条命令两端独立执行，确认监听后再起签发端。下例默认是已测通的 p0，按现场替换。每次更换形状、布局、设备、库、锁策略或页型，先拿同形状逐窗验数。调用 `bw6_case N large p0 --reuse` 并显式给出连续组对应的 pattern、行数、字节、槽、步长、seed、burst、J、depth、JFS、JFC、chain 和 poll，去掉 stream/replay、issuers 和 provider 诊断。另测变化地址逐窗验数。共享线程轮转只在连续模式启用，须另查全部 CQ 和首尾内容。

```bash
# 对应 BW5 1105、1106、1131、1132。保持 584 B、32 项/链、每路 512。
bw6_case 3001 large p0 --jettys 2 --depth 1024
bw6_case 3002 large p0 --jettys 4 --depth 2048
bw6_case 3003 fixed p0 --jettys 4 --depth 2048 --steps 256
bw6_case 3004 fixed p0 --jettys 4 --depth 2048 --steps 2048
# 同一组固定源。先完整验数，再逐窗排空，再跨轮连续发流。
bw6_case 3005 large p0 --reuse --memory --pattern strided --source-slots 131072 --source-stride 584 \
    --jettys 4 --depth 2048 --jfs 4096 --jfc 8192 --chain 128 --poll 64 --burst 4
bw6_case 3006 roll-control p0 --steps 2048
bw6_case 3007 roll p0 --steps 2048
bw6_case 3008 roll p0 --steps 2048 --issuers 2
bw6_case 3009 roll p0 --steps 2048 --issuers 1
bw6_case 3010 roll-index p0 --steps 2048 --issuers 2
bw6_case 3011 roll-small p0
for sz in 584 656 1968; do
    for k in 1 2 4; do
        bw6_case "$((3100+sz+k))" "roll-$sz" p0 --issuers "$k" --steps 2048 --source-seed 1337
    done
done
```

`roll` 每批 8192 行，四路 SQ 各有 512 个 WR 额度，每链 128，每次最多收 64。`roll-control` 只增加每轮排空。`roll-index` 回到 BW4 的离散 KV 计划。`roll-small` 是 4×64 行连续压力，不能当作一层的 p99。`roll-656` 和 `roll-1968` 对齐 KVAF 的行宽、行数和总在途，源表、设备、FE、目的内存、通知数与计时仍不同。相同 seed 让三种行宽访问相同槽号，另以相同总源字节容量和不同 seed 复核。

每组输出 `series_GBps`、`series_million_wrs_per_second`、有效 M 行/s、CPU ns/WR、空 poll、`slot_stalls`、`min_crossing_fraction`、`global_lane_fraction`、`global_issuer_fraction`。所有流同一签发机，使用单调时钟最晚结束减最早开始。`bw6_evidence.py --require-sustained` 要求未插桩、回放、总跨度至少 500 ms、各项时间覆盖及跨轮比例至少 80%。连续组没有窗口分位数，拒绝把一个长段除以步数称为 p99。慢组也须归档。低重叠时查每条 SQ 的末次投递、首末完成、CPU 与墙钟，增大 steps 或 burst。正式物理计数争取覆盖 5–10 秒。长达上限后分次独立复测。

### 2H.2　独立调整在途深度、页面与多口

先按天花板低的配置起步，只在资源允许时执行深队列。核实实际 JFS/JFC、最大 SGE、队列是否独占、SQ 空间、各路在途峰值、空轮询、完成错误及资源归还。每条 SQ 深度、每链 WR 数、所有 SQ 合计在途和全部环槽容量分别报告。同一流 `depth` 为 J 条 SQ 总额度，`burst × ceil(rows/group)` 要大于目标额度才可能连续推进。输出 peak 是各 SQ 峰值之和，不证明某一时刻都满。`--trace` 下给每路 `pending_sum/polls`、`drains`、`full_polls` 和 `crossed`。

```bash
# 同一进程。先固定总在途 2048，再固定每路 4096。
for j in 1 2 4 8; do
    bw6_case "$((4000+j))" roll p0 --jettys "$j" --steps 2048
    bw6_case "$((4020+j))" "deep-j$j" p0 --burst 16 --steps 512
done
# 65536 为 8×8192，逐链仍是 128。先检查能否建队、导入、完整验数及回收。
bw6_case 4040 deep-j8 p0 --issuers 4 --depth 65536 --jfs 8192 --jfc 16384 --burst 16 --steps 512
bw6_case 4041 deep-j8 p0 --issuers 4 --depth 65536 --jfs 8192 --jfc 16384 --burst 16 --steps 32 --trace
# 共享总量。每进程独立分配、独立 SQ 和控制端口，均在发起侧固定不同核。
bw6_case 4050 roll p0 --issuers 2 --steps 2048
bw6_case 4051 roll p0,p0 --jettys 2 --issuers 1 --depth 1024 --steps 1024
bw6_case 4052 roll p0,p1 --jettys 2 --issuers 1 --depth 1024 --steps 1024
bw6_case 4053 roll p0,p1 --jettys 4 --issuers 2 --depth 2048 --steps 2048
```

在已核实的路径才增加 p2、p3 和 bond，含同口多流与各口独立同时发流。单进程轮转多队列与多个独立进程单独报告。固定总核数、有效字节、深度和每流源池后，再随口数提高负载。对每个可用 bond 重做 standalone、iodie、port。用 2G.1 的物理计数核实。单进程内多 Jetty 不保证多 TP，更不保证多口。流中间有空档或只有 aggregate 时不推导硬件上限。

```bash
# 固定源注册 2 GiB，每组相同 8192 槽，只改变行距。
for pitch in 584 640 4096 65536 65600 262144; do
    bw6_case "$((5000+pitch))" "pitch-$pitch" p0 --issuers 2 --source-seed 1337 --steps 2048
done
# 仅在已有足额指定页型、锁页及回收预算时做。两端参数相同，软件仅在 B 选源页型。
bw6_case 5101 pitch-65536 p0 --issuers 2 --source-seed 1337 --steps 2048 --source-huge-mib 512
bw6_case 5102 pitch-65536 p0 --issuers 2 --source-seed 1337 --steps 2048 --source-huge-mib 1024
bw6_case 5103 pitch-65536 p0 --issuers 2 --source-seed 1337 --steps 2048 --dest-huge-mib 512
# 10 GiB 是 B 侧地址跨度。配置前先核对 plan-only 的两端总注册量。
bw6_case 5110 span-10g p0 --issuers 2 --steps 2048
```

用相同 pitch、槽数和注册容量比较普通页与已备大页。2 MiB 用 2，512 MiB 要求系统默认 HugeTLB 正好为 512 MiB，1 GiB 用 1024。每侧核实 `SPARSE_MEMORY` 的映射、实际页数和跨页，另查 NUMA。从 B 源到 A 目的分开切换。目的改 1 GiB 会把 A 实际分配增至至少 2 GiB，另给同注册量对照或注明混杂。不得修改全局页池。不能取得页型则保留失败证据。只证明映射类型或地址跨度影响时，不归因给 UDMA TLB。记录设备 UMMU 计数器是否存在、对应哪些设备/上下文与实际起止，归一化到每百万有效行。比较全空闲、单口、双口同负载和无关设备背景。

### 2H.3　外层分发、通知和方向

裸口先固定胜出队列组合，再单独扫链长 8/32/64/128/256、poll 1/8/16/32/64、退避 0/4/16/64、独占队列 lock-free。比较 `roll-index --split`、`roll-write1/2/4/8/13`。多源 WRITE 是预置源列表和目的授权的数据面上限，另测 DS RPC 及到达可见性。逐 WR 完成不变。只有先完成[链尾顺序与故障验证](bw-order-audit.md)才可单列隔离的尾通知对照。不要将一条逻辑 bond 链尾当成全部子队列的完成。

只有已核实运行库与安装头、私有 ops 表和设备 provider 同版，才可执行下列独立诊断。装头目录缺 `urma_provider.h`、B131 未能核实、bond、ABI 不匹配任一情况都跳过该对照。不要拷贝其他版本头文件。默认基准照常继续。先用同一候选二进制跑 API 对照，另比默认构建的 API 以估计函数指针成本。`--dispatch provider` 只省去外层参数检查、分发和统计，仍经 provider 正式状态机。

```bash
HS_BUILD_PROVIDER=1 bash "$PD/build_urma_tail_probe.sh" "$UMDK_PROBE_SRC" "$RAW/provider" >"$RAW/build-provider.txt" 2>&1
(
    PROBE="$RAW/provider/urma_sparse_probe"
    trial=6100
    for method in api provider provider api api provider provider api; do
        trial=$((trial+1))
        bw6_case "$trial" roll p0 --steps 2048 --issuers 2 --dispatch "$method"
    done
)
# 只在已批准的现场可访问两端本地原件时复核。若不能合读，保留两端摘要，声明未合验。
python3 -B "$PD/bw6_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" \
    --trials 6101 6102 6103 6104 6105 6106 6107 6108 --require-sustained --out "$WORK/pairs-6101.jsonl"
python3 -B "$PD/bw7_abba.py" --a-root "$RAW_A" --b-root "$RAW_B" --trials 6101 6102 6103 6104 6105 6106 6107 6108 \
    --factor dispatch >"$WORK/dispatch-abba.json"
```

用不同编号依次测试 `--factor issuers`（4 对 2）、`stream`、`source_stride`、`depth`、`lock_free` 和 `source_huge_mib` 中有信号的因素。保持其他参数不变，换序独立复验。ABBA 工具检查时间不交叠、双端实参、二进制、页面和覆盖率。跨版、拓扑、不同样本单位、不同总载荷另做报告。对照显著性看独立区组与 A/A 的波动，不靠最好的一次。

### 2H.4　回到 B089，确认能否改善推理

使用 2G.3 的 small、large、streams、bw4 同轨对照。启用 `DS_NATIVE_READ_WR_TEMPLATE=1` 和关闭组各自从 `bw5_env.sh` 起步，在 source 后设置。Worker 模式重启专用 A Worker，Client 模式重启 D，记录两侧实际进程设置。先 DST_SGE=1，再 C4_PLANES=1 配合 DST_SGE=2 和真实双目的，最后普通可变散聚作为负对照。脚本不能替代检查真实运行时是否产生了双目的 Piece。固定布局、整链时应看到 `template_posts=posts` 且 `template_reuses>0`，关闭时两者为 0。检查短尾链、跨段、CoW、撤销、丢连接和超时后无提前释放。开启与关闭组都采用本轮固定布局构造，和旧版分开分析。

```bash
"$BW6_PYTHON" -B "$PD/bw6_abba.py" --factor WR_TEMPLATE \
    "$RUN"/wr-{1,2}-{a1,b1,b2,a2}/worker.json
```

上述目录须分别执行 `bw5_ds.sh` 写入。先对照未插桩 SDK、批次、窗口和 GPU ready 的 p50/p95/p99，再用单独 TRACE 组解释 `trace_prepare_ns`、`trace_event_build_ns`、`trace_post_call_ns`、额度等待、CQ 分发、释放和上层时间。按 2G.4 另起 perf/SPE/BPF/ftrace 采样。记录线程绑定、每次有效 WR 指令与 CPU、cache miss、dTLB、SPE 地址分类、调度切换、run queue、IRQ、系统调用和 futex 栈。原始地址只在现场本机做分组。区分 UDMA 直接写、普通 DB、子 post、CQ 消费更新和 bond 逐项转换。统计采样时长、样本量及丢样。

至少三轮按当前主要瓶颈独立修改、增加失败测试和配对复验。若权限或能力受限，以具体事实结束该方向并继续其他方向。保留正负证据和能在干净工作树重放的补丁。最后给出物理计数支持的饱和、主机受限、设备翻译敏感、负载不足或未决结论。未满足完整逐窗验数、真实请求可见性、无尾延迟明显恶化时不得建议默认启用。

## 2G　BW6 复现　先持续发流，再解释代理降速

### 2G.1　版本与物理端口

BW5 上报的双轨对比实际为一轨对两轨，双口 t1108 同时活跃只占整段 9.15%。本轮先排除供给空档、误配和计时混淆。先查两端 uname、固件、UMDK、provider、安装头、实际动态链接、驱动和服务启动参数。上次 B089 是 DS 分支名，现场 URMA 为 25.12.0-B131。新结果要给出二者各自的版本。保留所有失败编号、阶段和错误码。

1. 按 2D.1、2C.1 采目录与空闲基线。核对允许的 cpuset、NUMA、SMT 兄弟、IRQ 和实际锁页预算。写本地 CFG_RAW，样例见 2F.1。别名两端同名，设备、控制地址和 EID 索引按本端填写，仅保存在现场。各端 CPU 列表先选同 NUMA 的不同物理核，再独立测试跨 NUMA 与 SMT 负对照。
2. 不预设连接数。逐个核实两 die 的候选口，复核 e2、e3 等可达性、CTP/RTP、EID、priority、路由与资源配额。查失败是在握手、导入、创建 TP、post、poll 还是跨机不可达。ENOSPC 同时核对存量和测试自有资源回收，不能删除他人的配置。明确每个 bond 的成员和可用数。
3. 先测每个候选口，再同向同时发流，再做 STANDALONE、BALANCE/IODIE、BALANCE/PORT。2G.2 的 big 和 sat 使用相同路径组合。统计共同窗口中 A RX、B TX 的每口增量、单位、方向、包、错误、重试与背景。两端总量不相加。无法获得物理计数时写出受阻接口、只报逻辑轨和聚合吞吐，不能声称四口或 200 GB/s。

```bash
set -euo pipefail
umask 077
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RAW="$WORK/raw-bw8" PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
mkdir -m 700 "$RAW"
# 原版 B131 优先使用 2I.1 的准备树，BW5 兼容前端可沿用已验证的 B089 源码
export UMDK_PROBE_SRC="${UMDK_PROBE_SRC:-${UMDK_B089_SRC:-}}"
if [[ -f /usr/include/ub/umdk/urma/urma_api.h && -f /usr/include/ub/umdk/urma/urma_types.h ]]; then
    export URMA_INSTALLED_INCLUDE=/usr/include/ub/umdk/urma
fi
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.txt" 2>&1
export PROBE="$RAW/bin/urma_sparse_probe" PT="$(command -v urma_perftest || true)"
ldd "$PROBE"
python3 -B "$PD/bw6_matrix.py" --help
```

若发行源码准备受阻，先跑可用 stock，另记录缺少的文件和哈希。不要删除构建脚本中的分版本源码校验。现场仅在确认 CTP 对应 priority 为 0 后采用下例，未确认先去掉 --priority 让库选择，复核两侧实际值。发现不兼容先做声明与实际字段核对，独立构建，不能替换系统库。

### 2G.2　原生基线和持续带宽

每个编号仅执行一次。先在两端各自加载下列函数，设置本机 SIDE=A 或 B、CFG_RAW、批准的连续控制端口起点 PORT。每条命令由两端按相同参数配对执行，READ 先启动 B 再启动 A，WRITE 先 A 再 B，等待服务端就绪。同组额外参数需一致。多流发起端自动使用本机未来 12 秒统一起点，可用 --start 增加准备时间。每组都检查进程退出、双端结果和匹配的实参，禁止重用旧目录。正式启动前可附加 --plan-only。PT 缺失时对探针命令省略 --pt 参数，stock 另记受阻。

```bash
bw6_case() {
    local trial=$1 shape=$2 aliases=$3
    shift 3
    local args=()
    if [[ -n ${PT:-} ]]; then args+=(--pt "$PT"); fi
    python3 -B "$PD/bw6_matrix.py" --config "${CFG_RAW:?}" --side "${SIDE:?}" \
        --root "$RAW" --trial "$trial" --port "${PORT:?}" --case "$shape" --paths "$aliases" \
        --probe "$PROBE" "${args[@]}" --priority 0 "$@"
}
bw6_case 2001 pt-2097152-1 p0
bw6_case 2002 pt-584-1 p0
bw6_case 2003 pt-584-8 p0
bw6_case 2004 pt-584-32 p0
bw6_case 2005 pt-write p0
bw6_case 2006 small p0
bw6_case 2007 large p0
bw6_case 2008 fixed p0
bw6_case 2009 sat p0 --steps 2048
bw6_case 2010 big p0 --steps 2048
bw6_case 2011 sat p0,p0 --steps 2048
bw6_case 2012 sat p0,p1 --steps 2048
bw6_case 2013 big p0,p1 --steps 2048
bw6_case 2014 sat-long p0,p1 --steps 512
```

数据方向恒为 B→A。最高优先级是复核 584 B 同口单流、同口双流、双口、所有可达口及 bond。对其他设备重做 2001、2004、2007、2009、2010，给不同编号。端口无法使用时继续单口优化。多流增加总工作量，另以相同总字节和总在途做对照。每路至少跑满 500 ms，多口校准及物理采样建议 5–10 s。延长用 --steps、--burst 和多次独立运行，单次上限以 plan-only 和内存预算为准。单流 big 可用 --burst 4。每次从结果重算有效 B/s、实际传输 B/s、MWR/s、post/s、CPU/WR、CPU 核数、p50/p95/p99 及真实交集。

| 目的 | bw6_case 的 shape 与变化 | 必留反例 |
|---|---|---|
| 区分相邻、离散、消息率 | block、short、one、parts、lines、rows 先逐窗，再各附 --replay。对齐 hisparse-host 时另测 --route rtp、--poll 1，核实优先级。c4、c656、c1968 分别比较 1/2/4 Jetty | 434,496 B 四种切分，保持同字节。lines 与 rows 保持同 WR 数。不得把 31 远端地址当可用能力 |
| 投递和回收 | fixed-j1/2/4/8 固定全局 512，scale-j1/2/4/8 各 SQ 512，先同物理核预算再放宽。sat 交叉 --chain 8/32/128/256 与 --poll 1/16/64，扫合法 --depth、--jfs、--jfc | 复现 4 线程 256 与 2048 窗长尾，用更长独立样本，区分 SMT、首尾 barrier 与最慢 SQ。--lock-free 只给独占队列 |
| 聚合与布局 | 对比 input、large、gap、split 与 sat-input、sat、sat-gap、sat-split。write1/2/4/8/13 及 sat-write1/2/4/8/13，额外选择非整尾组 | gap 计算实际与有用 B，WRITE 需另测 2BW 的完整 RPC 请求、远端计划、通知和回收。不能用预置 WRITE 替代 |
| 通知和空 poll | sat 依次 --backoff 0/4/16/64，另用 --trace 验 stamp/post/poll/reap/backoff。pt-q32 对 pt-584-32。链尾验证按 2D 隔离探针 | 低空轮询和少通知未必降低 p99。stock Q32 不进入 DS，禁止牺牲逐项失败可见性 |
| 物理路由 | sat p0,p1,p2,p3 与 big 同路。sat bond --route standalone、--route iodie、--route port，后两者按实际设 --min-active 2 或 4 | --provider-perf 单独跑，报 UB 与 BOND 两层 post 数。实际成员、活动轨和物理流量分别提供 |

严格模式逐窗验数。replay 只固定一份计划，4 窗预热、逐 WR CQ 和两次终态检查，verified=false 属预期，只作为持续压力证据。每个 replay 决选点先用同组参数去掉 --replay、保留 --reuse 验证。sat 组对应 fixed，其他 sat-* 组对照无 sat 前缀的命令加 --reuse。跨机不能相减两个单调时钟。以下命令只在两个原始目录均可在授权现场访问时执行。无共享目录则两边独立保留原件、对应摘要及命令，记录不能自动合验的限制。

```bash
python3 -B "$PD/bw6_evidence.py" --a-root "${RAW_A:?}" --b-root "${RAW_B:?}" \
    --trials 2001 2002 2003 2004 2005 2006 2007 2008 --out "$WORK/verified-pairs.jsonl"
python3 -B "$PD/bw6_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" --trials 2009 2010 2011 2012 2013 2014 \
    --require-sustained --out "$WORK/replay-pairs.jsonl"
```

按实际完成编号分组。失败行原样保留，补测新编号。判据为实际系列 ≥500 ms、活跃占比、全进程交集/整段、线程交集/活跃各 ≥80%，且无额外观测。低于门槛先检查 start 偏差、亲和性、NUMA、CPU 频率、配额和工作量。不能把低重叠组丢弃后只报告最好值。

### 2G.3　B089 同轨对照与分项优化

按第 1、2 节准备真实 B089，随后用 2F.4 的生成段建立 CFG5，执行位置比对，保持同一固定的 Python 和 SDK。先查授权、拒绝、预绑定、撤销、SHM、注册和回收。开关在 A Worker 和 D 的独立 shell 各自 source 后覆盖。正式启动前核对 Worker 的启动参数、实际导入库、URMA_RAILS 日志及可用 EID，不能从 client_settings 推断 A 生效。仅重新启动本次专用进程。

- 先按单口配置 A、B 和 D 同一路径，显式选择 DS_UB_DEV_NAME、DS_UB_DEV_EID，设 DS_URMA_STRICT_DEVICE=1，清理本次 shell 遗留的显式多轨。多口专门运行 A/B 的 DS_HISPARSE_UDMA_RAILS 和 D 的 DS_HISPARSE_CLIENT_UDMA_RAILS，分别填写本机 device:eid_index 列表。不要复用对端索引。bond 独立组，逻辑轨数 1，另证成员。
- EXACT_RAILS=1、2、4 分组。脚本检查每进程每窗实际字节和峰值，配对要求逐轨分布、输入、WR、post 和调用切分完全相同。设备名与物理计数另取证。未获批准就只跑 worker。只有已授权且拒绝用例通过后，才设置 BW5_TRUSTED=1 并改 routes=both，反序用 reverse。

```bash
source "$PD/bw5_env.sh"
export BW6_PYTHON="$(command -v python3)" EXACT_RAILS=1
export PYTHONPATH="$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
routes=worker
PLAN_ONLY=1 bash "$PD/bw5_ds.sh" "${CFG5:?}" "$RUN/bw6-plan" "$routes" bw4
for shape in small large; do
    INLINE=1 WIN=64 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/bw6-single-$shape" "$routes" "$shape"
done
for ranks in 1 2 4 8; do
    P_COUNT=$ranks INLINE=1 WIN=8 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/bw6-p$ranks" "$routes" streams
done
python3 -B "$PD/bw5_ladder.py" --a "$RAW_A/t2007-A" --b "$RAW_B/t2007-B" --ds "$RUN/bw6-single-large/worker.json"
```

large 和 small 分别对 2007 和 2006。P=8 先确认预算，streams 复现 BW5 时改 INLINE=0。先做 A/A。保持相同核数和内存。BW5_CPUS 每个 D 进程一个逗号分隔的 CPU 列表，进程间空格分隔。可另给 BW6_POLL_CPUS，每个进程每条逻辑轨一个独占 CPU，必须是该进程列表的真子集。直读在预绑定前配置 poller，预绑定后在两组中移除提交线程的轮询核。确认 pin_ok、实际 TID 与迁移，代理轮询线程在 A 单独绑定。其他线程仍需实查。以固定计划 P4、P8 为主复测代理，同时测 4×64、混合短长批和长时间冷页。

按下列顺序每次只改一个变量。均用 DS_NATIVE_READ_ 前缀。每轮重复同样的检查，计数为零时先解释策略未触发的原因。

1. WR_METRICS 固定 1，BATCH_METRICS=0/1，核对 metric_batch_samples 与 WR 相等、metric_batch_calls、直方图和锁热点。另设 0/0 估计观测成本。
2. ISSUER_LIMIT=0/1/2/4，ISSUER_MIN_PIECES=1024。比较许可等待、共享 SQ 重试和完成，检查 4×64 旁路以及长批饥饿。若 D 各自只有一批，直读作为负对照。
3. LAZY_WAKE=0/1，REAP_BURST=1/2/4/8 分开跑。保留 GROUP_WAIT=1、READY_FIRST=1，核对 lazy_waits、burst_reaps、futex 和通知到返回，强制错误、撤销和迟到完成。
4. 保留 FAIR_SHARE=0、EARLY_CREDIT=0，实测 WR_BUDGET=512/1024，确认实际峰值有变化。单会话分别加 JETTIES、SUBMITTERS、RAIL_PARALLEL，核查各 SQ 的选择、实用和重叠。用 2J 核对。对 bw4 先 PY_THREADS=2 复现，再 1、1+INLINE，测会话并发 1/2 和整批 ready。不要只看 SDK p99。
5. 先单变量，后组合，最后撤掉各项检查净贡献。按时间顺序存 A1、B1、B2、A2，再一个独立完整区组。bw6_abba.py 接受 8 个及以上按时间排列的原始 DS JSON，同一签发模式、同机同一次启动的单调时钟。示例中的目录按运行时实际命名替换。

```bash
"$BW6_PYTHON" -B "$PD/bw6_abba.py" --factor BATCH_METRICS \
    "$RUN"/metrics-{1,2}-{a1,b1,b2,a2}/worker.json
```

检查两臂的实际开关。REAP_BURST 只接收 1 对 N，WR_BUDGET 的高预算臂要求每进程高水位超过低预算。覆盖不足时保留普通分析结果，不能称开关收益。两区组只用于方向判断。至少按统计单位分别积累 1000 项后才作该单位 p99 决选。正式结论附独立重复区间、A/A 噪声与慢样本。有关联的 SDK 调用不能作为相互独立的统计重复。

### 2G.4　定位、迭代与结束

- 用 2009 和 scale-j4 形状延长发流，分别追加 --perf stat、--perf record、--perf cache、--perf spe。与 --trace、--provider-perf 分开。检查 perf_control=1、实际样本数、lost、运行/复用比例和符号解析率。perf-0.data 等仅存本机临时目录。用 perf report --stdio、perf annotate --stdio 和 profile_samples.py 分析具体函数、DSO 及指令偏移，检查慢 SQ 与其余 SQ 的差别。A/B 两端只在签发者启用控制命令。不得把未采到样本解释为零开销。
- 依第 6 节用 profile_rows.sh 对具体 PID 或 ROW_TID 采 threads、stat、cpu、cache、wait、futex、sched、spe。独立窗口采 ftrace 的 sched_switch、sched_wakeup、IRQ 与 futex，按 TID 过滤，在获准的私有 tracefs 实例启用，结束后恢复。区分运行、唤醒到执行、未就绪睡眠、系统调用、迁移、SMT 干扰。记录空闲背景和有无采样的差异。SPE 关联长延迟 load、LLC/dTLB、共享写热点和页型。设备 UMMU/TLB 另取硬件证据。只用已分配的 1 GiB 池做双端 A/B，核实实际映射，禁改系统配置。
- 用 --trace 复现 1131、1132 的 4 SQ 长尾。SPARSE_WINDOW.lanes 按 SQ 编号，entry、last_post、first_cr、last_cr、exit 是相对窗口 start_ns 的偏移。逐窗比较迟到的线程、最后在途时间、CPU 与墙钟差、peak、polls、empty 和完成数。若首个完成延后且线程未运行，先查调度。若持续 on-CPU 空轮询，再查对应队列和物理路径。保留最慢窗前后一窗及正常对照，另做无 TRACE 独立复测。
- 对代理单独开 TRACE=1。比较 post_profile 的等待墙钟和线程 CPU、无额度尝试、余项、实际 provider 调用，结合 D 会话与 A Worker 阻塞。每次先提出能证伪的假设，至少三轮定位、修改、故障覆盖、无观测 ABBA、记录保留或回滚，继续到收益被证实或有明确的资源阻断。允许在隔离分支开发，现场保存可重放文本补丁。不得把某个固定 WR/s、一次峰值或低 CPU 直接认作硬件极限。
- 用第 4–6 节在真实 vLLM、SGLang 跑候选和基线，128 步冷/热/封页、同批并发、回收和 GPU ready 单列。只按实际覆盖写结论。归档至现场私有目录，最多 50 份纯文本、每份最多 5000 行，含失败编号和完整配对、哈希、精简计数与分母、慢窗上下文、采样摘要、优化前后和补丁。禁止复制原始地址、凭据、配置、二进制或编码后的二进制。不得向外传输，也不得推送现场 Git。

## 2F　BW5 复现参考

### 2F.1　先完成无 DS 的双端基线

工作目录只初始化一次。若启动指令已拉取 onload_tests，直接使用其 WORK，创建各自未用的 RAW 目录。不要先跑数小时 DS 压测。对两端新环境按 2D.1 和 2C.1 重新核实驱动、固件、动态库、设备与物理口映射、CPU、IRQ、NUMA、锁页额度和双端空闲计数，记录现场实际条件。只用已准备且与 B089 匹配的 UMDK 源及库。第 2D.2 的旧手工命令作为补充，无需重复构建。

```bash
set -euo pipefail
umask 077
export PD="$ONLOAD/docs/compat/pd-snapshot" RAW="$WORK/raw-bw5"
mkdir -m 700 "$RAW"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_B089_SRC:?}" "$RAW/probes"
export PROBE="$RAW/probes/urma_sparse_probe" PT="$(command -v urma_perftest || true)"
ldd "$PROBE"
python3 -B "$PD/bw5_native.py" --help
```

各端将本机路径别名到设备、EID 索引的映射写入私有 JSON，示意如下。替换占位符与 CPU，保证在当前 cpuset 允许范围。两端别名相同但索引独立。peer 为另一台机器控制地址，bind 可选。局部配置与完整 stdout 不进入交付目录。设置 SIDE 为本机 A 或 B，PORT 为本次批准的空闲起始控制端口，CFG_RAW 指向本端文件。

```json
{"paths":{"p0":["udmaXX",0],"p1":["udmaYY",0],"bond":["bonding_dev_0",0]},"cpus":[2,3,4,5,6,7,8,9],"peer":"PEER_CONTROL"}
```

两端各加载同一函数。每一行代表一次双端实验，按顺序逐行运行，两端使用相同 trial、路径别名、负载与端口。READ 先 B 后 A，WRITE 先 A 后 B。先确认服务端已就绪。多实例用连续控制端口，发起端自动设本机未来 12 秒的统一起点，准备不及时另开新号调长。只有在双方本地确实完成后才进入下一行。禁止把 dry-run、cpu_mock 或单端成功写入性能表。

```bash
bw5_raw() {
    local id=$1 op=$2 paths=$3 route=$4 tool=$5 bin=$PROBE
    shift 5
    local extra=()
    if [[ $tool == perftest ]]; then bin=${PT:?missing matching perftest}; fi
    if [[ $paths == *,* && ( $SIDE-$op == A-read || $SIDE-$op == B-write ) ]]; then
        extra+=(--start "$(( $(date +%s) + 12 ))")
    fi
    python3 -B "$PD/bw5_native.py" --side "${SIDE:?}" --config "${CFG_RAW:?}" \
      --trial "$id" --binary "$bin" --tool "$tool" --port "${PORT:?}" --op "$op" \
      --paths "$paths" --route "$route" --out "$RAW/t$id-$SIDE" "${extra[@]}" "$@"
}
bw5_raw 1001 read p0 ctp perftest --bytes 2097152 --iterations 4096 --chain 1
bw5_raw 1002 read p0 ctp perftest --bytes 584 --iterations 1048576
bw5_raw 1003 write p0 ctp perftest --bytes 584 --iterations 1048576
bw5_raw 1004 read p0 ctp sparse --requests 4 --pages 128 --rows 256
bw5_raw 1005 read p0 ctp sparse
bw5_raw 1006 read p0 ctp sparse --gap 584
bw5_raw 1007 read p0 ctp sparse --split
bw5_raw 1008 write p0 ctp sparse --group 1
bw5_raw 1009 write p0 ctp sparse --group 4
bw5_raw 1010 write p0 ctp sparse --group 8
```

先用 --plan-only 查看参数，实际运行移除该选项。原厂工具仅做连续、重复地址和基础调用对照，不提供逐字节验收。若裸设备不支持 CTP，单列 rtp，不能与 bond CTP 混比。单次程序仅用于筛选。正式测量按 2F.5 扩大样本。若某端没有原厂二进制，使用现场匹配源码构建工具。该项受阻时继续独立探针，避免无关依赖中止其余实验。

### 2F.2　多口、同一批多线程和 UMDK

下列 p1、p2、p3、bond 仅在实际存在且验证可达后启用。记录失败、能力值与最接近的合法参数。先用单路径逐个校准，按[拓扑采样](bw-topology.md)记录共同窗口 B TX、A RX 与反向计数、包数、重试、单位和空闲漂移。两端同步误差、客户侧开始结束时间和物理口可用性必须写出。

```bash
bw5_raw 1101 read p0 ctp sparse --provider-perf
bw5_raw 1102 read bond standalone sparse --provider-perf
bw5_raw 1103 read bond iodie sparse --provider-perf
bw5_raw 1104 read bond port sparse --min-active 2 --provider-perf
bw5_raw 1105 read p0 ctp sparse --jettys 2
bw5_raw 1106 read p0 ctp sparse --jettys 4
bw5_raw 1107 read p0,p0 ctp sparse --depth 256 --burst 4 --reuse
bw5_raw 1108 read p0,p1 ctp sparse --depth 256 --burst 4 --reuse
bw5_raw 1109 read p0,p1,p2,p3 ctp sparse --depth 128 --burst 4 --reuse
bw5_raw 1110 read bond,bond,bond,bond port sparse --min-active 4 --depth 128 --burst 4 --reuse
```

1. 无采样重复 1101–1104。记录实际 JFR、设备、协议、优先级与 active_count。检查 BOND 和 UB 两层的 post、poll 计数，应用每 post 的子提交数、每次子提交 WR 数、计数覆盖率和空轮询。若确有拆链，先做同协议、同核数、相同总在途量的显式设备并行。验证故障保持、租约和错误处理后才可讨论用它替代软件 bond。采样诊断和正式无采样数据分开。
2. 对每种可行拓扑分别跑相同流数的单口重复、显式多设备和 bond 多实例。比较同 die、跨 die、四路，分别固定总量与每流深度。使用同方向大块和离散负载。用 --pattern packed --rows 24 --bytes 1048576 进行支持双端校验的连续对照，确认内存足够。校核总工作量，禁止把不同流数的单窗时延直接比较。先控制总核数，再增加核数。物理计数空缺只能报告逻辑并发。
3. 单一实例用 --jettys 1、2、4、8 测一个批次多个线程，与多个独立实例分开。看每路实际完成、并发时间、CPU、调度和总时长。原厂 -J 是单线程轮转，多个 SQ 共用 JFC，按 J×T≤C×Q 配置。不可称为原生多线程证据。选择深度时同时检查 JFS、JFC、每路有效链数、内存和 CPU 预算。
4. 每个保留候选做 --trace 和 --provider-perf 两次独立诊断，随后关闭计时重跑。若底层库缺少 API、子调用样本空或覆盖率不足，保留失败，检查实际绑定符号和对应动态库。按[源码取证](bw5-provider.md)统计本地诊断版的物理 post、DSQE、DB、延迟敲门及 retry。不能从上层 post 次数推算门铃。

### 2F.3　确定还能提升多少

按表分组改变一个变量，初筛后对相邻组合补点。先每组 8 窗检查内容，再 64 窗筛选。对最佳、反例和参照组用相同窗口、运行时长及 CPU 预算复验。记录方向、实际参数和不同组为何不可比。

| 变量 | 对照与证据 |
|---|---|
| 固定总在途量 | --depth 128、512、1024、2048、4096、8192；配套增大 --jfs、--jfc。--chain 1、8、16、32、64、128、256。--poll 1、8、16、32、64。先在单队列找到拐点，再放大总量。实际队列以建队结果为准。不能把 64K 逻辑 WR 自动当作单链或硬件深度 |
| 访存和通知 | --pattern packed、strided、input、sorted，逐一比较 --reuse 与轮换，--burst 1、4、8。固定核数，按近端和跨 NUMA 分配。用独立队列测 --lock-free。只在隔离裸设备原厂工具用 --cq-mod 1 与等于链长对照。生产和校验探针逐 WR 通知。链尾验证按 2C 的隔离实验执行 |
| 合并与传输 | 精确、--gap 584、--split，WRITE --group 1、2、4、8、13，加 745 行尾组。固定有效行和工作集。若 WRITE 数据面胜出，补 2BW 的 --transport write，测请求通知、B 查表组装、确认、重排和回收后的总收益 |
| 多实例供给 | 同一物理口 1、2、4、8 独立队列和不同物理口各一条。先保证每流真正重叠，记录 all_active_fraction、duty、每流速率和核占用。重叠很低时增大 burst，缩小每窗验证空洞，仍须逐字节核验。无法持续供给时说明原因，保留连续 perftest 对照 |

双端都必须完成，单端的 local_complete 仅表示该端执行完毕。同一现场已有授权共享目录时用下列命令，不搬出现场。不能共享时分别在两端校验，按 trial、角色、形状摘要、载荷、地址轨迹与实际成员人工勾稽，标成尚未通过双端脚本，不得伪造另一端结果。

```bash
python3 -B "$PD/bw5_ladder.py" --a "${RAW_A:?}/t1005-A" --b "${RAW_B:?}/t1005-B"
```

### 2F.4　再逐层接入 B089

按第 1、2 节验证 P/D、注册、Client 拒绝、Worker 代理、单一可信域授权与回收。DataSystem 必须为 d81f5533eca9230323e89e846fdac7069e7c7141。确认正式 Worker、客户端、pybind 的实际哈希。核对精确单口后才加多轨。DS_HISPARSE_UDMA_RAILS 与 DS_HISPARSE_CLIENT_UDMA_RAILS 各自独立，bond 使用专用配置。以两端真实物理增量为证。新脚本不替你启动服务，A Worker 和 D 的专用 shell 必须先 source bw5_env.sh，再覆盖本次唯一变化的开关。每次重新创建对应进程，确认开关实际生效。

```bash
source "$PD/bw5_env.sh"
python3 -B "$PD/check_bw5_positions.py" "$UMDK_B089_SRC"
CFG5="$RUN/config-bw5.json"
python3 -B - "$CONFIG" "$CFG5" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    cfg = json.load(f)
cfg["window_bytes"] = 268435456
with open(sys.argv[2], "x") as f:
    json.dump(cfg, f)
PY
routes=worker
# 仅限已批准且验证拒绝的专用可信域，才执行 export BW5_TRUSTED=1 并令 routes=both
PLAN_ONLY=1 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/plan-old" "$routes" bw4
bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/short-00" "$routes" small
bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/large-00" "$routes" large
artifacts=("$RUN/large-00/worker.json")
if [[ $routes == both ]]; then artifacts+=("$RUN/large-00/client.json"); fi
python3 -B "$PD/bw5_ladder.py" --a "$RAW_A/t1005-A" --b "$RAW_B/t1005-B" --ds "${artifacts[@]}"
```

- 先核对内存和锁页预算。small 是 4×64，large 是 1×8192，均 64 个轮换窗。分别配 1004、1005。1006 另设 DS_NATIVE_READ_COALESCE_GAP=584、DS_NATIVE_READ_MAX_EXTRA_PCT=50。保持相同布局和授权，重启对应签发进程。以同一轨迹、自校验通过、实际 WR 和字节相同为前提。不一致时先查分轨切分、阶段开关和有效链长。禁止编辑 JSON 消除差异。
- streams 是每进程 1×8192，默认 P_COUNT=8、WIN=8、BURST=1，固定一窗循环。对应原生加 --steps 8 --reuse，--paths 中重复与进程数相同的别名，匹配 --burst。先 P_COUNT=1，再 2、4、8。bw4 形状固定每进程 4×8192、burst 8、两 Python 线程、默认 8 窗，复核原版每进程每窗 32 个 SDK 调用。此组只做 DS 历史对照。先用 WIN=8，再 32，正式仅扩大候选，完整复现才取 1024。四请求每组上下限需核查约 2.45 GB 远端对象和授权，另需 2 GiB 接收窗口、模板、额外字节及运行时开销。以 PLAN_ONLY 输出为下限，加上 A/B Worker 余量。超预算时双方同步降档。
- 以 BW5_CPUS="2,3 4,5" 指定两个 D 进程各自的逻辑核集合，改用本机许可的 CPU。另查所有线程的实际亲和性、NUMA 与迁移，A、B 进程分别统计。超过八进程需显式 MEMORY_BUDGET_MIB。启用 DS_NATIVE_READ_RAIL_PARALLEL 时同时给 REQUIRE_RAILS。并行证据用 2J 及 2D 的实际计数和时序。
- 在原版代理压力形状先比较 PY_THREADS=2 与 1，同一会话限额先固定 1，再对双线程测 2、4。保持批次和请求总数。分别对 D 直读和 A 代理测试。双路允许时用 both 与 reverse 交替，按同一 config、轨迹、WR、post 及 RPC 数校验。若直读被拒，记录拒绝并继续代理，不降低授权要求。
- 分别运行下述四种 (FAIR_SHARE, EARLY_CREDIT) 组合。用 00→01→11→10 筛选再逆序，切换前重启实际签发进程。核对 fair_batches、fair_limited_batches、early_credit_posts、credit_stalls/posts、实际峰值在途与队列深度。低并发回退、分轨争用和轻重请求混合都需测。以下示例为 11 一组，必须另录各独立新目录。

```bash
source "$PD/bw5_env.sh"
export DS_NATIVE_READ_FAIR_SHARE=1 DS_NATIVE_READ_EARLY_CREDIT=1
# 将相同配置用于本轮专用 A Worker，重启并核对后执行
P_COUNT=8 WIN=8 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/streams-11" "$routes" streams
P_COUNT=8 WIN=8 bash "$PD/bw5_ds.sh" "$CFG5" "$RUN/history-11" "$routes" bw4
```

对相同路由不同配置用 compare_bandwidth.py --strict-pair --replay-input --evidence 新文件 结果文件列表。对不同路由相同配置用 --route-pair。bw5_ds.sh 内置回放及路由检查。再独立用第 2J 节改变 DS_NATIVE_READ_JETTIES、SUBMITTERS、POST_BURST、PIPELINE、WR_BUDGET 和 DS_URMA_POLL_BATCH 及轮询模式，区分 Python 提交线程、原生发送线程和 CQ 消费线程。对 B089 显式设备并行和 bond 均做无采样复测。不要把 JETTIES 数写成物理口数。若窗口重叠或实际队列数不足，保留失败，修复配置后换新标签测。

### 2F.5　深入剖析、迭代和归档

1. 最优、退化和基线分开做短诊断。DS_NATIVE_READ_TRACE=1、DS_NATIVE_READ_PLAN_TRACE=1 与原生 --trace、--provider-perf 分轮。按第 5 节分别采集 D、A 提交线程、CQ poller、B 侧工作线程和原生实例的 perf stat、record、report、annotate、SPE、BPF、ftrace。按 TID 对齐慢窗和邻近正常窗。列 cycles/WR、指令、cache miss、CPU TLB、远端访存、UMMU、核迁移、唤醒到运行、锁与 futex、系统调用、IRQ、NUMA、排队、分配及回收。设备侧无权限就写缺证，保留可执行替代项。不要以测量中未观察到 CPU 系统调用推断没有软件成本。
2. 按证据至少迭代三类假设。优先确认 provider 是否拆链和频繁分配、是否单核或单 CQ 饱和、DS 软件额度与会话是否争用。每次选出最大可解释项，给出能推翻该假设的预测和对照，修改配置或现场隔离源码、补失败测试，配对复验并保留或回滚。若裸设备随并行度持续增长，继续扩大发起能力直到资源边界。若软件 bond 占主导，先优化显式分流和批提交，保持故障与负载均衡语义。若链路尚空，继续检查源段布局、内存、页型及局部聚合成本。只改隔离检出和本地构建，不替换系统库。
3. 对候选按 A1、B1、B2、A2 交替，至少两轮独立启动。筛选小样本不得作为稳定 p99，决选每臂累计至少 1000 个有效调用或窗，记录样本单位、运行时长、离散程度和重启间差异。按独立重复或时间块估计不确定度。先测无变动 A/A 波动，改进需超过该波动且多轮方向一致。收益不稳、同核预算下尾部退化、错误或泄漏就回滚。校验额外字节、乱序、部分提交、超时、撤销、销毁重建和失败后的最终回收，未经证明不能改链尾完成或释放规则。
4. 用第 4 节真实框架与 GPU 独立验证最终组。覆盖 128 步冷读和热行、封页边界、随机与热点、完整 H2D 和 attention 就绪。压力结果和真实模型分开。没有模型不得报告真实 TTFT/TPOT。只在持续足量供给、深度和发起核两次扩展都无可分辨增益、双端物理流量及瓶颈证据一致时给出**当前条件下的平台**。无 UDMA/内存/链路计数时不能宣布硬件极限。
5. 第 6 节的归档另加双端能力表、原生与 DS 逐层表、调度与额度、CPU 证据、失败清单、优化过程和补丁重放。只在现场汇总经过审查的纯文本，最多 50 个文件，每个不超过 5000 行。禁止二进制、编码打包、凭据、地址、未脱敏配置、原始私有日志和数据外传。按试验号、版本、时间窗、命令模板、退出码和计数保存可追溯性。保留代表性正常窗与最慢窗及邻窗、统计分母、剔除依据和不利结果。报告每项结论能证明到哪一层，仍缺何种计数和下一步。

## 2E　BW4 复现实验　同一工作量下比较有效带宽和每层就绪时延

### 2E.1　先冻结证据，校准计算方法

BW2 已归档。若 BW3 正运行，按原计划结束后再开独立工作目录。先看[BW2 复核](bw2-results.md)和[BW4 设计](bw4-plan.md)。对前一轮实际运行目录只读核查脚本和模块的 SHA、未提交 diff、命令、依赖版本、实际 CHAIN、EVENTS、并发数和原始结果。重点说明旧脚本怎样核对额外字节、为何报告 1536 个在途 WR、8 进程的 CPU 分母和校验是否包含在墙钟内。无法恢复就标缺失。禁止复用现场宽松的跨页补丁。若已有 BW3 的物理计数，先做短重复确认机器未变，再按第 2D 节补缺。

BW2 曾发生 B Worker 退出后端口仍被占用，以及 A 启动参数误传给 B。重启前核对本次实例和端口状态，确认进程退出、资源释放、双方参数分隔正确。不得清理不明进程。第 1、2 节通过后，使用专用配置副本。以下示例的 256 MiB 为每个 D 的窗口，不能按全机共享计算。按第 2D 节确认单口可达与计数方向，先用单口。启动前把以下原生配置也写入本次 A Worker 专用启动环境，读取真实参数。只在获准的环境用 trusted 数组选择 D 直读。所有改动按进程重建，切换模式后重新准入。

```bash
export CFG4="$RUN/bw4.json"
python -B - "$CONFIG" "$CFG4" <<'PY'
import json,sys
cfg=json.load(open(sys.argv[1]))
cfg["window_bytes"]=268435456
with open(sys.argv[2],"x") as f:
    json.dump(cfg,f)
PY
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_DST_SGE=1
export DS_NATIVE_READ_CHAIN=32 DS_NATIVE_READ_PIPELINE=32 DS_NATIVE_READ_JFS_DEPTH=1024
export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_JETTY_AUTO=0 DS_NATIVE_READ_EVENTS=3
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_JETTIES=1 DS_NATIVE_READ_SUBMITTERS=1
export DS_NATIVE_READ_READY_FIRST=1 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_WR_BUDGET=512 DS_NATIVE_READ_POST_BURST=1 DS_NATIVE_READ_ALIGN_ROWS=0
export DS_NATIVE_READ_ORDERED=0 DS_NATIVE_READ_RAIL_PARALLEL=0 DS_NATIVE_READ_WINDOW_KEYS=4096
export DS_NATIVE_READ_WR_METRICS=1 DS_NATIVE_READ_REQUIRE_REGISTERED=1
export DS_NATIVE_READ_PROFILE=0 DS_NATIVE_READ_TRACE=0 DS_NATIVE_READ_PLAN_TRACE=0
export HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=0
unset DS_NATIVE_READ_CHAIN_CQE
bw4_policy() {
    export DS_NATIVE_READ_RADIX_SORT="${1:0:1}" DS_NATIVE_READ_DENSE_PLAN="${1:1:1}"
    export DS_NATIVE_READ_SPAN_VIEW="${1:2:1}" DS_NATIVE_READ_COALESCE_GAP="$2" DS_NATIVE_READ_MAX_EXTRA_PCT="$3"
}
bw4_run() {
    local tag=$1 mode=$2
    shift 2
    local auth=()
    if [[ "$mode" == client ]]; then
        (( ${#trusted[@]} )) || return 1
        auth=("${trusted[@]}")
    fi
    python -B "$PD/indexed_bandwidth.py" --config "$CFG4" --mode "$mode" "${auth[@]}" \
        --transport read --layout interleaved --schedule batches --plan-rows 8192 --seed 2026 \
        --verify-compact --output "$RUN/$tag.json" "$@"
}
bw4_compare() {
    local name=$1
    shift
    python -B "$PD/compare_bandwidth.py" --strict-pair --replay-input \
        --evidence "$RUN/$name-windows.jsonl" "$@" > "$RUN/$name-summary.jsonl"
}
small4=(--requests 4 --rows 64 --pages 128 --windows 512 --warmup 4 --pattern scatter --require-single-call)
large4=(--requests 1 --rows 8192 --pages 2048 --windows 512 --warmup 4 --pattern scatter --require-single-call)
load4=(--requests 4 --rows 8192 --pages 2048 --windows 1024 --warmup 2 --pattern scatter
       --processes 8 --submitters 2 --burst 8 --cycle-windows 1 --template-mib 256 --require-concurrent)
bw4_policy 000 0 0
bw4_run preview-s worker --plan-only "${small4[@]}"
bw4_run preview-l worker --plan-only "${large4[@]}"
bw4_policy 111 584 50
bw4_run preview-p worker --plan-only "${load4[@]}"
```

预演只读取窗口大小，不连接 DS。核对 first_process_calls、区间、额外字节、每提交线程任务数和 combined_floor_bytes。最后一组每进程每窗 32 次调用，逻辑 153,092,096 B，预期传输 227,246,080 B。两端合计内存估算约 6.59 GB，另留进程、注册池、页表、对象元数据和临时副本余量。检查服务内存、锁页限额和可用页型。工作集不满足时先缩 burst 或进程数，两个对照同步调整，禁止与不同形状作提速配对。p>8 必须显式提供 --memory-budget-mib，先预演再逐级升压。--plan-only 结果不能作为传输验收。

### 2E.2　零间隙优化、间隙成本和反例

先过小批，再测大批。首次运行可把两个数组中的 windows 改成 8，独立标签冒烟后重设。仅对通过 2D 双端校准和本节故障测试的配置进行正式配对。样例中 CPU 优化整体作为一组，之后分别做 000→100→110→111，独立反向重复。标签不能复用。小批允许保留 000。

```bash
modes4=(worker)
if (( ${#trusted[@]} )); then modes4+=(client); fi
for mode4 in "${modes4[@]}"; do
    for shape4 in small large; do
        items4=("${small4[@]}")
        if [[ $shape4 == large ]]; then items4=("${large4[@]}"); fi
        tag4="bw4-$mode4-$shape4"
        for arm4 in a1 b1 b2 a2; do
            if [[ $arm4 == a* ]]; then bw4_policy 000 0 0; else bw4_policy 111 0 0; fi
            bw4_run "$tag4-$arm4" "$mode4" "${items4[@]}"
        done
        bw4_compare "$tag4" "$RUN/$tag4-"{a1,b1,b2,a2}.json
    done
done
```

1. 固定 111、同一读取方式、同一轨迹分别比较 0/0、584/10、584/25、584/50、1168/50。先用 large4。把模式换成 random，页数分别 2048、4096，另跑 contiguous、hot、mixed 和独立留出种子。随机或热点如触及每父对象切分上限，保留未通过单调用断言的记录，按多调用单列，禁止伪称单调用。scatter 的 2048 页样例中 584/50 与 1168/50 应相同，4096 页应无节省。以逐批 oracle 为准。再固定 4×64、744 行和实际缺行轨迹检查小批与通用性。禁止把旧的 580 B 写成有效配置。
2. 先跑通用校验器和 --verify-compact 两种校验并核对结果，正式两臂必须一致。每批验证完整 wire 字节、间隙、两段 span、去重字节、区间数、WR、完成数、bind、撤销及回收。故意污染一个目标偏移、scale、跳过的字节，校验器均须拒绝。SDK 故障在隔离用例中验证部分授权、跨页、混合私有尾、封页、并发撤销和窗口不足。允许额外字节导致的预留失败重做一次精确计划。计时组出现 exact_retries、授权扩大、DMA 悬挂或未验证内容必须作废。
3. 同窗双设备只改变可达路径。先固定 WR_BUDGET=512、核数、绑定、内存页型、J、原生提交数、轮询和队列深度，再分别测 0 与 1024 的在途限制。按 2D/2C 分开做物理单口、bond 的 iodie 和 port、显式双设备、可用的四路。记录双端每口扣空闲后的字节、方向、有效窗口和负载分布。只有对应物理增量可见才认定均衡。多口带宽参照同拓扑、同方向、同时发流的连续 READ。链尾 CQE 只按已有隔离探针测试。

### 2E.3　高并发与持续吞吐

只在容量和正确性通过后扩大。保持每个点输入与计时相同，先以 p=1、2、4、8，burst=1、2、4 分开定位供给。不要把对照的 512 窗改成 1024 窗并同时提高 burst。下面演示按 BW2 负载，采用固定的一窗循环和同版精确组，隔离间隙收益。授权不足时仅运行代理。循环重用同一数据作为热工作集，另做 --cycle-windows 0 或多模板冷对照，需重新预算内存。多窗与单窗不可混配。

```bash
for mode4 in "${modes4[@]}"; do
    tag4="bw4-$mode4-p8"
    for arm4 in a1 b1 b2 a2; do
        if [[ $arm4 == a* ]]; then bw4_policy 111 0 0; else bw4_policy 111 584 50; fi
        bw4_run "$tag4-$arm4" "$mode4" "${load4[@]}"
    done
    bw4_compare "$tag4" "$RUN/$tag4-"{a1,b1,b2,a2}.json
done
bw4_policy 000 0 0
```

- --require-concurrent 要求每个窗口都存在所有进程同时处于 SDK 调用内的时段。检查 all_process_fraction、每窗偏斜、每个调用的起止。若未达到，保留失败，检查各进程预备时间、屏障、CPU 和 NUMA，另以新标签记录无断言诊断。SDK 重叠还需结合 --require-overlap、--require-parallel、--require-jetties、--require-rails 及物理口取证判断实际 DMA 并行。Python --submitters 和原生 SUBMITTERS 分列。
- 主报 workload.useful_GBps、useful_series_GBps、timed_series_useful_GBps、transfer_per_useful、每核有效吞吐、call_ns、batch_ns 与真实 ready p99。另报 GBps、logical_GBps、duty_cycle、准备和校验回收成本。verify-compact 减少验证间隙的收益单列。--strict-pair 固定负载，仍需人工核对除被测变量外的队列、拓扑、线程、频率和开关。完整计时不得用活跃窗口吞吐替代。
- 诊断单独打开 PLAN_TRACE=1 和 TRACE=1。脚本已启用 SDK profile。对最优和退化组按第 5、6 节采集每阶段 ns、CPU、off-CPU、线程亲和性、调度、系统调用、perf、SPE、BPF、ftrace。把慢窗对齐 sort、merge、锁等待、post、poll、完成、回收、远端 DDR、UMMU 和 H2D。采样轮与正式轮分开。每次改一项，至少完成计划生成、队列与传输、框架就绪三类假设的反证，按证据调整顺序。通过故障与干净重放后才保留。收益只在旧 scatter 或增加 CPU 下成立时，限制适用范围并说明代价。
- 最优组回到第 4 节。两框架实跑 128 步，单列冷页、封页、最后 drain 和热态 p99，核验真实进入 indexed、无多余 RPC、释放无泄漏。比较四种驻留方式和代理、直读，无法实测的项目写明缺口。将本节未覆盖的第 2D 节物理证据补齐。所有实验只在本机归档，严格遵守第 6 节。

## 2D　配套实验　从单口小包到四口同窗

### 2D.1　先校准实验边界

1. 读[四口校准](bw-four-ports.md)，复用上一轮已核实且环境一致的清单，单独记录驱动、用户库、provider、固件、负载均衡模式和映射变化。旧快照先离线分析，不能补造缺失的物理计数。按新会话标识采集 A、B 映射、空闲基线、逐口双向、同 die 两口、跨 die 两口及四口同向。每次确认真实连接、两端速率和独立计数。若物理口无法单独选中，继续完成可行的逻辑路径对照，保持物理归因未知。
2. 先按第 2C.1 节跑连续 2 MiB、256 KiB×16、固定 584 B，区分 RTP 和 CTP、裸设备、bond 的各策略。固定控制变量后比较单物理口和同时发流。完整应用不能拿内核循环的峰值作分母。单独执行下面的离散地址验证。上轮已通过的链尾隔离实验只在设备或软件改变时复核，生产仍逐 WR 通知。
3. 同一地址集、同一方向传输。先比较 24×584、256×584、744×584，固定 434496 B，用同一工具测 HS_ROWS×HS_BYTES 为 1×434496、24×18104、744×584。前两种是预先连续的输入，需另测从离散行整理到连续区的 CPU 和内存成本。再测 745 行、8192×656、8192×1968 和 1152 B。目标是复核旧测量成立的前提，H2H 不代表 NPU H2D。每次记录实际工作集、页型、执行核、内存节点、队列及每行有效字节。

### 2D.2　B089 原生离散探针

本次构建脚本也编译链尾探针。使用已准备且哈希匹配的 B089 UMDK 源和本机真实库，不能混用其他头文件。若第 2C 已构建，在下面改用其输出目录。编译输出中的 cpu_mock 记录只用于自检。原 perftest 将发送本地、远端和接收的 SGE 上限同时设成 --sge_num。脚本只在新目录生成 sparse_resources.c，把单边操作的远端和接收需求分别设为 1，本地 SGE 按实际配置申请，bond 附加项单独计入设备能力校验。保留源文件哈希、生成文件哈希、SPARSE_CONFIG 的 max_sge / max_rsge 和设备返回值。原 UMDK 工作树和链尾探针均不改动。以下旧示例每个实例只发一条 RM Jetty。跨口容量实验可启动多个隔离实例，分别绑定设备、EID、CPU 和控制端口，须有共同发流窗口。数据走 B→A，READ 用 B 做服务端，WRITE 用 A 做服务端。两端使用相同的 HS_*、命令、形状、传输模式、控制端口和队列参数，DEV 和 EID_IDX 用各自本地值。

```bash
bash "$PD/build_urma_tail_probe.sh" "$UMDK_B089_SRC" "$RUN/probes"
ldd "$RUN/probes/urma_sparse_probe"
export HS_STEPS=128 HS_ROWS=744 HS_BYTES=584 HS_GROUP=1 HS_SPLIT=0 HS_DEPTH=128 HS_SCATTER=1
OP=read_bw
SGE=1
route=(--ctp --single_path)
cmd=("$RUN/probes/urma_sparse_probe" "$OP" -d "${DEV:?}" --eid_idx "${EID_IDX:?}"
     -s 34078720 -n 256 -p 0 -l 16 -Q 1 -J 1 -T 256 --sge_num "$SGE" -P "${PORT:?}" "${route[@]}")
if [[ "$ROLE" == server ]]; then
    timeout 180 "${cmd[@]}"
else
    test "$ROLE" = client
    timeout 180 "${cmd[@]}" -S "${SERVER_HOST:?}"
fi
```

每轮修改后重建 cmd 数组。RTP 单路用 route=(--single_path)。bond 使用真实 bond 名、对应 EID 和 route=(--ctp --aggr_mode balance)，记录工具实际层次，以 DS 的严格配置另测 IODIE 和 PORT。逐项校验 SPARSE_CONFIG、两端退出码 0、SPARSE_CLOSED、签发端 SPARSE_RESULT 的 backend=urma 和 verified=true。每次内容、保护区、代际、队列或状态异常都中止该组合，禁用其速率。若环境不支持原生矩阵某一格，记录 API、能力、错误和最近可用参数。

| 变量 | 执行方法与解释 |
|---|---|
| 工作集及形状 | -s 是准备区容量，不计入有效载荷。默认 34078720 B 同时整除 2 和 13。行槽为可容纳的最大 2 的幂，必须能容纳一批、输出及两端保护区。SCATTER=1 对齐并置换地址、跨批轮换，0 为连续源行随批轮换，仍逐行 READ。另跑大块连续单 READ |
| READ 的两个目的 | HS_BYTES=584、HS_GROUP=1、HS_SPLIT=1、SGE=2。一个连续远端源对应本地 576 B 和 8 B 两个平面。对照 SPLIT=0、SGE=1。不得用多个不连续远端源拼成一个 READ |
| 聚合 WRITE | OP=write_bw，HS_SPLIT=0，HS_GROUP 与 SGE 同时取 1、2、4、13，每 WR 多个本地行合成一个连续远端目的，测非整除尾组。按实际能力降档。每批含额外控制同步，另跑第 2BW 的完整 DS RPC WRITE |
| 在途与链长 | 每次 post 链长 -l 取 1、8、16、32。HS_DEPTH 是 WR 总数上限，至少一链，尝试 128/512/2048，-T 和实际 JFS/JFC 均须足够。用 HS_STEPS 指定正式窗数，最多 4096。-n 取不小于 -T 的链长倍数，另预热 4 窗。每个 WR 保留 CQE |
| 时间和计数 | 每批有效 B=rows×row_bytes，WR=ceil(rows/group)，post=ceil(WR/chain)。active_ns 是发起端投递至末次完成并做内存栅栏的合计，含状态检查。issuer_cpu_ns 为相应线程 CPU。series_ns 还包括重填、间隙、本端校验及 WRITE 的批间握手，未含最终对端验证确认。仅全流程完成后可采信。另报首尾墙钟、物理量和控制成本 |

### 2D.3　真实 DS 单批对照

先按 2J.2 首个代码块定义 jetty_run、short、large 并跑基线。再按 2C.2 确认签发端、单口和两口。所有开关在相应进程启动前设置，切换配置重建相关进程和会话，核对实际值。每次用新标签。只允许 D 在已批准的信任域额外测 client。禁止让两台机器相互照抄本地 EID。

```bash
export DS_URMA_STRICT_DEVICE=1 DS_URMA_POLL_SPIN=0 DS_URMA_POLL_STATS=0
export DS_NATIVE_READ_EVENTS=3 DS_NATIVE_READ_CHAIN=32 DS_NATIVE_READ_PIPELINE=16
export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_JETTY_AUTO=0 DS_NATIVE_READ_JFS_DEPTH=1024
export DS_NATIVE_READ_WR_BUDGET=512 DS_NATIVE_READ_ALIGN_ROWS=0 DS_NATIVE_READ_POST_BURST=1
export DS_NATIVE_READ_ORDERED=0 DS_NATIVE_READ_RAIL_PARALLEL=0
unset DS_NATIVE_READ_CHAIN_CQE DS_URMA_POLL_CPUS DS_URMA_PORT_EIDS
unset DS_HISPARSE_UDMA_RAILS DS_HISPARSE_CLIENT_UDMA_RAILS
# bond 基线。先用 iodie 和 2，再用 port 和 4。每次修改需重新部署并换标签
export DS_UB_DEV_NAME="${BOND:?}" DS_UB_DEV_EID="${EB:?}" DS_URMA_REQUIRE_BALANCE=1
export DS_URMA_BALANCE_LEVEL=port DS_URMA_MIN_ACTIVE_PORTS=4
export DS_NATIVE_READ_JETTIES=4 DS_NATIVE_READ_SUBMITTERS=2
# 重建并核对 URMA_RAILS 和真实 JFR
jetty_run port-b1 worker 64 "${large[@]}" --require-single-call --require-jetties 2
# 再单改 POST_BURST=4，重建后验证是否摊薄并行派发
export DS_NATIVE_READ_POST_BURST=4
jetty_run port-b4 worker 64 "${large[@]}" --require-single-call --require-jetties 2 --require-parallel --require-burst
```

严格 bond 失败先定位初始化、选路或资源问题。不得把宽松回退称作 BALANCE。软件 bond 是一个逻辑设备，不能加 --require-rails 4。以下为四个已校准端点的显式对照，例中一个设备对应两个不同索引。若实际有四个不同设备则按实际填写并保持默认设备唯一约束。若仅有两条经确认路径，按 2C.2 做双路，删去四路断言并记录未覆盖项。

```bash
unset DS_URMA_BALANCE_LEVEL DS_URMA_MIN_ACTIVE_PORTS DS_URMA_REQUIRE_BALANCE DS_URMA_POLL_CPUS
export DS_URMA_PORT_EIDS=1
export DS_HISPARSE_UDMA_RAILS="${DEV0:?}:${EP00:?},${DEV0}:${EP01:?},${DEV1:?}:${EP10:?},${DEV1}:${EP11:?}"
export DS_HISPARSE_CLIENT_UDMA_RAILS="$DS_HISPARSE_UDMA_RAILS"
export DS_NATIVE_READ_RAIL_PARALLEL=1 DS_NATIVE_READ_JETTIES=1 DS_NATIVE_READ_SUBMITTERS=4
export DS_NATIVE_READ_POST_BURST=1 DS_NATIVE_READ_ALIGN_ROWS=0
checks=(--require-rails 4 --require-single-call)
odd=(--requests 1 --rows 745 --pages 1024)
# 重建后验证各路导入、注册、权限和读回
jetty_run explicit-b1 worker 64 "${large[@]}" "${checks[@]}"
jetty_run odd-byte worker 64 "${odd[@]}" "${checks[@]}"
export DS_NATIVE_READ_ALIGN_ROWS=1
# 重建，单独比较拆行
jetty_run odd-row worker 64 "${odd[@]}" "${checks[@]}"
jetty_run aligned-b1 worker 64 "${large[@]}" "${checks[@]}"
export DS_NATIVE_READ_POST_BURST=4
# 重建，单独比较派发
jetty_run aligned-b4 worker 64 "${large[@]}" "${checks[@]}" --require-parallel --require-burst
jetty_run small-b4 worker 64 "${short[@]}" "${checks[@]}"
if (( ${#trusted[@]} )); then
    jetty_run aligned-b4-d client 64 "${large[@]}" "${checks[@]}" --require-parallel --require-burst
fi
```

- 先在等总预算 512 下固定其他变量，依次试 1、2、4 路。再扫预算 128/512/2048 和 0，单路仍受每路深度约束，记录实际峰值。对照 J、提交者 1/2/4、burst 1/2/4/8 和轮询策略。单提交者仅用 burst=1。不要让挑战组增加总预算后把收益全归给多口。各组合先冒烟，用测量决定扩大哪些参数。
- --require-burst 要求并行 post 总数超过并行派发次数乘提交者上限，属于充分条件。--require-parallel 要求实际提交重叠。--require-rails 只看有流量的逻辑设备。短批、额度不足及低并行情况可单独记录未达门限的原始结果，不将失败改成通过。核对每路净字节、bytes/WR、WR/post、posts_per_parallel_dispatch、实际峰值、信用停顿和 p99。计数须与实际合并后的区间数对应。用 --cycle-windows 对齐双端采样，方法见 2C 与四口校准。
- 各阶段都保留负测。覆盖重复 EID、错误映射、B 缺失一路注册、过小预算、部分投递、异步错误、CQ 信用耗尽、超时迟到与关闭重建。异常使用专用会话或模拟注入，禁止操作物理链路或共享服务。核对未排空窗口不复用，不泄露跨请求数据。
- 从最优大批设置回到 4×64、稀疏小批和两框架的同一轨迹。对照真实 HBM、本地框架 pinned、本地 DS、远程 DS，分别计元数据、远程提交与完成、H2D、整层就绪，分开首次交接与稳定 128 步。按第 4–6 节做多轮单变量优化、系统剖析及交付。达不到物理归因条件时依然可报告 SDK 和整层耗时。

## 2C　配套实验　带宽和时延对照

### 2C.1　冻结证据，识别可用路径

1. 复用上次双机知识和获准服务配置。上轮 B089 9acaef6a3、onload_tests f880c54ae 的 65 组应用与 17 组裸测已经返回。先看[复算](bw-review.md)。若现场保留原始窗口，补充 jfs1024-d1/dp8、dir-sp0/1-d1、cq-off/on、双设备首错的原始参数和进程库版本。旧 accepted 补丁混入了 ChainTailCqe 片段，不在新版本重放。此轮构建已独立实现三种轮询策略。
2. 严格按[双端拓扑](bw-topology.md)第 3 至 5 节采集和校准。建立成员设备、EID 下标、IODie、物理端口、peer、NUMA、速率和计数器对应关系。每条链路单独做双向 READ / WRITE 与内容验收，再同时发流。记录孤立端点、共享端口和瓶颈链路。先测物理单口，再测 standalone、active_backup、BALANCE、独立双设备和所有可达独立口。启动成功、双 Jetty 或两条逻辑 rail 均不能验收多口。缺计数时保留能力边界，继续其他组。
3. 分别测 584 B、7592 B、64 KiB、2 MiB。584 B 先固定 Q=1 扫链长 1/8/16/32，再在同一裸口、同一链长比较 Q=1 与 Q=L。大消息和软件 bond 固定 Q=1。总迭代与字节配平，按实际返回的 JFS/JFC 深度、J=1/2/4/8 和每队列在途量扫描。进一步区分同核多队列、不同核多队列、独立进程。至少测单向与双向各一组，不把双向和当单向容量。对长时间发流使用真实交叠时间和双端同一窗口。对工具未返回完整结束状态的多流组整组标无效。
4. 使用[链尾探针](bw-order-audit.md)的 plain / ordered / tail。仅限裸 UDMA、独占物理 SQ、合成数据及专用进程。逐行核对内容、保护区、状态、超时与实际 CQE 数量。普通链对有序链测栅栏成本，有序链对有序尾通知测节省。失败停止该组并保留证据。缺少单项错误传播与回收保证，禁止在 DS 或软件 bond 上省略通知。

### 2C.2　同一 SDK 调用的多口实验

先按第 2J.2 节首个代码块定义环境、jetty_run、short 和 large，基线先用单设备。各组改动在实际发起端启动前设置并重建相关会话。A 代理修改 A Worker，受信直读修改 D，B 按本端设备配对。每组核对真实加载库、requested_ctp_priority、actual_priority、URMA_RAILS、URMA_POLL_CONFIG 及指标。配置 `--urma_event_mode=false` 后再用轮询开关。只在诊断时打开日志和计数。任何设置失效均标记失败并定位。

```bash
export DS_NATIVE_READ_EVENTS=3 DS_NATIVE_READ_CHAIN=32 DS_NATIVE_READ_PIPELINE=8
export DS_NATIVE_READ_JFS_DEPTH=1024 DS_URMA_POLL_SPIN=0 DS_URMA_POLL_STATS=0
export DS_URMA_STRICT_DEVICE=1 DS_NATIVE_READ_ORDERED=0 DS_NATIVE_READ_RAIL_PARALLEL=0
unset DS_NATIVE_READ_CHAIN_CQE DS_URMA_BALANCE_LEVEL DS_URMA_MIN_ACTIVE_PORTS DS_URMA_REQUIRE_BALANCE
unset DS_HISPARSE_UDMA_RAILS DS_HISPARSE_CLIENT_UDMA_RAILS
# A、B、D 分别选择本端已通过校准的物理设备及索引
export DS_UB_DEV_NAME="${P0:?}" DS_UB_DEV_EID="${E0:?}"
# 重建和准入后运行
jetty_run base-p0-w worker 64 "${short[@]}" --require-single-call
if (( ${#trusted[@]} )); then jetty_run base-p0-d client 64 "${short[@]}" --require-single-call; fi
```

- 物理口分别跑单口组。按 2J 执行同一连接的多 Jetty 矩阵。相同 J、深度、核数和预热条件下单变量切换 EVENTS=2/3、POLL_SPIN=0/1/2，模式 2 扫 4/16/32/64 µs，轮询取数上限 DS_URMA_POLL_BATCH 取默认、8、16，裸口另试 32/64。用 DS_URMA_POLL_CPUS 指定每路一个可用核并验 pin_ok。额外对比 DS_NATIVE_READ_ORDERED=0/1，仍收齐每项。对 4×64 的链 32 只有八次应用 post，不能因提高到深度 64 就声称并发 64。利用 8192 行提高在途压力。
- bond 先关闭 ORDERED，清除两类显式设备列表。按下例在双端切换实际设备及层次。先验证配置受理、已启用/活跃成员，再根据计数验收。若 fail-fast，保存具体失败点和单口恢复，不得去掉检查后计为成功。

```bash
export DS_UB_DEV_NAME="${BOND:?}" DS_UB_DEV_EID="${EB:?}"
export DS_URMA_REQUIRE_BALANCE=1 DS_URMA_MIN_ACTIVE_PORTS=2 DS_URMA_BALANCE_LEVEL=iodie
export DS_NATIVE_READ_JETTIES=1 DS_NATIVE_READ_SUBMITTERS=1 DS_NATIVE_READ_ORDERED=0
# 两端重建后运行，第二组改为 port，重建并改名。两个层次各测 J=1/2/4
jetty_run bond-iodie-w worker 64 "${short[@]}" --require-single-call
```

显式设备组必须给所有参与方使用同顺序、对应可达的本地设备对。按各自权限在 Worker 和直读进程中设置相应变量。先完成每一条单路握手，再组合，失败从设备选择、CTP、导入、对端实例、JFR、注册范围和首个状态逐层定位。先测试单线程交错，随后固定每路 1 个 Jetty、每路相同深度，用 2 个原生提交者。仍只有一个 Python 调用者。

```bash
unset DS_URMA_BALANCE_LEVEL DS_URMA_MIN_ACTIVE_PORTS DS_URMA_REQUIRE_BALANCE DS_URMA_POLL_CPUS
export DS_HISPARSE_UDMA_RAILS="${P0:?}:${E0:?},${P1:?}:${E1:?}"
export DS_HISPARSE_CLIENT_UDMA_RAILS="$DS_HISPARSE_UDMA_RAILS"
export DS_NATIVE_READ_JETTIES=1 DS_NATIVE_READ_SUBMITTERS=1 DS_NATIVE_READ_RAIL_PARALLEL=0
# 双端重建
jetty_run rails-s1-w worker 64 "${short[@]}" --require-rails 2 --require-single-call
export DS_NATIVE_READ_SUBMITTERS=2 DS_NATIVE_READ_RAIL_PARALLEL=1
# 重建 A，受信直读另以新 D 执行。要求实际并行证据
jetty_run rails-s2-w worker 64 "${short[@]}" --require-rails 2 --require-single-call --require-parallel
if (( ${#trusted[@]} )); then
    jetty_run rails-s2-d client 64 "${large[@]}" --require-rails 2 --require-single-call --require-parallel
fi
```

对代理和获批的直读分别配齐单口、bond 与显式设备的同形状 A/B。--require-parallel 要求计时区至少一次 C++ post 重叠。另以 parallel_overlap_groups 除以原生调用次数，统计有重叠的调用比例。--require-rails 2 只校验逻辑流量。对更小 payload 允许只选择一路，单独关闭跨路强制检查。增加小请求、4×64、同一调用 8192 行、逻辑 65536 行拆分，按等总额度和每路满额度各测。与同向 RPC WRITE 对照时重置 READ 并行、ORDERED、队列与 TRACE 开关，按 2BW 的 WRITE 组独立执行。复核远端 SELECT、SGE 数、门铃、B CPU、RPC 往返和 ACK。

### 2C.3　同步取证与持续负载

另开诊断组。用 --cycle-windows K 轮换预生成输入，先用 4 组，再以默认新输入复验。K≤64，标记数据≤128 MiB/进程。两种轨迹分开，保持唯一行数、总字节和访问距离可解释。按试跑校准 windows、burst 和 bins。下面例子为 D 端单进程的连续组，使用第 2 节的 CONFIG 和授权数组。A、B 分别在独立终端运行拓扑指南的 sample，给三者相同的 START，留足准入、建连和预热，最长提前 300 秒。至少提前一整个采样段加 0.15 秒完成预热。实际触发在 START 后 0.1 秒，最后一个活动区间结束前 0.1 秒须结束。工具会等到空闲尾段之后才退休。窗口不合适重新校准。

```bash
: "${START:?future epoch}" "${TAG:?new trial name}"
proof=()
if [[ ${DS_NATIVE_READ_RAIL_PARALLEL:-0} == 1 ]]; then proof=(--require-rails 2 --require-parallel); fi
if (( ${#trusted[@]} )); then
    python -B "$PD/indexed_bandwidth.py" --config "$CONFIG" --mode client "${trusted[@]}" \
      --transport read --layout interleaved --requests 4 --rows 64 --pages 128 --pattern scatter \
      --processes 1 --submitters 1 --schedule batches --burst 8 --windows 512 --warmup 4 \
      --cycle-windows 4 --capture-at "$START" --bins 8 --bin-seconds 1 "${proof[@]}" --output "$RUN/$TAG.json"
    python -B "$PD/compare_bandwidth.py" "$RUN/$TAG.json"
fi
```

1. 将上述连续组切换至 worker 并去掉信任参数。另测 2/4/8 个 D 进程，给共同窗口数和起点偏斜。分别报告 SDK 活跃窗口 GBps、包含校验和间隙的 series_GBps、duty_cycle、每秒 WR 和实际物理口占比。A/B 净字节需双端校准、空闲扣除和有效时窗。只有包数时只报告活动。若时钟或计数不可用，结论必须保留未知。
2. 回到单调用组比较分段 p50/p95/p99、最慢 1% 和调度轨迹。仅诊断组开 DS_URMA_POLL_STATS=1、DS_NATIVE_READ_TRACE=1，分离 post、首/末 CQE、分发、通知、等待与归还。按进程、rail 和线程用 `urma_topology.py poll` 核算累计计数差，核对 poll_errors、空轮询率、满批率、CQE/次、睡眠时长与线程 CPU。不要将 posted 当作 WR 数。分开保存 A、B、D 各线程 CPU、RSS、页型及 NUMA，采样组和无探针组配对量化扰动。
3. 按第 5、6 节对最优组和对照组执行 perf stat/record/report/annotate、Arm SPE、BPF 或 ftrace。分别检查每百万 WR 的 cycles、instructions、cache miss、访存及 TLB、锁所在缓存行、futex 和其他系统调用、调度唤醒到运行、线程迁移、CPU 亲和性与 NUMA。定位 bondp 调度、锁、udma 编码、实际物理 post、CQ 回收和通知热点，必要时只在诊断构建增加分线程计数。用 UMMU 事件验证大页假设。工具或权限不足写明缺失，禁止推算热点。
4. 自主迭代至少三个可证伪假设。优先修复多口首错，随后比较链聚合、并发提交、完成分发和核占用。每轮只改一项，记录依据、反例、正确性/异常测试、配对复测和回滚决定。保留最优版，干净检出重放补丁，并以未参与调参的输入复测。正式候选遵循 2J.3 及 4–6 节，覆盖 10 GiB、异常会话、跨路部分提交和迟到完成、真实框架及 CUDA。仅在现场本地保留脱敏文本归档，最多 50 个文件，每文件最多 5000 行。禁止外传、推送及归档二进制。

## 2J　配套实验　让一次 SDK 调用使用多个发送 Jetty

### 2J.1　交接与单队列回归

1. 核对上一轮归档和第 2BW 节的早期历史表。记录最好的原生 READ、RPC WRITE、裸口、bonding、显式设备、事件模式、链长、深度、页型、可用 NUMA 和测试未通过原因。冻结未经修改的旧版与获益补丁版，不能把未重放的现场补丁归入本次源码。现场仓库无输出权限，允许在新的本地检出修改、编译和生成文本补丁。
2. 使用第 1、2 节的全新 B089 检出，检查 `d81f5533eca9230323e89e846fdac7069e7c7141` 和实际加载库。按上轮相同条件做旧版与本版 J=1、S=1 的短对照。若旧集群不可用，记录历史差异，随后的配对仍以本版 J=1、S=1 为准。预热和旧的失败组不能混入正式计时。
3. 用第 2BW.1 节确认 RM、实际 JFS/JFC 深度和物理口统计。未获授权不要改变共享设备设置。先单裸口，再同一 bonding 设备，最后在已有独立可达路径上补显式双设备。多 Jetty 需要 RM，资源不足或 RC 应明确失败。记录预绑定、首批、稳态、销毁重建分别用了多少时间和内存。禁止仅改 D 的环境推断 A 已生效。

### 2J.2　先隔离队列数，再隔离 CPU 并发

下面的环境在每一组 **实际发起 READ 的进程启动前** 设置。Worker 代理在 A 的隔离启动脚本设置相同值并重启该实例，D 侧也设置以便核验。Client 直读在新 D 设置。变量由进程静态读取，切换组需排空，更新环境，重建并重新准入。B 上保持源对象语义和注册策略相同。正式组将 DS、SDK、CUDA 日志级别固定。以第 2 节的 CONFIG、PD、RUN 和 trusted 数组为前提。

```bash
export HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export DS_NATIVE_READ_WINDOW_KEYS=4096 DS_NATIVE_READ_COMPACT_PLAN=1
export DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_DST_SGE=1 DS_NATIVE_READ_PROFILE=0
export DS_NATIVE_READ_TRACE=0 DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_WR_METRICS=1
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=8
export DS_NATIVE_READ_EVENTS=2 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_READY_FIRST=1 DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=0
export DS_NATIVE_READ_JETTY_RUNS=64 DS_NATIVE_READ_JETTY_BYTES=32768
export DS_NATIVE_READ_JETTIES=1 DS_NATIVE_READ_SUBMITTERS=1 DS_NATIVE_READ_JETTY_AUTO=0
export DS_NATIVE_READ_REQUIRE_REGISTERED=1
ports=()
# 只加入已核实以字节为单位的物理口文件。B 的 TX 在 B 上同步采集
# ports=(--rx-bytes "p0=$RX0" --rx-bytes "p1=$RX1")
jetty_run() {
    local tag=$1 mode=$2 windows=$3
    shift 3
    local auth=()
    if [[ "$mode" == client ]]; then
        (( ${#trusted[@]} )) || return 1
        auth=("${trusted[@]}")
    fi
    test ! -e "$RUN/$tag.json" || return 1
    python -B "$PD/indexed_bandwidth.py" --config "$CONFIG" --output "$RUN/$tag.json" \
      --mode "$mode" "${auth[@]}" --transport read --processes 1 --submitters 1 \
      --schedule batches --burst 1 --warmup 4 --windows "$windows" --layout interleaved \
      --pattern scatter --plan-rows 8192 "${ports[@]}" "$@"
}
short=(--requests 4 --rows 64 --pages 128)
large=(--requests 1 --rows 8192 --pages 2048)
jetty_run w1s1-small worker 64 "${short[@]}"
jetty_run w1s1-large worker 64 "${large[@]}"
if (( ${#trusted[@]} )); then
    jetty_run d1s1-small client 64 "${short[@]}"
    jetty_run d1s1-large client 64 "${large[@]}"
fi
```

若显式预注册检查失败，先修复真实注册范围，保留失败证据。可单列关闭检查的组查明问题，不能用它验收预注册。固定上轮胜出的 EVENTS 与 JFS_DEPTH 做复核时，两臂同时设置。每次改变 A 的配置后核对新实例及授权，确保 B 的旧租约已收回。

```bash
# 多队列单 CPU。代理须先按同样变量重启 A 并完成准入
export DS_NATIVE_READ_JETTIES=4 DS_NATIVE_READ_SUBMITTERS=1
jetty_run w4s1-small worker 64 "${short[@]}" --require-jetties 2
jetty_run w4s1-large worker 64 "${large[@]}" --require-jetties 2
# 保持 J=4，增加 CPU 投递并行度。代理须同样重启 A
export DS_NATIVE_READ_SUBMITTERS=4
jetty_run w4s4-large worker 64 "${large[@]}" --require-jetties 2 --require-parallel
python -B "$PD/compare_bandwidth.py" "$RUN"/{w1s1-small,w4s1-small}.json
python -B "$PD/compare_bandwidth.py" "$RUN"/{w1s1-large,w4s1-large,w4s4-large}.json
if (( ${#trusted[@]} )); then
    jetty_run d4s4-large client 64 "${large[@]}" --require-jetties 2 --require-parallel
    python -B "$PD/compare_bandwidth.py" "$RUN"/{d1s1-large,d4s4-large}.json
fi
```

- 每一组都使用同一会话的一个调用者。脚本中的 `--submitters 1` 表示一个 SDK 调用线程，`DS_NATIVE_READ_SUBMITTERS=S` 才是一次调用内部的 C++ 并行提交上限。最先测 J=1/2/4/8、S=1、固定模式。随后固定最佳 J，试 S=2/4/8 且 S≤J，记录 TBB 实际线程、亲和性、CPU 秒、迁移、抢占与占用。若某档无改善，用反向顺序证实再停止扩展。单独扫深度 4/8/16/32/64，固定 J 和 S，勿同时增大所有参数。
- 核对每个正式窗口只有一次 indexed 调用、一次原生读取、`binds=refreshes=0`、代理 `rpc_calls=1`、直读 0、无 RPC WRITE、`wrs=completed`、内容逐字节正确、无残留窗口。4×64 为 149,504 B，1×8192 为 4,784,128 B。大组按 2,048 页、每 Extent 上限 256 个区间、32 个 Extent 构造。若调用拆分，先分析父对象、实际行数和区间限制。禁止把多次调用记成单调用。
- `--require-jetties 2` 要求每一计时窗口内的每调用平均未收割 SQ 峰值至少为 2。`--require-parallel` 另要求至少一次计时内原生 post 区间重叠。断言失败保留异常，再去掉该断言另起标签诊断，不能标成通过。禁用预热峰值作证。报告 `selected_jetty_sum`、`observed_jetty_sum`、`multi_jetty_groups`、`parallel_post_groups`、`parallel_posts`、`parallel_overlap_groups`、`peak_outstanding_wrs`、`credit_stalls`、`ready_reaps`，分母明确。每 SQ 字节、post 锁和 CQ 线程等若需额外采集，在单独诊断版增加按队列序号的有界计数。不得在正式版逐 WR 打日志。
- `--require-rails 2` 只用于显式双设备。单 bond 仍是一个逻辑 rail。以实际物理口同窗差分判断分流，保留 A 各口 RX、B 各口 TX、空闲背景、计数单位和时间边界；避免 RX/TX 相加、bond 与成员重复计数。计数器覆盖的墙钟与 SDK 窗口分开。若多 SQ 已生效而物理口未分流，核对 provider 的路径选择、有效 EID、实际物理拓扑，与显式双设备、同口独立进程对比。不可把单口饱和判作整机满带宽。

### 2J.3　自适应、故障和实际收益

1. 固定队列池与 S，分别试 `DS_NATIVE_READ_JETTY_AUTO=0/1`。先保留旧 `DS_NATIVE_READ_AUTO=0`，随后独立检查 1。先用 64 窗探索。补 1×1、1×64、1×256、16×16、1×2048、1×4096、1×8192、连续、热行、混合、原生 C4 对照。小组、自动收缩和单连续段无需强求两条 SQ。按固定总缺行数换请求数。增加会话并发时用第 2BW.2 节的 burst 与调用者实验，记录真实活跃读取数。先看默认阈值，再在训练集合改变 RUNS 或 BYTES 一个参数。留出未参与调参的请求形状和不同轨迹。
2. 至少对 4×64 和 8,192 行做同构建 J=1/S=1 与最佳固定、最佳自适应的 AB/BA 和独立留出复验，每臂至少 512 个正式窗口。给每组有效 GB/s、单批 p50/p95/p99/max、每百万 WR 的 CPU、总系统 CPU、端口贡献、阶段分解与跨轮稳定性。用第 2A.3、5、6 节定位 post、等待、CQ、排队和实际回收，单列 TBB 调度、锁竞争、CPU 迁移、SPE、perf、调度跟踪。时间相交时不得相加。瓶颈明显时做单变量代码修复、负例、纯计时复验和回滚。保留至少三个独立假设的证据。
3. 在隔离环境测试多队列创建部分失败、RC 拒绝、共享 JFC 额度不足、乱序完成、某条链仅接收前缀后失败、超时和迟到 CQE、Jetty 重建、连接换代、撤销及租约回收。检查旧事件不能破坏新槽，未排空窗口不可复用。只使用获准故障注入，硬件上无法注入的用源码单测并标记层次。
4. 最佳组合回到第 4 节、4.1–4.3 真实 vLLM / SGLang 页源，显式 `HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_INDEX=required HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact`，记录调用次数、每次缺行、真实队列计数、CUDA 搬运及封页。若框架层被拆分，报告原因和数据，不把 SDK 回放等同模型收益。保留本机基础路径和上轮最佳 WRITE 对照，WRITE 与 READ 的队列开关不可混用。

### 2J.4　2 MiB 和 1 GiB HugeTLB

先读 `kvaf-jetty.md` 第 4 节。只使用已有并获授权的页池，禁止改全局大页、内核参数或其他租户配置。每台主机先运行只读探针。确认各 NUMA 节点可用页、预留和锁页预算，包含所有 Worker arena、进程接收池、并行副本、测试工具和销毁缓冲。历史上曾发生服务端大页退出崩溃，先做小规模注册、READ、注销、销毁、重启和资源回归。异常即隔离该页型并留诊断，其他组继续。

```bash
python -B "$PD/hugepage_probe.py" --ummu
# B 上的 1 GiB 源池，用本机实际 PID
python -B "$PD/hugepage_probe.py" --process B="$B_PID" --require-memfd-mib B=1024 --ummu
# A 上检查代理和直读。D 的匿名候选还须与分配日志、注册长度及 NUMA 对证
python -B "$PD/hugepage_probe.py" --process A="$A_PID" --process D="$D_PID" --pool-mib D=1024 --ummu
```

- 先用普通页基线，记录 THP 实际状态。只改变 B 源池，Worker 启动使用 `--enable_huge_tlb=true` 和 `DS_URMA_WORKER_HUGEPAGE_MB=2`，再试 1024。保证实际 arena 长度为页大小整数倍。对照组取消该变量并恢复原 Worker 配置。保持逻辑容量、首次触页与 NUMA 相同，核对页型日志及 smaps。不得从 `native_read_pool_mb` 反推页型。A 的 Worker 代理目的池独立重复。关闭 huge_tlb 却要求显式页型、未对齐、页池不足等错误都要明确报告。
- 直读的 D 目的池另设 `DS_URMA_CLIENT_HUGEPAGE_MB=2` 或 1024。所有配对的 base.json 均把 `client_options.fast_transport_mem_size` 设为 1073741824 字节，不能沿用 256 MiB 的例子。保持相同 window_bytes，确认实际注册长度和匿名映射。禁用显式页型时取消变量。P 和 D 同进程或同机多实例时逐池预算。
- 先单 Jetty 后最佳组合，分开测小工作集、跨 10 GiB 的随机首次触页与热稳态、2 MiB 连续工具对照。10 GiB 用第 3A.2 节容量方案，记录实际触及历史范围，8,192 行短回放不能代替。按 `kvaf-jetty.md` 采 UMMU 命中率、页表遍历及延迟，CPU dTLB 和 SPE 另列。缺少可归属设备计数时只报告页型相关性。比较内存碎片、授权边界、P/D、注册耗时、退出可靠性和 p99，判断是否值得常开。

## 2BW　补测与对照　并发 READ、实际多口和聚合 WRITE

固定 B089 `d81f5533eca9230323e89e846fdac7069e7c7141`。第 1、2 节通过后执行。脚本以同一真实 SDK 会话读取双机合成 KV，计时边界为最早一次 acquire 进入至最后一次返回。内容检查、释放及 P/D 准入另计。它不模拟 GPU 并发或模型时延。最终候选须回到第 4 节验证框架和 CUDA。上轮交错 4×64 单批有效 READ 约 0.42–0.45 GB/s，缺少端口计数，严禁当作物理带宽基线。

### 2BW.1　确认设备、注册和原生上限

1. 先执行第 2A.1 补充的 `check_rails.cpp`。记录设备能力、实际 JFS/JFC 创建深度、每个连接上的发送 Jetty 数、CQ 线程和 NUMA。双方逐一交叉验证口 0、口 1 可达，再试原生 `DS_UB_DEV_NAME=bonding_dev_0` 与对应 `DS_UB_DEV_EID`，最后试显式设备。使用双方现场真实索引。bonding 和单设备组均 unset 两种 RAILS。确认编译期有 BALANCE/PORT、运行期配置成功，缺少任一项单独标注。
2. 显式组给 A、B 各设本机 `DS_HISPARSE_UDMA_RAILS`，受信 D 另设 `DS_HISPARSE_CLIENT_UDMA_RAILS`。列表同序对应可达平面。核对握手、每口注册、端口流量、断开和重新准入。bonding 只报告一条逻辑 rail。显式多设备且每子计划足够大时加 `--require-rails 2`。对无流量的物理口先排查路由、负载策略和连接数。
3. 用现场 UMDK 自带工具或同一 provider 的独立小程序测 B→A 单向。先 2 MiB 连续 READ/WRITE，再测 584 B 离散 READ、576+8 B 及多源 WRITE。固定 CPU 和内存亲和性。依次增加独立流、Jetty、在途量，记录吞吐平台、WR/s、CPU 和首个拒绝位置。用已知成功深度起步，逐级试至设备允许值，分别验证队列容量、一次 post 长度及 WQEBB 消耗。只在独立探针中测试极限，保留成功前缀并排空。不得把失败当成全未提交。若现场为两条单向 400 Gbit/s，分母为 100 GB/s。只有可达物理口合计单向 1.6 Tbit/s 才使用 200 GB/s。
4. 校验原生 DS 整对象远端 Get 走注册池 WRITE，用相同逻辑 payload 测连续对象参照，另报实际线上字节和 RPC。它不能证明稀疏行已精准传输。每组同时取 A 每物理口 RX、B 对应 TX 和同长空闲背景。避免把 bond 逻辑设备和成员口重复相加。保留计数单位、采样时长和差值。两个方向不能叠加。

### 2BW.2　统一回放及配对

完成第 2 节冒烟后，在 D 以及发起 READ 的 A 实际进程设置对应开关。代理切换配置需要排空后重新启动 A，更改 WRITE 参数重启 B。将每组实际生效的配置单独记录，不能用 D 的环境推断 A 或 B。初始 A 设 `DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=0`。B 启动加 `--hisparse_packed_sge=13 --hisparse_packed_chain=20 --hisparse_packed_merge=2`。使用整池注册。先验证默认，再在发起端启用 `DS_NATIVE_READ_REQUIRE_REGISTERED=1` 验证无临时注册。无法满足时保留失败证据。

```bash
export HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export DS_NATIVE_READ_WINDOW_KEYS=4096 DS_NATIVE_READ_COMPACT_PLAN=1
export DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_DST_SGE=1 DS_NATIVE_READ_PROFILE=0
export DS_NATIVE_READ_TRACE=0 DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_WR_METRICS=1
export DS_NATIVE_READ_CONCURRENCY=4 DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=4
export DS_NATIVE_READ_EVENTS=2 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_READY_FIRST=0 DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=0
export BWCFG="$RUN/bandwidth.json"
python - "$CONFIG" "$BWCFG" <<'PY'
import json, sys
with open(sys.argv[1]) as src:
    cfg = json.load(src)
cfg["window_bytes"] = max(cfg["window_bytes"], 64 << 20)
with open(sys.argv[2], "x") as dst:
    json.dump(cfg, dst)
PY
ports=()
# 若本地存在真实、单调、单位为字节的物理计数文件，可设置
# ports=(--rx-bytes "p0=$RX0" --rx-bytes "p1=$RX1")
measure_bw() {
    local tag=$1
    shift
    python -B "$PD/indexed_bandwidth.py" --config "$BWCFG" --output "$RUN/$tag.json" \
      "${ports[@]}" "$@"
}
shape=(--requests 4 --rows 64 --pages 128 --layout interleaved --pattern scatter \
       --burst 8 --windows 64 --warmup 2)
measure_bw a1 --mode worker --transport read "${shape[@]}" --submitters 1 --schedule batches
measure_bw b1 --mode worker --transport read "${shape[@]}" --submitters 4 --schedule batches
measure_bw b2 --mode worker --transport read "${shape[@]}" --submitters 4 --schedule batches
measure_bw a2 --mode worker --transport read "${shape[@]}" --submitters 1 --schedule batches
measure_bw split4 --mode worker --transport read "${shape[@]}" --submitters 4 --schedule split
python -B "$PD/compare_bandwidth.py" "$RUN"/{a1,b1,b2,a2,split4}.json
if (( ${#trusted[@]} )); then
    measure_bw d4 --mode client --trusted-client --transport read "${shape[@]}" \
      --submitters 4 --schedule batches
fi
```

- 每次使用新 tag。先用一个提交者、`--burst 1` 测真实单批依赖，再用上例的 8 批连续负载测吞吐。batches 对多个独立批并发，split 切分同一批，多个 step 的子任务可重叠。用 burst=1 隔离批内并发。试 1、2、4、8 个调用者，补一个 3 或 6。把会话上限先固定为 1 做串行对照，再改到至少等于目标调用者。TRACE=1 的诊断组才加 `--require-overlap`。分开统计 Python 排队、原生在途与端口并行。没有原生重叠证据时不得声称并发生效。
- 固定一个提交者分别试 PIPELINE=1/4/8/16/32/64、CHAIN=16/32。先固定其他参数比较 REFILL，再固定 GROUP_WAIT=1 和 REFILL=1 比较 READY_FIRST=0/1。对照事件模式 2、3。选有差异的两档与多调用者组合。若 `credit_stalls` 或峰值显示受限，按 256、512、1024、2048 等二次幂试 `DS_NATIVE_READ_JFS_DEPTH`。只在实际设备与共享 JFC 允许时继续至 65536。它改变进程内全部发送 Jetty，需检查其他业务和内存压力。不得以配置值代替真实在途量。
- 固定请求总行数，比较 1×256、4×64、16×16。补小批 1×1、热点、连续和高压离散组。优先验证 1×65536 的逻辑读取。先把 A 和 D 的并发上限调整到 8，排空并重新准入。预算不足时减少提交者与批次，记录实际执行规模。

```bash
export DS_NATIVE_READ_CONCURRENCY=8
measure_bw large --mode worker --transport read --requests 1 --rows 65536 --pages 1024 \
  --burst 1 --windows 4 --warmup 1 --submitters 8 --schedule split \
  --pattern scatter --layout interleaved --plan-rows 4096
```

65,536 行应为每批 38,273,024 B。核对计划数、WR、posts、实际峰值和完成数。4 个窗口只检查正确性，不能用来判定 p99。恢复前一组的 A/D 配置。脚本窗口需容纳整个 burst 的结果。单次大请求的 16 个计划和 65,536 个同时在途 WR 是两种实验。

### 2BW.2 补充　独立连接与同连接多线程

B089 单队列基线的同一 A→B 连接共用发送 Jetty。单看 8 个 Python 提交线程无法判定多流。先复原并核对 A/D 的并发上限、链长和深度，再用多个独立 D 进程重复相同轨迹。每个进程会独立分配窗口、注册池和 KV，按进程数倍增预算。先跑 2 进程，通过后试 4、8。端口计数只采一次。双机时所有 D 位于 A 所在主机。

```bash
measure_bw proxy2 --mode worker --transport read "${shape[@]}"   --processes 2 --submitters 1 --schedule batches
python -B "$PD/compare_bandwidth.py" "$RUN"/{a1,proxy2}.json
if (( ${#trusted[@]} )); then
    for streams in 1 2; do
        measure_bw "direct$streams" --mode client --trusted-client --transport read           "${shape[@]}" --processes "$streams" --submitters 1 --schedule batches
    done
    python -B "$PD/compare_bandwidth.py" "$RUN"/{direct1,direct2}.json
fi
```

正式组按正反顺序重复。上例每个 D 各重放一份负载，比较总吞吐、逐批延迟和总 CPU。计时用聚合文件，各进程明细 `.s0.json` 等只用于归因。检查 `common_windows`、`start_skew_ns`、发送 Jetty 数和物理口增量，必要时增大 burst。窗口未重叠时不可声称多流已生效。若 D 直读随独立进程扩展、A 代理受同一 SQ 限制，优先比较显式双设备与原生连接调度，给出每条 SQ 的 post 锁和 CQ 线程证据。

### 2BW.3　聚合 WRITE 的收益边界

先在单口验证 D→A 代理 READ，A 对 B 的读 RPC 应为 0。保持同一输入，改 A 启动环境为 `DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=1`，重建已绑定会话。仅紧凑目的、整池注册且 B 支持新版回执时测试强制 WRITE。重新核对 A、D 并发上限一致。一个 B 的本回放每计划一次 D→A 和一次 A→B，计数分别为 `rpc_calls` 和 `rpc_write_batches`。

```bash
measure_bw wr1 --mode worker --transport write --write-chain 20 "${shape[@]}" \
  --submitters 4 --schedule batches
python -B "$PD/compare_bandwidth.py" "$RUN"/{b1,wr1}.json
```

在 A 分别设阈值 32、64、128，改为 `--transport auto` 复测，按真实成功分组占比复核。测 1/4/13 个源 SGE 和不同链长，调整 B 后使 `--write-chain` 一致。单独比较原生 c4 与 interleaved、单口与 bonding。核对此处 READ 远端连续段限制和 WRITE 多源能力，禁止按合并后字节反推 WR 数。1 个 B、单口、256 段且无额外切分时，预期最少 20 个 WRITE WR、1 次 post。用实际计数解释与理想值的差异。报告 RPC 往返、B 侧查表和固定、提交、等待以及 A 端应答校验。双平面、未预注册、错版本、错实例、长度变化、部分 post、迟到 CQE、对端重启必须单测。失败或不确定时验证窗口隔离和不可见性，禁止向同一地址重试。

### 2BW.4　如何判定瓶颈和优化收益

- 同一轨迹、预热、采样和 PROFILE/TRACE 才能直接配对。正式计时关闭 TRACE，采样另跑。有效 GB/s 为各窗口唯一传输字节之和除以各窗口共同墙钟之和。另报逻辑需求、重复读取、端口字节、WR/s、posts/s、CPU/GB、每批 p50/p95/p99、各 rail 份额。计数器持续区间含屏障开销，按其自己的时长计算。并发调用耗时相加仅用于归因，不能当带宽分母。
- `binds=refreshes=0`、直读热 RPC 为 0、代理 RPC 数正确、完成数等于 WR、各 rail 字节之和等于传输量、窗口全部归还、逐字节正确才算通过。单独列出预热期在内的最高未收割 WR 数，不能推断硬件仍未完成。缺少物理计数时只报应用吞吐和逻辑调度。
- 按第 5、6 节在 D、A、B 分开采样 perf、SPE、BPF、ftrace。查提交锁、CQ 轮询、唤醒、pending、NUMA、内存停顿及 CPU 热点。若大块满速但小块 WR/s 接近裸设备，优先试聚合和布局。若设备仍空闲，优先查提交、队列和背压。若多口无增益，先查物理可达性及流分配。每轮给出证据、假设、单变量代码或配置修改、配对数据、保留或回滚依据和下一步。用独立轨迹复验最终候选及真实框架的单批时延。只保留可重放且无正确性退化的补丁。
- 恢复第 2 节基线，尤其关闭 A 的 RPC WRITE 阈值，排空旧会话并按后续实验重新设置 A/B/D。每条路线未测项、最早失败点和物理归因可信度单列。归档限制仍按第 6 节执行。

## 2A　事件模式、布局与真实路径配对

所有步骤都在隔离环境内完成。切换框架后重新激活对应解释器并重做第 1 节框架编译和模块检查，不复用另一框架的 Python 路径。SDK 两臂对照在同一套环境做一次。先确认已加载的 wheel 同时有新 Python 和 C++ 绑定。若失败，先修复加载路径和构建，不能退回普通 Get 后继续报数。

```bash
python - <<'PY'
from yr.datasystem.lib import libds_client_py as lib
from yr.datasystem.hisparse import HiSparseStore
print(lib.__file__)
assert all(hasattr(lib.KVClient, m) for m in ("SelectNativeRows", "PlanNativeRows", "ReadNativeRows",
                                              "NewRowDomain", "PlanIndexedRows", "ReadIndexedRows"))
assert all(hasattr(HiSparseStore, m) for m in ("acquire_native_rows", "new_row_index", "acquire_indexed_rows"))
PY
PYTHONPATH="$LAB/scripts:$PYTHONPATH" python -B "$PD/test_row_decode.py"
export DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=4 DS_NATIVE_READ_AUTO=0
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_STRIPE_BYTES=16384 DS_NATIVE_READ_DST_SGE=1
export HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact HISPARSE_PROFILE=1
export PYTHON="$(command -v python)"
```

以上 DS 调度变量必须在代理的 **A Worker 启动前** 生效。先排空受控实例并核对授权，再按上一轮已验证的方式切换，确认 chain_limit=16、pipeline_cap=4、无自动调度。保持相同 EID、端口、A/B NUMA、缓存预算和系统背景负载。参考 3A.1 节的四组定义。若要复现旧四组，单独运行，不能混入本轮配对。

### 2A.1　先比较完成路径，再比较轨迹与摊销

所有比较都先做无采样纯测。`HISPARSE_PROFILE=1` 保留 SDK 计数，`DS_NATIVE_READ_PROFILE=0`、`DS_NATIVE_READ_TRACE=0`、`HISPARSE_GC_TRACE=0`。每个 order 都生成六种形状，样本不混合。第 2A 的启动变量在 A 启动前设置，D 按同名变量校验。重启仅针对已核对的专用实例。重启后先探针、再重新授权，禁止复用上个会话地址。每次换臂均核对活动实例和连接。

```bash
export DS_NATIVE_READ_TRACE=0 DS_NATIVE_READ_PROFILE=0 HISPARSE_GC_TRACE=0
export DS_NATIVE_READ_COMPACT_PLAN=1 HISPARSE_CHECK_COMPACT_PLAN=1 HISPARSE_ROWS_TABLE=local
export HISPARSE_ROWS_LAYOUT=interleaved HISPARSE_ROWS_PATTERN=scatter
export DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_DST_SGE=1 DS_NATIVE_READ_WR_METRICS=1
export DS_NATIVE_READ_EVENTS=2 DS_NATIVE_READ_GROUP_WAIT=1
export PYTHONPATH="$LAB/scripts:$PYTHONPATH"
worker_sample() {
    local run=$1 order=$2 arm=$3 mode=$4 cycles=$5
    DS_NATIVE_READ_EVENTS="$mode" bash "$PD/run_rows.sh" "$run/$order/$arm" "$CONFIG" worker indexed "$cycles"
}
client_sample() {
    (( ${#trusted[@]} )) || return 0
    DS_NATIVE_READ_EVENTS=2 HISPARSE_ROWS_CANDIDATE=3 bash "$PD/run_indexed_pair.sh"         "$1" "$CONFIG" client "$2" events --trusted-client
}
```

- 先 8 步冒烟、128 步检查方向。额外一轮把 D 模式故意与 A 不同，预期失败并打印实际桶，不能视作性能数据。再同配置重复旧报错组。TRACE 和 PROFILE 只在单独的诊断目录开启，重启相应 A 并在 D 同步设置，代理汇总给 `diagnose_reads.py events` 加 `--trace`。**不要把 TRACE 运行传给 compare_rounds.py。**
- 通过 `event_mode_2_batches` 或 `event_mode_3_batches` 每批增量 1 核对签发端。混合桶、缺字段、任一错误、WR/完成或完整字节不符立即停用候选。TRACE 要确认多 WR 链实际命中 `trace_event_routes`。对照 `trace_event_blocks / trace_event_entries / trace_wr_metric_samples / completion_groups / posts / wrs`。1×1 交错只有 1 WR，允许无组路由。单口 4×64 scatter 时 149504 B，原生 512 WR / 32 post，交错 256 WR / 16 post。按密集行合并或重复消除后的真实字节、WR 复核其他轨迹。
- 新模式必须测 1、2、16、32 WR，跨链乱序、同 poll 失败、重复、部分 post、零 post、超时晚到、重连/回收、共享会话、并发冲突。受控测试替身可注入同槽不同 base ID。用真实硬件仅在允许的故障注入点执行。确认每 WR 错误可追溯，失败后 attention 不消费，未 drain 的源授权和目的窗口保持占用，迟到 CQE 不完成新请求。完整性优先于计时。

正式轮以下为**每轮人工或由现场已有的隔离启动器编排的调用顺序**。每次执行 worker_sample 前先把 A 调到对应模式并复查就绪。原始 AB/BA 目录的命名由下列脚本约定，保存到本地暂存区，勿直接作为归档。禁止对运行中的共用 Worker 执行任何重启。D 的临时变量无法更改 A。每轮新目录，r1、r2 独立筛选，r3 作为保留组。可信直读可独立完成。

```bash
export ROUND=r1
export TRIAL="$RUN/events-$ROUND-worker"
# A=2，确认就绪后
worker_sample "$TRIAL" ab a 2 512
# 排空并切换到 A=3，确认就绪后
worker_sample "$TRIAL" ab b 3 512
worker_sample "$TRIAL" ba b 3 512
# 排空并恢复 A=2，确认就绪后
worker_sample "$TRIAL" ba a 2 512
python -B "$PD/diagnose_reads.py" events "$TRIAL" --require-512 > "$TRIAL/summary.jsonl"
python -B "$PD/archive_rows.py" "$TRIAL" --require-512 > "$RUN/events-$ROUND-worker.jsonl"
client_sample "$RUN/events-$ROUND-client" 512
```

把 ROUND 改成 r2、r3，重新执行整组。对保留组不得继续调参。如果首轮有正确性失败，直接修复并重跑冒烟。两个目录即可先检查独立性，正式报告必须列出各次结果。

```bash
for mode in worker client; do
    if [[ $mode == client && ${#trusted[@]} == 0 ]]; then continue; fi
    python -B "$PD/compare_rounds.py" events "$RUN"/events-r{1,2,3}-"$mode" > "$RUN/events-rounds-$mode.json"
done
```

该脚本重新检查逐步原始样本、AB/BA、策略、输入与输出摘要，拒绝重复使用同一个带时间戳样本。分形状给出每臂 p50、p99 的 B/A 比率序列、范围和方向。中位比值不能替代各次数据。p99 只靠约 5 个慢步，方向相反须追加独立长测。保留 1×1 与 4×16 哨兵，按相同单位同时看 D 与 A 总 CPU、内存占用和最终回收。不能把只减少 D CPU 视作节约集群 CPU。

**写读配对。** 对同一签发模式运行。下例以 2 为起点，若改用 3，先设置 A，D 一并调整。原生和交错源的 `lifecycle.input_sha256`、请求数与页数一致。预热从各自独立会话开始，写入计时不含实验数据构造。先做短筛，至少 scatter 和 mixed 各留 512 正反序。热点和连续访问可筛后按实际轨迹补长测。

```bash
run_layout() {
    local pattern=$1 cycles=$2 mode=$3
    shift 3
    local dest="$RUN/layout-$mode-$pattern-$cycles"
    HISPARSE_ROWS_PATTERN="$pattern" bash "$PD/run_indexed_pair.sh" "$dest" "$CONFIG" "$mode" "$cycles" layout "$@"
    python -B "$PD/archive_rows.py" "$dest" > "$dest/summary-for-review.jsonl"
}
for pattern in scatter mixed contiguous hot; do
    run_layout "$pattern" 128 worker
    if (( ${#trusted[@]} )); then run_layout "$pattern" 128 client --trusted-client; fi
done
for pattern in scatter mixed; do
    run_layout "$pattern" 512 worker
    if (( ${#trusted[@]} )); then run_layout "$pattern" 512 client --trusted-client; fi
done
```

取 `lifecycle` 的 repack、put_extent、publish、claim、adopt、prebind、ACK、retire 的墙钟、CPU 和调用数。按 `amortization` 报准备差值、轨迹累计节省、含清理的总成本、4×64 回本步数估计及不回本的场景。每个 order 的 setup 只能计一次，archive 中按形状重复保存，不能相加。结合 `access` 的逻辑行、唯一行、区间、页、有效字节，分离去重、相邻合并和事件优化。归档未经汇总的慢步与普通步小样本。计时外节省和代理相对直读均不得用跨时段相减估算。

### 2A.1 回归参考　矩阵到租约

以下为原生页复现和单变量备查。先在 A/D 恢复事件 0、布局 c4、scatter、单目的和常规深度，检查环境后执行。旧 0→2 配对保留一次，链长、深度、关指标与双目的仅在有新证据时追加。

```bash
export DS_NATIVE_READ_EVENTS=0 HISPARSE_ROWS_LAYOUT=c4 HISPARSE_ROWS_PATTERN=scatter
```


```bash
rows_round() {
    local table="$1" profile="$2" cycles="$3" tag="$4"
    local base="$RUN/rows-$tag"
    HISPARSE_ROWS_TABLE="$table" DS_NATIVE_READ_PROFILE="$profile" \
        bash "$PD/run_rows_pair.sh" "$base-worker" "$CONFIG" worker "$cycles"
    if (( ${#trusted[@]} )); then
        HISPARSE_ROWS_TABLE="$table" DS_NATIVE_READ_PROFILE="$profile" \
            bash "$PD/run_rows_pair.sh" "$base-client" "$CONFIG" client "$cycles" --trusted-client
    fi
}
export HISPARSE_ROWS_PAIR=indexed
rows_round local 1 8 index-check
rows_round local 0 512 index-timing
rows_round local 1 128 index-profile
export HISPARSE_ROWS_PAIR=grouped
rows_round local 1 8 local-check
rows_round compact 1 8 compact-check
rows_round local 0 128 local-timing
rows_round local 1 128 local-profile
rows_round compact 0 128 compact-timing
```

`HISPARSE_ROWS_PAIR=indexed` 使用 native_rows、indexed、indexed、native_rows 顺序，只接收 local。`grouped` 才使用 grouped、native_rows、native_rows、grouped 顺序。各臂独立进程。原生双平面基准先核对 `read_index_batches`，旧臂为 0，新臂每批为 1。4×64 固定散布组应有 256 个选中页、4 个作用域、8 个键、512 个区间、149,504 B。核对物理授权复用和请求结束后的回收。分别报告 `index_build_ns`、`index_clear_ns`、`index_chunk_bytes`、RSS/PSS、总读时间与 `with_setup_sum_ns`。正式对照每臂启新进程。另在同一进程测首次建表和重新建表，避免把已缓存的父对象令牌当作首次登记。表块只计净大小。容量组额外记录 10 GiB 的对齐连续页、非对齐及随机 block 的内存和准入时间。

每步核对实际字节、源范围、目标行序、完成数、窗口归还和绑定变化。每个周期六个形状，要求每形状至少 128 个正式样本。比较同一步差值、整组 p50/p95/p99 和两轮独立方向。发现慢步周期性或 p99 模糊，选代表组再做 512 周期和独立种子留出验证。将 local 一次展开的时间、页数、浅大小、RSS 增量和复用步数一起报告。compact 只解析本地 HSP4，无新增元数据 RPC。严禁把 SDK 的 lease ready 标成 HBM ready。

统计 `wall_ns=plan_ns+acquire_ns`，释放单列。旧 SDK 臂内分 scope、plan、reserve、native、result。新臂外层 `plan_ns=0`，内部用 `read_index_plan_ns / reserve_ns / native_ns / result_ns`（完整字段均有 read_index_ 前缀）。新计划已包含旧臂外层查表和授权。`read_native_ns` 与原生调用时间重合。原生 9 段之和应等于 client_total_ns，分别比较 proxy_rpc、proxy_map 和 direct_lookup、direct_alloc、direct_execute。read、post、wait、queue_wait 是子项。用逐步差分并核对计时父子关系，不能重复相加或用不同层的 p50 相减。代理每批允许一次本地 READ RPC，可信直读预绑定生效后应为零。不把新封页 BIND、会话恢复、P/D 或回收算入热读。

### 2A.1 补充　只改变一个配置

默认 `HISPARSE_ROWS_LAYOUT=c4` 表示原生 37440 B 页。交错页为 37376 B，D 对同一输入只改变 DS 存储布局。开启强校验。切换 A 的启动变量时，先排空授权集群，再依照已确认的现场命令重启受控实例并验明生效。代理以 A 为提交者，直读以 D 为提交者。不要把改 D 的变量当作更改代理。每一组把 A/B/D 的有效配置单独记录。纯计时记得关闭 TRACE 和 PROFILE。

```bash
export DS_NATIVE_READ_TRACE=0 DS_NATIVE_READ_PROFILE=0 HISPARSE_GC_TRACE=0
export DS_NATIVE_READ_COMPACT_PLAN=1 HISPARSE_CHECK_COMPACT_PLAN=1
export HISPARSE_ROWS_LAYOUT=c4 DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_DST_SGE=1
export DS_NATIVE_READ_EVENTS=0 DS_NATIVE_READ_WR_METRICS=1
indexed_trial() {
    local axis="$1" cycles="$2" tag="$3"
    bash "$PD/run_indexed_pair.sh" "$RUN/$tag-worker" "$CONFIG" worker "$cycles" "$axis"
    if (( ${#trusted[@]} )); then
        bash "$PD/run_indexed_pair.sh" "$RUN/$tag-client" "$CONFIG" client "$cycles" "$axis" --trusted-client
    fi
}
indexed_trial layout 8 layout-smoke
indexed_trial layout 512 layout-time
python -B "$PD/diagnose_reads.py" layout "$RUN/layout-time-worker" --require-512 > "$RUN/layout-worker-summary.jsonl"
```

每步 4×64 分散组 256 个唯一行，8 个父键，149504 B。原生 512 区间，交错 256。单口、16 WR/链理想为 512→256 WR，32→16 post。要求 `wrs=completed`、参考字节及 padding、窗口归还和权限正确。记录实际 SGE、WR、post、CQE、流量、信用与 RPC。若有分片、重试或邻接合并，解释差异。双平面接收只改变本地窗口的排布，不应再次减半。先保留单目的，不在未确认设备上打开双目的。

```bash
(
    export HISPARSE_ROWS_LAYOUT=interleaved
    if (( ${#trusted[@]} )); then
        for trial in events:1 events:2 metrics:0 chain:8 chain:32 depth:1 depth:2; do
            axis=${trial%:*}
            value=${trial#*:}
            HISPARSE_ROWS_CANDIDATE="$value" bash "$PD/run_indexed_pair.sh" \
                "$RUN/client-$axis-$value" "$CONFIG" client 128 "$axis" --trusted-client
        done
    fi
)
```

代理按 `ROWS.md` 的启动表做 0→1→1→0 和 0→2→2→0。每次新起 A，复查就绪，重新建立授权，D 同步设置同名变量。以下函数只负责跑一种配置。调用顺序为 `worker_arm ab a 0`、`worker_arm ab b 2`、`worker_arm ba b 2`、`worker_arm ba a 0`。四次均在相应 A 就绪后单独执行，禁止在未切换 A 时连跑。调 `metrics/chain/depth` 时按同样目录规则替换轴和变量。正式比较关闭诊断，启用诊断后另建目录，加 `--trace` 复核。

```bash
export TRIAL="$RUN/worker-events-2"
worker_arm() {
    local order="$1" arm="$2" event_mode="$3"
    HISPARSE_ROWS_LAYOUT=interleaved DS_NATIVE_READ_EVENTS="$event_mode" \
        bash "$PD/run_rows.sh" "$TRIAL/$order/$arm" "$CONFIG" worker indexed 512
}
```

```bash
python -B "$PD/diagnose_reads.py" events "$TRIAL" --require-512 > "$TRIAL/summary.jsonl"
```

事件试验固定 GROUP_WAIT=1，模式 1 按链分配，模式 2 加直接索引。核对 `trace_event_blocks / trace_event_entries / trace_wr_metric_samples`，检查冲突回退与异常。关逐 WR 直方图仅作定位，不能以丢掉重要监控换取默认收益。有收益的组合在原生格式和交错格式上都要复测。签发端必须分别重启，不能混合不同二进制的两端。

在 A 恢复默认事件、指标、深度和链长，开启 `DS_NATIVE_READ_DST_SGE=2` 并确认 Jetty 和 provider 支持两个本地目的后，再运行下列双目的组。D 的 `DS_NATIVE_READ_C4_PLANES` 会在代理请求中传给 A。两臂都允许 2 个 SGE，只有候选按父对象分平面。确认 `c4_plane_batches=1`、`dst_sges=2*wrs`。旧 Worker 缺少确认、不支持双目的、错位长度、超界和超时必须拒收或隔离。不得误用连续回包。密集邻接行仍允许单目的合并。

```bash
DS_NATIVE_READ_DST_SGE=2 indexed_trial planes 8 planes-smoke
DS_NATIVE_READ_DST_SGE=2 indexed_trial planes 512 planes-time
```

恢复单目的，选最优组和 p99 明显退化组，用 A 的 TRACE=1、D 的 TRACE=1/PROFILE=1 单独重跑 `rows_round local 1 512 index-traced`（先设 `HISPARSE_ROWS_PAIR=indexed`）及 `indexed_trial layout 128 layout-traced`。核对 `trace_chains == posts`、`trace_pending_ns + trace_notify_to_return_ns == wait_ns`，退出后恢复 A、D 的 TRACE=0。每批使用 `native.total`，SDK 计数用 `sdk.total`。不要沿用旧汇总脚本中的 `sdk.native`。字段缺失记未采到，启用强校验后才可解释零增量。

### 2A.1 补充　多口和真实布局

多口上次失败在初始化。先在 A 和 B 各自验证 UMDK 的设备名和 **eid_index 的取值**。不得将列表序号、EID 文本、接口名或设备后缀当作 eid_index。使用与 Worker 一致的头文件和 liburma。`check_rails.cpp` 调用同一 `ParsePackedDevices`，先按名字找设备，再核实返回列表中的索引，依次创建并同时持有各口本地 context。默认输出仅阶段和口序号，不对外传递本机配置。

```bash
# 在各节点的隔离目录，按本机实际安装路径调整 -I 和 -L
g++ -std=c++17 -O2 -I"$DS_B089/src" "$PD/check_rails.cpp" -lurma -o "$RUN/check-rails"
: "${DS_HISPARSE_UDMA_RAILS:?supply the approved local device and eid_index pairs}"
"$RUN/check-rails"
```

分别只放设备 1、只放设备 2、再同时放入，按错误阶段记录失败。实际运行时检查专用 Worker 进程是否继承变量，只记录匹配与否。若本机动态库日志含物理名或地址，不得直接归档。单口使用 `DS_UB_DEV_NAME` 时 unset 多口变量。A、B Worker 解析 `DS_HISPARSE_UDMA_RAILS`。D 直读使用独立的 `DS_HISPARSE_CLIENT_UDMA_RAILS`，不会继承 Worker 的配置。在 A/B Worker 启动日志核对 `Packed UDMA rail=0/1`、注册数、同序握手和端口计数。主机上下文通过只说明本机可用，必须继续核对跨机可达性、授权、数据一致性、两路实际负载。验证 D 时另查 Client 进程的握手和实际字节。没有证据不得推断 D 已启用多口。多口阻塞时记录最早失败点，恢复单口重跑协议。


- 单口建立基线，再使用经现场确认的 `DS_HISPARSE_UDMA_RAILS`。源码 `ParsePackedDevices` 使用逗号分隔的 `设备名:EID索引`，默认设备名不能重复。仅按 2D.3 显式启用同设备多 EID。列表不接受 bond 前缀。区分底层 bonding 与两条独立 rail。仅在本端和对端的设备顺序、可达域、授权和注册都核实后，重建会话，对比一口和两口。以相同布局、固定总字节、相同并发复跑第 2A 和同会话组。检查逻辑 rails、真实口计数器前后差、背景流量、出错、信用和 CQ。不能用聚合带宽或两个逻辑口证明物理分流。
- C4 在 SGLang 的真实入口使用 `--enable-hisparse --disable-cuda-graph --disable-radix-cache`，`--hisparse-config` 原有 datasystem 对象内加入 `"c4_storage":"native"` 或 `"c4_storage":"interleaved"`。限 DeepSeek V4 私有、分离 C4 池、单步 CUDA，禁用映射历史、speculative 和 P/D。无整模型时复用 `test_hisparse_datasystem_cpu.py` 的 `test_c4_private_extent_swap_and_aligned_decode`，另构造真实设备缓冲和 DS 读写，与 CPU 参考逐字节比对，记录缺少的调用层级。覆盖 767→768 token、跨压缩边界、跨页、重复源、尾行、块内连续和随机行、污染 padding。线性 vLLM/DSA 只测共用的索引、事件和代理，不可重解释成 C4。完整回放保留第 2A.2 和 4 节的线性对照。
- 每类数据同时报告 prefill 写窗口、D2H、主机重排与复制、commit、交接、每步封页、READ、H2D、HBM 可见与退役。写入和发布均完成才允许交给下一请求。按相同有效 KV 容量、相同缺行和相同在途数算净收益。仍须测 10 GiB、并发、异常和回收，不能把 128 页矩阵当容量证据。

### 2A.2　真实页源到 HBM

在两个框架分别执行。使用第 2 节的 native_matrix 函数、受信参数和新命名目录。先逐步采样确认代码生效，再独立运行纯计时。矩阵启动器默认运行三轮 paired，每轮 128 步、8 步预热。老组和新组保持一致的映射与注册设置。绝对基线另保留第 2 节的 off。

```bash
export HISPARSE_NATIVE_ROWS_MIN=8 HISPARSE_BATCH_SHARED_LAYERS=0
export HISPARSE_DS_MAP_BYTES=67108864 HISPARSE_DS_MAP_STRIDE_BYTES=65536
export HISPARSE_DS_MAP_REQUIRED=1 HISPARSE_RANGE_CACHE_BYTES=0
export HISPARSE_PRIVATE_TAIL_BYTES=1048576 HISPARSE_MERGE_TAILS=1
export HISPARSE_INDEXER_QUEUE=0
export HISPARSE_NATIVE_ROWS=required
for write in frozen append; do
    for policy in 0 required; do
        export HISPARSE_NATIVE_INDEX="$policy" DS_NATIVE_READ_PROFILE=1
        native_matrix smoke "index-$write-$policy-diag" --native-only --requests 4 \
            --writeback "$write" --capture-steps
    done
    export DS_NATIVE_READ_PROFILE=0
    for round in ab ba; do
        policies=(0 required)
        if [[ $round == ba ]]; then policies=(required 0); fi
        for policy in "${policies[@]}"; do
            export HISPARSE_NATIVE_INDEX="$policy"
            native_matrix paired "index-$write-$policy-$round" --native-only --requests 4 --writeback "$write"
        done
        modes=(worker)
        if (( ${#trusted[@]} )); then modes+=(client); fi
        for mode in "${modes[@]}"; do
            python "$LAB/scripts/native_read_compare.py" \
              --baseline "$RUN/$FRAMEWORK-index-$write-0-$round"/"$mode"-[123].json \
              --candidate "$RUN/$FRAMEWORK-index-$write-required-$round"/"$mode"-[123].json \
              > "$RUN/$FRAMEWORK-index-$write-$mode-$round-compare.json"
        done
    done
done
export HISPARSE_NATIVE_INDEX=required DS_NATIVE_READ_PROFILE=1
native_matrix rollover index-seals --native-only --requests 4 --writeback append --capture-steps
unset HISPARSE_NATIVE_INDEX HISPARSE_NATIVE_ROWS HISPARSE_NATIVE_ROWS_MIN DS_NATIVE_READ_PROFILE HISPARSE_DS_MAP_REQUIRED
```

框架配对的两臂只改变 `HISPARSE_NATIVE_INDEX`。这里的纯计时关闭 DS 深层打点和逐步采集，保留双方相同的基本验收计数器。`required` 组须证明 `row_evidence.transfer_index_batches == sdk_index_batches == transfer_batches == sdk_batches > 0`。开启逐步采集时，预热后每个达到阈值且有历史缺行的样本，其 `delta.transfer.read_index_batches` 与 `delta.sdk.read_index_batches` 都为 1。只有热槽或本机尾页时核对零远读。`0` 组两侧索引计数均为零。另起目录补一次关闭 NATIVE_ROWS 和 INDEX 的旧路径短测。若 read 变快但 ready 不变，核对导出、CPU/GPU 栅栏、映射注册、gather 和写回是否成为关键路径。

若当前映射能力不足，先保留失败证据。另起两组同时关掉映射与强制映射，用不同目录名，明确标记 staging。检查 row_evidence、delta、read_row_batches、read_native_row_batches、read_row_decline_*、read_row_tails、read_row_mapped_layers、read_ds_map_vector_batches、注册命中、实际链深和 WR 完成。全热 0 READ，只有私有尾页时不强制远读，混合批次仅远读已封存的选中行。输入小于阈值时走旧路。若所有合格批都被跳过，停止该组并定位原因。比较 plan_export、gather_host、fence、ready、mirror、total 与 process_cpu。Lab 单层回放不证明共享层，使用第 4 节两框架真实入口覆盖多层。需要单独的同层热点、不同目标共享同一源、重复目的冲突、越界、权限空洞、过期作用域、窗口不足、乱序、超时及不确定完成测试。失败不允许消费错误槽或提前释放。

共享层验证使用 `HISPARSE_NATIVE_ROWS=1` 和第 4 节的合层开关，保留旧 SDK 兼容用例的默认环境。至少单独选一次实际可用的 worker 和 client 的两请求两层路径，在同一 forward 线程验证全冷、全热、部分冷分别走一次、零次、一次提交。合层预算不足时确认拆分原因。额外做集中缺行试验，保持 N 和发送方不变，将每个请求的 64 个不同逻辑页改成 1、4、16 个页，按每页相邻或间隔行分布。单独命名变体，先用逐字节参考计算合并区间并集、源字节、目标散布、WR 和 digest，切勿删除原分散轨迹的 2N 断言。按布局分别算 C4 双段与线性 584 B，记录跨请求共享时的去重收益和每个 scope 都有效的证据。

### 2A.3　系统采样与现场优化

只采集获准的专用测试进程，D、A Worker、B Worker 分开测。重跑足够长的输入，让采样跨过预热覆盖同一阶段。先为每个角色建立 PID、线程职责、有效 CPU 集合、NUMA 内存归属、GPU 与 URMA 端口拓扑表，另存脱敏时间线。下列目录为只留在机内的临时诊断区，**不得直接用作交付目录**。每种采样独立复跑。记录采样开销，检查进程生存期、PMU 有效时间与丢样，不允许修改全机 perf 权限或清空他人跟踪实例。

```bash
scratch=$(mktemp -d "$RUN/private-profile.XXXXXXXX")
: "${TARGET_PID:?set the authorized long-running replay or Worker PID}"
bash "$PD/profile_rows.sh" "$TARGET_PID" 15 stat "$scratch"
bash "$PD/profile_rows.sh" "$TARGET_PID" 15 cpu "$scratch"
# 在有 tracepoint 权限的独立回放中执行，确保 TARGET_PID 仍为获准实例
bash "$PD/profile_rows.sh" "$TARGET_PID" 15 sched "$scratch"
```

先在相同稳态区间做线程差分。`threads` 仅做两次快照。按 `runtime_ns` 和 `runqueue_ns` 找到活跃的 OcGetThread、UrmaPollJfc、D 调用线程及 ZMQ。换轮后重新找 TID，不用旧编号。内核没有启用 schedstats 时零排队不能证明没有调度干扰。以下每条命令均在对应的独立重复回放期间运行。所有 PID、TID、原地址和 .data 留在受控目录。

```bash
bash "$PD/profile_rows.sh" "$TARGET_PID" 15 threads "$scratch"
: "${HOT_TID:?choose an active thread of the authorized process}"
for mode in stat cpu cache sched; do
    ROW_TID="$HOT_TID" bash "$PD/profile_rows.sh" "$TARGET_PID" 15 "$mode" "$scratch"
done
```

- `cpu / cache / spe` 生成本地 `samples.json`，按 event、模块、符号、相对指令偏移统计样本。核对 unresolved、malformed、丢样和 perf stat 的运行比例。`ROW_MISS_EVENT` 可选择本机实际支持的 load refill 等可采样事件。不支持时记录原因，改用 stat 计数，不能将普通 CPU 样本冒充 cache miss 或 SPE。按时间段关联签发线程和轮询线程的 samples、runqueue、迁核、futex 及工作集。先对比同 NUMA 独立物理核和原默认亲和性，再检查跨 NUMA 或抢占假设，只改授权进程。
- 使用 `ROW_SYMBOL` 限定热点函数做指令归因，若 annotate 不可用，用 `perf script -F comm,ip,sym,symoff,dso` 与同 build-id 的 objdump 在机内对照，仅归档相对符号偏移。对获准 TID 用 `ROW_TID` 分别运行 `wait` 和 `spe`。BPF 分 futex 操作、返回码、换出到唤醒和唤醒到运行。用独立 tracefs 实例的调度、唤醒、futex 事件或 `sched` 的 perf tracepoint 交叉检查。不要从仅按进程采集的 switch 事件推断完整的 wakeup 延迟。
- 对两路慢步和同形状正常步，按顺序拆 `client_proxy_rpc_ns / trace_proxy_window_ns / trace_proxy_alloc_ns / trace_proxy_assemble_ns / read_ns / trace_proxy_publish_ns`。post 比较 `trace_post_cpu_ns`、`trace_prepare_ns`、`trace_event_build_ns`（含批量分配与索引）、`trace_post_call_ns`、`trace_credit_wait_ns`。wait 对照 `trace_wait_cpu_ns / trace_group_wait_ns / trace_event_reap_ns`。使用 `tail.at_or_above_p99` 的对臂和 `slow_windows` 定位连续干扰。若 CPU 时间同涨先看指令和访存；若仅墙钟涨先查排队、抢占和锁。诊断时钟开销单列，绝不把 `notify_to_return` 当作单次唤醒延迟。
- 按每步、有效行和字节归一化 cycles、instructions、IPC、上下文切换、迁核、缺页、cache-misses。按 `perf list` 补充本机 L1D/LLC refill、TLB、stall、远端 NUMA 指标。使用 `perf report`、`perf annotate --stdio` 定位函数与指令，记录 build-id、DSO、相对符号偏移、样本数与代表调用栈。检查 frame pointer 或另跑低频 DWARF。区分 Python 分配、GC、授权、排序、protobuf、锁、doorbell、CQ 线程与 CUDA 等待。
- 允许 BPF 时用 `bash "$PD/profile_rows.sh" "$TARGET_PID" 15 wait "$scratch"`，先核对本机 tracepoint 字段。按 TID 和 syscall id 分析 futex 操作、返回码和时延直方图，结合 off-CPU 调用栈确定等待对象。off-CPU 时长包含睡眠与排队。用专用 ftrace instance 或 perf sched 按目标 TID 过滤 sched_wakeup、sched_switch、sched_migrate_task，区分阻塞、唤醒后排队和被抢占。交叉线程唤醒按目标 PID 字段过滤。禁止输出原始地址，结束恢复本次创建的实例。
- 若 futex 频繁，在独立诊断组运行 `ROW_TID="$HOT_TID" bash "$PD/profile_rows.sh" "$TARGET_PID" 15 futex "$scratch"`。工具统计 WAIT、WAIT_BITSET、WAIT_REQUEUE_PI 的线程、操作码、返回码、总时间，单次达到 10 µs 后按用户栈累计。区分成功唤醒、EAGAIN、超时、信号中断，检查堆栈属于完成组、额度、RPC 队列、内存分配器或 Python。对照 wait 模式的 wakeup-to-run。无 futex 事件或无符号时记录证据限制，不用空输出推断没有阻塞。原始栈和 IP 留在本机受保护的临时目录，归档仅保留脱敏函数、相对偏移与计数。
- 允许 SPE 时用 `bash "$PD/profile_rows.sh" "$TARGET_PID" 15 spe "$scratch"`。按本机 PMU 调整 ROW_SPE_EVENT，核对采样 CPU、访存层次、load latency、热点指令和页表、对象键、描述符、窗口的相对工作集。若不可用，记录实际错误并退到 PMU 计数和符号采样。GPU 另用事件拆出 D2H、复制核、stream wait，和 CPU launch、同步点对齐。
- 按证据选优化。若查表贵，比较 local 与 compact 和一次性展开摊销，检查重复 Python 解码。若授权贵，验证不可变切片的批量准入，禁止跨 scope 扩权。若 proxy_rpc 贵，以预绑定直读反证，区分 A 服务时间、调度与序列化。若 post/wait 贵，固定字节和离散度，调 chain、depth、SGE、CQ 和端口。若复制贵，比较映射跨度、命中率与跨层完成等待。亲和性、独立队列、批量提交只在记录实际资源竞争后逐项尝试。
- 每轮记录假设与反证指标、改动和回退条件，先测正确性和故障，再交替配对。至少尝试三轮有依据的不同改动，或给出停止证据。比较每轮 p50/p95/p99、CPU/步、吞吐和内存峰值，额外核对小批和封页边界。两轮方向相反、超出噪声的退化或依赖降低一致性时回滚并保留失败记录。对最佳组合在干净基线重放补丁，以留出轨迹复验。不得把失败或未运行项记为通过。
- 交付目录最多 50 份纯文本文件，每份不超过 5,000 行。禁止包含二进制、凭据、内存地址、票据、实际配置或原始业务数据，禁止向外传输。按实验 ID 记录 SHA、依赖、命令、开关、顺序、时间和补丁，保留按步原始差分、各组极慢样本及相邻步、固定种子普通样本、压缩直方图、PMU 原始计数和符号热点。记录全量本机材料的摘要、样本分母、抽样公式及省略范围。不能用只保留异常样本的方法复算全局 p99。最终按第 6 节核对。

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
- 单独对比 `pre / after / released / closed`。`rpc_calls` 只计 NativeReadRpc。拆开 `prepare_rpc_calls / bind_rpc_calls / read_rpc_calls / trim_rpc_calls / drop_rpc_calls / clear_rpc_calls / close_rpc_calls`。Worker 仍有 A→目录、A→B、连接重建、SHM 队列或异步 `DecreaseWorkerRef`。用 A/B 端记录核对，脚本的 Worker refreshes 留空。Client 需核对 `refreshes`、设备首注册和是否绕过 A。`seal_*` 来自写前后原生计数差。两次写各需 `commit_bind_installed=1`、`commit_bind_verified_bytes=37440`，无额外 BIND、DROP 或未确认项。另列 Publish、intent、receipt、普通确认 Get、连接预热和锁等待。
- 补充小窗口、预算不足和拒绝授权实验。`all` 超出容量应在 ACK 前失败，保留原请求。`prefetch` 预留按需键和新封页空间。共享同一公共页的两请求交替释放，检查第一个读者退出时另一读者能继续读取，最后一个退出才 DROP。对比封页回授拒绝、回复丢失、重复提交与首读重绑。禁止将 commit 成功但未安装授权的条目当成已授权，更不能换 op_id 重写。

## 3A　请求租约和真实容量矩阵

先做这一节和第 4 节的正确性，再做大容量。两端 Worker、SDK、pybind、protobuf 都从本轮 B089 编译，确认 `CLEAR / CLEAR_PROXY / RECOVER`、`PageSlice`、`commit_extent` 与 `native_read_recovery_ticket` 存在。旧二进制和新客户端不能混用。核对 B 的 SHM、锁页、URMA 注册、剩余可用空间与隔离 pin 计数。测试目录和凭证目录权限 0700，`*.private` 是现场恢复凭证，不得打印、移动到交付区或传出。

**容量准入。** `--mib` 是每请求的真实物理历史，向上取整至 37,440 B 的 C4 页。`--max-live-mib` 是本次允许写入的总 KV 上限，含新封页。它不能检查 Worker 实际空闲或代替运维预算。10 GiB 对应 286,791 页。并发 4 需要大于 40 GiB 的 B 数据空间，另外预留索引、对象头、其他服务、pin、失败隔离、注册及重试余量。先查现场额度，逐档增加，低于安全水位就停止加压。不要通过交换、超额分配或制造 OOM 取得结果。

- `--native_read_pool_mb=1024` 只适合小试。大容量需在专用 A/B 实例按已批准资源调整，B 的物理保活预算至少覆盖所有活并发和尾页。`DS_NATIVE_READ_WINDOW_KEYS` 在进程启动前设置，每个 D 至少 `ceil(pages / extent_pages) + floor(steps/64)`。B 全局导出上限为 1,048,576 键，还要扣除存量和其他会话。单页×4×10 GiB 已超过该上限。保留同并发小容量单页对照，大容量越界单元标为容量不足。不要修改上限掩盖差异。
- `window_bytes` 至少容纳一组写入，建议专用测试用 16 MiB 以上以覆盖 E=256。A 侧客户端 transport pool、参与进程数、D RSS、可用 pinned DRAM、NUMA、B 最大分配尺寸都要核算。先做 `--policy all`，再做 `prefetch --budget-mib 128` 和 `lazy`。部分预绑定只限制准入，后续冷读仍会消耗额外 pin。
- 固定请求数据和轨迹比较 `1/16/32/64/128/256`。主对照同一批次每个 rank 的摘要须相同。`adjacent` 测同父多切片，`scatter` 测首尾两端，`mixed` 测一个热点加两个滚动逻辑页，`cold` 以 128 页为步长保证每步首次碰到一个新父对象，仅 E≤128 且至少 128×steps 页。`cold` 与 `mixed` 单列。

### 3A.1　先复现单页，再做 HSP3 / HSP4 配对

`extent_decode.py` 对 A 上的 P 和 D 进程分开建连，B 上保存实际 KV。`--parallel-publish` 为每个请求启动独立 P，全部 P 建连后同时开始，全部发布结束后才启动 D。各 D 建连后同时领取，均 ACK 后才允许 P 退役。最后并发读 128 步、回收并检查残留。这里测的是两台主机上的 DS 存储与交接，没有运行两台主机上的模型引擎。对照组必须使用同样的进程结构。每组使用独立目录，不把未获授权的直读降级成代理。

```bash
export DS_NATIVE_READ_WINDOW_KEYS=32768
python -B "$PD/test_extent_decode.py"
mkdir -m 700 "$RUN/extent"
modes=(worker)
if (( ${#trusted[@]} )); then modes+=(client); fi
for mode in "${modes[@]}"; do
    opts=()
    if [[ $mode == client ]]; then opts=(--trusted-client); fi
    python -B "$PD/extent_decode.py" --config "$CONFIG" --mode "$mode" "${opts[@]}" \
        --parallel-publish --extent-pages 1 --mib 64 --max-live-mib 140 --concurrency 2 \
        --pattern mixed --policy all --steps 128 --output "$RUN/extent/single-$mode.json"
    bash "$PD/run_extent_pairs.sh" "$RUN/extent/small-$mode" "$CONFIG" 140 2 \
        --mode "$mode" "${opts[@]}" --parallel-publish --extent-pages 64 --mib 64 \
        --concurrency 2 --pattern mixed --policy all --steps 128
done
python -B "$PD/compare_extents.py" "$RUN"/extent/single-*.json \
    "$RUN"/extent/small-*/*.json >"$RUN/extent-small.jsonl"
```

确认下列结果，再按第 3B、4 节做故障和框架检查，之后返回这里做真实容量实验。`--index-format hsp4` 映射到 SDK 的 `compact`，`hsp3` 映射到同名兼容格式。单页对照没有切片，实际是 HSP2，不传给 `--require-pairs`。

1. `pd_hsp3_indexes` 或 `pd_hsp4_indexes` 每个 P 应为 1。HSP4 的 `extent_page_hashes / extent_page_hash_bytes / extent_page_hash_ns / pd_index_page_digest_bytes` 均为零。父对象摘要、对象可见性和请求根校验必须保留。此处确认开关为 0，不能把首次创建的收益混入 HSP3/HSP4 对照。比较每个 rank 的实际条目、选中行、返回内容、WR/CQE、读窗口和授权释放。
2. `pd_logical_holds=1`。E 相同时，HSP3 与 HSP4 的对象数、`pd_lease_objects`、全量预绑键数和传输字节应相同。`all` 下持续历史冷读要求无新 BIND 或 refresh。Client 每批读 RPC 为 0，Worker 仍有 A 端提交。第 64、128 步单列新对象首次访问，成功的 `commit_and_bind` 不应再补绑。
3. `pairs.jsonl` 每一对都要通过 `compare_extents.py --require-pairs`。它检查计数、rank、轨迹摘要、每步字节和完成数，并检查索引减少量等于旧页摘要字节数。HSP4 行包含 `hsp4_minus_hsp3`。`order.txt` 为真实执行次序。任何不等、超时、泄漏或回退先定位，再换独立目录重跑，保留旧结果。

### 3A.1 补充　先证实创建回执，再测写入开销

**本轮必做。** 上次仅确认两条新建与一次重复，HSP 配对两臂 `confirm_created=false` 且每请求仍确认 29 次，冷读回授两次封页仍复核 74880 B。必须补齐下列小矩阵和一次正式写回对照。分清主机计时和真正的 GPU 写入、异步提交和前台 drain。对跨请求公平性给出队列峰值、最老任务等待、退避、首个依赖读和释放 p99。不得隐藏写尾。

确认 P/D、映射与旧封页行为可复现，先用 Worker 代理做小对象冒烟。必须实际连接 A/B 与 Master，不能仅根据 Python 方法存在判定集群支持。新会话执行时在每段前核对当前目录、框架虚拟环境、CONFIG 和 RUN。

```bash
python -B "$PD/test_compare_writes.py"
(
    export HISPARSE_CONFIRM_CREATED=1 HISPARSE_DECODE_IDENTITY=0 HISPARSE_PRIVATE_DATA_RECEIPT=0
    python -B "$PD/probe_creation.py" --config "$CONFIG" | tee "$RUN/creation-probe.json"
)
```

要求两个新键，混合批只复核旧键的 37,440 B，同 op_id 异值提交失败且旧值不变。异常用例另验证数据成功后丢答、receipt 成功后丢答、提交授权拒绝、影子条目清理、错误长度、旧响应回退、另一 Worker 持有同键。不能安全制造故障时用 `tests/python/test_hisparse_creation.py` 与 Worker 单测补证并标注层级。故障组允许验证 Get，不能加入无故障配对样本。

有任一节点版本不明、回执不可用或异常未收敛时，不启用终态模式。保留原因和负例，继续可以独立推进的旧路径检查。通过后运行下面的固定输入实验。每个目录按正序及逆序交替，接收一组三个文件后才允许计算差值。

```bash
mkdir -m 700 "$RUN/writes"
write_pairs() {
    local route=$1 mib=$2 count=$3 cap=$4 rounds=$5 steps=$6 workload=$7
    local opts=(--mode worker)
    if [[ $route == client || $route == bind ]]; then
        (( ${#trusted[@]} )) || return 1
        opts=(--mode client --trusted-client)
        if [[ $route == bind ]]; then opts+=(--commit-bind); fi
    fi
    local pages=$(( (mib * 1048576 + 37439) / 37440 ))
    if (( count * (pages + steps / 64) * 37440 > cap * 1048576 ||
          count * ((pages + 63) / 64 + steps / 64) > 1048576 )); then
        printf 'write budget skip %s %s %s %s\n' "$route" "$mib" "$count" "$steps" >>"$RUN/skipped.txt"
        return 0
    fi
    bash "$PD/run_write_pairs.sh" "$RUN/writes/$route-m$mib-c$count-s$steps-$workload" \
        "$CONFIG" "$cap" "$rounds" "${opts[@]}" --parallel-publish --extent-pages 64 \
        --mib "$mib" --concurrency "$count" --pattern "$workload" --policy all --steps "$steps"
}
routes=(worker)
if (( ${#trusted[@]} )); then routes+=(client bind); fi
for route in "${routes[@]}"; do
    write_pairs "$route" 64 2 140 2 128 mixed
done
```

| 组 | 创建确认 | D 封页 | 正常路径验收 |
|---|---|---|---|
| legacy | 关 | data3 | P 的 write_confirm_bytes 等于有效历史字节。绑定组还要看到 Worker verified_bytes |
| created | 开 | data3 | P/D 三类键都取得首次确认，元数据复核和载荷读回为 0，父摘要字节不变。绑定组只增加 commit_bind_created_bytes |
| identity | 开 | data4 | P 仍为 data3，索引长度不变。D 完整页数量等于 steps/64 向下取整，载荷摘要字节为 0。精确读、内容、授权、释放必须与前两组一致 |

每个目录的 `order.txt` 记录运行顺序。`compare_writes.py DIR 0001` 复核第一组，`pairs.jsonl` 中的差值为新组减原组。SDK 测试统一使用冻结输入页，绕过框架的异步队列，不能测量框架借用收益。报告 P 的 write_cpu_ns、write_ns、write_data_set_ns、write_checksum_ns、write_confirm_ns、publish_ns，D 的 handoff_ns、seal_cpu_ns、seal_ns、read_steady_ns、read_seal_ns 以及两端 CPU。再用同样工作量单独运行采样。计数未生效时先定位协议、授权和内存路径，不允许把回退组当作优化组。

### 3A.1 前次基线复核　同一线程的一批缺行

按第 0 节通过小容量 P/D 与 E64/HSP4 准入后，优先运行本节和 4.2。目标是在一个 D 进程、一个 KVClient、一个调用线程中观测单次 READ 的提交、排空和切换。配对回放四请求各 128 页，E64，切换 (参与请求数, 每请求缺行) 为 (1,1)、(4,1)、(4,8)、(4,64)、(1,32)、(4,16)。每行读 576 B value 和 8 B scale，最大 149,504 B。分别预绑，P 退出对票据的持有后才开始计时。此脚本没有 attention、GPU 复制或模型。另用第 4 节框架验证补齐调用链。禁止用线程压测结果代替这组。

| 试验 | D 的 HISPARSE_NATIVE_READ_GROUPS | 发起端 DS_NATIVE_READ_AUTO | 发起端 DS_NATIVE_READ_PIPELINE | 检验 |
|---|---:|---:|---:|---|
| legacy | 0 | 0 | 1 | 本轮二进制，旧绑定接口，保留新切片校验逻辑 |
| grouped | 1 | 0 | 1 | 减少 Python 逐区间处理，核对 group_calls |
| deep | 1 | 0 | 4 | 固定多链，与 grouped 对比 |
| auto | 1 | 1 | 4 | 动态分口和深度，同时与 grouped、deep 对比 |

共用配置为 DS_NATIVE_READ_CONCURRENCY=1、DS_NATIVE_READ_CHAIN=16、DS_NATIVE_READ_REFILL=1、DS_NATIVE_READ_GROUP_WAIT=1、DS_NATIVE_READ_STRIPE_BYTES=16384、DS_NATIVE_READ_DST_SGE=1。关闭 Python 分片。所有组固定原池注册策略、端口、NUMA、映射、CPU 和连接。第一次启动先确认两侧 SDK 和绑定匹配，检查 D 的 KVClient 有 supports_native_read_groups 和 native_read_groups。仅读取 .py 文件不够，必须验证实际二进制和命中计数。

```bash
export HISPARSE_NATIVE_READ_SHARD_BYTES=0 DS_NATIVE_READ_CONCURRENCY=1
export DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1
export DS_NATIVE_READ_STRIPE_BYTES=16384 DS_NATIVE_READ_DST_SGE=1
mkdir -m 700 "$RUN/adaptive"
PYTHONPATH="$LAB/scripts:$PYTHONPATH" python -B "$PD/test_adaptive_decode.py"
adaptive_arm() {
    local mode=$1 trial=$2 arm=$3 cycles=$4
    local opts=()
    if [[ $mode == client ]]; then
        (( ${#trusted[@]} )) || return 1
        opts=(--trusted-client)
    fi
    bash "$PD/run_adaptive.sh" "$RUN/adaptive/$mode-$trial" "$CONFIG" \
        "$mode" "$arm" "$cycles" "${opts[@]}"
}
adaptive_compare() {
    python -B "$PD/adaptive_decode.py" compare "$RUN/adaptive/$1-$2" \
        > "$RUN/adaptive/$1-$2-summary.json"
}
if (( ${#trusted[@]} )); then
    for arm in legacy grouped deep auto; do adaptive_arm client 01 "$arm" 32; done
    adaptive_compare client 01
    for arm in auto deep grouped legacy; do adaptive_arm client 02 "$arm" 32; done
    adaptive_compare client 02
fi
```

代理测试中实际提交方为 A Worker。使用现场已有的隔离实例启动方法，逐段执行以下命令。每个“启动”注释处都需要你操作专用服务，确认服务进程继承公共配置和该段的两个变量。只改 D 的 shell 不会切换 A 的策略。先排空并核对授权、窗口和 CQ，再切换。各组使用新命名空间。若有已批准的多套隔离 A，也可固定服务按组选择，不得混入不同负载和拓扑。无权重启则先跑可验证的组，其余明确标未测。

```bash
export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_PIPELINE=1
# 用上面的公共配置和当前两个变量启动专用 A，做连通性检查
adaptive_arm worker 01 legacy 32
adaptive_arm worker 01 grouped 32

export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_PIPELINE=4
# 排空、切换专用 A 并复查
adaptive_arm worker 01 deep 32

export DS_NATIVE_READ_AUTO=1 DS_NATIVE_READ_PIPELINE=4
# 排空、切换专用 A 并复查
adaptive_arm worker 01 auto 32
adaptive_compare worker 01
adaptive_arm worker 02 auto 32

export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_PIPELINE=4
# 排空、切换专用 A 并复查
adaptive_arm worker 02 deep 32

export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_PIPELINE=1
# 排空、切换专用 A 并复查
adaptive_arm worker 02 grouped 32
adaptive_arm worker 02 legacy 32
adaptive_compare worker 02
```

1. 每步校验完整字节、请求槽、次序、调用次数、无新增 BIND 或连接刷新、wrs=completed、无超量读取、释放和最终清退。Client 必须零 READ RPC，worker 每步一个 READ RPC。每次只有一个 peer，调用线程与会话峰值均为 1。失败后保留仅本地的 .private 恢复记录，按 3B 处理，禁止归档、外发或带着未排空 DMA 重启。
2. 核对 chain_limit=16 和 pipeline_cap。auto 每步新增 auto_batches=1，四个深度计数增量之和为 1。1 行小包不得分口或加深。大批应当存在深度 >1 的样本。peak_chains 是包含预热的累计峰值，下限证据为高于峰值口数，不能对该值做差充当每步队列深度。汇总器拒绝未证实激活、摘要不一致和缺样。记录未触发或被限流原因，不要为过断言放宽校验。
3. 分形状给出 SDK 墙钟、D 进程 CPU、sdk_native_ns、read_ns、post_ns、wait_ns、release_ns、字节和 WR 各项。脚本 totals 是该形状的合计，单步分位需用 samples。分列 A Worker CPU 与 D CPU，不能把代理把 CPU 工作移到 A 说成总 CPU 节省。read_ns 内部包含 post 和 wait，禁止相加。固定单口和已验证多口各测一套，记录分口流量、拥塞、CQE 处理。观察到不同深度或多口调用不等同于硬件同时 DMA。
4. 32 个周期仅筛选，不下 p99 结论。主候选与最佳固定方案使用新目录、多次独立正反序，按时间允许每次 256–512 周期，每形状汇总至少 1,000 个有效步骤再比较 p99。保留各轮分位与差值、原始样本量、长尾样本及前后事件。样本不足据实标注。若单口已饱和，比较双口同载荷与 PCIe、DRAM 上限。若长尾落在 wait，验证队首慢链、信用额度、完成通知或发起线程失调度。若落在 sdk_native_ns 之外，优先查计划解析、窗口、临时对象和 Python 调度。
5. 回到框架同轨迹重新测量。保留未优化对照组和第 4.2 节跨层预算对照。加深后若仅带宽改善、当前层等待反而增加，优先保证同一步可用和 decode p99。完成本节后记录 A 的最终生效配置，执行后续多线程压力对照前显式关闭 DS_NATIVE_READ_AUTO。

### 3A.1 并发补测　同一个 D 进程、同一个 KVClient

这是补充的多调用者压力测试。与前面的单线程四组分开报告。此前 `extent_decode.py` 每请求一个 D 进程。此处用 `shared_decode.py` 的同一 D 实例，各请求独立票据与授权，专门查共享锁与批量效率。不要用多进程吞吐替代此组。

1. 先保持并发 1，记录与上一版的映射、冷读和写入基线。在专用实例确认无活动票据和在途 DMA 后，在 **A Worker 的实际启动环境** 设置 `DS_NATIVE_READ_CONCURRENCY=4`，配合 `DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=2 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_GROUP_WAIT=1`，重启隔离代理。B 不发起 READ 时不需要调发送参数。排空后重做准入与授权否定检查。不得只设置 Python 环境就认为 A 已开启并发。若 A 不能变更，保留并发 1 的代理数据，优先在已获准的 Client 路线执行并发对照，明确未验项目。
2. 保持 A 上限 4。脚本每个试验臂都重新启动 D，分别将上限设成 1 和 4。并发上限 1 的 D 不会向 A 发出并发 RPC，可以作为同一 A 下的串行对照。A 和 D 必须同时支持新协议。每组均需使用独立输出路径。首轮两种模式各两次交替，时间紧可先做 4 请求 16 行。每次默认每请求 128 页，4 个请求载荷约 18.3 MiB，另留元数据、窗口和临时空间。

```bash
(
    export DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=2 DS_NATIVE_READ_REFILL=1
    export DS_NATIVE_READ_AUTO=0 HISPARSE_NATIVE_READ_GROUPS=1
    export DS_NATIVE_READ_GROUP_WAIT=1 HISPARSE_CONFIRM_CREATED=1
    export HISPARSE_DECODE_IDENTITY=0 HISPARSE_PRIVATE_DATA_RECEIPT=0
    unset SHARD_BYTES
    PYTHONPATH="$LAB/scripts:$PYTHONPATH" python -B "$PD/test_shared_decode.py"
    mkdir "$RUN/shared"
    for rows in 16 1 64; do
        bash "$PD/run_shared.sh" "$RUN/shared/w4-r$rows" "$CONFIG" worker 2 4 "$rows" 4 128
        if (( ${#trusted[@]} )); then
            bash "$PD/run_shared.sh" "$RUN/shared/c4-r$rows" "$CONFIG" client 2 4 "$rows" 4 128 --trusted-client
        fi
    done
)
```

3. 每轮自动检查 `serial`、`locked`、`threads`、`batch`、`sharded` 的轨迹摘要、C4 每行 value 和 scale、请求顺序、字节数、WR 完成数、回收与真实原生设置。检查 `pairs.jsonl` 与 `order.txt`。4 请求每请求 1/16/64 行分别为每步 2,336 / 37,376 / 149,504 B。全部预绑后每步新增 BIND、refresh 均为 0。Client 的读 RPC 为 0，Worker 的读 RPC 数等于实际批数。单批只需一次，分片会增加代理 RPC。未通过不得用该样本出性能结论。
4. 两个线程组要有同一轨迹和同一线程数。先比较 `threads − locked` 证明缩小锁范围的实际收益，再比较 `batch − serial` 判断合批收益和 `sharded − batch` 判断分片是否值得。在生产候选中保留最优合批作为对照。wall_ns 计全部请求拿齐租约，含投递和等待，不含计划、逐字节核对与释放。cpu_ns 为本进程 CPU，另采集 Worker CPU。多线程 service_ns 的和不能当作墙钟。逐步看 sdk_peak、dispatch_ns 和 release_ns。trace_setup_ns 含测试预期数据生成，禁止当作推理元数据成本。若 `peak=1` 明确标作未观察到并发，不能仅因上限为 4 就验收。
5. **验证 URMA 真实重叠。** 各模式在发起 READ 的进程按 PID、TID 和单调时间追踪 `ReadNativeIntervals → NativeReadRpc / PullNativeRanges → ReadNativeWindow → UrmaReadRanges → PostNativeReads → WaitNativeReads` 中实际走到的函数。Client 直读没有 A 的数据 RPC。用带符号构建、perf probe、BPF uprobe/uretprobe 或临时 C++ 打点，记录同一 peer 的提交与完成区间，统计重叠数、时间占比、每 rail 字节、CQ 批次与通知延迟。至少证明第二批实际 post 早于第一批最后完成。只看到 Python 线程、RPC 在途或 `peak_inflight>1` 均不足以证明。禁止输出地址、授权、原键和网络标识。
6. 若峰值低，先定位小包、GIL、客户端会话等待、A 服务线程数、同连接 RPC、SQ 自旋、完成线程、CPU 亲和性和 NUMA。核对 A 的 EnableMsgQ。启用时测 Get 到 OcGetThread 的排队和 InitTimeoutsFromDispatch，记录实际 oc_thread_num。禁用时看执行 GetPacked 的 RPC 线程。不得盲目放大 rpc_thread_num。重点记录 queue_wait_ns、hot_batches、post_ns、wait_ns、posts/wrs、dst_sges、完成队列错误和 URMA_NATIVE_READ_PRESSURE。credit_wait_ns 在 post_ns 内。使用 `perf sched timehist`、调度 tracepoint、futex、SPE、cache-misses、cycles、上下文切换数据交叉确认。带探针和纯净性能测量分开。
7. 发现传输占主导后，按请求 2/4/8/16、每请求 1/16/64/128 行、上限 2/4/8 选代表组合。让 A 上限与并行臂一致。先固定 PIPELINE=2 比 REFILL=0/1，再试 (上限,CHAIN,PIPELINE)=(8,16,1)、(4,16,2)、(8,32,2)。最后一组有意施加额度压力，先核对内存池和复原能力，禁止忽略超时。只在可控环境中测试请求退出与 READ 并发、单链失败、延迟 CQE、授权过期、A 断开。核对失败屏蔽与隔离，故障后不可直接复用旧 session 或删除 .private。
8. 脚本默认把阈值设为有效载荷除以上限，确保实际触发分片。它是验证参数，不能直接作为生产默认值。可用 `SHARD_BYTES=16384` 等值固定阈值，确保总载荷至少为阈值两倍。小批继续一次合并。若同一时间只存在单一小批，不为追求并发数增加请求。按第 6 节独立修改，重复交替测试和留出集复测。测试后排空并恢复 A 的基线设置，再继续容量和其他对照。

#### 同一会话的完成证据

以上纯计时完成后排空，在 A 代理或 D 直读发起端开 `DS_NATIVE_READ_TRACE=1`，A 仍为 CONCURRENCY=4、PIPELINE=2、CHAIN=16，另跑诊断。A 和 D 并发上限配套，出现 Stale native proxy control 先核实设备和环境，禁止放宽序号或身份检查。

```bash
(
    export DS_NATIVE_READ_TRACE=1 DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_PIPELINE=2
    export DS_NATIVE_READ_AUTO=0 DS_NATIVE_READ_GROUP_WAIT=1 DS_NATIVE_READ_REFILL=1
    export HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_CONFIRM_CREATED=1
    unset SHARD_BYTES
    for rows in 1 64; do
        out="$RUN/shared-trace-w4-r$rows"
        bash "$PD/run_shared.sh" "$out" "$CONFIG" worker 2 4 "$rows" 4 128
        python -B "$PD/diagnose_reads.py" shared "$out" >"$out/completion.jsonl"
        if (( ${#trusted[@]} )); then
            out="$RUN/shared-trace-c4-r$rows"
            bash "$PD/run_shared.sh" "$out" "$CONFIG" client 2 4 "$rows" 4 128 --trusted-client
            python -B "$PD/diagnose_reads.py" shared "$out" >"$out/completion.jsonl"
        fi
    done
)
```

记录 `trace_overlap_batches / trace_batches` 与 `trace_windows`。只比较同会话最近 8 个成功批次，每批最多 16 个时间窗。0 不排除漏采，正数只证明两个 post 返回至最终 CQE 所在 poll 入口之间的时间区间相交。以请求完成、A/D CPU、p99 和回收选型，不能据此声称多端口或物理 DMA 并发。测完排空并恢复 A 原配置。

### 3A.2　10 GiB 高并发主实验

先记录并恢复固定基线，再用通过单线程验收的候选同负载配对。显式记录两端 AUTO、PIPELINE、CHAIN、GROUPS、STRIPE_BYTES、REFILL 与并发上限。单独建目录，不能沿用前面代理压力测试遗留的启动参数。

先核定 B 的有效数据容量、已锁定字节和键数、A 侧连接和窗口预算。`CAP_MIB` 只填写本轮允许使用的总 KV MiB，已剔除其他业务、对象头、索引、故障隔离与预留。授权窗口按进程，B 导出预算按全局核对。先设 `COHORTS=1`，通过后同一目录下只指定新增档，如 `COHORTS="2 4"`，有余量再扩展到 8、16、32 或更高。每档要复核峰值、健康度和释放。失败保留 `*.private`，停止加压，禁止覆盖输出。若切换到新的一轮须使用新的根目录。

```bash
: "${CAP_MIB:?set the verified total KV budget in MiB}"
export DS_NATIVE_READ_WINDOW_KEYS=327680
pair_extent() {
    local name=$1 mode=$2 mib=$3 n=$4 width=$5 pattern=$6 rounds=$7
    shift 7
    local opts=()
    if [[ $mode == client ]]; then
        (( ${#trusted[@]} )) || return 1
        opts=(--trusted-client)
    fi
    local pages=$(( (mib * 1048576 + 37439) / 37440 ))
    if (( n * (pages + 2) * 37440 > CAP_MIB * 1048576 ||
          n * ((pages + width - 1) / width + 2) > 1048576 )); then
        printf 'budget skip %s %s %s %s %s\n' "$name" "$mode" "$mib" "$n" "$width" >>"$RUN/skipped.txt"
        return 0
    fi
    bash "$PD/run_extent_pairs.sh" "$RUN/extent/$name-$mode-m$mib-c$n-e$width-$pattern" \
        "$CONFIG" "$CAP_MIB" "$rounds" --mode "$mode" "${opts[@]}" --parallel-publish \
        --mib "$mib" --concurrency "$n" --steps 128 --extent-pages "$width" --pattern "$pattern" "$@"
}
for n in ${COHORTS:-1}; do
    for route in "${routes[@]}"; do
        write_pairs "$route" 10240 "$n" "$CAP_MIB" 4 128 mixed
        if (( n > 1 && 10240 % n == 0 )); then
            write_pairs "$route" "$((10240 / n))" "$n" "$CAP_MIB" 2 128 mixed
        fi
    done
    for mode in "${modes[@]}"; do
        pair_extent per-request "$mode" 10240 "$n" 64 mixed 4 --policy all
        if (( n > 1 && 10240 % n == 0 )); then
            pair_extent fixed-total "$mode" "$((10240 / n))" "$n" 64 mixed 2 --policy all
        fi
    done
done
```

- **固定单请求 10 GiB**，先做 E=64。286,791 页、4,482 个历史父对象，余下 7 页仍组成一个 Extent。每个请求 HSP4 应少 9,177,312 B 的页摘要。`measure_extents.py` 采用合成角色和 op_id，实际 `pd_index_bytes` 无需等于合成值 506,437 B。按实际 `pd_index_parts` 计分片，并另测读取 RPC，不能按分片个数推导 RPC 次数。
- **固定总量约 10 GiB**，增加进程数，观察请求固定成本、CPU 抢占及连接竞争。不要与每请求 10 GiB 的结果合并。单页 10 GiB 用于容量允许时的独立对照。运行时间受限时，优先做同机配对、单请求、并发 2 以及最高可持续档，给出缺失档的具体资源约束。
- **扩展实验**，选一个稳定的并发档 `C`。用 `pair_extent sweep "$mode" 10240 "$C" "$e" mixed 2 --policy all` 扫 `e=16 32 128 256`；再用 `pair_extent access "$mode" 10240 "$C" 64 "$pattern" 2 --policy all` 扫 `cold adjacent scatter`。用独立 name 分别试 `--policy lazy`、`--policy prefetch --budget-mib 128`。Client 另测 `--policy all --commit-bind`，此脚本只对 D 的新增页打开回授。所有组只在容量允许时执行。
- **性能归因**，按 `write_ns / write_cpu_ns → publish_request_ns / owner_close_ns → claim_ns / adopt_ns / prepare_ns / ack_ns → retire_ns → lookup_ns / read_wall_ns / release_ns → close_ns / purge_ns` 报告。`write_ns` 含条目装配，扣除了合成数据生成。`handoff_ns` 排除凭证落盘及 RSS 采样，`handoff_cohort_ns` 包含这些以及控制管道。`publish_cohort_ns` 包含生成。不要把合成端到端值称为 TTFT 或 TPOT。
- **内存归因**，分别记录序列化索引、P 写完和发布后、D adopt 后、预绑后、关闭和释放临时引用后相对各自 start 的 RssAnon 和 VmRSS、峰值、A/B Worker SHM、注册、pin 和对象数。必要时抽样 `smaps_rollup` 的 PSS，避免在多个进程重复计入共享页。索引变小不保证 RSS 同比例下降。分别给出每请求值及同一时刻的集群峰值。
- 每组给出样本数、p50/p95/p99/max、每请求 CPU 时间及 CPU 秒/GiB。配对按相同 rank、轮次、模式、并发、E、输入和策略进行。小样本的 p99 接近最大值，报告各轮明细。不要平均各轮 p99。将 cold、稳态、封页和首批分开。画两组横轴为并发数的曲线，对比索引与 RSS、P 写入、发布、D 交接、冷读和退出。再固定并发画 E 的影响。


**长尾样本。** 128 步只有两个封页事件，不能由两次事件推断封页 p99。通过容量测试后，在有余量时对代表性路径额外执行 `write_pairs worker 512 2 "$CAP_MIB" 4 4096 mixed`，获批时补 client 和 bind。每组 512 个封页样本。保留逐轮结果、封页最慢点及相邻步，单独报告 63/64/65、127/128/129。若用 10 GiB 冷读，每次首次触页先检查所需逻辑页数和物理授权预算。不要把普通步和封页步混在一个 p99 里。容量受限时将封页样本标为探索性。

### 3B　异常会话和嵌套回收

在独立 namespace 先用小对象运行。两个 D 竞争同票据、同 nonce 不同会话、同一公共父对象两个独立请求、同一连接中两个显式组、撤销回复丢失、过期序号、部分分片 NX 后失败、D 先关、P 先关、同时关、重复 finish、根或分片部分删除、跨 Master 延迟减引用都要覆盖。验证 `pd-live → pd-root → pd-index → 私有 parent/receipt → intent` 的解除顺序与级联自动回收两种表现。验证窗口仍有读或在途提交时拒绝最后回收，预取取消、异步封页和失败重试不泄漏、不释放兄弟切片、不删除共享前缀。

有授权且具备物理隔离手段才进行真断连测试。先验证未隔离和错误会话被拒绝。A 代理断开应阻止新读、排空 CQ、确认对 B 释放，未知完成继续隔离。直读断开必须观察 B 仍有隔离 pin。确认外部硬件隔离、旧进程不能继续投递、同一会话全部请求排空、DS 已清理失联 GRef 后，在专用环境使用 `--native_read_offline_recovery=true` 与可信直读开关。由连接原 B 的同租户独立维护端调用 `KVClient.recover_native_reads(私密bytes, dma_fenced=True)`。原生操作影响整个旧会话。再用独立 SDK `request_session(ticket)` 核对原登记身份，`recover_request_offline(ticket, session=expected, dma_fenced=True)` 重放逻辑回收。只允许在命名空间永久停用后 purge。没有外部证据不得传 true，不得按 TTL 推断排空。测试后关闭离线恢复开关。凭证丢失、会话轮换、代理未排空和部分未委托作用域分别记录，不做强制删除。


## 4　真实框架和故障矩阵

完整 vLLM 环境优先。若离线依赖不足，`export VLLM_WORKER_ONLY=1` 选择 `test_pd_worker_cold_and_seal`，并单独运行 `tests/v1/kv_connector/unit/test_hisparse_plan_export.py`。记录 `entry=worker_snapshot`，它覆盖 PrefixWorker、SourceLayer 和 SDK，不覆盖完整 Request、Scheduler 或模型。完整环境用 `test_failed_group_read_blocks_attention_and_retries_next_forward` 检查 leader 失败、follower 不重读和下一 forward 重新判 miss。SGLang 用 `test_failed_native_read_blocks_attention_and_shared_follower` 注入读失败，检查 attention 屏蔽、共享 follower 和回收。先在独立环境以 `HISPARSE_SCOPED_READS=0/1` 和 `TRITON_INTERPRET=1` 跑 CPU 回归，再取消解释器开关跑真实 CUDA。单列 CPU 和 GPU 结果。等长有效 miss 记录 `uniform_miss_plans`，再以变长、空、越界、重排和重复目的对照，不允许丢行。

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
for setting in 1-page 16-page 64-page 64-parent 128-parent; do
export EXTENT="${setting%-*}" HISPARSE_PD_COLD_KIND="${setting#*-}"
formats=(compact)
if [[ $EXTENT == 64 ]]; then formats=(hsp3 compact); fi
for fmt in "${formats[@]}"; do
for case_name in "${cases[@]}"; do
    export CASE="$case_name" INDEX_FMT="$fmt" FIELD_CONFIG="$RUN/$FRAMEWORK-$setting-$case_name-$fmt.json"
    python - <<'PY'
import json,os,uuid
from pathlib import Path
c=json.loads(Path(os.environ["CONFIG"]).read_text())
mode,policy=os.environ["CASE"].split("-")
c.update(extent_pages=int(os.environ["EXTENT"]), native_read_mode=mode,native_read_trusted=mode=="client",
         native_read_prebind="all" if policy=="bind" else policy,
         native_read_prebind_bytes=max(32,int(os.environ["EXTENT"]))*37376 if policy=="prefetch" else 0,
         native_commit_bind=policy=="bind",request_index_format=os.environ["INDEX_FMT"],
         profile=True,namespace="pd-"+uuid.uuid4().hex)
with open(os.environ["FIELD_CONFIG"],"x") as f:
    json.dump(c,f)
PY
    if [[ "$FRAMEWORK" = vllm ]]; then
        selector='connector_request_handoff or pd_grants_cold_and_seal'
        if [[ ${VLLM_WORKER_ONLY:-0} = 1 ]]; then selector='pd_worker_cold_and_seal'; fi
        (cd "$VLLM" && HISPARSE_PD_CONFIG="$FIELD_CONFIG" HISPARSE_TEST_DEVICE=cuda PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
          python -m pytest --noconftest -q -s tests/v1/kv_connector/unit/test_hisparse_pd.py \
          -k "$selector")
    else
        (cd "$SGLANG" && HISPARSE_DS_CONFIG="$FIELD_CONFIG" \
          python test/manual/mem_cache/test_hisparse_datasystem_cpu.py -k test_pd_adopt_live_workers)
    fi
done
done
done
)
```

**本轮必须另做强校验。** 上面的循环先保持原基线。时间受限时，只生成 `1-page / 16-page / 64-parent` 的 compact 和 worker-all 配置，以及已获授权的 client-bind 配置。用第 4 节生成的独立配置另建 namespace，确保标准校验、无缓存、申请容量足以覆盖父对象。每个框架使用自己的环境。仅对已明确授权的直读执行 client-bind。不要设置开发机 SDK 替身环境变量。

```bash
(
unset HS_NATIVE_SDK HISPARSE_PD_SDK_ROOT
export HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_INDEX=required HISPARSE_NATIVE_ROWS_MIN=1
export HISPARSE_READ_POLICY=exact HISPARSE_SCOPED_READS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export HISPARSE_PROFILE=1 HISPARSE_PRIVATE_TAIL_BYTES=1048576 HISPARSE_MERGE_TAILS=1
export HISPARSE_ASYNC_SEAL_DEPTH=2 HISPARSE_DS_MAP_BYTES=0 HISPARSE_DS_MAP_REQUIRED=0
cases=(worker-all)
if (( ${#trusted[@]} )); then cases+=(client-bind); fi
for case_name in "${cases[@]}"; do
  for setting in 1-page 16-page 64-parent; do
    export HISPARSE_PD_COLD_KIND="${setting#*-}"
    export SOURCE_CONFIG="$RUN/$FRAMEWORK-$setting-$case_name-compact.json"
    export FIELD_CONFIG="$RUN/$FRAMEWORK-index-$setting-$case_name.json"
    python - <<'CONFIG'
import json, os, uuid
with open(os.environ["SOURCE_CONFIG"]) as src:
    cfg = json.load(src)
cfg.update(namespace="pd-"+uuid.uuid4().hex, profile=True)
with open(os.environ["FIELD_CONFIG"], "x") as out:
    json.dump(cfg, out)
CONFIG
    if [[ "$FRAMEWORK" = vllm ]]; then
      entry=test_pd_grants_cold_and_seal
      if [[ ${VLLM_WORKER_ONLY:-0} = 1 ]]; then entry=test_pd_worker_cold_and_seal; fi
      (cd "$VLLM" && HISPARSE_PD_CONFIG="$FIELD_CONFIG" HISPARSE_TEST_DEVICE=cuda PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
        python -m pytest --noconftest -q -rs -s "tests/v1/kv_connector/unit/test_hisparse_pd.py::$entry")
    else
      (cd "$SGLANG" && HISPARSE_DS_CONFIG="$FIELD_CONFIG" \
        python test/manual/mem_cache/test_hisparse_datasystem_cpu.py TestHostOnload.test_pd_adopt_live_workers_cold_and_seal)
    fi
  done
done
)
```

强校验要求 128 批索引读取、零索引计划回退、精确读取 257×584 = 150,088 B。追加时检查私尾可见性、同页兄弟切片撤权、CoW 别名、删除和请求槽复用、旧页封存回调迟到、在途抓住最后一个父对象时关闭被拒。先复制一个隔离故障用例，不对实际在用的授权做破坏性注入。必须验证提交后异常不会通过旧路重试。SGLang 本条是 CPU 张量和真实 DS，GPU 回放单独报告。

两个真实框架定向测试在 `page` 组使用 128 个历史页，每页 64 × 584 B。按 `(37*i)%128` 扫过历史，同时追加当前行。核对 128 批、257 行、两次封页，记录 `admitted / decoded / released`。Client 全量预绑加写回授权组应无新增 READ 或 BIND RPC。核对日志确实加载 B089、没有回退到替身。这组强制排空和逐字节核验只用于正确性。另跑独立计时组，检查 63/64/65、127/128/129 和异步排空前后的时延。比较 `HISPARSE_MERGE_TAILS=0/1`、尾页预算 0/1 MiB、异步深度 0/2，保持其他条件固定，冻结源页与追加场景分开报告。


- E=64 的两种格式以 `prefill_sdk.pd_hsp3_indexes / pd_hsp4_indexes` 和页扫描量确认。比较相同的 `publish_pd_snapshot_ns` 和 `accept_pd_snapshot_ns`。vLLM 另给 `mirror_ns` 和 `admission_sdk`，分开列 Indexer 恢复、主 KV 本地重叠比对及首次绑定。SGLang 在真实 Worker 的 CPU 张量测试里记录同名快照耗时，主 KV 与 Indexer 仍要按层核对。异步提交和 GPU 完成分别计时。
- vLLM 先在独立 CPU 替身测试中运行完整 `test_hisparse_pd.py`，清除 `HISPARSE_PD_CONFIG`、`HISPARSE_TEST_DEVICE`。再在实际框架补测 local_tokens 为 0、部分、全部。有本地重叠时区分同一对象、同父内容同偏移、错位及两个独立对象。记录只有旧页摘要/引用、按需受限读、窗口不足中止的次数和字节。检查 source 和 Indexer 各自的错配不会 ACK 或开放部分映射。两端内容一致但切分不同时，HSP4 可能新增重叠页读取，需报告准入收益反转的条件。若现有实机用例未走这些分支，补充现场用例后再标记通过。
- `parent` 组使用 `128 × extent_pages` 页，每步进入一个不同的父对象。E=128 时仅主 KV 即 584 MiB，另留索引器、尾页和工作区。检查 `window_bytes >= 37376 × E`，核实 `logical_pages / history_objects / read_prebind_keys`。框架真实页源和容量测试分开报告。vLLM 大私有对象对照需关闭两端前缀缓存，另跑开启缓存的共享、复制和尾页对照。SGLang 用 `adopt`，对照 `copy` 时必须恢复 E=1。
- vLLM 参照 `docs/design/hisparse.md` 末节。实际调用 Connector、Scheduler、KVCacheManager、Coordinator、PrefixWorker、SourceLayer。以上测试在同一进程打开两个 DS 连接，源页走真实设备。另执行该文件全部 CPU 用例，并复核设备专用的 `test_external_prefix_rejects_lazy_mirror_on_startup`、`test_residency_updates_persist_by_state_row`。有合适模型时，P、D 分进程，单 rank 文本 MLA，联合页源、staged、eager mirror、加载失败 fail、`hisparse_pd=true`。P 用独立票据与 `max_tokens=1`。D 接收原样回执和已生成首 token，检查无重复、无漏行，生成 128 步，对照单实例确定性输出。
- SGLang 按 `test/manual/mem_cache/README.hisparse-native.md` 的 disaggregation 配置。上面 live_workers 测试为真实 DS 与 CPU 张量。另在可用的双引擎上对比 `copy/adopt`，保持既有 NIXL 或 Mooncake 交换辅助信息，单 rank CUDA DSA、不启用 Graph 或 draft。验证页对齐时原生空包、非对齐时至多一页兼容流量。日志只记录角色、字节和匿名样本号。
- 两者分别测首尾长度 1、63、64、65、214 及真实页宽前后边界，全部私有、公共加私有、全本地、一页多别名。检查末页有效位、indexer、CoW 首写和持续追加。P 退役后 D 仍可读，D 关闭后私有对象消失、公共仍可复用。无可运行模型时保留适配、交接和双机设备测量，禁止把它命名为真实 TTFT/TPOT。
- 测两个 D 竞争、取消与领取竞争、过期代次、跨作用域越权、索引缺片和损坏、ACK 响应丢失、D 失联、部分投递、错序/缺失 CQE、超时和 Worker 重启。危险故障用隔离实例或受控测试替身，明确区分。不能以超时判定可释放。禁止自动清理不确定读者，不能通过关闭校验或吞掉错误提高成绩。

### 4.1　真实适配器的复制与封页对照

在第 4 节配置文件可用后，每个框架在各自环境内运行。固定 64-page、compact、128 步，先测代理，获批后再测有授权的直读和随写绑定。若所选现场过滤器因版本变化未匹配到测试，先用 collect-only 或 unittest 列出实际入口再继续。必须从 live JSON 和进程加载路径确认真实 Worker，不能依赖测试退出码。

```bash
(
export HISPARSE_PRIVATE_TAIL_BYTES=1048576 HISPARSE_ASYNC_SEAL_DEPTH=2
export HISPARSE_PRIVATE_DATA_RECEIPT=0 HISPARSE_MERGE_TAILS=1 HISPARSE_SCOPED_READS=1
export HISPARSE_READ_POLICY=exact HISPARSE_PROFILE=1 HISPARSE_PD_COLD_KIND=page
cases=(worker-all)
if (( ${#trusted[@]} )); then cases+=(client-all client-bind); fi
for case_name in "${cases[@]}"; do
    cfg="$RUN/$FRAMEWORK-64-page-$case_name-compact.json"
    test -r "$cfg"
    for round in 1 2 3 4; do
        order=(000 100 110 111)
        if (( round % 2 == 0 )); then order=(111 110 100 000); fi
        for switches in "${order[@]}"; do
            export HISPARSE_CONFIRM_CREATED=${switches:0:1} HISPARSE_SEAL_BORROW=${switches:1:1}
            export HISPARSE_DECODE_IDENTITY=${switches:2:1}
            log="$RUN/$FRAMEWORK-$case_name-round$round-$switches.log"
            if [[ "$FRAMEWORK" = vllm ]]; then
                entry=test_pd_grants_cold_and_seal
                if [[ ${VLLM_WORKER_ONLY:-0} = 1 ]]; then entry=test_pd_worker_cold_and_seal; fi
                (cd "$VLLM" && HISPARSE_PD_CONFIG="$cfg" HISPARSE_TEST_DEVICE=cuda PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
                    python -m pytest --noconftest -q -rs -s "tests/v1/kv_connector/unit/test_hisparse_pd.py::$entry") >"$log" 2>&1
            else
                (cd "$SGLANG" && HISPARSE_DS_CONFIG="$cfg" \
                    python test/manual/mem_cache/test_hisparse_datasystem_cpu.py -k test_pd_adopt_live_workers) >"$log" 2>&1
            fi
        done
    done
done
)
```

三位依次表示首次创建确认、异步尾页借用、终态身份。000 → 100 同时包含 SDK 回执和可用的连续缓冲借用，不能将全部收益归到 SHA。100 → 110 隔离尾页复制，110 → 111 隔离终态页内容摘要。对比 prefill_sdk、prefill_transfer、sdk、decode_transfer、admitted、decoded、released。检查索引器、主 KV、前缀不一致、异步失败、立即读取和回收。框架测试为 64 × 584 = 37,376 B 的线性页，两次封页共 74,752 B；与 SDK 探针含 padding 的 37,440 B 不同。两次借用应消除对应 seal_copy_bytes，111 应出现两个 write_decode_identity_keys，P 不得发布 data4。

### 4.2　共享层读取与多请求封页

各框架单独激活其环境。先执行相应 CPU 功能测试，再检查可用的真实模型或多层轨迹。两项 CPU 测试只证明框架适配逻辑。切勿把它们记为真实 URMA 或 GPU 结果。

```bash
(
    unset HISPARSE_DS_CONFIG HISPARSE_PD_CONFIG
    export HISPARSE_SCOPED_READS=1 HISPARSE_BATCH_SHARED_LAYERS=1
    export DS_NATIVE_READ_CONCURRENCY=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
    if [[ $FRAMEWORK == vllm ]]; then
        cd "$VLLM"
        HISPARSE_PD_SDK_ROOT="$DS_B089" python -m pytest --noconftest -q \
            tests/v1/kv_connector/unit/test_hisparse_{pd,external_source}.py --tb=short
    else
        cd "$SGLANG"
        HS_NATIVE_SDK="$DS_B089" TRITON_INTERPRET=1 python -B test/manual/mem_cache/test_hisparse_datasystem_cpu.py
    fi
)
```

**真实调用者与动态合批。** 在上述 CPU 回归后，用能运行的 CUDA/真实 Worker 组合重放相同请求槽、Top-K、层次和热槽状态。若模型形态无法运行，用实际 runtime 或 coordinator 加可复核轨迹，列出替身边界。只调用页源、直接 SDK 和完整模型分开报告。打印实际入口和调用线程，至少覆盖两请求两共享层全冷、全热、仅一请求缺行、请求重排、独立 indexer 和跨 64 行封页。vLLM 查 `test_decode_group_submits_only_misses_on_forward_thread`，SGLang 查 `test_two_requests_and_shared_layers_use_one_read` 与 `test_auto_separates_large_group_then_combines_partial_miss`。合层开启且数据可合并时，理想新增调用为 1、0、1。未合层时可能为 2、0、2。真实窗口拆分、严格校验回退和私有尾页分流必须用数据解释，不能硬套调用数。

- 单次 forward 维持 DS_NATIVE_READ_CONCURRENCY=1、HISPARSE_NATIVE_READ_SHARD_BYTES=0，先测固定 1、固定 4 和自适应。只在 D 端设置 HISPARSE_NATIVE_READ_GROUPS=0 / 1。配置 A 与第 3A.1 发起端一致。统计 profile_snapshot 的 read_native_group_calls / keys / ranges 和 native_read_stats 的 depth、credit_stalls、peak_chains，核对触发率。整对象、全热和映射旁路没有 group_calls 属正常情况。
- 再固定传输最优候选，逐项对比 HISPARSE_BATCH_SHARED_LAYERS=0 / 1 / auto，auto 的 HISPARSE_LAYER_BATCH_BYTES 分别用 65536、262144、1048576。记录 read_layer_auto_join / separate、read_layer_estimated_bytes、实际 read_scoped_multi_target_chunks、读量、拆批、当前层就绪和后续层等待。独立索引层作为不触发对照。关闭 host_cache、staged_cache，核实 scoped_reads 已开。若合层阻塞当前层，把当前层和后继层时延分别列出。
- SGLang 关闭 mapped_reader 与 HISPARSE_INDEXER_QUEUE，比较 HISPARSE_SGLANG_PLAN_BYTES=0 / 131072，小批和超过阈值的批都执行。另开队列验证旁路优先级。查 packed_plans、packed_input_bytes、compact_plans 和 D2H 次数，检查 64 位槽和源位置未被截断。vLLM 对照相同 Top-K 下 max(miss_count) 变化。用 CUDA events 和可用的系统跟踪分开主机建表、D2H、READ、H2D、可消费时刻、attention 与封页。全热还可能导出状态，不能写成无同步。
- 独立统计 B、有效请求数、每层 M、实际字节、区间、父键、端口和并发调用。检查调用线程是否真的重叠。不要从 copy stream、批大小、空 request_id、CQ 工作线程数或多个进程的总量推出同一会话并发。多进程和共享会话压力结果只能作为补充。严格回放摘要和故障恢复通过后，再将候选用于 10 GiB 及长尾诊断。

- 多层轨迹必须有相同索引组，至少两个请求、两个目标层，关闭额外 host_cache 和 staged_cache。vLLM 核对 prefetch_decode_group 和 group.followers，SGLang 核对 _prefetch_groups。对照 `HISPARSE_BATCH_SHARED_LAYERS=0/1`。记录 read_scoped_multi_target_chunks、read_scoped_multi_targets、read_staged_acquire_batches、read_staged_submit_batches、实际 READ 数、窗口拆分与每个目标字节。测试缺失后继页、无效行和交错目标。普通单层 Lab 不能证明多层触发。若模型缺失，在真实适配器上构造两层 C4 短轨迹，明确标记合成负载，保留复现脚本和补丁。
- `HISPARSE_ASYNC_SEAL_DEPTH=2/4`，`HISPARSE_ASYNC_SEAL_WORKERS=1/2`，确保私有尾页预算足够。单独制造 A 的慢提交，在 B 做前缀发布、P/D 交接或退出，核实 B 无需等无关的 A，B 的数据仍先封页再可见。检查第 63/64/65 和 127/128/129 步、seal_backpressure_waits、seal_backpressure_ns、seal_enqueue_ns、最终 drain、进程 CPU 和依赖授权释放。另做失败组，必须屏蔽错误并排空。正常场景延迟和故障注入结果分开。
- 最优组合需要与应用上一轮写入优化的单批方案同机对照。先按同一总缺行数变化请求数，再按每请求固定缺行数增加请求。真实读取在一个框架线程内往往已被合为一次，不能从多线程微测外推吞吐。分片只有净收益稳定时才保留。若代理增加 RPC 反而变慢，保持一次合批。最后重新执行 NR 映射和两次封页留出集。

### 4.3　SGLang 的 C4 私有预填充尾页与保留槽

使用本轮 SGLang 的 `TestHostOnload.test_c4_private_worker_replay`。先在同一解释器跑 CPU，具备设备再跑 CUDA。使用第 4 节生成并确认可用的 `FIELD_CONFIG`，仅限非持久专用 Worker。先选 `worker-lazy`，直读在授权验证后再测。示例每次给出一个路由和设备，现场更换时使用新目录。保留 `live_workers=true` 的证据。该测试注入缺行计划，经过真实 Coordinator、页源和 PageTransfer。使用同步时间戳分段，不能作为模型 TPOT 或 CUDA Graph 结果。

```bash
sg_c4_check() (
    local device=$1 cfg=$2 tag=$3
    [[ -s $cfg && ( $device == cpu || $device == cuda ) ]] || return 2
    export HISPARSE_DS_CONFIG="$cfg" HISPARSE_C4_DEVICE="$device" HISPARSE_C4_CYCLES=8
    export HISPARSE_READ_POLICY=exact HISPARSE_SCOPED_READS=1 HISPARSE_MERGE_TAILS=1
    export HISPARSE_PRIVATE_TAIL_BYTES=1048576 HISPARSE_ASYNC_SEAL_DEPTH=4
    export HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_ROWS_MIN=1 HISPARSE_NATIVE_INDEX=required
    export HISPARSE_PROFILE=1 HISPARSE_DS_MAP_REQUIRED=0 HISPARSE_DS_MAP_BYTES=0
    unset HISPARSE_TEST_ROWS_MEMORY
    mkdir -m 700 "$RUN/$tag"
    cd "$SGLANG"
    for fmt in native interleaved; do
        for policy in 00 10 01 11; do
            HISPARSE_C4_STORAGE=$fmt HISPARSE_SGLANG_C4_TAIL=${policy:0:1}                 HISPARSE_SGLANG_C4_SLOTS=${policy:1:1} python -B                 test/manual/mem_cache/test_hisparse_datasystem_cpu.py                 TestHostOnload.test_c4_private_worker_replay                 > "$RUN/$tag/$fmt-$policy.txt" 2>&1 || return 1
        done
    done
)
sg_c4_check cpu "$RUN/sglang-64-page-worker-lazy-compact.json" c4-private-worker-cpu
# 在 CUDA 环境中再执行
# sg_c4_check cuda "$RUN/sglang-64-page-worker-lazy-compact.json" c4-private-worker-cuda
```

每轮 4 请求、每请求 767 token，191 条压缩历史行，在 192 行边界封页并追加。单独核对 `prefill_ns / seal_submit_ns / seal_drain_ns / append_ns / swap_ns / boundary_ns / retire_ns`，尾池使用峰值、预填充尾页读回字节、`c4_slot_hits / c4_slot_fetch_batches`、首次依赖读、最后清空。先正序筛，再倒序并扩展样本。预算不足、请求复用、重新分配槽、失败清理必须通过。此处固定 lazy，不执行调度器分流或 P/D 交接，不能替代真实 GPU top-k 与冷读回授实验。samples 剔除一次预热，累计计数含预热。8 轮只看功能与阶段成本，不据此宣称 p99。槽缓存命中仅消除该槽的查询。不得声称已取消所有 CPU/GPU 同步。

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

**物理口与并行提交部分按以下三轮补齐。** 第一轮针对同窗双端物理流量和实际承载能力，排查设备选择、EID 和软件分流。第二轮固定总在途和核数，按地址分布、派发和完成剖析优化每 WR 周期。第三轮按瓶颈对比有序预取、READ 合并或 B 端 WRITE，并回到两框架验证最终就绪 p99。优先级由实测调整。同一假设只动一个变量。未通过前置验证的路径跳过并给出反证。

历史对照可按以下顺序补做。第一轮按事件模式 2/3 定位登记、轮询、回收和跨核唤醒。第二轮以胜出的完成路径对照布局和相邻区间，确认热点和写读回本。第三轮根据剩余关键路径选择代理排队、跨请求并行分片、写回队列或封页同步中的一项，先做反证再修改。以同样的计数和 CPU 预算重测，保留失败负例。不得牺牲授权、校验、租约、逐 WR 错误可见性或超时隔离。若读侧收益仅来自增加轮询核，需按每请求 CPU 和全机吞吐一并评判。

每项保留一行执行索引，列明轮次、顺序、独立实例标识、配置摘要、采样开关、样本数、源码与补丁摘要、原始数据文件名和判定。正式配对用 `archive_rows.py` 输出，保留 `amortization` 和 `access`。大组按试验汇总和每批归一值分别存，禁止把空字段填零、把 `p99(B−A)` 当作 `p99(B)−p99(A)`、把轮次合计当单步。诊断保留每组最慢 5 步、固定种子的普通步与对应系统时间窗。补丁只用脱敏文本 diff，保留重放步骤。

**本轮同时核对计时单位、聚合字段层级、post 与 WR 的数量关系。** 逐步原始列统一用整数 ns，转成摘要时注明单位，禁止把已换算为 ms 的数字标成微秒。按 step 和 shape 验证代理 `rpc_calls`、热态 `binds`、`wrs==completed`。矩阵六个形状，不使用手工推断的 `8×cycles`。只用全量样本计算分位数，单列每一顺序、每形状分母和失败数。交付本机目录内附聚合脚本或最短可执行复算方法。

逐轮按证据排序。先对照 A 与 D 的提交 CPU、事件登记与回收、代理慢步和完成通知，再检查 D 端计划、窗口准入、真实 GPU 等待和封页竞争。普通步、触冷、新封页、写入回授、首次 P/D 和最终 drain 分列。记录相同 trace 下未改版、每个独立改动和累积最佳组合，不能用新旧不同输入或接口切换充当代码提升。保留失败和无效改动的反例。对最佳组合从干净检出顺序应用纯文本补丁，重跑故障与留出组，核对无额外 RPC、授权扩大、错误发布或回收泄漏。

本轮分别回答 A 提交慢在 CPU 还是失调度、代理 indexed 慢步集中在哪一段、交错页净收益能否覆盖写入和交接。按第 2J.3 节的迭代要求验证主要变量。禁止为了改善数据改写替身、放宽授权或取消排空。以下脚本将两种格式的正式配对汇总为每组 12 行，保留正确计数层级，拒绝无法解释的链上限或完成数。另留慢步与普通步的原始摘录，记录本机全量输入、时间轴与选择规则。

```bash
python -B "$PD/archive_rows.py" "$RUN/layout-time-worker" --require-512 > "$RUN/layout-compact-summary.jsonl"
python -B "$PD/archive_rows.py" "$RUN/rows-index-timing-worker" --require-512 > "$RUN/index-compact-summary.jsonl"
```


0. 先核对每个进程的二进制与计数。分别记录 P、D、A Worker、B Worker、Master 的 CPU 秒与总时间。用 B 的 VerifyCommit、哈希函数调用栈、Get 请求按键种类的计数、memcpy 体量和内存带宽交叉验证。commit_bind_created_bytes 统计成功安装的授权，不能排除失败尝试发生过扫描。客户端计数下降而 B 的 CPU 同量上升，不能算系统级节省。每轮只改一个明确变量，重复使用完整正确性与干净配对脚本。
1. 优先按同机配对的绝对耗时排序。写入阶段先分离页摘要、父对象摘要、普通确认、窗口拷贝与 Set。交接分离角色装配和排序、索引字节、回执检查、保活、PREPARE、恢复 Indexer 和本地重叠校验。检查压缩后是否仍由 Python entries、Page 对象或物理授权主导。对于稳态读，检查预绑把多少耗时移入准入、封页回授是否减少读回、目的窗口是否重复注册、Client 发布与 READ 共用会话锁的等待、增量回收是否阻塞下一步。用同一进程相对单调时间关联 request、step、layer 和读取批号。分别统计 p50、p95、p99、最大值、样本数、每次配对差值及分布。按 `sum(gather_host_ns)/sum(ready_ns)` 计算阶段占比。不要把子阶段再加到父阶段。区分写回、计划、查表、bind、RPC、提交、CQ 等待、拆包、注册、GPU 提交与等待、attention 和回收。聚合计数无法给出逐步 p99，必要时在独立诊断版增加有界事件记录。
2. 将纯计时与采样分开。对最优组和退化组分别用 `perf stat` 记录 cycles、instructions、context-switches、cpu-migrations、page-faults、cache-misses。用 `perf record -g`、`report` 和 `annotate` 查热点函数与指令。根据现场权限选用 Arm SPE 采样访存、BPF/ftrace 关联 sched_switch、sched_wakeup、futex 和系统调用。分别采集推理进程、A/B Worker 和 CQ 线程的 on/off CPU、运行队列、NUMA、IRQ、CPU 迁移。GPU 用 CUDA Event 或可用时间线核验 copy、等待与计算重叠。标明采样扰动、权限、缺失指标与替代证据。
3. 至少尝试三轮有证据支持的独立实验，或记录无进一步收益、硬件或时间限制。每轮先写假设、反证指标、控制变量，再在隔离分支改代码和补测试。正确性、丢包/故障、资源释放通过后再用独立样本配对复测。收益超过波动且无显著退化才保留。回退无效修改但保留负结果和补丁。最终在干净基线依次应用入选补丁，以未参与调参的轨迹和请求数复验，比较初始与最终组合。禁止向远端推送。
4. 仅在现场本地归档。禁止向外传文件、上传日志或补丁，禁止提交 GitHub/GitCode。交付目录不超过 50 个纯文本文件，每个不超过 5,000 行。禁止二进制、压缩或编码包装、perf.data、密钥、内部地址、票据、裸指针和原始业务内容。不要直接复制运行目录。仅汇总文本，删除配置和原始路径，将多个运行的摘要合并为 JSONL。保留脱敏环境与版本、命令、开关、执行顺序、测试矩阵、逐组样本分母、摘要校验、分位数、分段计数、代表性逐步数据、最慢步骤及邻近窗口、热点原文摘录、负结果、补丁及基线 SHA、应用顺序、干净复测结果和文件摘要清单。原始大文件只留现场受控工作区。记录筛选算法与丢弃数，不能只交平均值或只留最快一组。
5. 交付一份可读的索引，按“NR 复现、P/D 与授权、HSP3/HSP4、提交、单线程变负载、同会话并发、共享层与封页、真实框架、故障、优化”标识每项证据、版本、复现命令、未测条件和失败原因。每组保留时间范围、轮次、样本数、关键计数差值、给定分位数附近的代表样本和最慢步骤。分开存放保留与回滚补丁、编译测试命令和复测结果。输出精简后核查文件数、行数、敏感字段和可重放性。
6. 最后给出可复核的结论。哪些流程已经在 B089 真机生效，哪些仅在模拟中通过，哪些未运行。解释剩余 RPC、注册、复制、同步与长尾的具体调用点。给出每项改动对时延、CPU、读放大和内存的净影响，列出继续推进或回退的依据。
