# 现场 Agent v4 · 验证 DataSystem 原内存单边 READ，完成性能对照和优化迭代

你负责在 hisparse-lab 现有测试环境独立完成可行性验证、真实性核验、多步回放、性能剖析、代码优化、配对复测和归档。请直接执行，遇到某一能力缺失继续其他独立组。使用新会话和独立工作目录。先确认旧任务已结束并排空，禁止中断既有实验。无需历史会话。

A 为挂 GPU 的消费端，B 为持有不可变 C4 页的 DataSystem owner。目标是降低 A 无法驻留全量 KV 时的持续 decode p99、B CPU 和内存开销。A 准入一次，复用本地元数据与已导入段，按真实缺行发 READ 到 A 的 CUDA 可访问 DRAM，然后消费到 HBM。新版本另做授权与撤销。本轮只测 staged，禁止用 RH2D 或整页暖副本代替。先读[设计和计数定义](lab-pool-read.md)、[本机验证边界](lab-pool-validation.json)和[归档 02](lab-archive02.md)。归档 02 的 795.61 µs 是固定第二步、同机 owner、未走 Worker 的 wall p99。它不能用作跨机目标。

分别检验三件事。第一，B 在独立授权进程中能否直接注册 DS 的原始 SHM，而无需复制到 arena。第二，比较 arena WRITE 与 arena READ，量化按批通知和不同 WR 数的综合影响。第三，保持 READ 不变，比较 arena 与 pool 的准入、增量版本、稳定期和峰值内存。允许得到零收益或负收益。不得以控制调用或源复制计数为零推断物理性能。

## 1　范围与准备

- 仅用授权的隔离测试资源。仅通过 HTTPS 拉取公开源码，禁止向外发送任何文件、日志、补丁或数据，禁止 push、提 PR、上传、外部符号查询。不要覆盖他人的未提交修改，不要修改共享驱动、固件、全局网络或生产服务。测试数据、凭据、设备地址和完整跟踪留在现场受控目录。
- 新目录用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b "$branch" "$https_url" "$dir"`。复用已有检出时，按下列仓库和分支设置变量，用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$dir" fetch --no-recurse-submodules "$https_url" "$branch"`，无需改写原有远端。核对固定提交并另建干净工作树。不要在 URL 中嵌入凭据。
- 先读 [Worker 与流水设计](lab-worker-pipeline.md)、[上轮证据复算](lab-archive-01.md)、[原环境](lab-environment.md)、[SDK 与系统分析](lab-staged-field.md)以及[剖析方法](lab-profile.md)。使用 Lab 原记录定位环境，逐项核实两端实际版本。原环境曾使用 aarch64、4090 D、SM89、Torch 2.7.1/CUDA 12.6。IP、NUMA、设备、EID、网络模式、DataSystem Worker ID 全部重新探测，只在现场使用。
- 核心仓库 `https://github.com/bitianyuan123/onload_tests.git`，拉取 `codex/hisparse-lab-pool-read` 到两端独立目录，保留随附文档。固定实现 `694b911cce6a362fc3266b0570b03e7892d77326`，A、B 实现须一致。旧 v3 的 `66a6b87` 只作历史对照，禁止再叠加现场旧补丁。
- 参考源码为 `https://gitcode.com/weixin_43325008/hisparse-lab.git` 的 `feat/hisparse-ds-4090d`，固定 `45fe4a1ccdae192987f0ef3e867b910e5b80cce5`。vLLM 为 `https://github.com/bitianyuan123/vllm.git` 的 `codex/hisparse-r9-compat`，固定 `31c9d6cc8950172e767c019109c39cbb39944166`。大仓库可复用符合提交的干净检出。
- 从 `https://github.com/bitianyuan123/yuanrong-datasystem.git` 拉取 `codex/hisparse-pool-read-b089` 固定 `a6a85130efbbafa4f3455691986e394bf471041f`。可另建 `codex/hisparse-pool-read-mainline` 固定 `a752d93c62b68345120607ee5621987c4ad1583e` 复验。每版独立使用配套的 Worker、客户端、Python SDK 和原生扩展，在两端按该分支的构建说明构建安装。核实 `yr.datasystem.hisparse.__file__`、`ReadLease.shm_region` 和实际加载的原生库及摘要，多版本不能混用。旧 wheel 缺 `_ShmRegion`。先执行分支的 `tests/python/test_hisparse.py` 及隔离实例的 `TestKVClientMethods.test_hisparse_shm_region`，实物验收依赖后面的 probe。
- 建立独立的两 Worker 集群，A、B 都用过往验证过的隔离端口、鉴权和容量预算。`DS_BASE` 指向本机 0600 私有 JSON，含 `local.host/port`、`owner.host/port`、可选 `client_options_file`。A 配 local=A、owner=B。B 的授权进程按 owner=B 打开本机 SDK。去掉 host_cache、RH2D、其他插件配置。先用原环境指南核实 A_ID、B_ID、B 独占放置、A 读写、删除及常规 URMA 状态。
- 早期 B131 现场 RM/CTP 成功，RTP 导入失败，借用只读视图注册失败。当前基线先在两端显式设 CTP 和 arena，重新编译，勿再应用旧的 CTP 或 fast-scatter 补丁。A 端发 READ 或 B 端发 WRITE。DataSystem 自身 `enable_urma` 只影响原有通信路径。单看它或只看 `urma_perftest` 成功均不能证明新代码已上网。先确认真实加载的 liburma、UDMA provider、内核和固件，设备是否单口或 bond，直接节点之间实际可用的 TP 模式。若仅支持其他 TP，先运行同等方向合法的独立探针，按对应 UMDK 版本和本地源码做独立适配、保存差异并重新验证。禁止把 TCP 数据回包伪装为 URMA。

本次只准使用专用、物理数据隔离且整个注册范围属于同一信任域的 Worker。`pool_isolated=true` 是人工部署确认，不能提供对象间隔离。段可读范围也覆盖相邻数据和未来复用的槽。无隔离条件时将 pool 标为 BLOCKED，仍可完成原路径测量。不外发任何文件，禁止调高共享服务权限、解除只读保护或复用 Worker 的广权限 token。

## 2　两端构建、权限和配置

在 A、B 各自的 Bash 环境定义 `PRIVATE, LAB_ROOT, PY, DS_BASE, URMA_INCLUDE, URMA_LIBRARY`，A 另定义 `LAB, VLLM, A_ID, B_ID, RESOLVER_LIB, ATTENTION_LIB`，B 也要有 `B_ID`。`PRIVATE` 使用本次专属绝对路径。`PY` 为安装了对应 SDK、NumPy 的解释器，A 还需要可用 PyTorch CUDA 环境。`URMA_INCLUDE` 直接包含 `urma_api.h`，`URMA_LIBRARY` 为真实库绝对路径。

```bash
set -euo pipefail
umask 077
cd "$LAB_ROOT"
base=694b911cce6a362fc3266b0570b03e7892d77326
git merge-base --is-ancestor "$base" HEAD
git diff --exit-code "$base" HEAD -- hisparse_onload onload_tests patches
mkdir -p "$PRIVATE"
git rev-parse HEAD > "$PRIVATE/base.commit"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" PYTHONDONTWRITEBYTECODE=1 DEBUGINFOD_URLS=""
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_UMDK_INCLUDE_DIR="$URMA_INCLUDE" HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE"
unset HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_PRIVATE_DATA_RECEIPT
unset HISPARSE_LAB_LEASE_BYTES HISPARSE_LAB_LEASE_RESERVE_BYTES HISPARSE_LAB_RANGE_CACHE_BYTES
unset HISPARSE_LAB_HOIST_SHAPE HISPARSE_LAB_MULTI_OMP HISPARSE_LAB_FUSED_TILES HISPARSE_LAB_LOCAL_BINDINGS HISPARSE_LAB_FUSE_H2D
unset HISPARSE_LAB_PLAN HISPARSE_LAB_SLOW_SCATTER HISPARSE_LAB_REUSE_ATTENTION
unset HISPARSE_LAB_MAPPED_GATHER HISPARSE_STAGED_CACHE_BYTES HISPARSE_READ_PROMOTE_RANGES
export HISPARSE_MAP_HOST=0 HISPARSE_PACK_REUSE_BYTES=0 HISPARSE_PACK_MAX_COPIES=0
bash onload_tests/lab_urma_check.sh
# A 设 WITH_CUDA=ON，B 设 WITH_CUDA=OFF
cmake -S hisparse_onload/native -B "$PRIVATE/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DHISPARSE_WITH_CUDA="${WITH_CUDA:?}" \
  -DHISPARSE_WITH_LAB_PLAN="$WITH_CUDA" -DPython3_EXECUTABLE="$PY" -DCMAKE_CUDA_ARCHITECTURES=89 \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$PRIVATE/build" --parallel 2
export PYTHONPATH="$PRIVATE/build:$PYTHONPATH"
ctest --test-dir "$PRIVATE/build" --output-on-failure
export URMA_SO="$PRIVATE/build/libhisparse_urma_writes.so"
export HISPARSE_OPS_LIBRARY="$PRIVATE/build/libhisparse_copy.so"
ldd "$URMA_SO"
sha256sum "$URMA_SO" "$HISPARSE_OPS_LIBRARY" "$URMA_LIBRARY"
nm -D "$URMA_SO" | grep ' T hso_lab_'
```

A 按前述环境文档构建或核验 Lab 原始 GPU resolver、SM89 attention 和 GPU 序号。运行 `export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"`，再执行 `"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py`。CPU 模拟探针只验证软件逻辑。不要在现场服务进程加载任何测试替身。若使用容器，先确认内存锁定额度、设备可见性和 NUMA 位置。

**控制通道**　用现场允许的测试 CA 和双向 TLS 证书，A 校验 B 的 DNS 或 IP SAN，两端分别校验对端叶证书 DER SHA-256。只在现场交换允许的公有证书和指纹。私钥不离开各自节点。可用 `openssl x509 -in "$PEER_CERT" -outform DER | sha256sum` 取得小写十六进制指纹。没有获准证书时按现场授权流程配置测试专用证书，不关闭鉴权。只在隔离测试网监听，不使用未加密控制通道。

各端生成独立 0600 JSON，分别放在 `DIRECT_A` 和 `DIRECT_B`。以下为字段模板，替换本地路径、合法端口和实际索引。两端 host 为 B 的专用控制地址。设备名、EID 索引、库路径、证书和指纹各端不同。`owner_id` 使用 B 实际 Worker ID。先按平台资料及小范围实机探针确认 DMA 主存一致性，才允许设 `coherent_host=true`。不具备该条件时停止该组合并记录缺少的同步操作。

```json
{
  "host": "<B-control-address>",
  "port": 25481,
  "server_name": "<B-certificate-SAN>",
  "certificate": "<local-certificate.pem>",
  "private_key": "<local-key.pem>",
  "ca": "<test-CA.pem>",
  "peer_certificate_sha256": "<peer-leaf-64-hex>",
  "owner_id": "<B-worker-id>",
  "device": "<local-UDMA-device>",
  "eid_index": 0,
  "library": "<absolute-path-to-libhisparse_urma_writes.so>",
  "coherent_host": true,
  "source": "arena",
  "tp_type": "ctp",
  "compact_io": true,
  "max_pages": 96,
  "slab_bytes": 1048576,
  "depth": 64,
  "chain": 16,
  "cq_batch": 16,
  "max_sge": 6,
  "timeout_ms": 5000,
  "control_timeout_s": 900
}
```

arena 和 borrow 用协议 2，pool 用协议 3。两端的 `source, tp_type, compact_io, max_pages, slab_bytes, depth, chain, cq_batch, max_sge, timeout_ms` 以及 pool 的三个字段完全一致。`control_timeout_s` 覆盖无控制请求的长读和性能采样停顿。`slab_bytes` 按运行机 OS 页对齐。B131 曾出现逐对象 borrow 注册失败，不能预判全段或窗口会成功。

在 A、B 分别从本端 arena 模板创建独立的 `DIRECT_POOL_A` 和 `DIRECT_POOL_B`，保留各端身份、库、拓扑和队列参数。两份新 JSON 对应的监听端口一致，且与 arena 不同。设 `SRC_JSON, DST_JSON, POOL_PORT, POOL_BYTES, CHUNK_BYTES`。先核实设备登记能力、CGroup、MemAvailable、memlock、NUMA 和允许的总预算。下方只生成配置，不会自行证明隔离。优先以可承受的 2 MiB 窗口验证，预算不足先收窄范围。不要照搬开发机 mock 的大额度。

```bash
"$PY" -B - "$SRC_JSON" "$DST_JSON" "$POOL_PORT" "$POOL_BYTES" "$CHUNK_BYTES" <<'PY'
import json,sys,os
from hisparse_onload.lab_direct import settings
src,dst,port,limit,chunk=sys.argv[1:]
cfg=json.load(open(src))
assert cfg["source"]=="arena" and cfg["port"]!=int(port) and 0<int(port)<65536
cfg.update(source="pool",port=int(port),pool_isolated=True,pool_bytes=int(limit),pool_chunk_bytes=int(chunk))
assert settings(cfg)["version"]==3
with os.fdopen(os.open(dst,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as output:
    json.dump(cfg,output)
PY
```

## 3　逐级准入

先测 arena READ，再测 pool READ，最后单独测 arena WRITE 对照。A、B 各用以下函数，逐项匹配 `cfg` 和 `mode`。先在 B 运行 `owner_one arena-read "$DIRECT_B" 1`。等待 LISTENING，再在 A 运行 `probe_one arena-read "$DIRECT_A" read`。同法用 `DIRECT_POOL_B/DIRECT_POOL_A` 对应标签 pool-read，最后用 `DIRECT_B/DIRECT_A` 对应 arena-write 和 write。每次检查退出状态和 DRAINED，保留最初失败记录。

```bash
# B
owner_one() {
    local label=$1 cfg=$2 n=$3
    "$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --direct-config "$cfg" \
        --sessions "$n" 2>&1 | tee "$PRIVATE/owner-$label.log"
}
# A
probe_one() {
    local label=$1 cfg=$2 mode=$3
    "$PY" -B -m onload_tests.lab_direct_probe --mode "$mode" --iterations 16 \
        --config "$DS_BASE" --direct-config "$cfg" --owner-id "$B_ID" > "$PRIVATE/probe-$label.json"
}
```

1. 每次 probe 要求 VERIFIED、49 次传输、4 个对象回收，WR=CQE，`direct_closed=1`，`direct_entries=0`。48 次稳定批 READ 的 `steady_control_calls=0`，旧 WRITE 为 48。核对非连续多段、有序字节、跨版本替换与旧票据拒绝。pool 额外检查 `source=pool`、`direct_source_copy_bytes=0`、`direct_arena_capacity_bytes=0`、段长度合规、`imports=owner_registrations`、重复读无新增导入、关闭后 `direct_pool_live_bytes=0`。旧 arena 仍需计复制。
2. 若失败，先区分 SDK 真实 SHM 不可用、放置、预算、VMA 对齐或权限、provider 注册、导入、投递、可见性、回收。记录阶段、errno、设备能力、长度与对齐分布、页大小、VMA 权限类型、锁页用量和 memlock、DS 原生 URMA 开关。errno 缺失时 EIO 可能只是兜底。用专用合成映射分别对照匿名内存、同权限 SHM、borrow、pool，逐项改变一个变量。先检查授权和内存余量，再决定是否能测整段。`POOL_LIMIT` 为软件预检，增量对象跨越已注册窗口边界也会拒绝。禁止越界扩展、在同一会话绕过限制、暗中切回复制或把拒绝改为通过。若 provider 需要 Worker 内的专用只读导出服务，记录最小复现和所需接口，现有实现没有导出原生 Worker 的 MR。
3. 模拟覆盖批量部分接收、错误 CQE、乱序、超时、解除注册失败、错版本、重复 ticket 和 GPU 未完成。实机只在授权的专用实例、安全且可恢复的方式下注入。出现 `QUARANTINED`、未知 DMA、不可确认释放、错误行、越界、短完成或进程异常即停止对应组。先阻止新提交，确认两端旧连接与在途访问已排空或依现场规程隔离设备，再清理资源。禁止根据 TTL、网络断开、进程消失或某个成功 CQE 推定整组安全。不得直接杀掉仍保护在途缓冲的 owner。
4. 真实设备流量要分别给出 READ 和 WRITE 证据，采集空窗、A/B 物理端口或 bond 汇总、连接建立、WR、post、CQE、错误数、回退及可见性。`physical_urma_verified=null` 表示工具无法独立证明物理链路。不得自行把该字段改为 true 充当证据。

## 4　Worker 真实路径与实验编排

**先做准入，后跑长测。** 本轮代码用 Lab 的 HS-074 清单提取和装配 vLLM Worker 源码，调用真实注册、镜像、换入、V4 解码方法，使用 HS-083 的单请求单层调度夹具。HS-023 提供两组选择，回放扩展到 128 步。单独记录这个边界。禁止将它写成在线服务、128 组独立请求、真实模型吞吐、TTFT 或 TPOT。禁止在任何计分组使用未来 TopK。若现场具备独立的在线输入，在通过主矩阵后另表验证。

A 在环境指南中只执行原始 resolver 和 decode 库的构建部分，确认 resolver 同目录有匹配的 `build.json`。保持第 2 节新建的 `HISPARSE_OPS_LIBRARY`，不要被旧环境脚本覆盖。A 定义以下变量和函数。`campaign` 的第一个参数是唯一目录名。每次先用 `schedule` 查看 `owner_sessions`，不创建实验目录。

```bash
export LAB VLLM A_ID B_ID DS_BASE RESOLVER_LIB ATTENTION_LIB DIRECT_A
export HISPARSE_LAB_PLAN=native HISPARSE_LAB_REUSE_ATTENTION=0
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
"$PY" -B -c 'import _hisparse_c4_plan, torch; assert torch.cuda.get_device_capability() == (8,9)'
"$PY" -B -m onload_tests.exact_interval_probe --config "$DS_BASE" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$PRIVATE/exact-check.json"
campaign() {
    local label=$1
    shift
    "$PY" -B -m onload_tests.lab_campaign --out "$PRIVATE/$label" "$@"
}
schedule() {
    local label=$1
    shift
    campaign "$label" --dry-run "$@"
}
export DIRECT_POOL_A
smoke=(--steps 8 --rounds 1 --diagnose --cases hbm native pinned local read pool-read write)
schedule smoke "${smoke[@]}"
```

使用 dry-run 输出的 `owner_sessions_by_config` 分别安排授权进程。例中 B 开两个独立终端，分别运行 `owner_one smoke-arena "$DIRECT_B" 2` 和 `owner_one smoke-pool "$DIRECT_POOL_B" 1`。均显示 LISTENING 后，A 运行 `campaign smoke "${smoke[@]}"`。每轮都先 schedule 再运行。`DIRECT_A` 对应 B 的 arena，`DIRECT_POOL_A` 对应 B 的 pool。不同配置用不同端口和服务实例，各自按清单计数。失败后先安全排空并保留残缺轮，用新目录重做完整配对。阻塞组单列原因，剩余组重建清单。

**每轮检查以下条件。**

1. `summary.json` 全部 VERIFIED，逐条复算 `steps.jsonl`，各组输入、输出和轨迹指纹一致。CUDA 证据包括 `resolver=lab_cuda`、`attention=lab_sm89`、两份库摘要、`worker.attention=flashinfer_sm89_cuda`。检查加载来源，不能跳过源码校验、字节校验、最新槽、值/scale/padding、标签、LRU、guard 或 attention 相等检查。
2. DataSystem 组必须 `worker_class=HiSparseConnectorWorker`，`registered/shared_store/host_meta/closed=true`，9 个热页。正常 128 步有 40 次 mirror、161 次 swap、128 次热区 attention。`hbm/native/pinned/mapped` 只使用 V4 回放，DataSystem 注册和回调计数应空。先核验第 2 步 108 行 / 28 页。第 1 步普通缺行 511，最新行 1。128 步共 14,134 行，8,254,256 B。
3. `local` 全量借读一次历史工作集，检查本机副本、64 个初始租约、`direct_local_copy_bytes`、SDK 窗口峰值和释放。`read/pool-read/write` 初始、就绪、结束三个 A 副本检查均为 0。直连数据批均无新 SDK 借读、物化或 prepare。诊断轮复核 `client.jsonl` 和 `read_native_calls`，无采样时不能凭 `sdk_reads=0` 下结论。WRITE 控制次数等于传输批次，READ 为 0。验证 WR=CQE、字节和实际调用方、A/B 都有匹配流量证据。网络方向必须为 B 数据到 A 主存。
4. 异步组检查 `direct_slot_completions` 与传输批次数、旧版本拒绝、事件未完成时槽不覆盖。结束时窗口、活动槽、授权和回收残留均为 0。每个 DS 版本核查数据、意图、回执三个键，128 步同步及逐行后台提交共 288 键，每 4 行一次 216 键，结束时一次 195 键。`acknowledged=32`。检查 B 的 DRAINED 数和健康状态。`--steps 8` 只有两次追加，按实际步数折算。
5. 先在替身注入乱序、部分接受、超时、旧 ticket、坏版本、异步异常、错误槽及回收失败，核对错误阻断 attention。实机负向测试按第 3 节的隔离要求。检查源码和配置的一致性后再进入性能矩阵。
6. 对 `pool-read` 同时核验远端放置、无 A 副本、无静默降级、`direct_options.version=3`，三次快照的段、对象、槽和计费字节。已授权读期间，应用无新 metadata RPC、SDK acquire、prepare、retire 或注册。用 A 与 B 请求计数、SDK trace、控制通道字节和调用栈复核。热读的零控制调用不含新版本、写回和结束释放。逐行同步提交的 128 步应看到 64 个初始页及 32 个追加版本，含准入共 33 次 prepare，31 次显式 retire，最后关闭释放余下内容。私有尾页时间表不同，分开核算。
7. 叠加证据确认实际数据流。固定路径、相同时钟窗，采集 A、B 空闲、纯控制和工作负载时的设备统计、错误计数和方向。READ 请求从 A 到 B，主载荷从 B 到 A，A 应观测到收包和主存写入，B 应观测到发包及内存读取。bond 只能归因到可见层级。`physical_urma_verified=null` 原样保留。另表写出物理证据和置信度。不得将模拟库、TCP 数据回包、A 暖副本或同机 loopback 算作跨机成功。

## 5　实验顺序、正确性与计分

本机相同 128 步轨迹下，arena WRITE exact 为 4,103 WR，pool READ exact 为 23,975 WR，pool READ adaptive 为 16,810 WR。它们是模拟计数。实机先核对差异，再判断控制节省能否覆盖额外的 post、poll 和访问不连续成本。

按顺序执行所有具备条件的组。先以 1～2 轮筛选，正式配对至少 8 轮独立进程，顺序交替，保留原始失败。每次给唯一标签做 dry-run，按配置启 owner，再从 A 执行对应 campaign。不同轮次不得重用结果目录。避免在正式计分组启用诊断、强制同步或系统 profiler。

```bash
core=(hbm native pinned local read pool-read write)
fixed=(--sequence second --iterations 1024 --warmup 32 --cases "${core[@]}" mapped)
decode=(--steps 128 --cases "${core[@]}" mapped)
notify=(--steps 128 --rounds 8 --cases write read)
source_fixed=(--sequence second --iterations 1024 --warmup 32 --rounds 8 --cases read --ablate source)
source=(--steps 128 --rounds 8 --cases read --ablate source)
sdk=(--steps 128 --cases local local-page-2 local-page-28 local-exact-2 local-exact-28
     remote-page-2 remote-page-28 remote-exact-2 remote-exact-28 read pool-read)
policies=(--steps 128 --cases local local-adaptive local-scale-span pool-read pool-read-adaptive pool-read-scale-span)
pipe=(--steps 128 --tile-pages 8 --cases pool-read pool-read-event pool-read-tiles local local-event local-tiles)
tails=(--steps 128 --cases pool-read pool-read-async pool-read-checkpoints pool-read-private
       local local-async local-checkpoints local-private)
gpu=(--steps 128 --cases native pinned mapped local local-mapped pool-read pool-read-mapped)
final=(--steps 128 --rounds 8 --cases hbm native pinned local read pool-read write)
schedule fixed "${fixed[@]}"
# 对照 owner_sessions_by_config 启动服务后
campaign fixed "${fixed[@]}"
```

`notify` 固定 arena，比较原 WRITE 与 READ，拆出 WR/SGE 数变化，不把所有差值都归给 RPC。`source_fixed` 和 `source` 必须在相同 owner、库、端口以外的同一传输配置、同一队列深度、策略、尾页语义及轨迹下比较 arena READ 和 pool READ。`--ablate source` 以 `DIRECT_A` 为 control，以 `DIRECT_POOL_A` 为 candidate，各需 8 次 owner 会话。以 `--cases read-event` 或 `read-tiles` 单独复验获益组合。报告 B 初始 2,396,160 B 和逐行同步增量 1,198,080 B 的 arena 源复制是否消失，单独核算 B 的对象占用、映射范围与页锁定，不能直接等同物理节省。

### 窗口和放置

1. 先测 512 KiB、2 MiB 和可承受的更大窗口，核对 OS 页大小。每次另建配置及目录，固定同一预算和其余开关，各自与 arena 配对。开发机两 Worker 的模拟例子中，16 个段的 512 KiB 窗口合计 8 MiB，2 MiB 窗口合计 32 MiB。整段共约 2.56 GiB，2 GiB 的预算预检被拒绝。真实环境因分配和进程不同可能差异很大，切勿按对象数估算可安全锁定的内存。
2. 仅在获准且能安全容纳全部映射时，另测整段与窗口。A 的 `DIRECT_POOL_A` 改指全段专用配置 `pool_chunk_bytes=0`，`DIRECT_CHUNK_A` 指窗口配置，B 分别使用 `DIRECT_POOL_B`、`DIRECT_CHUNK_B`。两对端口不同且预算相等。执行下方命令。若无条件，保留预算拒绝证据，跳过整段。之后恢复窗口配置。
3. 可用同机端点时，A 上另建 `DIRECT_LOOP`、`DIRECT_LOOP_POOL`，分别对应 arena 和 pool，授权进程用各自独立证书、端口及配置，`owner_id=A_ID`。仍保留 `DS_BASE.local=A,owner=B`。在 A 用 `lab_direct_owner --local-owner` 和相应 owner JSON 启动两个实例，各自按清单设置 `--sessions`。同机路径、未走 URMA 的 `local`、跨机路径分表。不要将同机 owner 解释为双机链路。

```bash
# A，可选项，先导出本组现场配置路径
export DIRECT_CHUNK_A DIRECT_LOOP DIRECT_LOOP_POOL
window=(--steps 128 --rounds 8 --cases pool-read --ablate pool-chunk)
samehost=(--steps 128 --rounds 8 --cases loop-read --ablate source)
schedule window "${window[@]}"
# 仅在全段与窗口各自的 B 实例就绪后运行
campaign window "${window[@]}"
schedule samehost "${samehost[@]}"
# 仅在 A 上两个同机 owner 就绪后运行
campaign samehost "${samehost[@]}"
```

- 首先完成 `fixed` 和 `decode`。两种序列各做一轮 `--diagnose` 以及一轮 `--diagnose --fence` 对照。示例为 `schedule decode-diag "${decode[@]}" --diagnose`，在 B 准备好后运行 `campaign decode-diag "${decode[@]}" --diagnose`。必要时以 `lab_staged` 直接去掉 `--worker` 做 SourceLayer 消融，独立统计 Worker 代价，不能和主组拼为同一对。
- `sdk` 对比逐批 acquire 宽度 2 和 28，检查本地 SHM、远端放置和 A 暖副本。远端整页可能首次物化到 A，分类标记冷读、热读。额外测 `--arm lease` 并扫窗口、准入与 TTL 行为时，以 [已有对照](lab-staged-field.md)为准，未实现的过期机制不得当成实测能力。`local` 预留 68 页，与有限缓存和完全驻留分组报告。记录锁页内存、实际 RSS/PSS、DS 被租约固定字节、B arena、显存和 GPU 参考副本，避免以 CPU 或内存放大换取表面收益。
- `policies` 先对比 exact、adaptive 和 scale-span。`--policy adaptive` 可用于未指定策略的组，不要把同名策略重复当独立样本。预算改变请对 `lab_staged --direct-policy adaptive --overread-bps N` 做单变量扫描。分开报告实际请求、唯一字节、传输字节、额外字节、WR、SGE、post、CQE、每次非空 poll 完成数、空轮询和拍平后的带宽。不要从 post 次数推断硬件 doorbell。
- `pipe` 先比较 sync/event/tiled，再扫 `--tile-pages 2/4/8/16/28`。同一输入同一 stream 验证上一片 GPU 读取与下一片 pack 或 URMA 的时间线，判断是否真的重叠。WRITE 每片会新发一次控制请求，确认收益能覆盖额外往返。带宽、空轮询、CQ 压力有证据时才改变链长、队深、CQ 批量、SGE 上限。检查提供者真实有效上限。
- `tails` 的 `-async` 每次 C4 追加都提交不可变快照，`-checkpoints` 每 4 行一次，`-private` 只在最后一次。分开比较相同提交数与减少提交数的结果。报告版本数、提交 CPU、能隐藏的时间、前台等待、旧对象释放、结束排空，以及崩溃后可恢复到哪个已确认版本。不得把减少封页次数的收益当成等可靠性下的异步加速。
- `gpu` 比较 DRAM 到 HBM 的实际开销。`-mapped` 必须有 `mapped_confirmed=true` 和真实映射证据。用 `HISPARSE_LAB_REUSE_ATTENTION=0/1` 各自统一再跑匹配组，保留输入校验。`-combined` 固定为 mapped、event、每 4 行检查点的候选，不能预先称为最优。若最优组合不同，扩充 `lab_campaign.cases()` 和测试，以唯一新名称运行。
- 先用 1～2 轮筛选。`final` 为正式对照示例，按获胜组合替换。至少 8 个完整独立序列配对，组顺序每轮反转。每组 8 × 127 = 1,016 个活跃步。重要候选与自己的前一基线单独组成 `--cases read read-event` 这样的二组实验。重新开进程做保留集验收，优先更换运行时段和未用于调参的轨迹。只有重复的两组选择时，明确注明未覆盖真实负载泛化。
- 可在 A 独立运行下列搬运对照。`lab_c4_copy` 核验 captured/cold 初始状态 475/511 个普通缺行，第二步均 108，使用预建同一计划、保护字节与相同目标，分开统计提交、墙钟和 CUDA Event。`lab_h2d` 只在安装了对应 vLLM 原生扩展时对比 576 B 线性布局。两者能力不足单独记录，禁止拿线性行结果替代 C4。

```bash
"$PY" -B -m onload_tests.lab_c4_copy --device cuda --lab-root "$LAB" --vllm-root "$VLLM" \
  --resolver-lib "$RESOLVER_LIB" --iterations 1024 --warmup 32 --output "$PRIVATE/c4-copy.json"
"$PY" -B -m onload_tests.lab_h2d --device cuda --row-bytes 576 --misses 108 \
  --iterations 1024 --warmup 32 --output "$PRIVATE/linear-copy.json"
"$PY" -B -m onload_tests.lab_plan_bench --lab-root "$LAB" --rounds 10 > "$PRIVATE/cpu-plan.json"
```

### READ 的优化候选

```bash
shape=(--steps 128 --rounds 8 --cases pool-read --ablate shape)
planner=(--sequence second --iterations 1024 --warmup 32 --rounds 8 --cases pool-read --ablate planner)
tile=(--steps 128 --tile-pages 8 --rounds 8 --cases pool-read-tiles --ablate tiles)
submit=(--steps 128 --rounds 8 --cases pool-read-event --ablate h2d)
bindings=(--steps 128 --rounds 8 --cases local --ablate local-bindings)
schedule planner "${planner[@]}"
# 共 16 次同一 pool 配置的会话
campaign planner "${planner[@]}"
```

- 所有 READ 组计 `direct_bytes/read_selected_bytes` 和 `direct_bytes/read_direct_useful_bytes`，注明各自分母。分别报告有效字节、间隙、padding、读放大、SGE/WR、WR/post、CQE/poll、空轮询、队列占用和 CPU 每字节成本。若程序当前没有相应计数，先增加默认关闭的诊断计数并验证扰动。先用 exact，后比较 adaptive 与 scale-span。不能以减少 WR 为由丢掉 scale 或校验。
- 分开扫 `binding_cache_entries=0/8`、`compact_io`、`chain`、`depth` 和 `cq_batch`。按设备实际能力选 1、4、8、16、32 等合法值，满足各项约束。多远端不连续区间使用 WR 链，不把多个远端源强塞给本机 provider 的单个 READ WR。保持逐 WR 安全完成，批量 poll 不能等同于减少 CQE 数。单次传输失败、前缀提交、超时、注销失败必须先做故障回归。若尝试信号抑制，须先取得有序完成、错误传播和排空的设备级证明，缺失则只做批收。
- 优先比较完整序列里的 p99 和 CPU，复查追加步与非追加步。`source_accounting.initial_ns` 为准入，`incremental_ns` 为后续准备。`owner_scope+owner_location+owner_lease=owner_acquire`。`owner_copy` 或 `pool_resolve+pool_register` 包含在 `owner_install` 中，后两项计入 B 服务时间。A 的 `prepare_rpc` 已含 B 服务，`pool_import` 属于 A 的 `install`。保留首批、稳定读、版本更替、退役与关闭分布，避免把不同机器绝对时钟相减。
- 复核长尾是否同样出现在 HBM。按慢步重叠的线程调度、IRQ、GPU 提交与执行、内存访问定位。若定位到元数据，优先找重复查询、序列化、锁或引用管理，若定位到 DMA，优先区间规划、队列、完成与可见性，若定位到 GPU，优先描述符、槽等待和异步重叠。对每条有依据的假设做反证，完成一轮后用当前胜出版本再次找瓶颈。不能只调参数然后结束。
- 每轮保留假设、预测指标、基线提交、唯一变量、改动、测试、原始计数、配对差、负结果与决定。不得改变轨迹、服务语义、资源预算或通过放开权限换取收益。无收益回退本轮独立工作树的改动，保留证据。最终从干净代码重放保留补丁，换独立轮次复验四类驻留和各自最优组合，与未优化基线并列。若多轮均被运行噪声淹没，要给出置信区间和可辨别的改进幅度。

## 6　瓶颈归因与独立优化

每组先读 `schedule.json`、`rNNN/comparison.json`、`paired.json` 和每步 `steps.jsonl`。固定采样时钟与单位。以每步分布和同批时间线解释结果，禁止相加分段 p99。四种驻留条件均输出 onload、wall、含写整步、含结束排空的摊销、前台与全进程 CPU、首步和生命周期。给 p50/p95/p99、均值、样本量及配对差。`pooled_p99` 以完整序列为重采样单位，`per_run` 为每轮统计量之差。负值表示候选更快。记录每轮输赢、95% 区间、计时和监控扰动。若同一轨迹的独立轮数不足，标探索性。

| 范围 | 现场必须拆解的成本 | 优化与反证 |
|---|---|---|
| 元数据、计划 | 历史发布、准入、owner 安装、SDK 次数、标签与 LRU、导出、分组、`direct_lookup_ns`、计划和描述符 | 用已授权版本验证读时无 RPC。检查 Python 分配、哈希、排序、数组转换、CPU/GPU 标量同步。对比原生计划和复用结构 |
| DataSystem 到 A 主存 | 本机 SHM 视图和 CPU pack、远端 WR/SGE、post、poll、可见性、WRITE 编解码与控制往返 | 同字节扫批量和空隙预算。对比 A/B 暖副本、NUMA、Owner CPU 与 GPU 并行度。WRITE 的 B 执行包在 RPC 内，不重复计费 |
| A 主存到 GPU | pinned payload 和描述符 H2D、mapped、scatter、槽等待、CUDA 事件和 attention 边界 | 与 Lab 原始 bound.copy 用相同缺行比较。核算常规 2 次、融合 1 次、mapped 0 次显式 H2D，验证原生/映射/紧凑路径与工作区复用 |
| 写入与生命周期 | 4 步一次追加、D2H、commit、授权变动、快照后台服务、积压、排空、撤销和对象回收 | 将追加步和非追加步分列。单看前台 onload 变快不够，结束排空、后台线程与两端 CPU 一并检验 |

A 应用进程、A Worker、B owner、B Worker/元数据服务分开剖析。先从无探针慢步找主耗时，另开相同配置长跑，只在稳定区间采，避开模块导入和进程退出。用 `lab_staged --sequence second --iterations 50000` 等足够长的独立进程，沿用相同路径和参数。确认 PID 属于真实子进程，不要采只等待的 campaign 父进程。每个模式分轮执行，先 dry-run 核对。进程不足 10 秒时延长回放或缩短采样。

```bash
: "${PID:?}" "${LABEL:?}"
profile_target() {
    local mode=$1
    shift
    "$PY" -B -m onload_tests.lab_profile --pid "$PID" --mode "$mode" --duration 10 \
      --out "$PRIVATE/profile-$LABEL-$mode" "$@"
}
profile_target stat --dry-run
# 在分别启动的稳定窗口调用，路径均需唯一
profile_target proc
profile_target stat
profile_target record --frequency 99
profile_target spe
profile_target bpf
```

- stat 至少给 cycles、instructions、IPC、cache references/misses、上下文切换、迁核、缺页。按 Arm PMU 可用事件补 L1/L2/LLC、TLB、前后端停顿和访存。报告 perf multiplex、丢样、CPU 配额、频率和实际执行 CPU。record 用调用栈定位函数，再对含 debug info 的相同构建用 `--symbol` 或 perf annotate 查相对指令偏移。SPE 读写、延迟、缓存层次和跨 NUMA 来源按函数聚合。禁止保留原始地址。
- BPF 关注慢 syscall、futex、off-CPU、唤醒到运行。需要时按 [等待归因工具](lab-wait-tool.md)定位用户栈、唤醒者和等待对象。用 `"$PY" -B -m onload_tests.lab_review "$RUN_DIR" --bpf "$BPF_DIR" --out "$PRIVATE/sdk-bpf.json"` 对齐同一轮诊断 SDK 记录。不能从 futex 符号推断网络慢。用隔离 tracefs 实例按 TID 过滤 sched_switch、sched_wakeup、sys_enter/exit、IRQ 和空闲，结束清理本次实例。禁止改全局 tracer 或放宽系统策略。工具受限时给出缺口和替代证据。
- 绑定同 NUMA、隔离提交核、调整后台线程和 OMP 只在证据支持时单独试。跨机用轮次、会话、步和批次关联，报告时钟误差。没有公共时钟时不能相减两机时间戳。若长尾在 HBM 也存在，优先核对 GPU 时钟、共用内核、CPU 抢占、调度或同步，禁止全部归给网络。
- 每轮建立假设、量化上限和可推翻它的实验。修改最小可归因的代码，补单测和故障回归，重新跑相同输入、交替基线与候选，再找下一主瓶颈。确认收益可信、无明显 CPU、容量、正确性、回收或可靠性退化后才更新当前基线。置信区间跨零先增加独立轮数，仍不确定则保留证据并回退该实验。连续两轮无有效改善或已达明确硬件上限时停止该方向，继续其他有依据的方向。最后在干净检出按顺序重放保留补丁，独立复测四种场景，汇总每个优化的单项和组合效果。

### 将采样落到实际慢步

启用 `--diagnose` 单跑诊断组，保留每步 `subphases` 和 `gather_context_ns / gather_views_ns / gather_payload_h2d_ns / gather_descriptor_h2d_ns / gather_fused_h2d_ns / gather_kernel_launch_ns / gather_event_record_ns`。这些是嵌套的主机提交区间。以 CUDA Event 判定设备时间，mapped 单列。区分 `direct_lookup_ns`、`direct_validate_ns`，`direct_native_validate_ns` 已包含于 native 内。旧口径 lookup 含输入校验。不要跨版本直接比较同名字段。

用相同进程、相同时钟和 PID 命名空间的 `steps.jsonl` 与 perf 文件执行下列命令。`PROFILE` 指向上面的 record 目录。SPE 另开独立目录，先确认可支持的事件名和样本时钟。只有现场获准的原件目录可存含地址的样本，严禁放入交付目录。

```bash
PROFILE="$PRIVATE/profile-$LABEL-record"
FRONT_TID=$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["runtime"]["main_tid"])' "$RUN_DIR/summary.json")
DEBUGINFOD_URLS= perf script --ns -G --show-lost-events \
  -F tid,time,event,ip,sym,symoff,dso -i "$PROFILE/capture.data" \
  > "$PRIVATE/$LABEL-perf.txt" 2> "$PRIVATE/$LABEL-decode.err"
"$PY" -B -m onload_tests.lab_phase_samples --tid "$FRONT_TID" \
  --steps "$RUN_DIR/steps.jsonl" --stats "$PROFILE/stats.txt" \
  --samples "$PRIVATE/$LABEL-perf.txt" --out "$PRIVATE/$LABEL-phases.json"
```

返回 77 表示证据不完整。检查丢样、节流、符号覆盖、事件支持、TID 及频率，保留原因。按 wall 和 onload 各自最慢 1% 与其他步比较同一时间窗的独占分段均值、栈、符号相对偏移、访存事件、系统调用和运行队列。对照正常步看是否集中在 H2D、内核启动、同步、缺页或唤醒延迟。只在独立授权环境补采 sched_switch/sched_wakeup 等 ftrace，限制到相关进程和短窗口，保持原配置可恢复。系统级热点必须下钻到相关进程和线程才能作判断，不能把空闲线程的 futex 总量算作主线程等待。

## 7　现场本地归档与最终答复

全量原件只留在获授权的现场临时区，绝不上传或传出。脱敏交付目录最多 50 个 UTF-8 纯文本文件，每文件不超过 5,000 行、每行不超过 16 KiB。禁止二进制、base64、压缩包、perf.data、原始内存、机器名、地址、内部路径、证书和凭据。按 [现场检查脚本](lab-staged-field.md)第 6 节检查数量、行数、编码和链接，再逐项复核敏感信息。合并按轮表格，长 JSON 转字段受控的 CSV 或多行 JSON，不直接复制大型单行 comparison。

至少包含环境及构建指纹、脱敏命令、版本清单、覆盖矩阵、独立轮次及样本量、异常与跳过原因、四场景分段对比、SDK 逐次样本、CPU/调度/缓存/函数和指令热点、WR/CQE 与链路证据、假设和反证、每轮保留或回退决定、正确性和回收证明。保留全部异常的分类计数，按轮分层抽取慢调用和固定随机种子的普通对照，注明抽样率和时钟、单位、分母、丢样、结果校验摘要及现场原件哈希。每个仓库和基线分别输出可应用的文本补丁及测试，包含新增文件，复验 `git apply --check` 和完整重放。不要包含二进制 diff 和现场配置。结束时恢复本轮改动的临时服务、亲和性和测试对象。

最终只在现场会话中总结成果与本地归档索引。明确能证实哪些真实 Worker、CUDA、FlashInfer、URMA 行为，哪项优化实际改善多少，哪些仅转移时间或改变恢复语义，下一步还缺什么证据。
