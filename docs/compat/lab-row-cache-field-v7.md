# 现场 Agent v7.1 · 接续 v3 的历史优化复验、原池 READ 和动态行缓存

请在 hisparse-lab 双机实验环境独立完成本任务，包含环境核验、正确性、独立进程配对、问题定位、工程修改、复测、保留集验证和本地归档。优先复用正在汇总 lab-direct-field-v3.md 的会话。旧任务仍占用 GPU、Worker 或端口时先做构建和 CPU 检查，等资源释放后再测。只用下文固定提交，不重复应用 v5 的补丁，不运行旧的临时脚本。仅通过 HTTPS 拉取公开代码，禁止从现场传出任何文件、日志、补丁和数据。

**本轮决策**　先用 v3 的原始对照和本轮单因素实验确认哪些历史优化能复现，验证原生 SHM 读租约、B 源零复制和 A 单边 READ。随后查清本机 DataSystem 已持有租约时，为什么 95% 以上的行命中仍可能退化。对本机和远端分别比较无缓存、最佳固定策略与 v7 自动策略。目标是降低真实 128 步回放的 onload 和含写回整步 p99，控制 CPU、网络与总内存。先复现，再按现场证据修改代码、验证故障语义、独立复测并保留或回退。未经留出集确认，维持自动功能显式开启。

**必要背景**　A 挂 GPU，B 保存不可变页。准入借用每个对象的物理租约，A 缓存 READ 段和偏移。B 的 pool 模式原地注册 SHM，arena 每版本额外复制一次。行池独立作用在 A。只有 HBM miss 才进入行池，键为已授权的 ObjectRef 版本和页内行号，64 行每页，value 576 B、scale 8 B。compact 把热行重排到中转区，mapped 让 GPU 经 PCIe 读取注册主存，direct-fill 尝试把冷行直接写入连续行槽。保留 staged 范围，不将 mapped 等同 RH2D。B 的读租约和元数据驻留仍存在。

先读 [v7 设计和成本表](lab-row-auto-v7.md)、[本地验证](lab-row-v7-validation.json)、[v6 原生实现](lab-row-cache-v6.md)、[原始设计](lab-row-cache.md)、[原池 READ](lab-pool-read.md)、[历史证据](lab-archive02.md)。开发机 CPU 后 127 步固定 s256 平均少等 41.56 µs，其他动作多花 47.81 µs，净增 6.25 µs。双 Worker 模拟有一轮动态策略读了 5,129,856 B，固定 s256 仅 401,208 B。两条都是待反证的线索，不能当作实机结论。不要只选命中高的窗口或只和 off 对比。第 0 节用于当前汇总，第 4 节是历史优化与原池验证，第 5 节是缓存实验和 R9 独立验证。

## 0　接续刚完成的 v3，先保留现场证据

**当前正在汇总 v3 时先执行本节。** 复用原现场会话。完成 v3 汇总、排空和归档后再进入下一轮。现在不要切换工作树、替换库、清理结果、终止保护在途数据的进程或向运行中环境加探针。已经完成且可追溯的项目直接复用，缺失数据标为未采集，安排新目录补测。所有工作仅在授权现场内进行，不传出文件、代码、补丁、日志或数据。新会话先找 v3 归档和最后一个可重放的基线，缺失时仍可执行下文的独立对照。

### 现在就做的交接

1. 冻结 v3 干净版本和现场最终保留版本。以实际 HEAD、工作树差异、新增文件、编译选项、动态库摘要和 SDK 加载路径为准。预期 Lab v3 分支 `codex/hisparse-lab-archive02`，核心代码 `66a6b874cbc89f159358dae812300a71f9958643`，文档 `a06aa93c4f9043245d4ddb65d1d0a89d2b39191d`，B089 `0d7f0353c8870fad21423f55273389f60b22f1d4` 或主线 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4`。偏离时写明实值，不要回填版本。每项现场优化分别记录假设、改动、测试、失效和保留原因。在独立副本检查补丁可应用，包括未跟踪的必要源码，排除私有配置。
2. 按每轮、每个 case 保留 `schedule.json`、`paired.json`、`comparison.json`、`summary.json`、`steps.jsonl`、诊断和两端日志的现场索引与哈希。有预算才保留原始采样，脱敏交付遵守第 7 节总限额。记录冷启动、首步、持续 decode、追加步、退役与关闭，不混合固定第二步和完整 128 步。保留所有失败记录，对非预热慢步标出对应的进程、线程、时间、页数、缺行数、WR 和写回。
3. 核对 `direct_options.source` 和实际加载路径。v3 的 `read` 通常是 arena，B 在 prepare 时为每个版本复制一次。`borrow` 仅在逐对象注册并通过可见性验证后单列。保留首次失败的注册环节、错误码、VMA 权限和对齐类型，禁止放宽保护来取得通过。v3 可验证已授权后的 A 单边 READ。**v3 不能据此确认 B 原池直接注册、R9 的授权服务、A 行缓存或 GPU 直写已经验收。**
4. 对 `direct_initial`、`direct_final`、`direct_after_close` 三份快照摘取 `direct_source_copy_bytes`、`direct_owner_lease_used_bytes`、`direct_arena_capacity_bytes`、`direct_prepare_calls`、`direct_retire_calls`、`direct_control_calls`、`direct_entries`。区分累计值、增量与瞬时值。逐步核对 `metrics` 和追加时的 `direct_update`，登记 prepare、写入和关闭的控制调用。**仅读取热区间的零复制计数无法证明 B 端全生命周期零复制。**
5. 先在现场给出一张交接表。每项写出 `已验证 / 未生效 / 未测 / 受阻 / 已回退`、工作负载摘要、基线、候选、配对轮数、时延和字节差、证据索引及待补实验。保留 v3 最佳配置和回滚说明。下一轮每个旧补丁须映射为已合入、等价替代、尚缺、冲突或回退，禁止整包覆盖 v7。

在 v3 交接表中特别标出 `runtime.flags`、`direct_options.planner`、`direct_setup_profile`、`binding_cache_entries`、`read_direct_native_tiles`、`read_direct_h2d_calls`、`read_direct_h2d_bytes` 和实际线程数。按 `shape / planner / tiles / local-bindings / h2d` 五项对照和 `compact_io`、远端绑定表、异步流水、封页、同机 owner 分列，不把计划已生成当成执行成功。v3 的现场汇总以 `lab-direct-field-v3.md` 中的 fixed、decode、sdk、policies、pipe、tails、gpu、final 和归档 02 追加验证为核对清单，逐项登记实际执行范围。v2 `02c7784` 只作历史参照。**现场任务版本 v3 与传输协议版本无关**，v3 的 arena 和 borrow 使用协议 2，后来的 pool 才使用协议 3。

### 本轮验收顺序

|顺序|需要回答的问题|执行位置|
|---|---|---|
|1|在新构建下能否复现 v3 工作量、结果及现场优化方向|第 1 至 4 节及 4.1|
|2|SDK 取数、物理租约、单边 READ、B 原池、传输聚合、异步和封页各自省了什么|第 4.1 至 4.3 节，先关闭行池|
|3|在上述最强可复现路径上，加行缓存是否仍值得|第 5.1 节、5.3 节固定对照、5.2 节动态选择、5.4 至 5.5 节泛化和计数|
|4|R9 独立实现能否在相同硬件上重现原生 SHM 租约与主动 READ|第 5.6 节，独立环境，不与 Lab 争用设备|
|5|当前瓶颈是什么，修改后是否改善整条路径|第 6 至 7 节，留出复验和归档|

先跑每组最小正确性和筛选，再把有争议的机制、关键正负结果及最终组合独立配对。不要顺次重跑 v2、v3、v4、v5、v6 整套任务。固定 v7 实现做单因素复验，旧版本仅用于无法等价重现的差异。若时间或能力受限，优先完成同机 SDK 与持租、arena WRITE 与 READ、arena READ 与 pool READ、固定缓存与自动策略这四类对照。R9 缺失的现场适配须单列，不能据此跳过 Lab。

## 1　范围与准备

- 仅用授权的隔离测试资源。仅通过 HTTPS 拉取公开源码，禁止向外发送任何文件、日志、补丁或数据，禁止 push、提 PR、上传、外部符号查询。不要覆盖他人的未提交修改，不要修改共享驱动、固件、全局网络或生产服务。测试数据、凭据、设备地址和完整跟踪留在现场受控目录。
- 新目录用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b "$branch" "$https_url" "$dir"`。复用已有检出时，按下列仓库和分支设置变量，用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$dir" fetch --no-recurse-submodules "$https_url" "$branch"`，无需改写原有远端。用 `git -C "$dir" cat-file -e "$sha^{commit}"` 和 `git -C "$dir" worktree add --detach "$fresh_dir" "$sha"` 核对并另建干净工作树。分支头可能前移，不要只取最新单个提交。核心仓库保留附带此提示的文档版本，若实现目录变化则另建固定实现工作树。不要在 URL 中嵌入凭据。
- 先读 [Worker 与流水设计](lab-worker-pipeline.md)、[上轮证据复算](lab-archive-01.md)、[原环境](lab-environment.md)、[SDK 与系统分析](lab-staged-field.md)以及[剖析方法](lab-profile.md)。使用 Lab 原记录定位环境，逐项核实两端实际版本。原环境曾使用 aarch64、4090 D、SM89、Torch 2.7.1/CUDA 12.6。IP、NUMA、设备、EID、网络模式、DataSystem Worker ID 全部重新探测，只在现场使用。
- 核心仓库 `https://github.com/bitianyuan123/onload_tests.git`，拉取 `codex/hisparse-lab-pool-read` 到两端独立目录，保留随附文档。固定实现 `6e87ec43562adf3a8a50b80c949970c5c41942c3`，A、B 实现须一致。v3 的 `66a6b87` 是本轮交接基线，现场改动按第 0 节逐项复核。
- 参考源码为 `https://gitcode.com/weixin_43325008/hisparse-lab.git` 的 `feat/hisparse-ds-4090d`，固定 `45fe4a1ccdae192987f0ef3e867b910e5b80cce5`。vLLM 为 `https://github.com/bitianyuan123/vllm.git` 的 `codex/hisparse-r9-compat`，固定 `31c9d6cc8950172e767c019109c39cbb39944166`。大仓库可复用符合提交的干净检出。
- 从 `https://github.com/bitianyuan123/yuanrong-datasystem.git` 拉取 `codex/hisparse-pool-read-b089` 固定 `a6a85130efbbafa4f3455691986e394bf471041f`。可另建 `codex/hisparse-pool-read-mainline` 固定 `a752d93c62b68345120607ee5621987c4ad1583e` 复验。每版独立使用配套的 Worker、客户端、Python SDK 和原生扩展，在两端按该分支的构建说明构建安装。核实 `yr.datasystem.hisparse.__file__`、`ReadLease.shm_region` 和实际加载的原生库及摘要，多版本不能混用。旧 wheel 缺 `_ShmRegion`。先执行分支的 `tests/python/test_hisparse.py` 及隔离实例的 `TestKVClientMethods.test_hisparse_shm_region`，实物验收依赖后面的 probe。
- 建立独立的两 Worker 集群，A、B 都用过往验证过的隔离端口、鉴权和容量预算。`DS_BASE` 指向本机 0600 私有 JSON，含 `local.host/port`、`owner.host/port`、可选 `client_options_file`。A 配 local=A、owner=B。B 的授权进程按 owner=B 打开本机 SDK。去掉 host_cache、RH2D、其他插件配置。先用原环境指南核实 A_ID、B_ID、B 独占放置、A 读写、删除及常规 URMA 状态。
- 早期 B131 现场 RM/CTP 成功，RTP 导入失败，借用只读视图注册失败。当前基线先在两端显式设 CTP 和 arena，重新编译，勿再应用旧的 CTP 或 fast-scatter 补丁。A 端发 READ 或 B 端发 WRITE。DataSystem 自身 `enable_urma` 只影响原有通信路径。单看它或只看 `urma_perftest` 成功均不能证明新代码已上网。先确认真实加载的 liburma、UDMA provider、内核和固件，设备是否单口或 bond，直接节点之间实际可用的 TP 模式。若仅支持其他 TP，先运行同等方向合法的独立探针，按对应 UMDK 版本和本地源码做独立适配、保存差异并重新验证。禁止把 TCP 数据回包伪装为 URMA。

本次只准使用专用、物理数据隔离且整个注册范围属于同一信任域的 Worker。`pool_isolated=true` 是人工部署确认，不能提供对象间隔离。段可读范围也覆盖相邻数据和未来复用的槽。无隔离条件时将 pool 标为 BLOCKED，仍可完成原路径测量。不外发任何文件，禁止调高共享服务权限、解除只读保护或复用 Worker 的广权限 token。

**使用当前模块入口**　旧 GitCode 启动器和 v4 的版本检查会拒绝新代码。`lab_campaign` 用于四种驻留位置和原始对照。已合入的 `onload_tests.lab_row_pair` 复用其统计和 `lab_review`，专门用于行缓存及单变量对照。禁止将行缓存参数传给 `lab_campaign`。

## 2　两端构建、权限和配置

在 A、B 各自的 Bash 环境定义 `PRIVATE, LAB_ROOT, PY, DS_BASE, URMA_INCLUDE, URMA_LIBRARY`，A 另定义 `LAB, VLLM, A_ID, B_ID, RESOLVER_LIB, ATTENTION_LIB`，B 也要有 `B_ID`。`PRIVATE` 使用本次专属绝对路径。`PY` 为安装了对应 SDK、NumPy 的解释器，A 还需要可用 PyTorch CUDA 环境。`URMA_INCLUDE` 直接包含 `urma_api.h`，`URMA_LIBRARY` 为真实库绝对路径。

```bash
set -euo pipefail
umask 077
cd "$LAB_ROOT"
base=6e87ec43562adf3a8a50b80c949970c5c41942c3
git merge-base --is-ancestor "$base" HEAD
git diff --exit-code "$base" HEAD -- hisparse_onload onload_tests patches
git diff --exit-code "$base" -- hisparse_onload onload_tests patches
test -z "$(git status --porcelain -- hisparse_onload onload_tests patches)"
mkdir -p "$PRIVATE"
git rev-parse HEAD > "$PRIVATE/checkout.commit"
printf '%s\n' "$base" > "$PRIVATE/base.commit"
git diff --check
unset HISPARSE_LAB_ROW_ENGINE HISPARSE_LAB_ROW_FILL HISPARSE_LAB_ROW_REUSE HISPARSE_LAB_ROW_TEMPLATES HISPARSE_LAB_HYBRID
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

**先核验异常恢复**　提交 `115d66d` 包含原异常修复，当前实现还覆盖 LRU 改动被中断、缓存页编号再利用、首批计划被拒绝和回收失败。A 先执行下列检查。若扩展或导出缺失，清理本轮专用构建目录并重新构建。确认 Python 解释器和实际加载路径。使用 CPU 替身模拟失败，禁止在实机耗尽内存。发布处于不确定状态必须中止本次消费并关闭会话，完成性不明时隔离对应资源。不得携带损坏状态继续下一步。

```bash
export HISPARSE_LAB_PLAN=native
"$PY" -B -c 'import _hisparse_c4_plan as p, _hisparse_c4_rows as r; assert hasattr(r, "configure"); print(p.__file__, r.__file__)'
nm -D "$HISPARSE_OPS_LIBRARY" | grep ' T hisparse_copy_hybrid'
sha256sum "$PRIVATE"/build/_hisparse_c4_{plan,rows}*.so
"$PY" -B -m pytest -q -rs onload_tests/test_lab_{row_auto,row_switch,row_cost,row_cache,row_failure,row_native,row_pair,ranges,hybrid,direct_loopback}.py
```

核查 CUDA 真机测试是否执行，不能用 Python 模拟通过代替。若该环境不支持 mapped，标记对应组 BLOCKED，继续 compact 和 READ。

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

A 配套原 Lab resolver 和 SM89 attention，确认 resolver 同目录有匹配的 `build.json`，不要用旧环境覆盖当前编译的原生库。定义下列环境和函数。已验证的独立组可以复用现场配置与构建产物，但要核对基线。若 pool 不能运行，去掉清单中的 pool 组并用单独目录继续 arena、本机 DS 与 GPU 对照。若附加 SDK 精准读取探针受限，记录原因，继续检查独立的直读路径。

```bash
export LAB VLLM A_ID B_ID DS_BASE RESOLVER_LIB ATTENTION_LIB DIRECT_A
export HISPARSE_LAB_PLAN=native HISPARSE_LAB_REUSE_ATTENTION=0
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
"$PY" -B -c 'import _hisparse_c4_plan, _hisparse_c4_rows, torch; assert torch.cuda.get_device_capability() == (8,9)'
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
4. 无行缓存时核对异步完成数等于传输批数。启用行缓存后，全命中 tile 不发 DMA，异步消费仍须完成，固定模式核对 `direct_slot_completions == row_cache_tiles`，自动混合策略按第 5.2 节核对。逐项检查 DRAINED、窗口归零、旧票据拒绝、未完成槽保护和对象回收。128 步同步与逐次后台提交共 288 个键，每 4 行一次 216 个键，结束一次 195 个键。8 步有 2 次 C4 追加，按实际折算。
5. 先在替身注入乱序、部分接受、超时、旧 ticket、坏版本、异步异常、错误槽及回收失败，核对错误阻断 attention。实机负向测试按第 3 节的隔离要求。检查源码和配置的一致性后再进入性能矩阵。
6. 对 `pool-read` 同时核验远端放置、无 A 副本、无静默降级、`direct_options.version=3`，三次快照的段、对象、槽和计费字节。已授权读期间，应用无新 metadata RPC、SDK acquire、prepare、retire 或注册。用 A 与 B 请求计数、SDK trace、控制通道字节和调用栈复核。热读的零控制调用不含新版本、写回和结束释放。逐行同步提交的 128 步应看到 64 个初始页及 32 个追加版本，含准入共 33 次 prepare，31 次显式 retire，最后关闭释放余下内容。私有尾页时间表不同，分开核算。
7. 叠加证据确认实际数据流。固定路径、相同时钟窗，采集 A、B 空闲、纯控制和工作负载时的设备统计、错误计数和方向。READ 请求从 A 到 B，主载荷从 B 到 A，A 应观测到收包和主存写入，B 应观测到发包及内存读取。bond 只能归因到可见层级。`physical_urma_verified=null` 原样保留。另表写出物理证据和置信度。不得将模拟库、TCP 数据回包、A 暖副本或同机 loopback 算作跨机成功。

### 4.1　复核 v3 已验收的机制，补齐缺失的对照

先读[历史版本和职责](lab-archive02-versions.md)、[历史实验复算](lab-archive02.md)和[原池设计](lab-pool-read.md)。这些文档用于解释实现，发生冲突时以本任务固定提交和现场实值为准。v3 现场刚完成的验收与更早的 archive-02 分开编号。历史 795.61 µs 是固定第二步同机 owner 的 wall p99，不能作为跨机持续 decode 的门槛。

**先复现，再解释版本差。** 从 v3 的保留结果中选一个正确的 128 步 arena READ、一个本机持租和一个基线。按原硬件、放置、线程、热区、C4 轨迹、传输参数、完整性和尾页语义，在 v7 关闭行缓存复验。确认 `lab_review` 指纹、设备库、选中行、WR、输出和回收。脚本指纹未覆盖的 DS SDK、Worker、原生计划和 URMA 库另存摘要。旧补丁的必要机制若在 v7 缺失，先测干净 v7，逐项移植、补测试并配对，禁止叠加整个旧补丁。独立保留未修改的 v7 结果。

若同一 case 跨版本退化，分别控制代码与 DS 版本。保留 v3 原配套。仅在兼容测试通过时用同一新版 DS 跑 v3 arena 与 v7 arena。两端使用同版控制和数据协议，分开目录、进程与端口。无法控制配套差异时只报告组合差异。**每个优化的收益用相同实现下的单因素对照确定**，不能由 v3 与 v7 两张表直接相减。

下列数组供 A 端使用，先完成新构建下的短测。`schedule` 只打印计划，不会检查真实配置、访问硬件或生成验收证据。正式执行用 `campaign`，没有 `--run`。每个标签使用新目录。各组按 `owner_sessions_by_config` 分别启动，`DIRECT_A` 对应 B 的 `DIRECT_B`，`DIRECT_POOL_A` 对应 `DIRECT_POOL_B`。SDK 和 local 不用专用 owner，仍需真实 Worker。只有第一项是共同基线，正式结论按目标两项配对。若整个筛选组中的某一项受阻，分组继续。pool 若受阻，在其余单因素实验中把 pool-read 及其后缀换成 read 及对应后缀，保存为独立的 arena 实验。跳过依赖真实 pool 的 source 和 pool-chunk 对照。行缓存矩阵也可在 `--case read` 下继续，不得将其报告为 pool 结果。

```bash
# A，同一构建的筛选。保持默认行缓存关闭
history_screen=(--steps 128 --rounds 2 --cases hbm native pinned local local-page-2 local-page-28 local-exact-2 local-exact-28 remote-page-2 remote-page-28 remote-exact-2 remote-exact-28 write read pool-read)
sdk_local_width=(--steps 128 --rounds 8 --cases local-page-2 local-page-28)
sdk_remote_width=(--steps 128 --rounds 8 --cases remote-exact-2 remote-exact-28)
sdk_granularity=(--steps 128 --rounds 8 --cases remote-page-28 remote-exact-28)
lease_local=(--steps 128 --rounds 8 --cases local-exact-28 local)
sdk_owner=(--steps 128 --rounds 8 --cases remote-exact-28 read)
owner_notify=(--steps 128 --rounds 8 --cases write read)
source_fixed=(--sequence second --iterations 1024 --warmup 32 --rounds 8 --cases read --ablate source)
source_decode=(--steps 128 --rounds 8 --cases read --ablate source)
source_event=(--steps 128 --rounds 8 --cases read-event --ablate source)
# 本机示例
schedule lease_local "${lease_local[@]}"
campaign lease_local "${lease_local[@]}"
# 跨机示例。两端确认本轮使用各自对应的配置，先检查 A 的输出
schedule source_decode "${source_decode[@]}"
# B 两个独立终端，各自等待 LISTENING
owner_one source_decode_arena "$DIRECT_B" 8
owner_one source_decode_pool "$DIRECT_POOL_B" 8
# A
campaign source_decode "${source_decode[@]}"
```

`history_screen` 计划 30 个进程，B 端 arena 4 次、pool 2 次。`owner_notify` 的两个组共用同一 arena 配置，8 轮共 16 次。`source_decode` 使用两个独立端口，两个 owner 各 8 次。若确实需拆开跑，用新标签保存原计划和原因。`source_event` 用于检查同步模式结果能否推广到事件流水。固定第二步只用来定位重复热读开销。

|历史方案|必须区分的成本|判定与反证|
|---|---|---|
|SDK 整页、区间和批量|目录 QueryMeta、owner 提示、服务端锁与 SHM guard、Get、校验、物化、数据传输|`page/exact` 与宽度 2/28 做交叉对照。宽度同时改变 acquire 和 submit，需归因时用 `lab_staged` 固定一个参数且 `submit ≤ acquire`。记录 `read_native_calls`、键数、fallback、有效及传输字节，区分首次取回和 A 端暖副本|
|本机 SDK 与本机长持租约|准入成本、重复 RPC、futex、查表、CPU pack、受限窗口和释放|`local` 是预借持租。`local-exact-28` 为逐批 SDK。前者应有 `direct_local_copy_bytes=direct_bytes`、零 WR。核对准入固定的真实字节数。对大于 3 ms 的调用保留线程栈、等待对象、唤醒方和 runnable 延迟。不能只凭 futex 推断在等网络|
|B 端授权与 A 端元数据|准入 `acquire_scoped_reads`、物理固定、段导出和导入、A 本地版本表、更新与退役|已授权且版本未变的读批不应重新 prepare/注册/获取 SDK 数据。用 A/B 两端控制和 SDK 计数验证。`direct_metadata_hits` 是本地绑定解析次数，不能代替目录查询证据。验证过期票据、旧版本、共享对象退役和关闭|
|聚合 WRITE 与单边 READ|控制请求、编码、远端执行、队列深度、WR 数和完成|同 arena、同精确行、同数据方向。WRITE 每个真实冷传输批一次控制请求，READ 在已授权热读区间应为零。报告 `direct_write_rpc_ns`，B 执行在其内部。READ 的 WR 可能更多，比较 post、poll 和整步时延|
|arena 与 pool|B 源复制、段数、设备注册、持租、映射范围与回收|只改源注册方式，用 `--ablate source`。两者经过 A DRAM。分别比较准入、稳定读、追加、退役和释放，按第 4.2 节判定|
|GPU 消费|原 vLLM 路径、受控 pinned、compact 或 mapped|`native` 与 `pinned` 分列。固定同一 C4 选行和目标，比较连续描述符、H2D 次数和字节、CUDA Event、scatter、attention 消费等待。另用第 4.3 节的独立复制探针排除 SDK 开销|

### 4.2　证明 B 源零复制、A 双注册和稳态单边读

**把三件事分别验收。** B 端是否额外复制了源 KV，A 是否让 URMA 和 CUDA 共用同一块主存，稳态是否完全通过本地元数据发起单边 READ。某一项通过不能替代其他两项。最终报告分别列出 B 源复制字节、A 接收后 CPU 复制字节、显式 H2D 和 mapped 读取，禁止用笼统的“端到端零拷贝”概括。

- **B 源**。`read` 须确认 `source=arena`。对 64 个初始页、32 次逐行同步快照、每页 37,440 B 的标准 128 步轨迹，arena 准入源复制应为 2,396,160 B，后续增加 1,198,080 B，累计 3,594,240 B。用 `direct_final − direct_initial` 计算增量，并用关闭快照核实。其他尾页策略按实际安装的版本数计算。关注总量和峰值的区别。
- **B 原池**。`pool-read` 必须具备原生 `ReadLease.shm_region`、保留物理租约、段索引与页内偏移，并使用协议 3。检查各阶段 `direct_source_copy_bytes=0`、`direct_arena_capacity_bytes=0`，有效期内租约与注册字节非零，导入与注册相符，重复读取不新增导入。用 B 端注册和拷贝调用栈验证同一映射。关闭后 `direct_entries=0`、`direct_pool_live_bytes=0` 且对象可回收。授权进程以自己的 URMA context 注册 SDK 映射。没有取得 DS Worker 现有的 MR 或队列。单独记录重复登记、长租约阻碍淘汰以及峰值内存。
- **A 端**。核实 `pinned_slab` 的 CUDA 锁页范围与 URMA 目的登记来自同一次分配、同一偏移和容量。用进程内断言和仅输出布尔值的追踪验证，必要时在专用诊断构建增加注册次数、额外中转、回填和热行重排计数。核对 CQE 后才消费、CUDA 完成后才复用。开启行池后的 `row_cache_fill_copy_bytes` 和 `row_cache_hit_copy_bytes` 另计。mapped 仍有 PCIe 流量。没有直写 GPU。
- **控制面**。仅对已授权且未换代的稳定期断言零读 RPC。准备、页变更、申请与撤销、写回、释放分别计时。对长稳态和频繁替换分别算每次 READ 的摊销，源端少一次复制可能主要改善生命周期。比较 1、8、32、128 步或按已测序列前缀分段，截断数据不能当作独立关闭时延。
- **窗口**。在隔离和预算通过时，比较 512 KiB、2 MiB 及允许的较大窗口，保持总预算一致。只有能安全登记整段时才执行下方 `history_window`。A 的 `DIRECT_POOL_A` 和 B 的 `DIRECT_POOL_B` 临时指向整段配置，`pool_chunk_bytes=0`。另备同预算、不同监听端口且窗口为正的 `DIRECT_CHUNK_A/B`。A 导出 `DIRECT_CHUNK_A`。B 两实例按计划分别运行，随后恢复常用窗口。整段受阻不影响下游窗口组。

```bash
history_window=(--steps 128 --rounds 8 --cases pool-read --ablate pool-chunk)
schedule history_window "${history_window[@]}"
# B 两个独立终端
owner_one history_whole "$DIRECT_POOL_B" 8
owner_one history_chunk "$DIRECT_CHUNK_B" 8
# A
campaign history_window "${history_window[@]}"
```

### 4.3　补齐历史优化归因，选择行池实验的基线

v3 已有正确、同口径且可追溯的结果，先读出原结论，再在 v7 的获胜路径上抽查是否保持。缺乏生效证据、结果与预期矛盾、配置改变或将作为正式基线的项目独立补测。以下每行是独立数组。仿照 `source_decode` 逐个执行 `schedule`、启动所需 owner、`campaign`。前五项与 v3 一一对应，跨机再复验对原池的影响。筛选阶段可减至两轮。正式性能比较至少 8 个独立序列对。

```bash
history_bind=(--steps 128 --rounds 8 --cases local --ablate local-bindings)
history_shape=(--steps 128 --rounds 8 --cases local --ablate shape)
history_plan=(--steps 128 --rounds 8 --cases read --ablate planner)
history_tiles=(--steps 128 --rounds 8 --tile-pages 8 --cases read-tiles --ablate tiles)
history_h2d=(--steps 128 --rounds 8 --cases write-event --ablate h2d)
pool_plan=(--steps 128 --rounds 8 --cases pool-read --ablate planner)
pool_h2d=(--steps 128 --rounds 8 --cases pool-read-event --ablate h2d)
pool_tiles=(--steps 128 --rounds 8 --tile-pages 8 --cases pool-read-tiles --ablate tiles)
history_intervals=(--steps 128 --rounds 2 --cases pool-read pool-read-adaptive pool-read-scale-span)
history_overlap=(--steps 128 --rounds 2 --tile-pages 8 --cases pool-read pool-read-event pool-read-tiles)
history_tail=(--steps 128 --rounds 2 --cases pool-read pool-read-async pool-read-checkpoints pool-read-private)
history_device=(--steps 128 --rounds 2 --cases native pinned mapped local local-mapped pool-read pool-read-mapped)
"$PY" -B -m onload_tests.lab_c4_copy --device cuda --lab-root "$LAB" --vllm-root "$VLLM" \
  --resolver-lib "$RESOLVER_LIB" --warmup 32 --iterations 1024 --output "$PRIVATE/history-copy.json"
```

- **元数据、计划、绑定表**。本地绑定 0/8，shape 外提关/开，Python/native planner，普通切片/原生融合切片。检查实际 `runtime.flags`、`direct_options.planner`、`direct_binding_cache_hits/misses`、`read_direct_native_tiles` 和临时分配。`--ablate planner` 比当前 Python 与 native，不能独立归因原生实现两个版本的差距。对排序跳过、线程临时区等无开关的改动，使用同配置独立构建或单项反向补丁。旧 `direct_lookup_ns` 计时口径需核对，新版另有 `direct_validate_ns`，`direct_native_validate_ns` 已包含在原生调用内。
- **远端绑定复用**。`compact_io=true` 下令两端 JSON 的 `binding_cache_entries` 分别为 0 和 8，先后重启独立会话，按 AB/BA 交替。READ 看 A，WRITE 看两端和 `direct_after_close.direct_owner_*`。另关/开 `compact_io`，清零绑定缓存，比较编码、验证和控制字节。固定第二步、持续 128 步及变更页序分别报告。另有条件才在 A 启动 `lab_direct_owner --local-owner` 做 `loop-read`，不能把同机端点当本机 SHM 或跨机带宽。不要虚构 `--ablate binding-cache` 参数。
- **精准读与 URMA 聚合**。比较 exact、adaptive、scale-span 的有效行字节、唯一字节、实际载荷、额外读取和空洞分布。按相同缺行和相同发送方向，逐一改变 `chain/depth/cq_batch/max_sge`，先测合法最小值、当前配置及设备允许的更高档，重新建连接。记录每 WR 的源/目的 SGE、每次 post 的 WR、每次 poll 的 CQE、空轮询和队列满等待。通过实际 provider 和硬件证据解释 READ 与 WRITE 的限制。批量 post 不等于一次硬件 doorbell，批量 poll 不等于减少 CQE。当前成功证据要求 WR=CQE。未实现选择性通知时不能宣称已验收。
- **GPU 与异步**。非 mapped 核验融合 H2D 的调用次数从两次降为一次、有效载荷与描述符一致。诊断轮以 CPU/GPU 时间线证明上一 tile 的消费与下一 tile 的取数重叠。再扫 2/4/8/16/28 页。同样的方法扩展到 local、read、write。记录未完成窗口回收、前台等待、WR 增量、GPU 等待和终态排空。对照 `-async` 同提交次数，`-checkpoints` 或 `-private` 改变持久化频率，分开报告恢复点与故障代价。
- **锁定结果**。先确定本机、跨机各自最强无行池配置，再测试行池增量。`lab_row_pair` 仅用于单一 case 下的 exact 策略，`lab_row_cost` 仅复算同一 arm、放置、源和流水的配对目录。若最优无池为 adaptive，额外保留 exact 对 exact 的因果对照，再让最佳组合交替运行。用 `lab_review` 检查指纹并对原始序列整对重采样。禁止把跨脚本独立均值当作配对。`paired.json` 的 `sequence_per_step` 包含最后排空，未包含历史发布、准入和释放。分别报告从请求开始到资源可回收的总时间、冷启动、持续 decode 和每次追加。

```bash
"$PY" -B -m onload_tests.lab_review "$PRIVATE/source_decode/r000/control" \
  "$PRIVATE/source_decode/r000/candidate" --out "$PRIVATE/history-source-first-pair.json"
```

### 4.4　在 A 使用行缓存配对模块

沿用第 2 节的 PYTHONPATH 和本节的环境变量。以下代码只向指定新目录写入结果，无网络控制功能。没有 `--run` 时打印顺序和各配置的 owner 会话数，检查参数后退出。B 按清单单独启动 owner。脚本的 `--fixture` 仅允许 CPU 自检，不用于计分。

```bash
pair_plan() {
    local label=$1
    shift
    "$PY" -B -m onload_tests.lab_row_pair --out "$PRIVATE/$label" "$@"
}
pair_run() {
    local label=$1
    shift
    "$PY" -B -m onload_tests.lab_row_pair --out "$PRIVATE/$label" "$@" --run
}
```

## 5　测试矩阵和验收方式

[双 Worker 参考数据](lab-row-v6-validation.json)来自 B089 真实 SHM、模拟 URMA 和 CPU 消费，不能用于宣称实机加速。128 步、1 MiB slab、256 KiB 行池时，传输由 161 批降至 36 批，冷读为 401,208 B。打开窗口复用，热行重排由 7,853,048 B 降至 167,024 B。256 KiB 与 512 KiB 的交错直填分别为 755 和 1,304 WR，合并直填为 723 和 665 WR。后者两组分别直填 141/687 和 652/652 行。请在实机核对实际生效路径。WR 计数下降对 post、CQE、CPU 和尾延迟的影响需分别报告。

代码限制为 `--direct-policy exact`。`--case local` 使用 A 本地 DS 租约，`read` 使用 arena READ，`pool-read` 使用原池 READ，`write` 使用 arena WRITE。pool 只能 READ。`off` 为 compact 关闭，`s256` 为 compact 分段 LRU 256 KiB，`l256` 普通 LRU，`b256` 二次访问准入，`m0` mapped 关闭，`m256` mapped 开启，`d256` mapped 加尝试直接落槽。数字为 KiB。绝不把 direct-fill 开关视为实际直填。每组只有首个变体为共同基线，正式结论请用两项变体单独配对。

### 5.1　先跑最小闭环

以下命令按步骤分端执行。先验证 A 的本地对照，再验证 B 的原池，最后上 GPU mapped。B 的 owner 按同一配置每个进程消耗一次会话。无关失败组用新的标签重跑并保留初次失败。

```bash
# A
pair_plan local8 --case local --steps 8 --diagnose --variants off s256
pair_run  local8 --case local --steps 8 --diagnose --variants off s256
pair_plan pool8 --case pool-read --steps 8 --diagnose --variants off s256
# B 另一个终端启动，等待 LISTENING
owner_one pool8 "$DIRECT_POOL_B" 2
# A
pair_run pool8 --case pool-read --steps 8 --diagnose --variants off s256
pair_plan map8 --case pool-read --steps 8 --diagnose --variants m0 m256 d256
# B
owner_one map8 "$DIRECT_POOL_B" 3
# A
pair_run map8 --case pool-read --steps 8 --diagnose --variants m0 m256 d256
```

先复算每步指标。单独测 0% 命中、全命中和冷热混合、同源多目的、value 与 scale、末行 63、不同页同行、版本替换、重复退役、私有尾页和提交失败。模拟或测试夹具再覆盖同一 ref 跨作用域拒绝、并发事件未完成、忙槽跳过、LRU 驱逐、连续与碎片槽、模板失效和 1 槽压力。检查整块 HBM、padding、索引、标签、LRU、attention 输出与独立参考一致。错误不得进入 attention。核对空闲、峰值和关闭后三个时点的状态。

### 5.2　动态策略的验收与反证

历史验证完成后，用各放置的最优已验证配置运行。本节与第 5.3 节互为对照。第 5.1 节完成后，先核验 native 固定 compact。本地组、远端 off 与 compact 不依赖 mapped。按第 5.3 节先做固定 m0、m256、d256 和 hybrid 的正确性检查，再允许对应候选参加自动选择。不能运行的候选标 BLOCKED，另开目录显式缩小列表。严禁静默回退。

`a256` 表示上限 256 KiB。off 始终允许。默认本机只用 off，在准入决定。远端只试 off 与 compact。显式 `--row-routes` 按给定顺序扩展，包括允许本机探测。仅限精确读取、原生行池、segmented、首次准入。`aK` 组不加 `--ablate` 或 `--compare-defaults`，不通过环境强行启用 hybrid。E 即 `--row-epoch` 的默认值为 16，合法范围 4 至 256。四个候选在 E=16 时第一轮至少需要 6+4×16=70 个有效步，8 步只用于准入。

```bash
alocal=(--case local --variants off a256 --rounds 12)
alprobe=(--case local --variants off a256 --row-routes compact --row-epoch 16 --rounds 8)
staticlocal=(--case local --variants off s256 --engine native --rounds 8)
aremote=(--case pool-read --variants off a256 --rounds 8)
asfixed=(--case pool-read --variants s256 a256 --rounds 8)
aall=(--case pool-read --variants off a256 --row-routes compact,mapped,direct,hybrid --row-epoch 16 --rounds 8)
amapped=(--case pool-read --variants m256 a256 --row-routes compact,mapped,direct,hybrid --engine native --rounds 8)
ahybrid=(--case pool-read --variants m256 a256 --row-routes compact,mapped,direct,hybrid --engine native --hybrid --rounds 8)
apacked=(--case pool-read --variants d256 a256 --row-routes compact,mapped,direct,hybrid --rounds 8)
aevent=(--case pool-read --variants off a256 --row-routes compact,mapped,direct,hybrid --pipeline event --tail private --seal-every 4 --rounds 8)
atiled=(--case pool-read --variants off a128 --pipeline tiled --tile-pages 4 --row-routes compact,mapped,direct,hybrid --row-epoch 8 --rounds 8)
aarena=(--case read --variants off a256 --rounds 8)
awrite=(--case write --variants off a256 --rounds 8)
# A 本机组直接执行，其余本机组替换标签和数组名
pair_plan alocal "${alocal[@]}"
pair_run alocal "${alocal[@]}"
"$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/alocal"
# A 先生成预期会话数
pair_plan aall "${aall[@]}"
# B 在独立终端启动并等 LISTENING，以实际计划为准
owner_one aall "$DIRECT_POOL_B" 16
# A
pair_run aall "${aall[@]}"
"$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/aall"
"$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/aall" --json > "$PRIVATE/aall/cost.json"
```

每组使用新的目录，按上述三个动作逐个执行所有数组并复算。arena 组使用 `DIRECT_B`。先少轮筛选，再按规定轮次独立复测。保存原始 `schedule.json`、`paired.json` 和逐轮 `summary.json`。`lab_row_cost` 读取整个配对目录，报告时间为 ns/步、字节为每序列，差值为候选减基线。严禁把累计字节和单步计时直接相除计算带宽。按以下四项验收。

1. **本机退化能否复现**。`staticlocal` 对齐 128 步全程和去首步 127 步，用 `-Δread_direct_visible_ns` 对比 `Δonload_except_visible_ns`。拆出 plan、assemble、gather、read_other 和框架剩余值。未分解余量用采样和新打点定位。核对预借租约下无新增取元数据 RPC。`alocal` 应只有 off，无行表、逐步决策或行槽预算占用。`alprobe` 刻意允许试 compact，清点试验和切换开销。若主存争用或 NUMA 远访改变结论，先确认内存归属和实测复制带宽。再显式试本机 CUDA 候选，单独记录。
2. **远端与最强对照**。`aremote` 对无缓存，`asfixed` 对固定 s256，`aall` 与 `apacked` 测新增候选。追加同容量、同流水的最优固定策略配对。`amapped` 比固定 mapped，`ahybrid` 比固定 hybrid。混合配对的 `--hybrid` 仅作用于 m256，确认计划中 m256 的 `HISPARSE_LAB_HYBRID=1` 且 a256 的该值为 0，后者只按候选列表切换。分别记录切换次数、首轮耗时、预热、旁路流量及其 WR、缓存填充、稳态和最终排空。稳定场景先看整个请求能否战胜固定策略。相变场景另看恢复时间和额外源端字节。
3. **验证决策**。复查 `row_auto.routes/current/windows/decisions/decision_drops`。计分仅用已完成步骤，`route` 为本窗、`next` 为下一窗。每步仅一种路径，切换必须在两个消费者排空后。复核 `probe/gain/no_gain/hold/drift/refresh`。本机仅 off 时无决策历史。窗口日志最多 64 条，完整决策用含预热的原始步记录重放。按窗口画出需求行数、行池命中率、全部需求由行池供给的比例、实际直填、WR、可见时间、管理时间、决策时间、attention 和排空、得分与选择。自动测试同时报告 `row_hit_fraction` 和 `served_by_cache_fraction`，前者不含旁路。CPU 看 onload，GPU 判定覆盖 attention 和排空。`row_auto_decision_ns` 已含在墙钟里。切换首步及所有试验成本必须留在正式结果。
4. **稳定性和机会成本**。在相同轨迹上扫 E=8/16/24 及 128/256 KiB，归纳拟合后锁定参数。另测由热到冷、突发、回热、跨请求干扰和相似命中率不同网络成本。必要时增加现场独立长回放测试漂移和持有到期，重复第二步只能做机制对照。只在完整配对、独立留出集、输出和回收全部正确，且收益覆盖测量噪声、没有明显 p99、CPU、带宽和内存退化时推荐启用。置信区间覆盖零时说明证据不足。动态不如静态时明确保留静态的适用范围。

**动态计数要按步归属**。`direct_bytes = 584 × (row_cache_misses + row_auto_bypass_rows)`，`direct_transfers = row_cache_tiles − row_cache_full_tiles + row_auto_off_tiles`，GPU 异步 `direct_slot_completions = row_cache_tiles + row_auto_off_tiles`。每步核对 `row_auto_{off,compact,mapped,direct,hybrid}_tiles`。mapped 和 direct 不应有显式载荷 H2D。只有 direct 能记直填。hybrid 的显式 H2D 等于该步冷行字节。检查 `read_lab_mapped_launches`、`read_lab_hybrid_calls`、`read_direct_h2d_bytes`、描述符和实际 GPU kernel，不可把固定策略恒等式套到混合会话总计。预算可切换时 off 仍预留行池，必须另测不预留的独立 off。

### 5.3　固定模式对照与单变量归因

先做原始 Python 默认配置与当前 native 默认配置的成对对照，随后完成五项单变量实验。所有命令使用新输出目录。各组默认 decode 128 步，首轮先用 2 个进程对试跑，正式结论至少 8 对。以下是 A 端的完整参数，B 根据每次 `pair_plan` 结果在独立终端启动。每个参数数组都要单独执行，示例展示其中一组。

```bash
defaults=(--case pool-read --variants s256 --compare-defaults --rounds 8)
localdefaults=(--case local --variants s256 --compare-defaults --rounds 8)
cpu=(--case local --variants s256 --ablate engine --rounds 8)
netcpu=(--case pool-read --variants s256 --ablate engine --rounds 8)
compact=(--case pool-read --variants s256 --ablate reuse --rounds 8)
tiled_reuse=(--case pool-read --variants s128 --pipeline tiled --tile-pages 4 --ablate reuse --rounds 8)
geometry=(--case pool-read --variants s256 --ablate templates --engine native --rounds 8)
pyplan=(--case local --variants s256 --ablate templates --engine python --rounds 8)
small=(--case pool-read --variants d256 --ablate fill --rounds 8)
large=(--case pool-read --variants d512 --ablate fill --rounds 8)
hybrid=(--case pool-read --variants m256 --engine native --ablate hybrid --rounds 8)
positive=(--case local --variants s256 --ablate reuse --sequence second --warmup 32 --iterations 1024 --rounds 2)
pair_plan large "${large[@]}"
# B
owner_one large "$DIRECT_POOL_B" 16
# A
pair_run large "${large[@]}"
```

| 参数 | 两端固定条件 | 生效与反证 |
|---|---|---|
| `--compare-defaults` | sK、模板开，相同 C4 planner 和输入 | Python 原配置对 native 加原位复用。反映组合差值，不做单项归因 |
| `--ablate engine` | 同一原生 C4 planner，模板和窗口复用关，交错布局 | Python 与 native 需相同的传输字节、准入和命中，比较计划、拼接及 thread CPU |
| `--ablate templates` | 固定引擎且窗口复用关 | Python 统计 plan reuse，native 统计 shape reuse。固定第二步是正对照 |
| `--ablate reuse` | 原生 compact | 同命中、同 cold bytes、同描述符数，比较热行重排和实际 CPU 访存 |
| `--ablate fill` | 原生 dK | 比较 interleaved 和 packed，列出实际落槽、回填、源区间、WR、post、CQE 和 payload。若落槽覆盖变化，另做同冷行同布局可行集合复验 |
| `--ablate hybrid` | mK 同样的 mapped 主存和热行 | 全 mapped 对照冷数据一次显式 H2D 加热行 mapped。额外显存按每窗口 299,592 B 记账 |

每组检查 `schedule.json`、`paired.json.cases.*.effective`、`traffic[].measured` 和 `traffic[].active`。脚本固定每个进程只运行一个变体，重复测量交替顺序。`exercised_runs` 不足时逐组解释，没走到路径不能算负收益。运行 `--sequence second` 的对照请在相同 warmup 下比较，主结论使用变化的轨迹。以 `--engine native` 锁定正式组。没有显式选引擎时 auto 在缺少扩展的情况下会回退 Python。普通 dK 在 native 下默认 packed，可显式 `--fill interleaved`。`--hybrid` 只用于 mK，不与直填联用。无行池时保持开关清空。

每个数组先 `pair_plan 标签 "${数组名[@]}"`，再按输出用 `owner_one` 启动对应实例，最后 `pair_run 标签 "${数组名[@]}"`。`DIRECT_A` 由 `DIRECT_B` 服务，`DIRECT_POOL_A` 由 `DIRECT_POOL_B` 服务，本地组不启动 owner。一个组一个全新目录。示例清单为必做筛选，先少量轮次确认，再选出每条路径的最佳候选单独配对。用 `--diagnose` 以及 `--diagnose --fence` 单独复核，正式计分关闭探针和额外同步。

```bash
capacity=(--case pool-read --variants off s64 s96 s112 s128 s160 s192 s256 s384 s512 --rounds 2)
localcap=(--case local --variants off s64 s128 s256 s512 --rounds 2)
arena=(--case read --variants off s128 s256 --rounds 2)
write=(--case write --variants off s128 s256 --rounds 2)
policy=(--case pool-read --variants s256 l256 b256 --rounds 2)
mapping=(--case pool-read --variants off m0 s256 m256 d256 --rounds 2)
placement=(--case pool-read --variants m512 d512 --rounds 2)
event=(--case pool-read --pipeline event --variants off s128 s256 m256 d256 --rounds 2)
tile=(--case pool-read --pipeline tiled --tile-pages 4 --variants off s256 m256 d256 --rounds 2)
tail4=(--case pool-read --tail private --seal-every 4 --variants off s256 --rounds 2)
hot=(--case pool-read --sequence second --warmup 32 --iterations 1024 --variants off s256 --rounds 2)
cold=(--case pool-read --sequence second --warmup 0 --iterations 1 --variants off s256 --rounds 4)
formal=(--case pool-read --variants off s256 --rounds 8)
pair_plan formal "${formal[@]}"
# B
owner_one formal "$DIRECT_POOL_B" 16
# A
pair_run formal "${formal[@]}"
```

- 1 MiB slab 中，`K=floor(bytes/584)`，行池实占 `K×584`，每槽 scratch 为 `floor((slab-K×584)/(8×窗口数))×8`。sync 单槽，event/tiled 双槽。首批 511 个常规缺行需 298,424 B，融合提交还要加每个描述符 24 B。512 KiB 行池配 event 单槽只有 262,360 B，普通首批将被拒绝。mapped 若直填不成立也要容纳全部冷数据。保持各对照的 slab 总量相同。超限列容量拒绝，改用小窗口或小 tile 另测。严禁仅扩大候选总预算。
- `hot` 每次恢复 HBM，行池不会逐次清空。它用于测高复用与模板开销。检查 warmup 内真实首读，稳定样本可能全命中，不能据此证明物理网络可用。`cold` 以全新进程测冷启动。`decode` 为主要指标，全 128 步、去首步 127 步、追加步、普通步和最终排空分开报告。
- 对比映射保持变量一致。先 `off/s256` 判定 compact 缓存，`m0/m256` 判定 mapped 缓存，`m256/d256` 和 `m512/d512` 判定直填，`off/m0` 才能解释 GPU 访问介质变化。对照每条路径的有效队列参数及绑定开关。对相同容量分别扫准入和 LRU。每种流水先比较同一流水的开关组，再做跨流水比较。用 `--tile-pages 2/4/8/16` 探索粒度。
- 用相同的执行依赖和提交语义保留四类实际驻留基线。使用第 4 节 `campaign` 执行 `--steps 128 --rounds 8 --cases hbm native pinned local read pool-read write`。单列不带行缓存的 `pool-read-adaptive`，再用获胜行池对照精确与自适应两种基线。每轮都先 `schedule` 并按清单备好两种 owner。需要跨脚本合并比较时用 `lab_review.compare` 验证工作负载一致，按同一时间段交替运行完整配对，禁止用不同时段独立均值伪造配对。保留 B 的窗口档位、A pinned 总预算、GPU 热槽和 DS 内存预算。
- `--tail private --seal-every 1/4/0` 分别测每行、每 4 行、结束一次的语义。尾行走私有路径时不能计成行缓存命中。改变快照频率可能改变故障恢复点，必须与相同提交语义的对照配对。

### 5.4　验证泛化和容量约束

HS-023 存在重复和交替选择。旧 Python 引擎的 125 个全命中批里 123 个曾复用模板。原生几何模板的含义不同，不能把计数直接横比。至少增加一份未参与调参的轨迹，优先现场获准的匿名索引，仅保留聚合值。否则在现场独立测试文件实现以下受控输入，先对独立字节参考和 attention 做一致性校验。

1. 扫描、均匀随机、固定热点、热点迁移、突发冷读、多请求交错、相似命中率不同访问排列。额外测只禁用模板，保证行池仍开、模板复用为零。按复用距离与容量 K 的比例分桶，给出工作集在 K 附近的拐点。
2. 独立夹具选择 1/8/32/108/256/511 行，控制同页密度、连续行与离散行、扇出、首批突发，报告实际缺行和页数。能实现时增加 1/4/8 个交错请求与多层预算，记录被占用的页索引、pinned、guard、B lease、CPU 元数据和模板峰值。未做真实模型时禁止宣称真实 TTFT、TPOT 或 10 GB 级容量收益。
3. 主指标为配对 onload p99、含写整步 p99、含排空摊销和 A/B CPU，每轮保留原始数量和分位。至少 8 个独立 128 步进程配对，127×8=1,016 个活跃步，给出以整个序列为单位的自助法置信区间。相同两种模式产生更多样本无法提高轨迹多样性。另做独立留出复验。

### 5.5　计数与深度剖析

- 以下为固定模式。对每个实际启用行缓存的精确读取 tile 核验 `direct_bytes=584×row_cache_misses`，`row_cache_tiles=direct_transfers+row_cache_full_tiles`，`hit_fraction=hits/(hits+misses)`。多目的扇出下唯一行数和目标行数不同。全命中不应新增数据读、WR、CQE 或远端请求，但仍有本地规划、描述符和 GPU 操作。计数缺失需区分功能关闭、数值零和不可观测。用所有者和消费者两侧证据确认。
- compact 热行复制应为 `584×hits − row_cache_reused_bytes`，mapped 两项都为零。回填复制为 `584×(admissions−direct_rows)`。分别核对直接放置占冷行和准入行的比例，忙槽、碎片、旧布局边界与预算不足在诊断轮分类。只有 interleaved 会强制行间交错，packed 同页按 value 和 scale 分段，跨间隙不合并。直填数为零时不能声称生效。mapped 仍有 PCIe 流量。混合模式 `read_lab_hybrid_cold_bytes = read_direct_h2d_bytes = direct_bytes`，H2D 次数等于冷 tile 数，全热时回到 mapped 算子。
- 本机租约路径统计 `direct_local_copy_bytes+row_cache_fill_copy_bytes+row_cache_hit_copy_bytes`。跨机分别统计网络载荷、A 的 DRAM 复制、显式 H2D 和 GPU 对 mapped 内存的读，禁止将它们计为同一种带宽。核对 `direct_control_calls`、WR、SGE、post、CQE、空 poll、设备带宽、队列等待、A/B 内存带宽和 CPU。冷、混合、全热、模板复用、驱逐及无模板分别列 p50/p95/p99。
- 逐步记录 HBM 判定 → C4 plan → `_rows/_select/_reserve` → 缺行范围 → B 到 A 可见 → `_publish` 和重排 → 描述符及 H2D 或 mapped → scatter → attention → 新增写回。`direct_visible` 跟踪区间在开行池时包含规划和拼接。`read_direct_visible_ns` 仅含传输或本地预留，模板复用可能根本没有此字段。`row_cache_plan_ns` 与 `row_cache_assemble_ns` 是子阶段，勿与父区间重复相加。`summary.row_cache` 按所有非预热步计，`direct_active` 对 decode 去首步。报告相同分母。
- 对齐慢步和普通步的 CPU 提交、GPU 事件、等待、SDK、URMA 和调度。Python 看 `_reserve` 重复扫描、字典与数组转换。原生看 `Cache::decode/select/chooseBank/plan/remap/commit`、LRU 指针访问、页号表、重排 memcpy、跨窗口占用、描述符打包和 event 等待。Release 内联时另用同优化级别带调试符号的构建采样，按 build-id 和指令地址对齐。`native_metadata_bytes` 只含原生分配估算，另报 Python、锁页和 GPU 峰值。若需细分打点，使用默认关闭的诊断开关并测探针扰动。

### 5.6　独立验证 R9 的 DataSystem 租约与单边 READ

此前“DataSystem 原生远端读租约 + 单边 READ”需要给出两层证据。B 端由 SDK 原生 `acquire_scoped_reads` 和 `ReadLease.shm_region` 固定不可变 SHM。跨机的授权、段导出、A 端预导入与单边 READ 由扩展协议和 provider 实现。**当前没有可直接复用的 DataSystem Worker 内置远端 MR 导出服务。** Lab 的 `pool-read` 与 R9 的 `pull-host` 各自验证这套思路，互不替代。此处只做 staged 主存目的端，禁止把它写成 RH2D。

先查现场是否已有人在跑 R9。能复用同提交、同条件的可信证据就引用现场索引，核对缺口后只补缺。否则在 Lab 结束并排空后，开独立环境做这一组。保留 Lab 工作树和补丁。R9 使用不同的 SDK、配置、命名空间和传输模块。现场允许的专用双机若无法换栈，先完成构建、协议和软件验证，将硬件组明确列为受阻。禁止复用另一任务占用的端口、凭据和设备队列。

按第 1 节 HTTPS 方法分别获取以下提交。每个仓库执行 `git cat-file -e "$sha^{commit}"`，不要把分支最新文档和固定实现混用。

|仓库|分支|固定提交|
|---|---|---|
|`https://github.com/bitianyuan123/onload_tests.git`|`codex/hisparse-r9-compat`|`b0c0149c497f39626eee6858ddafe5edf4f3c288`，代码同 `ec49accf90fc3afd242fed25fa9418e6fc0fc4c5`|
|`https://github.com/bitianyuan123/yuanrong-datasystem.git`|`codex/hisparse-r9-compat-b089`|`5c50cdd14138aab4a429ae292067805af2327e1b`|
|同上，独立的主线兼容组|`codex/hisparse-r9-compat-mainline`|`b308c674a2b5cb76638d71e210535fcbfdf1f168`|
|`https://github.com/bitianyuan123/vllm.git`|`codex/hisparse-r9-compat`|`bc0c5ce6da5296238aff340b3981d209461cc10c`，仅需真实框架复验时使用|

在 **R9 工作树** 读取 [r9-pull-field.md](https://github.com/bitianyuan123/onload_tests/blob/b0c0149c497f39626eee6858ddafe5edf4f3c288/docs/compat/r9-pull-field.md) 第 1 节构建与软件检查、第 2 节 host 方向、第 3 节 provider 装配和第 4 节 staged 环境变量。只引用这些技术步骤。获取源码、权限、范围和交付按本任务执行。跳过旧文档的仓库获取命令。固定工作树内另读 `docs/compat/r9-pull-control.md`、`r9-pull-native.md` 和 `r9-pull-shm.md`。两端重新激活 R9 的 Python 和动态库，清除 Lab 专用变量并核查导入来源。`RUN_ROOT/core` 指向 R9 工作树，`OUT` 为本机本轮新目录。

1. B 使用真实 DS 独占放置，先做 SDK SHM 探针。它验证真实 SHM 地址、驻留和守护，传输部分为软件模拟。检查准入和退役流程。A 端的 `site_read:make_probe` 和 `site_pull:make_pull` 是现场适配点。按原生示例复用合法的 Jetty/CQ、鉴权及完成可见性实现，核实 `hisparse_onload.pull_transports` 中已注册 `site_pull`。缺少工厂时可在本轮隔离工作树补接、测试和留存补丁。无法建立真实链路时明确阻塞接口，禁止改用 mock 冒充通过。
2. B 端 `OwnerMetadata / OwnerReadPool` 核实授权来源、命名空间、角色、代次和 owner。`OwnerReadControl / ReadControl` 只负责准入、更新、退役和断开。A 由 `NativePullBinder / PullTransport` 使用预导入段与同一块 CUDA 锁页、URMA 本地注册的主存。`demand_prepare=False` 属于传输实例构造选项。本机 `check_live` 不得恒真或每批重新访问 B。验证错误版本、会话重用、撤权、断联、迟到完成和回收。
3. `DS_STAGED` 为 staged 原生 packed intervals。`DS_PULL_HOST` 为 staged，配置 `"read_transport":{"provider":"site_pull","foreground":"read"}`。两者都关闭主存缓存和后台回填，去掉 GPU WRITE 与 RH2D 配置。先验单口真实 host READ。配置、依赖和设备证据满足后再跑双口。下列命令分机执行，不能因某项受阻跳过其余独立对照。

```bash
# B，真实 SDK 与 SHM，模拟传输
python3 -B -m onload_tests.r9_shm_owner_check --config "$DS_B_LOCAL" --owner-id "$B_ID" \
  --steps 128 --chunk-bytes 65536 --max-registered-bytes 8388608 --output "$OUT/shm.json"
# A，需要现场工厂。返回 77 时保存原因并补接，不能计为通过
python3 -B -m onload_tests.r9_read_probe --factory site_read:make_probe --route read \
  --target host --pattern clustered --layout guarded --iterations 32 --warmup 0
# A，确认 host READ、GPU 消费与两端控制协议均可用后
r9_pair=(--arm packed "$DS_STAGED" --arm pull-host "$DS_PULL_HOST")
python3 -B -m onload_tests.r9_pull_compare "${r9_pair[@]}" --out "$OUT/smoke" --steps 16 --budget-seconds 180
python3 -B -m onload_tests.r9_pull_compare "${r9_pair[@]}" --out "$OUT/verify" \
  --steps 128 --diagnostic --reverse --budget-seconds 420
python3 -B -m onload_tests.r9_decode_read_audit --reports "$OUT/verify/packed.json" \
  "$OUT/verify/pull-host.json" > "$OUT/reader-audit.jsonl"
```

正式计分去掉 `--diagnostic`，8 对或更多，按轮交替 `--reverse`，每次独立目录。若预算到达安全边界，单独记录返回码 75，保留未完成原因。固定授权的稳定读取区间应无新增 `pull_prepare_calls / pull_demand_prepare_calls / pull_retire_calls`。交叉核对 A/B 的 Worker Get、QueryMeta、控制消息、端口流量、WR/CQE、源复制、准入和退役。`measured_source_bytes=null` 表示缺少实测。禁止将 `SOFTWARE_CHECK_ONLY` 或未证实的物理传输改写成硬件通过。

R9 默认线性布局与 Lab 的 C4 双平面不同。各自在同轨迹内作差，不拼接两条路线的 p99。若需跨项目比较，先对齐同一批 HBM miss、value/scale、目标、完整性、写回及可见性，逐字节核验。其余能力通过后可按 R9 手册第 4.1 节追加同预算 `packed / packed-rows / pull-host / pull-host-rows`，要求整块双注册 slab 足够。R9 的 staged READ 结果不外推至 SGLang、GPU 直写或完整模型。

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

### 6.1　独立工程优化与多轮复验

先用 v3 最佳、干净 v7、只移植有效历史优化的 v7、再加行缓存的 v7 建立四个对照。记录每项增量及组合后的反向消融，禁止把独立收益相加。若 v3 补丁已全部合入，合并相同组并注明。按观察到的主要瓶颈排序，逐轮推进，直至两个连续迭代无可靠收益、能力受阻或明确硬件上限。不得为满足轮数保留有害改动。

- 规划与元数据主导时，用上面的 engine 和 templates 配对定位剩余成本。区分每批一次的 Python 调用、逐页 ObjectRef 查表和原生逐行处理。尝试合并两段原生计划或把已验证绑定随计划传递，保留版本、作用域和目标冲突检查。
- 重排主导时，从同轨迹的 compact 复用、mapped、packed 和 hybrid 选基线。按变化工作集、退役频率和前台 stall 判断是否还需调整窗口划分、布局和访问密度策略。只在两平面全部可见后发布。
- WR 和通知主导时，先用 fill 对照核对冷热行的连续性和 post 填充率，再按 provider 能力单独改变 chain、depth、cq_batch 和 SGE。比较同等冷读字节的成本。保留乱序、部分提交、超时和隔离验证。批量 poll 不能直接算作 CQE 减少。需跨间隙合并时单独以无行池 adaptive 作基线，另做预算、重映射和完整性验证。
- 命中率低且 CPU 高时，优先做扫描旁路、分段 LRU 与二次准入对照。先用 v7 决策日志定位误判。试验占比高时评估缩短旁路、候选裁剪、顺序偏差和持有期，流量受限时评估带宽预算和请求剩余长度。每轮只改变一个机制，保留冷启动代价和相变恢复时间。不能读取未来 TopK。异步回填要有显式状态、版本检查、事件和安全回收。
- 第一轮以最大可消除耗时为目标，第二轮针对复测后剩余的主瓶颈，之后重复定位、假设、反证、代码和测试、故障回归、独立配对、保留或回退。回退后仍保留差异和证据。最终从干净基线重放保留补丁，在独立留出集复验。若未胜过最佳无行池策略，明确给出原因和关闭范围。无权修改的环境或物理能力缺失时，标记阻塞并继续其余组。

## 7　现场本地归档与最终答复

全量原件只留在获授权的现场临时区，绝不上传或传出。脱敏交付目录最多 50 个 UTF-8 纯文本文件，每文件不超过 5,000 行、每行不超过 16 KiB。禁止二进制、base64、压缩包、perf.data、原始内存、机器名、地址、内部路径、证书和凭据。按 [现场检查脚本](lab-staged-field.md)第 6 节检查数量、行数、编码和链接，再逐项复核敏感信息。合并按轮表格，长 JSON 转字段受控的 CSV 或多行 JSON，不直接复制大型单行 comparison。

优先合并为一张历史优化总表，覆盖 v3 每个优化及现场补丁、原池、行池、R9。各行报告起点与提交、实际生效证据、对照与控制变量、测量范围、p50/p95/p99 与配对区间、CPU、内存和链路字节、退化或受阻原因、保留或回退及证据索引。给出 v3→当前版本的缺口清单和已验证组合。另附各放置下 off、固定最优与动态的独立配对表、动态候选生效与未入选原因、探测开销与额外流量、决定切换的原始窗口样本、相变恢复和留出集结论。至少包含环境及构建指纹、脱敏命令、版本清单、覆盖矩阵、独立轮次及样本量、异常与跳过原因、四场景分段对比、SDK 逐次样本、CPU/调度/缓存/函数和指令热点、WR/CQE 与链路证据、假设和反证、每轮保留或回退决定、正确性和回收证明。保留全部异常的分类计数，按轮分层抽取慢调用和固定随机种子的普通对照，注明抽样率和时钟、单位、分母、丢样、结果校验摘要及现场原件哈希。每个仓库和基线分别输出可应用的文本补丁及测试，包含新增文件，复验 `git apply --check` 和完整重放。不要包含二进制 diff 和现场配置。结束时恢复本轮改动的临时服务、亲和性和测试对象。

最终只在现场会话中总结成果与本地归档索引。明确能证实哪些真实 Worker、CUDA、FlashInfer、URMA 行为，哪项优化实际改善多少，哪些仅转移时间或改变恢复语义，下一步还缺什么证据。

最终在现场会话先回答 v3 哪些优化被证实或否定、哪一段实现了零复制、跨机控制往返是否消除、行缓存还有多少增量收益。随后输出一页结论、一张分场景对照表、一个归因到具体线程或函数的慢步案例、真实链路证据、至少一组独立优化复测记录及现场归档索引。区分已验证、仅模拟、暂不支持和受阻。明确建议是否采用自动策略、本地是否开启、远端是否开启、采用的行池大小、策略、映射和流水、适用条件与回退条件。
