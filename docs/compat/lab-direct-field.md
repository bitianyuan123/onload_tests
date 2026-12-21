# 现场 Agent v3 · 归档 02 之后的独立任务 · hisparse-lab Worker、批量 READ、聚合 WRITE 与异步封页

请在 hisparse-lab 原测试环境，独立完成以下 staged 双机验收、同负载性能比较、剖析、修改、反证、复测和补丁归档。可以新开会话，无须历史上下文。目标是在 A 的 DRAM 无法驻留全量 KV 时降低持续 decode 的 p99、CPU 开销和读放大。A 有 GPU，B 持有 DataSystem 冷页。本轮路径均经过 A 主存，不做远端直写 HBM。严禁把本机 CPU mock 数据标为现场 DMA 或 GPU 收益。

从干净代码复现，先保证真实 Worker 路径和参考输出正确，再独立完成系统剖析、代码优化和配对复测。执行到可以给出可重放的结论，不要停在建议清单。授权资源受限时，继续其余独立实验，列明未完成的单元和原因。以下用 Bash，A、B 分别开独立终端，替换尖括号内容。所有路径与设备信息从本次现场核实。

**先完成当前 v2 会话，回收后新开独立会话执行以下任务。** 不得在原进程、原工作树或原端口上叠加本轮变更。先读取[分支与版本](lab-archive02-versions.md)。

## 1　范围与准备

- 仅用授权的隔离测试资源。仅通过 HTTPS 拉取公开源码，禁止向外发送任何文件、日志、补丁或数据，禁止 push、提 PR、上传、外部符号查询。不要覆盖他人的未提交修改，不要修改共享驱动、固件、全局网络或生产服务。测试数据、凭据、设备地址和完整跟踪留在现场受控目录。
- 新目录用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b "$branch" "$https_url" "$dir"`。复用已有检出时，按下列仓库和分支设置变量，用 `GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$dir" fetch --no-recurse-submodules "$https_url" "$branch"`，无需改写原有远端。核对固定提交并另建干净工作树。不要在 URL 中嵌入凭据。
- 先读 [Worker 与流水设计](lab-worker-pipeline.md)、[上轮证据复算](lab-archive-01.md)、[原环境](lab-environment.md)、[SDK 与系统分析](lab-staged-field.md)以及[剖析方法](lab-profile.md)。使用 Lab 原记录定位环境，逐项核实两端实际版本。原环境曾使用 aarch64、4090 D、SM89、Torch 2.7.1/CUDA 12.6。IP、NUMA、设备、EID、网络模式、DataSystem Worker ID 全部重新探测，只在现场使用。
- 源码为 `https://github.com/bitianyuan123/onload_tests.git` 的 `codex/hisparse-lab-archive02`。代码基线 `66a6b874cbc89f159358dae812300a71f9958643`。在两台机器取同一包含本任务的分支提交，核对下方代码差异。若头部已有后续改动，使用该代码基线的独立 worktree 保留文档。v2 原代码为 `02c778414a76c130a20679aa03c8f699e4e7405b`，仅用于独立对照。归档 01 的代码为 `6bec1b181e768d73accc0e682f2b09930271a01d`，现场另加 CTP 适配。禁止将旧协议和新协议混跑。禁止直接在他人工作区切分支。
- 参考源码为 `https://gitcode.com/weixin_43325008/hisparse-lab.git` 的 `feat/hisparse-ds-4090d`，固定 `45fe4a1ccdae192987f0ef3e867b910e5b80cce5`。vLLM 为 `https://github.com/bitianyuan123/vllm.git` 的 `codex/hisparse-r9-compat`，固定 `31c9d6cc8950172e767c019109c39cbb39944166`。大仓库可复用符合提交的干净检出。
- DataSystem 用 `https://github.com/bitianyuan123/yuanrong-datasystem.git` 的 `codex/hisparse-r9-compat-b089`，固定 `0d7f0353c8870fad21423f55273389f60b22f1d4`。可用同样方法复验 `codex/hisparse-r9-compat-mainline`，固定 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4`。同一组客户端、Python SDK、Worker 采用配套构建。历史 0.8.2 wheel 只作旧路径对照。新路径依赖 R9 `data3` 和跨私有作用域借读。不要把历史 wheel 配合旧 Worker 的结果标为新路径。
- 建立独立的两 Worker 集群，A、B 都用过往验证过的隔离端口、鉴权和容量预算。`DS_BASE` 指向本机 0600 私有 JSON，含 `local.host/port`、`owner.host/port`、可选 `client_options_file`。A 配 local=A、owner=B。B 的授权进程按 owner=B 打开本机 SDK。去掉 host_cache、RH2D、其他插件配置。先用原环境指南核实 A_ID、B_ID、B 独占放置、A 读写、删除及常规 URMA 状态。
- 上轮 B131 现场 RM/CTP 成功，RTP 导入失败，借用只读视图注册失败。现在两端均显式设 CTP 和 arena，重新编译，勿再应用旧的 CTP 或 fast-scatter 补丁。A 端发 READ 或 B 端发 WRITE。DataSystem 自身 `enable_urma` 只影响原有通信路径。单看它或只看 `urma_perftest` 成功均不能证明新代码已上网。先确认真实加载的 liburma、UDMA provider、内核和固件，设备是否单口或 bond，直接节点之间实际可用的 TP 模式。若仅支持其他 TP，先运行同等方向合法的独立探针，按对应 UMDK 版本和本地源码做独立适配、保存差异并重新验证。禁止把 TCP 数据回包伪装为 URMA。

若现场仍有上轮 archive-01 原件，先在本地运行 `"$PY" -B -m onload_tests.lab_archive01 "$ARCHIVE_01"` 复算 53 行矩阵，不执行归档脚本。上轮使用 CUDA 与 FlashInfer，但未走 Worker 回调。第 2 步 108 行 / 28 页 / 63,072 B，本机 SDK 每步 14 次合计平均 5.291 ms。持续回放直连组增量写占 52.3%～66.9%。这些只用于排查，所有新对比都要重建基线。

## 2　两端构建、权限和配置

在 A、B 各自的 Bash 环境定义 `PRIVATE, LAB_ROOT, PY, DS_BASE, URMA_INCLUDE, URMA_LIBRARY`，A 另定义 `LAB, VLLM, A_ID, B_ID, RESOLVER_LIB, ATTENTION_LIB`，B 也要有 `B_ID`。`PRIVATE` 使用本次专属绝对路径。`PY` 为安装了对应 SDK、NumPy 的解释器，A 还需要可用 PyTorch CUDA 环境。`URMA_INCLUDE` 直接包含 `urma_api.h`，`URMA_LIBRARY` 为真实库绝对路径。

```bash
set -euo pipefail
umask 077
cd "$LAB_ROOT"
base=66a6b874cbc89f159358dae812300a71f9958643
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

协议版本由实现设为 2。两端 `tp_type,compact_io,source,max_pages,slab_bytes,depth,chain,cq_batch,max_sge,timeout_ms` 必须一致。`max_sge` 可先用 6，支持后单测 13。本轮 UDMA 一个 READ WR 只覆盖同一远端段的连续区间，链式提交多个 WR。WRITE 可按有效 SGE 上限聚合多个 B 源。`max_pages` 至少覆盖 64 个历史页及 1 个尾页。`slab_bytes` 是 OS 页大小的整数倍。`control_timeout_s` 要覆盖最长无控制消息的 READ 和剖析停顿。


## 3　准入与失败处理

B 启动授权进程，每个 A 探针或直接组占一次会话。先按下面两次成功连接验证。每次更换参数后两个进程都需读取更新配置。B 有独立的等待日志和退出确认。非直接对照组不连接该服务。

```bash
# B
"$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" \
  --direct-config "$DIRECT_B" --sessions 2
```

```bash
# A，确认 B 输出 LISTENING
for mode in read write; do
  "$PY" -B -m onload_tests.lab_direct_probe --mode "$mode" --iterations 16 \
    --config "$DS_BASE" --direct-config "$DIRECT_A" --owner-id "$B_ID" \
    > "$PRIVATE/probe-$mode.json"
done
```

1. 每组必须得到 `VERIFIED`、`direct_closed=1`、`direct_entries=0`、`reclaimed=4`，WR 数等于 CQE 数。两组各完成 49 次传输。48 批稳定阶段 READ 的 `steady_control_calls=0`，WRITE 为 48。检查正序、错开 4096 B 的两段、异长、跨页及版本替换后的字节。B 对应输出两次 `DRAINED`。以时间窗内端口读写方向、设备计数、队列统计和应用校验相互印证。不要在设备上提交违反 URMA 约束的多远端源 READ。
2. 先跑完 arena 正向准入。另开独立探针尝试 `borrow` 精确注册原始只读视图。如果只读 VMA、对齐、注册重叠或设备权限拒绝，保存实际错误和安全释放证据，另建 `source=arena` 配置重试。禁止把原 SHM 区间扩展到其他对象。arena 为受信会话独占，一个版本在 B 多复制一次，不能标成 B 零拷贝。两种策略能用时都测。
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
smoke=(--steps 8 --rounds 1 --diagnose --cases hbm native pinned local read write)
schedule smoke "${smoke[@]}"
```

B 对应启动授权进程，`N` 为本次正数。上面 smoke 为 2。0 时不启动。多轮合并启动时按清单累计总数。不同协议、不同源码、不同参数分批启动，避免旧 owner 继续服务新实验。

```bash
start_owner() {
    local label=$1 n=$2
    "$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" \
      --direct-config "$DIRECT_B" --sessions "$n" 2>&1 | tee "$PRIVATE/owner-$label.log"
}
start_owner smoke 2
```

A 等待 B 显示 LISTENING，执行 `campaign smoke "${smoke[@]}"`。以后对每个数组采用相同的 schedule → B 启动 → campaign 顺序。每个 arm 为独立子进程。子进程失败应保留输出并从新目录重跑该完整配对。某个 arm 不具备条件时，单列 BLOCKED，删去该 arm 另建标识明确的矩阵。旧进程如有未排空设备访问先隔离。

**每轮检查以下条件。**

1. `summary.json` 全部 VERIFIED，逐条复算 `steps.jsonl`，各组输入、输出和轨迹指纹一致。CUDA 证据包括 `resolver=lab_cuda`、`attention=lab_sm89`、两份库摘要、`worker.attention=flashinfer_sm89_cuda`。检查加载来源，不能跳过源码校验、字节校验、最新槽、值/scale/padding、标签、LRU、guard 或 attention 相等检查。
2. DataSystem 组必须 `worker_class=HiSparseConnectorWorker`，`registered/shared_store/host_meta/closed=true`，9 个热页。正常 128 步有 40 次 mirror、161 次 swap、128 次热区 attention。`hbm/native/pinned/mapped` 只使用 V4 回放，DataSystem 注册和回调计数应空。先核验第 2 步 108 行 / 28 页。第 1 步普通缺行 511，最新行 1。128 步共 14,134 行，8,254,256 B。
3. `local` 全量借读一次历史工作集，检查本机副本、64 个初始租约、`direct_local_copy_bytes`、SDK 窗口峰值和释放。`read/write` 初始、就绪、结束三个 A 副本检查均为 0。直连数据批均无新 SDK 借读、物化或 prepare。诊断轮复核 `client.jsonl` 和 `read_native_calls`，无采样时不能凭 `sdk_reads=0` 下结论。WRITE 控制次数等于传输批次，READ 为 0。验证 WR=CQE、字节和实际调用方、A/B 都有匹配流量证据。网络方向必须为 B 数据到 A 主存。
4. 异步组检查 `direct_slot_completions` 与传输批次数、旧版本拒绝、事件未完成时槽不覆盖。结束时窗口、活动槽、授权和回收残留均为 0。每个 DS 版本核查数据、意图、回执三个键，128 步同步及逐行后台提交共 288 键，每 4 行一次 216 键，结束时一次 195 键。`acknowledged=32`。检查 B 的 DRAINED 数和健康状态。`--steps 8` 只有两次追加，按实际步数折算。
5. 先在替身注入乱序、部分接受、超时、旧 ticket、坏版本、异步异常、错误槽及回收失败，核对错误阻断 attention。实机负向测试按第 3 节的隔离要求。检查源码和配置的一致性后再进入性能矩阵。

## 5　同负载对比与分段计时

以下为 A 的命令模板。先准备数组，再逐个执行。`fixed` 对照固定第 2 步，不产生新写入。`decode` 保持连续 128 步，每 4 步追加一行。优先完成主矩阵，再按证据筛选候选。不在性能轮开启 profiler、详细日志、`--diagnose` 或 `--fence`。

```bash
core=(hbm native pinned local read write)
fixed=(--sequence second --iterations 1024 --warmup 32 --cases "${core[@]}" mapped)
decode=(--steps 128 --cases "${core[@]}" mapped)
sdk=(--steps 128 --cases local local-page-2 local-page-28 local-exact-2 local-exact-28
     remote-page-2 remote-page-28 remote-exact-2 remote-exact-28 read write)
policies=(--steps 128 --cases local local-adaptive local-scale-span read read-adaptive
          read-scale-span write write-adaptive write-scale-span)
pipe=(--steps 128 --tile-pages 8 --cases read read-event read-tiles write write-event write-tiles
      local local-event local-tiles)
tails=(--steps 128 --cases read read-async read-checkpoints read-private
       write write-async write-checkpoints write-private local local-async local-checkpoints local-private)
gpu=(--steps 128 --cases native pinned mapped local local-mapped read read-mapped write write-mapped)
final=(--rounds 8 --steps 128 --cases native hbm local read write local-combined read-combined write-combined)
schedule fixed "${fixed[@]}"
# B 已按本次清单启动后，A 执行下一行
campaign fixed "${fixed[@]}"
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

另建独立进程运行 `lab_fabric_bench --lab-root "$LAB"` 可复现本机模拟开销，只允许加载测试替身，不参与真实硬件验收。为分离 CPU 计划和协议成本，对比 `HISPARSE_LAB_PLAN=python` 配 `HISPARSE_LAB_SLOW_SCATTER=1`、Python 连续描述符、native 连续描述符，再只切两端 `compact_io=false/true`，分别重启。保持其他配置和输入指纹不变。

### 归档 02 追加验证

先保留正在运行的 `lab-direct-field-v2.md` 结果和基线，不中断现有进程、不覆盖库、不更改其亲和性。完成和清理后，本轮用新目录、新构建和同样的现场资源做配对。复查 [归档 02](lab-archive02.md)、[图册](lab-archive02-atlas.md) 和 [版本表](lab-archive02-versions.md)。旧归档是固定第二步同机 owner，不能用其 795.61 µs 充当跨机或 Worker 的验收阈值。不要把报告中的旧快照覆盖到新代码上。

1. A 上另备 `DIRECT_LOOP` 和 `DIRECT_LOOP_OWNER`，分别为 A 的读端与同机授权进程参数。两者 `owner_id=A_ID`，证书、对端指纹、端点资源及监听地址按同机实际配置，使用单独控制端口。仍保留 `DS_BASE.local=A, owner=B` 两个不同 Worker。授权端 `--local-owner` 仅在进程内将 owner 目标覆盖为 A。先验证本机双端点和一致性，不支持就注明缺口，跨机组继续独立执行。
2. A 分别在不同终端执行下列调度与授权命令。通常只有一端需要 owner。混合组分别按 `local_owner_sessions` 与 `remote_owner_sessions` 在 A、B 启动，不能各使用两者之和。A 的本地 owner 与普通 `local` 共享内存读取分列。固定步 A 副本为 64/64/64，连续同步提交最后为 65，私有尾页保持 64。跨机 direct 应为 0/0/0，另要给两端端口字节差、时窗和空载对照。

```bash
export DIRECT_LOOP
loop=(--sequence second --warmup 32 --iterations 1024 --rounds 2 --cases local loop-read loop-write)
schedule loop "${loop[@]}"
# 同机独立终端执行，确认 LISTENING 后再在原终端运行 campaign
"$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --local-owner \
  --direct-config "$DIRECT_LOOP_OWNER" --sessions 4
campaign loop "${loop[@]}"
```

3. 先用第 5 节主矩阵建立相同 Worker 对照，再在诊断轮和计分轮分别执行以下单变量配对。每次先运行 `schedule`，按清单启动对应 owner 后调用 `campaign`。同一目录名不可复用。示例为本地、同机和跨机各一组。将 H2D 和 shape 对照扩到 `local/read/write`，将 tiles 对照扩到所有 tiled 组。每轮检查 `runtime.flags`、线程数、实际规划后端、`read_direct_native_tiles`、H2D 调用数及字节，未生效的对照作废。

```bash
bindings=(--steps 128 --rounds 8 --cases local --ablate local-bindings)
shape=(--steps 128 --rounds 8 --cases local --ablate shape)
planner=(--sequence second --iterations 1024 --warmup 32 --rounds 8 --cases loop-read --ablate planner)
tile=(--steps 128 --tile-pages 8 --rounds 8 --cases read-tiles --ablate tiles)
submit=(--steps 128 --rounds 8 --cases write-event --ablate h2d)
schedule bindings "${bindings[@]}"
campaign bindings "${bindings[@]}"
schedule shape "${shape[@]}"
campaign shape "${shape[@]}"
# 下列三组分开，逐组在对应终端启动 owner，另一个终端运行 campaign
schedule planner "${planner[@]}"   # A owner 16 次
schedule tile "${tile[@]}"         # B owner 16 次
schedule submit "${submit[@]}"     # B owner 16 次
# 确认各自 LISTENING 后分别执行
campaign planner "${planner[@]}"
campaign tile "${tile[@]}"
campaign submit "${submit[@]}"
```

4. `binding_cache_entries` 是 direct JSON 的本地参数，默认 0，范围 0 到 16。重新启动会话，先比较 0 和 8。READ 查 A，WRITE 检查 A 和 B 两端，报告 `direct_after_close.direct_owner_*`。对照固定第二步、128 步和页序轮换，统计命中、未命中、退役失效和驱逐，不能只测重复页序。默认三个数值线程池均为 1。恢复多线程时明确设置三项数值并导出 `HISPARSE_LAB_MULTI_OMP=1`，确认 runtime 中的实际值。禁止在存活会话中突改 owner 绑核。
5. 分别将 planning、binding、合并 H2D 和 event/tiled 的获益项叠加后，按相同顺序复测新的瓶颈。随后用独立保留组再次比较全量 HBM、原生 pinned、普通 pinned、本地共享租约、远端 READ 与 WRITE。每批次统计 CPU、网络、GPU 时间和字节，连续 decode 加上后台服务及末次排空。记录至少一轮反证，保留无收益或失败数据。未在真实设备验收的候选不得标成正式默认值。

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
