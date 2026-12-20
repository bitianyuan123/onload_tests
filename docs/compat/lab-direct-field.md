# 现场 Agent 完整任务 · hisparse-lab 单边批量 READ 与聚合 WRITE

请在 hisparse-lab 原测试环境，独立完成以下 staged 双机验收、同负载性能比较、剖析、修改、反证、复测和补丁归档。可以新开会话，无须历史上下文。目标是在 A 的 DRAM 无法驻留全量 KV 时降低持续 decode 的 p99、CPU 开销和读放大。A 有 GPU，B 持有 DataSystem 冷页。本轮路径均经过 A 主存，不做远端直写 HBM。严禁把本机 CPU mock 数据标为现场 DMA 或 GPU 收益。

## 1　范围与准备

- 仅用授权的隔离测试资源。允许 clone/pull，禁止向外发送任何文件、日志、补丁或数据，禁止 push、提 PR、上传、外部符号查询。不要覆盖他人的未提交修改，不要修改共享驱动、固件、全局网络或生产服务。测试数据、凭据、设备地址和完整跟踪留在现场受控目录。
- 先读 [本轮设计与 12 组实验](lab-metadata-registered-reads.md)第 2、3、4、7 节，再读[原环境](lab-environment.md)、[已有对照任务](lab-staged-field.md)第 1～3、5～6 节与[性能分析方法](lab-profile.md)。使用 Lab 原记录定位环境，逐项核实两端实际版本。原环境曾使用 aarch64、4090 D、SM89、Torch 2.7.1/CUDA 12.6。IP、NUMA、设备、EID、网络模式、DataSystem Worker ID 全部重新探测，只在现场使用。
- 源码为 `git@github.com:bitianyuan123/onload_tests.git` 的 `codex/hisparse-lab-staged`。代码基线 `6fe6c8fec89ba67e6bd79ae8d41d7eeee45c0459`。在两台机器取同一包含本任务的分支提交，核对下方代码差异。若头部已有后续改动，使用该代码基线的独立 worktree 保留文档。原代码对照可单独检出 `e06c7d90e7067d2ca2255eeb0a4bf268aa45dde9`。禁止直接在他人工作区切分支。
- 参考源码为 `https://gitcode.com/weixin_43325008/hisparse-lab.git` 的 `feat/hisparse-ds-4090d`，固定 `45fe4a1ccdae192987f0ef3e867b910e5b80cce5`。vLLM 为 `git@github.com:bitianyuan123/vllm.git` 的 `codex/hisparse-r9-compat`，固定 `31c9d6cc8950172e767c019109c39cbb39944166`。大仓库可复用符合提交的干净检出。
- DataSystem 用 `git@github.com:bitianyuan123/yuanrong-datasystem.git` 的 `codex/hisparse-r9-compat-b089`，固定 `0d7f0353c8870fad21423f55273389f60b22f1d4`。可用同样方法复验 `codex/hisparse-r9-compat-mainline`，固定 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4`。同一组客户端、Python SDK、Worker 采用配套构建。历史 0.8.2 wheel 只作旧路径对照。新路径依赖 R9 `data3` 和跨私有作用域借读。不要把历史 wheel 配合旧 Worker 的结果标为新路径。
- 建立独立的两 Worker 集群，A、B 都用过往验证过的隔离端口、鉴权和容量预算。`DS_BASE` 指向本机 0600 私有 JSON，含 `local.host/port`、`owner.host/port`、可选 `client_options_file`。A 配 local=A、owner=B。B 的授权进程按 owner=B 打开本机 SDK。去掉 host_cache、RH2D、其他插件配置。先用原环境指南核实 A_ID、B_ID、B 独占放置、A 读写、删除及常规 URMA 状态。
- 本轮独立 Jetty 使用 RM/RTP，A 端发 READ 或 B 端发 WRITE。DataSystem 自身 `enable_urma` 只影响原有通信路径。单看它或只看 `urma_perftest` 成功均不能证明新代码已上网。先确认真实加载的 liburma、UDMA provider、内核和固件，设备是否单口或 bond，直接节点之间实际可用的 TP 模式。若仅支持其他 TP，先运行同等方向合法的独立探针，按对应 UMDK 版本和本地源码做独立适配、保存差异并重新验证。禁止把 TCP 数据回包伪装为 URMA。

## 2　两端构建、权限和配置

在 A、B 各自的 Bash 环境定义 `PRIVATE, LAB_ROOT, PY, DS_BASE, URMA_INCLUDE, URMA_LIBRARY`，A 另定义 `LAB, VLLM, A_ID, B_ID, RESOLVER_LIB, ATTENTION_LIB`，B 也要有 `B_ID`。`PRIVATE` 使用本次专属绝对路径。`PY` 为安装了对应 SDK、NumPy 的解释器，A 还需要可用 PyTorch CUDA 环境。`URMA_INCLUDE` 直接包含 `urma_api.h`，`URMA_LIBRARY` 为真实库绝对路径。

```bash
set -euo pipefail
umask 077
cd "$LAB_ROOT"
base=6fe6c8fec89ba67e6bd79ae8d41d7eeee45c0459
git merge-base --is-ancestor "$base" HEAD
git diff --exit-code "$base" HEAD -- hisparse_onload onload_tests patches
mkdir -p "$PRIVATE"
git rev-parse HEAD > "$PRIVATE/base.commit"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" PYTHONDONTWRITEBYTECODE=1 DEBUGINFOD_URLS=""
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_UMDK_INCLUDE_DIR="$URMA_INCLUDE" HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE"
unset HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_PRIVATE_DATA_RECEIPT
unset HISPARSE_LAB_LEASE_BYTES HISPARSE_LAB_LEASE_RESERVE_BYTES HISPARSE_LAB_RANGE_CACHE_BYTES
unset HISPARSE_LAB_MAPPED_GATHER HISPARSE_STAGED_CACHE_BYTES HISPARSE_READ_PROMOTE_RANGES
export HISPARSE_MAP_HOST=0 HISPARSE_PACK_REUSE_BYTES=0 HISPARSE_PACK_MAX_COPIES=0
bash onload_tests/lab_urma_check.sh
# A 设 WITH_CUDA=ON，B 设 WITH_CUDA=OFF
cmake -S hisparse_onload/native -B "$PRIVATE/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DHISPARSE_WITH_CUDA="${WITH_CUDA:?}" \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$PRIVATE/build" --parallel 2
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
  "source": "borrow",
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

两端 `source,max_pages,slab_bytes,depth,chain,cq_batch,max_sge,timeout_ms` 必须一致。`max_sge` 可先用 6，支持后单测 13。READ 的远端源始终只有一个，单条本地目的至多 6 个。`max_pages` 至少覆盖 64 个历史页及 1 个尾页。`slab_bytes` 是 OS 页大小的整数倍。`control_timeout_s` 要覆盖最长无控制消息的 READ 和剖析停顿。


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
2. `borrow` 先试精确注册原始只读视图。如果只读 VMA、对齐、注册重叠或设备权限拒绝，保存实际错误和安全释放证据，另建 `source=arena` 配置重试。禁止把原 SHM 区间扩展到其他对象。arena 为受信会话独占，一个版本在 B 多复制一次，不能标成 B 零拷贝。两种策略能用时都测。
3. 模拟覆盖批量部分接收、错误 CQE、乱序、超时、解除注册失败、错版本、重复 ticket 和 GPU 未完成。实机只在授权的专用实例、安全且可恢复的方式下注入。出现 `QUARANTINED`、未知 DMA、不可确认释放、错误行、越界、短完成或进程异常即停止对应组。先阻止新提交，确认两端旧连接与在途访问已排空或依现场规程隔离设备，再清理资源。禁止根据 TTL、网络断开、进程消失或某个成功 CQE 推定整组安全。不得直接杀掉仍保护在途缓冲的 owner。
4. 真实设备流量要分别给出 READ 和 WRITE 证据，采集空窗、A/B 物理端口或 bond 汇总、连接建立、WR、post、CQE、错误数、回退及可见性。`physical_urma_verified=null` 表示工具无法独立证明物理链路。不得自行把该字段改为 true 充当证据。

## 4　同一输入的对照矩阵

A 定义以下函数。每个输出目录只创建一次，按轮修改 `RUN`。原始参考与新路径使用同一个 resolver、attention、选区、导出格式和计时方式。单独记录计时开关，诊断轮不与无探针轮混合。

```bash
C4=("$PY" -B -m onload_tests.lab_staged --lab-root "$LAB" --vllm-root "$VLLM"
    --device cuda --resolver-lib "$RESOLVER_LIB" --attention-lib "$ATTENTION_LIB")
run_c4() {
    local name="$1" arm="$2" placement="$3"
    shift 3
    local extra=()
    if [[ "$placement" != memory ]]; then
        extra+=(--placement "$placement" --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" --verify-reclaim)
    fi
    if [[ "$arm" == urma-* ]]; then
        extra+=(--direct-config "$DIRECT_A")
    fi
    "${C4[@]}" --arm "$arm" "${extra[@]}" "$@" --out "$RUN/$name"
}
run_comparison() {
    mkdir "$RUN"
    run_c4 hbm hbm memory "$@"
    run_c4 pinned pinned memory "$@"
    run_c4 native native memory "$@"
    run_c4 local-page page local --standard "$@"
    run_c4 remote-page page remote --standard "$@"
    run_c4 remote-exact exact remote "$@"
    for op in read write; do
        for policy in exact adaptive scale-span; do
            run_c4 "$op-$policy" "urma-$op" remote --direct-policy "$policy" "$@"
        done
    done
    "$PY" -B -m onload_tests.lab_review "$RUN"/*/ --out "$RUN/comparison.json"
}
```

每次 `run_comparison` 要 6 次成功的直接会话。B 先按第 3 节启动 `--sessions 6`，A 再执行一轮。若单组失败，检查 B 当前等待状态和已消耗会话数，保留失败目录。之后独立跑可用组合，只将成功且输入签名一致的路径传给 `lab_review`。

```bash
RUN="$PRIVATE/smoke"
run_comparison --sequence second --warmup 0 --iterations 2 --diagnose --fence
# B 重新准备 6 个会话
RUN="$PRIVATE/fixed-01"
run_comparison --sequence second --warmup 32 --iterations 1024
# B 重新准备 6 个会话
RUN="$PRIVATE/decode-01"
run_comparison --sequence decode --steps 128
```

- **定点组**　每步 28 页、108 个真实 miss、63,072 B。exact 传 63,072 B，adaptive 默认 5% 传 66,120 B，scale-span 传 68,168 B。若每 WR 允许 13 个本地 SGE、每批最多 16 WR、深度 64、无额外限制，精确 READ 参考为 184 WR / 12 post，精确 WRITE 参考为 15 WR / 1 post。设备协商不同要解释，不能改统计追平。
- **连续组**　128 步包含首步和 127 个后续步，最新行单独取，32 次增量镜像。检查同一输出摘要，热槽、value、scale、padding、最后一行和 attention 全量核对。参考 `161` 个非空取数批，精确 `8,254,256 B`，adaptive `8,645,928 B`，scale-span `8,946,848 B`。确认 `96` 个版本和 `288` 个键退出后无残留，无 A 整页副本。允许初始准备、增量更新和关闭时的控制调用。READ 同一版本取数阶段必须零控制请求，WRITE 每批一次，两个方向均无逐批 SDK Get。
- **扩展矩阵**　先补本机 `lease`、远端 `repeat/overlap`、原 Lab `lab-pairs/lab-width` 和可用的旧双注册整页对照，采用[旧任务](lab-staged-field.md)对应参数。再按单变量分别对比 `borrow/arena`、默认 H2D+scatter 与 `--mapped`、`depth=8/32/64/128`、`chain=1/4/16/32`、`cq_batch=1/8/16/32/64`、`max_sge=1/4/6/13`、`adaptive --overread-bps 0/100/250/500/1000`。链长不得超过深度。先取端点和当前值，锁定平台期后细扫。两端配置一致。主结果保留成功基线及独立消融，禁止选取最小单次数字作为推荐。
- **覆盖边界**　原 Lab 条件固定，不能把交替回放描述为真实模型服务。用额外合成输入覆盖聚簇、均匀、热点漂移、跨页、重复扇出、小/大 miss、不同有效工作集和负载。新建小型生成器和参考校验时另存补丁、种子和输入摘要。不要修改固定回放的校验指纹。多并发使用独立进程、独立端口和独立预算。当前每会话只有一个提交线程和一个目的槽，不支持跨线程复用。本轮不宣称 RH2D、多物理口、多模型或真实 TTFT/TPOT。


## 5　性能归因与自主迭代

请自行发现瓶颈、实现修改、补测试、复测、归档，不要只输出建议。先建基线并运行 A/A，记录频率、功耗、拓扑、CPU 亲和、内存与背景噪声。按瓶颈选择候选修改，做能推翻自己假设的对照。把起始基线和当前最优版本分别保留。

1. 分开报告历史镜像、连接、准入、每次尾页写回及新授权、首步、后续 onload、attention 和退出。逐步核对 `wall_ns` 与各子段闭合。将 `direct_update` 与 `metrics` 分开，分别比较不含写回和包含写回的逐步时延。不能将跨步累计量、子段 p99 或 CPU 与 CUDA 重叠区间相加。
2. 从 `steps.jsonl`、`summary.json`、`comparison.json` 提取 p50/p95/p99、CPU 时间、有效字节/秒、每步 miss、每页命中密度、源段数、额外字节、WR/post、SGE/WR、CQE/非空 poll、空轮询比例、峰值在途、注册次数及 B 快照代价。分母用去重后 `read_direct_useful_bytes`，分子用 `direct_bytes`。单独列 B 整页校验、A 端物化、H2D 载荷与描述符、端口实际字节。posted 字节不能冒充线缆字节。`direct_control_ns` 对 WRITE 包含 B 端处理和传输。`direct_post_ns` 与 `direct_poll_ns` 是其内部子段。
3. 应用跟踪分开记录 A 计划/元数据、B 获取和导出、命令编码/等待、WR 组装及提交、CQE、可见性、GPU 提交、完成等待。插入更细计时仅在诊断组开启。分别在 A、B 对专用进程采集 `perf stat`、`perf record/report/annotate`，有权限和事件支持时启用 Arm SPE、BPF、ftrace/sched。结合 `lab_profile.py`、`lab_profile.bt`、`lab_wait` 及[剖析指南](lab-profile.md)，覆盖 IPC、futex、TLS 收发、轮询、唤醒、runqueue、迁核、页故障、LLC/TLB、访存热点与函数指令相对偏移。B 的命令线程也要采。先确认空窗和扰动。没有可靠时钟同步时用同机时间差和批次号对应，不能直接相减 A/B 时间戳。工具不可用时记录原因和替代证据。
4. 至少从两个不同主要瓶颈出发做独立实验。READ 碎片多时先对照小间隙合并、批量深度及更低开销的 C 计划装配。WRITE 命令时间高时分离 TLS、序列化、B 校验、网络与设备执行。CPU poll 高时比较降频检查、有限自旋和可证明无丢唤醒的事件方案。GPU 等待高时比较 mapped、描述表重用及双槽事件流水。准入占主导时对照批量固定和快照寿命。新开关必须可关闭，不能跳过权限、版本、字节、故障或消费完成检查。当前每 WR 一个完成，批量 poll 降低软件开销。未证实有序错误传播和跨队列排空前，禁止只报末项 CQE。
5. 每次记录瓶颈证据、预期和反证条件、单一改动、正确性及故障测试结果、配对统计与决策。筛选至少 3 对，保留至少 5 对独立进程，交替 ABBA 及反序。定点每臂每轮至少 1,000 个有效样本。连续每臂每轮至少 8 条完整独立序列，在同一条件下聚合每条 127 个后续步用于估计 p99，按序列或进程成对重采样计算置信区间。禁止对各轮 p99 求平均充当总体 p99。少于 1,000 样本标为探索性。记录收益是否超过噪声、CPU/内存/吞吐是否明显回归。
6. 有效改动更新最优基线。无效或回归在自建工作树回退，保留补丁和证据。继续剖析剩余主要开销，直到连续两轮主要瓶颈没有可信改善，或有明确硬件限制。最后在干净基线上按顺序重放补丁，独立保留集复验并做消融。禁止为了达标筛掉失败组、替换输入或关闭正确性校验。

## 6　只在现场归档

沿用[旧任务第 6 节](lab-staged-field.md)的安全检查脚本。归档最多 50 个 UTF-8 文本文件，每文件不超过 5,000 行，每行不超过 16 KiB。禁止二进制、压缩包、编码二进制、perf.data、原始内存、完整配置、证书、密钥、地址、机器名或可识别的内部路径。原始敏感跟踪只留在现场授权临时区。任何文件不得外传，禁止 push。

归档保留版本、构建与运行模板、参数矩阵、覆盖缺口、正确性、失败及回收证据、每轮配对结果、首步和持续阶段时延、精简原始时序、端口和队列增量、异常与正常抽样、函数和指令相对热点、丢样和工具开销、正负实验记录、可重放源码与测试补丁、应用顺序和哈希清单。先脱敏再审查 patch。按原始基线在干净副本执行 `git apply --check`，逐项应用后复验。仅给出脱敏汇总结论和现场归档位置。明确回答何时 READ 胜出、何时 WRITE 胜出、精准读减少哪些字节、控制与 CPU 增量是否抵消传输收益，以及容量和故障边界。
