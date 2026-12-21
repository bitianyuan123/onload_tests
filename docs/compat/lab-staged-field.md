# 现场 Agent 任务 · hisparse-lab 双机主存中转

**新路径从[直接 READ 和聚合 WRITE 现场任务](lab-direct-field.md)开始。** 本文保留已有基线、工具和归档约束。以下通用对照可在最新独立分支运行。

原始基线优先执行第 1～3 节、第 4 节本机 Get 与租约对照、第 5 节等待归因。确认正确性和回收后扩展其余矩阵，再按第 6 节交付。请独立完成测试、定位、修改代码、复测、反证、回滚无效改动并归档。以 hisparse-lab 的测试环境为准，可以复用它记录的机器、软件与启动方式。只评估远端 DataSystem 经本机 DRAM 到 GPU 的 staged 链路，禁止切换远端写 HBM。不要依赖之前的对话。遇到单项工具或硬件不可用，保留失败证据并继续其他可做的组。任何正确性或完成状态异常都停止受影响路径的性能验收。

## 1　准备独立工作目录

使用已有的授权双机和独占测试服务。可从远端拉取源码。严禁把现场数据、日志、补丁、截图、配置或性能文件传出现场，禁止 push、上传、开 PR 以及外部符号查询。不要改共享驱动、固件、路由、系统全局参数或在用服务。保护原有未提交修改。以下命令按 Bash 执行，变量使用现场复核后的值。

若已有干净 checkout，可采用新 worktree。以下示例从空目录开始，`PRIVATE` 必须是现场受控的绝对路径，留足编译和临时采样空间。

```bash
set -euo pipefail
umask 077
: "${PRIVATE:?}"
mkdir -p "$PRIVATE"
test -z "$(ls -A "$PRIVATE")"
cd "$PRIVATE"
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b codex/hisparse-lab-archive02 https://github.com/bitianyuan123/onload_tests.git onload
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b feat/hisparse-ds-4090d https://gitcode.com/weixin_43325008/hisparse-lab.git lab
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --single-branch -b codex/hisparse-r9-compat https://github.com/bitianyuan123/vllm.git vllm
export LAB="$PRIVATE/lab" VLLM="$PRIVATE/vllm" LAB_ROOT="$PRIVATE/onload"
git -C "$LAB" switch --detach 45fe4a1ccdae192987f0ef3e867b910e5b80cce5
git -C "$VLLM" switch --detach 31c9d6cc8950172e767c019109c39cbb39944166
cd "$LAB_ROOT"
git merge-base --is-ancestor 66a6b874cbc89f159358dae812300a71f9958643 HEAD
git diff --exit-code 66a6b874cbc89f159358dae812300a71f9958643 HEAD -- hisparse_onload onload_tests patches
git rev-parse HEAD > "$PRIVATE/onload-base"
export PYTHONDONTWRITEBYTECODE=1 DEBUGINFOD_URLS=""
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

如分支已有新代码，用 `66a6b874cbc89f159358dae812300a71f9958643` 建独立代码工作树，保留分支文档。大仓库可用已有 checkout，需有脚本、standalone、对应 vendor 和 HS-023 输入样本。不要从实验报告启动历史 SSH 批处理。

先读 [本机借读优化](lab-lease.md)、[专项审阅](lab-staged.md)、[环境复用](lab-environment.md)、[SDK/URMA 路径](lab-rpc.md)、[H2D 对照](lab-h2d.md)、[系统采样](lab-profile.md)。按环境指南的本地交叉校验生成 `history-private.json`，从历史 reader、owner、port、metastore_port、GPU 序号及运行记录定位环境，只在现场私有终端查看。A 为 GPU 读端，B 为远端 owner。已知历史是 aarch64、4090 D SM89、Python 3.11.18、Torch 2.7.1 / CUDA 12.6、nvcc 12.8.93、DataSystem 0.8.2。重查内核、UB 驱动/用户态、网卡、EID、NUMA、PCIe 协商速率、CPU 亲和、GPU 频率和功耗、隔离容量、代理与两端库。历史版本只用于复现，环境发生变化要记录。特别检查 Protobuf 冲突及 B 端运行库。

## 2　建立可证实的通信对照

- 原 Lab 的 `153e3f226b2602a402864ca40fbe04332464406a` 两端模板都关闭 URMA。保留这个负对照。若有旧 wheel 和 Worker，先核摘要，再独立跑原环境整页基线。新驱动 `--lab-client` 用该 KVClient 配分支自带页适配器，只支持 `lab-rows/lab-pairs/lab-pins/lab-width/page/lease/page-copy`。原始脚本数据、移植对照、R9 结果分列。旧服务不能直接按多区间协议测试。
- 独立建立 R9 隔离集群，优先 B089。源码为 `https://github.com/bitianyuan123/yuanrong-datasystem.git`，分支 `codex/hisparse-r9-compat-b089`，提交 `0d7f0353c8870fad21423f55273389f60b22f1d4`。可复核 `codex/hisparse-r9-compat-mainline`，提交 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4`。每套用同版 A/B Worker、客户端原生绑定和 Python SDK，分别记录实际加载摘要。按照本机已有配套构建方式加 `build.sh -M on` 的 URMA 选项，核实 `USE_URMA` 和正确链接库。基线不开诊断。两份可选补丁在 `patches/`，按 lab-rpc 文档分别建原版、trace、gather、trace+gather 四个隔离构建。性能比较时两边关闭详细日志，保留同等编译优化。
- 复用现场可信的集群启动流程和鉴权。指定独立端口、etcd 命名空间、测试对象命名空间及资源预算。不要占用生产实例。按原机容量预留普通对象、副本、在途区间、注册内存及日志开销。先通过同主机、两端各自主读、双向远程读和删除检查，再进入 GPU 测试。

URMA 工具先看本机 `--help`，核实设备是否为物理口或 bond。以下仅保留常见版本的原始用法，实际设备、地址、模式、端口与参数依现场工具调整。只有工具支持且授权端口空闲时运行，两端设备名可不同。

```bash
urma_perftest send_lat --help
# B
urma_perftest send_lat -n 1000 -s 2 -I 128 -d "$DEV_B" --tp_aware --ctp -p 0 -P "$TEST_PORT"
# A 另一个终端
urma_perftest send_lat -n 1000 -s 2 -I 128 -d "$DEV_A" --tp_aware --ctp -p 0 -P "$TEST_PORT" -S "$B_ADDR"
```

常见版本无 `-S` 为服务端，`-p` 选择模式、`-P` 选端口。bond 的可用参数另查，不能预设支持 `--tp_aware`。再用现场支持的 write latency/bandwidth 工具做 584、63,072、1,048,320 B 基础测试。工具成功只说明链路可用。

分别在 A/B 关闭和打开 `--enable_urma`。先禁用提示和自动提升，双端开启时确认实际加载、注册、有效配置、连接、投递与完成。先测空窗端口噪声，再用首次 B 独占且 A 无副本的区间组，核对 B `dma=1`、A `dma=1 rpc_parts=0`、同批次长度、相同结果、WR/CQE 和设备增量。按需给 A 加 trace 补丁，两端仅诊断轮 `--v=1`、`--hisparse_owner_hint_trace=true`，有能力才开 `--enable_urma_perf`。普通整页需看对应 Get 和 QueryMeta 是否携带 payload。A 客户端到本地 Worker 的 TCP 日志不能判断 B 到 A 的链路。只有副本位置、配置或吞吐数字时写“未证实”。缺端口证据不能声称具体物理口，回退或普通回包单列。

## 3　建立相同输入与正确性基线

按环境指南确定 `PY`、`CUDA_VISIBLE_DEVICES`、`DS_BASE`、`A_ID`、`B_ID`、`RESOLVER_LIB`、`ATTENTION_LIB`、`HISPARSE_OPS_LIBRARY`。`DS_BASE` 是私密 JSON，含 `local.host/port`、`owner.host/port`、可选 `client_options_file`，不带 host_cache，模式 staged。A_ID/B_ID 是当前目录返回的两个 Worker ID，每次重建都重新探测。配置中不用历史 ID。不要打印认证数据。

```bash
cd "$LAB_ROOT"
: "${PY:?}" "${DS_BASE:?}" "${A_ID:?}" "${B_ID:?}" "${RESOLVER_LIB:?}" "${ATTENTION_LIB:?}"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
export HISPARSE_MAP_HOST=0 HISPARSE_PACK_REUSE_BYTES=0 HISPARSE_PACK_MAX_COPIES=0
unset HISPARSE_LAB_LEASE_BYTES HISPARSE_LAB_LEASE_RESERVE_BYTES HISPARSE_STAGED_CACHE_ADMISSION_HITS
unset HISPARSE_LAB_RANGE_CACHE_BYTES HISPARSE_LAB_MAPPED_GATHER HISPARSE_STAGED_CACHE_BYTES
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES
"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py onload_tests/test_{exact_reads,scoped_reads,packed_reads}.py
"$PY" -B -m onload_tests.exact_interval_probe --config "$DS_BASE" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$PRIVATE/exact-check.json"
```

上述原生区间探针在 R9 集群运行，旧集群只跑可用整页组。GPU 若与历史不同，先做 CPU 输入对照和可用硬件组，禁止将参考计划标成 SM89 原生。确认 `status=VERIFIED`、`resolver=lab_cuda`、`attention=lab_sm89`、所有输出相等、无未释放租约或超配。`native` 普通行在 GPU 消费计划，最新行仍单独补齐。诊断轮与低扰动轮分开。以下函数在同一个 Bash 会话定义，`RUN` 每轮取唯一值。样例按整组成功编写，能力不足时在自己的执行脚本里捕获退出码，记录失败后继续独立组。

```bash
C4=("$PY" -B -m onload_tests.lab_staged --lab-root "$LAB" --vllm-root "$VLLM"
    --device cuda --resolver-lib "$RESOLVER_LIB" --attention-lib "$ATTENTION_LIB")
run_lab() {
  local label="$1" arm="$2" where="$3"
  shift 3
  local opts=()
  if [[ "$where" != memory ]]; then
    opts=(--placement "$where" --config "$DS_BASE" --owner-id "$B_ID" --consumer-id "$A_ID")
  fi
  "${C4[@]}" --arm "$arm" "${opts[@]}" "$@" --out "$RUN/$label"
}
RUN="$PRIVATE/c4-first"
mkdir "$RUN"
for arm in hbm pinned native; do
  run_lab "$arm" "$arm" memory --sequence second --warmup 0 --iterations 1 --diagnose --fence
done
for where in local replica remote; do
  for arm in lab-rows lab-pairs lab-pins page exact repeat overlap; do
    run_lab "$where-$arm" "$arm" "$where" --sequence second --warmup 0 --iterations 1 --diagnose --fence
  done
done
"$PY" -B -m onload_tests.lab_review "$RUN"/* --out "$PRIVATE/c4-first-review.json"
```

`lab_review` 只接受同输入、设备、输出、预热、计时方式、库和诊断开关的结果。首读、重复读、连续回放分开。返回 77 代表能力缺失或路径证据不全，1 为失败。遇到失败先保存该组信息，隔离失败原因后用新目录重测，其余可用组继续。禁止剔除慢轮、隐藏失败或把 mapped 回退记作成功。`physical_urma_verified` 默认 null，必须在对照台账中单独关联物理证据。

## 4　逐项改变变量

### 优先定位本机 Get，验证持有租约的收益和代价

先读[本轮实现与结果](lab-lease.md)、[慢调用分段](lab-get-wait.md)、[栈采样](lab-wait-tool.md)。要独立回答三个问题。A 已有数据时单次 Get 是否仍超过 3 ms，等待的具体条件与最长分段是什么。租约复用、同预算副本和调整批次各省了多少调用、时间和内存。容量收紧、换版和结束后旧对象能否按时回收。以下结论必须用 Lab 现场数据重建，不能沿用 x86 VM 的时间。

1. 旧 Lab 诊断的 3.011 ms 是每步 14 批的累计差值。分别取 SDK 单次、单步总和、原生 Client access、实际 A 请求数和重试。每次 **先证实 A 本机命中**，同一 trace ID 的 `remoteObjects=0`、SHM 描述、字节数、对象数和成功状态要匹配。A 创建、A 副本、B 独占三类分开，不能以 placement 参数充当物理路径。
2. 先跑 `--ipc configured` 记录当前配置。B089 或支持该参数的历史客户端，再做 `shared/exclusive` 两组。独占仅改变 A reader。核验实参、Worker 独占连接日志和 UDS 收包栈，检查未回退、连接上限和线程数。旧库或 BRPC 不支持时按 77 记录，保留 configured 组。不要在同一对照中改变 Worker、诊断、批宽、内存或算子。下例只在支持且资源足够的独立 B089 集群运行。

```bash
RUN="$PRIVATE/ipc-screen"
mkdir "$RUN"
for ipc in shared exclusive; do
  run_lab "pairs-$ipc" lab-pairs local --ipc "$ipc" --sequence second --warmup 2 --iterations 64
  run_lab "page-$ipc" page local --ipc "$ipc" --sequence second --warmup 2 --iterations 64 \
    --window-bytes 1347840 --acquire 28 --submit 28
done
"$PY" -B -m onload_tests.lab_review "$RUN"/* --out "$PRIVATE/ipc-screen.json"
```

3. 固定 36 页 SDK 窗口、28 页一批，先检查本机，再跑预置副本和远端。`page` 无缓存，`page-copy` 持有自有字节，`lease` 保留 SDK 原始读租约。原 Lab `lab-pins` 和 `lab-width` 另作对照。首轮加 `--diagnose --verify-reclaim`，性能轮撤掉两个选项，保持输入、显存预热和策略不变。确认 `lab_review` 的 workload 一致，仅匹配相同诊断方式的回放。

```bash
RUN="$PRIVATE/lease-audit"
mkdir "$RUN"
AUDIT=(--sequence decode --steps 128 --diagnose --verify-reclaim)
WIDE=(--window-bytes 1347840 --acquire 28 --submit 28 --cache-entries 512)
for where in local replica remote; do
  run_lab "$where-lab-pins" lab-pins "$where" "${AUDIT[@]}"
  run_lab "$where-page" page "$where" "${AUDIT[@]}" "${WIDE[@]}"
  for pages in 8 16 28 32; do
    for hits in 1 2; do
      limits=(--cache-bytes "$((37440 * pages))" --admission-hits "$hits")
      run_lab "$where-lease-$pages-$hits" lease "$where" "${AUDIT[@]}" "${WIDE[@]}" \
        "${limits[@]}" --lease-reserve-bytes 149760
      run_lab "$where-copy-$pages-$hits" page-copy "$where" "${AUDIT[@]}" "${WIDE[@]}" "${limits[@]}"
    done
  done
done
"$PY" -B -m onload_tests.lab_review "$RUN"/* --out "$PRIVATE/lease-audit.json"
```

4. 记录 `cache`、`cache_after_close`、`before_close_window_bytes`、`peak_window_bytes`、`window_used`、`reclaim`、每步 `read_native_calls/keys`、`read_joined_refs`、`read_staged_cache_*` 和 `sdk.write_phase_reads`。分析表按读阶段和增量写阶段各自统计。用 `read_staged_cache_full_hit_batches / read_staged_cache_batches` 算整批免借读的比例，分母只包括成功完成缓存查找的非空批。若分母为零则写未适用，不能把页命中率或无读的空步当作整批免 Get。以 SDK 原生计数、A 请求和 COW 阶段补充交叉验证。固定第二步启用缓存时单列首次预热读和后续热读，零读时无需强行采等待栈。
5. 128 步应产生 64 个历史版本与 32 个新版本。审计前抽样 6 个活键，退出后两个客户端应逐批检查 288 键、残留 0，私有页、待回收列表、窗口及缓存归零。旧库缺 size 接口时不能把审计缺失标记为通过。额外做多轮同进程请求开关、并发读和 COW、取消、延迟 completion、旧版本删除重试、trim 压力和未知完成隔离。授权变更、断连重建和进程退出在专用实例验证，先清理会话，禁止复用旧指针。用 `PageTransfer.trim_read_leases(0)` 区分空闲可回收与仍在途的字节。检查对象数、Worker 空间、共享段、PSS、RSS、高水位和退出后再次分配能力。持租约字节不能与 SDK 窗口重复相加。应用副本、Worker 副本、注册内存和索引要分别计费。
6. 除上述同窗口比较，还要固定总 DRAM 预算，扣除副本与工作空间后比较 lease、page-copy、repeat、overlap、无缓存精准读。必要时在 residency 的 staged 策略设置 `HISPARSE_LAB_LEASE_BYTES`、`HISPARSE_LAB_LEASE_RESERVE_BYTES`、`HISPARSE_STAGED_CACHE_ENTRIES`、`HISPARSE_STAGED_CACHE_ADMISSION_HITS`、`HISPARSE_SCOPED_READS=1`、`HISPARSE_BATCH_ACQUIRE=1`，保持整页读和其他缓存关闭。改变热点漂移、冷热切换、请求数与尾页更新频率，分辨省流量与省整批调用的区别。若单批仍慢，先用第 5 节定位，再按证据优化。若只有热点数据获益，按可验证的预算及工作集选择，不全局默认开启。

### 本机 RPC、合批和精准读取

先检查 HS-090 的 9 种组合，固定 36 页窗口。`lab-width` 每次先清空读句柄，后续 Worker 可能仍有副本。真实冷读要重建对象并检查位置。以下为快速筛选，性能轮再按相同设置反序、交错执行。

```bash
RUN="$PRIVATE/width-screen"
mkdir "$RUN"
for where in local replica remote; do
  for shape in 2x2 4x2 4x4 8x2 8x8 14x2 14x14 28x2 28x28; do
    rd=${shape%x*}
    sub=${shape#*x}
    for arm in lab-width page exact; do
      run_lab "$where-$arm-$shape" "$arm" "$where" --sequence second --iterations 32 --warmup 4 \
        --window-bytes 1347840 --acquire "$rd" --submit "$sub"
    done
  done
done
"$PY" -B -m onload_tests.lab_review "$RUN"/* --out "$PRIVATE/width-review.json"
```

1. 复核 28 页、108 行、63,072 B、14 次双页或 1 次 28 页调用，以及 28/2 的 14 次合并提交。区分每步 SDK 和、单次 SDK、单次原生绑定、实际 Worker 请求和重试。`lab-pins` 热态零读调用与 `lab-width` 空句柄对照，分离缓存、批量和传输三种收益。
2. 比较无 DS、A 自有对象、B 所有且预置 A 副本、B 独占。核对 `a_replicas_initial/ready/final`。普通整页组若转为 A 命中，单列首步和后续，禁止混作远端。28 页采样不能证明所有页都在 B，诊断组对实际请求逐批对照。
3. `page` 严格校验、`page --standard`、`exact` 三组分别剥离校验和读放大。standard 仅限获准使用的不可变、易失、同信任域对象。受保护输入不能降级校验。再比较 owner hint 0 与 4096，固定 TTL 10000 ms，检查到期、迁移、失效再查。单 B 先用 `--packed_read_parallelism=1`。多 owner 才测 2/4，B089 还需核实 `--enable_worker_worker_batch_get=true`。
4. 用 [lab-rpc](lab-rpc.md) 的 packed 探针验证不同 SGE 数，额外覆盖 255/256/257/260/492/512/520 段和不等长混合段。只在满足 WR 字节上限且不增加 post 时接受边界调整。分开报告计划 WR、实际 doorbell、CQE、post_wait、重试与实际带宽。260 段理想 21→20 WR，常规第二步约 184 段，不能仅靠此补丁解释改善。

### 从本机 DRAM 到 GPU

用实际可用、已核对源码与构建摘要的 vLLM 原生扩展跑线性六组。正序和倒序在不同进程重复，下例为一轮。缺少原生符号先在兼容构建中补齐，不能用 Python 对照替代。

```bash
for order in forward reverse; do
  extra=()
  if [[ "$order" == reverse ]]; then extra=(--reverse); fi
  "$PY" -B -m onload_tests.lab_h2d --device cuda --rows 1792 --hot-rows 512 \
    --misses 108 --row-bytes 576 --warmup 32 --iterations 1024 --seed 917 \
    "${extra[@]}" --output "$PRIVATE/h2d-$order.json"
done
```

线性行宽 576/1024/2048，miss 1/16/64/108/256/512，分别跑预建索引和含建计划的真实 C4 路径。C4 使用 `pinned` 对照 `native` 及 `mapped`，并对各 DS 组单独加 `--mapped`。`native` 是 Lab C4 原生实现，vLLM 的纯线性算子不能处理 584 B 分平面行。依次测 `--export legacy/packed`、`HISPARSE_PACK_REUSE_BYTES=0/16777216`、普通 pack+DMA+scatter 与 GPU 读取锁页缓冲。保持相同有效数据、槽、同步与流。确认 `mapped_confirmed=true`，payload 覆盖全部行，无回退、别名或越界。额外测 `--fence` 及 `--diagnose`，比较 CPU 提交和流区间，必要时用独立 GPU timeline 逐次核对 H2D 数量和 kernel。不能把 stream 空闲、计划构造和同步都算成 PCIe 传输。

若现场另有受支持的已注册主机槽 provider，按仓库的 `staged-dualreg-field.md` 只复用主机双注册接口约束，不沿用其他环境信息。使用专用 config，`host_cache.fill_path=dualreg`、`admission_hits=1`、容量覆盖并发在途页。先验证注册、回读、可见性、释放，再单独用 `--arm registered --placement remote` 和同预算普通路径对照。需要 slab 注册、实际填充字节、零缓存填充 CPU 拷贝、无隔离残留、注销和物理计数。原版 URMA 可用不代表支持这种 provider，缺失则记为阻塞，保持其他路径可测。

### 连续 decode、局部性和容量

```bash
RUN="$PRIVATE/sequence-screen"
mkdir "$RUN"
for arm in hbm pinned native; do
  run_lab "$arm" "$arm" memory --sequence decode --steps 128
done
for where in local remote; do
  for arm in lab-pairs lab-pins; do
    run_lab "$where-$arm" "$arm" "$where" --sequence decode --steps 128
  done
  for arm in page exact repeat overlap; do
    run_lab "$where-$arm" "$arm" "$where" --sequence decode --steps 128 \
      --acquire 28 --submit 28 --window-bytes 1347840 --cache-bytes 1048576
  done
done
"$PY" -B -m onload_tests.lab_review "$RUN"/* --out "$PRIVATE/sequence-review.json"
"$PY" -B -m onload_tests.staged_c4_sweep --config "$DS_BASE" --device cuda \
  --owner-id "$B_ID" --consumer-id "$A_ID" --study all --warmup 0 --iterations 4 \
  --rounds 1 --seed 917 --output "$PRIVATE/c4-extra.jsonl"
```

- 每条完整序列 14,101 个普通 miss、33 次最新行、3,556 页次，逻辑选中 8,254,256 B。确认 32 次增量写，首步、追加步、其余步、历史镜像、回收分别报告。真实捕获仅两次，其余为构造的交替负载。开发机的重叠区间缓存节省了一些流量，但在该轨迹上比重复选区缓存略慢，不设预定赢家。
- 补扫 `repeat/overlap` 的有效字节预算 63,072、126,144、524,288、1,048,576，`exact` 为无缓存对照。区分完整命中、部分覆盖、缺口、旁路和填充字节，检查 `read_staged_cache_map_hits`。46 组 `staged_c4_sweep` 是独立的合成压力对照，默认不代表新并集缓存。用 `residency_matrix` 的 staged 策略或新增可复现的驱动，让同一页的选区逐步滑动、热点切换和冷扫描，保证实测 `partial_hits>0`。冻结原始回放文件。
- 扩展到线性、split-kv、padded 及 C4，batch 1/4/16，读并发 1/2/4，低/中/高 miss、不同每行字节、页数和热点分布。按 `docs/compat/r9-staged-field.md` 第 4 节的接口生成当前环境的 plan 与证据，沿用本分支与本次部署，只选 hbm、pinned、ds-local、staged。加入新策略时，对 staged 的 `env` 使用 `HISPARSE_READ_POLICY=3`、`HISPARSE_INTEGRITY_MODE=1`、`HISPARSE_PACKED_INTERVALS=1`、`HISPARSE_SCOPED_READS=1`、`HISPARSE_BATCH_ACQUIRE=1` 和 `HISPARSE_LAB_RANGE_CACHE_BYTES`，关闭其他缓存。优先用 smoke、origin 做正确性，证据缺失不得冒充已验证。
- 比较本地内存配额下的低并发 pinned 与远端池较高并发。按实际剩余容量设置应用级上限，保留系统安全余量。横轴采用工作集/本地预算比、payload、miss 及并发，纵轴用 onload p50/p99、有效吞吐、排队和峰值 DRAM。容量实验单独建负载，不能把保留全量参考历史的本驱动当作容量证明。若达不到每请求 10 GiB 以上则标明实际规模和外推限制。合成回放不能写成真实模型 TTFT/TPOT。

## 5　分段剖析与多轮优化

### 确认等待的条件和线程

先对共享连接单独采集 futex，再重启回放对独占连接独立采 recvfrom。主线用 configured，按实际栈追加 recvmsg、poll、read 等。下例使用第 3 节的 C4 数组。每次改参数都使用新目录。先通过探针确定首次启动时间，`READY_DELAY` 为本次回放进入稳定阶段所需秒数。仅追踪自己启动的进程。进程若在采样中退出或 SDK 轨迹有丢样，用短窗口重做。

```bash
capture_lab_wait() {
  local ipc="$1" syscall="$2" trial="$3"
  local d="$PRIVATE/wait-$trial" pid status=0
  mkdir "$d"
  "${C4[@]}" --arm lab-pairs --placement local --config "$DS_BASE" \
    --owner-id "$B_ID" --consumer-id "$A_ID" --sequence second --warmup 8 \
    --iterations 1024 --ipc "$ipc" --diagnose --out "$d/client" >"$d/replay.log" 2>&1 &
  pid=$!
  sleep "${READY_DELAY:?}"
  "$PY" -B -m onload_tests.lab_wait capture --pid "$pid" --syscall "$syscall" \
    --duration 1.5 --stack-bytes 16384 --out "$d/capture" || status=$?
  wait "$pid" || return $?
  if (( status != 0 )); then return "$status"; fi
  "$PY" -B -m onload_tests.lab_wait analyze --capture "$d/capture" \
    --client "$d/client/client.jsonl" --out "$d/review"
}
capture_lab_wait shared futex shared-01
capture_lab_wait exclusive recvfrom exclusive-01
```

- 在相同单调时钟内按 TID 对齐 syscall enter/exit、栈、返回码和 SDK 完整时间窗。分清 WAIT、WAKE、超时、EAGAIN，保留总数、完整数、丢样、栈覆盖率、超过 3 ms 的完整调用数和等待时间占比。`77 INCOMPLETE` 表示证据不足。DWARF 原始栈可能含内存内容，禁止放入交付文本。Arm 用 tracepoint 名，禁止照搬 x86 编号。
- 共享连接核对 `GetReqPb / RecvConnReply / Queue::Poll`，独占连接核对 `DecodeHdrLen / Recv32` 与首帧。若符号不全或路径不同，用现场二进制 build-id 和本机符号复核，不能强判。分别采调用线程、同一进程接收线程和 A Worker，确认哪个线程投递或唤醒。按 trace ID 还原 CLIENT_START/SEND、SERVER_RECV/EXEC_START/EXEC_END/SEND、CLIENT_RECV/END。分离服务端开始前、执行、响应队列、两端收发余量和唤醒后排队。余量未细分前不能归给网卡。按同键、同批位置配对邻近快慢样本。无探针轮独立验收。
- 若热租约使常规读变少，继续对未命中页、最新行、写回元数据和对象删除单独排名。若冷批本机等待仍占主导，尝试读批宽与异步提交分离、减少回复排队和线程跨 NUMA 唤醒，观察调用是否转移到其它线程或写阶段。用故障和冷热点变化反证，不用循环等待掩盖 CPU 消耗。

### 系统热点与迭代

对 A 应用、A Worker、B Worker、必要时 Master 分开采集，同一轮仅一种主要采样器。按 [lab-profile](lab-profile.md) 运行 proc、stat、record、BPF 和可用的 Arm SPE。先由探针检查 PMU 和权限，不修改系统全局设置。以下用主线程 SDK 慢调用关联为例，确保 `PID` 是目标应用本身的宿主机进程号，进程在采集期间仍存活。若样本只涵盖启动或退出，延长回放并在新的目录重采。

```bash
d="$PRIVATE/slow-local"
mkdir "$d"
"${C4[@]}" --arm lab-pairs --placement local --config "$DS_BASE" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --sequence second --warmup 8 \
  --iterations 1024 --diagnose --out "$d/client" >"$d/replay.log" 2>&1 &
PID=$!
# 在另一终端或本机监测中确认已经开始定点读，下面的等待只给首次启动留时间。
sleep 5
"$PY" -B -m onload_tests.lab_profile --mode bpf --pid "$PID" --duration 5 --out "$d/bpf"
wait "$PID"
"$PY" -B -m onload_tests.lab_review --bpf "$d/bpf" "$d/client" --out "$d/correlated.json"
```

- 应用记录 `steps.jsonl`、`client.jsonl`、`summary.json`。比较 `resolve_submit/plan_export/onload/attention_and_drain`，再分借读、SDK、绑定、原生 Client、A 排队/查表/组装、B 固定/投递/等待、A 返回和 lease 释放、CPU pack、GPU 提交、完成。预热、增量写的基页读、元数据和纯读分开。SDK 样本环最多 16,384 条，按实际批量缩短诊断窗口，丢样需重测。
- 同一主线程用 `ordinal`、相同单调时钟和包含关系检查 syscall 与 off-CPU，区分未唤醒和唤醒后排队。BPF 示例限量，交叠时间不可相加。开发机 4.63 ms 样本中约 4.08 ms 在阻塞，现场应复核，不能假定原因相同。跨主机按 trace ID、键数、批序和相对间隔关联，不直接相减不同主机时钟。
- perf 记录 cycles、instructions、IPC、cache references/misses、每千指令 miss、上下文切换、缺页、迁核和 PMU 运行率。record/report/annotate 对齐 build-id 与匹配符号，定位函数和指令。SPE 检查访存延迟、数据源、TLB、AUX 丢样。核实 Python、分配、SHA、锁、ZMQ、异步释放、内存拷贝及通知路径。必要时用获授权的独立 ftrace 实例交叉核对调度。若看不到某个事件，写明原因，禁止用其它机器的数据填空。
- 以 p99 和累计关键路径分别排序。对独立瓶颈反复做“证据 → 可证伪假设 → 单变量小改与测试 → 正确性和故障 → 无采样配对复测 → 保留或回滚”。首先处理重复 SDK 和本机等待，再检查控制面、URMA 分段、CPU 打包与 GPU，按新数据重排优先级。可独立改本地代码和构建，勿止于调参或首次改善。探索限量并发、队列和批量、NUMA 放置、通知/轮询、跨层预取、完成事件复用和 CPU/GPU 计划往返。任何缓存和流水都必须保留预算、版本、引用、完成和失败隔离。
- 故障至少覆盖错范围、短读、授权/版本变化、owner 失效再查、租约回收、缓存满、跨流可见性、注册失败、部分提交和超时。只在专用实例或 mock 注入。禁止提前复用目的地址、释放在途源、把不确定完成当成功、写坏热槽后继续 attention。
- 每轮先做 A/A 噪声测量，再做相同输入的 ABBA 与反序。筛选至少 3 对独立进程，保留项至少 5 对。定点每臂每轮至少 1,000 个有效样本，连续组每轮至少 8 条独立完整序列，按序列/进程做配对区间，不把跨步样本当独立重复。保留原始基线与当前最优基线。比较 p50/p95/p99、吞吐、CPU 时间、峰值内存、放大率与回退率，报告配对差值、相对变化和置信区间。方向不稳、超过噪声的回归或证据不足要记录负结果并回滚。留出一组新 seed/热点/工作集不用于调参。连续两轮主要瓶颈无可信改善或受真实能力限制时，做最终消融与保留集复验，说明停止依据。

## 6　现场本地交付

保留一个本地私有临时区和一个独立脱敏归档目录。仅后者作为交付物，总数不超过 50 个 UTF-8 文本文件，每文件最多 5,000 行、每行最多 16 KiB。无二进制、压缩包、编码二进制、perf.data、内存内容、完整配置、地址、机器名、租户、账号、凭据、内部路径及密钥。不得传出。报告只给脱敏结论和现场归档位置。

归档需包括可复现版本与构建、命令模板和变更、场景覆盖与缺口、首读和稳态证据、配对样本及摘要、正常与慢样本、端口与完成计数、关键函数/指令相对偏移、事件分母和丢样、假设与反证、每轮正负结果、最终补丁与测试。原始材料在获授权的临时区按现场要求保管和清理。用本地哈希索引保证可追溯。按轮分层抽样，保留全部异常摘要、代表性慢调用和随机正常对照，不只截取最慢样本。按仓库、基线和应用顺序保存纯文本补丁，包含新增测试，在干净工作树 `git apply --check`、重建和复验。清理自建测试对象和进程，恢复自己的修改。

```bash
: "${ARCHIVE:?}"
"$PY" -I -B - "$ARCHIVE" <<'PY'
import sys
from pathlib import Path
root = Path(sys.argv[1])
entries = list(root.rglob("*"))
assert not any(p.is_symlink() or not (p.is_file() or p.is_dir()) for p in entries)
files = [p for p in entries if p.is_file()]
assert 0 < len(files) <= 50
for f in files:
    b = f.read_bytes()
    b.decode("utf-8")
    assert b"\0" not in b and len(b.splitlines()) <= 5000
    assert max(map(len, b.splitlines()), default=0) <= 16384
print("text files checked", len(files))
PY
```

最后另做内容和敏感信息复核。给出原始对照、最终选择、尚未证实的链路和下一个最值得验证的假设。
