# 光组网现场 agent 任务　BW24

请完整执行以下任务，以本轮光组网 BW23 工作目录为只读参考。目标是同一个 DataSystem B089 Client 在真实双机上的 indexed READ 从提交到最后一个缓冲可复用的成本。先复现历史，再连续完成定位、开发、故障验证、复测、反向验证和独立留出。不要每测一个点就停下询问。电组网 BW23 由另一个 agent 继续执行，禁止停止、换版或跨站合并结果。本机即使没有 GPU 也可以独立完成本任务。

只在授权的光站双机内工作，不上传文件、代码或日志，不向 Git 推送，不重启物理机。只用 HTTPS 拉取。保留旧的环境、配置与所有基线。只使用合成 KV 和专用信任域。优先复用本站 UB 栈和构建缓存。调整亲和性、THP、HugeTLB 等前记录原值，排空后恢复。不要将会话令牌、真实地址、EID、IP、主机名或原始采样贴入交付。全部现场资料留在站内。

## 一　冻结版本和部署

双端使用同一版本。只部署 DS `codex/bw24-b089@82139565d2ac4b06e315137ecc262c7bcb055512`。不在现场构建主线。下面第一次执行时把 `BW24_BASE` 设为站内工作盘已有目录。下载任务书若指定 BW24_REV，先导出它。若从仓库内阅读，取该份任务书所在的提交，两端均核验。同一端后续终端恢复同一 WORK。目录必须和旧实验隔离。

```bash
set -euo pipefail
umask 077
export SITE=optical
export WORK=$(mktemp -d "${BW24_BASE:?set existing site work volume}/bw24.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --single-branch --branch codex/bw24-campaign https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
REV=${BW24_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}
git -C "$ONLOAD" switch --detach "$REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089"
mkdir -p "$WORK/src" "$RUN" "$RAW"
bash "$PD/bw24-checkout.sh" "$WORK/src" sdk
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
cat "$GUIDE/bw24-design.md" "$GUIDE/bw24-topdown.md"
ubctl ls >"$RAW/ubctl.private"
urma_admin show topo >"$RAW/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$RAW/cpus.private"
numactl --hardware >"$RAW/numa.private"
getconf PAGESIZE
ulimit -l
```

1. 在旧工作目录恢复本站的私有路径配置、依赖和启动方式，复核内核、基页、EID、设备、双端路由、页型、NUMA、可用内存和 memlock。实查优先于历史信息。`CFG_RAW` 是 `bw14-common.md` 格式的本机设备别名文件。`CFG5` 在 D 指向标准 DS 基础配置，按 `field.md` 第 2F.4 节恢复。显式且不同的 `local/owner` 地址，`durable=false`、`integrity_mode=standard`、`native_read_trusted=false`、`window_bytes` 建议至少 67108864。不要设置 RH2D、服务发现、合成 transport 或 GPU 直写。
2. 按 `bw18-build.md` 第 1–4 节的实际命令执行 `bw18_build.py`。两端使用本站实装头文件与 provider。选两个非计分 NUMA，复用匹配的 RocksDB、grpc、protobuf、brpc 和 ccache。先 dry-run，再按内存和链接峰值提高 jobs。首建缺依赖时核实离线包后允许 `--allow-cold`。修改过 DS 后不能复用旧 wheel 作为本轮二进制。核对实际加载的 Worker、wheel、pybind、liburma、provider 路径、哈希和 ldd。计分前停编译。禁用 URMA mock。
3. 按 `field.md` 第 1 节的**部署参数**和 `bw18-application.md` 第 1 节启动隔离 etcd、A/B Worker，忽略旧版仓库拉取与矩阵。A/B 需显式 `--enable_urma=true --urma_register_whole_arena=true --shared_memory_size_mb=32768 --native_read_pool_mb=32768` 或按容量增加。后者是保活配额。先验 Worker 代理及未授权直读拒绝。确认专用信任域后只在 B 打开 `--native_read_trusted_client=true`。先验各物理路径的内容与保护区。切换端点、页型或队列时排空并重建受影响进程。
4. 每个角色启动前在独立 shell 生成环境。选择一个已验证设备的路径别名 ONE，ROLE 取 A、B、D。D 的 POLLS20 与 ISSUES20 各为四个互斥的逻辑 CPU 编号，A/B 的 POLLS20 各一个。预留调用、规划、服务核，不要把整个 D 绑到单核。D 的 `BW5_TRUSTED=1` 仅在专属 B 直读获准后设置。

```bash
export CFG_RAW ONE ROLE POLLS20
env24() {
    local options=(--poll-cpus "${POLLS20:?}") file
    if [[ $ROLE == D ]]; then
        options+=(--issue-cpus "${ISSUES20:?}" --fast-rows --row-sort --row-mask --bound-plan
                  --auto-fused --chain-routes --lazy-wake --wr-template --cqe-runs)
    fi
    file=$(mktemp "$WORK/role.XXXXXXXX")
    python3 -B "$PD/bw14_ladder.py" env "${ONE:?}" q4c64 client "${ROLE:?}" "${options[@]}" "$@" >"$file" || return 1
    source "$file" || return 1
    export DS_NATIVE_READ_WINDOW_KEYS=32768
    unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
}
env24
```



注意本轮新增 object_posix 的统计字段 106–108，两端重新生成 protobuf，重编受影响的 worker、libds_client_py 与 wheel。保留完整构建和增量构建用时、cache hit、jobs、内存峰值及哈希。允许编译期间在不同核预做 SHM 正确性和离线检查，性能计分另行独占。检查 PYTHONPATH 中无旧 yr 包、旧 mock 或测试代理。光站新编译器如有 ICE 先核对本轮已吸收的 Plan 初始化修改和实际源文件。旧现场补丁不要整包重打。

**D 的计分终端**　先按上文 env24 配好 q4c64。恢复 CFG5 后逐项检查。不要把 RAW 目录的二进制、私有凭据和观测结果放在源码树。以下均用本站已验证预算，64 GiB 只是示例。B256、128K、656 B 每层历史为 22,011,707,392 B，额外计算元数据、SHM、副本及窗口。建议 `window_bytes=67108864`。A/B 配额不足时增大后重新准入；不得虚报预算。

```bash
export CFG5 BW5_TRUSTED=1 BW20_MEMORY_MIB=65536 BW20_ARM=index
export BW23_WINDOWS=128 BW23_BATCHES="64 256" BW23_CHUNK=4096 BW23_WIDTH=4 BW23_CONTEXT=131072
export BW23_SEED=2027 BW24_HOLDOUT=3037
source "$PD/bw23-env.sh"
source "$PD/bw24-env.sh"
unset BW23_WINDOW_DIR BW23_DIAG_SECONDS BW24_DIAG_IO_ONLY BW23_RECORD_PAIRS BW23_DISABLE
unset DS_URMA_WRITE_AUDIT HISPARSE_BW23_PROFILE HISPARSE_BW23_DIAGNOSTIC HISPARSE_GC_TRACE HISPARSE_PROFILE
test "$BW12_MODE" = client
test "$DS_NATIVE_READ_SQ_PIPELINE" = 1
test "$DS_NATIVE_READ_JFC_SHARDS" = 4
python3 -B "$PD/bw23_system.py" doctor >"$RAW/doctor.private"
python3 -B - <<'PY'
import inspect
from yr.datasystem import hisparse
from yr.datasystem.lib import libds_client_py
print(hisparse.__file__, libds_client_py.__file__)
print(inspect.signature(hisparse.HiSparseStore.submit_indexed_rows))
PY
```

核对 CPU 数及 NUMA。BW24_CPUS 为与轮询核、提交核、调用核分离的同 NUMA 读者 CPU 列表，长度和 BW23_WIDTH 一致，换宽度必须重设。若先不绑核则 unset BW24_CPUS，并在正式候选补同 NUMA 绑核对照。D 进程掩码需包含所有这些核。记录实际每个线程核号和亲和性。不得将所有线程绑到一个 CPU。目录内所有私有文件、原日志和正式 JSON 保持原样。修改代码另开本地分支，留可重放 diff。

## 二　先验证前置条件、故障和回收

1. 逐个设备/EID 验证双向、字节与保护区，记录内核、B131 实装 provider、页型、memlock、A/B/D 选路和权限。先验证 Worker 代理、未授权拒绝，再验证可信 Client。P/D 准入后连续冷读、私有尾、跨请求前缀、CoW、切片越界、排队时换页、满窗、超时、部分 post、单路失败、断会话、关闭与回收。使用独立进程和隔离命名空间，故障结束后核对残留、页表、旧句柄和下一请求。无需要时不注入会影响主机连通性的故障。不可恢复时保留 private 恢复日志，禁止自动重复写入或复用未完成 DMA 的槽位。
2. 优先复现 BW23 deep64。独立 D 使用 `bw12_ds.py plan deep64` 和 `run deep64`，沿用下文 capacity80 的窗口与内存参数。先原始设置，再让两端的 A/B/D 在启动前设置 `DS_URMA_WRITE_CHECK_BOUNDS=1 DS_URMA_WRITE_AUDIT=1`，每次换新进程分别试 `DS_URMA_WRITE_CHUNK_KIB=0、2048、1024、512、256`。按失败批号关联 Set、`URMA_WRITE_REJECT / URMA_WRITE_AUDIT`、实际发送端、注册边界、片长、CQ 状态与工作线程。状态 8 与后续 TCP 1 MiB 超限分开。验证入池后严格回读、撤销与重复创建。不得扩大 TCP 限额掩盖 URMA 错误。找到可复现条件后在旧值复发、新值消失、干净补丁复验。计分关闭审计，若必须采用分片值，所有臂同值并记录。未定位不宣称修复。
3. 另开空闲 NUMA 的独立终端做 ARM 回放，INC 指向实际 pybind11 include，CORE 为同 NUMA 物理核。禁止把本节构造的 CPU 库带进实机计分环境。

```bash
(
  export HISPARSE_OPS_LIBRARY="$WORK/libbw24plan.so" HISPARSE_CPU_PLANS=1
  "${CXX:-g++}" -O3 -std=c++17 -fPIC -shared "$ONLOAD/hisparse_onload/native/spans.cpp" -o "$HISPARSE_OPS_LIBRARY"
  BW24_CPU="${CORE:?}" BW24_SEED=3037 bash "$PD/bw24_table.sh" "$DS_B089" >"$RUN/table.csv"
  bash "$PD/bw24_ring_shm.sh" "$DS_B089" >"$RUN/ring.csv"
  mkdir "$RUN/binding"
  python3 -B - "$DS_B089" "$RUN/binding" "${INC:?}" <<'PY'
from pathlib import Path
import sys
from measure_rows_cpu import build
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
  python3 -B "$PD/bw24_shm_faults.py" "$DS_B089" "$RUN/binding" | tee "$RUN/faults.txt"
  for i in 0 1; do
      python3 -B "$PD/bw24_shm_windows.py" "$DS_B089" "$RUN/binding" --owner-retire "$i" >"$RUN/windows-$i.json"
  done
  export DS_NATIVE_READ_ASYNC_THREADS=2 DS_NATIVE_READ_COMPACT_CHUNKS=1 DS_NATIVE_READ_SHARED_SNAPSHOT=1
  export DS_NATIVE_READ_BATCH_SCOPE=1 DS_NATIVE_READ_PAIR_SNAPSHOT=1 DS_NATIVE_READ_FUSED_ACQUIRE=1
  unset DS_NATIVE_READ_ASYNC_CPUS
  python3 -B "$PD/bw23_replay.py" "$DS_B089" "$RUN/binding" --batch 16 --miss 128 --chunk 512 \
      --steps 128 --trace-test >"$RUN/bridge.json"
)
```

独立增加一轮 `BW24_CPU="$CORE" BW24_COUNT_HOT_PATH=1 bash "$PD/bw24_table.sh" "$DS_B089" >"$RUN/table-pmu.csv"`，只在快照和归还区间采集四个用户态事件。若 ARM PMU 不支持同组或事件编码，记录失败原因，按本机 PMU 文档拆组或单独 perf stat 反证并注明边界。禁止以诊断轮时长替换无插桩的 table.csv。需要脱离链路复现时，按 bw24-topdown.md 最后一节运行 SHM 采样。

对比 base、仅 wide、仅 compact、二者组合、batch、shared、对齐及对齐加 wide 的结构字节、展开率、哈希访问、快照与归还。128K 线性输入预期 8184 个 dense 降至 0。ARM 不必复现开发机绝对耗时。另测 1/2/4 个读者同与跨 NUMA，单列 CPU。SHM 只证明代码路径及字节，不作网络结果。

## 三　584 B 原生链路与 48 项 SDK 回归

在新 D 端计分终端运行。使用本轮实装 B131 源码和头文件，先按 `bw23-system.md` 的“匹配裸读的证据”与 `bw18-application.md` 第 2 节运行，旧文档只复用命令和参数，版本以本任务为准。新探针允许 B131 回读 order_type 0 或 2，须与 DS 实际值一致。两端硬件队列参数、JFS、JFC、provider、链宽、窗口、地址顺序、页型、核预算和有效字节均匹配才可相除。保留固定和 rotating 的 large、fixed16、fixed64，先预建计划再 indexed。每个结论至少三次，核对 584 B large 的历史 12.116 / 5.305 GB/s 差额。诊断和计分分开。需要拒绝配置差异、保护区破坏、丢 CQ 或 trace 不全。匹配失败记录到具体字段。

```bash
(
    bw24_profile "$PD" base
    for op in plan run audit; do
        bash "$PD/bw20-campaign.sh" "$op" probe "$RUN/probe"
    done
)
python3 -B "$PD/bw24_accept.py" probe --arm index --check "$RUN/probe/sdk-check" \
    --scan "$RUN/probe/sdk-scan" --out "$RUN/probe-audit.json"
```

必须是 8 check 加 40 scan，覆盖 medium、fixed16、wide、deep64 各十种策略。失败后先查私有日志并恢复，在新目录重跑完整组。不要从计划文件计数。若 deep64 仍失败，单列缺测并继续其余实验。固定历史量下，另按 `bw23-optical.md` 的“恒定容量下的实际触及范围”对比 first128、first512、first2048、scatter 的父对象数、访问页数、plan、pin、WR、每行 CPU 与远端带宽。

## 四　656 B 的完整读取、释放和并发

每次一个 D 进程，128 步，默认每请求每步 64 个真实缺行。下列函数每轮顺序 plan、run、audit，保留失败目录。每次比较在**相同传输几何**中进行。手动短筛时先只跑 r1。确认有价值再进入后续轮次。r2 的原始目录按位置记录，实际为 BAAB，最终 decision.json 统一换算候选/对照。

```bash
round24() (
    set -euo pipefail
    local path=$1 ref=$2 test=$3 leg=$4
    for op in plan run audit; do
        bash "$PD/bw24-campaign.sh" "$op" "$path" "$ref" "$test" "$leg"
    done
)
export BW23_CONTEXT=131072 BW23_CHUNK=4096 BW23_WIDTH=4
export P0=compact+wide+scope
export P1=$P0+shared+native
round24 "$RUN/screen-index" base "$P0" r1
round24 "$RUN/screen-owner" "$P1+caller" "$P1" r1
round24 "$RUN/screen-lane" "$P0+shared+parallel" "$P1" r1
round24 "$RUN/screen-ring" "$P1" "$P1+ring" r1
round24 "$RUN/screen-credit" "$P1+ring" "$P1+ring+credits" r1
```

- 先用同一新二进制复现 BW23 代表点。`BW20_ARM=index` 下的 base 保留物理索引。单独以 `parallel+legacy` 对照 `parallel`，在 8192 行一窗下复验 B16/64/128/256，区分 W=1 与 W>1。再对照 compact、wide、scope、shared、fused，要求索引压缩、直接目录、scope 固定、物理命中、授权和字节证据。源布局保持不变。不要用对齐微基准代替真实逻辑页号。
- 两种 context 16384/131072，B1/4/16/64/128/256 做代表性曲线；大批另扫 chunk 2048/4096/8192，串行与宽度 2/4，余量足再试 8。先测边界，再缩小搜索。切换宽度同步改 BW24_CPUS。核对每个批次分片总量、激活执行器、read_index_async_calls、retired、owner、queue、wait、unpin、free、峰值窗口与尾部排空，单窗必须走 direct 或单独标为 legacy。并行需要 peak_inflight 和任务重叠都大于 1。形状超出硬件能力则保留实际准入失败与容量测算。每次试探低成本完成 r1，严禁只交最好一次。
- 在 `bw23-optical.md` 的“多设备 SDK”示例基础上对照 1×4、同芯片 2×2、跨芯片 2×2、4×1；总预算固定为 1024、每链 64、每 SQ 256、提交核 4，随后每轨等预算。单独改变提交组数、JFC 数、链宽、SQ 限额及总 WR 预算 512/1024/2048/4096，检查配置和读回能力，依硬件上限调整。单 JFC 禁用 credits。每组用新 A/B/D 会话，先固定设备/NUMA，再换路径。分别记录分轨触发、各 JFC 的有效完成、配额阻塞、CQ 空轮询、活跃 SQ 和实际端口增量。不要把 4 进程峰值当作单 Client 上限。
- 单采集者使用读清口计数，双端先空闲预读、负载、末次读，确认不存在并行采集者。查 `ubctl ls`、`urma_admin show topo`，按本机 chip、ubctl、port 逐项执行 `ubctl -c "$CHIP" -d "$CTL" -m nl -p "$PORT" | grep umoc`。结合实际 EID 到物理端口验证，包数不能直接换算应用 GB/s。区分主机基页、源端 THP、目的端 THP、两端 THP、可用显式大页；固定 4 MiB 两侧、128/256 MiB 和深历史工作集，交换局部/跨 NUMA。按 `bw18-mapping.md` 证明实际注册和 UMMU 映射粒度。专项在独占窗测 `perf stat -a -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/`，核实事件单位和空载漂移，不要从 1K 表项或 THP 反推带宽上限。

## 五　按自顶向下方法分析

先读 `bw24-topdown.md` 全文。下述观测与正式速度测试分离。每个热点都按同一条链条给出证据。先给请求生命周期和按步 p50、p99、CPU/行、有效 GB/s，再按同一批慢步的读、归还和整段额外开销排序。分离业务调用、Python 造输入和 NumPy 校验，沿关键路径拆原生队列、索引、授权、WR 准备、提交、CQ、唤醒、析构与配额。下钻到调用者/读线程/签发/轮询的用户态和内核态 CPU、运行队列、迁核、阻塞及 syscall。随后核实 Arm 的前后端、错误推测、退休、缓存与 TLB 事件，以 perf、SPE、BPF、ftrace 的函数、相对指令、访存和调度证据做反证。CPU 无可用 slots 事件时明确只能局部判断。不得依据 futex 次数直接归因。原始二进制和地址留在本机。

### 每个 SQ 的供给与完成

用已通过的单轨 q4c64，在新的 D 终端分别运行，显式固定单窗 4096、B256、128K。这里每步 4 个顺序窗口，便于核对 SQ。随后另建目录测最佳原生并发组合。记录 D 的独立 INFO 日志路径。若日志进入 DS 固有文件，应从**本次 D PID 的原始 INFO 文件**取完整记录，包括轮转文件，过滤掉其他 PID 与重复的 stderr，不得去掉热身。不要把 system 的重复诊断循环用于此处。

```bash
flight24() (
    set -euo pipefail
    local flag=$1 dir="$RUN/flight-$1" profile=compact+wide+scope
    if ((flag)); then profile+=+ring; fi
    export BW23_CHUNK=4096
    bw24_profile "$PD" "$profile"
    export BW24_LABEL=$profile DS_NATIVE_READ_TRACE=1 DS_NATIVE_READ_QUEUE_STATS=1
    export DS_NATIVE_READ_PROFILE=1 DS_NATIVE_READ_SCOPE=1 BW23_DIAG_SECONDS=0
    unset BW23_WINDOW_DIR BW24_DIAG_IO_ONLY
    mkdir "$dir"
    python3 -B "$PD/bw20_linear.py" run --config "$CFG5" --out "$dir" --memory-mib "$BW20_MEMORY_MIB" \
      --batch 256 --context 131072 --chunk 4096 --windows 128 --seed 2027 >"$dir/output.private" 2>"$dir/stderr.private"
    if grep -q '\\[URMA_NATIVE_READ_FLIGHT\\]' "$dir/stderr.private"; then
        cp "$dir/stderr.private" "$dir/issuer.log"
    fi
)
for i in 0 1; do flight24 "$i"; done
# 缺失 issuer.log 时先在本站按上文定位本次 D 日志后再运行下行
for i in 0 1; do
    dir="$RUN/flight-$i"
    python3 -B "$PD/bw24_flight.py" "$dir/issuer.log" --sdk "$dir/b256.json" --ring "$i" --out "$dir/flight.json"
done
```

每轨每 SQ 列 post、WR、每链长度、首末完成、软件可见平均和峰值在途上下界、空闲比例、间隔、refill、credit stalls、团队占用和完成通知。按 4 个预热步和 128 步完整对账。开启 ring 却无 refill 时禁止宣称补投有效。单批活跃 SQ 的上界不等于真实硬件在途。先确认低水位与排队、CQ 周期、锁或 NUMA 的关系，再改变预算。CQ 只在有可靠完成和异常语义时才可聚合，禁止跳过必要确认。

### 系统采样

下例的 SYS_PROFILE 选一个已验证的大批候选。另对 base 及最严重的退化点做同样的独立诊断，放在不同目录，case 和 trial 使用其他编号。正式计分脚本不带 profiler、trace、慢路径诊断变量。先核实 arm_spe 设备、PMU 编号、cache line 和基页，必要时设置 BW24_SPE、BW24_PMUS、BW24_LINE_BYTES。每个采样器一个独立进程，独占诊断窗。ftrace 初值 BW24_TRACE_SECONDS=0.25，每核 BW24_TRACE_KIB=4096 并按 CPU 数限制总量。丢事件时缩窗到 0.1 或 0.05 秒，核对每核 overrun 和 dropped。若 15 秒不足增大 BW24_SECONDS，最长 120。缺测先看原始错误并修复或针对同一条件新编号补跑。不要用空表、工具存在或退出码代替有效样本。

```bash
export BW23_CONTEXT=131072 BW23_CHUNK=4096 BW23_WIDTH=4 BW24_BATCH=256
export SYS_PROFILE=compact+wide+scope+shared+native
for io in 0 1; do
    bash "$PD/bw24-observe.sh" "$RUN/sys-$io" "$SYS_PROFILE" "$((2401+io))" "$((241000+io*100))" "$io" \
      || echo "inspect $RUN/sys-$io before retry"
done
```

核对 threads、stat、syscalls、cpu、cache、sched、ftrace、bpf、spe、ummu 十类各自的测量时段和实际有效性。`sys-0` 保留生成与验证，`sys-1` 只在诊断循环使用预生成输入和关闭逐字节比较，随后 128 步完整校验。`topdown.private` 已按读、校验与编排、归还、区间外对齐热点。对排名前两项分别补线程级采样、调用栈和反汇编。检查 unresolved、计数器复用比例、采样损失及 SPE 访存足迹。若地址不可得，明确缺口及本机 perf 解码尝试。BPF 补 futex op/返回/耗时、off-CPU、抢占和 wake-to-run，perf sched 与 tracefs 双向核对。无工具时先用本站可行的同源构建、解码和符号修复，不能仅将缺项标成不支持。

## 六　自主优化、最终判定与归档

允许现场直接定位、实现、添加回归、重编、复验和回滚。至少安排三轮有证据的独立假设。每轮选择当前主要增量，设计能推翻猜想的对照，再测试单一改动和组合。候选包括页表查找及局部性、固定父引用/作用域、精简锁和跨线程释放、C++ 排队和补窗、WR 构造、信用和 CQ 通知、NUMA、源地址跨度。先保证地址正确、权限和回收不变。若队列空而计划高，优先缩短软件供给。若 CQ 持续滞后，先查轮询、CPU、唤醒和信用。若只增轨而相同总核不增益，分清资源共享与链路限制。每轮留原始反例、原因、回滚、保留的补丁和计算公式。两轮独立改动在同一瓶颈下均无增益后转下一瓶颈。前三项已覆盖且连续两轮无可信总收益，或遇到有证据的硬约束后停止搜索。仍需完成留出和归档。

最终确定**各 context 的候选和资源配置**后，再从干净基线重放补丁。每个 context 只选一个完整候选与 base 配对，B64 和 B256 都测。不得依据留出调参。如下只给出命令格式，按训练结果更新 candidate、chunk 和宽度。使用同一 D 主机同一环境，训练 seed 2027、独立留出 3037，不交换先后。选不出胜方也完整记录最有依据的失败候选。出现中途故障，恢复后另起新目录重做对应独立实验，不涂改原结果。

```bash
final24() (
    set -euo pipefail
    export BW23_CONTEXT=$1 BW23_CHUNK=$2 BW23_WIDTH=$3 BW23_WINDOWS=128 BW23_BATCHES="64 256"
    local candidate=$4 path="$RUN/final-$1"
    for leg in r1 r2 r3 hold; do round24 "$path" base "$candidate" "$leg"; done
    bash "$PD/bw24-campaign.sh" score "$path" base "$candidate"
    python3 -B "$PD/bw24_topdown.py" --sdk "$path"/{r1,r2,r3,hold}/{a1,b1,b2,a2}/b{64,256}.json \
        --out "$path/topdown.private"
)
final24 16384 4096 4 "${CAND16:?select from training}"
final24 131072 4096 4 "${CAND128:?select from training}"
python3 -B "$PD/bw24_closeout.py" "$RUN" --out "$RUN/closeout.json"
```

`status=pass` 表示核心材料完整。`retain` 要求训练及留出中读加释放比不超过 0.95、p99 比不超过 1.05、CPU ns/行比不超过 1.10，且无激活或重叠缺口。分批判定。还要人工核对峰值内存、整段 series、准入/撤销、最慢步和压力下有没有把成本推迟到 drain。只在部分形状通过，限定启用条件。请同时报告失败候选。

`bw24_closeout.py` 重新核对回放、48 项原始 probe、两组最终 SDK 的独立四轮原始记录和重算决定、两组逐 SQ 日志、两组系统采样及时间关联。结果缺少任一项则列 gap 并返回非零。该脚本不覆盖全部硬件矩阵及性能归因，另附逐项完成清单，涵盖端口/页型/NUMA、裸读、prepared、权限故障、deep64、跨轨、参数短筛、迭代、复验与回滚。补采后使用新输出文件名。仍有缺测时交付具体阻塞和已尝试方案，不能自称完整通过。

最终在站内整理最多 50 个脱敏纯文本文件，单文件不超过 5000 行。包含版本与构建、启动/恢复命令、工作负载、覆盖和缺口、每次配对指标、逐步关键时延、端口和在途、CPU/调度/系统调用/访存/指令原始摘要、优化尝试与对照、可重放文本补丁、自动验收、风险与复现索引。保留试次到站内原件的哈希和编号、样本数、单位、分母、p99 排名、代表慢步与相邻普通步；大量事件以直方图、按阶段前 N 和残差保留。每个证据说明是实测、推导或尚待验证。禁止二进制、perf.data、地址、敏感参数、私有日志或原始脚本凭据出现在交付。禁止上传和推送。完成后在原会话说明保留与回退项、仍然未知的根因和最小补测建议。
