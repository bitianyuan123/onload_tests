# BW26 双站共用步骤

后续定位请用 [BW27 分析和曲线](bw27-diagnosis.md) 与 [双站采样任务](bw27-field.md)。本页保留 BW26 部署及历史复验步骤。

请独立完成本站实测、定位、修改、复验和收尾。先看本站分工，只运行本站命令。先让本站 BW25 收尾并保留原目录、结果、构建缓存和负例，继承已验证的部署方式与未公开配置，使用新目录。两个站点可并行，不等待对端。现场只用 B089。SDK 指 Client 直接读取已授权远端历史，Runtime 指 vLLM 单层真实代码与合成可核对的输入。全量 HBM、pinned、本地 DS、远端 DS、混合路径必须按实测标记，禁止当作完整模型服务。

## 1　准备版本与资源

设置 `SITE=optical` 或 `SITE=electric`，`BW26_BASE` 指向本站可用工作卷。每台机器执行下列命令，两端固定同一个 BW26_REV。电站仅 GPU 端需 vLLM。建工作目录后把 WORK 等环境写到本站私有文件供其他终端恢复。各自核对 Git SHA 和实际加载的库。

```bash
set -euo pipefail
umask 077
case "${SITE:?}" in optical) part=sdk;; electric) part=all;; *) exit 2;; esac
export WORK=$(mktemp -d "${BW26_BASE:?}/bw26.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --single-branch --branch codex/bw26-campaign https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
REV=${BW26_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}
git -C "$ONLOAD" switch --detach "$REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm"
mkdir -p "$WORK/src" "$RUN" "$RAW"
bash "$PD/bw26-checkout.sh" "$WORK/src" "$part"
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
cat "$GUIDE/bw26-design.md" "$GUIDE/bw26-topdown.md"
ubctl ls >"$RAW/ubctl.private"
urma_admin show topo >"$RAW/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$RAW/cpus.private"
numactl --hardware >"$RAW/numa.private"
getconf PAGESIZE
ulimit -l
```

1. 复核本机 EID、路径、基页、注册页粒度、NUMA、memlock、可用内存与轮询核。`CFG_RAW` 是 bw14-common.md 的设备别名文件。`CFG5` 在 D 指向 field.md 第 2F.4 节格式的本站配置。显式设置不同的 local、owner，durable=false、integrity_mode=standard、native_read_trusted=false，window_bytes 至少 67108864。不要使用 RH2D、模拟传输或独立 owner 进程。
2. 依照 bw18-build.md 第 1–4 节执行 bw18_build.py。读旧构建缓存，不在验收目录增量覆盖。选择两个非计分 NUMA，复用匹配 RocksDB、grpc、protobuf、brpc、ccache。先 dry-run，按峰值内存和空闲核自动选 jobs，确认有余量后再提高并行度。旧依赖不可用才用 --allow-cold。两端使用相同的 B089 协议和头文件，若 BW25 构建目录可用，单独复制后增量重编受影响目标和 pybind，确认实际加载的动态库与源码一致。记录首次/增量耗时、命中率、内存峰值、ldd 和加载哈希。避免旧 wheel、旧代理、mock、重复应用历史补丁。停编译后再计分。
3. 每个角色在独立新终端生成环境，然后按 field.md 第 1 节部署参数、bw18-application.md 第 1 节启动隔离 etcd 和 A/B Worker。A/B 初始显式设置 --enable_urma=true --urma_register_whole_arena=true --shared_memory_size_mb=32768 --native_read_pool_mb=32768，后者是保活配额。先验证代理路径、未授权直读拒绝，只有专用信任域允许在 B 开 --native_read_trusted_client=true 并在 D 设置 BW5_TRUSTED=1。容量实验单独重启受限 A。各路径先测内容、越界保护、授权撤销与回收。切换注册方式或端点前必须排空。
4. ONE 是本站已验证的一条设备路径别名。ROLE 取 A、B、D。A/B 各一个轮询核。D 选同 NUMA 不同物理核，POLLS20、ISSUES20、BW24_CPUS、BW25_WRITER_CPUS 各为逗号分隔的四个编号，轮询、签发、读、写、调用、观测分别使用互斥核。D 的 cpuset 覆盖所有工作核。核数调整时同步修改列表。实查每个线程的 Cpus_allowed_list、当前 CPU、迁移和抢占。特别检查首次创建 issuer 时允许核过窄、多个 KVClient 线程共绑一核的情形。

```bash
export CFG_RAW ONE ROLE POLLS20
env26() {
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
env26
```

D 计分终端执行以下核查。所有 trace、stage、诊断、系统探针都在独立实验使用。

```bash
export CFG5 BW5_TRUSTED=1 BW24_CPUS
export DS_NATIVE_READ_CLIENT_RANGES=1 DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_ROW_MASK=1
unset BW26_SHM_BINDING BW26_SHM_DS BW26_READ BW26_LEAD BW26_THRESHOLD BW26_PHASE
unset BW26_DRAIN BW26_STRIDE BW26_RECEIPT BW26_DIRECT BW25_READ BW25_READY BW25_ADAPTIVE
unset BW25_PURGE BW25_MIN_BYTES BW23_IDENTITY BW23_RECEIPT BW23_READERS
unset HISPARSE_INDEX_LOOKAHEAD HISPARSE_INDEX_NATIVE_MIN_WINDOWS HISPARSE_DS_MAP_DIRECT
unset HISPARSE_SEAL_READY_DRAIN HISPARSE_DECODE_DATA_RECEIPT DS_NATIVE_SEAL_PHASE
unset HISPARSE_BW26_VLLM_PINNED DS_NATIVE_READ_PIPELINE_TEAMS
test "$BW12_MODE" = client
test "$DS_NATIVE_READ_SQ_PIPELINE" = 1
test "$DS_NATIVE_READ_JFC_SHARDS" = 4
unset BW23_WINDOW_DIR BW23_DIAG_SECONDS BW24_DIAG_IO_ONLY BW23_RECORD_PAIRS BW23_DISABLE BW23_SOURCE_STAGES
unset DS_URMA_WRITE_AUDIT HISPARSE_BW23_PROFILE HISPARSE_BW23_DIAGNOSTIC HISPARSE_GC_TRACE HISPARSE_PROFILE
unset DS_NATIVE_SEAL_PROFILE DS_NATIVE_READ_LANE_STATS DS_NATIVE_READ_PROFILE DS_NATIVE_READ_PLAN_TRACE
unset DS_NATIVE_READ_TRACE DS_NATIVE_READ_SCOPE DS_NATIVE_READ_QUEUE_STATS DS_URMA_POLL_STATS
python3 -B "$PD/bw23_system.py" doctor >"$RAW/doctor.private"
```

## 2　筛选、迭代与交付规则

- 先测一个轻点和一个目标点，记录准入、回放、排空、回收和进程外间隔。以实测单例成本更新剩余工作估计。固定留出最终对照、真实容量或在途量、系统诊断与归档时间。无需重跑历史全部矩阵，禁止不同进程争抢同一 GPU、路径或计分核。
- 预筛选只用训练 seed 2027。对每个假设先做一次小范围配对。核对优化是否实际触发。若未触发，调整工作量或阈值后再测。若两次配对收益均不足 2% 且 p99、CPU、内存均无实质改善，停止这个方向。首次显著退化先排查配置泄漏和过度并发，再决定是否缩窄适用范围。对同一假设最多追加两轮反证。优先解决占墙钟高且可独立验证的热点。鼓励自行改代码、补故障测试、在干净目录重放补丁。每轮给出依据、预期减少的时间、前后计数、代价、回滚和下一步。连续两轮没有新增机制或有效改进时冻结，转向正式验收。
- 每站选一个有效候选完成 ABBA、BAAB、ABBA 和独立 seed 3037 的 ABBA。若无赢家，复核最重要的负结果并保留基线。3037 是本轮方案冻结后的留出，也曾用于历史测试。选出获胜项后对最关键形状加一组从未用于选型的 4109 配对，单列泛化风险。训练与留出均要求主指标至少改善 5%，p99 增幅不超过 5%，CPU 不超过 10%，且功能与生效检查通过。SDK 主指标为读加释放，Runtime 为含最终排空的每步均值。CPU 与尾部指标见各自动验收。检查完整回放和生命周期是否把成本挪到计分外。不得按结果更换独立种子。冻结后不再对留出集调参。
- 遵循 bw26-topdown.md，从生命周期定位到单步、线程、调度、函数和访存。记录真实 CPU 占用、频率、切换、迁移、futex 操作/返回及离 CPU 时间，核对 perf stat、record、annotate、cache/dTLB、SPE、BPF、ftrace、UMMU。把后台重叠、不同机器和不同统计口径分开。每个热点至少一次只改一个因素的反证。保留编译、运行、采样、复验、归档五段用时，先测短窗口可用性。前两轮预算用掉一半后只保留最重要的候选，至少三成时间留给冻结后的矩阵、分析与归档。工具未覆盖先修复再单独补采，保留缺项原因。硬件故障、错行、回收泄漏、CQ 超时或 b worker not ready 时隔离现场并恢复，不能跳过坏例凑数。
- 只允许 HTTPS 拉取代码。不上传、不推送、不传出日志或文件、不重启物理机。只清理本轮资源。站内汇总最多 50 个文本文件，每个不超过 5000 行，禁止二进制、私钥、IP、原始指针、凭据和未脱敏日志。原始 perf.data、私有账本和调试符号仅留本站。保留运行命令与版本哈希、拓扑与绑核别名、覆盖和缺口、逐腿原始数、最慢窗口/步、样本分母、热点和反证、对照曲线、正负结果、可独立应用的文本补丁、自动验收 JSON。报告应区分数据完整、优化实际触发、可晋升。验收 gap 必须显式汇报，不得改低阈值或删除未通过项。
