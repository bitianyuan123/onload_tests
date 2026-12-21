# 现场 Agent 任务 · V7.1 完成后的 HiSparse Lab 增量验收

请独立执行以下任务，包括核验、测量、定位、代码修改、多轮复测和本地归档。**先让正在运行的 V7.1 完成并保存现场。** 复用原会话时沿用已核实的机器、拓扑和配置来源，新会话先读[结论与口径](lab-v3-next.md)、[两个分支的具体差异](lab-r9-read-parity.md)和[部署手册](lab-row-cache-field-v7.md)第 1–3 节。只复用 V7.1 的环境知识。不要复用构建目录、控制端口、临时命名空间、输出目录或未提交工作树。

目标是在 **A 端 GPU + 两个 DS Worker + B 端远端主存** 下，降低真实 HS-074 Worker 单层持续 decode 的 onload、含写整步 p99 和 CPU 成本，验证省去 B 源复制、持租后零热读 RPC、精准读取和行缓存分别有多少作用。V3 原路径是跨机 CTP arena。原池 READ 到 A 主存是 staged，不能报成 RH2D。实际数据优先于既有报告，所有结论须可被反证。

## 1　隔离和固定版本

- 只允许通过 HTTPS 获取公开源码。现场禁止上传、push、发 PR 或对外发送任何文件、补丁、日志、凭据及数据。使用已授权的两个隔离 Worker 和同一信任域的专用 SHM。不要修改共享驱动、固件、网络、系统全局调优项或现有服务。没有原池范围授权就跳过 pool，继续 arena 和本地测量。
- A、B 各自使用新的私有根目录 `PRIVATE`，将 `PY` 指向对应解释器。若没有历史会话，按部署手册第 1 节的 **HTTPS 仓库和准确 SHA** 准备 Lab `45fe4a1`、vLLM `31c9d6c`、Lab DataSystem B089 `a6a85130e`。A 用真实 CUDA SM89 和 FlashInfer，B 可以无 torch。IP、端口、EID、CTP、NUMA、Worker ID、GPU 驱动和编译环境重新探测。现场 V3 为 CUDA 12.8，旧环境记录只能作为参考。
- 核心代码以此处为准。旧手册中的 `6e87ec4` 仅用来桥接 V7.1，**不要执行旧版 base 赋值或再运行整份旧任务**。保留 docs 检出和固定实现的独立工作树。新提示和实施说明可能位于代码提交之后。

```bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${PY:?}"
mkdir -p "$PRIVATE"
export GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 DEBUGINFOD_URLS=""
repo=https://github.com/bitianyuan123/onload_tests.git
branch=codex/hisparse-lab-pool-read
base=d39c99e26f628cec944d4c50f77d669213047a71
export LAB_ROOT="$PRIVATE/src"
if [[ ! -d "$PRIVATE/manual/.git" ]]; then
    git clone --single-branch --branch "$branch" "$repo" "$PRIVATE/manual"
fi
git -C "$PRIVATE/manual" cat-file -e "$base^{commit}"
git -C "$PRIVATE/manual" worktree add --detach "$LAB_ROOT" "$base"
cd "$LAB_ROOT"
test "$(git rev-parse HEAD)" = "$base"
test -z "$(git status --porcelain)"
unset HISPARSE_LAB_WORKER_SLOTS HISPARSE_LAB_FAST_BINDINGS HISPARSE_LAB_GC_TRACE
unset HISPARSE_LAB_JOIN_NEWEST HISPARSE_LAB_ROW_FAST HISPARSE_LAB_ROW_OVERLAP_MIN
unset HISPARSE_LAB_ROW_GRANULE HISPARSE_PACKED_INTERVALS HISPARSE_PACKED_SINGLETONS
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

在同一 shell 执行部署手册第 2 节，跳过其旧 `base=` 一行。`LAB_ROOT` 是测试工程，`LAB` 是 GitCode 参考树。A 设置 `WITH_CUDA=ON`，B 设置 `WITH_CUDA=OFF`，两端清除旧版本 PYTHONPATH、LD_LIBRARY_PATH 和插件残留后重建。确认实际加载路径、SHA、Python SOABI、CUDA 架构、真实 liburma 及运行时进程映射。按手册创建双向 TLS 和两套独立端点。不要省略对端身份检查。`DIRECT_A/B` 用 arena，`DIRECT_POOL_A/B` 用 pool 且不同端口。B 段必须只读。预算按实际锁页和映射测定，先用小的页对齐分段，不能因整段超预算就提高整机锁页上限。确认后再测全映射或 `DIRECT_CHUNK_A/B`。

A 在当前代码目录执行下列检查。B 执行手册中的 CPU 端点与 owner 子集。测试替身不得进入实机数据面。

```bash
export LAB VLLM A_ID B_ID DS_BASE RESOLVER_LIB ATTENTION_LIB DIRECT_A
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM" HISPARSE_LAB_PLAN=native
export HISPARSE_LAB_REUSE_ATTENTION=0
"$PY" -B -c 'import _hisparse_c4_plan as p, _hisparse_c4_rows as r, torch; assert hasattr(p,"worker_plan") and hasattr(r,"separate") and torch.cuda.get_device_capability()==(8,9); print(p.__file__,r.__file__)'
"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py
```

**先验版本再验链路。** 两端普通 DS put、远端冷 get、删除和回收必须通过。核验 proto、生成头、编译对象、归档、客户端、pybind 和 Worker 的配套，尤其是 `worker_object`、`meta_transport`。开发机曾发生旧库拒绝单区间、头库不一致导致普通批读崩溃。出现 SIGSEGV、超时或版本错配时停该组，保留栈和版本，隔离重建后从普通冷读复验。不要只替换 Python 包。

按 V7.1 部署手册第 3 节逐项执行 arena READ、pool READ、arena WRITE 探针。每次一会话，B 先 LISTENING，A 再 probe，最后核对 DRAINED。要求 49 次传输、4 对象回收，WR=CQE，48 批稳态 READ 控制调用为 0，WRITE 为 48。pool 另验 `version=3`、B 源复制和 arena 容量为 0、内容租约与映射存活、段注册等于导入、关闭后 live bytes 为 0。A 确认同一 slab 的 URMA 和 CUDA 注册及真正消费 API。对照端口空载、纯控制和工作时收发增量。保留 `physical_urma_verified=null`，物理证据单列。V3 同机 CTP 导入 −40 和 borrow 不可用只作负例，禁止伪装成远端成功。

## 2　先消除历史数据歧义

只读 V7.1 的提交、开关、有效计数、输出指纹、回收和本地补丁。建立“V3 已有、V7.1 实测、V8 未验、本轮新增、缺失或受阻”对照。V7.1 的最佳版本若含现场修改，保留原件哈希，在独立工作树重放。先跑一次固定场景桥接，不要将不同提交下未经配对的数字直接相减。

若仍能访问 V3 原件，`ARCHIVE` 指向脱敏归档，`FINAL_CAMPAIGN` 和 `HOLDOUT_CAMPAIGN` 各含 `paired.json`、`schedule.json`、`rNNN/comparison.json` 及每臂原始步记录。以下各命令独立执行。失败保留退出码并继续其他组。

```bash
"$PY" -B -m onload_tests.lab_archive_v3 "$ARCHIVE" --output "$PRIVATE/v3-index.json"
"$PY" -B -m onload_tests.lab_v3_audit --root "$FINAL_CAMPAIGN" \
  --rounds-csv "$ARCHIVE/rounds-final.csv" --case read-combined --reported-us 848 \
  --paired-sha256 7985769b63adad5e70296c3e024b8a72cbc7756da0a2124d41493f290dbb8957 > "$PRIVATE/v3-final.json"
"$PY" -B -m onload_tests.lab_v3_audit --root "$HOLDOUT_CAMPAIGN" \
  --rounds-csv "$ARCHIVE/rounds-holdout.csv" --case read-combined --reported-us 1716 \
  --paired-sha256 8bc2296a578b47a0de90d88b2d1f181fdf9e953cb8bd28dcc0eade9b3acde38e > "$PRIVATE/v3-holdout.json"
```

`RECONCILED` 仅说明数据关系一致，另看 `claim.agrees_within_half_us`、实际秩样本与可能混淆的臂。原始目录与 CSV 不一致时保留差异，再单独去掉 CSV 参数核原始目录。不可移除原件哈希冒充同一次运行。无法取回则标缺失，保留 V3 八轮 `read-combined` 含写合并 p99 的可行范围 1,684.529–1,857.119 µs。不得把 848 µs 或 1,727.3 µs 当作已确认合并值。追查空 `rounds-decode.csv`。历史问题不阻断新测量。

## 3　真实 Worker 与配对矩阵

先 8 步诊断、再 128 步筛查，最后对目标组至少 8 对独立进程 AB/BA、每臂 1,016 活跃步。每组独立目录，`plan` 不执行负载，`run` 真执行。A 对下表每组依次调用。如 `batch plan p1 --cases read --ablate worker-plan --steps 128 --rounds 8`，从输出读取 `owner_sessions_by_config`。在 B 按该组配置分别启动 `owner_one p1 "$DIRECT_B" 16` 等到 LISTENING，再在 A 用相同参数将 `plan` 换成 `run`。数字始终以当次计划为准。`DIRECT_POOL_A` 对应 `DIRECT_POOL_B`，若组内有多个配置分别起服务，不能共用端口。会话数为零的组直接运行。异常退出后清理本组剩余 owner 并核对资源，禁止沿用剩余会话凑数。

```bash
# A
batch() {
    local action=$1 tag=$2
    shift 2
    local opts=()
    case "$action" in plan) opts=(--dry-run);; run) ;; *) return 2;; esac
    "$PY" -B -m onload_tests.lab_campaign --out "$PRIVATE/$tag" "${opts[@]}" "$@"
}
rows() {
    local action=$1 tag=$2
    shift 2
    local opts=()
    case "$action" in plan) ;; run) opts=(--run);; *) return 2;; esac
    "$PY" -B -m onload_tests.lab_row_pair --out "$PRIVATE/$tag" "${opts[@]}" "$@" || return
    if [[ "$action" == run ]]; then
        "$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/$tag" --json --tails > "$PRIVATE/$tag-cost.json"
    fi
}
# B
owner_one() {
    local tag=$1 cfg=$2 sessions=$3
    "$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --direct-config "$cfg" \
      --sessions "$sessions" 2>&1 | tee "$PRIVATE/owner-$tag.log"
}
```

下列为 A 的计划清单。先检查每个 workload、实际生效的开关以及依赖。按上述流程完成每项 run，切勿仅打印计划。若原池受阻，分开移除 pool 臂，不可用 arena 结果替换其标签。重复筛查、正式、留出时为标签另加后缀。无原始数据的历史优化先按 [V7.1 第 4.1–4.3 节](lab-row-cache-field-v7.md)选必要对照，避免重复全部离线矩阵。

```bash
export DIRECT_POOL_A
batch plan smoke --cases hbm native pinned local read pool-read write --steps 8 --rounds 1 --diagnose
batch plan base --cases hbm native pinned mapped local read pool-read write --steps 128 --rounds 8
batch plan sdk --cases local-page-28 local-exact-28 remote-page-28 remote-exact-28 --steps 128 --rounds 2
batch plan source --cases read --ablate source --steps 128 --rounds 8
batch plan local-plan --cases local --ablate worker-plan --steps 128 --rounds 8
batch plan remote-plan --cases pool-read --ablate worker-plan --steps 128 --rounds 8
batch plan remote-bind --cases pool-read --ablate fast-bindings --steps 128 --rounds 8
batch plan wire --cases pool-read pool-read-adaptive pool-read-scale-span --steps 128 --rounds 2
batch plan steps --cases pool-read pool-read-event pool-read-tiles pool-read-mapped --steps 128 --rounds 2
batch plan seals --cases pool-read pool-read-async pool-read-checkpoints pool-read-private pool-read-combined --steps 128 --rounds 8
rows plan local-slots --case local --variants s256 --ablate slots --join 1 --steps 128 --rounds 8
rows plan pool-slots --case pool-read --variants s256 --ablate slots --join 1 --steps 128 --rounds 8
rows plan pool-fast --case pool-read --variants s256 --ablate fast --steps 128 --rounds 8
rows plan pool-join --case pool-read --variants s256 --ablate join --steps 128 --rounds 8
rows plan local-row --case local --variants off s256 m256 a256 --steps 128 --rounds 8
rows plan pool-row --case pool-read --variants off s256 m256 d256 a256 --steps 128 --rounds 8
rows plan pool-fill --case pool-read --variants d256 --ablate fill --steps 128 --rounds 8
rows plan pool-hybrid --case pool-read --variants m256 --ablate hybrid --steps 128 --rounds 8
```

**执行要点**

1. 起点 4,096 行，64 历史页，第二步 108 个 miss、28 页、63,072 B。128 步共 32 行新增。核对 `worker_revision=35beec2…`、CUDA resolver、SM89 attention、选中行、目标槽、tag、LRU、padding、结果摘要、发布与回收。逐次提交 288 个键，每 4 行一封 216，结束一次 195。拒绝旧票据、无效行或错作用域必须阻断 attention。替身先测部分接受、乱序、超时、排空及未知完成隔离，再在专属资源跑允许的故障实验。
2. 区分四类驻留。HBM 单列，框架 pinned 以 `native` 为主，`pinned/mapped` 隔离 CPU 导出计划的开销。本地 DS 既测 SDK 也测 `local` 持租。远端分别报告整页、SDK 精准、arena READ、pool READ、WRITE。跨臂统一最新行策略、输入、初始热槽、GPU 消费路径、端口、线程、内存预算和时钟窗。跨写入语义的结果单列。真实推理模型尚未装载。
3. `worker-plan` 与 `slots` 对应 `HISPARSE_LAB_WORKER_SLOTS`，候选的 `read_worker_slot_batches` 必须非零。私有尾页或共享源回退需报告比例。`fast-bindings` 只测 compact READ，用两端匹配、独立重启的 `binding_cache_entries=0/8` 各做一组，另测固定第二步。`direct_fast_read_calls = direct_transfers`，单报 `direct_borrowed_plan_calls` 及 `direct_identity_batches`。整组 MRU 命中绕过身份查找。`rows --ablate fast` 仅控制行表快路径。
4. 每个新开关先单独测，再在隔离子 shell 中用已确认有效的 `export HISPARSE_LAB_WORKER_SLOTS=1 HISPARSE_LAB_FAST_BINDINGS=1` 和 `rows ... --slots 1 --join 1` 做联合实验，匹配相同的 off 对照。`join` 仅用于 resident exact decode，不要全局继承给 HBM、SDK、adaptive 和固定第二步。核对 Worker swap 161 → 128、33 次合并，传输数取实测。按 128/256/512 KiB 分别核算持租、注册、行池、周转区、锁页和 HBM，固定总预算验证。比较相同总冷字节而冷批次数不同的布局。正式统计基于原轨迹，合成变化负载另列。
5. 只有平台明确允许同一注册内存上的并发访问、粒度和可见性，才设置 `export HISPARSE_LAB_ROW_GRANULE="$VERIFIED_BYTES"`，正数且为 2 的幂。对 `m256`、`d256` 分别用 `rows plan overlap-m --case pool-read --variants m256 --ablate overlap --join 1 --rounds 8` 及对应 run，再试阈值 8、32。确认 `candidates = conflicts + tiles`，无实际并行的组只能报未触发。按热事件、冷 READ、CUDA 时间线与等待验证交集。没有硬件保证时保持关闭，禁止把 CPU mock 的 1 当现场值。
6. 复验控制面和传输。每 4 步新增的版本更新、批量准入与关闭分开计，稳态 READ 要求对已绑定源没有 SDK 取数、查询、注册或通知 RPC。记录 B 端首次与增量查询、租约、注册和额外复制，以及 A 端验证、导入、编组、post、poll、可见性、热行重排、H2D 和 drain。按唯一冷源字节核放大，单列扇出、间隙、重试、填充和直填失败。分别报告 `WR/post`、`SGE/WR`、`CQE/非空 poll`、空转和 CPU 核时。分批收割与减少 CQE 数不能混淆。

## 4　R9 配套 DataSystem 的真实增量验证

保持 Lab 测试代码 `d39c99e` 不变，先结束旧 DS 会话。在独立路径从 `https://github.com/bitianyuan123/yuanrong-datasystem.git` 取 `codex/hisparse-r9-compat-b089` 的 `5c50cdd14138aab4a429ae292067805af2327e1b`，有条件再单独测 `codex/hisparse-r9-compat-mainline` 的 `b308c674a2b5cb76638d71e210535fcbfdf1f168`。清洁构建客户端、Worker 和 SDK，核对 A/B 实际库与映射，再做第 1 节普通冷读。不要混搭。下列 SDK 实验不需要额外 direct owner。用新的 `PRIVATE`，在 A 运行。

```bash
unset HISPARSE_LAB_JOIN_NEWEST HISPARSE_LAB_FAST_BINDINGS HISPARSE_LAB_WORKER_SLOTS HISPARSE_LAB_GC_TRACE
for place in local remote; do
    "$PY" -B -m onload_tests.lab_sdk_packed probe --placement "$place" --out "$PRIVATE/probe-$place"
    for width in 2 28; do
        name="$place-exact-$width"
        "$PY" -B -m onload_tests.lab_sdk_packed worker --case "$name" --steps 8 --rounds 1 \
          --diagnose --out "$PRIVATE/diag-$name"
    done
done
```

- 验 `probe.json`。每个放置覆盖 legacy、packed、singletons 三种设置 × 两个对象分别全单段、全双段和混合三种形状。按各形状读取 1,152 / 1,168 / 1,160 B。legacy 原生调用为 1/2/2，packed 为 1/1/1，只有 singletons 打开时纯单区间应走 `ReadPackedIntervals`。核对实际加载库摘要、内容和回收。退出 77 表示当前能力被阻断，记录后继续独立组。
- 看 `paired.json.sdk_evidence`、`exercised_pairs`、`status` 和 client 逐项记录。8 步若没有触发，仍测一轮 128 步确认分布。有真实触发时用 `--steps 128 --rounds 8`，删除 `--diagnose`。`UNEXERCISED` 不做加速结论，`PARTIAL` 单列触发比例。缺少真实触发时，优先测 `batch` 的批宽和整页/精准差异。单独收集 Worker QueryMeta、owner 提示、过期重查和物化，不能把 SDK 优化算到直接 READ 头上。
- 重建这套 DS 上的 Lab 端点，再复验 `pool-read` 及最佳行缓存组合。只换 DS 版本，检查 SHM 读租约、旧版本失效、窗口和对象回收。另有 R9 provider 时按[独立 R9 对照](lab-r9-read-parity.md)末节，在独立工作树和设备时段跑 `packed / packed-rows / pull-host / pull-host-rows` 及 C4 移动目标。缺少现场 provider 标受阻。不能用 R9 合成探针的时间减去 Lab Worker 的时间。

## 5　追踪慢步并迭代

先在未加探针的正式样本上标明慢步，再另开诊断组。V3 的固定第二步出现 3,840 步间隔和约 42.49 ms 的异常峰。以下 A 端每组同样先查会话数、起 B 端服务、再运行。禁止在正式成绩里使用 `--diagnose`、`--fence` 或 GC 跟踪。

```bash
export HISPARSE_LAB_GC_TRACE=1
batch plan gc-read --cases read --sequence second --warmup 32 --iterations 50000 --rounds 1 --diagnose
# B 端配置就绪后
batch run gc-read --cases read --sequence second --warmup 32 --iterations 50000 --rounds 1 --diagnose
"$PY" -B -m onload_tests.lab_gc "$PRIVATE/gc-read/r000/read" --metric onload --threshold-us 1000 --lag 3840 > "$PRIVATE/gc-onload.json"
"$PY" -B -m onload_tests.lab_gc "$PRIVATE/gc-read/r000/read" --metric wall --threshold-us 1000 --lag 3840 > "$PRIVATE/gc-wall.json"
unset HISPARSE_LAB_GC_TRACE
```

1. 先确认 `gc_trace.dropped=0`、进程与线程、时钟和步号一致。分别看慢步与非慢步的 GC 交集比例，比较有/无跟踪时的周期和 p99。高相关性需再用减少临时分配的独立实验反证。用相同负载测 HBM、native、本机持租与 pool。改变迭代频率、起始偏移和 CPU 亲和，区分按步与按墙钟发生的周期。50k 若诊断日志容量不足，先修采样或分窗，禁止把丢失当无事件。
2. `rows ... run` 生成的 cost 报告按 `cold_rows_per_step`、最新行、全热、单冷行、多 tile 分解同一批 p99 样本。统计每种冷批规模的步数、冷字节、次数、WR 和贡献。按步恒等式复核 `wall = resolve_submit + plan_export + onload + attention_and_drain`。另报 `incremental_write`、序列含 drain 均摊以及准入、注册和退出回收。分位数不能相加。异步臂有单独的 event、stream、CPU 等待和 fence 证据。
3. 按[系统剖析指南](lab-profile.md)和[等待归因](lab-wait-tool.md)分别对 A 进程、A Worker、B owner、B Worker 取独立窗口。用 `onload_tests.lab_profile --pid "$PID" --mode stat --duration 10 --out "$UNIQUE"`，另开 `proc / record / spe / bpf` 窗口。统计 cycles、指令、IPC、分支、cache/TLB、核时、缺页、迁核、切换、NUMA 和频率。保留 perf 用户栈、函数与热点相对指令，SPE 读写延迟和来源。关联 BPF futex 调用栈、等待对象、唤醒者、阻塞与就绪排队。必要时单开隔离 ftrace，过滤相关线程的 sched、syscall、IRQ。严禁覆盖现有 tracing。权限缺失就保留错误和替代证据。所有符号本地解析。
4. 对每个主要瓶颈先写出可反驳的预测和对照，再动最小代码、加单测和故障回归、独立进程配对复测。第一轮优先解决当下最大可消除成本，第二轮以复测后的新瓶颈为准。可试减少分配和重复装配、聚合有效冷段、调整有界深度与 post、热行准入或消费策略、异步背压和 CPU/NUMA。若已有证据表明会损害正确性、改变恢复承诺或无可测收益，记录拒绝理由，转下一项。不得取消校验、屏蔽错误、移出计时或无限增大内存获取收益。
5. 每轮报告单变量前后 p50/p95/p99/max、配对差、95% 配对区间、CPU、流量、内存、写队列与回收。分轮 p99 均值和合并 p99 单列。显著退化或收益不确定则回退并保留负结果。保留候选后在干净基线逐个重放补丁，用未参与选择的新进程、变化的冷批分布和独立序列复验。若只完成少量留出轮次，注明探索性。以预先选定的主要指标、无明显整步/CPU/内存退化和正确性决定保留，失败不动原始 V7.1。

## 6　只在现场归档

原始配置、完整时间线、二进制采样和日志留在受控区，按现场保留规范处理。独立脱敏交付目录 **最多 50 个 UTF-8 纯文本文件，每个最多 5,000 行，每行最多 16 KiB**。禁止二进制、压缩包、base64、perf.data、凭据、内部地址、原始指针、私有路径或机器标识。不要外发或推送。按部署手册第 7 节校验数量、行数、敏感字段和可读性。

至少包含复现命令与准确版本、拓扑及实际装载证据、历史优化逐项结论、每臂逐轮 CSV、合并秩及其真实步、相同慢步的分段时延、固定种子普通对照、计数与系统栈摘要、采样率和丢样、每轮假设和接受/回退记录、原件哈希。按仓库和基线分别保留含新增文件的脱敏文本补丁及测试，执行 `git apply --check` 并在干净树重放。无法安全交付的部分只留现场索引。清理本轮测试对象、临时服务和亲和性。

最终在现场会话给出 V3 争议复算、V7.1 增量、各驻留路径及最快同语义组合、可归因到线程或函数的慢步、每项优化的收益与负面代价、未覆盖项、回退条件和本地索引。分别回答是否真的省掉 B 复制、是否消除了稳态元数据同步、冷读次数是否减少、A 端 DRAM 到 HBM 是否接近原生，以及何时值得开行缓存。
