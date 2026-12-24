# 给现场 Agent 的完整任务

你负责在现场独立验证、剖析和迭代 HiSparse on DataSystem 原生 READ。按下列步骤执行，在现场保留可审计的结果和补丁。优先闭环功能、短测和关键性能差异。不要等待开发机连接，不要上传文件或向任何远端推送。

## 目标与禁止项

A 有 CUDA GPU、B 通过 UB/URMA 提供远端 host 池。只使用框架进程内 SDK、现有 DS 目录服务和 A/B 两个 DS Worker。验收 A Worker 代理与 DS Client 直读。两条都先落 A 的 DRAM，最后 CUDA gather。禁止启动独立 owner、issuer、旧 Lab 服务、私有传输插件或源码 overlay。配置的 `owner` 是 B Worker 地址。

先阅读同目录 `README.md`、`design.md`，再读 Lab 的 `docs/experiments/native-read.md`、DS 的 `docs/source_zh_cn/best_practices/hisparse_host_pool.md`。旧 C4/V9、HS-110、RH2D 结果只作参考。优先 B089，保持现场已有内核、UB、固件、CUDA 和驱动。主线在隔离的第二套安装中复核。禁止跨版本混用 wheel、proto、动态库和 Worker。

**安全前提**。仅在已批准的专用、单一信任域做原生池实验。整段导入没有逐页硬件权限。未获直读授权时只跑 off/worker，保留未测原因，不开启 B 的直读开关。禁止覆盖现有部署、清空共享命名空间、重置公共网卡或对生产 Worker 注入故障。现场只允许通过 HTTPS 拉取代码。不得向外部传输配置、轨迹、日志、二进制、结果或补丁。

## 1. 固定版本与部署

在干净的现场工作根目录中执行。若由本页链接进入，先确认 onload_tests 版本等于交付清单中指定的提交。下列 shell 均使用 Bash。多个阶段复用同一组路径变量。

```bash
set -euo pipefail
umask 077
export WORK="$PWD"
export ONLOAD="$WORK/onload_tests" LAB="$WORK/hisparse-lab"
export VLLM="$WORK/vllm" SGLANG="$WORK/sglang"
export DS_B089="$WORK/ds-b089" DS_MAIN="$WORK/ds-mainline"
export RUN="$WORK/private-$(date +%Y%m%d-%H%M%S)"
mkdir -m 700 "$RUN"
test -d "$ONLOAD" || git clone --single-branch -b codex/hisparse-native-read https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export GUIDE="$ONLOAD/docs/compat/native-read"
git -C "$ONLOAD" rev-parse HEAD
bash "$GUIDE/checkout.sh" "$WORK"
```

`checkout.sh` 只在不存在的目录克隆。遇到旧 checkout、脏目录或分支前移时保护原目录，用独立工作树检出清单中的提交。若已取得现场指令里的 onload_tests 固定 SHA，在新克隆上逐字核对。保存各仓 HEAD、补丁摘要和实际加载的动态库摘要。

1. 先在 A/B 记录可用内存、锁页限制、NUMA、进程与线程亲和性、网卡/EID、UB 端口计数、系统时钟偏差、CUDA、GPU PCIe 速率和温度。用现场已经批准的工具确认两端互通和普通的 host→host READ。只记录设备别名，原始配置不进入交付目录。
2. 分别建立本次专用的 DS 安装前缀和 Python 环境。先保留旧部署，再按现场已验证的 URMA 构建流程重编 Worker 和 wheel。下面给出 CMake 构建入口。依赖镜像、已有构建脚本的现场修复、动态库路径、服务注册和认证参数使用该机已批准的操作方法。不要复制另一版本的源码修复或替换系统驱动。构建不可用时记录具体缺失，仍完成独立层测试。
3. A/B 使用同一 DS 提交。Worker 增加 `--enable_urma=true --urma_register_whole_arena=true --native_read_pool_mb=1024`。A 必须允许本机 SHM，B 必须物理持有测试页，目录可达。1024 是示例授权预算，按实际资源调整。只有获准直读的 B 增加 `--native_read_trusted_client=true`。先验证不允许直读时请求确实失败，再切换到专用已批准配置。核对实际启动的二进制、Worker 日志和 flag，避免管理脚本丢弃参数。
4. 两套框架使用各自已验证的环境。安装对应源码，保留匹配的 PyTorch、vLLM 本地扩展与 SGLang 内核。先验证普通导入。不要将 Lab 内历史 integrations 或快照加入 PYTHONPATH。`HS_NATIVE_*_ROOT` 对应实际加载目录的上级目录。运行库在当前框架环境分别编译。

```bash
export DS="$DS_B089"
(cd "$DS" && bash build.sh -M on -T on -X off -P on -j 2 -i on)
# 将该次构建的 worker 部署到 A/B，并在当前隔离环境安装该次新构建的 wheel。
export PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export FRAMEWORK=vllm
export HS_NATIVE_ONLOAD_ROOT="$ONLOAD" HS_NATIVE_FRAMEWORK_ROOT="$VLLM"
export HS_NATIVE_SDK_ROOT="$(python -c 'import yr.datasystem as d,pathlib; print(pathlib.Path(d.__file__).resolve().parents[2])')"
export BUILD="$RUN/build-$FRAMEWORK"
cmake -S "$ONLOAD/hisparse_onload/native" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_CUDA=ON -DHISPARSE_WITH_INDEXER=ON -DHISPARSE_WITH_LAB_FIXTURES=OFF \
  -DCMAKE_CUDA_ARCHITECTURES=89 -DPython3_EXECUTABLE="$(command -v python)"
cmake --build "$BUILD" --parallel 2
ctest --test-dir "$BUILD" --output-on-failure
export HISPARSE_OPS_LIBRARY="$BUILD/libhisparse_copy.so"
export PYTHONPATH="$BUILD:$HS_NATIVE_FRAMEWORK_ROOT:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
python -c 'from yr.datasystem.kv_client import KVClient; import hisparse_onload; print(KVClient.__module__, hisparse_onload.__file__); assert hasattr(KVClient, "native_read_intervals")'
python "$GUIDE/test_matrix.py"
```

示例 89 对应 4090D，设备不同请按实际架构设置。SGLang 另开干净环境，从 `FRAMEWORK=sglang`、`HS_NATIVE_FRAMEWORK_ROOT="$SGLANG/python"` 开始重建相应环境变量。现场如有经过验证的本地构建命令可沿用，必须实际启用 URMA 并验证新 ABI。此路线不需要 Lab 独立的 liburma 外接提供者。

## 2. 最小双机实验

在现场创建权限 0600 的 `$RUN/base.json`。用实际的 Worker 地址和独立的测试命名空间替换示意值。保留现有认证选项。`client_options_file` 可代替 `client_options`，避免两者并用。禁止把实际配置放进源码目录或结果集。

```json
{
  "backend": "datasystem",
  "local": {"host": "WORKER_A", "port": 31501},
  "owner": {"host": "WORKER_B", "port": 31501},
  "namespace": "dedicated-native-read",
  "window_bytes": 8388608,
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
export HISPARSE_PROFILE=1 HISPARSE_SCOPED_READS=1 HISPARSE_READ_POLICY=exact
export HISPARSE_PACKED_INTERVALS=1 HISPARSE_PACKED_SINGLETONS=1
export HISPARSE_DS_MAP_BYTES=0 HISPARSE_DS_MAP_REQUIRED=0 HISPARSE_RANGE_CACHE_BYTES=0
export HISPARSE_PRIVATE_TAIL_BYTES=0 HISPARSE_ASYNC_SEAL_DEPTH=0
export DS_NATIVE_READ_WINDOW_KEYS=4096
trusted=()
# 仅在专用信任域明确获准直读且 B 已启用时，执行下一行。
# trusted=(--trusted-client)
native_matrix() {
    local phase="$1" name="$2"
    shift 2
    python "$GUIDE/run_matrix.py" "$phase" --lab "$LAB" --config "$CONFIG" \
      --framework "$FRAMEWORK" --output "$RUN/$FRAMEWORK-$name" "${trusted[@]}" "$@"
}
native_matrix probe protocol
native_matrix smoke strict --requests 4
```

探针没有框架和 GPU 依赖，可提前在仅装 SDK、NumPy 和运行库的 A 进程运行。它必须在同一页读 1 B 冷数据，再读三次 value 576 B 加 scale 8 B，合计 1,753 B。热读绑定增量 0、命中 3、Worker 的 `rpc_calls` 增量 3、Client 为 0。每种模式 `wrs=completed>0`，关闭后 `resident_keys=0`，窗口为零。用服务日志、A/B 的进程线程和端口计数复核。SDK 计数只代表相应 API，不足以单独证明物理端口或网络流量。发现普通 Get、TCP 兜底、旧服务、字节错误或完成不全，立即判定该路径失败并先修复。

`smoke` 为 12 步逐步校验。每框架各自比较 off、worker、获准的 client。off 也是远端 DS 原有读取路径。检查所有模块来源、摘要、缺行数、有效字节、各步输出摘要和 `native_after_close`。没有显式授权就不运行直读。只有一种模式失败时先保留现场，确保故障已隔离，再继续独立模式。每次重跑使用新的输出名。


## 3. 配对测试和验收门槛

先在同一 DS 版本、同一框架完成下列短矩阵。脚本会为每次执行生成私有临时配置和新命名空间，用独立进程回放，按轮次轮换执行次序，保留 `order.json` 和两两比较。目录已存在时拒绝覆盖。两台机子的 CPU、内存、URMA 设备、EID、链路、拓扑与进程亲和性保持一致。

```bash
native_matrix paired frozen --writeback frozen --requests 4
native_matrix paired append --writeback append --requests 4
native_matrix rollover sync --requests 2
(
  export HISPARSE_PRIVATE_TAIL_BYTES=1048576
  native_matrix rollover tail --requests 2
  export HISPARSE_ASYNC_SEAL_DEPTH=2
  native_matrix rollover async --requests 2
)
(
  export HISPARSE_DS_MAP_BYTES=67108864 HISPARSE_MAX_PINNED_BYTES=134217728
  export HISPARSE_DS_MAP_REQUIRED=1
  native_matrix smoke mapped-check --native-only
  native_matrix paired mapped --native-only --writeback frozen
)
(
  export HISPARSE_RANGE_CACHE_BYTES=8388608
  native_matrix smoke cache-check --native-only
  native_matrix paired cache --native-only --writeback frozen
)
```

- `paired` 每组 3 个独立进程，128 步，前 8 步预热。标准配置使用 light，在同条件 strict 已通过后执行。汇总 p50、p99、逐对 p99 差值和符号。合并 360 步仍不能说明生产 p99.9。收益小于运行波动时标注未定，换独立种子和运行时段复测。比较器不会替你核对物理拓扑、实际库、授权预算和所有环境变量，须核对其余条件并保存差异。
- `rollover` 每 4 步追加一行，第 256 步封满第一页，第 260 步进入下一页。单列这两步、后续首次读取与 `close_ns`。确认尾页和异步封页确实使用了对应实现。比较总时间时要加入关闭排空。回放没有真实 token 计算，不能用这个结果报告 TPOT。
- `mapped` 严格检查 `read_ds_map_batches/bytes/spans`、映射命中、淘汰、失败、固定页峰值，对比同 mode 的无映射结果。`cache` 检查命中、补取、组装、额外 copy、占用和释放。两者不能同时打开。两帧交替轨迹会放大缓存收益。若本地副本抵消网络收益，保留无缓存组。
- 单变量比较示例。若只跑 worker，脚本没有自动生成跨模式的报告，此法仍可用于同模式的两个版本。

```bash
python "$LAB/scripts/native_read_compare.py" \
  --baseline "$RUN/$FRAMEWORK-frozen"/worker-[123].json \
  --candidate "$RUN/$FRAMEWORK-mapped"/worker-[123].json
```

**扩展组按证据选择**。最佳候选复测 requests=1/4/16，范围由显存和窗口预算决定。保持 payload 相同时对比 scoped 合批开关、链长 1/8/32、单路与获准的多设备、SGLang 索引队列以及额外的写流水。对照跑在同一框架和同一 DS 下。无法证明实际启用的选项仅记配置。`DS_NATIVE_READ_CHAIN` 和条带阈值在提交进程首次读取，Worker 模式需在 A Worker 启动前设置。多路仅在两端 Worker 配置了匹配的 `DS_HISPARSE_UDMA_RAILS=device0:eidIndex,device1:eidIndex` 且设备真实可达时验证。使用实际设备名，不把 bond 当作两条物理口。Client 主连接单列。用进程、设备和端口计数归因，不能只凭 `rails` 得出有效带宽翻倍。

**公平参照**。已安装的原生 vLLM 可以运行时，另外使用同一轨迹、同一有效 payload、相同时钟起止测全 HBM、原生 pinned、本地 DS、远端 DS。前三组用已有框架入口，DS 本机实验用 `native_read_mode=off` 和同节点放置，并证明实际命中。新脚本只对照远端 DS 的三条读路径，没有自带前两种基线。若需新增参照组，在现场单独实现计时入口，锁定计划、输出校验、布局、显存和同步点再比较。无法匹配的历史样本不得混合排序。不要为了完成矩阵恢复旧 owner 服务。真实模型、完整前缀复用和容量压力需额外验收。

## 4. 故障、性能拆解与迭代

在专用环境分别验证。优先使用小额度和模拟故障。不要在尚有 DMA 的设备上直接回收内存。

| 检查 | 期望 |
|---|---|
| 未授权 Client、禁用池、关闭 SHM 或旧 ABI | 清楚报错，无普通 Get 冒充成功 |
| 空请求、越界、乱序、错目标、旧版本或已释放 scope | 拒绝危险访问，其他请求的输出哨兵不变 |
| 授权窗口缩小、固定页超过预算 | 单批超过上限时明确拒绝，跨批出现轮换后能重新绑定。检查请求退场后的 B 常驻字节 |
| 首次缺连接、第 33 条 WR 命中新段 | 缺段时先零提交，刷新同实例后重试一次。实例变化时终止并使用新授权 |
| 部分提交、超时、缺 CQE、CUDA 消费异常 | 禁止消费和复用，记录隔离量，确认端点撤销和排空后再回收 |
| 客户端断连或 Worker 重启 | 检查短窗口锁头、旧授权占用和重新注册拒绝，不能依赖 TTL 自动回收 |
| 新旧请求同时引用同一页、CoW、部分封页、publish 失败 | 旧读者字节稳定，其他请求看不到未发布页，排空后再释放。回放未覆盖的情况增加针对性测试 |

**归因口径**

- 区分初始化/历史镜像、首绑定、预热、稳定 decode、写满页、排空/回收。按 `after − after_warmup` 计算累计计数增量，峰值和当前值不能相减当流量。记录每步缺行、有效字节、请求数、触页数和最大步序号。
- `ready_ns = plan_export_ns + gather_host_ns + fence_ns`。`total_ns = mirror_ns + ready_ns`。`gather_host_ns` 含 SDK、提交和内部等待，`fence_ns` 仅为最后剩余流等待。`bind_ns/read_ns` 是其内部或另一进程的嵌套计时，不能把 p99 或重叠区间相加。补充 GPU event 计时应使用独立剖析组。
- 元数据看 `binds/hits/rotations/resident_keys/peak_keys`、目录和 BIND 实际次数。数据看字节、放大、链长、`wrs/posts/completed/rails`、提交等待比、跨路均衡和带宽。CPU 看 SDK 与 A/B Worker 的独立消耗、线程迁移、每有效 MiB 的 CPU 时间和每步次数。写入看排队、D2H、commit、确认、删除及积压，说明可见性是否相同。
- 对最佳候选与相邻基线分开采样。使用 `perf stat` 的 task-clock、cycles、instructions、context-switches、cpu-migrations、cache-misses，短时 `perf record -g`、report/annotate 查函数和指令。对 Arm SPE 先查 `perf list` 和设备权限，再定位远端 NUMA 与访存热点。获准时用 BPF 或独立 ftrace instance 观测 sched_switch、sched_wakeup、futex 和系统调用，按进程、线程、时间窗口关联慢步。futex 等待要有调用栈和唤醒方证据。禁止全机长时间追踪。缺工具、权限或样本时写明缺失，不能把不可测当 0。
- 每轮只改一项，先写出可证伪的预期与回滚条件。优先分析实际占比最高的路径，检查范围规划、授权重查、SHM 分配、URMA 投递和 CQ 等待、CUDA 映射、CPU 队列或尾页确认。允许在现场独立工作树改代码、增加计数器和测试。先跑探针、严格校验和故障回归，再做无剖析配对复测。记录反例和负收益，只保留正确且收益超过波动的候选。若还有明确且可改善的瓶颈继续下一轮。最终在干净的固定版本上重放补丁，并用独立保留组确认，避免只报告最佳一轮。

## 5. 交付

只在现场建立一个独立交付目录。工作目录的全量中间证据不属于交付。交付不超过 **50 个文本文件，每个最多 5000 行**，禁止二进制、压缩包、base64、perf.data、内存转储、原始配置、地址、票据、密钥、用户数据和实际模型 KV。禁止外传、上传 GitHub 或 GitCode。不要把海量记录塞进一行绕过限制。

交付至少包含版本与命令、拓扑别名和计时定义、功能与故障矩阵、逐对结果和完整分母、分段分位数、典型步与全部异常步的精简原始行、两端 CPU 和网络差值、裁剪后的栈与采样范围、各轮假设和结论、可应用的文本补丁、干净重放结果、尚未解决的风险。用 run_id、步骤号、相对时间、样本数量和源摘要串联证据。保持随机正常样本，保留故障、异常和负结果。每项结论都标注已证实、推断或未测。先人工检查脱敏和补丁内容，再核对文件数和行数。
