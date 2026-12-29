# BW18 电组网 B089 构建与复用

电侧 A、B 两机各执行一次。两端可以同时构建，客户端、Worker 与不同测试配置可复用本机同一份已核验的 wheel。光侧裸 URMA 不需要构建 DS。仅在 B089 上做现场验收。禁止跨机器传输缓存和 wheel。

## 1. 先找已有构建

电侧 BW12 的记录中，双节点上限设为 64，旧依赖复用的一次构建约 465 s，同一工作树再次增量构建约 44.5 s。近期反馈超过 1000 s，现有数据缺少当次配置、编译、安装各段计时，无法将差异归因于某一阶段。先在本机查找旧 `bw12_build.py --run` 的完整 JSONL、原 DS 的 `build/.bw12.json` 和 `build/CMakeCache.txt`，保留原始路径。核实旧构建未在写入、安装包和服务均已分开，确认运行期使用的 URMA SDK、Python、libc、工具链和 C++ ABI。

| 已有材料 | 执行方式 | 避免的工作 |
|---|---|---|
| 本机本版本的 BW18 记录 | 同一个 `--cache`、相同参数，先执行 `--run --require-hit` | 命中时跳过 CMake、编译、打包 |
| 本机可信 BW12 记录，确认原构建时源码干净、同 DS 完整 SHA、同外部 SDK，原目录仍在 | 下方 `--adopt-report`，复核后本机复制并登记 | 不需要再编同一个 DS |
| DS 代码有变动，只有可信依赖 | 沿用 `--prior-build` 或 `--deps`，复用编译树和 ccache | 新树复用已安装依赖，业务代码迭代只重建受影响目标 |
| 无可用依赖 | 先找正确目录，确认本机离线包，再加 `--allow-cold` | 保留此次生成的依赖和缓存，避免下一轮再做冷构建 |

`--adopt-report` 只接受可信的 `bw12_build.py` 标准输出。旧记录缺少构建时工作树和外部 SDK 的历史摘要，需要现场已有记录独立证实，无法证实时只复用依赖。旧工作树当前干净也不足以单独证明当时的输入。不要手填 JSON 代替原报告。

## 2. 选节点和并发度

按 `numactl --hardware`、`lscpu -e=CPU,NODE,CORE,ONLINE`、`/proc/self/status`、压测 CPU 掩码与实际内存落点设置 `PERF_NODES`，包含所有需避开的节点。优先另选两个空闲 NUMA。若本轮压测确实占用 1、3，编译才可显式使用 0、2。不要沿用历史节点号。无排他任务可显式填 `none`。正式采样前停止编译，避免共享 I/O 和内存总线干扰。

不要继承 `--jobs 64`。默认自动取所选节点的可用逻辑核数、cgroup CPU 配额、内存预算的最小值。内存取节点 MemFree 加 Inactive(file)、全机 MemAvailable、可见 cgroup 祖先剩余额度三者最小值，保留 15% 余量后每任务默认 1536 MiB。支持 cgroup v2 与常见挂载布局的 v1。容器无法看到上级限制或挂载布局特殊时，核实限制后显式指定 `--jobs`。计划中的 `ceilings` 和 `limiting` 给出各上限及当前约束。两个节点各 96 个可用逻辑核、可用内存共 360 GiB 且没有其他限制时，BW12 默认内存预算允许 153 个并发任务，BW18 允许 192 个。此处是预算示例。

查看同类编译 `cc1plus` 实际 RSS、链接峰值、内存压力、swap 和 cgroup `memory.events`。内存紧张时用 `--mib-per-job 2048` 或限制并发。只有实测显示内存限制明显、峰值和压力仍允许时才下调，例如 1280。显式 `--nodes` 支持列出更多空闲节点。`-j` 表示允许的并发度，主目标依赖图和串行链接会压低实际并发。

两版的 `build.sh -j N` 设置 `BUILD_THREAD_NUM`。`scripts/build_cmake.sh` 将它传给配置和 `cmake --build -j N`。`cmake/util.cmake::ADD_THIRDPARTY_LIB` 的 Make、CMake、configure 路径都沿用此值。`third_party/jemalloc.BUILD` 中的 `-j16` 属于 Bazel。脚本用临时驱动避免 CMake ≥ 3.28 时同时预热多个各自使用 N 个任务的包，主配置仍按原图逐个处理依赖。默认 Unix Makefiles。已有完整热依赖时可在独立编译树对照 `--ninja`。若 configure 型依赖需要重编，原生脚本会使用 `CMAKE_MAKE_PROGRAM`，此时先用默认 Make 补齐依赖，避免让 Ninja 处理传统 Makefile。脚本检查实际 CMake 生成器、并发参数及依赖日志。

## 3. 执行入口

使用稳定的编译 Python 前缀和本机持久化缓存目录，均放在一次性 `WORK` 和 DS 检出之外。部署时可以把已验证的 wheel 装入同 ABI 的独立运行环境。首次在本机找到正确配置后保留整套参数。所有日志、绝对路径与完整缓存清单留在本机。

```bash
set -euo pipefail
umask 077
: "${PD:?}" "${DS_B089:?}" "${BW12_BUILD_CACHE:?}" "${PERF_NODES:?}" "${RUN:?}" "${DS_LOCAL_LIBS_DIR:?}"
opts=(--ds "$DS_B089" --cache "$BW12_BUILD_CACHE" --exclude-nodes "$PERF_NODES"
      --local-libs "$DS_LOCAL_LIBS_DIR")
# 按第 1 节核对旧缓存，两种目录参数任选一个，后续保持相同
# opts+=(--prior-build "$PREVIOUS_DS/build")
# opts+=(--deps "$PREVIOUS_DS_OPENSOURCE_DIR")
# opts+=(--ccache-dir "$PREVIOUS_PRIVATE_CCACHE_DIR")
# opts+=(--nodes 0,2)
python3 -B "$PD/bw18_build.py" "${opts[@]}" --dry-run
```

确认实际 `nodes/cpus/jobs/limiting`、`revision`、`slot`、`deps`、`available_deps`、`missing_deps`、`wheel_candidate` 和 `incremental_candidate`。`--prior-build` 优先读取旧 `.bw12.json` 的真实依赖路径，只有无标记时才按原生默认值 `/tmp/sha256(CMAKE_BINARY_DIR)` 推导。手工指定过 `DS_OPENSOURCE_DIR` 时直接使用原路径 `--deps`。B089 的 `cmake/external_libs/{grpc,brpc}.cmake` 将其他依赖的绝对路径写入缓存键，移动安装库可能造成连锁重编。`DS_LOCAL_LIBS_DIR` 只供应离线源码包。预检会校验依赖安装描述哈希，缺 RocksDB、protobuf、gRPC 或 brpc 时默认阻止开启昂贵构建。库名存在只能说明有候选，原生 CMake 仍根据版本、选项、补丁等决定实际命中。主线计划不要求 gRPC。

```bash
extra=()
# 已确认 BW12 记录且尚未登记过时启用
# extra=(--adopt-report "$PREVIOUS_BUILD_JSONL")
# 只有确实需要从离线源码包首次构建时启用
# extra=(--allow-cold)
report=$(mktemp "$RUN/build.XXXXXXXX")
verify=$(mktemp "$RUN/build-hit.XXXXXXXX")
python3 -B "$PD/bw18_build.py" "${opts[@]}" "${extra[@]}" --run | tee "$report"
python3 -B "$PD/bw18_build.py" "${opts[@]}" --run --require-hit | tee "$verify"
wheel=$(python3 - "$report" "$verify" <<'PY'
import json, sys
def last(path):
    with open(path) as stream:
        return json.loads(stream.readlines()[-1])
a, b = map(last, sys.argv[1:])
if b["mode"] != "hit" or any(a[k] != b[k] for k in ("revision", "scope", "wheel_sha256", "sdk_sha256")):
    raise SystemExit("unverified wheel reuse")
print(b["wheel"])
PY
)
sha256sum "$wheel"
```

复用前检查 wheel 内 Worker、SDK、Python 绑定、`.commit_id` 完整提交、Release、URMA、H2D pipeline、异构选项、wheel 和配置摘要，以及实际 URMA 库与头文件摘要。安装后仍须核对 D 和 Worker 的实际加载路径、二进制和共享库摘要，启动功能短验。更换编译 SDK、底层库、系统头文件或工具链后，用新的 `--sdk-tag` 隔离编译树，涉及第三方 ABI 变化时一并换依赖缓存并检查 ccache。不要通过 `--rebuild` 掩盖 SDK 变化。若提示损坏，保留失败证据并从确认的输入重建。

## 4. 增量迭代和耗时归因

`--ds` 必须是干净的本地 Git 检出。优化补丁请在独立工作树先本地 commit，禁止推送现场修改。脚本只从本地抓取精确提交，切换缓存下的专用编译树，保留未变化源码的 mtime 和 `build/`。编译图、生成器、工具链、Python 前缀或依赖路径变化会隔离构建。每次指定新的 `-o output/提交前缀-时间戳`，以完整提交独立保存索引和当次 CMakeCache。A→B→A 可再次命中原 A。不得单独清理已登记的 output、直接编辑缓存树或在其上启动其它构建。需要同版本重新编译和打包时用 `--rebuild`。

| 记录项 | 判读和处理 |
|---|---|
| `mode`、`total_s`、`seconds` | 区分 hit、adopt、new-tree、incremental。前两者构建秒数为零，完整校验耗时计入 total_s。提交和构建环境相同的复验必须为 hit |
| `stage_s.configure`、`cache_hits`、`compiled` | 含原生依赖检查和缺失包编译。发现大库重编时先核查旧缓存路径、版本和安装描述 |
| `stage_s.compile`、`ccache_delta`、`average_cores` | 比对生成器、任务额度、实际占用和缓存。平均核数为构建子进程 CPU 秒除以驱动墙钟秒，覆盖整个驱动。ccache 不可用或不支持统计时返回空字典。检查私有 ccache 容量与驱逐计数 |
| `stage_s.install`、`stage_s.package` | install 包括安装脚本和 Python wheel，package 包含后续符号处理、tar 打包等。此处耗时高时加大 C++ 编译并发收益有限 |
| `max_child_rss_kib` | 子进程单次最大 RSS，无法替代进程组总内存峰值。另采集 PSI、swap、cgroup memory.events 及可用的 memory.peak |

归档时在本站已有构建记录中保留脱敏的模式、时间、任务上限、有效并发、受限原因、命中与重编列表、版本和产物摘要。首次构建、热命中、必要的源码增量分开报告。旧 BW12 材料不具备这些分段数据时留空。构建失败或验证失败须记录阶段和日志位置，禁止安装未通过检查的输出。
