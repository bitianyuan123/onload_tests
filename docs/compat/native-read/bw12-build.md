# BW12 现场构建　复用第三方依赖并隔离编译资源

两端分别执行，现场只测 B089。先封存 BW10 及已运行的 BW11，使用单独的 BW12 源码检出、虚拟环境和输出目录。上一轮仍在使用的依赖、进程与计数器保持原状。脚本 [bw12_build.py](../pd-snapshot/bw12_build.py) 默认仅生成计划。所有构建日志、路径与依赖信息留在本机。

## 1. 选取本机的空闲 NUMA 节点

先看 `numactl --hardware`、`lscpu -e=CPU,NODE,CORE,ONLINE`、`/proc/self/status` 的 `Cpus_allowed_list` 和 `Mems_allowed_list`，结合本机实际压测进程的 CPU 掩码、内存放置和其他任务分配。`PERF_NODES` 必须包含需要避开的所有节点，不能从设备名或历史 EID 推测。只有在确认无排他节点时才可传 `none`。脚本从在线 CPU、当前进程亲和性和允许内存节点的交集排除这些节点，按可用 CPU 数及可用内存选两个节点。`--nodes` 可显式指定。剩余节点不足两个时自动选择会停止，现场可显式选一个空闲节点。

实际运行由 `numactl --physcpubind=... --membind=...` 约束编译进程及其子进程。`-j` 取所选逻辑核数、cgroup v2 当前组与父组 CPU 配额、内存预算及可选 `--jobs` 上限中的最小值。内存取节点 MemFree 加 Inactive(file)、全机 MemAvailable 与 cgroup v2 剩余额度的最小值，留 15% 余量后默认每作业 2048 MiB。这是并行度估计，非内存硬限额。按实际最大 RSS、PSI、swap、链接峰值用 `--mib-per-job` 调整。cgroup v1 或容器无法看到上级限制时手动设 `--jobs`。例如 4 节点各 96 个可用逻辑核，排除 0 和 2，若可用内存至少约 452 GiB 且无其他限制，则使用 1 和 3 的 192 个逻辑核。现场节点布局不同应重算。即使绑定了不同节点，磁盘与内存总线仍会竞争，正式性能采集期间暂停编译。

## 2. 选择复用层次

| 位置 | 复用条件与证据 |
|---|---|
| `DS_LOCAL_LIBS_DIR/opensource_third_party` | 使用原有离线源码包。两版 `cmake/external_libs/*.cmake` 按版本和包摘要决定输入。构建仍需完成未命中的依赖 |
| `DS_OPENSOURCE_DIR` | 已编译安装的库。`cmake/util.cmake::ADD_THIRDPARTY_LIB` 用库名、摘要、版本、选项、编译器、编译与链接标记、补丁等计算子目录并检查 `*_install.txt`。以主配置的 `found in` 和 `Compiling` 日志区分实际命中与重编 |
| `CCACHE_DIR` | 自带 `ccache` 时，DS 的 CMake 自动启用 C/C++ compiler launcher。默认使用本任务缓存根的 `ccache` 子目录。已有可信专用缓存可加 `--ccache-dir`。不启用宽松匹配。用 `CCACHE_DIR=... ccache -s` 分别记录前后计数，不清零共用计数 |
| `DS_B089/build` | `-i on` 在同一检出内增量编译。每次 `-o` 输出到新的 `output/提交前缀-时间戳`，只验收本次 wheel。禁止跨检出直接搬 CMakeCache、编译器对象、生成的协议代码或成品 wheel |

B089 的 `cmake/dependency.cmake` 包含 RocksDB、protobuf、gRPC 与 brpc。主线兼容版本使用 RocksDB、protobuf、brpc、braft，已不在该图中引入 gRPC。执行时使用各自的原生依赖图。不能强迫主线复用旧 gRPC 或手工把旧链接参数写入新树。

未显式指定历史缓存时，脚本按机器架构、系统页长、工具链、Python ABI、构建环境和原生依赖定义选择持久目录。源码业务提交不进入依赖键。相同依赖、不同提交可复用。新工作树只复用确认兼容的依赖与 ccache。`--prior-build` 按旧脚本默认的 `/tmp/sha256(CMAKE_BINARY_DIR)` 寻址。旧任务显式设置过 `DS_OPENSOURCE_DIR` 时改用 `--deps`。不要把旧 build 目录本身传给 `--deps`。保持原缓存绝对路径有利于复用引入其他库路径的 gRPC、protobuf 与 brpc 构建选项。

使用历史缓存前须核对本机、页长、编译器、libc、C++ ABI、Python ABI、原生编译选项与依赖来源。脚本会检查各原生库目录后缀是否匹配安装描述的哈希，无法靠描述确认旧二进制内容与所有 ABI。指定旧缓存表示已核实它可独占写入且允许新增依赖和 `.bw12-abi` 记录。首次接管前缺历史证明就使用新缓存。未经核对、仍由其他任务写入、含残缺安装或挂载为只读的目录均不复用。原生 CMake 对不完整目录可能清除重建。脚本对专用检出和缓存加非阻塞目录锁，未接入脚本的进程不会遵守该锁。

## 3. 现场入口

在固定的 DS 检出和独立的 CPython 环境执行。先核实 UMDK 头文件与动态库、`cmake`、`numactl`、`make`、编译器和打包依赖。`BW12_BUILD_CACHE` 为本机已获准的长期专用目录，放在检出之外。首次使用时请用干净的检出，已有非本脚本生成的 `build/` 或 `output/` 会触发保护。

```bash
set -euo pipefail
umask 077
: "${DS_B089:?}" "${PD:?}" "${WORK:?}" "${PERF_NODES:?}" "${BW12_BUILD_CACHE:?}" "${DS_LOCAL_LIBS_DIR:?}"
python3 -c 'import sys; print(sys.executable, sys.prefix)'
git -C "$DS_B089" rev-parse HEAD
git -C "$DS_B089" status --short
df -h "$WORK" "$DS_B089"
opts=(--ds "$DS_B089" --cache "$BW12_BUILD_CACHE" --exclude-nodes "$PERF_NODES"
      --local-libs "$DS_LOCAL_LIBS_DIR")
# 如已核实旧缓存，下面两种形式任选其一
# opts+=(--deps "$PREVIOUS_DS_OPENSOURCE_DIR")
# opts+=(--prior-build "$BW10_DS/build")
# opts+=(--ccache-dir "$PREVIOUS_PRIVATE_CCACHE_DIR")
# opts+=(--nodes 1,3 --jobs 128)
python3 -B "$PD/bw12_build.py" "${opts[@]}" --dry-run
```

逐项复核 `nodes/cpus/jobs`、`memory_mib`、`available_deps`、`toolchain`、`deps`、`ccache_dir`。初次试验可显式指定 `--nodes` 固定选择，避免节点空闲度变化导致重选。预览不生成文件、不获取依赖、不执行编译。确认后另起一个新的输出文件。

```bash
report=$(mktemp "$WORK/bw12-build.XXXXXXXX")
python3 -B "$PD/bw12_build.py" "${opts[@]}" --run | tee "$report"
wheel=$(python3 - "$report" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    record = json.loads(f.readlines()[-1])
print(record["wheel"])
PY
)
sha256sum "$wheel"
```

输出最后一行含 `seconds`、`wheel`、`wheel_sha256`、`cache_hits` 和 `compiled`。保留首末行、命令、构建日志和产物哈希供现场核验。脚本检查实际 CMake 的 URMA、H2D pipeline、Python 选项以及 wheel 内 Worker、Client、Worker 库和 Python 绑定。只将确认后的 wheel 安装到本次专用环境。再次核对两端真实加载的 SDK、Worker、URMA 软件栈与 UDMA 映射。热修复后同一工作树再次运行，记录冷构建与增量时长、缓存命中和意外重编原因。若有未提交变更，补丁摘要与 HEAD 一同记录。仅用 HEAD 不足以识别运行版本。

## 4. 并行度与失败处理

两版 `scripts/build_cmake.sh` 在 CMake ≥ 3.28 时先执行 `scripts/build_thirdparty.sh`，多个独立库同时启动，每库又可能展开 `-j N`。把 192 直接传给这两个层次可能引起内存压力。脚本在这个版本区间生成临时构建入口，仅在副本中移除这次额外并行预热，正式配置仍执行原有 `cmake/dependency.cmake` 的依赖选择、缓存匹配和下载校验。各库依次使用选定的并发预算，DS 主目标仍按同一预算编译。较低 CMake 版本走原始 `build.sh`。保留源码、补丁和产物规则。若原生入口变化导致无法准确匹配，则停止并复查。正式命令采用 Release、`-M on -T on -X off -P 当前Python前缀 -i on`。发行包选项与本机 CPython 必须相配。

如果绑定失败、`jobs=0`、缓存无效、下载受限、编译失败、wheel 缺文件或测试不通过，先保存本次日志和失败位置，调整资源或切到新专用目录后继续。不要使用旧 wheel 代替。限制与权限无法满足时，先执行不依赖本次编译的裸 URMA 任务。开发机已用两版检出验证计划及临时脚本语法，合成脚本测试覆盖缓存、亲和性、并发限额、产物校验和增量重入。384 核构建时长、实际复用比例、内存峰值和真机绑定仍需现场反馈。
