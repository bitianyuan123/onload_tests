# R9 开发机验证记录

2026-12-19 · [读路径设计](r9-exact-reads.md) · [现场复验任务](r9-exact-field.md) · [物化量 CSV](r9-exact-reads.csv) · [Mooncake 每轮记录](r9-mooncake-loopback.csv)

## 版本、环境与结论

| 组件 | 本次固定版本 | 范围 |
|---|---|---|
| 共享库与测试 | [a1ac5a3](https://github.com/bitianyuan123/onload_tests/commit/a1ac5a3cc177462ced423719dd981121150c51c5) · `codex/hisparse-r9-compat` | 规划、租约、owner v2、两套后端、现场工具 |
| DataSystem B089 | [eb84ea9f9](https://github.com/bitianyuan123/yuanrong-datasystem/commit/eb84ea9f9d103afdde32a80ad6675dc9c811fd27) · `codex/hisparse-r9-compat-b089` | 项目基线 `237c4e4f1`，历史环境优先 |
| DataSystem 主线兼容版 | [82402aaf0](https://github.com/bitianyuan123/yuanrong-datasystem/commit/82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e) · `codex/hisparse-r9-compat-mainline` | 项目主线基线 `17619dc46`。未宣称跟踪验收时社区 HEAD |
| vLLM | [2f33941603](https://github.com/bitianyuan123/vllm/commit/2f33941603bd79ea542be621f704d76238fe2533) | R9 既有兼容代码，本轮未修改框架 |
| Mooncake | 0.3.14 master 与 Python wheel | 修改共享库适配器，原生范围接口保持原样 |

4 vCPU、8 GiB x86_64 虚拟机。CPU 验证、回环双客户端与原生 worker 使用独立环境，限制线程数、单任务增量编译、降低调度优先级。没有真实 GPU、双机 UB、Arm 服务器或模型级推理数据。下面的测试有重叠，不能相加为去重用例总数。

**结论。** 可以把内容验证策略和传输粒度独立配置。受信易失对象可在不存每行摘要的情况下做 1× 规划。严格完整性时仍由校验粒度决定可省下的字节。对真实 B089 的 SDK 证据表明可以避免在 A 常驻整页。Mooncake 回环中小段过多的固定开销超过减少的流量。保留原有默认策略，按硬件实测选择，禁止以开发机结果批准直写。

## 可复核的字节证据

1. [现有 134 组](read_cost.csv)重新执行后逐字节一致。新增 [98 组](r9-exact-reads.csv)包含 7 种访问、2 种 packed 能力、7 组验证与读取策略。共享实现、B089 和主线 SDK 三份 CSV 完全一致。每次独立构造目标与保护字节，验证租约释放。`simulated_calls` 是模拟后端的返回值，不能当作 RPC 或 CQE 次数。
2. B089 使用本地 etcd、两个真实 TCP worker 和实际 Python 绑定。B 持有两个各 36,864 B 的对象。每对象取 `(1,5)、(1795,37)、(36863,1)`，返回 86 B，1 次原生批读。单对象 259 个不相邻的单字节段，返回 259 B、2 批。两项 A 无完整副本，100% 抽样和 strict 各读并验证 73,728 B，整读对照观察到 A 上两个完整副本。窗口回到零。另测同批 data2/data3 43 B、错误长度、相同键内容冲突无新收据、R8 旧 worker 拒绝新格式，均符合预期。
3. CPU 模拟 256 个目的共享一个计划、一个压缩地址映射和 256 份独立读租约。最后一份释放之前 256 B 仍被占用。512 个离散字节的拼接峰值为 768 B，767 B 在调用后端之前被拒绝。跨请求边界取两份 4 B 总计 8 B，未触发自动整页预取。
4. RH2D 用实际 owner 规划和 CPU 设备替身，覆盖 B 端 48 B 供给 64 B 扇出、257 段按 256 + 1 拆批、策略错配、旧协议、早期失败、超时、部分写入及隔离。Mooncake 也覆盖真实 TCP 内存源与模拟设备的组合。以上未验证真实设备注册、传输、GPU 可见性、物理口和 p99。

## Mooncake 0.3.14 回环对照

每步两个 37,440 B 的 C4 对象，每个对象跨 4 行选 16 行。4 个候选对象轮换、4 个快照键、每组 4 轮，每轮预热 8 步、计时 128 步，中途停 300 ms，停顿在计时区外。进程绑一个 vCPU，`MC_STORE_MEMCPY=0`。各轮各自求分位，再取四轮中位数，单位 μs；CPU 只计调用线程。表中整读记一个逻辑区间。所有输出摘要相同。

| 完整性 | 策略 | 每对象 B | 段数 | 每步 p50 | 每步 p99 | 线程 CPU p50 |
|---|---|---:|---:|---:|---:|---:|
| strict | whole | 37,440 | 1 | 541 | 1,929 | 409 |
| strict | auto8 | 37,440 | 1 | 747 | 3,100 | 611 |
| strict | auto32 | 9,792 | 17 | 1,512 | 1,758 | 764 |
| standard | whole | 37,440 | 1 | 543 | 1,235 | 410 |
| standard | auto8 | 37,440 | 1 | 741 | 1,874 | 604 |
| standard | auto32 | 9,344 | 32 | 2,162 | 2,578 | 814 |
| standard | gap24 | 9,704 | 17 | 1,444 | 1,620 | 695 |
| standard | exact | 9,344 | 32 | 2,166 | 2,449 | 811 |

本轮 exact 比 standard 整页少物化 75.04%，gap24 比 exact 每个对象多读 360 B、少 15 段。整页在这台单核回环机器上延迟最低。相同字节量的 auto8 与 whole 仍有不同规划成本。没有分离引擎后台线程、系统噪声与物理互联开销，尾延迟仅用于选取现场对照，不能据此断言 URMA、GPU 或模型的最优阈值。

## 执行记录和复现入口

| 环境 | 命令或入口 | 结果 |
|---|---|---|
| 三套 SDK，独立进程 | 从运行时提交导出 `hisparse_onload` 和 `onload_tests`，挂接对应 vLLM、SGLang 与 research_src 工作树，设置原版 URMA 头文件、CPU Torch 和每次唯一的 SDK 路径。`python -B -m pytest -q -p no:cacheprovider -rs onload_tests` | 共享、B089、主线各 772 通过、593 子测试通过、19 跳过。跳过涉及 CUDA 及另一个 Python 环境的原生 Mooncake。vLLM 缺生成的版本文件有警告 |
| DataSystem 纯 SDK | 各自 `tests/python` 下 `PYTHONPATH=$ISOLATED_SDK python3 -B -m unittest test_hisparse` | B089 123、主线 122 通过。旧测试中的无约束 Mock 会伪造策略字段，现显式设置 strict，并增测真正错配拒绝。超段拒绝用例已改验切批、内容、预算与释放 |
| DataSystem 原生绑定 | `python -m unittest test_kv_cache_client.TestReadIntervalBatches` | B089 11、主线 12 通过 |
| B089 双 worker | `python -m unittest test_kv_cache_client.TestKVClientMethods.test_hisparse_exact_packed_memory` 和下文探针 | 原生用例与两版 worker 正反对照通过 |
| 两版 worker | `interval_owner_hints_test.cpp`、`packed_intervals_test.cpp` 对应 GoogleTest，增量编译 `worker_oc_service_get_impl.cpp` 与 `worker_worker_oc_service_impl.cpp` | 每版 22/22。x86_64 和 AArch64 `-mcpu=neoverse-n2 -DUSE_URMA` 共八个目标文件成功，B089 完成 worker 链接。主线缓存中的其他服务 ABI 不兼容，未做完整集群重构建 |
| vLLM R9 | CPU 平台、禁用 pinned 内存、`pytest -q -rx --noconftest -c /dev/null -p no:cacheprovider tests/v1/kv_connector/unit/test_hisparse_*.py tests/v1/core/test_prefix_caching.py` | 两个 SDK 各 428 通过、11 子测试通过、2 个既有 XFAIL，均为 draft layer FULL/NONE 的 worker 替身和 ROCm 限制 |
| Mooncake Python 3.11 | `python -B -m unittest discover -s onload_tests -t . -p 'test_mooncake*.py'` 与 `onload_tests.test_portable_onload_probe` 合跑，另跑 `python -B -m unittest -v onload_tests.test_framework_pages` | 前组 62 通过，后组 8 通过，包含真实 TCP 及框架工厂。没有真实 GPU |
| 现场矩阵 | 四份策略各跑 `residency_matched plan --case smoke --rounds 1` 与 `--case origin --rounds 5 --five` | 共 8 个计划成功生成。矩阵审核、负例与跨策略审计由单测验证，真实 GPU 矩阵未执行 |

不同 SDK 在单独进程中导入 `yr.datasystem.hisparse`。开发机使用只含该模块的临时包做 CPU 单测，原生测试单独加载实际绑定。编译复用已有构建目录、依赖和生成的 RPC 头，低优先级串行执行。下面给出在对应环境中的复现命令，现场构建和启动参数以匹配分支为准。请勿以临时 Python 包代替原生验证。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
python3 -B docs/compat/read_cost_probe.py > "$OUT/baseline.csv"
cmp "$OUT/baseline.csv" docs/compat/read_cost.csv
python3 -B docs/compat/read_cost_probe.py --r9 > "$OUT/common.csv"
for tree in "$B089" "$MAINLINE"; do
  python3 -B docs/compat/read_cost_probe.py --r9 --sdk-file "$tree/python/yr/datasystem/hisparse.py" > "$OUT/replay.csv"
  cmp "$OUT/common.csv" "$OUT/replay.csv"
done
cmp "$OUT/common.csv" docs/compat/r9-exact-reads.csv

HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 \
python3 -B -m onload_tests.exact_interval_probe --config "$DS_STAGED" --owner-id "$B_ID" --consumer-id "$A_ID"
MC_STORE_MEMCPY=0 nice -n 15 taskset -c 3 python3 -B -m onload_tests.mooncake_exact_probe \
  --master-bin "$MOONCAKE_TEST_MASTER" --steps 128 --warmup 8 --rounds 4 --pause-ms 300
```

原生构建在受限开发机已准备的临时构建目录执行。实际调用为 `python3 tools.py b089 '!worker_oc_service_get_impl.cpp' '!worker_worker_oc_service_impl.cpp'` 及 `modern` 变体、`python3 tools.py b089 link:worker/object_cache:worker_object_cache link:worker:datasystem_worker_shared link:worker:datasystem_worker_bin`、`python3 tests.py "$B089" "$MAINLINE"`、`python3 arm-check.py worker_oc_service_get_impl worker_worker_oc_service_impl`、`python3 arm-modern.py worker_oc_service_get_impl worker_worker_oc_service_impl` 和两版 `bash sdkcheck/launch.sh "$flavor"`。这些是复用缓存的本地包装命令，未作为上游构建接口发布。现场以仓库构建脚本和[实际环境手册](rh2d-environment.md)为准。

## 提交前核对

两版 DataSystem 均已执行 `git status --short`、`git diff --check`、`git diff --cached --check` 和提交后差异检查。审查范围包括主存键识别、客户端能力、校验与回执、读保活、持久化隔离、失败重试和回收，更新了两版 SDK 使用手册与 `.repo_context`。主线与历史版没有合并替换彼此的存在性查询和部署依赖。

* **热路径。** 批内复用读计划、哈希和偏移映射，顺序拆批预留峰值临时空间。新增写确认可能增加网络和 CPU，`read_checksum_ns` 含结构检查。实际 p99、核消耗和带宽仍需双机验证。
* **并发。** 共享读取由现有读池锁和使用计数保护，网络 I/O 在临界区外，分配代次和注册生存期与完成状态绑定。不改变全局锁顺序。早期失败释放，未知完成隔离。
* **恢复。** 新格式只用于易失对象。新写入保持 intent、不可变数据和收据顺序。未确认数据不发布，结果不明按原操作身份与字节对账。未更改持久化、重启重建和压实协议。进程崩溃、主节点切换、长时泄漏及真实设备失效仍须现场专项验证。
