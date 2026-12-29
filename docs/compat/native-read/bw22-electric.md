# 电组网　真实 vLLM 单 Worker 调优和最终测量

按 [共同要求](bw22-field.md) 先结束 BW18.1 并完成本站 SDK 阶段。可在 SDK 单独编译或空闲时准备以下 CUDA 扩展，禁止与计分争用资源。以下命令依赖共同要求中的变量和 measure 函数。

## 阶段二　优化真实 HiSparseRuntime 路径

本次使用 vLLM 的 `HiSparseRuntime`、`HiSparseMLAIndexGroup`、真实 CUDA 驻留解析、原生 pinned gather、DS 历史映射/单边 READ 和新增行镜像。固定一个 Worker、一个 MLA 层，每个请求每步一个 token。外部脚本提供合成但逐行可校验的历史 KV 和逻辑 top-k。每步由 GPU 自行判定 miss。没有启动模型服务、完整 Attention、网络 GPU 直写或真实采样器。绝不把结果换算为完整模型的 TTFT、TPOT。

A 主机使用本版 vLLM Python 与匹配的真实 `_C`，按 `bw20-verification.md` 的 vLLM 命令复测设备依赖用例。只允许相同 ABI 的已有产物。运行时核对加载路径、GPU、CUDA 扩展和新算子符号。

```bash
bash "$ONLOAD/onload_tests/compile_cuda.sh" shared "$RAW/cuda"
export HISPARSE_OPS_LIBRARY="$RAW/cuda/libhisparse_copy.so"
export HISPARSE_CPU_PLANS=1 HISPARSE_PACK_SLOTS=1 HISPARSE_DS_MAP_STRIDE_BYTES=65536
python3 -B - <<'PY'
import inspect, torch, vllm._C, yr.datasystem.hisparse
from vllm.v1.hisparse.runtime import HiSparseRuntime
from hisparse_onload import cpu_plan
lib = cpu_plan.library()
assert torch.cuda.is_available() and lib is not None
assert all(hasattr(lib, k) for k in ("hisparse_copy_registered","hisparse_disjoint_slots","hisparse_uniform_window"))
print(torch.cuda.get_device_name(),vllm._C.__file__,inspect.getfile(HiSparseRuntime),yr.datasystem.hisparse.__file__)
PY
(cd "$ONLOAD" && HISPARSE_TEST_REQUIRE_MAPPED=1 python3 -B -m unittest onload_tests.test_native_reads)
export BW20_ARM="${SDK_WINNER:?measured SDK arm including base if fastest}"
export BW20_LOCAL_MIB=32768 BW20_REMOTE_MIB=32768 BW20_HOST_MIB=49152
export BW20_GPU_MIB=18000 BW20_RESERVE_MIB=3072
measure smoke "$RUN/rt-smoke"
measure tune "$RUN/rt-tune"
```

请按实际空闲量修正预算。若恢复了新 shell，重新执行 D 端 `env22`，确保应用、分配器、授权和 Worker 配置与冻结的 SDK 一致。`BW20_ARM` 仅接受 `bw20_sdk.ARMS` 中的名称，脚本会覆盖其中定义的环境变量。新策略需要给 ARMS 增加独立名称，保存补丁并完成回归。不得给已有名称换含义。

- smoke 在 B4、K512 上做五种放置、连续 128 步、私有尾页回读、64/128 步封页和 drain。四个基本对照为全 HBM、框架直接管理 pinned、本地 DS 共享内存原池、远端 DS 单边 READ 后从 A 窗口搬至 HBM。纯 HBM 仍走同一驻留解析。正式跑之前检查没有额外 issuer/owner 服务、没有 fallback、应用真的发生了 READ。
- tune 隔离 `auto/packed/uva`、本地复制与远端读取重叠、`commit_and_bind`。写回必须保留可见性、尾页与已提交页的正确性。遇到实际设备不支持的候选，保留失败原因，使用 `bw20_runtime.py one --only` 复用 plan 中的其他编号继续独立验证，不能将整组记成通过。
- 运行下面的独立 ABBA。变量依次为 Python/原生 CPU 分流及映射、描述符空闲槽 1/3、软件映射块 64 KiB/2 MiB。后两种都固定原生计划，其余参数读取 `bw21_compare.py`。这些是单变量探索，确认获胜组合时再补一次组合配对。对 Runtime 代码和配置自主做多轮开发，使用新目录。每次核对逐请求缺行、映射覆盖、真实字节、零越界、资源归还、代码/参数一致性和四臂顺序。

```bash
pair22() {
    export BW21_AXIS=$1 BW21_GROUP=$2
    measure compare "$RUN/compare-$1-$2-$3"
}
pair22 plan smoke 1
pair22 plan batch 1
pair22 plan mixed 1
pair22 slots pool 1
pair22 stride pool 1
```

优先剖析 `plan_wait_ns`、`route_ns`、`acquire_ns`、`read_ds_map_prepare_ns`、`read_pack_cpu_ns`、热槽复制、窗口等待、封页和异步回收。大 batch 比较 `BW20_CHUNK` 2048/4096/8192、`BW20_STAGES` 1/2/4、`BW20_STRIPE` 0/32。实际窗口大小限制可并行深度，不以配置值代替在途量。混合驻留重点查局部先提交能否覆盖网络时间。本地 DS 明显落后 pinned 时查授权导出、UVA 往返、重复注册、构造描述符和同步点。CPU 路由在全远端无缓存时可能绕过，不能强行计为收益。

## 阶段三　最优版本固定后执行正式测量

先从干净版本重放保留补丁，重新构建并做 correctness smoke。冻结 SDK 和 Runtime 的提交、补丁、设备/轮询核、内存页型、库摘要、环境和开关。**最终目录必须全新，调优目录不作为正式数据。** 将获胜设置显式 export，包括 `BW20_ARM/BW20_EXPORT/BW20_CHUNK/BW20_STAGES/BW20_STRIPE/BW20_SEAL/BW20_TAIL_BATCH` 和 `HISPARSE_CPU_PLANS/HISPARSE_PACK_SLOTS/HISPARSE_DS_MAP_STRIDE_BYTES`。仅在确有必要时调整驱动脚本内的固定预算，并记录。不要将最佳观察值按形状挑选拼接为一套版本。

```bash
export FINAL="$RUN/final"
measure final "$FINAL"
python3 -B "$PD/bw22_final.py" "$FINAL" --inventory --local-mib "$BW20_LOCAL_MIB" --export "$BW20_EXPORT"
cat "$FINAL/coverage.json"
```

- `final` 应有 252 次实跑，每次 128 步。输出 `coverage.json`、`final.csv`、`paired.csv` 以及分组 CSV/HTML。`verified=true`、252 条记录、118 项配对、无 pending 和 missing 才说明脚本验收通过。`--inventory` 仅列缺项。中断后先核对 `.private/.unchecked`，确认可回收再重启缺失组。若已改变版本、顺序或配置，创建新组或重测整套。保存失败和跳过原因。
- `batch` 16K、K1024，B1/4/16/64/256。`long` 同 K、128K、B1/4/16/64。两组都做四驻留正反序。`holdout` 使用独立 3037 种子。`context` 在 B4/64 测 16K/128K 与 K512/1024/4096。`fixedhot` 在 B64、128K 固定 4096 个热槽再改变 K。`working` 固定 B16、K1024，16K/64K/128K/256K 分别占每请求单层 10.25/41/82/164 MiB。按真实字节计容量。
- `locality` 覆盖离散、顺序、固定、50%/95% 输入复用、热点、读新行和热槽 1024/4096/8192。`cache` 设置远端各请求前 0/16/64 页常驻本机。分别给出 HBM 实际命中率、本机缓存命中率、局部填充成本。预装前缀不代表在线自动替换缓存。`observer` 对照全校验与每步轮转抽 32 行，比较验证间隙、排空和写回长尾。抽样不能代替全校验验收。
- `mixed/mixed128` 在 B256、16K/128K、K1024 下按等长请求嵌套选择 0/25/50/75/100% 的历史归 A 池，B 池持有其余历史。正反序画吞吐、p50/p99、CPU、实际远端字节和实际本地 miss 比例。历史归属比例不等同热槽或行缓存命中率。
- 另做物理容量边界。B256×128K 的全 HBM 单层仅历史约 20.0 GiB。以 `campaign plan long256 "$RUN/long256"` 的 floor、实测空闲和 workspace 为准，足够时据实调整预算并运行 `measure long256 "$RUN/long256"`。不足时记录容量上限，通过 `one --only` 继续能容纳的路径。不得降低窗口余量或以 DS 替代全 HBM。此组在 252 例之外。

## 实际 Worker 容量实验

独立于 252 例，在同一冻结版本上增加 15 次运行。每臂均 B64、128K、K1024，四驻留和 50% 混合各 128 步。三个目录依次为 `control`、`small-A`、`small-B`。A/B 的 `--shared_memory_size_mb` 建议分别配置 32768/32768、12288/32768、32768/12288。先确认实际容量，再开始对照。只改变一端共享池。保活配额、其他参数、页型、NUMA、D 端预算和负载均不变。切换前必须排空，重启专用 Worker 后重新确认路径。`BW20_LOCAL_MIB` 等预算只做准入和映射上限检查，修改它们不等于改变物理池。

```bash
# 两端各自在本机执行。ARM 取三个目录名之一，ROLE 只取 A 或 B
export POOL="$RUN/pools"
python3 -B "$PD/bw22_pool.py" snapshot "$POOL/${ARM:?}" "${ROLE:?}" "${WORKER_PID:?}"
# D 在每臂两端准备完成后执行
measure pool "$POOL/$ARM"
# 完成三臂后在站内合验。D 同目录只需对应 A.json、B.json 与 rt-pool
python3 -B "$PD/bw22_pool.py" audit "$POOL" --local-mib "$BW20_LOCAL_MIB" --export "$BW20_EXPORT"
```

`snapshot` 只读取实际启动参数的白名单和 Worker 可执行文件摘要。另采 VMA、RSS、锁页、SHM 真实映射、DS 用量峰值、客户端接收区、GPU 峰值、NUMA 和设备映射，区分容量与实际驻留。若本站禁止两机间文件汇集，通过站内已有共享目录或人工核对脱敏数值，不向站外传文件。

## 结论必须回答的三个假设

1. 本地 DS 是否接近 pinned。同一轨迹、实测 miss 相同的前提下报告每步配对差和吞吐比。建议等效区间用 ±5%，多组交错复验后给区间。证据不足写不确定。对齐 `wall_ns`、`gpu_onload_ns`、`finish_ns`、`process_cpu_ns`，不能单看 CPU 提交段 `onload_ns`。
2. 远端与本地 DS 曲线的差额是否主要来自传输。`paired.csv` 的差为右侧减左侧、比为右侧除左侧。remote/local 同时改变本机地址映射、路由、准备与控制成本，先拆各段再归因。每步差值的 p99 不能用两路 p99 相减替代。
3. 未饱和时增 batch 是否仍增加时延。用每步实际行数、独立父对象、有效字节、WR、post、在途、首包和排空间隙解释斜率。将固定总缺行对照与固定每请求缺行对照分开。带宽有余量时 CPU 线性成本和排队仍可能增加。若数据反驳假设，按实测结论汇报。

`kv_steps_s` 用请求步数除以同步步骤和末次排空。`replay_steps_s` 还包括轨迹生成、校验及间隙。`active_GBps` 的分母是整步活跃时间。GPU 事件含主机供给等待，CPU、GPU 和异步写回有重叠。分别报告首次准入、首步、稳态、64/128 封页、回收、p50/p95/p99 和有效吞吐。单条 128 步的最近秩 p99 为第二慢样本，关键结论用独立重复验证。
