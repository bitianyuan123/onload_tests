# 电站　写回、GPU 同步与整个 Worker 的收益

从 BW22 现场记录继续，用 [共同步骤](bw23-field.md) 准备与完成 SDK 训练及独立留出，采样按 [系统观测](bw23-system.md)。无需等待光站。保留原 BW22 特有的 ICE 改动证据。优先完成一组旧版本同站重放，避免环境变化和构建漂移混进优化收益。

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
assert all(hasattr(lib, k) for k in ("hisparse_copy_registered","hisparse_disjoint_slots","hisparse_uniform_window","hisparse_write_pinned","hisparse_pack_misses"))
print(torch.cuda.get_device_name(),vllm._C.__file__,inspect.getfile(HiSparseRuntime),yr.datasystem.hisparse.__file__)
PY
(cd "$ONLOAD" && HISPARSE_TEST_REQUIRE_MAPPED=1 python3 -B -m unittest onload_tests.test_native_reads)
export BW20_ARM="${SDK_WINNER:?measured SDK arm}"
export BW20_LOCAL_MIB=32768 BW20_REMOTE_MIB=32768 BW20_HOST_MIB=49152
export BW20_GPU_MIB=18000 BW20_RESERVE_MIB=3072
# 预算按实测空闲修订。必须使用本轮 CUDA 库与原生 vLLM 扩展。
(cd "$ONLOAD" && HISPARSE_REQUIRE_PINNED_TEST=1 python3 -B -m unittest discover -s onload_tests -p test_tail_pinned_bw23.py -v)
bw23_profile "$PD" candidate
measure smoke "$RUN/new-smoke"
measure tune "$RUN/new-tune"
```

先验证首行/封满行跨槽字节、交错请求、反序源、非默认 stream、固页不足回退、尾行重读和 64/128 步后新页可见性。覆盖半成功、回执丢失、CoW、异步失败隔离、撤销、授权过期、迟到完成。检查按组恢复后每个 op_id 对应唯一对象，公开前缀只有整页可见。C++ 分组能力缺失或未进入 pinned 分支要查明原因，不能降级后报告已验证。`tune` 保留 auto/packed/uva、混合并行开关与 commit_and_bind 对照，另用 `BW20_EXPORT=compact` 跑 focus 单臂。设备不支持时保留拒绝证据。

### 分解优化贡献

使用同一版本同一轨迹，首轮先跑下面各组，再按瓶颈重做入选的 ABBA/BAAB。`base` 关闭新增项，`tail` 启用 slab、批量边界和私有配置复用，`seal` 加异步组提交，`write` 再启用直写 pinned，`local` 仅开缺行压缩、路由复用和延迟收票，`candidate` 合并所有候选。用 `BW23_DISABLE` 对保留组合反向消融。SDK 验出不可用的项必须在整个 Runtime 阶段显式禁用。

```bash
pair23 boundary base tail   "$RUN/open"
pair23 boundary tail seal   "$RUN/close"
pair23 boundary seal write  "$RUN/scatter"
pair23 focus base local     "$RUN/resident"
pair23 focus base candidate "$RUN/combined"
pair23 pressure base candidate "$RUN/miss"
pair23 knee base candidate  "$RUN/scale"
pair23 mixed base candidate "$RUN/mix"
pair23 mixed128 base candidate "$RUN/mix-long"
```

* `boundary` 用 B4/64/256、pinned/本地/远端/混合，后续步骤读回新增 KV。`focus` 用 B16/64/256 的 fixed 和 reuse90，固定 top-k 在首步后相当于几乎纯写对照。`pressure` 用 reuse50、scatter。`knee` 测 B32/64/96/128/192/256，补齐拐点。关注 B256 开页 1/65、封页 64/128、紧随开页 2/66 和 122 个普通步。不要用两个封页样本报稳定边界 p99。多轮汇总所有边界原值、最大值和样本量，条件允许再增独立轮次。
* 测 `BW23_DEPTH=32/64/256`、`BW23_GROUP=1/8/32/64`、`BW23_WRITERS=1/2/4`、`BW23_SLAB=0/64/256`。做单因素筛选，随后组合。单独比较 `BW23_IDENTITY=1` 与 `BW23_RECEIPT=1`，后者是私有数据回执，两者互斥，旧对象和持久化对象的语义不得更改。按每组实际进入 SDK 的页数、owner set 调用数、commit/bind、intent、receipt、hash、故障重试、窗口反压和排空归因。逐键提交占比高时优先比较并行组数与授权互斥，再验证按键独立回执的协议原型。按页数和真实字节限制积压。
* `BW23_SLOTS=1/3`、`BW23_DEFER=0/1/2`、`BW23_PUBLISH=0/1`、`BW20_STRIPE=0/32` 与相同总 CPU 预算。用 `BW23_READERS=0` 诊断现有 H2D 交错与新增并行发 READ 的差别。分流复用要以 `native_route_batches`、`native_miss_pairs` 与 `local_deferred_batches` 确实命中为准。热点若在地址数组生成，优先用按请求预分区和固定 scratch 控制组装开销。若在 D2H，按流做 CUDA 事件与 CPU 时间线，检查 stream 同步和真实 PCIe 吞吐。
### 用真实写路径隔离封页压力

在新目录执行。每条命令加载同一冻结配置，比较对齐和错峰，按 ABBA 反向复测。`bw23_seals.py` 直接调用 SourceLayer.mirror 和 DS Store，独立于 top-k 与网络 READ。每臂每请求 128 行、有两页提交，错峰预填 0–63 行，末端保留同等数量的私有行。预填在计时外，逐页核对全部字节、valid、回执和回收。读取校验在 drain 之后。CPU 与 CUDA 分开，另比 base 与候选。诊断结果不能代替 Runtime 计分。

```bash
(
    bw23_profile "$PD" candidate
    for m in local remote; do
        for b in 64 256; do
            for device in cpu cuda; do
                for s in aligned stagger; do
                    flag=()
                    if [[ $s == stagger ]]; then flag=(--stagger); fi
                    python3 -B "$PD/bw23_seals.py" "$m" --config "$CFG5" --device "$device" \
                        --batch "$b" --steps 128 "${flag[@]}" --out "$RAW/write-$m-$b-$device-$s.json"
                done
            done
        done
    done
)
```

### 同一份真实 miss 的两次回放

```bash
rt23() {
    local act=$1 group=$2 dst=$3
    shift 3
    python3 -B "$PD/bw20_runtime.py" "$act" "$group" --out "$dst" --config "$CFG5" \
      --local-mib "$BW20_LOCAL_MIB" --remote-mib "$BW20_REMOTE_MIB" --gpu-mib "$BW20_GPU_MIB" \
      --host-mib "$BW20_HOST_MIB" --reserve-mib "$BW20_RESERVE_MIB" --high 256 --width 656 \
      --sample 0 --export "$BW20_EXPORT" "$@"
}
(
    bw23_profile "$PD" snapshot
    rt23 plan batch "$RAW/trace-run"
    BW23_RECORD_PAIRS="$RAW/pairs.npz" rt23 one batch "$RAW/trace-run" --only 19
    python3 -B "$PD/bw23_trace.py" "$RAW/pairs.npz" --config "$CFG5" --out "$RAW/replay.json"
)
for flag in 0 1 2; do
    dir="$RAW/cause-$flag"
    HISPARSE_BW23_PROFILE=1 HISPARSE_BW23_DIAGNOSTIC=$flag rt23 run focus "$dir"
    python3 -B "$PD/bw23_review.py" "$dir" --out "$dir-review"
done
```

第 19 号按零起点是 B256 纯远端，执行前确认 plan。只在无 DRAM 缓存、不可变历史、单层、无异步读者时录制，保留顺序和分窗，现场私有 npz 不交付。重建随机命名空间和授权后核对 128 步全部字节、目标位置、有效字节和实际完成。给出相同 trace 下 SDK 读时钟与完整流程差别，注意两次使用新物理地址且没有复现 H2D 竞争。另录 B64，改用 15 号和新路径。采集和复放只作诊断。

`DIAGNOSTIC=0` 正常，1 在 mirror 前单独等 e2，2 关闭 mirror。后两种只允许 focus/pressure 这类不访问新增行的诊断组。比较 `pre_mirror_wait_ns`、write、finish 和 wall。一起看 pinned、本地和远端的变化，防止将等待搬家计为收益。详细 profile 和 perf 分开，读取 `info.post_drain` 时注意是累计快照。最后按系统采样文档中的 `observe23` 方法在真实 D PID 上补跑十类采样，观察窗口应覆盖目标阶段。
## 阶段三　最优版本固定后执行正式测量

先从干净版本重放保留补丁，重新构建并做 correctness smoke。冻结 SDK 和 Runtime 的提交、补丁、设备/轮询核、内存页型、库摘要、环境和开关。**最终目录必须全新，调优目录不作为正式数据。** 将获胜设置显式 export，包括 `BW20_ARM/BW20_EXPORT/BW20_CHUNK/BW20_STAGES/BW20_STRIPE/BW20_SEAL/BW20_TAIL_BATCH` 和 `HISPARSE_CPU_PLANS/HISPARSE_PACK_SLOTS/HISPARSE_DS_MAP_STRIDE_BYTES`。仅在确有必要时调整驱动脚本内的固定预算，并记录。不要将最佳观察值按形状挑选拼接为一套版本。

```bash
bw23_profile "$PD" "${BEST_RUNTIME:?select a frozen profile}"
export FINAL="$RUN/final"
measure final "$FINAL"
python3 -B "$PD/bw22_final.py" "$FINAL" --inventory --local-mib "$BW20_LOCAL_MIB" --export "$BW20_EXPORT"
cat "$FINAL/coverage.json"
python3 -B "$PD/bw23_attribution.py" "$FINAL" --local-mib "$BW20_LOCAL_MIB" --export "$BW20_EXPORT"
```

- `final` 应有 252 次实跑，每次 128 步。输出 `coverage.json`、`final.csv`、`paired.csv` 以及分组 CSV/HTML。`verified=true`、252 条记录、118 项配对、无 pending 和 missing 才说明脚本验收通过。`--inventory` 仅列缺项。中断后先核对 `.private/.unchecked`，确认可回收再重启缺失组。若已改变版本、顺序或配置，创建新组或重测整套。保存失败和跳过原因。
- `batch` 16K、K1024，B1/4/16/64/256。`long` 同 K、128K、B1/4/16/64。两组都做四驻留正反序。`holdout` 使用独立 3037 种子。`context` 在 B4/64 测 16K/128K 与 K512/1024/4096。`fixedhot` 在 B64、128K 固定 4096 个热槽再改变 K。`working` 固定 B16、K1024，16K/64K/128K/256K 分别占每请求单层 10.25/41/82/164 MiB。按真实字节计容量。
- `locality` 覆盖离散、顺序、固定、50%/95% 输入复用、热点、读新行和热槽 1024/4096/8192。`cache` 设置远端各请求前 0/16/64 页常驻本机。分别给出 HBM 实际命中率、本机缓存命中率、局部填充成本。预装前缀不代表在线自动替换缓存。`observer` 对照全校验与每步轮转抽 32 行，比较验证间隙、排空和写回长尾。抽样不能代替全校验验收。
- `mixed/mixed128` 在 B256、16K/128K、K1024 下按等长请求嵌套选择 0/25/50/75/100% 的历史归 A 池，B 池持有其余历史。正反序画吞吐、p50/p99、CPU、实际远端字节和实际本地 miss 比例。历史归属比例不等同热槽或行缓存命中率。
- 另做物理容量边界。B256×128K 的全 HBM 单层仅历史约 20.5 GiB。以 `campaign plan long256 "$RUN/long256"` 的 floor、实测空闲和 workspace 为准，足够时据实调整预算并运行 `measure long256 "$RUN/long256"`。不足时记录容量上限，通过 `one --only` 继续能容纳的路径。不得降低窗口余量或以 DS 替代全 HBM。此组在 252 例之外。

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

`attribution.csv` 按阶段输出右减左的逐步配对结果。主机四段之和必须重建 wall。按全程行给出含 drain 变化，另加 retire 计算回收后差距。保留 lookup、acquire、GPU event、CPU 等嵌套时间，不相加。交付三组图的数据，至少包含四驻留随 batch 的时延和吞吐、B256 本地份额随上下文的时延和吞吐、相同有效字节的父数与实际 READ 时间。请主动指出三项预期被证伪的区间和原因。
