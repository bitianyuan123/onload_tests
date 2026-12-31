# BW25 电组网任务　验证 Runtime 长尾、读取与真实容量

请接续本站 BW23，先执行[共用步骤](bw25-field.md)，SITE=electric。本站负责有 GPU 的 A、远端 B 与 D 进程。先复核真实 SDK 小样，再做实际 HiSparseRuntime 128 步测试，允许在本站连续定位、修改和复验。光站独立做 SDK 上限。预留足够的时间给真实容量实验和最后一次冻结曲线。上一轮远端 B256 单例仅准入和回收就约 85 秒，不把所有候选都跑成 B256 矩阵。

## 1　验证构建与路径

在 GPU 机安装本版 vLLM，复用匹配 ABI 的真实 _C 和 CUDA 产物。按 bw20-verification.md 的设备命令检查。各端初始化及授权通过后，在 D 计分终端执行下列命令。按本站可用容量调整初始预算。A/B 必须实际分配足够的池。

```bash
export PYTHONPATH="$VLLM:$PYTHONPATH"
bash "$ONLOAD/onload_tests/compile_cuda.sh" shared "$RAW/cuda"
export HISPARSE_OPS_LIBRARY="$RAW/cuda/libhisparse_copy.so"
export HISPARSE_CPU_PLANS=1 HISPARSE_PACK_SLOTS=1 HISPARSE_DS_MAP_STRIDE_BYTES=65536
python3 -B - <<'PY'
import inspect, torch, vllm._C, yr.datasystem.hisparse
from vllm.v1.hisparse.runtime import HiSparseRuntime
from hisparse_onload import cpu_plan
lib = cpu_plan.library()
assert torch.cuda.is_available() and lib is not None
assert all(hasattr(lib,k) for k in ("hisparse_copy_registered","hisparse_mapped_pairs","hisparse_write_pinned","hisparse_pack_misses"))
print(torch.cuda.get_device_name(),vllm._C.__file__,inspect.getfile(HiSparseRuntime),yr.datasystem.hisparse.__file__)
PY
(cd "$ONLOAD" && HISPARSE_TEST_REQUIRE_MAPPED=1 python3 -B -m unittest onload_tests.test_native_reads)
(cd "$ONLOAD" && HISPARSE_REQUIRE_PINNED_TEST=1 python3 -B -m unittest discover -s onload_tests -p test_tail_pinned_bw23.py)
export BW20_ARM=t1 BW20_LOCAL_MIB=32768 BW20_REMOTE_MIB=32768 BW20_HOST_MIB=49152
export BW20_GPU_MIB=18000 BW20_RESERVE_MIB=3072 BW20_STRIPE=32 BW20_MEMORY_MIB=65536
export BW23_CHUNK=4096 BW23_WIDTH=4 BW23_STAGES=4 BW25_PIPE_DEPTH=8 BW25_RETIRE=3
export BW25_WRITER_CPUS BW25_WRITERS=4 BW25_WRITE_CHUNK=1
source "$PD/bw25-env.sh"
bw25_profile "$PD" combined
python3 -B "$PD/bw20_linear.py" run --config "$CFG5" --batch 64 --context 16384 --chunk 1024 \
  --windows 128 --seed 2027 --memory-mib "$BW20_MEMORY_MIB" --out "$RUN/sdk-sanity"
app=(--config "$CFG5" --local-mib "$BW20_LOCAL_MIB" --remote-mib "$BW20_REMOTE_MIB"
     --host-mib "$BW20_HOST_MIB" --gpu-mib "$BW20_GPU_MIB" --reserve-mib "$BW20_RESERVE_MIB"
     --export packed --sample 0)
python3 -B "$PD/bw20_runtime.py" run smoke --out "$RUN/smoke" "${app[@]}" --seed 2027
```

确认调用实际导入的 HiSparseRuntime、SourceLayer、DS SDK、CUDA 字节校验、单步真实 miss 和写回。先测跨槽、非默认流、CoW、半成功重试、丢回执、撤销与异常排空、额度不足的回退。确保排空后每页唯一、窗口与授权清空，错误时阻断可见性并保留日志。完整页确认后才安装，私有尾页可在同请求读到，公共前缀只在发布后可见。故障实验在一次性命名空间完成并检查恢复，故障结果不计性能分。

## 2　训练与正式配对

```bash
trial25() { bash "$PD/bw25-runtime.sh" "$@"; }
trial25 plan "$RUN/check" focus 14 local r1
trial25 run "$RUN/descriptor" focus 14 local r1
trial25 run "$RUN/seal" boundary 5 write r1
trial25 run "$RUN/read" focus 15 read r1
```

各组从 0 编号，执行前用 plan 确认。A 固定为本次构建上的 BW23 参数。B 选择 local、write、read、combined。先小样再扩大。

|问题|首选对照与如何调整|必须看到的证据|
|---|---|---|
|本地 DS 与 pinned 相差多少|focus 14 本地 B64，对照同形状 pinned 13。必要时 focus 22 本地 B256。分解 gather、路由、CPU 描述符、GPU、镜像和 close|local_direct_rows 与 shm_rows 相等。检查事件/SLOT 复用，测首次映射与注册。记录 0、63、64、127 步和 drain|
|封页是否把成本挪出计分|boundary 5 本地 B64、7 混合，再按需 9 本地 B256。BW25_WRITERS 先 2/4，写端小键高 CPU 时试 BW25_WRITE_CHUNK=4；带宽未变且 CPU 上升则减少线程|seal_native_peak 大于 1、确认页数、提交阻塞、排队、排空各段、每个 KVClient 实际核。逐键失败可恢复。对照最后一步加排空、含回收生命周期|
|原生流水有无跨窗|focus 15 远端 B64，pressure 5 远端 B64 scatter。必要时 focus 23 远端 B256、mixed 2 半本地。宽度先 4，流水深度 4/8，必要时改 chunk 2048，读线程 2/4，CPU 列表必须同步调整|实际并发窗口、原线程回收、ready-first 次数、压缩块前后变化、物理索引命中、无 READ RPC、精确字节。小批走自适应直读仍要单列未触发的异步路径|
|总成本是否下降|对驻留与封页有明确收益才选 combined。按 BW25_READ 配置 READ。若某组合退化，保留单因素候选|主指标与墙钟、排空、验证间隙 CPU、准入、回收分别报告。队列调度或 UMMU 假设应有反证|

按共用规则灵活迭代。诊断可分别开 BW23_SOURCE_STAGES=1、HISPARSE_BW23_PROFILE=1、DS_NATIVE_SEAL_PROFILE=1 或 DS_NATIVE_READ_LANE_STATS=1。仅 focus/pressure 的历史诊断可用 HISPARSE_BW23_DIAGNOSTIC=1 或 2 复核栅栏、禁用镜像的影响，不得用于正式结果。正式判定默认使用远端 B64 的 combined。若远端首次后大部分只需单窗，用 pressure 5。也可选已证明更有价值的单因素，按组、编号、变体同步修改。正式配对前冻结四轮全部参数。

```bash
G=focus I=15 VAR=combined
printf '{"group":"%s","index":%s,"variant":"%s"}\n' "$G" "$I" "$VAR" >"$RUN/pair.json"
for r in r1 r2 r3 hold; do trial25 run "$RUN/pair" "$G" "$I" "$VAR" "$r"; done
python3 -B "$PD/bw25_accept.py" final "$RUN/pair" "$G" "$I" "$VAR" >"$RUN/pair-result.json"
```

## 3　一次性输出曲线和系统分析

检查 retain、inactive 和各腿原始数据，获胜方案还需检查相邻点。若无因果依据或留出未过，RT_PROFILE=bw23，保留负结果。按[系统分析](bw25-topdown.md)电站段测 2511，RT_ID 可选 boundary 10 远端 B256。另用新编号分析本地和 pinned 差异。短窗口不足则分多次对同一参数补测，避免长期全量插桩。测完回到无插桩终端。

```bash
bw25_profile "$PD" "${RT_PROFILE:?choose retained arm or bw23}"
for g in smoke batch mixed pressure boundary; do
    python3 -B "$PD/bw20_runtime.py" run "$g" --out "$RUN/final/$g" "${app[@]}" --seed 3037
done
python3 -B "$PD/bw25_accept.py" matrix "$RUN/final" smoke batch mixed pressure boundary >"$RUN/matrix.json"
```

共 54 例，128 步全行核验。输出 B1/4/16/64/256 四驻留与 B256 本地比例 0/25/50/75/100% 的时延、p99、有效行率、含排空步吞吐、CPU、封页原值、排空及生命周期曲线。对 reuse90、reuse50、scatter、seal 分开解释。用本地减 pinned、远端减本地的**同形状总时间**拆解，单独报告 GPU 与 CPU 重叠。先做固定集，额外从 context、fixedhot、cache、observer 选能推翻当前解释的点，不能把未覆盖矩阵写成已完成。

## 4　真实内存上限，必做

保持冻结策略。256 个请求同时到达，128K 历史共 20.5 GiB，A 硬上限 16 GiB。pinned 分两批，本地 DS 分四批，远端与 25% 本地混合各一批。每个请求使用同一编号、相同历史、相同 top-k。先确认 cgroup v2 memory 控制器和 swap 限制可用。设置 CG_PARENT 为有权限创建新子组的实际目录，不移动已分配池的旧 Worker。使用不含旧共享池的新实例。关闭显式 HugeTLB 和 swap，拒绝组外预分配。启动 A 时显式传入 --enable_urma=true --urma_register_whole_arena=true --enable_huge_tlb=false --shared_memory_size_mb=7168 --native_read_pool_mb=7168。B 保持独立的 32768 MiB 池。

```bash
export CG="${CG_PARENT:?}/bw25-ds-$$" CGP="$CG_PARENT/bw25-pinned-$$"
limit25() { bash "$PD/bw25-limit.sh" "$@"; }
limit25 create "$CG" 16384
limit25 create "$CGP" 16384
cap="$PD/bw25_capacity.py"
printf '%s\n' '{"limit_mib":16384,"local_mib":7168,"remote_mib":32768,"pinned_batch":128,"local_batch":64,"seed":3037}' >"$RUN/capacity-config.json"
python3 -B "$cap" plan --out "$RUN/capacity"
limit25 exec "$CGP" 16384 python3 -B "$cap" run --mode pinned --cgroup "$CGP" --out "$RUN/capacity"
```

在独立的 A 服务终端恢复本次 CG 路径和 **A 角色**配置，把实测 A 的前台启动命令及上述参数存为数组 A_CMD，运行 `bash "$PD/bw25-limit.sh" exec "$CG" 16384 "${A_CMD[@]}"`。核实 PID_A 是实际的 datasystem_worker，启动后就绪再运行。三种 DS 方式共用同一 A 进程。D 终端的 CFG5 应指向此受限实例。

```bash
for m in local remote mixed; do
    limit25 exec "$CG" 16384 python3 -B "$cap" run --mode "$m" --out "$RUN/capacity" \
      --worker "${PID_A:?}" --cgroup "$CG" --config "$CFG5"
done
python3 -B "$cap" audit --out "$RUN/capacity" >"$RUN/capacity-result.json"
python3 -B "$PD/bw25_closeout.py" electric "$RUN" --case 2511 --diag "$RUN/rt1" "$RUN/rt2" "$RUN/rt3" >"$RUN/closeout.json"
```

追加采样目录需列在 --diag 后。容量不足先查页归属、memlock、池实际分配与 OOM。若 pinned 128 或本地 64 不能容纳，在新组与新目录下调整两个小批上限并同步传参和 capacity-config.json。禁止将仅修改预算参数、OOM 或 HugeTLB 未计入的结果标成有效。报告实测峰值、anon/shmem、压力事件、每波服务时间、排队后的 p50/p99 与完整生命周期。再单列 process_finish 和 process_steps_per_s，把每波子进程启动及退出成本纳入对照，注明同一时刻全部到达和分批执行假设。回答在物理限制下远端大批是否胜过本地小批，允许负结果。按共用规则在站内归档。
