# BW26 电组网任务　验证 Runtime 长尾、读取与真实容量

请接续本站 BW25，先执行[共用步骤](bw26-field.md)，SITE=electric。本站负责有 GPU 的 A、远端 B 与 D 进程。先复核真实 SDK 小样，再做实际 HiSparseRuntime 128 步测试，允许在本站连续定位、修改和复验。光站独立做 SDK 上限。预留足够的时间给真实容量实验和最后一次冻结曲线。上一轮受限内存下远端 B256 单例仅准入和回收就约 199 秒，不把所有候选都跑成 B256 矩阵。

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
assert all(hasattr(lib,k) for k in ("hisparse_copy_registered","hisparse_direct_window","hisparse_mapped_pairs","hisparse_write_pinned","hisparse_pack_misses"))
print(torch.cuda.get_device_name(),vllm._C.__file__,inspect.getfile(HiSparseRuntime),yr.datasystem.hisparse.__file__)
PY
(cd "$ONLOAD" && HISPARSE_TEST_REQUIRE_MAPPED=1 python3 -B -m unittest onload_tests.test_native_reads)
(cd "$ONLOAD" && HISPARSE_REQUIRE_PINNED_TEST=1 python3 -B -m unittest discover -s onload_tests -p test_tail_pinned_bw23.py)
export BW20_ARM=t1 BW20_LOCAL_MIB=32768 BW20_REMOTE_MIB=32768 BW20_HOST_MIB=49152
export BW20_GPU_MIB=18000 BW20_RESERVE_MIB=3072 BW20_STRIPE=32 BW20_MEMORY_MIB=65536
export BW23_CHUNK=4096 BW23_WIDTH=4 BW23_STAGES=4 BW25_PIPE_DEPTH=4 BW25_RETIRE=3
export BW25_WRITER_CPUS BW25_WRITERS=2 BW25_WRITE_CHUNK=1
source "$PD/bw25-env.sh"
export HISPARSE_BW26_VLLM_PINNED=1
bw25_profile "$PD" stream
python3 -B "$PD/bw20_linear.py" run --config "$CFG5" --batch 64 --context 16384 --chunk 1024 \
  --windows 128 --seed 2027 --memory-mib "$BW20_MEMORY_MIB" --out "$RUN/sdk-sanity"
app=(--config "$CFG5" --local-mib "$BW20_LOCAL_MIB" --remote-mib "$BW20_REMOTE_MIB"
     --host-mib "$BW20_HOST_MIB" --gpu-mib "$BW20_GPU_MIB" --reserve-mib "$BW20_RESERVE_MIB"
     --export packed --sample 0)
python3 -B "$PD/bw20_runtime.py" run smoke --out "$RUN/smoke" "${app[@]}" --seed 2027
```

确认调用实际导入的 HiSparseRuntime、SourceLayer、DS SDK、CUDA 字节校验、单步真实 miss 和写回。先测跨槽、非默认流、CoW、半成功重试、丢回执、撤销与异常排空、额度不足的回退。确保排空后每页唯一、窗口与授权清空，错误时阻断可见性并保留日志。完整页确认后才安装，私有尾页可在同请求读到，公共前缀只在发布后可见。故障实验在一次性命名空间完成并检查恢复，故障结果不计性能分。


## 2　按实际缺行数分组，再决定优化方向

先复测 `batch 3`、`batch 7` 的远端小批，核对首步、后续和 64/128 边界。选 `pressure 5` 的 B64 scatter 对照原生读者，`focus 15` 的 B64 reuse90 观察小窗口切换。按[缺行采集](bw26-shape.md)在子 shell 跑两次 capture26 和相连的 SDK 重放。保留 actual-focus-15 和 actual-pressure-5。两次都要有实际 Runtime 调用记录，不能用光站生成轨迹补数。不要将采集过程的计时用于晋升决策。

```bash
trial26() { bash "$PD/bw25-runtime.sh" "$@"; }
trial26 plan "$RUN/check" pressure 5 stream r1
trial26 run "$RUN/stream" pressure 5 stream r1
trial26 run "$RUN/drain" boundary 5 drain r1
trial26 run "$RUN/receipt" boundary 5 receipt r1
```

上面三对是初筛示例。若实际瓶颈不在此处，可按下表更换。以一次完整 ABBA 估算时间，明显负收益可提前停止扩大矩阵。缺陷和错误另在隔离目录修复。所有变体用同一个 BW26 构建，`bw23` 表示历史配置。新增开关单项通过后才做组合，不允许通过更改基线形状制造收益。

| 现象和观测量 | 最小可区分的实验 |
|---|---|
| 小批首步失败、映射路径耗时长 | 查单父对象区间数、是否 client_ranges、授权、目的偏移、注册分段与 CUDA 错误。只在隔离小样用 `DS_NATIVE_READ_CLIENT_RANGES=0` 复现旧限制。另以 `map` 试 8 MiB 步长，再固定步长切换 `BW26_DIRECT=0/1`，区分少注册与少装配。核对实走 direct/fallback 批数及锁页峰值 |
| B64 scatter 或 reuse90 读慢 | `stream` 对照 `read` 的历史 D4。一次只改 `BW26_LEAD=0/2` 或 `BW26_THRESHOLD=2/4`。按直接、Python、原生三组统计窗口、等待、提前补位和持有峰值。若仅首步有原生任务，单列其收益。读执行完毕后到 CUDA 释放前仍计入占用 |
| 本地 DS 明显落后 pinned | 对齐 focus 13/14 的行数、HBM miss、热槽、拓扑与注册。`local` 仍须证实原池直读，查租约查询、描述符、CPU 拷贝字节、H2D、封页和最终排空，分别比较。没有远端流量时不能用 URMA 解释差值 |
| 第 64、128 步和退出时延长 | `boundary 5/7` 对照 `drain`、`receipt` 和 `write`。依次看已完成组、队首等待、intent/data/receipt 的键与提交次数、积压和最老组年龄。写线程从 2 起，只有数据或元数据阶段成为主因才单独试 `BW26_PHASE=data/metadata`、4 个写核、分片 1/4 或 `BW23_GROUP=8/16/32`。组大小等公共参数同改两腿。恢复必须通过重复提交、丢回执、取消和不完整组 |
| 生命周期慢 | 单测 `purge` 的回收批量，基线 1 对照 `BW25_PURGE=32`。记录实际 RPC、授权高水位、最后一次释放与 B 的回收，不将回收收益计为热读加速 |

`fusion` 包含 stream 和可单独关闭的 `BW26_RECEIPT`、`BW26_DRAIN`、`BW26_DIRECT`，步长由 `BW26_STRIDE` 决定。它不默认开启多写线程。若要比较其他组合，保留新参数与实际生效计数，同时扩展验收器及其负例。不要把多个单项的收益相加。

## 3　收敛后只跑一次完整矩阵

用已筛选组合和形状替换示例，记录所有环境覆盖。检查每次命令返回值及每腿实际路径。若无收益，保留完整负结果并用 bw23 跑最终矩阵。

```bash
G=pressure I=5 VAR=stream
printf '{"group":"%s","index":%s,"variant":"%s"}\n' "$G" "$I" "$VAR" >"$RUN/pair.json"
for r in r1 r2 r3 hold; do trial26 run "$RUN/pair" "$G" "$I" "$VAR" "$r"; done
python3 -B "$PD/bw25_accept.py" final "$RUN/pair" "$G" "$I" "$VAR" >"$RUN/pair-result.json"
```

按[共同规则](bw26-field.md)固定 RT_PROFILE 和额外变量。如有赢家，运行 `trial26 run "$RUN/pair" "$G" "$I" "$VAR" extra`。脚本以 seed 4109 重放冻结的四腿。该组独立汇报，不放进 r1..hold。以下在第 1 节终端使用不含 seed 的 app。

```bash
bw25_profile "$PD" "${RT_PROFILE:?set frozen profile}"
for g in smoke batch mixed pressure boundary; do
    python3 -B "$PD/bw20_runtime.py" run "$g" --out "$RUN/final/$g" "${app[@]}" --seed 3037
done
python3 -B "$PD/bw25_accept.py" matrix "$RUN/final" smoke batch mixed pressure boundary >"$RUN/matrix.json"
```

按 54 例输出 B1/4/16/64/256 的 HBM、pinned、本地 DS、远端 DS 以及 B256 本地请求 0/25/50/75/100% 曲线。横轴要标实际本地字节占比。分开报告 reuse90、reuse50、scatter 和 seal，画含排空步均、活跃步 p50/p99、末步加 drain、有效行率、单层请求步吞吐、主机核时、总生命周期。拆出准入和回收。用同轨迹的相邻驻留差值验证预期，逐项列出请求组装、数据传输、重叠、验证和写侧差异。不要以两条 p99 相减归因。余时只补能改变结论的 context、fixedhot、cache 或不同 K 点。缺测和受容量约束的点要留下原因。

## 4　诊断、硬容量与收尾

按[系统诊断](bw26-topdown.md)先采 `boundary` 的 RT_ID=10、case 2511。确认 plan 再用相同参数分别对 RT_ID=9 本地、8 pinned 运行同一函数，按各自时长拆分探针。使用含 seed 2027 的诊断 app，保留相同设置、PMUS 和核表。例子如下，避免 CPU 采样和其他探针互相挤占。按轨迹调整本地和 pinned 各自的 LAG 与 SPAN。首轮太短可拆目录单项采集。

```bash
RT_ID=9
diag_rt26 2512 "$RUN/loc" threads,stat,cache --seconds .15 >"$RAW/loc.private" || test -s "$RUN/loc/compact.json"
diag_rt26 2512 "$RUN/loc-tail" cpu --offset "$LAG_LOCAL" --seconds "$SPAN_LOCAL" --crop-tail >"$RAW/loc-tail.private" || test -s "$RUN/loc-tail/compact.json"
RT_ID=8
diag_rt26 2513 "$RUN/pin" threads,stat,cache --seconds .15 >"$RAW/pin.private" || test -s "$RUN/pin/compact.json"
diag_rt26 2513 "$RUN/pin-tail" cpu --offset "$LAG_PIN" --seconds "$SPAN_PIN" --crop-tail >"$RAW/pin-tail.private" || test -s "$RUN/pin-tail/compact.json"
```

采样完成后按[真实内存限制](bw26-capacity.md)执行 16 GiB 硬约束。先完成对照所需的最少分波，再决定是否加点。必须验证内存计费、锁页、峰值、OOM 和 A/D 实际同组，不用配置预算模拟。用相同到达队列统计完成时间、排队、吞吐和峰值。容量实验另开环境，禁止把普通组中的 A 直接迁入控制组。

```bash
python3 -B "$PD/bw26_closeout.py" electric "$RUN" --case 2511 \
  --diag "$RUN/rt1" "$RUN/rt2" "$RUN/rt3" "$RUN/rt4" "$RUN/rt-tail" \
  --local "$RUN/loc" "$RUN/loc-tail" --pinned "$RUN/pin" "$RUN/pin-tail" >"$RUN/closeout.json"
```

按实际增加的采样目录追加参数。收尾从原始记录重算，失败时按 missing 逐项排查，只重跑缺测或确有错误的项。短阶段无足够采样可保留 gap，注明工具分辨率，禁止把采样窗口扩大到无关负载。最终按共用规则保留站内报告、曲线数据和补丁。
