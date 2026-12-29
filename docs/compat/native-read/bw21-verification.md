# BW21　版本和开发机验证

[实现和数据](bw21-software.md) · [现场任务](bw21-field.md)

| 仓库 | 分支 | 提交与使用范围 |
|---|---|---|
| onload_tests | `codex/bw21-cpu-replay` | 包含本文的提交，现场任务头固定 SHA。共享 CPU/CUDA 描述符、配对测试 |
| yuanrong-datasystem | `codex/bw21-cpu-b089` | `3f68294873c4970b0b3d5972b51991633cf73208`，本地与现场 |
| yuanrong-datasystem | `codex/bw21-cpu-mainline` | `92cc3bbf9d51dc95bb79734d809c35595d864362`，仅开发机 |
| vllm | `codex/bw20-batch-vllm` | `f936d37dd4d069dd480934ce00a31710eb15d0f2`，沿用真实 HiSparseRuntime |

## 本地可复现命令

Linux，C++17、Python 开发头、numpy、pybind11，使用无生产 DS 环境变量的独立 shell。设置 ONLOAD、B089、MAIN 为上述源码目录。CPU 编译和回放依次执行。选择所在 cpuset 内的空闲核。SDK_INCLUDE 指向含 `ub/umdk/urma/urma_types.h` 的头文件树。SHM 回放不需要 UMDK、CUDA、独立 DS 服务或下载权重。

```bash
set -euo pipefail
export PD="$ONLOAD/docs/compat/pd-snapshot"
cd "$PD"
export PYTHONPATH="$ONLOAD:$PD" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
export PYTHONDONTWRITEBYTECODE=1
CORE=2
INC=$(python3 -c 'import pybind11; print(pybind11.get_include())')
OUT=$(mktemp -d)
python3 -B -m unittest test_bw21_plans test_bw21_shm test_bw21_compare
bash bw21_cpu.sh "$B089" "$MAIN" "$INC" "$CORE" "$OUT/cpu"
python3 bw21_shm.py summarize "$OUT/cpu" --output "$OUT/check.csv"
cmp "$OUT/cpu/shm.csv" "$OUT/check.csv"
```

也可用含 `pybind11/pybind11.h` 的 torch/include 作为 INC。`bw21_cpu.sh` 产出每臂原始 JSON、`shm.csv`、`stride.csv`、`pool.log`、`routes.csv`。首次回放与之后两轮的逐臂摘要全部保留。跨机器重编后绑定的哈希可能变化，同一轮同一分支四臂必须一致。检验覆盖输入摘要、步数、ABBA 顺序、字节数、注册与回收、保护区、重复槽和回退分支。`verify_ns` 不计入访问耗时，明细中 `acquire_ns` 已含索引、SHM 查找及源到接收窗口的复制。

以下两项需要 Git 中包含父提交。浅克隆先用 HTTPS 源 fetch 对应父提交。普通键对照不定义 `BW20_LINEAR_BYTES`，其余两组分别为连续 656 B、584 B 双段。编译输入仅在父提交和当前版本间切换相关头文件，二者使用同一回放程序。原有 BW19/BW20 输出格式保持不变。

```bash
OLD=da786555d8f03b4201005b580ad35873c945cffb
OLD_MAIN=f5f185f5cead3ec2ac85a5260f8eadf934758403
bash bw21_index.sh "$B089" "$OLD" "$CORE" "$OUT/index"
bash bw21_wr_bench.sh "$B089" "$OLD" "$SDK_INCLUDE" "$CORE" "$OUT/wr-b" >"$OUT/wr-b.csv"
bash bw21_wr_bench.sh "$MAIN" "$OLD_MAIN" "$SDK_INCLUDE" "$CORE" "$OUT/wr-m" >"$OUT/wr-m.csv"
```

## 本轮检查范围

| 项目 | B089 | 主线 | 边界 |
|---|---:|---:|---|
| NativeRows / NativeRowIndex | 40 × 7 | 40 × 7 | 7 组配置重复同一套用例 |
| NativeReadPlan | 113 | 107 | 变长模板、动态字段、乱序、故障和回收 |
| Python SDK | 199 | 198 | scope、extent、读写和失效 |
| 原生读取与打包单测 | 44 通过，3 跳过 | 44 通过，3 跳过 | 无 CUDA |
| pd-snapshot | 417 | 417 | 含 CPU 探针和离线验收反例 |
| Runtime CPU 接线 | 远端 426，混合 316 | 远端 426，混合 316 | 计数为 CPU 夹具上的远端行，五种放置均无遗留引用 |

两树 `object_client_impl` 与 `urma_manager` 做 ARM64 生产配置语法检查。模块上下文校验分别为 19/16。上述检查不等于现场编译链接。`bw20_wiring_cpu.py` 调用现有 vLLM Python 实现、CPU torch、真实 SDK 行计划和模拟传输，设备扩展未加载。未跑原生 GPU kernel、真实 URMA、生产 Worker 或模型服务。原有环境和子集命令见 [BW20 验证记录](bw20-verification.md)。

## 可选的 Linux perf 复核

在上述 CPU 回放后运行。程序由 `perf stat -t` 监视本进程主线程，等待计数使能确认后进入循环，停止后复核结果。缺失事件、调度运行比例不足 95% 或计数不可用时保留错误并单独诊断。不要把不支持的计数填成零。

```bash
HISPARSE_CPU_PLANS=1 HISPARSE_OPS_LIBRARY="$OUT/cpu/libplan.so" \
  taskset -c "$CORE" python3 bw21_perf.py --out "$OUT/perf.csv"
```
