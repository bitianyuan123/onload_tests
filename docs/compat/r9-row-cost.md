# R9 行缓存的 CPU 成本与长尾归因

[缓存设计](r9-row-design.md) · [探针](../../onload_tests/r9_row_cost.py) · [单测](../../onload_tests/test_r9_row_cost.py) · [逐轮数据](r9-row-cost.jsonl) · [现场任务](r9-pull-field.md)

本页的首轮结果使用开发提交 `58de0a3`。后续可选的 [packed 原生解包](r9-row-engine.md)默认关闭，重放本页时先清除 `HISPARSE_ROW_NATIVE_UNPACK`。

## 先分清命中率、冷批和尾部

一次请求在行池命中了 95% 的唯一源行，仍有可能每步都要处理少数冷行，也可能只在 5% 的步上遇到整批冷行。前者承担频繁的固定提交成本，后者更容易出现低中位数与高 p99 共存。验证时必须同时记录每批的冷行数和端到端时延。

本次从 HBM 已经判定的真实缺行开始，测试实际 `PageTransfer.gather_batch` 和 B089 Python SDK。`pull` 使用 [READ 软件队列](../../onload_tests/r9_pull_loopback.py)，`packed` 使用[区间读取样件](../../onload_tests/staged_c4_probe.py)。机器为 x86-64 虚拟机，单核绑核，CPython 3.13.5、NumPy 2.5.5。两端传输与 HBM 消费均在 CPU 上模拟，未使用 URMA 设备、GPU、真实 Worker 或真实请求。该实验可以定位管理开销，不能推出 GPU 加速比或替代 Lab 的原轨迹复验。

| 输入 | 控制方法 |
|---|---|
| 8 页 C4，每页 64 行 | 每批每页选 4 行，32 个源共 18,688 B，无重复消费者。目标每步轮换，行间留哨兵，同时校验 value、scale、空隙和 padding |
| 64 KiB、112 个 584 B 槽 | 首次准入、75% 保护。所有组共用同一份 Release 主存复制库，旧版与新版均启用实际主存复制函数 |
| `hot`、`partial`、`rotate` | 全热、每页 3 热 1 冷、每页连续 4 行轮换。稳态命中率分别为 100%、75%、0% |
| `burst` 与 `spread` | 每 20 步、640 行中只有 32 个冷行。`burst` 在第 20 步集中读取，`spread` 分散到每步 1 或 2 行。两者在 500 步内逐页逐行的访问次数直方图相同 |
| 计时边界 | 单列首次调用，再预热 20 步，计 500 步。每个配置 3 个独立进程。表中报告各进程分位数的中位数，单位 µs。每步同时读单调时钟和线程 CPU 时钟。计划输入构造、输出校验、统计读取、发布与回收在计时外 |
| 对照 | `off` 为原版关闭缓存，`old` 为原版行池，均取 `b0c0149`。`python` 和 `native` 是新版 Python 与原生实现。`planes` 在原生实现上改用 value/scale 分平面槽。按 `row_native_batches` 验证每个计时批次确实使用了原生计划 |

`p99` 取升序第 `ceil(0.99 n)` 个样本。500 步中从该位置到最大值共 6 个样本，检查这些样本对应的实测缺行数。相同轨迹的所有组均逐字节检查、比对摘要，核验逐步命中数、总冷读量、READ 完成、控制面记录和回收。两种 95% 场景每个行池组均命中 15,200/16,000，读取 467,200 B。冷批分别有 25 和 500 个。

## 同一轨迹的计时结果

表中每格为稳态 wall p50 / p99，单位 µs。每组都有独立的线程 CPU 计时，详见逐轮数据。

| 路线 | 访问 | 关闭 | 旧行池 | 新 Python | 原生交错槽 | 原生分平面 |
|---|---|---:|---:|---:|---:|---:|
| pull | hot | 560 / 943 | 489 / 627 | 395 / 674 | 179 / 221 | 175 / 265 |
| pull | partial | 677 / 825 | 801 / 1103 | 690 / 920 | 450 / 579 | 453 / 747 |
| pull | rotate | 563 / 883 | 1087 / 1306 | 905 / 1051 | 662 / 934 | 482 / 588 |
| pull | burst | 553 / 672 | 500 / 1126 | 407 / 976 | 203 / 778 | 186 / 554 |
| pull | spread | 588 / 986 | 666 / 955 | 571 / 1013 | 333 / 461 | 324 / 524 |
| packed | hot | 550 / 650 | 476 / 621 | 384 / 500 | 173 / 259 | 171 / 294 |
| packed | partial | 594 / 713 | 841 / 1369 | 723 / 880 | 479 / 805 | 474 / 774 |
| packed | rotate | 553 / 641 | 980 / 1074 | 793 / 1226 | 539 / 672 | 498 / 756 |
| packed | burst | 553 / 614 | 489 / 1023 | 394 / 868 | 179 / 634 | 176 / 546 |
| packed | spread | 564 / 870 | 624 / 993 | 530 / 707 | 290 / 471 | 288 / 398 |

### 95% 行命中仍可能恶化 p99

原版主动 READ 的 `burst` 从关闭缓存时的 553 / 672 µs 变成 500 / 1,126 µs。三轮共 18 个达到各轮 p99 的尾部样本，全部对应单批 32 行冷读。全热批的中位数为 499 µs，突发冷批为 1,110 µs。旧行池的线程 CPU p99 为 1,125 µs，对应 wall p99 为 1,126 µs，三轮计时区间 GC 次数均为零。该结果支持从**冷批代码路径**查成本，本组没有观察到由长时间停调或循环 GC 主导的证据。

同样的 467,200 B 冷流量，`spread` 每批都要经过冷读，旧版 p50 变成 666 µs。每秒平均命中率无法区分这两个场景。现场应按单层的真实缺行数、跨页数、连续区间数和后台重叠情况做条件分布，记录最慢样本的阶段时间线。此处只定位 R9 仿真，不足以直接解释 Lab 先前 161 个分块的每个离群值。

### CPU 时间花在何处

1. **键和目录。** 旧 [RowDirectory](../../hisparse_onload/row_directory.py) 使用嵌套值对象作为字典及 LRU 键。独立 50 批全热 cProfile 中，平均每批 `builtins.hash` 调用 1,694 次，包含递归；新 Python 486 次，原生 168 次。`__hash__` 调用分别为 1,694、734、416 次。缓存不可变页键的哈希与行宽减少了重复工作。`row_lookup_queue_ns` 每批均值的进程中位数从 162.1 降到 106.7，再到 87.4 µs。该计时也包含本地授权、目录队列和冷热分割。
2. **计划与重组。** 原版每个全热批在 `layout.compile_spans` 进入 9 次，含逐页输入验证与最终输出重映射。新 [C++ 路径](../../hisparse_onload/native/row_engine.cpp)在 `plan / partition / remap` 中装配偏移、分割冷热和组装目标字节段。新 Python 与原生全热组的 `row_plan_ns` 分别为 141.2 和 56.0 µs，`row_remap_ns` 为 51.5 和 8.3 µs，`row_scatter_ns` 为 100.0 和 8.8 µs。两个实现使用相同的主存复制函数，差异也包含是否重新校验、生成 NumPy 计划和走通用提交路径。原生仍使用 Python 容器和作用域保护，不能推断已经消除 GIL 或所有解释器开销。
3. **分平面、精确读取与 SGE。** 轮换负载中，原生交错槽和分平面槽均有 8,187 个 WR、8,187 个 CQE、2,187 次提交，读取 9,344,000 B。交错槽的 value 间隔 584 B，连续源片段跨越多个目的 SGE。将 value 和 scale 分开存放，按 LRU 淘汰顺序复用地址，解决了逆序分配影响连续落槽的问题。SGE 总数从 32,000 减到 8,374，`pull_staged_transfer_ns` 从 272.7 降至 143.7 µs。减少的是目的描述符和构造开销。`partial` 每页仅剩一个冷行，两种布局都需要 8,000 个 SGE，不能保证分平面有收益。
4. **仍需读 SDK 的冷批。** `packed partial` 原生交错组每批 `row_sdk_get_ns` 169.0 µs，`row_sdk_copy_release_ns` 44.4 µs，后者包含定位、拷贝和租约释放。尽管 p50 从关闭组的 594 降至 479 µs，p99 仍比关闭组高 92 µs。主动 READ 模拟直接落槽，packed 仍有冷行 CPU 拷贝。需要在现场把 SDK、Worker、传输及 GPU 消费连起来验证。

几项结果不可单独外推。三进程是开发机筛选，`burst` 原生交错三轮 p99 从约 764 到 1,103 µs，样本间波动明显。不能将阶段均值理解为慢样本的独占耗时，也不能把 cProfile 的含子调用时间相加。分平面和原生计划均保留关闭控制，混合命中与注册区流水还须单独做真实 CUDA、双注册、设备可见性和故障试验。

## 复验方式和记录格式

在当前仓库根目录运行。先确认 `python3` 与 SDK 同环境，且 `python3 -c 'from yr.datasystem import hisparse; print(hisparse.__file__)'` 指向目标 SDK。CPU 上只需 CPython 开发头、C++17 工具链与 NumPy。旧版对照单独解包，仅补入这一份探针，避免切换正在工作的分支。

```bash
set -euo pipefail
src=$PWD
scratch=$(mktemp -d)
mkdir "$scratch/old"
git archive b0c0149 hisparse_onload onload_tests | tar -x -C "$scratch/old"
cp onload_tests/r9_row_cost.py "$scratch/old/onload_tests/"
cmake -S hisparse_onload/native -B "$scratch/native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_ROW_ENGINE=ON -DPython3_EXECUTABLE="$(command -v python3)"
cmake --build "$scratch/native" -j1 --target hisparse_copy _hisparse_rows
export HISPARSE_OPS_LIBRARY="$scratch/native/libhisparse_copy.so"
export PYTHONPATH="$scratch/native${PYTHONPATH:+:$PYTHONPATH}" PYTHONHASHSEED=0
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1

run_row_cost() (
  variant=$1
  trial=$2
  export HISPARSE_ROW_ENGINE=python
  args=(--mode pull packed --steps 500 --warmup 20 --move-targets)
  case "$variant" in
    off) cd "$scratch/old"; args+=(--cache off) ;;
    old) cd "$scratch/old"; args+=(--cache rows) ;;
    python) cd "$src"; args+=(--cache rows) ;;
    native|planes)
      cd "$src"
      export HISPARSE_ROW_ENGINE=native
      args+=(--cache rows)
      if [[ "$variant" = planes ]]; then args+=(--planes); fi ;;
    *) exit 2 ;;
  esac
  if [[ "$trial" = profile ]]; then args+=(--profile --mode pull --steps 50 --pattern hot partial rotate); fi
  taskset -c "${CPU:-3}" nice -n 15 python3 -B -m onload_tests.r9_row_cost \
    --tag "$variant-$trial" "${args[@]}" > "$scratch/$variant-$trial.jsonl"
)
for trial in 1 2 3; do
  for variant in off old python native planes; do run_row_cost "$variant" "$trial"; done
done
for variant in old python native; do run_row_cost "$variant" profile; done
```

实际开发时旧版先单独跑完，新版在相同核心下轮换启动次序。重放时可再反转各组顺序。分位数会受虚拟机调度影响，优先检查正确性和计数完全一致，再判断时延方向。

[逐轮数据](r9-row-cost.jsonl)前 50 条按 `mode, pattern, arm` 分组。`trials` 中的 `wall_ns` 和 `thread_ns` 依次是 p50、p95、p99、最大值。`tail` 给出 p99 至最大值区间内含冷行的样本数、该区间总数。`gc` 为三代 GC 次数。`by_miss` 按实际缺行数给出样本数、进程 p50 和 p99 的中位数。`phases_mean_ns` 为进程内各阶段均值的跨进程中位数。`queue`、冷字节、命中等是单进程 500 步计数，三轮相同。最后 9 条为独立 cProfile，按函数记录调用数、独占时间和含子调用时间，单位 ns。剖析数据不计入性能分位。
