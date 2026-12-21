# Lab 行缓存的慢步归因与冷热并行

[配对数据与逐步证据](lab-row-v8-validation.json) · [v7 动态选择](lab-row-auto-v7.md) · [v6 原生行表与注册内存](lab-row-cache-v6.md) · [现场部署](lab-row-cache-field-v7.md)

本轮从 `codex/hisparse-lab-pool-read` 的 `b034870` 出发，沿用 Lab HS-023 选择序列和 HS-074 Worker。先复算历史原始慢步，再对当前实现做 8 对独立进程交叉测试。单 vCPU 绑定，4 核虚拟机有其他负载。SDK fixture、CPU scatter、参考 attention，未使用物理 URMA 或 CUDA。每臂 8 × 128 步，活跃 decode 去掉各进程第一步，合计 1,016 步。按原始 onload 时延排序，取大于等于最近秩 p99 的同一批样本分解开销，本次每臂 11 步。阶段平均值按同一批慢步计算，不能将各阶段的 p99 相加。

## 退化发生在哪一段

原始 [Lab 回放](lab-row-cache.md)的 629.3 → 1,370.1 µs 只各有一个进程，含冷启动，缺少直接定位那两个 p99 样本的充分证据。后续独立配对给出了两个不同瓶颈。

1. **Python 版本**。在 v6 保留双方模板的 8 对记录中，Python 最慢 11 步有 8 个第 2 步、2 个第 3 步、1 个第 4 步。对应 `row_cache_plan_ns` 平均 349.41 µs，`row_cache_assemble_ns` 221.27 µs，取数或窗口保留 54.02 µs。第 2 步有 108 个冷行，第 3 步还有 35 个，整段 95.14% 的命中率掩盖了这些冷批。原生对照的最慢 11 步中计划和拼装分别只有 38.89、3.68 µs。两臂的活跃 p99 为 792.68 和 451.97 µs，配对差的 95% 区间为 [−368.93, −289.62] µs。相同输入的纯引擎对照关闭模板和复用后为 943.35 → 432.01 µs。
2. **原生版本**。本次 `native_fast_ablation` 的快速配置最慢 11 步中，有 10 步是补入最新行的步骤，均只有一个冷行。其平均规划 58.04 µs、拼装 4.44 µs、取数 46.17 µs，框架调用内、直接读取计时外另有 215.94 µs。该差额包含框架分组、校验、视图和调用开销，不能全部归因给哈希表或拷贝。C4 序列第 1 步以及之后每 4 步需要 latest。旧回放先对 latest 调用一次 Worker swap，再单独处理历史 miss，128 步共 161 次 swap。增量写回时间单列，未包含在 onload 中。尾部关联反映了这条轨迹的实际调用方式，不能推广为所有上游模型必有的固定周期。

## 已实现的改动

| 路径 | 输入与处理 | 效果和边界 |
|---|---|---|
| [DirectGather](../../hisparse_onload/lab_ranges.py) | 同批重复使用不可变布局时只在对象变化时重验。已借用的 ref 在存活期增加对象标识索引，新建但值相等的 ref 仍按值查证。每次检查所属 scope | 减少逐个页反复比较分段布局和哈希。退役同时删除快速索引，保留原始授权和 guard |
| [NativeRowCache](../../hisparse_onload/lab_row_cache.py) | 最近 4 个源页序列可复用会话内页编号。只缓存编号，仍逐步重算命中、LRU、源和目的地址。退役使编号模板失效 | 忽略同批重复目标对热度的影响。普通字典收集单个 tile 的增量后再汇总，减少多层 Counter 开销 |
| [C++ prepare_into](../../hisparse_onload/native/lab_c4_rows.cpp) | 先验输入几何、页号、输出类型与容量。将当前目标地址写入 GPU 消费者的 pinned 描述符，或各窗口独立的暂存表 | 普通 mapped 和非融合 compact 不再为每批回传完整描述符 bytes 再拷贝到 pinned。融合 H2D 继续使用已有窗口布局。每个窗口另有最大 1,026 × 24 B 的 CPU 备用描述符空间 |
| [同一步合并提交](../../onload_tests/lab_staged.py) | latest 与历史选择均已就绪时，合成一次 Worker swap。最多 513 槽，保留原始映射、冲突检查和完整行数据校验 | `--join 1` 显式启用。修改回放对 Worker 的调用，未改变原始 vLLM 仓库。合并改变准入顺序，可能改变淘汰结果 |
| 冷热重叠 | C++ 按实际命中把 value 和 scale 的目的描述符分组。达到阈值时先提交 mapped 热行，再同步读取冷段到不重叠的 A 主存窗口或直填槽，确认热行完成后提交冷行 | `--overlap N` 仅限固定 mapped 模式，N 是最少唯一热行数。全热、全冷、小于门槛时保持单提交。额外 CUDA 启动与剩余等待须计入。未与 hybrid 或自动选路叠加 |

```mermaid
sequenceDiagram
  participant W as Worker
  participant P as NativeRowCache
  participant G as GPU
  participant U as URMA
  W->>P: latest + misses
  P->>P: lookup, hold, reserve
  P->>G: submit mapped hits
  P->>U: read cold ranges
  U-->>P: visible
  G-->>P: hot event
  P->>P: publish
  P->>G: submit cold
  G-->>W: consumer done
```

实际热事件可先于 READ 完成。一个发起线程，按现有流依赖提交，不增加轮询线程。切换窗口前等待上一消费者事件。热行在 GPU 消费期间持有；冷读异常也必须先排空热事件。未知提交、未知完成或 DMA 排空失败时隔离资源，失败批不得交给 attention。热行和冷行共享一块注册内存，不可混用物理范围。既有 dK 直填仍要求安全、连续且不拆分已有双平面分组。碎片下回退至周转区，使用 `row_cache_direct_rows` 和 `row_cache_fill_copy_bytes` 判定生效。CPU 故障注入和模拟事件覆盖顺序、变更目标、扇出、回收、错误作用域、短输出和异常隔离，见[测试](../../onload_tests/test_lab_row_overlap.py)。

## 本地结果与取舍

表中为独立试次内的配对，单位 µs。全程保持 1 MiB 主存注册区的逻辑预算，s256 表示尾部 256 KiB 用作行池，实际可容纳 448 行。p99 置信区间按完整进程序列重采样。

|对照|活跃平均 onload|活跃 p99|p99 配对差 95% 区间|
|---|---:|---:|---:|
|原生 s256，关闭 → 开启快速索引和描述符直写|296.49 → 285.89|464.83 → 466.28|[−67.70, +53.84]|
|原生 s256，分别提交 → 合并最新行|275.99 → 262.33|441.53 → 396.87|[−121.35, +12.12]|
|分别提交，无行池 → s256|288.28 → 280.90|465.70 → 485.86|[−103.50, +166.01]|
|合并提交，无行池 → s256|256.05 → 265.91|406.51 → 461.57|[−66.52, +167.42]|
|私有尾页，无行池 → s256|278.53 → 260.82|426.24 → 361.78|[−146.30, +51.43]|

单独改描述符输出和计数的开发中间版本平均仅省 0.27 µs，叠加绑定索引和页号复用后改善更大。快速路径的对照双方都包含同批布局复核优化。合并最新行把包含最新行的 256 个活跃步平均从 367.26 降到 291.40 µs，整段 swap 从 161 次减少到 128 次。输出、选中有效字节和总需求行数相同。冷读因替换顺序变化从 401,208 增至 402,376 B，多两行。单独合并就能降低无缓存路径的固定成本，应将同样优化应用于对照。虚拟机上所有新增对照的尾部区间均跨零，没有足够证据证明 p99 加速。继续默认关闭本地行池、联合提交和冷热重叠。构建新版扩展时行池内快速路径可用，显式 `--fast 0` 可以关闭。

## 复现和现场判定

按 [v7 环境手册](lab-row-cache-field-v7.md) 配好工具、参考源码、扩展和私有参数。切到包含本页的代码并重编两个 C4 扩展，使用 `LAB`、`VLLM` 和 `HISPARSE_OPS_LIBRARY`。v7 的历史代码提交仅做对照。每个目录只使用一次。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 HISPARSE_LAB_PLAN=native
trial() {
    local tag=$1
    shift
    "$PY" -B -m onload_tests.lab_row_pair --steps 128 --rounds 8 --out "$PRIVATE/$tag" --run "$@"
    "$PY" -B -m onload_tests.lab_row_cost "$PRIVATE/$tag" --json --tails > "$PRIVATE/$tag-report.json"
}
trial fast --case local --fixture --variants s256 --ablate fast
trial join --case local --fixture --variants s256 --engine native --ablate join
trial joined-cache --case local --fixture --variants off s256 --engine native --join 1
trial separate-cache --case local --fixture --variants off s256 --engine native
trial tail --case local --fixture --variants off s256 --engine native --tail private --seal-every 0
```

在 V3 复核后的版本，先看[最新现场任务](lab-v3-next-field.md)。以下 overlap 实验还必须显式设置经平台验证的 `HISPARSE_LAB_ROW_GRANULE`。没有依据时保留关闭，只测常规消费。记录候选、冲突串行和并行三项计数。

现场先证实实际 B 端 SHM、A 端注册、mapped 消费和单口正确性，按 [v7 配对手册](lab-row-cache-field-v7.md) 先去掉 `--run` 打印 B 端所需会话数，准备好服务后分组执行。至少覆盖以下三组。

```bash
trial pool-join --case pool-read --variants s256 --engine native --ablate join
trial pool-split --case pool-read --variants m256 --join 1 --ablate overlap
trial pool-place --case pool-read --variants d512 --join 1 --ablate overlap
```

`--ablate overlap` 比较阈值 0 和 1。再试 `--overlap 8` 和 `--overlap 32`，核验 `row_cache_overlap_tiles`、`row_cache_overlap_selected_bytes`、`row_cache_overlap_wait_ns` 及 `read_lab_mapped_launches`。有混合批才可能重叠。按 GPU 时间线与传输完成记录测实际交集，单靠额外一次 launch 不能证明有物理重叠。单独诊断时用 `--diagnose` 观察 `row_cache_hot_gpu_ns`，不要将 GPU 事件时长加到 CPU 阻塞时间。生产启用条件仍为物理方向、数据、故障及回收可信，独立留出组 p99、CPU、吞吐和生命周期成本满足目标。
