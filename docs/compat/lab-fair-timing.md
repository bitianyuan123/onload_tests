# Worker 回放的配对计时

同一轮里选相同的轨迹、Worker、计算库、输出、阶段、预热和同步设置。保留原始目录中的 `schedule.json`、`paired.json`、`rNNN/<case>/{summary.json,steps.jsonl}`。工具直接从逐步记录复算，能把同一个实验的比较基准从 HBM 改为框架 native。跨目录的独立实验无法恢复这种配对。

```bash
"$PY" -B -m onload_tests.lab_fair_timing "$PRIVATE/base" \
  --baseline native --cases native pinned local pool-read --out "$PRIVATE/base-fair.json"
"$PY" -B -m onload_tests.lab_fair_timing "$PRIVATE/ablation" \
  --baseline control --out "$PRIVATE/ablation-fair.json"
```

- `--cases` 选择原实验中实际跑过的标签，省略时读全部。常规消融和 `lab_row_pair` 可使用第二条命令。输出文件须为新文件。只在现场处理原始轨迹。
- 单独用相同配置加 `--fence` 跑第二组，换目录执行同样的复算。主成绩使用未插桩、无额外同步的运行。显式同步、诊断、GC 追踪会在结果中标记。
- `workload` 匹配输入、输出与轨迹。`paired_sha256` 是原配对表摘要。`steps_sha256` 为所选逐步文件的二进制 SHA-256 摘要排序拼接后再次计算的 SHA-256。轮内指纹、时长加和、逐轮统计、相同文件重复使用等任何一项检查失败均停止，不能据此目录做验收。

## 时钟边界

| 字段 | 起止点与使用范围 |
|---|---|
| `wall_ns` | 步前同步之后，到 attention 完成、GPU 同步及本步读槽回收后。比较常规活跃步的主指标。排除写回、基准输出验证。 |
| `with_write_ns` | 逐步相加 `incremental_write_ns + wall_ns` 后再排序。比较带新增行镜像的活跃步。不同封页频率应分别列出，并检查末尾排空。 |
| `pre_attention_ns` | 逐步相加 `resolve_submit_ns + plan_export_ns + onload_ns`，等于 `wall_ns - attention_and_drain_ns`。仅插入统一 `--fence` 的 CUDA 组可作为 attention 前完成时延。同步会改变重叠。 |
| `onload_ns` | 计划导出后至 attention 提交前的主机区间。native 计划留在 GPU，`native_copy_submit_ns` 只占其中一段，验证时才导出计划。其他实现可能在此之前导出、在此区间内等 READ 或 H2D。直接做比值无法说明搬运带宽。 |
| `stream_*_ns` | CUDA 事件间隔可能包含 GPU 等待主机提交的空洞。仅用于归因，与主机区间有重叠。 |
| `thread_cpu_ns` | 当前调用线程 CPU 时间。后台工作线程、服务进程、前置写回另测。 |
| `critical_per_measured_step_ns` | 全部测量步的写回与 wall 总和，再加尾部排空，除以测量步数。包含 decode 首步。历史发布、建连、准备和释放单列。`sequence_wall_ns` 还包含验证等回放开销。 |

`cases.<arm>.active_ns` 汇总冷启动后的步，decode 去掉首步，second 去掉预热。p50、p95、p99 使用所有活跃步的最近秩分位数。`mean_run_quantiles` 单列各轮分位数的算术均值，便于核查历史报告。两者可能差很多。不得相加各段分位数。

## 配对与解释

`candidate_minus_baseline.<arm>.effects` 均使用候选减基准，负值表示更短。数组顺序为 p50、p95、p99。`pooled_delta_ns` 是合并步后的分位数之差，`mean_run_delta_ns` 是各轮配对分位数差的均值。`improved_pairs` 给出候选更快的轮数。以整轮为单位对两臂使用相同索引重采样 2,000 次，种子 4090。至少 8 轮才给均值差区间，且每臂至少 1,000 个活跃步才给合并分位数差区间。样本不足时只作探索。区间跨零时保留方向不确定的结论。

`candidate_cohorts` 使用候选的事件选出轮次和步号，再从基准取相同位置。`history` 无 newest，`newest` 有最新行，`gpu_all_hit` 至少命中一行且 GPU 记录零缺失，`gpu_miss` 至少一行缺失。各组有交叉，不能相加。组内 `wall_ns` 依次列基准、候选，`mean_paired_delta_ns` 是同一步之差的均值。组内结果只用于定位。将 GPU 状态握手次数 `gpu_status_calls`、冷缺失通知 `gpu_notice_calls`、计划字节和实际 READ 次数分开看，不能从零冷缺失推导零同步。行缓存命中率和整步全命中率也要分开报告。

这些指标描述 Worker 轨迹回放。它们无法单独证明物理 URMA 口流量、完整模型 TTFT 或 TPOT。

## 阶段表与差距缩小比例

```bash
"$PY" -B -m onload_tests.lab_stage_table "$PRIVATE/main" --baseline native --out "$PRIVATE/main-table.md"
```

该命令重新验证原始目录并生成小型 Markdown 表。主表的数值按活跃步合并计算，候选减基准。`native_gap` 独立使用每轮的 p50、p95、p99。若同轮包含 `native`、`local`、`local-gpu`，先按轮计算 `G = Q(local) − Q(native)` 和 `S = Q(local) − Q(local-gpu)`，再以 `mean(S) / mean(G)` 衡量缩小比例。远端的 `read`、`pool-read` 以及 `-gpu-keep` 同理。三臂按相同的整轮权重重采样。轮数少于 8、平均原差距非正或重采样出现非正分母时，不报告比例。样本不足时 p99 只能作为探索。比例可能为负或超过 100%，不做裁剪。临界结论需独立留出复验。

分母不能使用异步 onload p50。因此正常回放只列 wall 和含写整步的缩小比例。带 `--fence` 的实验另列 attention 前完成时间。`gpu_refill_ns` 在未填充的步按零计入摊销，单次缺行成本请按有 `gpu_refill_rows` 的原始步单独计算。缓存容量取 `gpu_directory.cache_bytes`，不累计每步容量。
