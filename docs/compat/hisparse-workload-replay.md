# 用多步稀疏换入回放评估长上下文服务

需要从单个尾样本定位请求、步、层及实际换入成本时，使用[逐层诊断、A/A 噪声和候选修改的验收步骤](hisparse-performance-optimization.md)。

在 A 的主存够用时，按相同并发度比较本地与池化，可以测出池化代价。主存不够时还要问，增加可同时解码的请求能节省多少排队时间，能否抵消远端管理和读数据的开销。第二个问题需要在相同到达轨迹和真实 A 内存上限下测量。现场按本页先验证工作负载，再运行[受限主存对照](hisparse-capacity-field.md)。

## 已有测试回答什么

| 入口 | 已覆盖 | 仍需补充的观测 |
|---|---|---|
| `two_host --phase check`、框架 field tests | prefill 写回、连续前缀复用、decode 私有页、真实框架缺页入口和设备结果 | 请求持续生成多个 token 时的热槽演变、排队和吞吐 |
| `two_host --phase bench` | 固定 top-k、页行数和行宽，first-read/repeat，多个源页、并发操作、单步合成 attention | 持久的逐请求逐层热槽；分开记录准入、mini-batch 和实际读并行度 |
| `test_operators`、RH2D 分支的 `rail_field` | 非等距布局、C4 的 576 B 数据与独立 8 B 段、跨页地址；后者还验证单/双连接写入及完成 | 布局引起的分片与读放大怎样反映到多步请求；单/双口硬件归因仍使用原工具 |
| `onload_tests.replay` | 实物 KV、带到达时间的请求、逐层持久热槽、按 miss 搬运、批量稀疏 attention、按 token 打点 | 模型其余层、真实 top-k 选择、prefill 模型计算、服务接口仍需引擎验证 |

首次现场 4 页、并发 2 的样本中，每步交付 9,216 B 稀疏行，主存池读取 294,912 B 完整分片。仅改变行宽或网络带宽，解释不了 miss 分散到几个对象、热槽命中多少、或 worker 是否物化一整页。新的输出分别统计 top-k 次数、去重命中、miss 行、涉及分片和字节。[首次现场对照](https://github.com/bitianyuan123/onload_tests/blob/430e3408dd7da55d99b59bf58564baa9039899e4/docs/compat/field-results-20261213.md)

## 怎么构造一轮请求

每个请求准入时逐页生成独立、可逐字节复算的历史，放在本机或经真实 DataSystem 写入 B。每层维护独立热槽。每个 decode tick 按到达时间收新请求，轮转选取至多 `batch_size` 个在途请求。各层只搬入尚未驻留的行，命中和重复选择直接引用热槽，全部选中行共同计算 scaled dot-product、softmax 和 V 的加权和。该批实际完成所有层后记录一次 token。释放请求时归还读写资源。校验轮对每层选中张量和 attention 做独立 CPU 参考校验。[调度与计时](../../onload_tests/replay_workload.py) · [布局、热槽与数据路径](../../onload_tests/replay_kv.py)

| 变量 | 最小覆盖与可比较的量 |
|---|---|
| 布局、形状、dtype | 固定 heads、head_dim、page_rows、top-k 和 dtype，分别跑行内 K/V、带 64 B padding 的行、同一对象两个平面、逐头跨行排列、K/V 分对象。再固定布局扫 FP32/FP16/BF16、1/8 heads、head_dim 36/128/144、页 16/64/256 行。比较每次有效字节、访问的分片数、整页物化字节及分位数。 |
| miss 数、跨页与重复 | 固定 top-k，`controlled` 在首次冷启动后指定每请求/层每步的唯一 miss 数。测 0、1、部分、全 miss；重复选择保留多次 attention 权重。以录制轨迹指定相同 miss 数集中于一页或分散到多页，也可用原 bench 的 `--pages-per-step` 隔离页数影响。 |
| 访问热度和时间局部性 | `uniform`、`hotspot`（热区宽度、命中热区概率）、`window`（逐步移动）、`recorded`。扫热槽容量，报告 `miss_histogram_by_step`、稳定段实际命中数、选中行字节和引用分片字节。复核冷启动与稳态各占多少。 |
| 并发、批次和负载 | `--max-active` 控制最多几份请求历史同时驻留，`--batch-size` 控制一次模型步选几条请求，`--io-workers` 控制批内同时进行的请求读取。另以 `--arrival-interval-ms` 或实测到达时间测试空闲、突发和持续排队。对每个准入上限独立扫到达率；太低时各策略都没有排队，太高时检查积压与完成率。报告实际活跃峰值、批大小分布、请求/s 和 token/s。 |
| 长度与容量 | `context_rows` 为每请求固定历史行数。初始完整 KV 字节为 ⌈行数/页行数⌉ × 物理页字节 × 层数。page padding 和两平面计入该式。热槽、窗口、A 的 worker 副本、分配器和请求元数据另计。 |
| 硬件、并行拓扑与计算 | 回放测单 rank 的本地分片形状与合成 attention。实际 TP/PP、专家并行或跨卡传输，应从引擎记录每 rank 页形状、层数和同步开销。单卡调大 `--io-workers` 只能增加请求读并行度。 |

### 小规模正确性与现场量测

在共享仓根目录，使用已安装 CPU/GPU PyTorch、NumPy 和相应 SDK 的 Python 运行。fixture 需要可导入配套 SDK。GPU 上本地历史默认分配为真实 pinned 主存；默认 `--local-copy packed` 用 pinned 暂存把本次缺行合并为连续 payload 再送 GPU，`--local-copy spans` 按连续区间提交，另有 `--local-memory pageable`。分别实测，避免选用较慢的本地实现夸大远端收益。选一种与现场原生 host pool 相符的本地方式，并用框架原生 host swap 的同形状样本校准它。

```bash
set -euo pipefail
for case in all-hot one-miss all-cold repeated padded planes head-major split wide hotspot sliding; do
  python -m onload_tests.replay --case "$case" --backend fixture --device cpu --verify > "$case.cpu.json"
done
python -m onload_tests.replay --case capacity-10g --describe
```

preset 组合用于查错。归因时固定其余变量。以下命令在 A 上比较相同张量形状的五种源布局。`A_CONFIG` 和两个 worker ID 来自当前测试实例。`--verify` 在小形状先跑一遍，通过后正式计时使用 `--no-verify`。每个进程首次 CUDA 调用和全冷热槽都会影响首步；用逐步 miss、token 时刻单列冷启动及后续稳定段，报告截取边界。两类运行保留自己的 JSON。为避免短跑分位数不稳定，每组至少三轮，交替顺序，并记录请求数和 token 间隔样本数。请求 p99 需要足够的独立请求，仅增加每请求 token 数只能增加 ITL 样本。

```bash
set -euo pipefail
mkdir -p "${OUT:?}"
for layout in linear padded plane-major head-major split-kv; do
  python -m onload_tests.replay --backend datasystem --device cuda --config "${A_CONFIG:?}" \
    --owner-id "${B_WORKER_ID:?}" --consumer-id "${A_WORKER_ID:?}" --layout "$layout" \
    --requests 16 --steps 16 --layers 4 --context-rows 2048 --heads 4 --head-dim 128 \
    --page-rows 64 --dtype float16 --topk 8 --hot-rows 32 --pattern controlled --miss-count 2 \
    --max-active 8 --batch-size 4 --io-workers 2 --no-verify > "$OUT/$layout.json"
done
```

有现场框架轨迹时，从紧凑缺页计划**之前**取逐请求、逐层、逐步的全部 top-k 逻辑源行。保留重复行，去掉物理地址、请求原始标识和 token 内容，按请求重编号。不能只导出 miss 行，那会丢失计算所需的命中。保存整数 `.npy`，轴顺序为 `[requests, steps, layers, topk]`，传 `--pattern recorded --row-trace path.npy`。固定长度同组且行号在 `[0,context_rows)`；有填充或步长不同的请求先分组。到达时间可由 `--arrival-offsets arrivals.json` 传入单调非减的毫秒列表。三组使用相同输入，核对输出 `trace_id`。回放按自身的 LRU 热槽策略重新求 miss；可将逐步 miss 直方图与框架的原生计划对比，量化替代策略的误差。

## 请求时延的口径

| 指标 | 采样边界与解释 |
|---|---|
| queue、历史准备 | arrival→admit 衡量准入排队；`history_setup_ms` 从 admit 到历史就绪，含生成数据、分配主存或写入 B，以及初始位置核对。调度器同步准入与建历史，已有请求也可能等待新请求完成这一阶段。真实引擎若采用分块 prefill 或 PD 并行，重叠与排队将不同。 |
| TTFT proxy | arrival→首个合成 token，包含排队、历史准备和第一次多层步。真实服务的首 token 通常来自模型 prefill，并经过采样、流式响应。 |
| ITL、TPOT | ITL 是同一请求相邻 token 完成时间差，包含等待下一个批次。每请求 TPOT = (末 token 时刻 − 首 token 时刻)/(输出数 − 1)。单 token 请求的 TPOT 无样本。先算单请求 TPOT 再取请求间分位数。 |
| 吞吐与 goodput | `tokens_per_s` 以从首轮起点至所有请求清理结束的共同墙钟为分母；`decode_active_tokens_per_s` 仅以实际各层规划、读缺行和 attention 的批次耗时为分母。可传 `--ttft-slo-ms` 和 `--tpot-slo-ms`，按同时满足两个合成阈值的请求数计算 goodput。 |
| 分解时间 | 分开查看数据生成、提交、位置检查、换入、attention、校验及归还。多线程累计成本、设备工作和请求墙钟可能重叠，使用实测墙钟比较端到端效果。 |

本对照使用独立历史。当业务共享大量公共前缀时，应按各请求所引用的唯一物理页重新核算本地和远端工作集，再按相同前缀命中率复测。本轮容量结果仅适用于所测的独立历史。

当前回放固定历史长度，每步重做实际访问和 attention。模型权重、Q/K/V 投影、FFN/MoE、indexer 算分、逐步增长的 KV 尾页、跨 rank 同步、采样和对外响应没有进入计算。固定张量、合成 query 与逐层同步也会影响绝对值；全层时延不能由一次 gather 的 p99 乘层数得到。prefill 发布、前缀命中及尾页写回的正确性继续沿用原有集成用例。可分别记录真实引擎的 prefill、每层非 attention 用时、传输与计算重叠，再校准回放；需要预测值时应和本工具的实测值分表报告。

**真实 TTFT/TPOT 需从流式服务客户端采样。** 有能在该硬件实际启用 HiSparse 的模型时，固定权重、prompt/output token 长、到达过程、采样参数、prefix hit 比例和最大 batch，分别启动本地与池化引擎。先证明实际 miss、传输路径及 token 正确，再记录客户端发出请求、首个有效 token、每个 token 到达和末 token，单列错误、取消以及同一服务块包含多个 token 的情况。vLLM 的 `bench serve` 已支持 `--request-rate`、`--save-detailed`、`--percentile-metrics ttft,tpot,itl`；SGLang 可用其 serving benchmark。服务端准入策略在服务端配置。托管客户端限流会改变到达强度，必须同时记录实际到达轨迹。一张 4090D 可以做受支持小模型的服务采样；目标模型、上下文或 HiSparse kernel 无法运行时，保留该模型的真实服务指标待测。[vLLM 指标实现](https://github.com/bitianyuan123/vllm/blob/35beec236f7289b5615d09d196b71e2244e396a1/vllm/benchmarks/serve.py) · [SGLang 测量入口](https://github.com/bitianyuan123/sglang/blob/cc34151240ed0655f2cbf0482d5cb3e12c333eda/python/sglang/benchmark/serving.py)

对已启动且能执行目标 HiSparse 路径的 OpenAI 兼容服务，可以用同一个客户端在两组服务上复测。以下命令指定相同随机种子、输入输出长度和到达率；记录此时服务端真实调度上限及 token 时间戳详情。

```bash
vllm bench serve --backend openai --base-url "${SERVICE_URL:?}" --model "${MODEL_ID:?}" \
  --dataset-name random --input-len "${PROMPT_TOKENS:?}" --output-len "${OUTPUT_TOKENS:?}" \
  --num-prompts "${REQUESTS:?}" --request-rate "${OFFERED_RPS:?}" --seed 2026 --ignore-eos \
  --percentile-metrics ttft,tpot,itl --metric-percentiles 50,95,99 --save-result --save-detailed
```

## 本地已验证什么

使用两个真实 B089 worker 在同一台开发机通过 loopback 运行 `plane-major`、FP16、每层稳态 1 个 miss。与本地完整历史对照，两组的到达与选行摘要相同，均完成 3 请求 × 3 步 × 2 层，核对 18 个 attention 输出。共遇到 36 个唯一 miss，交付 2,304 B。准入时 24 个对象全部只在 B；释放前抽查 21 个已读对象，**全部在 A 出现副本**。SDK 累计物化 14,848 B，读写窗口峰值 1,536 B，退出时归零。这解释了为什么物理限额要同时覆盖 A worker 与回放进程，SDK 的窗口大小不能充当 A 的实际 KV 占用。

在三个独立 CPU 进程中还运行了 local-low、fixture pool-low、fixture pool-high。每组同样的 4 个请求产生 12 个 token，实际驻留峰值依次为 1、1、3。比较器将这组结果标为 `FUNCTIONAL_ONLY`。10 GiB 配置在开发机只核对容量计算。GPU、跨机 URMA、受硬限额的 10 GiB 请求与端到端模型指标均留给现场运行。
