# 用真实流式请求校验 HiSparse 回放时延

在已启动的 vLLM 或 SGLang 服务上，`onload_tests.request_timing` 用同一客户端测请求。它向 `/v1/completions` 发送单个 token ID 序列，使用流式增量 `token_ids` 确认哪些响应片段实际携带 token。两份配套仓库的 completion 端点均实现此字段。客户端在开发机已通过本地 HTTP/SSE 协议测试；模型执行、现场路由和消费时延需使用实际服务采集。[客户端](../../onload_tests/request_timing.py) · [vLLM 流式响应](https://github.com/bitianyuan123/vllm/blob/f7870928de38ac8920f0bd649a9406b973849b83/vllm/entrypoints/openai/completion/serving.py) · [SGLang 流式响应](https://github.com/bitianyuan123/sglang/blob/d38692bebe49c11bf11204e957b3d91e9fcad6ff/python/sglang/srt/entrypoints/openai/serving_completions.py)

## 如何采集

准备私有的请求 JSONL，每行一条，`request_id` 从 0 连续，`arrival_ms` 随行数非递减，每次测量以首轮调度时刻为零。以下展示一行的格式。正式测试使用目标模型的 tokenizer 生成实际输入序列，保留计划到达间隔、长度及请求间共享前缀分布。可将服务日志脱敏后的实际到达与请求构成作为输入。公开统计无需包含 prompt 或 token ID。

```json
{"request_id":0,"arrival_ms":0,"prompt_token_ids":[11,72,39,61],"max_tokens":8}
```

先启动已验收的引擎进程并暖机，固定权重版本、tokenizer、采样、前缀缓存状态、最大准入、批调度及硬件。客户端设置 `temperature=0`、`ignore_eos=true` 和固定最大输出，以便匹配回放步数；自然 EOS、变长请求可在独立的真实业务实验中另测。在空闲窗口执行，`OUT` 为私有结果目录，每次 measure 创建新文件。客户端每请求开一条连接，两个 mode 须保持相同网络位置、代理与 TLS 策略。客户端 `--max-inflight` 超出上限的工作会排队，检查 `dispatch_lag_ms` 后再解释高负载结果。

```bash
umask 077
mkdir -p "${OUT:?}"
python -S -m onload_tests.request_timing measure \
  --endpoint "${ENGINE_URL:?}/v1/completions" --model "${MODEL_ID:?}" \
  --requests "${PRIVATE_TRACE:?}" --mode "${MODE:?}" --max-inflight "${CLIENT_LIMIT:?}" \
  --output "$OUT/$MODE-client.json"
```

对需要鉴权的服务可加 `--api-key-env API_KEY`。每个请求输出从共同起点算起的计划到达、实际发送、各个有效片段到达及 `[DONE]` 的纳秒时间，保存分片 token 数和服务端确认的输入数。失败可在请求记录中定位；有请求失败时进程返回 1。每臂独立计时至少三轮，每轮请求级或 ITL 指标分别列出样本量；少于 256 个样本的 p99 仅作探索。命令的 mode 是试验标签，须用该轮引擎/SDK 计数证明真实 miss、staged 或 required 路径及 fallback 数，并结合服务端输出校验核对内容。实际服务若只能跑小模型，标出模型和稀疏算子的支持状态；该请求样本用于校准这一模型和这一拓扑。

| 客户端指标 | 测量边界和样本 |
|---|---|
| TTFT | 发送至首个含 token 的片段，每请求一项，含连接、网络、服务端排队、prefill、采样和响应。另给出从计划到达到首 token 的 scheduled TTFT，含客户端分发等待。 |
| ITL 和 TPOT | 对全程每段一个 token 的请求，计算相邻到达间隔并汇总 ITL。记录合并片段的请求数。每请求平均 TPOT 取（末次有效到达 − 首次有效到达）/（实际 token 数 − 1），再求请求间分位数；单 token 无 TPOT。若一个片段含多个 token，各 token 内部完成时间不可观测，TPOT 只反映客户端交付节奏。 |
| 请求时延 | 单列发送至末有效 token、发送至 DONE、计划到达至末有效 token。DONE 可能晚于末 token。错误/cancel/响应截断单列，成功样本数与分位数同时报告。 |

## 对照回放并检验校准误差

回放执行实际 CPU/GPU 的缺行读取、计划和 attention，时间轴覆盖相同请求的多步、多层以及批次之间的等待。逐请求提供 `--arrival-offsets`，有真实 top-k 时再传 `--pattern recorded --row-trace`，记录双方的层数、KV 形状、精度、prefix hit、热槽与 miss 轨迹。客户端 p99 与回放 p99 之间存在 prefill、投影、FFN/MoE、采样、尾页增长、并行通信和对外响应等耗时差异。并行部分以真实关键路径与时间线计量；各层或各组件的 p99 相加不能给出整请求的 p99。[回放配置和逐步口径](hisparse-workload-replay.md)

```bash
python -S -m onload_tests.request_timing compare --client "$OUT/$MODE-client.json" \
  --replay "${REPLAY_CAPTURE:?}" >"$OUT/$MODE-service-minus-replay.json"
```

工具接受 replay 自身的 JSON 或容量实验的完整 capture。它按请求核对 mode 标签、计划到达、客户端提交/服务端确认的 prompt 长度、输出数和回放步数。结果 `MATCHED_REQUEST_SHAPES` 包含两边的分布，以及同一请求“服务值减回放值”的分布（有符号毫秒）。其中 scheduled TTFT 和请求总耗时均按计划到达比较，请求终点均取末 token。该状态只证明这些外部负载条件已匹配。实际连续 batching、prefix 复用、KV 热度和算子路由仍需引擎侧证据；一个小模型的 TTFT 残差不能代表目标大模型的 prefill。

可用独立目标轮检验“基线残差能否迁移”的假设。对每个相同请求、每个指标，预测值 = 目标回放值 +（基线真实服务值 − 基线回放值）。以目标服务实测为留出集，输出预测/实测各自分布、有符号误差、绝对误差、样本数及负预测值数。每臂均使用独立 run，保持输入 token、到达时间、模型、客户端准入、回放选行轨迹、张量和调度配置相同。

```bash
python -S -m onload_tests.request_timing validate-calibration \
  --baseline-client "$OUT/staged-client.json" --baseline-replay "${STAGED_CAPTURE:?}" \
  --target-client "$OUT/required-client.json" --target-replay "${REQUIRED_CAPTURE:?}" \
  >"$OUT/holdout.json"
```

优先做同模式 A/A，估计网络、引擎和连续调度的天然波动，再做跨 mode 留出验证。分开报告 `absolute_error.quantiles_ms` 的 p50/p95/p99，以及预测与实测 p99 之差。出现负预测值、误差超过预先约定的业务容差，或换上下文长度/负载/模型后误差扩大时，回到同批次的排队、prefill、每层 attention 与非 attention、传输暴露时间和响应发送轨迹定位。若目标模型或 HiSparse 现场不可运行，只列回放的 TTFT proxy、TPOT/ITL、miss 批次层 p99 及容量结果，把目标模型服务级指标标为“未测”。
