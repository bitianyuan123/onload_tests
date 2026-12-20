# R5 进度复核与 R9 快速筛选

[128 步持续换入分析](r9-decode-read.md) · [现场完整任务](r9-lease-field.md) · [R5 原测试方案](residency-r5-field.md) · [R4 数据复核](residency-r4-review-and-r5.md)

## 先分清一次换入与一轮测试

将 **一次换入** 定义为同一层同一批真实 miss 的数据可供 attention 使用。另记纯 WR 提交和完成、SDK 读取、按层换入、一次 decode 步、请求全生命周期及外部测试进程总时长。每个时钟都报告起止点。不要用整轮墙钟除以请求数代替层时延。

R4 现场归档 `results-r4-20261218/review/runs.jsonl` 的 56 条记录中，`throughput.wall_s` 相加为 15,567.64 s，包含 7,785.03 s 的完整校验。并行运行时该和不等于现场经过的时间。下面两行取 `round=r1` 的非诊断记录，均为 64 请求。历史测试的写回协议存在差异，不能据此做两模式排名。现场尚未提供本轮 R5 的完整结果。

| matrix 和路径 | 单个批层 onload p50 | 累计 onload | 历史发布 | decode 写回 | 回放总时长 |
|---|---:|---:|---:|---:|---:|
| 6 staged | 7.148 ms | 39.42 s | 91.90 s | 731.90 s | 872.38 s |
| 5 required | 95.584 ms | 499.58 s | 92.18 s | 28.33 s | 629.87 s |

字段依次是 `stage.onload_ns.p50`、`counters.onload_ns`、`counters.publish_ns`、`counters.decode_writeback_ns`、`throughput.wall_s`。异步计数可重叠。R4 staged 的该次进程中，新增 5 MiB，提交 20,480 次、合计 80 MiB，按字节放大 16 倍。required 同样新增 5 MiB，经 19,200 次尾页更新后合计提交 1,280 次、5 MiB。两条路径的写协议差异会影响读路径结论。required 的该次进程中，5,120 个批层即使每次只需约 96 ms，累积也接近 500 s。R5 的私有尾页预算和其他策略可能改变这些比例。

`residency_matched.plan` 的 origin 默认 64 请求、4 并发、4 层、80 步。满批时每进程执行 `64 / 4 × 80 × 4 = 5120` 个批层，另有 `64 × 4 × 512 / 16 = 8192` 个线性历史页。`residency_matrix.run` 为每个路径启动一次同等工作量的全量校验，再逐轮启动计时进程。R5 原任务中的 plain、idx0、idx1、idx2、five-auto 五套 origin 命令如全部执行，含校验共 `(4 × 2 + 5) × (1 + 3) = 52` 个进程、266,240 个批层。另有 smoke、诊断、参数扫描、故障注入、保留集和容量测试。R9 若将 15 个 profile 各自套用一次五路 smoke、五路诊断与五轮五路正式回放，单这部分即有 750 个进程。**本轮先按下述顺序筛选，不对每个 profile 展开五路全矩阵。**

## R5 在跑时只读观察

在独立 R9 工作树中执行。参数是已生成 `plan.json` 的 R5 或 R9 运行目录，不能指向含密钥的站点配置目录。不会导入 SDK、加载 GPU 或停止原任务。

```bash
python3 -S -m onload_tests.field_budget "$R5_JOB_DIR"
```

输出包含已完成进程数、各阶段累计量、每个作业的批层下界和待测数。`committed_over_new_kv` 为已提交对象字节除以新写 KV 字节，末尾未封页时可能小于 1。按同一路径已完成的 `replay.wall_s` 中位数乘待测作业数粗估，`unpriced_jobs` 单列没有历史时长的作业。进行中的进程按整次待测估计，不含启动、卸载与构建；文件缺失或写入中时不计完成。只用于判断还要跑多少，正式验收仍用同版本 compare。若要判断当前作业有无进展，核对现有进程、Worker 计数和日志时间，不能根据没有新结果 JSON 就杀掉进程。

原 R5 会话可在**下一次未启动的探索轮**使用下列等价短任务，保留已完成结果和已约定的正式验收。沿用 R5 的 `PRIVATE`、`run_matched_r5` 与匹配的 B 端策略。不要在 R5 工作树替换文件或热切换驱动。

```bash
printf '%s\n' '{"requests":4,"max_active":4,"batch_size":4,"steps":20,"layers":4,"context_rows":512,"cache_warmup_steps":4,"seed":42601,"decode_writeback":true}' >"$PRIVATE/screen-r5.json"
run_matched_r5 screen-auto "$PRIVATE/p2.json" --case origin --rounds 1 --workload "$PRIVATE/screen-r5.json"
```

上述计划以 R5 `5f597e2` 的生成器核对过。旧版会输出小样本 p99，忽略它，只看 p50、计数和明显退化。保留现有 R5 服务，在双方通过安全排空并完成交接后再投入 R9。

## R9 每次先拿到一个可解释结果

以下命令使用[现场完整任务](r9-lease-field.md)的私有变量与激活环境。先完成设备、授权、版本、正确性和安全准入。每个独立设备配置都用新 `FAST` 目录，填写相同的可重复种子。所有输出只留现场。检查每个返回码，75 表示余量不足，77 表示环境缺项，其他非零先排查错误。不能将部分记录纳入正式比较。

### 只验证传输与换入

**只想比较 onload 时先执行这一条。** 在两种路径分别通过小规模字节、授权与物理设备准入后，设置本轮唯一的 `LABEL`。A 和 B 都使用 exact + standard，关闭源租约缓存和选区缓存，B 保留对应 v4 聚合配置。窗口及 owner 固定一致，确认 A 走 DS 原生 packed、required 走 owner 直写。使用新的输出目录，若要只看单一路径，直接运行 `portable_onload_probe`，不生成配对结论。

```bash
FAST="$OUT/short-$LABEL"
mkdir -m 700 "$FAST"
END=$(( $(date +%s) + 240 ))
(
  export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
  export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
  unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
  unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
  python3 -B -m onload_tests.onload_pair_screen --staged "$DS_STAGED" --required "$DS_REQUIRED" \
    --out "$FAST/gather" --warmup 2 --steps 16 --seed 917 --budget-seconds 45 --deadline-unix "$END"
)
```

每条路径单独启动一次，发布和准入各一次，预热 2 次，再测 16 次混合访问。每次 4 个源对象、两份逻辑引用、3 行/引用、每行 576 B，需 9,216 B 去重源，写 13,824 B 目标。每步校验输出与保护区，末尾验证全命中不提交和清理。`summary.json` 仅在两边均通过且逻辑字节、轨迹、输出摘要一致时生成。`arms.*.all.wall_ns_p50` 从 gather 到 CUDA 同步完成，排除校验读回与发布回收。`call_ns_p50` 到调用返回，`thread_cpu_ns_p50` 只含调用线程。`required_over_staged_p50` 小于 1 表示本组直写更快，另看 hot/cold 子集。hot 和 cold 是轨迹类别，实际命中按计数。此命令没有逐层 attention 和增量写回。两个原始输出仅用于诊断，小样本 p99 不参与排名。改用 `--reverse` 和全新目录复测启动顺序。若只关心读路径，下一步只针对瓶颈执行以下相关组。


1. 对于**原生 DataSystem staged**，用一次进程做 3 组相同 C4 输入的短测，每组只发布一批私有历史，循环 2 次预热、16 次取数。按 acquire/submit 页数测 2/2、28/2、28/28，固定 28 个对象、108 行、63,072 B。每次均复核 value、scale 及保护区。计时包围 scoped gather，排除发布、读回校验和回收。CPU 目标用于先检查 SDK，CUDA 目标包含数据进入 GPU 的路径。在 B 有效地改变独立口和链表策略，A 端复用相同输入；另核对 B 端链路计数。设置 `--config` 和两个不同的 Worker ID，缺少配置的 CPU fixture 不能当作正式路径。

```bash
# 沿用上面创建的 FAST 和 END，独立执行时先新建目录并设置截止时间
python3 -B -m onload_tests.staged_c4_sweep --study screen --device cuda \
  --config "$DS_STAGED" --consumer-id "$A_ID" --owner-id "$B_ID" \
  --rounds 1 --warmup 2 --iterations 16 --seed 917 \
  --budget-seconds 45 --deadline-unix "$END" --output "$FAST/staged.jsonl"
```

2. 对已接通的 **WRITE 传输会话**，先在主存测 4 个组合，确认同批命中和传输凭证，再按 GPU 准入复现。这里只含 4,672 B 的短轨迹，不能代替原生 Worker 或 GPU 换入验收。配置单口时用 `RAILS=1`，双口用 `RAILS=2`，每次固定总深度 8。在站点工厂完成真实端点配置，不能靠填写设备数量证明双口生效。探针实现见[现场任务](r9-lease-field.md)。

```bash
python3 -B -m onload_tests.r9_aggregation_sweep plan --target host --routes write \
  --patterns isolated --layouts compact --strategies zero-copy --rails "$RAILS" \
  --total-depth 8 --lists 1 4 --sges 1 4 --cq-batches 16 --depths 8 \
  --warmup 2 --iterations 16 --rounds 1 --output "$FAST/plan.json"
python3 -B -m onload_tests.r9_aggregation_sweep run --factory site_aggregation:make_probe \
  --plan "$FAST/plan.json" --output "$FAST/transfer.jsonl" --budget-seconds 45 --deadline-unix "$END" &&
python3 -B -m onload_tests.r9_aggregation_sweep summary --plan "$FAST/plan.json" \
  --runs "$FAST/transfer.jsonl" --output "$FAST/transfer-summary.jsonl"
```

短测报告仅比较 p50、WR、SGE、CQ、CPU 和字节计数，原始校验回执保留。实际两个 SQ、CQ、物理口与 GPU 可见性必须由独立证据证明。探针回退、额外复制、未命中真实路径等先查原因，禁止凭短测选择 p99 冠军。

### 小规模多步 decode

先用原生 staged 与 RH2D 的同一轨迹筛选。每次 4 请求同时活动、20 步、4 层、512 行历史、16 行/页、前 4 步预热；跨过第 16 步封页边界并留下 4 行私有尾页。每进程 80 批层，原 origin 为 5,120，计算量按批层计缩至 1/64。历史页只缩至 1/16，另有启动、CUDA 初始化、注册和回收，墙钟未必同比缩短。双路各跑一次校验和一次计时，共 4 个进程、320 批层。均启用增量写回。

```bash
trial="$FAST/pair"
python3 -B -m onload_tests.r9_lease_matrix exact-batch --pair --tail 8388608 --out "$trial"
# 在 B 独立生成并装载一致的 owner.json，核对实际开关后执行
python3 -B -m onload_tests.residency_matched run --case screen --group strategy --rounds 1 \
  --workload "$trial/workload.json" --policies "$trial/policies.json" \
  --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
  --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
  --out "$FAST/decode" --budget-seconds 120 --deadline-unix "$END" >"$FAST/decode-review.json"
```

- 计时测试期间禁用额外剖析。将 `screen` 的判断限定为 `EXPLORATORY_ONLY`，检查输出、每层 p50、实际 miss、写回次数、CPU 和数据面计数。出现尾延迟迹象就做独立短诊断。需要更多样本时先加至 8 个请求和 36 步，再决定是否升到完整 origin。
- 单项迭代只跑受影响路径。用 `r9_lease_matrix --only staged` 或 `--only required` 替代 `--pair`，对应运行 `residency_matrix run --arms staged` 或 `--arms required`，去掉 `--group strategy`。未变化的 HBM、pinned 和 DS-local 参考值在同一部署和配置内只做一次，可通过原目录的 compare 重读。记录软件、构建、轨迹、硬件、B 服务状态和时间窗口，不跨 trial 混组或复用旧读租约。怀疑系统漂移时插入 A/A。
- `--budget-seconds` 为本命令软预算。`--deadline-unix` 是同一台机器上若干命令共享的绝对截止时间，按启动时的剩余秒数与本地预算取小值，用单调时钟计时。每完成一个任务，stderr 记录耗时。启动下一任务前，若预算已用完或不足以覆盖本进程同类任务的最大已测时长，输出 `DEFERRED_BUDGET` 并退出 75。首个未知代价的任务和正在运行的作业可能超时。不会强杀进程、撤销在途 DMA 或中断 CQ 排空。预算不足时保留结果，先分析耗时最大的环节，缩小下一轮再用新目录执行。未完成的比较须另做完整配对，不能补拼。
- 决选仅对通过安全、正确性及物理路径检查且有明确改进假设的候选执行。相同策略时另跑 `--group path`。恢复完整校验及正式样本，至少 3 轮且每轮至少 1,000 个稳态批间隔、层、ITL。波动或收益边界不清时增加到 5 轮。冻结配置后做独立保留集和五路对照。10 GiB 容量、故障、诊断和读放大专项分开执行，不放进每个旋钮的优化循环。所有未执行项明确标为待测，并按现场约束合并文本归档。
