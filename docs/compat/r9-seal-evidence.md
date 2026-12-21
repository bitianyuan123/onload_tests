# 现场批间隔为什么在每 16 步增加约 295 ms

[现场归档复核](r9-a529585-evidence.md) · [批间隔复算](../../tools/r9_batch_tail.py) · [封页计时复算](../../tools/r9_seal_evidence.py) · [现场复验](r9-pull-field.md)

**在现场这套合成负载下，四请求、四层同时写满页，前台串行提交 16 个对象。** 18 个远端计时轮共 1,440 个满页批次、23,040 个封页对象。按每轮的普通步和满页步分别求均值，批间隔平均相差 **295.858 ms**。完整提交调用累计时间除以满页批数为 **292.829 ms**，即每页 **18.302 ms**。其中 14.301 ms 记在 SDK 的元数据阶段，主要是意图和收据的写入与读回确认。它和换入侧的目录查询是两条路径。

上述分解针对 `a529585` 的串行实现。重叠后，各任务的服务时间随并发度累积，不能再把总和当作阻塞时间。

## 1. 样本和分母

原始输入为 `five-path/five-path-runs.ndjson`、`holdout/hold{0,2}-runs.ndjson` 和 `capacity/cap-r9h-runs.ndjson`。剔除独立校验轮、计划和摘要后，29 个计时轮均有逐请求 token 时间戳。18 轮远端、3 轮 ds-local 的同步写回满足以下条件。6 轮 HBM/pinned 是本地对照。另 2 轮 10 GiB 仅 12 步，页含 256 行，共 480 次尾页更新，40 片尾页保留了 1,966,080 B 有效字节，没有 decode 整页提交。该容量用例无法验证封页优化。

| 对象 | 每个计时轮的推导 | 观测核对 |
|---|---:|---|
| 请求 token | 64 请求 × 80 步 = 5,120 | `replay.generated_tokens` |
| 新增 KV 行 | 5,120 × 4 层 = 20,480 | `data.decode_written_rows` 和 `data.transfer.write_pages`。后者按写操作累计 |
| 新增有效字节 | 20,480 × 256 = 5,242,880 B | `decode_written_bytes = decode_committed_bytes`，本例恰好无残尾 |
| 私有页内更新 | 64 × 5 页 × 15 行 × 4 层 = 19,200 | `decode_tail_updates`，每次仍须写一行 |
| 新提交对象 | 64 × 5 页 × 4 层 = 1,280 | `decode_commits = transfer.write_staging_pages`，每个 4,096 B |
| 历史页 | 64 × (512 / 16) × 4 层 = 8,192 | `created_objects`，SDK 的 `commits` 合计 9,472 |
| 稳态批层 | 16 批 × (80 − 8) 步 × 4 层 = 4,608 | `residency_timings.samples`，320 个边界批层、4,288 个普通批层 |
| 稳态批间隔 | 16 批 × (80 − 8 − 1) = 1,136 | `steady_decode.intervals.same_batch.samples`，80 个边界、1,056 个普通间隔 |

历史长度 512 已页对齐。每个批的第 16、32、48、64、80 个输出写满页面。预热与首个无前驱的稳态步均未发生封页，故能把**整轮**的 1,280 次提交对应到 80 个边界批间隔。四个请求共享相同的起止时间。逐请求间隔去重后还需与回放记录的批数、token 数、累计纳秒逐项相等，避免把一批等待重复四次。脚本拒绝轮换、不满批、部分边界落在预热内、写流水和异步封页。

## 2. 从时间戳到批间隔增量

时间戳来自 [run_replay](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/replay_workload.py#L354)。所有层结束后记录本批输出的 `issued`，随后才释放请求。令 `B` 为按步骤识别的满页间隔，`N` 为普通间隔。下表各列均先在同一轮内计算，再对 3 轮做算术平均，单位 ms。每个组合的三轮样本数相同。[旧表](r9-a529585-evidence.md)报告的是每轮分位数的中位数，不能用 p50 的差代替均值分解。

```text
Δ = mean(B) − mean(N)
C = data.transfer.commit_ns / 1e6 / len(B)
R = Δ − C
```

| 组别 | 普通步均值 | 满页步均值 | Δ | C | R |
|---|---:|---:|---:|---:|---:|
| 五路 HBM | 2.271 | 2.279 | 0.008 | — | — |
| 五路 pinned | 2.118 | 2.124 | 0.005 | — | — |
| 五路 ds-local | 32.391 | 100.060 | 67.669 | 65.943 | 1.726 |
| 五路 staged P2 | 142.249 | 438.961 | 296.712 | 294.837 | 1.875 |
| 五路 required P2 | 83.297 | 378.935 | 295.637 | 293.096 | 2.541 |
| 保留集 staged P0 | 34.640 | 332.725 | 298.084 | 295.149 | 2.936 |
| 保留集 required P0 | 82.131 | 380.085 | 297.954 | 294.154 | 3.801 |
| 保留集 staged P2 | 146.585 | 442.042 | 295.458 | 291.593 | 3.865 |
| 保留集 required P2 | 83.084 | 374.385 | 291.301 | 288.146 | 3.155 |

18 个远端轮的 Δ 范围为 290.11–301.59 ms，C 为 286.68–298.90 ms，R 为 1.27–4.33 ms。C 占**平均增量**的 98.98%，占每轮**满页步总时间**的 65.86%–88.80%。R 是两组中所有其它工作的净差，包含选行、换入、计算、普通尾页追加被替换、提交前的 D2H 及调度等变化，不能再把 R 当作单独的复制时间。不同读路径的普通步均值明显变化，但同样的写入协议产生近似固定的边界增量。

### 一轮从原始值到结果的换算

取 `five-path/r3-staged.json`。满页与普通批间隔均值为 438.5411 和 143.7546 ms。完整 `commit_ns=23,481,353,190`，对应 23.4814 s/轮、18.3448 ms/页、293.5169 ms/满页批。批间隔增量 294.7865 ms，余额 1.2695 ms。

这一轮 `decode_writeback_ns` 为 26,860,601,140 ns，除以全部 5,120 个生成 token 才得到 `decode_writeback_ms_per_token=5.2462`。直接把 26.86 s 除以 80，会把普通追加也算到封页中。把 5.2462 再除以批大小或层数同样会换错分母。

## 3. 串行提交内部发生了什么

调用链由 [回放追加](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/growing_replay.py#L98)、[顺序写入](https://github.com/bitianyuan123/onload_tests/blob/a529585/hisparse_onload/write_pipeline.py)、[PageTransfer.write](https://github.com/bitianyuan123/onload_tests/blob/a529585/hisparse_onload/bridge.py#L1064) 和旧现场手册固定的 [B089 HiSparse SDK](https://github.com/bitianyuan123/yuanrong-datasystem/blob/e902c0662bca5673f7ef0d0f592a4282e6860c89/python/yr/datasystem/hisparse.py#L1503) 核对。调用者在同一层逐请求执行，下一层在该层完成后开始。

```text
layer → _pool_append → write_entries → PageTransfer.write
  rows 0..14   append_tail → write_blocks → wait → private tail
  row 15       begin_write → copy tail → write_blocks → wait
               commit_confirmed → commit → _commit_group
                 _payload_ref → encode
                 intent  set_immutable → get → compare
                 data    set_immutable
                 receipt set_immutable → get → compare
               return ObjectRef → install page
```

每个封页写回 4 KiB。每个 SDK 调用组只有一个待提交对象。每轮的 `decode_write_{intent_set,intent_verify,data_set,receipt_set,receipt_verify}_calls` 各为 1,280。每个满页批有 48 次 set 和 32 次读回操作。它们通过同一个 `_writer` 访问存储。元数据阶段也会访问该客户端。计数表示 SDK 调用组，无法据此判定有 80 次网络 RPC、80 次远端目录查找或 80 个 URMA WR。

下表对 18 个远端计时轮做等权平均，分别列每页和每个满页批的毫秒。第一张表中的四行互斥。第二张表取其中的子阶段，不能与第一张合计。

| 外层计时 | 每页 ms | 每满页批 ms | 占 commit |
|---|---:|---:|---:|
| `decode_write_metadata_ns` | 14.3011 | 228.817 | 78.14% |
| `decode_write_owner_ns` | 3.9115 | 62.583 | 21.37% |
| `decode_write_checksum_ns` | 0.0388 | 0.621 | 0.21% |
| commit 其余 | 0.0505 | 0.808 | 0.28% |
| **完整 commit** | **18.3018** | **292.829** | **100%** |

| SDK 子阶段 | 每页 ms | 每满页批 ms | 外层 |
|---|---:|---:|---|
| 编码和记录准备 | 0.0303 | 0.485 | metadata |
| 意图记录 NX 写入 | 3.9022 | 62.435 | metadata |
| 意图记录读回并比对 | 3.4524 | 55.239 | metadata |
| KV 数据 NX 写入 | 3.9037 | 62.459 | owner |
| 收据 NX 写入 | 3.4333 | 54.933 | metadata |
| 收据读回并比对 | 3.4666 | 55.465 | metadata |

三次 set 与两次读回合计约 290.53 ms/满页批。两个 verify 合计 110.70 ms，独立收据写入和读回合计 110.40 ms。两者重叠于收据读回，不能把两种优化上限相加。即使完全隐藏哈希和编码，按计时边界也只有约 1.11 ms/满页批。ds-local 的三轮每页 commit 均值 4.121 ms，仍存在同样的五阶段协议。时间桶包括绑定、客户端、调度与等待，归档没有单次的调用编号、Worker 或 GPU 时序。

## 4. 容易误读的计数

| 字段 | 代码范围和单位 | 使用限制 |
|---|---|---|
| `data.sdk.write_*_ns` | 全轮历史与 decode 的累计 ns | [Incremental.stats](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/growing_replay.py#L260)扣除各作用域历史增量后形成 `data.decode_write_*_ns` |
| `decode_write_{metadata,owner,checksum}_ms` | [矩阵汇总](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/residency_matrix.py#L443)把累计 ns 除以 1e6 | 无请求、token 或层归一化。子阶段部分字段仍以后缀 `_ns` 保留。分别取中位数后未必还精确相加 |
| `write_metadata_ns` | 生成引用后到数据发送前，加上数据返回到收据确认后的时间 | 包含两次记录写与两次读回。不能解释成目录查询、manifest 发布或 Python 编码耗时 |
| `write_owner_ns` | 包围 data 操作组 | 名称未覆盖所有 owner 交互。不同完整性模式下还可能包含数据确认，旧串行组无该项 |
| `write_checksum_ns` | `_payload_ref` 生成摘要、分块索引、键和引用 | 与元数据确认中的 get/比对不同。读侧 `owner_checksum_ns` 另由 provider 定义 |
| `write_task_ns` | 旧串行轮等于三次 set 时间之和 | 已包含在上层。并发时任务和可超过壁钟时间 |
| `decode_write_receipts_ns` | `write_entries` 整个调用，含普通尾页、窗口、提交和等待 | 不能等同于 receipt 的单项 RPC 时间 |
| `transfer.write_ns`、`commit_ns` | 每次前台写操作累计，前者包含后者。后者从 `done.wait` 返回后计到提交确认后 | `write_bind_ns` 包含准备及尾页复制，`write_submit_ns` 和 `write_drain_ns` 是主机观察到的提交与等待，无法推出独立 GPU 执行时长 |
| `residency_timings.writeback_boundary_ns` | 稳态单层整批写回时延的分位数 | 已含 4 个请求。不可再乘 4 请求。四层的 p99 不具有可加性 |
| `publish_ns` | [回放发布](https://github.com/bitianyuan123/onload_tests/blob/a529585/onload_tests/replay_kv.py#L279)的历史 `put_batch` 及页表装配，扣除 payload 构造 | 私有历史对象写入，不足以证明跨请求 manifest 发布的性能 |

五路 staged 的三轮中位数仍为历史发布 88.93 s、历史写元数据 60.63 s、decode 写元数据 18.35 s，均为单轮累计。历史 8,192 个对象的意图和收据各执行 256 组读回，每组平均 32 键。decode 只有 1,280 个新对象，却各需 1,280 组读回。按写入对象数和确认调用数分别核对，历史不能复用 decode 的每页成本。

保留集 staged 的 P0 → P2 结果也已核对。物化从 237,084,672 降至 26,450,688 B，减少 88.84%，原量为新量的 8.96 倍。native 调用从 20,478 增至 49,502，为 2.42 倍。native 耗时中位数由 25.328 增至 163.754 s，为 6.47 倍。换入由 40.920 增至 183.894 s，为 4.49 倍。P0 存在本机副本，各值不具有单因素因果可比性。表 2 所示的批边界增量在这两种策略下仍接近，读取与封页需要分别调整。

## 5. 能推出的上下界和现场验证

令 `S` 为某次计时轮最慢 1% 的批间隔，`W(X)` 表示集合内的总时长，`C_total` 为该轮的串行提交累计。只知道每个提交发生在某个封页批中，且每批提交之和不能超过该批用时。于是

```text
max(0, C_total − W(B − S)) ≤ C(S) ≤ min(C_total, W(B ∩ S))
```

脚本在临界值并列时保守计算。五路 staged 第三轮中，这 12 个慢步上的**平均**提交占时只凭总计能限定到 0–464.17 ms。这个范围很宽。虽然 80 个边界的平均构成已知，仍缺单个慢步上的提交、读操作与调度跨度。不能声称异步化必然降低 p99 达到 295 ms，也不能将所有确认直接删除。

下一轮按同一请求、步、层、对象和提交批编号关联排队、提交开始、意图确认、数据写入、收据确认、页表安装与回收。先固定读取路径，分别试并发提交、按授权域批量确认、异步封页和最后释放排空。协议改动单独验证幂等、部分失败、丢回执、作用域错误与完整页可见性。若提交与下一步重叠，按前台等待区间和队列反压计算不可隐藏时长。再对比初始页错位、不同并发度、真实层数与非同步请求结束。当前合成负载所有请求都以相同页偏移开始，且没有完整模型计算，会放大突发和同步等待。

## 6. 复算

在仓库根目录执行。镜像目录 `R9_ARCHIVE` 与[旧报告](r9-a529585-evidence.md)一致。脚本输出每个计时轮的聚合数据，未包含原始时间戳和现场身份。它只分解旧五操作串行协议。新异步对照使用批间隔脚本和逐层诊断。

```bash
python3 -BS -m unittest tools.test_r9_seal_evidence
python3 -BS tools/r9_seal_evidence.py "$R9_ARCHIVE"/five-path/*.ndjson \
  "$R9_ARCHIVE"/holdout/*.ndjson "$R9_ARCHIVE"/capacity/*.ndjson
```
