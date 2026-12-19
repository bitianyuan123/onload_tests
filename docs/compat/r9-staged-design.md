# R9 分批读取、跨请求合批与局部复用

[外部源码和提交对照](r9-lab-review.md) · [双 worker 记录](r9-staged-cpu.csv) · [现场完整任务](r9-staged-field.md) · [精准读取契约](r9-exact-reads.md)

## 1　需要验证的假设

长上下文的全量历史由 B 保存。A 用有限的本机内存为当前批的真实缺行提供中转，GPU 热槽按层复用。优化目标是在相同 A 端 DRAM 上限、相同选行与正确性下减少每步等待，并提高容量受限时的有效吞吐。

外部实验验证了减少 SDK 调用、合并 GPU 提交、保留热页的价值，也暴露了三个混杂因素。第一，普通整读可以让 A Worker 获得完整副本。第二，额外读租约会把对象保留在有效窗口。第三，较大读批和较大提交批同时生效时难以判断收益来源。该实验的双机启动器关闭了 URMA，不能使用其中的时延估算 URMA 收益。这里沿用它的对照方法，按 R9 的区间语义重新实现。

| 需要回答的问题 | 固定条件 | 改变的量 | 核对证据 |
|---|---|---|---|
| 私有作用域是否阻碍合批 | 同一会话、同一轨迹、同一提交上限 | 分请求或跨请求 | 原生调用、键数、窗口、首个结果和整批完成 |
| 元数据和取数能否摊薄 | 提交上限为 2 | 读取上限 2、4、8、14、28 | reserve、原生读、QueryMeta、owner 读取、URMA |
| 提交和等待能否摊薄 | 同一读取上限 | 提交上限 2 或等于读上限 | 实际 H2D、scatter、fence、CPU pack、p99 |
| 继续保留哪些字节 | 固定总内存和访问次序 | 页、精准区间、准入阈值 | A Worker 副本、有效载荷、淘汰、重复读和额外复制 |

## 2　模块与数据流

```mermaid
flowchart LR
  V["vLLM SourceLayer"] --> G["gather_scoped"]
  S["SGLang _apply_plan"] --> G
  G --> P["compile_spans"]
  P --> U["union(ref)"]
  U --> C{"版本与区间命中"}
  C -->|命中| H["guard + view"]
  C -->|缺失| A["acquire_scoped_sparse_reads"]
  A --> W["A Worker"]
  W <-->|URMA 现场验证| B["B Worker"]
  W --> L["ReadLease"]
  L -->|按预算准入| C
  H --> M["RangeMap"]
  L --> M
  M --> K["pack / H2D / scatter"]
  K --> F["wait + release"]
```

上图的回边仅表示缓存填充。冷读直接消费原 lease，首次写缓存不会再次查询。整页走相同生命周期，省去区间地址转换。无缓存、无显式宽度时保留原有读批规则。RH2D 的 provider、设备可见性、SGE/WR/CQE 和写回协议不变。

### 字段如何衔接

| 输入与调用点 | 处理 | 输出与约束 |
|---|---|---|
| `SourceLayer.gather` / `_apply_plan` 给出 `(transfer, request_id, item)`。`item=(ref, dst, src_layout, dst_layout, pairs)` | 按原序连续合组。`pairs=(source_row, hot_slot)[]` 仅含真实缺行。私有尾页或不同会话截断合组 | `transfer.store` 是权限域，`request_id` 用于请求归属。二者不能相互代替 |
| `_read_chunks` 输入逻辑项和窗口 | 读宽控制进入同一批的逻辑项上限。exact 默认最多 10,000 项，SDK 按实际区间、共享与 scratch 预留。普通页未指定宽度时保留半窗估计 | 上限不承诺等量原生调用。仅 `window_reservation_failed=True` 的提交前拒绝可以二分重试 |
| `acquire_staged` 接收有序项、作用域 | 校验源和目的边界，`compile_spans` 产生 `(src_byte,dst_byte,length)`。exact 按不可变引用合并相邻或重叠源段，不填洞。每个来源须经本域校验 | `(scope, ObjectRef, ((offset,length),...))`。一个对象可以对应多段和多个目的 |
| `SelectionCache.acquire` | 先取 `acquire_cached_read_guard(ref)`，按作用域、完整引用、`cached_read_version(ref)` 与有序覆盖查找。把未命中项打成一批，成功后按原位置装配 | 命中返回只读视图和受保护的版本。冷读核对数量、范围、长度，再按准入策略保存独立字节 |
| `store.acquire_scoped_sparse_reads(items)` | 每项检查同一 staged reader 和共享窗口，按域验证引用与完整性模式，登记私有活动操作，再统一预留、装载和校验 | `(leases, stats)` 与 `acquire_sparse_reads` 同形。每个逻辑项都有独立 release，即使底层只物化一份。旧 SDK 退回按域执行 |
| `lease.ranges` 与 `lease.view` | 若原偏移落在 `[o_i,o_i+n_i)`，紧凑偏移为 `sum(n_j, j<i)+src_byte-o_i`。`CompactSource` 保留原目标描述 | `dst_byte` 仍由原热槽布局计算。普通整页偏移不变 |
| `_copy_leases → _copy_group` | 按同一目标张量的连续项和提交宽度切分。可将选中字节装至 pinned scratch，H2D 后按描述散写 | `Completion.wait()` 后释放本组，最后一组完成才可消费。逻辑提交组、H2D 次数、fence 次数分别统计 |

```mermaid
sequenceDiagram
  participant F as 框架
  participant T as PageTransfer
  participant C as SelectionCache
  participant D as SDK
  participant G as GPU
  F->>T: 缺行计划，域 A/B
  T->>C: guard + version + ranges
  C-->>T: 命中 0、3
  T->>D: 批读 1、2
  D-->>T: leases + coverage
  T->>C: 可选填充 1、2
  loop 连续提交组
    T->>G: pack + H2D + scatter
    G-->>T: completion
    T->>T: release
  end
  T-->>F: 本层可执行 attention
```

### 缓存、写回和故障边界

- 这里用独立只读字节实现复用。跨步不保留 SDK 读租约、裸地址、额外 Worker 活动引用或 CUDA 注册。代价为冷页准入时一次真实 CPU copy。精准路径只复制所取区间，整页对照会复制整页。它和已有双注册整页缓存是独立实验。缓存只复用完全相同的规范化区间；目的槽改变仍能命中，源覆盖改变会重取。不拼接部分命中，也不将 miss 自动提升为全页。
- LRU 同时限制有效载荷字节和条目数。短锁下维护顺序、计数和准入复制，无后台轮询、额外唤醒或跨调用持有的私有锁。网络与 GPU 等待均在锁外。并发时测锁等待和大页复制，不能假设无竞争。二次准入额外保存最多同等条目数的最近未命中键，无 payload。同批扇出只记一次准入观察。清空期间用代次阻止在途结果重新入池。
- 版本变化使旧条目不可命中。vLLM 的 `Page.users` 降到零才对私有来源执行 `discard_host_cache()` 和 `owner.close()`。SGLang 延续 `discard_ref` 和请求退出回调。回放按作用域清理。`clear_staged_cache()` 排除全部旧条目，仍在使用的字节保留计费至最后 release。预算不含 Python 对象、键、历史索引、原生窗口、Worker 副本和 pinned scratch，现场以进程及系统物理占用复核。
- `begin_write → write_blocks → wait → commit` 后才切换新 Page，前缀发布仍由完整角色集决定。准入失败、短读、错域或校验失败不能进入 attention。后续组失败时已提交组可能写过目标，必须屏蔽整步。完成未知的组保留源、目标及租约，释放尚未提交的后缀。禁止重放未知状态的写。
- 修复了一处原有的回退风险。旧 packed 规划会原地修改 `CompactSource` 缓存描述的目标偏移。若遇到重叠、描述超限、无 scatter、额度不足或 OOM，逐项回退可能写入错误热槽。现在仅对该描述数组取副本，通常每段 3 个 int64，不复制整页。

## 3　开关及兼容范围

| 开关 | 缺省 | 含义 |
|---|---:|---|
| `HISPARSE_SCOPED_READS` | 0 | 1 开启同会话跨域合批。精准读取还需新版 SDK。按域验证不允许混入另一会话或 handoff claim |
| `HISPARSE_STAGED_ACQUIRE_PAGES` | 0 | 保留原规则，或 1 至 10,000 个逻辑项 |
| `HISPARSE_STAGED_SUBMIT_PAGES` | 0 | 默认不额外切分，或 1 至 10,000。若指定读宽，提交上限不能超过读宽 |
| `HISPARSE_PACK_READS` | 0 | 1 尝试 CUDA 合并提交。无 scatter 或预算不足时可能有序回退 |
| `HISPARSE_STAGED_CACHE_BYTES` | 0 | 每个根 PageTransfer 及其派生域共享的有效载荷上限。0 关闭 |
| `HISPARSE_STAGED_CACHE_ENTRIES` | 512 | 条目上限为 1 至 1,048,576。键中的区间数量还受原始规划约束 |
| `HISPARSE_STAGED_CACHE_ADMISSION_HITS` | 1 | 1 首次即准入，2 同键再次出现才准入，后者需正字节预算 |

宽度设置需要 `HISPARSE_BATCH_ACQUIRE=1`。新调优只用于显式 staged，不与旧 HostPageCache 或 worker 整页提升同时启用。DS-local 保留基线配置。旧客户端仍可按域读取，但不能以此证明跨域生效。`read_staged_acquire_batches` 和 `read_staged_submit_batches` 记录经过批量复制路径的逻辑分组，单项直读可绕过该计数。实际调用看 `read_native_calls`，实际 GPU 合并看 `read_pack_pages/fences/h2d_calls`。`read_sparse_raw_cold_bytes` 和 `read_sparse_planned_bytes` 排除本缓存的命中。`read_sparse_bytes` 包含在本机复用的区间，扇出时不等于物理字节。

vLLM 的 [get_hisparse_layers](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/layout.py#L64-L72) 明确拒绝 DeepSeek V4。`SourceLayer` 仍使用线性行。C4 实验直接使用共享的 `RowLayout/Segment` 和合成缺行计划，覆盖搬移和缓存，不代表支持真实 V4 模型。将来接入必须同时验证压缩状态计数、层选择、SWA、padding、prefix 兼容摘要、尾页独占写及 attention 等价，不能只移除上游检查。

## 4　开发环境验证

本轮交付的共享层版本 `c05063c`，其中 `5c4fd86` 引入分批和缓存，后续提交只修正回放回收及补测。C4 双 worker 实验执行于共享层代码提交前，探针和数据路径与交付版本一致。vLLM `31c9d6c`、B089 `0d7f035`、主线 `adc5e55`。数据路径的完整版本和执行指令见[现场任务](r9-staged-field.md)。

**测试边界。** x86 CPU 虚拟机上的独立 etcd、B089 两个真实 worker 和实际 Python 绑定，TCP 回环。运行 B089 既有 R9 原生二进制和新版 SDK，原生协议未变。两端按隔离进程启动，worker 配置含 `packed_read_parallelism=2`、`hisparse_owner_hint_entries=4096`、`hisparse_owner_hint_ttl_ms=2000`、`enable_worker_worker_batch_get=true`，SDK `window_bytes=2097152`。开启了诊断日志。使用 CPU 目标，无 URMA、CUDA、真实模型或主线原生双 worker 结论。主线只跑了 SDK 与相同输入的模拟传输。

```bash
# 运行时环境已加载匹配的 SDK，DS_STAGED 指向两个独立 worker。
for phase in cold warm; do
  if [[ "$phase" == cold ]]; then w=0; n=4; else w=4; n=16; fi
  python3 -B -m onload_tests.staged_c4_sweep --study all --device cpu \
    --config "$DS_STAGED" --owner-id "$B_ID" --consumer-id "$A_ID" \
    --warmup "$w" --iterations "$n" --seed 917 --rounds 1 --output "$OUT/$phase.jsonl"
done
```

实际在集群检查脚本的生命周期内调用同一 `run` 入口。省略 config 与两个 ID 可用 SDK 测试替身。每组新建命名空间、重新写入随机页面、计时外检查副本和完整输出，包括未选行、scale、padding 和最新槽。`cold` 从冷态起跑，四步总数包含第一步；`warm` 只统计预热后的 16 步。每组 28 个私域，每步 28 页、108 条压缩行。沿用对方每页选中行数直方图，自行随机生成位置和目的槽。单轮 46 组由读宽和提交宽度实验 21 组、复用实验 27 组去掉 2 组重叠得到。

[92 行记录](r9-staged-cpu.csv)包含计时样本中位数、计数、窗口峰值、三次副本检查、轨迹和输出摘要。每个阶段内同一轨迹的所有策略输出完全一致。两版 SDK 模拟传输与 B089 实际冷启动 46 组逐组核对策略、轨迹、输出、关键逻辑与原生计数，全部一致。所有组释放后 `window_used=0`。CPU 计时只用于发现调用成本，样本少且有调度和日志扰动，不用于 p99 或收益承诺。

| 冷启动四步，固定选行 | 原生批读 | 逻辑提交组 | 物化 B | 最终 A 完整副本 |
|---|---:|---:|---:|---:|
| exact 分域，28×2 | 112 | 112 | 252,288 | 0 |
| exact 跨域，2×2 | 56 | 56 | 252,288 | 0 |
| exact 跨域，28×2 | 4 | 56 | 252,288 | 0 |
| exact 跨域，28×28 | 4 | 4 | 252,288 | 0 |
| exact 跨域，28×2，缓存 63,072 B | 1 | 56 | 63,072 | 0 |
| page 跨域，28×2，无缓存 | 4 | 56 | 4,193,280 | 28 |

以上使用 standard，逻辑提交组仅表示 CPU 分组。每步整页物化 `28 × 37,440 = 1,048,320 B`，精准物化 `108 × (576+8) = 63,072 B`，比值约 16.62。整读后 A 持有 28 个副本，后续 SDK 即使仍物化相同字节也不能归为同量跨机流量。

| 预热后 16 步，exact 28×2 | 缓存 B | 准入次数 | 命中项 / 448 | 物化 B | 新填充 B | 本机 CPU 目标墙钟 p50 ms |
|---|---:|---:|---:|---:|---:|---:|
| 固定 | 0 | — | 0 | 1,009,152 | 0 | 8.78 |
| 固定 | 63,072 | 1 | 448 | 0 | 0 | 2.14 |
| 每步平移 | 0 | — | 0 | 1,009,152 | 0 | 8.56 |
| 每步平移 | 63,072 | 1 | 0 | 1,009,152 | 1,009,152 | 10.72 |
| 每步平移 | 63,072 | 2 | 0 | 1,009,152 | 0 | 10.35 |
| 每两步切换 | 63,072 | 1 | 224 | 504,576 | 504,576 | 2.64 |
| 每两步切换 | 63,072 | 2 | 0 | 1,009,152 | 504,576 | 9.15 |
| 每两步切换 | 126,144 | 1 | 448 | 0 | 0 | 2.53 |

**取舍。** 固定轨迹下整页缓存 1,048,320 B 也可全热，本机 p50 为 1.36 ms，代价是更多容量和完整副本。每步平移时二次准入省掉填充但仍付出查询和维护成本。两个热点组各只连续出现两步时，二次准入恰好赶上换组。优先在固定内存下比较“只合批”和“合批加复用”，低重用负载保留关闭缓存的路径。切勿将组中位数解释为整步推理或用命中率单独决定上线。

### 回归证据

| 项目 | 本轮结果 |
|---|---|
| DataSystem 单测 `tests/python/test_hisparse.py` | B089 126 通过、主线 125 通过，含错域、预留失败、逐项释放、别名和旧租约 |
| 共享层 `onload_tests` 及框架联测 | 共用模块、B089、主线三次分别 797 通过，19 跳过，621 子测试。跳过含 CUDA 和外部服务，另有本地 vLLM 未生成版本号的警告 |
| vLLM HiSparse 与前缀 CPU 测试 | 两版 SDK 各 429 通过、2 个既有预期失败，`pre-commit run` 通过。预期失败为上游 drafter stub 缺少 `max_swap_rows` |
| 最后引用回收 | 修复前 vLLM 两个别名均释放后仍占用 64 B，回放结束仍有 2,560 B。修复后两项均为 0。4 请求 × 4 步 × 2 层验证 32 个 attention 输出和 8 组跨域读取 |
| 保护场景 | 非法窗口、作用域交叉、失效版本重写、冷热混合短读、空计划、扇出、未知完成隔离、压缩目标回退、二次准入与字节上限 |

开发机没有验证实际硬件上的 DMA、CPU 锁竞争、GPU 同步或模型级 TTFT/TPOT。保持新缓存和强制宽度默认关闭。
