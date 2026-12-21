# HiSparse 的本机 DRAM 缓存池设计

[行缓存 p99 与 C++ 优化](r9-row-engine.md) · [CPU 配对数据](r9-row-cost.md) · [现场测试与优化](r9-pull-field.md)

[现场执行任务](r9-pull-field.md) · [历史证据和等容量回放](r9-row-history.md) · [R9 主线架构](r9-pull-design.md) · [Lab 同期实现](https://github.com/bitianyuan123/onload_tests/blob/a245a07dd860c41210969391c15a8b2e6a9c6aad/docs/compat/lab-row-cache.md)

## 1　需求和既有实现

HBM 先筛出当层真实缺行。A 端主存只为**已被 HBM 逐出且很可能再被选中的行**提供第二次复用机会。B 端 DataSystem 保存不可变页，负责共享、版本、授权和回收。目标是在固定 A 端内存下缩短整层换入 p99，限制 CPU 和前后台总流量。只提高 token 命中率无法保证缩短冷批次时延。

| 原有机制 | 保存的内容 | 是否能让某一行跨步免取 |
|---|---|---|
| Lab 的 B 端 `Owner.prepare / PoolExports`，A 端 `DirectSession.table / PoolImports / _BindingCache` | B 的对象租约、注册段，A 的 ticket、偏移、绑定描述符 | 省掉重复查询与准备。A 端一到两个注册周转区会被后续批次覆盖 |
| Lab 的独立 SDK 对照组 | `page-copy / lease / registered` 按页，`repeat / overlap` 按选区或已有字节区间 | 具备复用能力，未覆盖原有单边 pool READ 热路径 |
| R9 [HostPageCache](../../hisparse_onload/host_cache.py) | 不可变对象整页和读引用，按作用域、对象及版本查找 | 命中整页后可任选行。按需精确读取和显式预取有不同填充策略 |
| R9 [SelectionCache](../../hisparse_onload/staged_cache.py)、[RangeCache](../../hisparse_onload/range_cache.py)、[LeaseCache](../../hisparse_onload/lease_cache.py) | 一组相同选区、同一对象已有字节并集，或整页 SDK 借用窗口 | 可避免部分重复物化。字节覆盖可能需要重组，整页借用占窗口，B 的 owner 租约不会在 A 留下副本 |
| R9 [主动 READ](../../hisparse_onload/pull_transport.py) 和 [RH2D 整页回填](r9-pull-cache.md) | staged 的临时注册区，或 RH2D 加独立 READ 填整页 | 直接写 HBM 不会自动形成主存副本。原混合模式通过另一笔传输得到整页 |

**本次选择**是保留页级身份和分布式生命周期，在 A 增加可选的页内行目录，按行命中、准入、替换和传输。两分支默认关闭，保留上述对照。R9 对应 `codex/hisparse-r9-compat`，Lab 对应 `codex/hisparse-lab-pool-read`。两者共享语义，Lab 优化固定 C4 尺寸，R9 支持通用分段布局和两种 RH2D 方向。本次不改 Worker 协议、前缀 manifest 或框架的 HBM 淘汰策略。

## 2　实现思路和场景

`token` 在此指一个可独立寻址的 **KV 存储行**。跨层、TP 分片、压缩组、role 与模型的同一 token 编号不能直接共享。原始位置先按模型规则换算成存储行 p，再用 `divmod(p, page_rows)` 定位不可变页和页内行 r。按 role 拆对象时，每个对象独立取齐其行，全部必需角色完成后才可交给 attention。前缀仍按完整页发布。

```mermaid
flowchart LR
    H[HBM miss] --> P[PageTransfer]
    P --> D{Page + r}
    D -->|hit| S[A pinned slot]
    S --> G[gather]
    G --> T[A HBM]
    D -->|staged cold| X[packed / A READ]
    B[B DRAM] --> X
    X --> S
    D -->|RH2D cold| W[B WRITE / A GPU READ]
    B --> W
    W --> T
    W -. reuse .-> Q[rate limit]
    Q -. A READ .-> S
```

| 负载 | 预计适用的策略 | 需要证伪的风险 |
|---|---|---|
| 同一页只反复使用几行，页数远超页池容量 | 行池，staged 先测首次准入，RH2D 先测二次准入 | 已在 HBM 命中的热行未必会进入本层 |
| 顺序扫描、热点漂移、复用距离大于容量 | 关闭，或二次准入、缩短历史窗口 | 填充污染、额外 READ 和 CPU 查表开销 |
| 同一页大量邻行会在短期内被选中 | 与整页池等预算对照，测整页聚合对 WR 和 p99 的影响 | 同页不同冷行会产生多次精确传输 |
| 多个消费者共用页内行 | staged 取一次，多目标分发。RH2D 热行同样分发 | RH2D 冷行可能为各目的地址重复传输，单计扇出 |

### 地址与容量

```text
framework:  p -> page, r -> layer.pages[page] -> role -> ObjectRef
directory:  (scope, ref, version, layout) -> {r: slot}
B / C4:     value = base + 576*r       scale = base + 36864 + 8*r
A / slot:   value = slab + stride*i   scale = slab + stride*i + 576
GPU:        j -> block, off -> block*block_stride + segment.base + off*segment.stride
```

C4 有 64 个 576 B value、64 个 8 B scale 和 64 B padding，共 37,440 B。单行占 584 B。只访问第 3 行和第 40 行，若第 3 行命中，A 只缺第 40 行的 `[23040,23616)` 和 `[37184,37192)`。staged 把这两段放入同一槽；若有两个消费者，冷读仍为 584 B。直通冷行可以有两个 HBM 目的。GPU 布局以目标描述符为准，不可用缓存的紧凑步长替代热区 block 步长。MHA 双平面按各 segment 寻址，行宽取同一源对象的各段长度和。

R9 固定步长 `S = slot_bytes` 需容纳最大单对象行。槽数 `K = floor(capacity_bytes/S)`。首次准入和直通混合模式均有 K 个常驻槽。staged 延迟准入从总额内划出 `min(256,max(1,K//8))` 个临时槽，至少保留一个常驻槽。若外部注册区更大，按实际 `row_slab_bytes` 记账。Lab 使用同一注册区尾部的 K 个 584 B 槽，前部留给 compact 或 event/tiled 周转。如实计入 Python 目录、历史、授权、SDK 和 Worker 等其他空间。不能将 KV 净额当 RSS 上限。

## 3　接口与组件内流程

| 组件 | 输入 | 处理 | 输出与边界 |
|---|---|---|---|
| [open_store / PageTransfer](../../hisparse_onload/bridge.py) | DataSystem 会话、`row_cache`、读策略和 provider | 校验互斥配置，按现有授权安装引用。私有对象用 `prepare_reads`，公共前缀用 `retain_read_cache` 按对象持有，按最后用户释放 | `cap.host_fill=rows`。缺权限、模式不匹配直接拒绝 |
| [row_io.plan](../../hisparse_onload/row_io.py) | `(ref,dst,src_layout,dst_layout,[(r,j)])` | `compile_spans` 验证尺寸、布局、目标边界和跨项重叠。按 ref 取本地版本，按页与行合并消费者 | `consumers[(Page,r)] → [(group,j)]`，另存输出张量和目标布局 |
| [RowDirectory.observe](../../hisparse_onload/row_directory.py) | 去重后源行，历史和两条 LRU 队列 | 每批每行只计一次热度。命中提升到保护队列，超额降级。冷行按访问次数与字节距离准入 | `hits[(Page,r)]=slot` 及 `admit`。与 `row_io.split` 配合得到只含冷行的原始格式请求 |
| [RowCache._stage](../../hisparse_onload/row_cache.py) | 命中、准入和临时行 | 优先保护当批热槽，容量不足先消费命中后分批换槽。将每行各段展开为 `(ref,src_offset,slot_offset,length)` | 已完成且允许驻留的槽进入目录。临时行仅服务当前批 |
| `fill_packed / PullTransport.read_rows` | 冷段和 pinned 目标 | packed 按 ref 合并重叠或相邻区间，调用 `acquire_sparse_reads`，逐项比对区间与长度，用 `RangeMap` 拷贝并释放。主动 READ 共用已注册目的 slab，提交真实段 | packed 有冷行 CPU 拷贝，主动 READ 可直接落槽。后者仍有 H2D |
| `RowCache.gather / _offer / _drain` | RH2D 冷计划和重复候选 | 当前冷行由原有 B WRITE 或 A GPU READ 完成，热行本地换入。后台对候选去重、限额，另发 A 主存 READ | 不等待当前提示，不从 GPU 反拷。后台成功后供未来批次复用 |
| `row_io.scatter` 和 [ops](../../hisparse_onload/ops.py) | `slot → consumers → (dst,j)` | 重新装配当前目标，按张量与布局聚合。CUDA 使用 `gather_cached_batch` 并等完成，CPU 回放用 `gather_rows` | 全部指定目标可读，保护区不变。UVA 必须核实实际执行路径 |
| [Lab C4RowCache](https://github.com/bitianyuan123/onload_tests/blob/a245a07dd860c41210969391c15a8b2e6a9c6aad/hisparse_onload/lab_row_cache.py) | DirectGather 绑定与 C4 段 | 页内 64 位有效和访问位图、64 个槽索引，按行切分冷热，重用最多 8 个全命中源模板，每次更新目标 | compact 可能有本地重排。mapped 可选直接落槽，只对安全可放置的区间生效，消费事件完成前持有 |

R9 使用稀疏字典，只给实际驻留行保留槽映射，访问历史按条目数限制。`protected_percent=75` 表示最多 75% 常驻槽受保护，0 退化为普通 LRU。新填充进普通队列；重复命中提升；按普通、保护顺序选最旧未锁定槽。`admission_hits>1` 时两次观察间累积的批内去重需求字节若超过 `reuse_window_bytes`，重新累计。该距离是廉价近似，跨批重复会重复计数。默认窗口等于容量，0 关闭距离限制。没有用请求数、同批扇出或预取量伪造热度。

## 4　详细设计与失败处理

```mermaid
sequenceDiagram
    participant F as Framework
    participant P as PageTransfer
    participant D as RowDirectory
    participant B as B DRAM
    participant A as A DRAM
    participant G as A GPU
    F->>P: prepare_reads / retain_read_cache
    P->>B: READ grants if configured
    loop step / layer
        F->>P: gather_batch(items)
        P->>D: guard + observe(unique)
        D-->>P: hits, admit
        alt staged cold
            B->>A: packed + copy / READ
            P->>D: publish(ready)
            A->>G: gather(all)
        else RH2D
            B->>G: WRITE or A initiated READ(cold)
            A->>G: gather(hits)
            P-->>D: offer(repeated cold)
        end
        P-->>F: visible
        opt background budget
            B->>A: READ(admit)
            A-->>D: publish(ready)
        end
    end
    F->>P: discard / release()
    P->>D: cancel, drain, discard
```

图中 B→A 表示数据方向。A 的后台线程可与后续计算或读取重叠，前台不会等待同一提示的完成。若下一次查找仍未就绪，当前缺行按照原直通路径取齐。重复的后台提示会合并。单 reader 的前台在 `front` 锁内串行维护槽所有权；`changed` 保护目录和待办队列，DMA 等待期间释放此锁。同一 reader 上多个前台依旧串行。同批冷热行可以显式开启[独立 CUDA 流](r9-row-overlap.md)，启用条件及 staged 主存粒度见[行规划器设计](r9-row-engine.md)。

```mermaid
stateDiagram-v2
    [*] --> Free
    Free --> Reserved: reserve
    Reserved --> Recent: all segments visible
    Recent --> Protected: hit
    Protected --> Recent: over limit
    Recent --> Free: evict / retire
    Protected --> Free: evict / retire
    Reserved --> Free: cancelled and drained
    Reserved --> Quarantined: drain unknown
```

- `reserve` 先移除牺牲行，`publish` 才增加可查条目。packed 在 SDK 窗口不足时分组，单段须能装入窗口。局部成功不能让缺 scale 的 C4 行提前出现。完成或可见性异常要阻止该批进入 attention，即使先前有些 GPU 目的已写入。
- 先 `acquire_cached_read_guard`，校验 `cached_read_version`，再核对 READ grant 和本地 `check_live()`，消费结束复核。固定源在准入时完成准备；本地检查不可发 RPC。packed 冷读和 B WRITE 依旧可能发生 RPC。单靠命中数字不能证明全链路消除了元数据请求。
- `PageTransfer.retain_read_cache` 返回的释放操作按作用域和引用计数，最后一位用户退出时撤销待办、等在途批完成、清除驻留和历史，再退还对应授权。撤销作用域也清理目录。页替换必须使用新引用或新代次。若设备排空未知，保留 slab、目标、guard 和关联资源，隔离会话。不得通过重试覆盖未知在途目的。
- 后台只有一个工作线程，待办按唯一行合并，前台忙时不选下一批。令牌桶按字节限速，额度不足丢弃提示，供后续真实需求重新判断。一次选取不超过 `min(burst_bytes,max_batch_bytes,capacity_bytes)`，等待队列不超过 `min(max_pending_bytes,capacity_bytes)`，两者分别计量。使用独立 Jetty/CQ。硬件已提交的 WR 不能抢占，不保证链路优先级。多进程须合计预算。

### 参数和生效条件

```json
{
  "rh2d_mode": "staged",
  "integrity_mode": "standard",
  "durable": false,
  "packed_intervals": true,
  "row_cache": {
    "capacity_bytes": 262144, "slot_bytes": 584,
    "admission_hits": 1, "protected_percent": 75, "history_entries": 8192
  }
}
```

上例只列现有 DataSystem 读配置上的增量。`pull-host-rows` 在 staged 中使用 `read_transport.foreground=read` 和现有双注册 staging 区，长度至少等于容量且由行池独占。`packed-rows` 关闭 `read_transport`。`write-rows` 保留 B WRITE provider，另配 `read_transport.foreground=write`。`pull-gpu-rows` 设 `foreground=read` 且不装 B WRITE provider。后两项使用 `rh2d_mode=required` 和显式混合测试，至少二次准入，另在 `row_cache` 中声明下列预算，数值仅作试验起点。

```json
{
  "admission_hits": 2,
  "background_read": {
    "rate_bytes_per_sec": 67108864, "burst_bytes": 65536,
    "max_pending_bytes": 131072, "max_batch_bytes": 65536
  }
}
```

只支持 DataSystem 易失、不可变、单对象单页、standard 和 exact。部分行读取不校验整页 SHA-256，要求整页验证时走原路径。与旧 `host_cache`、选区/区间/借用缓存、staged pipeline、auto、按需准备互斥，现场固定直接路径深度 1。注册失败、段长或版本不符，不能悄悄改走其他路径。没有引入跨进程共享行目录、自动升整页、全局硬件 QoS 或在线模型自调参。

## 5　效果与调参依据

以 HBM 缺行为分母。先对同一 reader 同一时段的累计计数取差，再计算比例。触发批次以非空 `gather_batch` 为单位，分层或分片调用时不要直接当成 token 步数。

| 关注点 | 字段和计算 |
|---|---|
| 数据命中 | `row_unique_hits / row_unique` 和 `row_unique_hit_bytes / row_unique_bytes`。按目标统计为 `row_hits / row_requests`，有扇出时另报 |
| 完全跳过冷读 | `row_full_hit_batches / row_batches`，另报 `row_partial_batches`。`read_host_cache_pages` 只表示某个请求项选中行全中，不保证整页常驻 |
| 流量收益 | 同一轨迹关闭缓存的远端总字节减去开启后的前台、额外回填和重试字节。staged READ 用 `pull_staged_bytes`，GPU READ 用 `pull_gpu_bytes`，后台用 `pull_fill_bytes`，B WRITE 从 B 提交及设备证据取数。`row_fill_bytes` 与后台填充有重叠，不能重复相加 |
| CPU 和显存成本 | `row_plan_ns`、`row_lookup_queue_ns`、`row_sdk_get_ns`、`row_sdk_copy_bytes`、`row_sdk_copy_release_ns`、`row_scatter_ns`、`row_background_ns`，配合前后台 CPU 和 CUDA event。并行时间不可直接相加 |
| 占用及污染 | `row_resident_pages`、`row_resident_slot_bytes`、`row_history_entries`、`row_protected`、`row_distant`、`row_evictions`、`row_pending_bytes`、`row_inflight`、`row_budget_skips`、`row_rate_skips` 和实际 pinned/RSS/MR |

**开发机证据。** [R4 轨迹重建](r9-row-history.md)只重放 51,205 个不可变历史缺行，不含 609 个新增行。64 KiB、保护 75% 时，首次和二次准入命中 11.05% 和 21.68%，完整批次均未全中。256 KiB 时分别为 76.92% 和 66.05%，全中 102 和 44 个批次，共 2,560 批。256 KiB 的离线整页二次准入模型有 80.45% 命中，但只有 78 个完整命中批次，即使未准入时按行读取仍需 15,592,448 B。行池首次准入的实现重放只需 3,025,920 B。整页数据是模型估算，不能混作实现的计时结果。

[RH2D 软件队列实验](../../onload_tests/r9_row_hot_probe.py)用 8 页 C4、128 步、80 KiB 主存，比较不缓存、整页后台、按行后台。[六组记录](r9-row-hot.jsonl)中，固定热行加移动冷行的直接 READ 为 1,046,528 B。整页组在复用距离限制下没有填充。行组命中 1,008/1,792，前台 457,856 B 加后台 4,672 B 共 462,528 B，少 55.8%。轮换行三组均为 598,016 B。每批等待后台是为了复现计数，不能据此估计真机 p99。

[Lab 回放](https://github.com/bitianyuan123/onload_tests/blob/a245a07dd860c41210969391c15a8b2e6a9c6aad/docs/compat/lab-row-cache.md)的 256 KiB 行池在 161 个分块中有 125 个全中，唯一行命中 95.14%，源字节从 8,254,256 降到 401,208。该组 CPU local-direct 的 p99 却由 629.3 µs 增至 1,370.1 µs，包含冷启动，单进程样本。应重点分离重排、首批建表、小池逐出和真实网络代价。

**验证边界。** 对 B089 和新版各运行共享套件，分别通过 1,093 项、跳过 19 项，vLLM 相关回归分别通过 434 项、2 项已知预期失败（draft layer worker stub）。[缓存测试](../../onload_tests/test_row_cache.py)覆盖混合命中、跨目标、重叠拒绝、配额、撤权、后台竞争、B WRITE 加 A READ 和排空异常。[对照校验](../../onload_tests/test_row_compare.py)核对不同路径计数。未运行真实 URMA、驱动、CUDA 及模型。用[现场任务](r9-pull-field.md)独立验收，只有等预算下总成本和尾延迟有可信改善才考虑启用。

```bash
python3 -B -m pytest -q onload_tests/test_row_cache.py onload_tests/test_row_compare.py onload_tests/test_r9_row_history.py
python3 -B -m onload_tests.r9_row_hot_probe | diff -u docs/compat/r9-row-hot.jsonl -
```
