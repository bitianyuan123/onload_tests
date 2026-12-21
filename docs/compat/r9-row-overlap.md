# R9 混合 RH2D 的冷热行并行搬移

[行池设计](r9-row-design.md) · [行计划与提交](../../hisparse_onload/row_io.py) · [排空和生命周期](../../hisparse_onload/row_cache.py) · [回归测试](../../onload_tests/test_row_overlap.py)

## 目标与边界

旧混合路径先等冷行直通完成，再从 A 的 pinned 行池执行热行 CUDA gather，并等事件。数据依赖仅要求本步 attention 在两组目的都可用之后开始。新增的顺序允许 GPU 热行拷贝与 CPU 构造冷请求、远端控制和实际传输重叠，收益可能受共享 PCIe、驱动全局同步或双写隔离开销抵消。该优化不改变准入、后台 H2H 回填、冷读字节、WR 数或缓存命中率，也不能解释纯 CPU 回放的慢样本。

本页的 GPU 目的并行参数 `overlap_granule_bytes` 仅用于 R9 的 `write-rows` 和 `pull-gpu-rows`。要求现有的 required、standard、exact、易失对象、行级后台 READ 和 eager CUDA。保留原路径作为默认。staged 传该参数的非零值报错，其主存槽并行使用独立的 [staged_overlap_granule_bytes](r9-row-engine.md)，纯直通没有行池参数。纯冷、纯热继续走原来的一个操作。

## 同一步执行与失败

```mermaid
sequenceDiagram
    participant C as RowCache
    participant S as CUDA side
    participant R as RH2D
    C->>C: guard + split + bounds
    C->>S: wait_stream(consumer)
    C->>S: gather(hits) + event
    C->>R: B WRITE / A READ(cold)
    R-->>C: completion + visibility
    C->>S: event.synchronize()
    S-->>C: complete
    C->>C: offer + revalidate
```

1. `row_io.plan` 先按真实 GPU 目的区间验证所有请求项，任何字节重叠均拒绝。对不同 tensor view 使用绝对地址比较；provider 还须保证不存在不同虚拟地址指向同一物理目的的别名。命中行由 `slot → consumers[(item,j)]` 形成热 gather，冷计划只保留未命中行。
2. 在混合模式的读配置中设置 `row_cache.overlap_granule_bytes`。默认 0 表示串行。正值为现场 provider 和设备已验证 CUDA 与 UDMA 可并发写入的最小独立区域，必须是 2 的幂，以绝对地址对齐。只有在两方都确认任意不重叠字节可并发写时才允许取 1。禁止凭 CPU cacheline 或网络 SGE 对齐猜测此值。若 provider 仅保证整个目标张量独占，保持 0。
3. 每个段按目标布局确定首末粒度单元。前一步已排除字节重叠，因此不同段共享的粒度单元一定在段的边界。若某单元同时被冷热行使用，整批走原串行顺序。例如 C4 的 value 可以相距很远，但第 0、2 行的 scale 仍可能同属 128 B 单元。独立流不可用时也保留串行。以上仅改变提交顺序，冷行仍按原直通方向传输。
4. 每个 reader 的串行前台复用一个 CUDA 侧流。先等待调用方流上既有的生产或覆写操作，随后异步提交 pinned H2D 或 UVA gather。原有 B WRITE 或 A GPU READ 仍使用调用方流，遵守原 provider 的目的复用与可见性协议。不加 CPU 投递线程，不在跨流之间插入全设备同步。CUDA Graph 捕获时拒绝执行。
5. 冷路径抛异常也必须等待已发热行事件。热行确认完成后检查已提交的计划字节。该数字由软件统计，数据正确性仍需实际消费验证。任何一边无法确认排空，都保留目标、guard 和行池并隔离会话。全部完成后才允许提交后续缓存提示和返回。任何失败都禁止该批进入 attention。

## 现场验收

先单测原启动流程、GPU 热行独立写、直通冷行独立写和实际映射的并发写。用交替毒值、地址关联数据、C4 value 与 scale、非默认流、边界、跨 view 切片、目标复用和单边失败覆盖两种顺序。若映射或流语义未通过，关闭并行并继续其他路线。通过后，对同一组私有 JSON 只调整 `row_cache.overlap_granule_bytes`，保持其余参数、复用轨迹、GPU 时钟和 CPU 亲和性一致。先运行下列用例，再执行主线任务中带 `sticky` 的同路线配对和持续 decode 对比。

```bash
python3 -B -m pytest -q -rs onload_tests/test_row_overlap.py onload_tests/test_row_cache.py onload_tests/test_row_compare.py
```

| 字段 | 口径 |
|---|---|
| `row_partial_batches`、`row_overlap_batches` | 混合候选数、实际异步提交后再完成冷请求的批次数。后者不能证明硬件传输确实重叠 |
| `row_overlap_conflicts`、`row_overlap_conflict_ns` | 目的粒度冲突导致串行的批次数和判定时间 |
| `row_overlap_cpu_skips`、`row_overlap_stream_skips` | CPU 目的、流复用冲突导致跳过 |
| `row_overlap_prepare_ns`、`host_cache_submit_ns` | 校验与流依赖、热行算子准备和提交的主机时间 |
| `row_overlap_cold_ns`、`host_cache_drain_release_ns` | 从热行提交到冷路径返回的主机区间，及之后等待热行事件的剩余开销 |
| `row_overlap_wall_ns` | 从混合调度到冷热都完成的墙钟时间，不包含之前的行查找及之后的提示和复核 |
| `row_scatter_ns` | 并行时计热提交和剩余等待，不重复累计中间冷路径。与混合墙钟区间不能直接相加 |

前述时间均为调用线程上的分段测量。主机提交和等待字段也会包含全热或串行回退的样本，应对混合批按步取差单列。独立诊断轮需把 CUDA event 或 GPU 时间线与 post、CQE、对端回执和可见性按请求关联，再判断真实 DMA 重叠、PCIe 争用与全局屏障。对照串行与并行的端到端 p99、CPU、吞吐和总字节，在混合批占比低、规模太小或 p99 回退时关闭。开发机的 CPU 链路和模拟事件只证明时序、计数和失败边界。带 CUDA 的独立回归仅模拟冷写，真实 UDMA 消费仍需双机验收。
