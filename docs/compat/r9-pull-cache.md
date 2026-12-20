# R9 在 RH2D 服务期间用低优先级 READ 回填本机缓存

本页描述 `host_cache` 整页模式。[页内行缓存](r9-row-design.md)使用独立的 `row_cache` 配置，现场对照见[主线任务第 4.1 节](r9-pull-field.md)。

[现场任务](r9-pull-field.md) · [换入与放大口径](r9-decode-read.md) · [源端 SHM](r9-pull-shm.md) · [缓存实现](../../hisparse_onload/host_cache.py) · [调度实现](../../hisparse_onload/background_read.py)

## 需求与边界

A 的 HBM 只保存热行，A 的 DRAM 放有限的双注册槽，B 保存不可变对象。前台要在当前层补齐真实缺行。B 发起 WRITE 直达 A 的 HBM 时，A 的主存没有这份数据。A 发起 READ 直达自己的 GPU 时也一样。希望将反复访问的页异步放入 A 的 DRAM，供后续 HBM 淘汰后的再次访问复用。

每次回填都是一笔额外的 B DRAM → A DRAM 数据传输，计入总流量。这里不要求先证实 GPU 作为本地 READ 目的，B WRITE 直达 GPU 与 A READ 主存可先组合。若 A GPU 目的的地址映射、读完成、错误恢复或可见性缺一项，禁用 A READ GPU 组合。纯直通对照关闭 host_cache。混合组允许本地命中，冷读仍要求指定 RH2D 方式成功。

## 架构与时序

```mermaid
flowchart LR
  Q[HBM miss] --> L{A host hit}
  L -->|yes| C[pinned gather]
  L -->|no| R[GPU READ or B WRITE]
  C --> G[A HBM]
  R --> G
  R --> H[reuse history]
  H --> T[bounded hints]
  T --> P{idle + budget}
  P -->|no| X[defer or skip]
  P -->|yes| A[A READ from B]
  A --> S[registered DRAM slot]
  S --> V[visible + verified]
  V --> L
```

```mermaid
sequenceDiagram
    participant D as PageTransfer
    participant H as HostPageCache
    participant Q as READ fill queue
    participant B as B DRAM
    participant G as A GPU
    D->>H: foreground + observe(v)
    H-->>D: miss
    D->>G: RH2D(v, rows)
    G-->>D: ready
    opt repeated v
        D->>H: prefetch(v)
    end
    D->>H: foreground exit
    H->>Q: reserve slot + dispatch
    Q->>B: READ(v, full page)
    opt new demand during READ
        D->>H: observe(v)
        H-->>D: miss
        D->>G: RH2D(v, rows)
    end
    B-->>Q: payload to A DRAM
    Q->>H: completed + visible + digest
    D->>H: observe(v)
    H-->>D: pinned lease
    D->>G: selected rows
    G-->>D: event
    D->>H: release
```

图中的前台完成表示所有相关目标均可消费。后台整页数据经过 SDK 长度与摘要核验后才可见。后台限速和待填容量以实际整页字节计，前台继续使用精确选区。主动 READ 需要已授权且尚未失效的不可变源。仅允许已准备好的源通过本地导入表发出 H2H，新增页的准备与授权开销需独立记账。

## 接口与生命周期

| 入口 | 输入 | 处理 | 输出或失败 |
|---|---|---|---|
| `PageTransfer.gather_batch` | 同一请求的引用、源/目的布局、缺行对 | 使用 `foreground()` 保护整个批次。先查 A，命中经 pinned gather，未命中经指定 RH2D | 当前批的设备可见结果。空计划不产生填充 |
| `HostPageCache.observe` | scope、ref、热度门槛 | 按 scope 身份、key、size、digest、版本查表。同一前台调用内对同一对象的扇出只增加一次热度 | 已核验读租约，或是否达到填充门槛 |
| `HostPageCache.prefetch` | 当次已完成前台需求的候选 | 合并同版本重复项，拒绝单次访问、队列超限、窗口不足。只入队，暂不占用缓存槽 | 接受为候选不保证发起 DMA |
| `BackgroundRead._dispatch` | 已排队的页 | 所有前台退出后重新检查复用距离、令牌和源版本，向缓存预留一段空闲槽 | 一次只允许一页在途。令牌不足丢弃，等待未来真实访问 |
| `read_into_host_cache` | ref、已注册 slab、字节偏移 | SDK 固定读权限与窗口，向 `PullTransport` 的独立 fill 队列请求整页，等待 DMA 可见，核对摘要 | 核对成功且当前版本仍一致才发布。失败已排空则释放，完成未知则保留槽与注册并隔离 |
| `drain_background` | scope 与将要释放的引用 | 仅取消匹配的未发起候选，等待匹配的已发起操作 | 其他请求的无关排队和在途任务不参与此次等待，后续新到旧授权由 provider 拒绝 |
| `retire_ref / discard_scope / close` | 成员、请求或缓存 | 阻断新借用、取消排队、等待相关在途、退役版本，最后一个消费者释放才可复用 | 未确认排空时禁止注销与复用 |

只在 A 的缓存中保留整页，不为 token 逐一建立分布式元数据。缓存的身份按 scope 隔离，不把另一个请求的授权作为复用条件。用于共享前缀的同一公共 scope 可复用已核验的版本，仍需本次本地读取保护。

## 前台优先与容量控制

- 前台开始前增加每个缓存实例的活动计数，退出后减少。调度线程仅在计数为零时派发下一页，发送、等待和摘要校验均不持有缓存索引锁。没有为了等待令牌而轮询或睡眠的线程。前台失败时撤销该组尚未发起的候选。
- 低优先级在软件派发点生效。一个已取得派发资格的整页可能与随后到达的前台并发，不能抢占已提交的 WR。前台遇到正在填充的页照常发 RH2D，不能等待后台页完成。为了保证 H2H 和前台不会互等，现场 provider 应使用独立的队列、CQ 或明确的完成分派器，记录各自的信用和占用。共用交换链路时仍会争带宽。没有硬件 QoS 或固定时延保证。
- 每个实例只使用一个回填线程。每次按单调时钟补充令牌，最大额度为 `burst_bytes`，发一个整页扣一页令牌。任意时间段内，已准入的字节不超过初始突发额度加 `rate_bytes_per_sec × 秒数`。已有在途和本次新调度按不同区间分开核对。多个实例或多个进程时分摊总带宽预算，避免每个实例独享同一预算。
- 排队及在途受 `max_pending` 和 `max_pending_bytes` 限制，同时不得超过缓存容量和 SDK 窗口的一半。实际 slab 不随候选数增长。云端 CPU mock 无真实 CUDA 注册，现场需另计页对齐、注册配额、SDK 窗口、源 pin 和未排空退役区。
- 未指定 `reuse_window_bytes` 时，启用后台模式的默认值为缓存容量，原有其它缓存保持原默认值。距离按本 scope 所属缓存上累计的需求页字节估算，包括命中，单次 gather 的重复引用不重复计入。它是近似的访问距离，不等于精确 LRU 栈距离。超出窗口则重计热度。显式设为 0 可做无窗口反证。
- 完整观测口径包括前台访问、真实缺行、A 主存命中、后台填充、淘汰与重复读取。连续前台负载可能让后台长期得不到派发机会。先核实 `background_foreground_deferrals` 和 `background_queue_ns`，不要通过阻塞前台提供后台运行机会。

## 配置与验证

以下仅为增量配置片段。替换实际 `hisparse_onload.pull_transports` 入口名，保留部署所需的本地/远端 Worker、命名空间、足够大的窗口和 provider 参数。对于前台 WRITE，保留其已验收的 RH2D provider、队列与 owner 配置。对于前台 READ，将 `foreground` 改为 `read`，移除前台 WRITE provider，先验证 A UDMA 主动读取 B 的主存到本机 GPU。使用内存对象、exact + standard 及现有的授权接入。以下额度是现场起测示例。

```json
{
  "rh2d_mode": "required",
  "read_transport": {
    "foreground": "write",
    "provider": "site_pull"
  },
  "host_cache": {
    "capacity_bytes": 67108864,
    "fill_path": "dualreg",
    "allow_required_hits": true,
    "admission_hits": 2,
    "group_lookahead": false,
    "prefetch_workers": 1,
    "fill_workers": 1,
    "fill_cq_mode": "serial",
    "max_pending": 4,
    "background_read": {
      "rate_bytes_per_sec": 67108864,
      "burst_bytes": 1048576,
      "max_pending_bytes": 2097152,
      "min_observations": 2
    }
  }
}
```

`admission_hits` 决定框架何时提出候选，`min_observations` 是后台在入队和派发的独立下限，两者取较严的门槛。突发、待填和缓存容量均须容纳至少一页，窗口至少两页，实际以最大角色对象大小为准。配置不满足容量时只跳过回填。

### 开发机的反证实验

```bash
python3 -B -m pytest -q onload_tests/test_background_read.py onload_tests/test_cache_overlap.py
python3 -B -m onload_tests.r9_background_probe
```

[探针](../../onload_tests/r9_background_probe.py)运行真实缓存策略与 SDK 注册槽校验逻辑。采用内存模拟 provider，前台流量按逐步有效行计算，后台按实际模拟填充汇总。每步刻意留出足以完成回填的空闲期，便于解释因果关系。未测量真实链路流量、GPU 时延或 UB 带宽。[逐组原始结果](r9-pull-cache-cpu.jsonl)使用两页容量，每步取 C4 一行 584 B，每页 37,440 B。

| 轨迹 | 本机命中 | 整页回填 | 无缓存 B | 含回填 B |
|---|---:|---:|---:|---:|
| 16 步、单热页 | 14 | 1 | 9,344 | 38,608 |
| 128 步、单热页 | 126 | 1 | 74,752 | 38,608 |
| 128 步、每次新页 | 0 | 0 | 74,752 | 74,752 |
| 128 步、8 页轮换、关闭窗口 | 16 | 55 | 74,752 | 2,124,608 |
| 128 步、8 页轮换、窗口 2 页 | 0 | 0 | 74,752 | 74,752 |

一页额外回填要节省总有效载荷，后续命中减少的前台传输必须超过该页大小。C4 每次只省 584 B 至少需要后续 65 次命中，16 步例子的高命中率反而增加流量。前台时延改善与 UB 节约是两个指标。量小、高扇出、低复用或缓存小于工作集时先比较纯直通与小预算策略。

### 现场配对

1. 先验单独的 A READ 主存和已注册 DRAM 槽，再验 B WRITE 直达 GPU。对于 GPU READ 未通过的环境，只跑前台 WRITE 组合。每条前台路径分别对照纯直通与混合，保持源、目标、写回、端口及热槽一致。
2. 正确性组覆盖空缺行、同批扇出、重复热点、浅窗口、跨代次、排队时取消、传输中退役、错误长度、坏摘要及完成未知。模拟失联必须隔离未知地址。先核对无等待读与原始轨迹结果一致，再跑多请求并发。
3. 性能组改变缓存/工作集比例 1/32、1/8、1/2，门槛 2/4/8，按同包长、同并发独立基线的 1%、5%、10% 分配后台带宽。先固定其余变量逐一筛选，再复核候选组合。报告前台 p50/p99、吞吐、CPU、后台带宽、队列深度、等待和注册峰值。在模型阶段禁止每步调用 `wait_prefetch`。
4. 统计 `background_offered/coalesced/dispatched/requested_bytes`、`background_foreground_deferrals/foreground_overlaps`、`background_budget_bypasses/rate_bypasses/stale_bypasses`、`background_queue_ns/service_ns`、`prefetch_cancelled/failures/useful_hits/wasted_bytes` 和逐端口成功字节，斜线后各项沿用对应前缀。标注队列时间只统计实际发起的页。提交失败、派发异常、已排空错误、未知完成分别计数。
5. 用 `W_front + W_fill + W_retry` 对照无后台的同一轨迹。命中字节按真正减少的前台源或目标 WR 计算，`prefetch_useful_bytes` 表示首次消费整页的容量，不能替代节省量。若共享端口使 p99 劣化，先减少突发和速率、提高门槛，再验证独立口。没有独立收益时关闭此项，保留反证和补丁。
