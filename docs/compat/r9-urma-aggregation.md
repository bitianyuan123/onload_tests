# R9 精准读取的两级 URMA 聚合

> 本文记录此前的 provider 和 bonding 方案。当前 R9 的 DS 原生 packed Get 已支持显式独立多设备，无需改 UMDK。请先读[原生多口实现](r9-native-rails.md)和[短测](r9-fast-field.md)。

[B089 移植与独立 UDMA 对照](r9-b089-bond.md) · [现场完整任务](r9-lease-field.md) · [READ 与 WRITE 的边界](r9-direct-read-design.md) · [对象、区间与校验](r9-exact-reads.md) · [18 组本地计数](r9-aggregation-counts.jsonl)

原始 B089 的拆链说明适用于发行版。后续的[可选移植补丁](../../compat/umdk-b089/0001-bond-rw-list.patch)仅在显式开启的合格多设备 Jetty 上改变这一行为。独立连接也可在 WRITE 和 READ 显式设置 `batch_routing="contiguous"`。

## 需求分析

目标是减少每步每层从确定 HBM 缺行到 attention 可消费的固定开销。约束包括不读取间隙，不扩大授权，不多保留整页，已完成的字节才允许消费。评估以等价输出的持续 decode p99、A/B CPU、内存峰值和吞吐为准。单次 post 用时只用于定位。

**结论。** 在普通物理 UDMA SQ 上，多个 WR 串成一个 list，能摊薄提交锁、设备写屏障和通知。WQE 仍逐条构造，硬件仍看到多个工作请求。多个 SGE 在同一 WR 内则有机会减少 WQE、WR 和完成数。二者可以同时使用，都允许直接引用已注册的内存。稀疏地址位于哪一端，决定了 SGE 能否发挥作用。单 WR 的直接投递、bonding 拆链、队深和 CPU 组装开销都可能改变胜负。

| 操作 | 本地可离散的一侧 | 远端必须连续的一侧 | 最常见的拆分条件 |
|---|---|---|---|
| B WRITE → A DRAM 或 GPU | B 已注册的源 SGE，可以来自不同对象 | A 同一目标授权内的一段 | 热槽有洞、换连接、超过长度或 SGE 上限 |
| A READ ← B DRAM | A 已注册的目的 SGE | B 同一导入源段的一段 | B 行不连续、value 与 scale 分离、跨注册段 |
| WR list | 每个 WR 仍遵循上一行的约束 | 相邻 WR 允许指向不同远端地址 | 连接、队列、信用、单链描述符预算 |
| CQ 批量 poll | 一次取多个已到达的 CQE | 不改变源或目的布局 | 未到达的完成、CQ 容量、轮询预算 |

### 现场证据和待验证问题

- R4 的 `review/runs.jsonl`，`matrix=1,run=1,round=check,arm=required`。`transfer.read_rh2d_pages=28951`，`rails.device.rail_0` 记录 13,233,408 B、46,871 WR、51,368 SGE、28,951 个 CQ 批。约 457 B/页次、1.62 WR/页次、1.096 SGE/WR。页次包含重复访问，不能据此推出不同对象数或每 WR 一次门铃。应先扩大同一批内可一起规划的范围。
- 现场 RH2D 交付 v2 的 `10_urma/00_usage_perf_summary.md` 第 348–374 行及 `patches/userspace/ubgpu_urma_writer.c` 第 2110–2167 行。所谓 32/64 条投递是循环逐次调用 post 后集中 poll，包含休眠。它验证了在途与回收行为，未隔离链表提交收益。1 MiB 连续大包的 SGE 对照也不能预测几百字节离散段的表现。历史设备直写证明的是 B 发 WRITE 到 A GPU，A 发 READ 到本地 GPU 仍需验证。
- 无同步元数据等待只对已准入、授权仍有效且所需源已固定的批成立。A READ 可在本地检查代次并直接 post。B WRITE 在 B 元数据和租约全热时仍有 A 发往 B 的缺行与目的授权请求。普通 staged 的位置提示命中可免目录查询，仍可能有 A Worker Get 和 B 取数。未命中、撤销、续约、迁移和冷注册费用单列。

## 从源码看固定开销

对照 B089 配套源码和 UMDK `cc31636d34bd4c5e443e6f2400d9104eeef44062`。前者 `udma_u_jfs.c` 的 SHA-256 为 `ce9b81915411febd57eb16dc8ea56f6a23a57ed0a784a673043204a7e14ee079`。下表路径相对 `src/urma`。DataSystem 分支名不能替代现场实际加载的 liburma、provider 和内核驱动版本。

| 源码 | B089 对照行 | cc31636d 对照行 | 解释 |
|---|---:|---:|---|
| `lib/urma/core/urma_dp_api.c`、`hw/udma/udma_u_jetty.c` | 360–376、462–476 | 360–376、481–495 | `urma_post_jetty_send_wr` 经过 provider 操作表转发到 SQ |
| `hw/udma/udma_u_jfs.c` | 907–946 | 1090–1130 | `udma_u_post_sq_wr` 可选取一次 SQ 自旋锁，沿 `next` 调用 `udma_u_post_one_wr`，非空接受前缀执行一次设备写屏障并选择通知方式 |
| `hw/udma/udma_u_jfs.h`、`udma_u_common.h` | 81–86、272–273 | 93–103、310–311 | 普通非 inline WQE 的控制区、段长、BB 和屏障定义，普通 SQ 门铃写入 producer index |
| `hw/udma/udma_u_jfs.c` | 379–429、512–611 | 461–511、596–720 | WRITE 固定一个远端 dst，READ 固定一个远端 src，遍历本地列表。inline 分支会拷贝数据 |
| `hw/udma/udma_u_jfc.c` | 632–688、723–769 | 758–814、849–895 | 逐 CQE 检查、读屏障及解析，批量取回可摊薄调用与 CQ 消费位置更新 |
| `lib/urma/bond/bondp_datapath.c` | 233–387 | 1029–1035、1125–1135、1177–1203 | 单设备上下文与多设备上下文走不同逻辑，必须下探物理 provider |

```mermaid
flowchart LR
  P[post list] --> Q{provider}
  Q -->|UDMA| S[SQ]
  Q -->|B089 multi| F[for each WR] --> S
  Q -->|cc31636d multi| G[rebuild list] --> S
  S --> L[lock if needed] --> W[WQE loop] --> B[store barrier]
  B --> D{dispatch}
  D -->|normal| N[PI doorbell]
  D -->|eligible single| X[direct WQE]
  D -->|bypass| Y[defer]
  N --> C[completions]
  X --> C
```

1. **提交成本。** ARM64 普通路径在已接受的 WQE 后执行设备可见性屏障，随后更新 SQ。`lock_free` 省去锁，单条在适合的队列状态和能力下可直接写 WQE，新版还有 multi-BB 和延迟通知分支。直接投递描述符与 inline 复制 KV 是两个独立选择。盲目拉长链可能失去单条快路径，或推迟第一条发出。不得把 API 次数换算成硬件门铃、DMA 事务或总线包数。
2. **描述符成本。** 普通非 inline READ/WRITE 的每个 WR 按 `ceil((48 + 16 × local_sge) / 64)` 估算 WQEBB。1、2–5、6–9、10–13 段分别占 1、2、3、4 BB。设备的 `max_sge`、最大字节、SQ 余量和操作类型另有限制。READ 至多 6 个本地目的段。本轮 DS 和微基准限制普通 WRITE 至多 13，通用 ABI 接受更大值并不授权绕过设备上限。举例，四个独立 1-SGE WR 合成一个 4-SGE WR，普通描述符从 4 BB 降至 2 BB。仅用一条四 WR 链仍是 4 BB。
3. **bonding 版本差异。** B089 多设备路径在每个 WR 上分别加锁、保存和下发，`bondp_datapath_convert.c:46–60,75–84` 复制描述符并断开 next。单设备分支可保留链。新版普通多设备路径能重组下层链，仍受调度、重试和实际选路影响。`is_single_dev_mode` 看上下文，单个活跃口不能证明当前是单设备模式。每组记录逻辑 post、下层 post、SQ 通知分支、口流量和重试。无法探测时记未知。
4. **完成成本。** 当前每 WR 请求完成。增大 CQ 批量减少 poll 调用，不能消除对应 CQE。只给尾 WR 请求完成要求已证实的顺序、错误归属、部分提交与重启排空保证。当前保留逐 WR 完成，禁止用无完成 WR 直接释放租约。

粗略将每批 CPU 开销拆为 `查表与权限 + 区间规划 + 绑定 + N_sge × 描述符 + N_wr × WQE + N_lower_post × 提交 + N_cqe × 解析 + N_poll × 轮询 + 实际复制`。各项会并行或嵌套，不能直接相加为墙钟 p99。硬件执行还包含取描述符、地址转换、分散读写、链路、PCIe、GPU 可见性及排队。判断固定开销时，在固定有效字节、地址、队深下先改链长，再改 SGE，最后单独改变轮询和并发。

## 实现思路和场景

按页保留对象身份，按真实 miss 计算字节并集，按硬件约束形成 WR，按队列信用串联 list。分开管理对象、区间、WR、提交和完成。源与目标二者都连续时可以直接延长一段。只在本地离散时优先使用 SGE。远端有间隙时切 WR，不读取间隙来凑大包。跨连接各用独立 SQ 和 CQ。

```text
C4, row i  →  value[576*i,576*i+576)  +  scale[36864+8*i,36864+8*i+8)
B DRAM         V0      V7       S0     S7       (4 intervals)
A compact     [V0 S0 V7 S7]                    (1168 B)
B WRITE        src=[V0,S0,V7,S7]  →  dst=[0,1168)        1 WR, 4 SGE
A READ         src=V0/S0/V7/S7    →  dst=0/576/584/1160   4 WR, 1 list
A strided     [V0 S0] ... [V7 S7]               (gap untouched)
B WRITE        [V0,S0] / [V7,S7] →  2 separate dst       2 WR, 1 list
```

示例假设相同队列、充足信用、无额外长度限制。紧凑目的只有在消费算子接受该布局时才能直接写入。把不连续的最终热槽改成连续中间区会引入二次 scatter，必须计入总时间。双注册窗口能避免 A 端额外 CPU 搬移，staged 仍有 H2D。B 从 SDK 得到的视图可能已经物化或复制，`owner_pack_bytes=0` 只排除本次额外打包。

```mermaid
sequenceDiagram
  participant A as A / planner
  participant B as B / owner
  participant U as UDMA
  participant G as A / consumer
  A->>B: admit(refs, scope, generation)
  B-->>A: handles or read-only grants
  loop step × layer
    A->>A: resident filter → spans
    alt READ / live registration
      A->>U: list(remote runs, local dst SGE)
    else WRITE
      A->>B: grant + handle + exact spans
      B->>B: permit → lease → vector or pack
      B->>U: list(local src SGE, remote runs)
    end
    U-->>A: READ CQE or WRITE receipt via B
    A->>G: visibility fence → consume
  end
  A->>B: retire → revoke → drain
```

WRITE 的硬件 CQE 在 B，B 核对后才能返回回执。READ 的硬件 CQE 在 A。A 端 CPU 不读取真实 GPU 数据作生产路径的同步确认，现场探针的快照只用于独立验证。

## 实现设计与接口

### B WRITE 的跨对象聚合

[规划](../../hisparse_onload/owner_aggregation.py) · [会话协议](../../hisparse_onload/owner_gather.py) · [授权与注册](../../hisparse_onload/registered_transport.py) · [原生队列](../../hisparse_onload/urma_owner.py)

| 调用点 | 输入字段 | 处理 | 输出与下游约束 |
|---|---|---|---|
| A `MultiRailProvider` | `device_gather_limit=1..64`，`owner_aggregation`，连接与各自限额 | 批量检查身份、范围、目的不重叠，按 rail 和目标偏移稳定排列，先用原始源偏移规划 | `version=4,compact,aggregation,integrity,read_policy,call,grant,destination_bytes,entries`。短编号附 `binding_tag` |
| B `OwnerGatherService` | 全身份 `(key,size,digest,spans,rails)` 或 `(number,spans,rails)` | 只接受已建立的 `OwnerMetadata`，比对协议与授权，重建计划、校验领取的目标和本地源，借用缓存，冷项仍走 SDK | 每个 entry 对应一个带 permit 的源和可选 `RangeMap`。无匹配能力就失败 |
| `Batch.materialize` | `(rail,dst,source_index,object_offset,length)`，有效视图 | 按 mapping 把对象偏移转为紧凑视图偏移，逐段验界。vector 保留索引，pack 复制本批实际要求的段 | vector 的 SGE 为 `((index,local_offset),length)`。pack 为 `(scratch_offset,length)`，远端目标间隙不变 |
| `register_vector(views,descriptor,rails=...)` | 有序只读连续视图元组，同一批目的授权 | 现场复用已有注册切片，返回 `OwnerRegistration`。同一 rail 的所有 capsule 共享同一 lane、目的切片指针和 Jetty ID | `bindings[rail]=tuple(capsule,...)`，顺序及每个源大小须对应 views。单源及 pack 走 `register_slices` |
| `hso_urma_post_vector_chain` | 每个源 SGE 一个源切片，按 WR 给出 dst、长度段数、ID | 整链预检上下文、权限、地址边界与总数，再按 SQ 交给 provider | 接受前缀、原生状态、逐 WR 完成。按连接匹配 ID、字节和状态 |
| A 检查回执 | `owner_{original_wrs,vector_wrs,pack_bytes,post_calls,chain_calls,assemble_ns}`、每条连接的实际计数 | 校验签名、预期 WR/SGE/字节、提交次数范围和可见性 | 全部成功才释放目的并允许消费。`owner_assemble_ns` 包含在 `owner_acquire_ns` 内 |

A 的 `rh2d_multirail.owner_aggregation` 和 B 的 `OwnerGatherService(owner_aggregation=...)` 传相同字典。未设置保留 v1–v3。A 的 `device_gather_limit` 与 B 的 `batch_limit`、完整性策略、读取策略、WR 上限及设备能力须对齐。启用 v4 并不自动启用短编号、预借或跨请求共享。一个服务实例的批次串行排空，多连接可并发。多实例独立预算、独立完成队列。

| 策略字典 | 何时使用 | 成本与限制 |
|---|---|---|
| `{"mode":"vector"}` | 首选对照。目标连续就合并源 SGE，目标离散就串 WR | 无新增 KV 打包，需向量注册器。保持所有源到完成 |
| `{"mode":"pack","pack_bytes":65536}` | 单独测复制能否换来更低时延 | 每服务预留可复用工作区。超预算拒绝。受远端目标间隙约束，仍可有多个 WR |
| `{"mode":"adaptive","pack_bytes":65536,"min_saved_wrs":2}` | 已测得小数据复制有收益后再启用 | 同时计算 vector 和可打包 WR 数，预算内且至少节省指定数量才复制，否则选 vector。阈值是实验参数，未内置设备最优值 |

`pack_bytes` 最大 64 MiB，计入服务内存和实际锁页量。工作区由服务持有，注册器须保证它在 DMA 完成前地址稳定，并按真实注册方式核算注册/解除成本。临时换页、先复制到隔离区及每批重新注册均需单列。仅因少几个 SGE 就复制，可能同时恶化 CPU 和 p99。

### A 主动 READ

[会话](../../hisparse_onload/urma_pull.py) · [绑定](../../hisparse_onload/urma_read_queue.py) · [两方向原生提交](../../hisparse_onload/native/urma_writes.c)

- 单源继续传 `source_bytes=n` 和三元组。多源传 `source_bytes=(n0,n1,...)` 与 `session.read([(source_index,src_offset,dst_offset,n),...],generation=g)`。每条连接按相同对象顺序提供 1–64 个独立只读导入切片，与同一个本地目的绑定。`g` 是现场会话对整组的有效代次，必须关联每个独立 export 的 handle、generation、截止时间和撤销状态。换组前先排空。现有 `OwnerReadExports.issue` 仍逐对象授权，未实现自动分布式组租约。
- 本地规划对不同源之间插入一个虚拟字节以禁止跨注册合并，发起前还原为真实对象索引和段内偏移。虚拟字节不传输。`hso_urma_post_read_vector_chain` 每个 WR 选择一个远端源，多个目的 SGE 按本地顺序散写。分散的 B 源不能合并成一个 READ 的本地 SGE。由 `is_live(g)` 在 A 本地检查整组，硬件授权和撤销仍由现场实现。默认 `required` 保持 B WRITE。
- `post_chain=1..32`、单链合计不超过 256 个本地 SGE，`cq_batch=1..64`、`spin_polls=0..64`，取实际能力与信用的更小值。生产队列以有限次 poll 配合可避免丢唤醒的等待为主。显式传 `stats=OwnerQueueStats()` 时可用 `session.queue_stats()` 读取未关闭组的计数。已释放组的总计进入 `stats.snapshot()`，不要重复求和。诊断计数关闭后另测正式轮。

### DataSystem staged

B089 `94154df56` 和主线 `b2f7851a1` 的 `src/datasystem/worker/object_cache/packed_gather.h` 与 `worker_worker_oc_service_impl.cpp` 在 B Worker 的 packed DMA 分支生效，`common/rdma/urma_manager.cpp` 构造 WR list。不改变客户端对象键、元数据或区间 wire 格式。两端重新构建配套二进制，避免混用内部 C++ 结构。

| B Worker 启动参数 | 默认 | 效果 |
|---|---:|---|
| `--hisparse_packed_sge` | 13 | 每 WRITE 的本地段上限 1–13，按设备能力下调 |
| `--hisparse_packed_chain` | 20 | 每次 post 至多 1–32 WR，输入段上限为 `min(256,sge×chain)`，同时受每 WR 字节上限约束 |
| `--hisparse_packed_merge` | 0 | 0 沿用版本原行为，B089 在 WR 内按相邻地址折叠，主线无该折叠。1 禁止折叠。2 在分 WR 前先折叠同一对象、同一注册和同一芯片的严格相邻段 |

`AppendGatherSpan → SubmitGatherBatches → UrmaGatherWrite(..., blocking=true)`。设备 WR 字节限制不足时拆分，保持原顺序与目标偏移。每个子批有独立等待，缩短链可能增加同步次数。不能把这项实验等同于固定队深的纯 post 实验。`VLOG(1)` 开启时 [r9_packed_trace](../../onload_tests/r9_packed_trace.py) 按 trace 联结提交数、实际 WR/SGE/字节与源端报告。旧日志只能核对已有字段。`dma=0` 的普通复制组不能当作 URMA 组。


## 详细设计、故障和验收

```mermaid
stateDiagram-v2
  [*] --> Authorized
  Authorized --> Planned: validate spans and limits
  Planned --> Bound: pin all sources and target
  Bound --> Posted: accepted prefix
  Posted --> Draining: rejected tail
  Posted --> Completed: all WR IDs match
  Completed --> Visible: visibility fence
  Visible --> Released: consumer fence
  Draining --> Failed: drain confirmed
  Posted --> Quarantined: timeout or unknown
  Draining --> Quarantined: uncertain
  Quarantined --> Failed: proven revoke and drain
  Released --> [*]
  Failed --> [*]
```

- 原生链在任何 WR 提交前校验整链。失败时只有指向本链的 `bad_wr` 且返回失败才可确定拒绝起点。非空前缀可能已经写入。只排空已接受部分且整批失败，禁止部分消费。未知指针、成功与坏指针同时出现、迟到/重复完成或确认丢失，按不确定处理。DataSystem 两分支沿用各自事件与迟到完成管理，主线的矛盾返回也按全链可能已发处理。服务无法证明安全时保留源租约、注册、工作区和目标，停用该会话。
- 测试要覆盖 prime 后无 Worker Get、版本撤销、部分提交、限额不符、绑定失败、失联、乱序、重复和跨队列串扰。专门用非连续热槽、独立源、跨注册相邻地址和带毒间隙验证没有越权合并。对 C4 的单页 64 行，整页 37,440 B 含 64 B 尾部填充。有效 584 B/行，mask、padding 和重复扇出分别核算。
- 生产选择顺序为先消除真正的同步冷查，再减少 WR 和小批完成，最后用固定队深比较链长。若瓶颈在 B 的控制请求，优先验证 A READ 或将多个对象合为一个授权批。若 SGE 已能保持零拷贝，就先用 vector。若目标离散且 list 无收益，pack 通常也无法合并目标，先验证热槽分配或消费端可接受的紧凑布局。只有预算内复制确实能减少 WR，且包含复制和可见性在内的 p99、CPU、容量和长尾通过配对复验，才启用 adaptive。不同驱动、拓扑与负载分别持有配置，切换时先排空。

### 开发机验证

本次代码为 onload_tests `bae256a`、DataSystem B089 `94154df56`、主线 `b2f7851a1`。无 UB 和 GPU。测试结果只说明逻辑、ABI、编译与模拟队列行为。

| 范围 | 结果 |
|---|---|
| 通用协议、B089 SDK、主线 SDK 分开跑 `onload_tests` | 每组 973 项通过，754 个子测试通过，19 项跳过，1 个 vLLM 版本告警。跳过项依赖 CUDA 或 Mooncake 独立 TCP 环境 |
| 两份 DataSystem 的 packed intervals 与 owner hints | 各 26 项 C++ 测试通过。两份 Worker 和 URMA manager 以配套头文件交叉编译 AArch64 Neoverse N2 对象。本次未重建完整发行包或进行两机部署 |
| 原生数据面 | 链接 AArch64 共享库，检查 WRITE/READ 两个向量接口和 `hso_urma_post_probe` 导出。配套官方头文件的专项回归 116 项通过，87 个子测试通过。CPU fixture 逐字节比对、核对保护区、提交、乱序和故障 |
| B WRITE | 4 个对象共 16 B，2 SGE/WR，温热批 0 个 B Get、1 次授权请求、1 次绑定、2 WR、1 次 post，新增打包 0 B。SGE=1 时 adaptive 在连续目的上从 4 减到 1 WR，复制 16 B。目标有洞时保留 4 WR，复制 0 B |
| A READ | 同一目的绑定 2 个只读源，8 B 分成 4 段，3 WR 一次提交，3 个匹配完成。非法索引、源越界、目的重叠在提交前拒绝 |

[计数原始记录](r9-aggregation-counts.jsonl) 使用 [C 队列替身](../../onload_tests/test_urma_writes.c) 与 [原生测试入口](../../onload_tests/test_urma_post_probe.py)。READ 与 WRITE 各 9 组，每组两轮预热、100 轮统计，每轮 96 × 584 B，间隙 64 B，深度和单次 CQ 回收上限均为 8。下表每行是单方向总计。该替身总能立即返回完成，poll 次数不可外推到现场。

| SGE/WR | WR/list | 有效 B | 本地段 | WR | post 调用 | CQE | poll |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 5,606,400 | 9,600 | 9,600 | 9,600 | 9,600 | 1,200 |
| 1 | 8 | 5,606,400 | 9,600 | 9,600 | 1,200 | 9,600 | 1,200 |
| 4 | 1 | 5,606,400 | 9,600 | 2,400 | 2,400 | 2,400 | 300 |
| 4 | 8 | 5,606,400 | 9,600 | 2,400 | 300 | 2,400 | 300 |

现场任务中的两套 C4 示例矩阵在开发机分别生成 26 和 208 个配置。使用测试替身每组缩短为 2 次预热、5 次采样、3 轮，完成 78 和 624 次执行及配对汇总。只验证实验流程，不用于硬件性能比较。

微基准 [C 端](../../hisparse_onload/native/urma_post_probe.c) 在每个窗口先按指定链长投递，再回收整个窗口。`submit_ns` 包含 C 层预检、原生 WR 构造和提交，`total_ns` 截至窗口 CQE 核对。两者差值 `completion_wait_ns` 是未被提交遮蔽的剩余等待与解析。外层区间生成、reset、额外可见性确认和快照不计入。READ 用连续 B 源和离散 A 目标，WRITE 用离散 B 源和连续 A 目标。方向间的业务比较用 [相同 C4 缺行轨迹](../../onload_tests/r9_aggregation_sweep.py)，其中 `session_*_ns` 包括会话调用内的控制请求和可见性。最终决策再看完整模型回放，三种分母分别汇报。
