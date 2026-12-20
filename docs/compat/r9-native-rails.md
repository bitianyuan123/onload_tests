# R9 原生多设备 URMA 换入设计

[128 步持续换入分析](r9-decode-read.md) · [现场任务](r9-lease-field.md) · [R5 进度和 R9 短测](r9-fast-field.md) · [验证记录](r9-native-checks.txt) · [WR 与 SGE](r9-urma-aggregation.md) · [可选 bonding 对照](r9-b089-bond.md)

## 需求与结论

同一台 B 上的不可变 KV 页可由多个 UDMA 设备访问。要求一批真实 miss 仍按 owner 合并查询、固定对象和管理目的窗口，能够在多个独立设备上并发写，保留小批单口和既有协议。部署只需物理设备和匹配版本的原厂 URMA 栈。无需给 UMDK 打补丁。多口收益取决于数据面在关键路径中的占比、目标内存和 PCIe 余量。当前只验证软件语义，不预设带宽或 p99 收益。

| 路径 | 改造前 | 本轮 | 保留的成本 |
|---|---|---|---|
| DS 原生 staged 的远端 packed Get | B089 选一个设备。主线按序尝试候选，首个成功就停止。一个 gather 使用一个 Jetty | 两版各 1–4 个显式设备，共用一批请求和 A 的连续窗口，各口独立提交与完成 | A 的 SDK 取数与可能的物化、H2D、控制 RPC、冷页校验 |
| R9 required 的 RH2D | B 的 OwnerGatherService 已支持多口、跨对象 SGE 与 WR list。旧 vector 会为各口绑定整个源集合 | 保留 v4 线协议，按实际用到的源绑定，按链轮换，B 通过原生 URMA WRITE 直写 A 已授权的 GPU 区间 | 授权、B 本地取源、控制请求、设备可见性，现场注册与导出组件 |
| DS 通用对象 Get、内置 RemoteH2DManager/NPU、A 主动 READ | 有各自的设备与完成约束 | 不改这些数据路径。显式设备时普通流量仍使用主口 | 不能将 Worker 的多口开关视为上述路径的开关 |

两个版本的 `WorkerWorkerOCServiceImpl::BatchGetObjectRemoteImpl` 先检查 `read_interval_counts_size()`，有区间时直接进入 `ReadPackedSources`。普通对象批处理的 `PrepareBatchRh2dContext` 受 `USE_NPU`、开关和 `comm_id` 约束。通过这条分支无法给 R9 的 CUDA 目标注册或提供可见性保证。

**接口边界。** 两条换入路径共用页身份、精确区间、按目的位置分片、每口独立 WR list 与完成的规则。staged 复用 C++ 的 `SubmitGatherBatches / UrmaGatherWrite`，RH2D 复用 Python 的 `MultiRailProvider / _Gather` 和原生 C 队列。Worker 不依赖 Python、CUDA 或外部 provider。不能用普通 SHM 指针冒充 GPU 授权窗口，也不能在不同上下文间复用 tseg、Jetty 或事件号。

## 路径与协作

```mermaid
flowchart LR
  F[HiSparse miss] --> P[exact ranges]
  P --> A[A Worker]
  A -->|BatchGetObjectRemote| B[B Worker]
  B --> S[PlanRails]
  S --> Q0[UDMA 0]
  S --> Q1[UDMA 1]
  Q0 --> W[A SHM]
  Q1 --> W
  W --> H[SDK / H2D] --> G[A GPU]
  P -->|v4 + grant| O[B OwnerGatherService]
  O --> V[vector]
  V --> U0[UDMA 0]
  V --> U1[UDMA 1]
  U0 --> G
  U1 --> G
```

代码以 [B089](https://github.com/bitianyuan123/yuanrong-datasystem/tree/e902c0662bca5673f7ef0d0f592a4282e6860c89/src/datasystem) 和 [主线](https://github.com/bitianyuan123/yuanrong-datasystem/tree/6c2919ca7789085041595a4a1efa749c028e7146/src/datasystem) 的 `src/datasystem` 为根。主线已合入 `8d528e853`。两版的协议字段一致，部署按版本成套构建，跨版本混装不在验收范围。

| 实现入口 | 输入 | 处理 | 输出和下一步 |
|---|---|---|---|
| `common/rdma/packed_rails.h`、`UrmaManager::InitPackedRails` | `DS_HISPARSE_UDMA_RAILS` | 校验名字、EID 索引、数量、实际 EID 去重。首口管理全局初始化，子口各自建立设备上下文、Jetty、JFC、轮询和异常处理 | `PackedRail(i)` 的下标同时定义对端配对顺序 |
| `RegisterSegment`、`UrmaHandshakeReqPb.packed_rails` 字段 40 | 同一 arena 的 VA/长度、主口身份 | 每口注册同一内存，握手附带子口 EID、UASID、JFR、段表等，检查同 Worker、同实例、无嵌套、无重复 | 每口持有自身 tseg 和连接。只在 Worker 间扩展，未增加逐行握手 |
| `worker/object_cache/service/worker_oc_service_get_impl.cpp` 的 `FetchPacked` | owner、对象键/版本、区间、总长度 | 为同一远端批次分配连续 SHM。沿用首项 `urma_info`，附 `urma_instance_id`，多口设置 `BatchGetObjectRemoteReqPb.packed_rail_count` 字段 43 | 冷读正常每 owner 子批一次 RPC，重连、刷新、超限拆批另计 |
| `worker_worker_oc_service_impl.cpp` 的 `ReadPackedSources` | 同一批的键、区间和 A 目的段 | 版本和边界检查，固定页源，生成 `LocalSgeInfo`，选择所有参与口能支持的 WR 字节上限 | `spans`、`total`、`GatherLimits`、源生命周期 guard |
| `packed_multirail.h` 的 `PlanRails` | 有序 spans、总长、首口、阈值和设备数 | 按目标偏移分片，切段时同时更新 `readOffset` 和长度。每口再按 SGE、链长和字节约束分批 | `RailPlan.bytes` 和 `RailPost{offset,spans}`。不读间隙、不为分片创建新 KV 对象 |
| `WritePackedRails / SubmitRailWaves` | 每口 post 序列 | 校验连接代次。第 n 轮各口提交第 n 条链，目标 `segOffset + offset`，再按口等待 | 所有口确认后填 `BatchGetObjectRemoteRspPb.packed_rail_bytes` 字段 41，未使用口填 0。A 核对口数、总字节与各项回复 |
| [RH2D 客户端](../../hisparse_onload/owner_gather.py)、[B 端聚合](../../hisparse_onload/owner_aggregation.py) | 缺行、目标偏移、对象身份和授权 | A 生成 entries 和允许的口，B 复核契约，取只读源，按口重排源索引 | `views_by_rail`、WR、源索引。跨口使用同一源时两边都需合法绑定 |
| [原生绑定](../../hisparse_onload/urma_owner.py)、[提交](../../hisparse_onload/multirail.py) | 只读视图、目的描述、授权口 | 核验源 VA、长度、同口 Jetty、目的和隔离的 CQ。按链长和信用提交 | 各口回执、可见性与持有状态。A 确认后才发布本步 HBM 映射 |

## 提交与完成

```mermaid
sequenceDiagram
  participant A as A Worker
  participant B as B Worker
  participant X as SQ0 / CQ0
  participant Y as SQ1 / CQ1
  A->>B: batch(keys, ranges, dst, instance, count)
  B->>B: pin / plan
  loop wave
    B->>X: post list0
    B->>Y: post list1
    par CQ0
      X-->>B: events0
    and CQ1
      Y-->>B: events1
    end
    B->>B: drain per manager
  end
  B-->>A: responses + bytes[0..N)
  A->>A: validate / H2D
```

- **小批**。原生 staged 批字节小于 `--hisparse_packed_stripe_bytes` 时，B 用一个 relaxed 计数器按到达批轮转。协议没有稳定推理请求 ID，因此不保证请求亲和。计数器只决定首口，不发布内存状态。单口沿用原同步路径。
- **大批**。默认阈值 8192 B。按待分字节除以剩余口数确定切点，若相邻段边界在当前目标的 1/8 容差内，优先保留完整段。大段仍可切开。A 的原始紧凑顺序不变，写入区间无交叠并完整覆盖。RH2D 的 `contiguous` 会按目的位置给小对象分组，大对象按原有策略条带化，不能假设与 staged 逐口字节完全相同。
- **聚合**。一条 WRITE 的多个源 SGE 只能对应连续目的，目的有洞就拆 WR。同口不同 WR 可组成链，跨口不能共用一条链。每 WR 最多配置 13 段，每链最多 32 WR、256 段，实际受设备进一步约束。每口每轮一条链，先并发投递再等待，不创建逐 WR 工作线程。保留逐 WR 完成核对，批量收 CQ 不等于减少硬件 CQE。多口会新增线程、注册、CQ 与队列预算，慢口可能拖住这一轮。
- **失败**。设备列表为空时维持原行为。显式多口握手、实例、能力或响应计数不符时拒绝本次结果。部分提交先停止新增，再收齐可确认的前缀及其他口事件。B089 避免重复消费已清理的 key，主线保守处理提交状态不明。未确认时使用 `packed::Fence` 隔离源及暴露的目的窗口，禁止消费或盲目复用。主线显式口关闭时保留轮询，逐管理器最多额外等 250 ms 让异步退役收敛。超时沿用原隔离机制。未实现故障期间透明改道。
- **内存**。多口注册同一 backing，不增加 N 份 KV 副本，不保证锁页、IOMMU 映射或注册成本不变。首轮握手前要创建并注册默认数据 arena，B089 同步回移主线相关修复。多口不改变页摘要、按需区间校验、元数据提示或租约回收，不消除首次 QueryMeta、冷读控制请求和 A 上所有 CPU 复制。

## 部署和调优

### DataSystem 两个版本

1. 两端 Worker 都设置 `--urma_register_whole_arena=true`，以现场实际连通顺序分别设置 `DS_HISPARSE_UDMA_RAILS=udma2:0,udma5:0`，例子中的名字仅作说明，数字是 EID 索引。可显式只设一口。并将原 `DS_UB_DEV_NAME / DS_UB_DEV_EID` 对齐首口。不要向客户端全局注入多口列表。新配置需要重启对应 Worker，关闭后恢复原配置并重新握手。
2. B089 Worker 在显式模式跳过单独加载 ubagg，保留默认客户端加载行为。主线 CMake 可用 `-DBUILD_WITH_URMA=ON -DDS_URMA_PHYSICAL_ONLY=ON` 去掉显式 ubagg 链接。需要原厂配套头文件及真实 provider。原厂库自身依赖、其他进程及 Bazel 构建分别检查，不宣称整个系统完全不需要该安装包。默认构建保留原能力。
3. B Worker 起测设 `--hisparse_packed_sge=4 --hisparse_packed_chain=8 --hisparse_packed_merge=2 --hisparse_packed_stripe_bytes=8192`。单口与双口先按相同总在途上限配对，如单口链 8 对双口每口链 4，另测等单口深度，报告额外 CPU 和 SQ 成本。比较单独第一口、单独第二口、双口轮转、双口分片。将阈值设为 1 验证强分片，设为大于最大批字节验证轮转。读单字节只能用一口。
4. 用 `--v=1` 读取两端的 `Packed UDMA rail`、B 的 `packed post / completed` 及 `packed source`。按现场任务用 `r9_packed_trace scan --rails 2` 关联各口完成。控制面日志不能代替 B TX、A RX、SQ/CQ、GPU 可见性与保护区验证。另核对两口 NUMA、IRQ 和轮询 CPU，不以两个逻辑连接证明两块独立设备。

### RH2D 服务

A 端 `rh2d_multirail` 配置 `batch_routing="contiguous"`、`stripe_threshold_bytes=8192`、`device_gather_limit=32` 和 `owner_aggregation={"mode":"vector"}`。B 端保持相同的口顺序、策略、完整性和聚合签名，按 A 指定的合法分配执行。`OwnerGatherService` 没有独立的阈值参数。先用旧 vector 注册器做对照，再启用下列可选能力。

```python
endpoint = open_registered_pool_endpoint(
    **existing_endpoint_args,
    register_routed_vector=site_register_routed_vector,
    post_chain=4,
)
service = OwnerGatherService(
    endpoint, rails, **existing_service_args,
    owner_aggregation={"mode": "vector"}, interleave_chains=True,
)
```

`existing_*_args` 代表现场已有参数，删除显式指定项的重复键。`site_register_routed_vector(views_by_rail, descriptor, *, rails)` 必须返回 `OwnerRegistration`，每个 `bindings[rail]` 严格对应本口视图元组，来自实际授权的池注册及目的导入。必须重编含 `hso_urma_validate_routed_bindings` 的原生库。不同 VA 的别名映射不能通过该验证，可保留原 `register_vector` 作为独立对照。`pack` 继续绑定工作区。独立设备的 GPU BAR 映射、授权撤销、同步与完成由现场实现并举证，示例不生成这些凭证。

开发机模拟 32 个 C4 对象，每个选取 576 B value 和 8 B scale，两个连续目的分组各 9,344 B，4 SGE 时各 8 WR。绑定视图数从 64 降为 32，仅代表本例的绑定工作量，不能等同于 MR 或 pin 次数减半。`OwnerQueueStats.snapshot()` 可读 `routed_groups`、`vector_bindings`。等深度下先比较路由，再比较按口绑定，再开 `interleave_chains`。若每口链已经很短，轮换可能只增加 Python 调度开销。

## 验收和选择

按[短测](r9-fast-field.md)把启动、历史发布、纯读、增量写回、释放和正式复测分开。先看总有效字节、每口分布、SGE/WR、WR/list、CQ 批量、CPU 和 p50。只有物理路径成立、输出一致、无隔离泄漏的候选才进入独立 p99 复测。总带宽受两端内存、可用 PCIe、总线与每口实际吞吐的最小值约束。若单口已接近目标内存极限，优先缩短等待、增加整批命中或合并小 WR。若固定开销占主导，升高条带阈值、轮转小批。若双口分布正常但 p99 上升，检查慢口、跨 NUMA、CPU 抢占和波次等待，切回测得更优的单口。保留单口基线，异构端口的动态权重与跨波次流水等待后续硬件证据。
