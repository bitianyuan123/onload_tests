# 持续 decode 中的本地 KV 命中与分层换入

A 是 GPU 所在的消费端，B 是完整页的 DataSystem owner。想回答的是：当活跃请求的 KV 放不进 A，能否用有限的本地主存留下跨步反复选中的页，降低 GPU 热槽缺失时的代价，并维持并发？本分支新增可选的进程内 pinned 缓存，不改变持久化、前缀发布和私有页的归属。开关默认关闭。

## 命中发生在哪里

| 所问的问题 | 观测值和分母 | 命中省去的工作 |
|---|---|---|
| 当前层选中的行已经在 HBM 吗？ | 每个请求/层/步按唯一行统计 hot hit 和 miss | 整个 onload。重复 top-k 位置仍映回原输出 |
| HBM 缺失的分片中，有多少已在 A 推理进程的 pinned 区就绪？ | 首次查找 ready hits / 实际换入分片次数；另算这些命中的选中字节 / 全部选中字节。按 warm-up 和稳态分别报告 | 本次 SDK GET、整页校验和为本次 H2D 准备临时 pinned 数据；仍付出选行 H2D |
| A 的 DataSystem worker 从哪里取得 GET 对象？ | 独占 worker 的 kv_resource.log 中 oc_hit_num 增量。报告内存、磁盘、存储 L2、远端和 miss 五项及内存占比 | 内存命中可省去跨 worker 取对象；客户端仍可能映射、校验、复制。计数包括同一时间段内的控制对象和写后读取 |
| 哪些对象在读之前已经有 A 副本？ | 额外诊断轮查询位置，报告含 A 副本的 demand 数 / 抽查数 | 表示该时刻的目录状态。实际读取服务位置、传输字节与带宽另由 worker 和物理端口计量 |

先前的 SDK 读窗口能合并同时打开的同一页；最后一个读租约释放后即释放该窗口占用。worker 仍可保有副本。已有 SDK prefetch 会产生需要管理的读租约；单靠这个接口无法知道哪些请求/层反复 miss，也不能用无界租约同时充当跨步缓存。新增缓存独立拥有已校验字节，占用 worker 所在主机的内存预算；B 仍持有权威页。

## 选路、生命周期与 API

```mermaid
flowchart LR
    plan[框架本步选出的行] --> hit{HBM 已有该行}
    hit -->|有| att[消费流 attention]
    hit -->|缺失| local{A 进程内已就绪}
    local -->|命中| copy[pinned 页按布局选行 H2D]
    local -->|staged 冷读| get[A worker GET 本地副本或从 B 取整页]
    local -->|required 冷读| direct[B owner 经已验证的 provider 写 GPU 热槽]
    get --> verify[SDK 校验并固定整页]
    verify --> stage[现有 gather 与 H2D]
    verify -->|满足准入| slab[A 有界 pinned 区]
    direct -.热点另行提交整页预取.-> get
    slab --> local
    copy --> att
    stage --> att
    direct --> att
```

| 模式 | ready hit | 冷读 | 对 A 副本的要求 |
|---|---|---|---|
| staged，缓存关闭 | 无进程内命中 | 每次走 SDK 读租约和既有 gather。worker 可以命中 | 允许 |
| staged，缓存开启 | 源 pinned 子区直接按行 H2D | 读取已校验的 SDK 页；符合准入时利用这次 lease 填缓存；已受理的同页预取可 join | 允许，统计 worker 自身副本与进程内缓存 |
| required，缓存关闭 | 无进程内命中 | 只走 RH2D，要求 provider 给出完成与可见性 | 纯直通对照要求零 A 主机物化，并检查读后放置 |
| required，显式 allow_required_hits | 本地 H2D | 未就绪的当前 demand 仍需 RH2D 成功；热点可另发整页 GET 提升到 A | 混合路径允许预取造成 A 副本。分别核对本地交付字节、直写交付字节及预取整页字节 |

1. **确定冷热。** vLLM 的外部页适配和 SGLang coordinator 已给出当前请求、层、不可变 ObjectRef、选中行、目的槽和布局。框架先消化 HBM 热槽，余下的真实 demand 按页分片记频次；默认第二次观察到缺失才准入。历史表有界，不扫描全部上下文。连续组的下一页属于已经解析的需求，可提前提交。下一层尚未产生的 top-k 用当前层已知选择估计，仅供实验或上游明确提供的因果 hint；hint 不决定热槽身份、正确性或路由成功。
2. **分配与回收。** 每个启用的数据面会话拥有一个固定字节数的 torch CUDA-pinned slab，绑定该会话的各请求、层和 snapshot 共享容量。完整分片进入缓存，按最大可容纳字节控制；淘汰无人持有的 LRU，未消费的预测页优先被淘汰。热页持有 slot 的读租约直到 H2D 完成，不能复用在途区间；池满、碎片、超大页或预取队列满时跳过准入。可变长页采用 first-fit，碎片多时需在 admission_ns 中检验分配成本。额外预算包括 SDK 窗口、worker 副本、临时 staging、所有推理进程各自的 slab。配置相同的 cgroup 硬限额能观测新增 slab 是否抵消并发收益。
3. **授权与版本。** 索引由具体 SDK 读权限对象、不可变键、长度、摘要和读版本组成。命中前调用 acquire_cached_read_guard(ref)，检查作用域；私有读持有身份直到设备完成。离线 purge 换代；各进程需先停读，释放旧会话。写新 tail 仍走原有写路径、产生新 ref。新行和未封满的尾页由原写回路径提交；HBM 热槽驱逐时可丢弃已有权威版本的干净行。这里的 pinned 区只保存已确认的不可变数据。SGLang 通过 discard_ref 只排空旧版本的已受理填充再调用 owner.discard；其他历史页继续热。vLLM 在页最后一个使用者离开后排空该页私有作用域。交接的只读 snapshot 只认 manifest 许可的 refs，ack/abort 前归还。公共前缀在同一公共 store 会话内可复用；不同进程不共享 slab。出现不能确认完成的 DMA，隔离租约和目标并交回原有错误处理。
4. **流水执行。** PageTransfer.gather_batch 先对当前组查就绪页；在 staged 中可提前给后台线程下发已知冷分片，主线程将就绪分片交给消费流。跨组最多窥视下一合格组的首个候选。在 staged 冷页提升时，先提交当前 H2D，再利用同一个已校验源租约复制整页到 slab，然后排空。混合 required 的一组中同时有就绪页和待提升冷页时，group 提前提交冷页填充，可与本地消费和当前组直写并行；当前组查找时未就绪的需求仍走直写。demand 在当前组交付后提交提升。交付按照调用者规定的目的写入顺序，重叠目的地址以及 attention 的可见性保持原契约。当前接口逐次等待交付完成；同一 batch 同时向两组 GPU 槽发起本地 H2D 和 RH2D 的双流调度，还需证明目的区间互斥、CQE 到 CUDA 流可见、失败可排空，再做单独验证。
5. **负载与绑核。** 后台用有界线程池和条件变量等待，默认 1 worker、1 个已受理任务，总预取字节最多为 SDK 窗口的一半。命中路径复用 pinned 区，按两端均连续的跨度合并 copy。没有每行忙轮询或每行一个全局原子操作；索引/计数共享短临界区，页拷贝、网络和等待完成在锁外。A 上先把推理 worker、内存 first-touch 和 GPU 置于相同 NUMA 节点，再独立测 UDMA 所在节点、额外线程/绑核和锁等待。ARMv9 上用采样评估锁竞争、内存带宽、cacheline 迁移及唤醒；详细计时仅在 profile 打开时采集。

可在框架已有的 DataSystem 客户端 JSON 添加以下字段。示例的容量是每个会话 64 MiB；按实际分片和可用 A 内存调整。staged 使用默认 allow_required_hits=false；测混合直通才显式设 true。纯模式省略整个 host_cache。实验矩阵从同一份无 host_cache 的基础配置自行建立各臂。

```json
{
  "host_cache": {
    "capacity_bytes": 67108864,
    "admission_hits": 2,
    "group_lookahead": true,
    "allow_required_hits": true,
    "prefetch_workers": 1,
    "max_pending": 1,
    "history_entries": 4096
  }
}
```

| 开发接口 | 输入 | 输出与责任 |
|---|---|---|
| DataSystem cached_read_version / acquire_cached_read_guard | 已认证 store 或 claimed snapshot、ObjectRef | 进程内版本、可释放的读保护；无 payload GET。私有 discard 只使这一对象版本失效 |
| PageTransfer.for_store / gather / gather_batch | 同一会话的权限对象；ref、双端布局、有序行对和消费流 | 共享容量，按 scope 读；当前步成功交付后再发布热槽。空计划保持空 |
| PageTransfer.prefetch / discard_ref / discard_host_cache | 已知或估计的合法 ref 集合；待退休页和 SDK 回收函数；结束的 scope | 返回已接收 hint 数；按页排空接收的投机填充，或退休整个作用域。拒绝无此权限的 hint |
| HostPageCache.stats / PageTransfer.stats | 该会话及共享的 transfer | 缓存容量、实际占用、在途、命中/淘汰、预取有用/未用字节；可选 PROF 输出选中字节、lookup、admission、pending wait、提交和排空开销 |

**双注册的边界。** B089 和较新标准 KVClient 均给出 SDK 管理的只读对象，已验证的可移植实现是 GET → 校验 → CPU copy 到 CUDA-pinned slab。命中后的 H2D 直接从 slab 发起。worker 的 URMA 注册由 worker 掌管。目前现场 GPU provider 的 export/bind 用于 GPU 目的地；已有 DRAM WRITE 探针也不能替代有授权的 DataSystem 按对象写入客户端 slot 的接口。若硬件验证同时注册同一 CUDA-pinned 范围可用，再给 transport 增加按设备/端口注册整个 slab、导出带代次和边界的子租约、等待远端写对 CPU 可见、校验整页并发布 READY，以及终态不明隔离/撤销的契约。以相同缓存矩阵比较省去的一次整页 CPU copy 和额外注册开销。[现场 provider 接口](rh2d-provider-field.md)

## 已验证的行为与收益边界

开发机单核使用预编译 B089 的两个原生 worker 和 etcd，走 loopback。3 个请求 × 12 步 × 2 层，每臂 72 个 attention 结果逐一校验；HBM 热槽用 CPU 模拟，slab 用普通 CPU 内存。各臂使用相同轨迹、调度、18,432 B 选中数据、4 KiB 缓存容量（off 关闭）。

| staged 读策略 | 已就绪命中 / 72 | 稳态已就绪 / 60 | SDK 读取次数 / 字节 | A worker 内存 / 远端计数增量 |
|---|---:|---:|---:|---:|
| 关闭 | 0 | 0 | 72 / 36,864 | 61 / 84 |
| 二次需求准入 | 48 | 48 | 24 / 12,288 | 13 / 84 |
| 加下一层预测 | 46 | 46 | 31 / 15,872 | 17 / 87 |

每套 SDK 的共享回归共 271 项，各通过 267 项、跳过 4 项 CUDA 测试。SGLang coordinator 的 29 项 CPU 测试全过；vLLM 15 项各通过 14 项、跳过 1 项设备测试。B089 SDK 自身 33 项、较新 SDK 32 项均通过。

在这个轨迹上，二次准入省掉了 48 次已可从 A worker 取到的读取，SDK 物化字节少了三分之二。A worker 的绝对远端计数并未下降。内存命中占 worker 请求的比例甚至会因上层拦截本地命中而下降。预测臂的 5 次推测性整页读取共 2,560 B，均未被需求消费。另用逐行 COW 测 12 步：开启缓存时历史页 11/12 命中，每步换版本的 tail 0/12，9 个旧版本回收、3 页封满；固定尾页对照的 tail 命中 9/12。缓存策略优先考虑稳定历史页。[原生 worker 实测记录](results/cpu-replay/host-cache-native.json)

可用一阶估算筛选值得扩测的点。令 h 为 HBM miss 后按需求分片的 ready 命中率，C本地 和 C冷读 为在对应布局和负载下的条件成本。当 h × (C冷读 − C本地) 超过平均查表、未被覆盖的准入/预取成本及资源竞争时，平均时延才有改善空间。冷页本就能从 A worker 取到、RH2D 小包很快、选几行却拉整页、热点漂移或多进程挤占 A 内存时，结论会改变。p99 要对同一批次、同一请求实测，不能用平均命中率换算。

## 现场测试矩阵与命令

依次做能力验收、小负载配对、退化反例，再放大到容量和真实请求。B089 SDK 707009658、较新 SDK 42f6b4629；vLLM 16449ff05d、SGLang 58525140f4；共享仓使用包含本指南的 codex/rh2d-multirail 提交。记录实际 SHA、A/B worker 二进制、provider 和 GPU 驱动。此次 SDK 改动在 Python 接口，无需为该功能单独重编 worker。先按主指南准备 SITE 数组、GATE、SCOPE_RUNNER、OUT；换制品、拓扑或限额后重新做对应准入。[拓扑探针、准入、变量与测试实例回收](rh2d-campaign.md)

| 维度 | 现场对照 | 需要保留的证据 |
|---|---|---|
| 路由和策略 | 同一轨迹 staged/required × off/demand/group/next-layer。demand 仅按需求提升，group 加已知组提示，next-layer 再加上一层选行推测 | 逐步内容、attention、目的哨兵和窗口归零；每臂 check + 3 个交错计时轮。纯 required 有独立真实 provider 准入 |
| 热度和尺度 | uniform、窗口移动、热点占比 50/80/95%、recorded top-k；受控 miss 0/1/多行，另用全冷的一次性访问轨迹；缓存关闭及 128/256/512 KiB，再按真实页粒度放大 | HBM 行命中、条件页/字节命中、join 与首次就绪、初段/稳态、占用/淘汰、预测无用字节、placement 抽样及 worker 原生计数 |
| 布局和并发 | linear、split-kv、plane-major、head-major、padded；变页行数、头数、头维、dtype；先固定选中字节，再放大 payload；独立扫 batch、活跃数、IO 线程 | 实际页字节、选中字节、SDK 放大、CPU 核时、PCIe 和逐口字节/队深、每轮实际 batch 和样本数 |
| 生命周期 | 独立比较 fixed 和 append，私有尾页每步 COW；真实框架跑连续 decode、请求结束、前缀重用及 PD ack/abort | 旧页不可再读、无错页、保留其他热页、无泄漏、回写与读分别归因 |
| 原始容量目标 | 相同 A cgroup 限额、B 容量与到达流，逐请求 2.5/5/10 GiB；local-serial/local-low 与池化低/高准入对照，在压力点重复最有希望的缓存策略和 off | A worker+进程的 memory.peak、B 实际 KV、峰值活跃历史超 A 容量、吞吐/排队/稳定 ITL；切实运行小模型时另测客户端 TTFT/TPOT |
| 硬件与流水 | 先验证单口与两个物理 UDMA 共同写同一 GPU 的子视图，再复制同一矩阵到通过的拓扑；比较预取关/开、后台线程、核与 NUMA | 各端口真实 TX/RX、直写选中字节、CUDA stream 与 CQ 时间线相交、传输和 attention 重叠区间；计时和硬件追踪用独立轮 |

默认小负载是每请求 512 KiB 完整历史、4 个活跃请求共 2 MiB、合计 HBM 热槽约 64 KiB、pinned 区 256 KiB。它能廉价筛选策略。10 GiB/请求应使用实际分配、相同限额的容量对照；必要时给缓存矩阵传同样的实际形状、上下文、并发与限额，单独形成配对组。[容量实验与真实驻留检查](hisparse-capacity-field.md)

```bash
set -euo pipefail
CACHE_ROUTE=both                 # 现场仅 staged 通过准入时设为 staged
ARGS=(--routes "$CACHE_ROUTE" --gate "$GATE" --scope-runner "$SCOPE_RUNNER" "${SITE[@]}")
python -m onload_tests.host_cache_matrix plan --pattern hotspot --cache-bytes 262144
python -m onload_tests.host_cache_matrix run --out "$OUT/cache-hot90" "${ARGS[@]}" \
    --pattern hotspot --hotspot-fraction .90 --cache-bytes 262144
python -m onload_tests.host_cache_matrix compare --out "$OUT/cache-hot90" >"$OUT/cache-hot90-review.json"

# 变一个参数、建新目录。需要 worker 证据时用独占 A worker 的日志真实路径。
export HS_A_KV_RESOURCE_LOG="${A_RESOURCE_LOG:?A 测试 worker 写入的 kv_resource.log}"
python -m onload_tests.host_cache_matrix run --out "$OUT/cache-window-diag" "${ARGS[@]}" \
    --pattern window --cache-bytes 262144 --placement-diagnostic
for update in fixed append; do
    python -m onload_tests.host_cache_tail_probe --backend datasystem --mode staged \
        --config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID" \
        --updates "$update" --steps 12 --cache-bytes 4096 >"$OUT/tail-$update.json"
done
```

scope runner 每次创建计入同一 cgroup 的专用 worker。上面的 tail_probe 单独使用已启动的 A/B 测试 worker，若临时 A 已回收，先启动、确认身份再执行；通过 required 准入后用相同参数再跑 required。placement 轮独立于三轮计时：启用日志采样时验证给定 PID 持有日志写 FD，在回放前后等下一条完整原生日志，检查进程代次和计数单调；调大 HS_OC_SAMPLE_TIMEOUT_S 以覆盖实际资源日志周期。若路径每轮变化，在现场 scope runner 内设置该变量。拿不到日志仍可做位置诊断，注明 worker 级命中率未测。诊断给出整个回放时间窗的增量，若要单测稳态，在独占 worker 上预热后，用 worker_cache_rates 独立包住只含稳态的工作负载；日志时区需与采集进程一致。回放报告的 initial/later 才是按步拆分的进程内命中。

阅读 comparison.json 时先对齐相同 trace、调度、选中字节、配置和限额，再比较三轮 right_minus_left 与独立 A/A 的波动。先分解 worker GET、SDK 校验/物化、host_cache_lookup_ns、host_cache_pending_lookup_ns、host_cache_admission_ns、提交/排空，再看设备和队列实际时间线。线程耗时可重叠。硬件归因要用 A/B 的接口和逐口计数。先看每轮含 miss 的 batch-layer p99 与稳态 ITL，再看按请求 TPOT、吞吐与容量。每臂每轮每项至少 256 个相应样本才比较该项 p99；默认仅 32 请求，可对关键点扩到至少 256 请求。回放的请求统计只用于比较相同代理负载，真实客户端 TTFT/TPOT 另行校准。[请求时延校准方法](hisparse-request-timing.md)

## 给现场 agent 的 prompt

> 继续已有的 URMA 测试会话，设备空闲后在独立实例验证持续 decode 的三级读路径。若是新会话，A 是带 4090D 的消费者，B 是完整 KV owner；目标是在活跃 KV 超过 A 内存时仍能高并发，并找出缓存降低或抬高 p99 的条件。使用 bitianyuan123/onload_tests 的 codex/rh2d-multirail，和本篇列出的 B089 SDK、框架版本。先读 docs/compat/hisparse-host-cache.md 与 rh2d-campaign.md，记录所有制品、配置、物理端口、NUMA、限额和当前拓扑。先用六个短探针验证各端口和双口写 A 主存、同一 GPU 子视图，再用同一发布物重新跑 staged/required 的真实 provider gate；双口受阻用单口继续，required 受阻就完成 staged。按本篇命令做 off/demand/group/next-layer 的同轨迹功能和三轮性能配对，先试热点与窗口各一点，再覆盖均匀、漂移、实测 top-k、不同容量/形状/miss/并发。单独跑固定尾页与每步 COW、冷/暖 worker、placement 和原生 worker 计数。将 HBM 行命中、pinned 页/选中字节命中、在途 join、worker 的实际整窗内存/远端读取、物理端口字节分别报告。拆解一个慢 token、一个缓存获益点和一个负收益点，检查 SDK 物化/复制、错误预测、NUMA、H2D、直写完成和内存挤压。按证据每次只改一个实现或参数，留存提交、原配置和 A/A，再复验原点及相邻反例。最后按相同 A 限额比较 local 低并发与 staged/混合高并发，做到真实 10 GiB/请求压力点；能启动引擎时单报客户端 TTFT/TPOT。交付脱敏配置、原始计数增量、样本数、三轮 p99 范围、吞吐、容量交点、优化前后及未具备的能力。出现错写或设备完成不明，保留现场并排空后再复用；缺少硬件证据的指标留空。
