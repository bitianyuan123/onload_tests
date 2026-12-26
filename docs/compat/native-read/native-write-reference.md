# DataSystem 原生 URMA WRITE 与 HiSparse READ 的并发设计

本文记录改造前的源码行为。新版本的 Client 多设备、在途额度与 A 端共享窗口聚合 WRITE 见[高并发读取与带宽](pd-bandwidth.md)。

两个 Extent 分支已有三条可对照的数据路径，即 D 直接 READ、A 代理 READ 和由 A 批量请求 B 发起精准聚合 WRITE。后者使用 packed intervals v1，独立于原生整对象聚合 Get，也独立于 P/D 预授权 READ。两种写路径可复用的部分包括默认 bonding 设备、端口均衡配置、内存池注册、按连接分配发送资源、非阻塞提交和批量处理完成事件。HiSparse 的随机缺行需要额外处理三个问题，即一条 READ 可描述的远端地址、同一发送队列的在途容量、批内多个请求共享租约时的回收顺序。

本文使用可定位的源码快照。DataSystem 原生版本为 B089 配套基线 `abbfde3b6`、主线 `43f1bce60`。HiSparse 比较点为 B089 `52e2f5dee`、主线 `b5761dc6c`。两者均晚于[上一轮双机测试](pd-c0ae-results.md)的 `c0ae69522`。UMDK 分析依据本地 `cc31636d` 和历史现场记录。现场安装包为 25.12.0-B089，不能将本地 UMDK 常量直接写成该包的实测上限。

## 1. 原生跨机 Get 怎样把数据交给请求方

A 为发起 Get 的 Worker，B 为持有对象的 Worker，D 为推理进程。普通远端 Get 有控制 RPC，原生 URMA 数据方向为 B 写 A。下图仅描述原生主线满足整对象聚合条件的快路径。第 4 节另列两个 Extent 分支已有的精准聚合 WRITE。

```mermaid
sequenceDiagram
    participant A as A Worker
    participant B as B Worker
    participant Q as B 发送队列
    participant M as A 已注册内存
    A->>A: SetAggregateGatherAttestation(layout, metadataSize)
    A->>B: BatchGetObjectRemote(keys, versions, urma_info[])
    B->>B: AcquireUrmaSendLane(peer)
    B->>B: PrepareAggregateMemory → ValidateUrmaSubgroup
    par 子组 i
        B->>B: GetObjectRemoteBatchWrite → WriteViaFastTransport
        B->>Q: UrmaGatherWriteWithLane(LocalSgeInfo[], blocking=false)
    and 子组 j
        B->>Q: UrmaGatherWriteWithLane(LocalSgeInfo[], blocking=false)
    end
    Q->>M: URMA_OPC_WRITE(src[], dst[0])
    B->>B: SealUrmaSendLaneLease
    Q-->>B: poll_jfc → user_ctx, status
    B->>B: MergeParallelBatchGetResult → WaitFastTransportAndFallback
    B-->>A: BatchGetObjectRemoteRspPb + 每项结果
```

图中的布局证明、发送队列租用和封闭提交采用主线实现。传输过程中可先收到部分完成事件，`SealUrmaSendLaneLease` 只结束新提交。已接受的 WR 完成前仍持有发送资源。这里的发送队列租用与保护 B 端对象存活的物理读租约为两种独立资源。

| 位置 | 输入 | 处理 | 输出与约束 |
|---|---|---|---|
| A 的批量 Get | 对象大小、目标共享内存、请求元数据长度 | 组织子请求，主线声明 `allow_aggregate_gather` 及 `aggregate_gather_metadata_size` | 每个目标带 `seg_va`、`seg_data_offset`、对端身份等 |
| B 的分组 | `BatchGetObjectRemoteReqPb`、容量及分组阈值 | 主线校验目的端、段、芯片、连续偏移和对齐后长度，排除 pipeline H2D | 合法子组的起始索引、数量、字节数 |
| B 的对象查找 | 对象键、版本、偏移 | 锁定对象并从 `ShmUnit` 取得地址，生成 `LocalSgeInfo` | `segAddr/segSize` 定位注册段，`sgeAddr + metaDataSize + readOffset` 定位本地数据 |
| B 的发送 | 本地 SGE 列表、目标段、偏移 | 最多 13 个本地源段拼到一个远端连续目标，按组建立 WR 链，提交后保留事件键 | 每 WR 的目标起点为 `segAddr + segOffset + 已写字节数` |
| B 的完成处理 | 事件键、剩余期限、各项返回状态 | 批量消费 CQE，合并结果并处理允许的失败降级 | 供 A 使用的成功结果或显式失败，不能以 post 成功判定数据可读 |

**源码定位**　下列路径相对 DataSystem 的 `src/datasystem/`。对于对照分支用 `git show <commit>:src/datasystem/<路径>` 查看行号。

- 主线 A 端 `worker/object_cache/service/worker_oc_service_get_impl.cpp:2034`、同目录 `worker_oc_service_batch_get_impl.cpp:860`，B 端 `worker/object_cache/worker_worker_oc_service_impl.cpp:477–575,765–813,1336–1403,1573–1628`。布局校验见同目录 `worker_worker_oc_gather_layout.cpp:52–93,139–200`。
- B089 的 `worker/object_cache/worker_worker_oc_service_impl.cpp:274–354,590–627,893–919,1029–1075`。聚合传输见两版 `common/rdma/urma_manager.cpp`，B089 第 1485–1579 行，主线第 3222–3551 行。

## 2. 哪些机制能提高并发

| 机制 | B089 原生 | 主线原生 | 对 HiSparse 的含义 |
|---|---|---|---|
| 设备选择 | `DS_UB_DEV_NAME` 默认 `bonding_dev_0`，`DS_UB_DEV_EID` 默认 0 | 支持按候选设备依次初始化，使用首个成功者 | 记录实际选中设备。候选数量不能充当同时工作的端口数 |
| 端口均衡 | bonding context 尝试 `BALANCE + PORT`，失败可只打印错误 | 均衡设置成功后还调用 `EnableAutoSkipFaulty` | 采集配置返回状态、各端物理口字节差，启动成功不能证明分流 |
| 内存 | `urma_register_whole_arena=true` | 保留整段注册，支持 Client 传输池 NUMA 绑定 | 复用已注册段，避免每行注册。注册本身不授予任意对象的读取权，也不等于 CUDA 已注册 |
| 批内 CPU 并行度 | 快速传输启用且子请求数大于 100，默认 TBB 并行度 16 | 同阈值、同并行度，排除 pipeline 请求 | 并行单位为对象或子组。不能把 256 个行缺失当作 256 个 Get 对象 |
| 小对象聚合 | 默认单对象最多 64 KiB，子组最多 2 MiB、1,024 键 | 增加请求端证明和连续布局校验 | 聚合目标需符合协议，不能将任意行缓存槽塞入一个远端目标 |
| 连续 WRITE | 超过设备 `max_write_size` 才拆分 | 大于 4 MiB 时至少拆为两块，取设备限制和均衡要求中的较多块数，再按总长度均分 | 分块提供多个调度机会，多块仍可能走同一口 |
| 发送资源 | `GetJettyFromConnection` 取连接已有 Jetty | 进程级发送 Jetty 池目标 200，每对端默认最多 8，批内允许复用同一租用对象，半开恢复仅放行一个探测 | 8 个 CPU 提交线程不等于 8 条独立硬件发送队列 |
| 芯片亲和性 | 可传递源、目的芯片信息 | `ub_numa_rr_type` 取 0/1/2 分别关闭轮转、每逻辑写一次、每次 post 一次。默认 1，可结合源内存亲和性 | 优先核对 DRAM 所属 NUMA、提交和完成线程位置。WRITE 源芯片策略不能照搬到方向相反的 READ |
| 完成处理 | 轮询或通知，非阻塞提交保留事件键 | 支持共享 JFC，通知模式批量 drain，ack 后 rearm，默认轮询批量上限 16 | 轮询一次取多个 CQE、合并软件唤醒和减少硬件 CQE 是三种不同优化 |

两版的 `ChangeBondingBalanceMode` 受 `BONDP_USER_CTL_BONDING` 编译宏控制。缺少宏时函数可以返回 OK 且没有下发控制命令。主线的自动跳过故障口也受 `BONDP_HAS_AUTO_SKIP_FAULTY` 控制。现场应分别记录编译头文件能力、是否调用 `ds_urma_user_ctl`、返回值、实际两口流量。

**源码定位**　常量见两版 `common/constants.h`、`common/flags/common_flag_define.cpp`，B089 `worker/worker_oc_server.cpp:190–196`，主线 `worker/object_cache/worker_oc_constants.h:24–35`。设备和队列见 `common/rdma/urma_resource.cpp`，B089 第 57、85–102、149、264–275、553–577 行，主线第 152、227–244、307、426–437、812–879、975–1015 行。发送与完成见 `common/rdma/urma_manager.cpp`，B089 第 888–914、993–1038、1280–1335 行，主线第 346–414、1694–1710、2148–2268、2624–2658、2712–2787 行。主线 4 MiB 阈值在 `common/rdma/fast_transport_base.h:55`。

## 3. 一次请求的 65,536 个 WR 如何提交

单个请求的工作总量、一次 doorbell 覆盖的 WR 链长度、同时未完成的 WR 数、发送队列可用空间以及 JFC 可接收的 CQE 数分别计数。任一维度都不能从另一个维度直接得到。

| 层次 | 已知约束 | 现场如何判断 |
|---|---|---|
| HiSparse 计划 | 比较点 `52e2f5dee` 的 `native_read_plan.h` 有 `MAX_WR=65536`，普通计划按每个 rail 的 piece 列表检查，C4 planes 路径还限制输入条数 | 逐层记下逻辑请求数、有效行、区间、实际 WR、post、完成，检查上层参数及窗口容量 |
| 软件提交 | 同一比较点 `CHAIN=32`、`MAX_PIPELINE=4`，完成位图和路径索引均依赖链宽 | 以实际二进制能力为准。若计划含 65,536 个单目的 WR，以 32 为链长需要 2,048 次 post，可在有限窗口循环补充 |
| bonding provider | 本地 UMDK `cc31636d` 的 `BONDP_MAX_WR_LIST_NUM` 与 `BONDP_BATCH_POST_MAX_NUM` 均为 256，早期版本常量不同 | 分开探测 bonding 设备和裸设备。禁止根据裸设备能力直接设置 bonding 链长 |
| JFS / SQ | 两个原生 DS 版本均请求发送深度 256、`max_sge=13`、RM、`multi_path=1`。UDMA 按 WQEBB 检查剩余空间 | 记录 `max_jfs_depth`、创建后实际深度、SGE 数与已用队列空间。单目的和多目的 READ 分开探测 |
| JFC / CQ | 两版 DS 用 `max_jfc_depth` 创建 JFC。多个发送队列可能共享它 | 同时计算所有队列未回收的 CQE，记录 poll 批数、完成数、排队及超时 |
| 设备消息长度 | 历史 `max_msg_size=0x10000` 表示 SEND 字节数，`max_read_size/max_write_size=0x10000000` 表示单次 READ/WRITE 字节上限 | 二者均不能推出支持单链 64K WR |

历史穿刺探针对特定发送队列实测单链 2,048 WR 成功，4,096 在 `bad_wr[2048]` 返回错误。该结果只适用于当次设备、队列与配置。历史资料见 `RH2D-final-delivery-v2-20261217/10_urma/00_usage_perf_summary.md` 第 269–278、351–359、490–500 行。当前 DataSystem 现场需重新验证。

UDMA 的普通非 inline READ 在本地源码中每个 WQE 使用约 `ceil((48 + 16 × 非空本地SGE数) / 64)` 个 WQEBB。一目的行使用 1 个，两目的 value/scale 使用 2 个。多 SGE 可减少 WR 和 CQE，未必同比减少 SQ 占用。源码为 UMDK `src/urma/hw/udma/udma_u_jfs.c:676–718,930–990,1091–1130` 及 `udma_u_jfs.h:157`。创建 Jetty 时还要通过 `src/urma/lib/urma/core/urma_cp_api.c:1681` 的设备能力检查。

### bonding 的调度单位

本地 `cc31636d` 的 `src/urma/lib/urma/bond/bondp_datapath.c:897–936,1046–1084,1177–1203` 在 BALANCE 分支为一条 WR 链选择一组 `send_idx/target_idx`，链内 WR 共用这一选择。`bondp_datapath_schedule.c:345–399` 根据可用路径、亲和信息和负载挑选候选。未标定现场 provider 前不能假设每行跨口均分。

例如 256 行分成 16 条链，就有 16 次调度机会。扩大到一条 256 WR 的链可能减少 doorbell，也可能让整个批次集中在一个端口。比较 1、2、4、8 个提交者时，同步记录活跃 Jetty 数、每条链的有效字节数和物理口分布。UDMA 在非 lock-free 模式下对一次链式 post 持有 SQ 自旋锁，同一 Jetty 上增加线程可能增加锁等待。

### 提交失败与完成确认

1. 一次 post 中途失败时，UDMA 仍可能为已接受前缀敲门铃。只有能可靠指向本链的 `bad_wr` 才能定位边界。未知边界按全部可能已接受处理。
2. 已提交前缀需要排空或隔离。错误时禁止在原目标区立即启动第二条传输。请求取消、P/D 租约关闭、对象回收和窗口复用均需等待在途操作解除。
3. B089 **原生基点** `abbfde3b6` 的 `UrmaGatherWrite` 在 post 出错时删除全部事件，见 `urma_manager.cpp:1562–1569`。**Extent 分支已修正**，`52e2f5dee` 的 `UrmaGatherWrite` 会保留可能已接受的事件并调用 `WaitGather`。主线基点 `43f1bce60` 的 `ResolveSubmittedGatherWriteCount` 和 `CleanupGatherWriteEvents` 显式区分已提交前缀，见第 3431–3511 行。两条 Extent 分支的隔离策略见第 4 节。
4. 历史独立探针曾验证单链只请求末项成功 CQE。bonding 路径还可能为每个 WR 建立内部引用，见 `bondp_datapath.c:958–1005,2549–2556`。只有在确认有序完成、缺失末项、部分失败、乱序、长时间无记录泄漏后才可改变硬件通知策略。目前安全的优先项是批量登记、批量 poll、合并软件唤醒，保持逐 WR 完成可追踪。

## 4. 精准 READ 与 RPC 聚合 WRITE 的选择

UDMA `udma_fill_read_sqe` 遍历本地 `dst.sge[]`，远端地址仅取 `src.sge[0]`。普通 `udma_fill_write_sqe` 遍历本地 `src.sge[]`，远端地址取 `dst.sge[0]`。依据为 `udma_u_jfs.c:596–674,676–721`，历史实测本地 WRITE 最多 13 项、READ 最多 6 项。不同 WR 的远端地址可以各自独立。

| 传输 | 适合布局 | 4×64 极离散交错行，单行 584 B | 控制开销 |
|---|---|---|---|
| D 直接 READ | B 连续区间 → D 一个或多个位置 | 最多每行一个 WR，共 256 个，按 16 个一链为 16 次 post | 已安装授权且连接有效时，逐批无需 A 或 B 读 RPC |
| A 代理 READ | B 连续区间 → A 共享窗口 | 同一组源和相同布局下 WR 数与直读相同 | D 向 A 发起读 RPC，B 不处理逐批读取请求 |
| B 聚合 WRITE，两个分支均已实现 | B 多个离散行 → A 的紧凑窗口 → D 的 RPC payload | 每行一个源 SGE、同一 B、无额外分割时 `ceil(256/13)=20` 个 WR。单设备默认链长 20 恰好 1 次 post，链长 16 要 2 次。双设备均分时每设备 10 WR、各 1 次 post | D 向 A 发起 packed Get，A 按对象所在 Worker 分组请求 B。B 参与每批查表、校验、提交和等待。缺目录信息时 A 另查 Master |

前两行的 B089 调用点为 `client/object_cache/object_client_impl.cpp:3610,3712` 和 `worker/object_cache/service/worker_oc_service_get_impl.cpp:409–414`。两端均进入 `UrmaReadRanges → Build → Execute → PostNativeReads → WaitNativeReads`。历史比较点 `common/object_cache/native_read.h:607–655,719–767` 在授权命中、并发额度允许时释放会话互斥锁做 I/O，校验累计完成数和总长度。遇到未排空的传输会隔离目的窗口。多条链可以预先提交，使用者只在需要结果时等待全部必要完成。

### 4.1 普通 BatchGet 与精准聚合 WRITE 的分流条件

两者复用 `BatchGetObjectRemote` RPC。普通 `WriteViaFastTransport` 的聚合分支按 `Align4BitsCeiling(entry->GetDataSize() + entry->GetMetadataSize())` 组装整对象物理间距，见原生 B089 第 607–615 行、主线第 770–779 行。Extent 分支在 `BatchGetObjectRemoteImpl` 开头加了协议分流。带 `native_read` 时处理物理授权，带 `read_interval_counts` 时进入 `ReadPackedSources`，均早于普通对象分组判断。由此，精准聚合 WRITE 不依赖原生 Get 的 100 对象并行阈值，也不用搬运整页与对象头。

```mermaid
sequenceDiagram
    participant D as KVClient
    participant A as A Worker
    participant M as DS Master
    participant B as B Worker
    D->>A: ReadPackedIntervals → Get(keys, read_interval_counts, offsets, sizes)
    A->>A: GetPacked → Validate → LoadPacked
    alt A 本地命中
        A->>A: Pin → Copy(selected ranges)
    else 远端对象
        A->>A: ownerHints.Find(key) → address, version
        opt 目录未命中
            A->>M: QueryMetadataFromMaster(cold keys)
            M-->>A: QueryMetaInfoPb[]
        end
        A->>A: FetchPacked → AllocateMemoryForObject(sum bytes) → FillRequestUrmaInfo
        A->>B: BatchGetObjectRemote(keys, versions, intervals, target)
        B->>B: ReadPackedSources → Validate → Pin → AppendGatherSpan
        alt 显式多设备
            B->>B: WritePackedRails → PlanRails → SubmitRailWaves
        else 单逻辑设备
            B->>B: SubmitGatherBatches → UrmaGatherWrite(blocking=true)
        end
        B->>A: URMA_OPC_WRITE(local SGEs, target + packed offset)
        B-->>A: read_interval_version, responses, packed_rail_bytes
        A->>A: ValidPackedRailBytes → ShmGuard.TransferTo
    end
    A-->>D: SendPayload → CheckPackedReply → SetNonShmObjectBuffer
    D->>D: _IntervalSlice(buffer, cursor, size) → 原始调用顺序
```

图中展示启用 URMA 的分支。若 A 未启用 URMA，不携带目标注册信息，B 直接 `packed::Copy` 到 RPC payload。两种情况的返回字节都可能正确，不能仅凭功能结果判断 URMA 是否生效。

| 组件 | API 与输入 | 处理、输出与限制 |
|---|---|---|
| Python 与 C++ 客户端 | 两版均可 `KVClient.set_packed_intervals(True)`，再调用 `read_intervals([(key, offset, size), ...])` | 默认关闭。所有键均单区间时仍走普通 Read。仅比较点 B089 的 Python 接口还支持 `set_packed_intervals(True, singletons=True)` 强制走 packed，主线比较点无该参数，且 C++ 也要求至少一个多区间对象。按键分组、按偏移排序，再按原下标恢复。B089 拒绝 standby，主线检查本地路由和 UB 准入。不能同时选择 native direct 或 proxy 后又把这批计入 WRITE |
| 适配层 | `hisparse_onload/page_store.py::_interval_reader` 可读 `HISPARSE_PACKED_INTERVALS=1` | 仅支持内存对象。适配器按设置选择 reader，单例批是否真的调用 packed 仍须核查。开启此变量不会把已选用的 Native READ 自动改成 WRITE |
| A 入参 | `GetPacked` 校验即时、无 L2 查询、无 pipeline H2D，主线还拒绝物理设备 ID、HiXL 与显式 URMA→TCP 降级混用。`packed::Validate` 校验键和区间 | 仅支持可解出长度的 `hs1.*.m.data2/data3/data4` 内存对象键。每键至多 256 区间，全批 10,000 区间、64 MiB。按键唯一，区间非空、升序、不重叠且不越界。大计划必须在上层拆批 |
| A 路由 | `LoadPacked` 对本地对象执行 `Pin + Copy`，剩余对象走可选 owner hint 和批量目录查询 | owner 是 DS Worker 地址，无额外进程。按地址分组，`packed_read_parallelism` 默认 1、上限 8，只有多个远端 Worker 时才增加此处并发。提示失效且对方明确拒绝过期对象后，可失效相应提示并对未完成对象重新查询一次 |
| A 目标窗口 | 每个地址组按 `sum(item.read_size)` 分配一个 `ShmUnit`，首项携带 `urma_info`，显式多设备须注册整个 arena | 每键携带 `version, data_size, read_size`，实际偏移在 `interval_offsets/sizes`。外层 `read_offset=data_size` 使旧服务端对非空 EOF 读取显式拒绝，禁止误入普通整对象逻辑 |
| B 保活 | `ReadPackedSources → packed::Pin` 逐键读锁核验已发布、二进制、驻留完整、内存模式、对象大小和版本 | 取得 `ShmGuard` 和 `ShmUnit`，生成 `LocalSgeInfo`。源地址为 `unit->GetPointer() + meta + interval_offset`，长度为 `interval_size`。此处仍有每批查表和固定成本，不能等同于 P/D 读授权直接命中 |
| B 组链 | `hisparse_packed_sge=13`、`hisparse_packed_chain=20`、`hisparse_packed_merge=0` 为默认值 | 一条链最多 `min(256, sge × chain)` 个源条目，且要服从每 WR 字节上限。sge 允许 1–13，chain 允许 1–32。merge 取 0 时 B089 支持 WR 内相邻 SGE 折叠，主线比较点没有消费 `packedLegacyFold`。1 关闭折叠，2 在两版均可同对象内预先合并相邻区间。相隔的空洞不参与传输 |
| B 多设备 | `packed_rail_count` 必须和 B 一致，活跃路径先校验对端实例。默认 `hisparse_packed_stripe_bytes=8192` | 小于阈值时轮转单路，否则按总字节分配，每个切点可在目标份额的 1/8 范围内优先保留完整 span。每轮先向各设备各发一链，再排空本轮。单逻辑设备则按批阻塞等待，原生 bonding 在 provider 内分流 |
| A → D | A 校验协议版本、各项版本、长度、来源和显式多设备总字节，再用 `ShmGuard.TransferTo` 构造分段消息 | A 通过 `SendPayload` 返回。D 的 `SetNonShmObjectBuffer` 对单段移动 `RpcMessage`、多段时分配并复制。B → A 直接写注册窗口，并不能证明 A → D → GPU 全程免拷贝。要单测 payload、重排、CUDA 注册和 H2D |

### 4.2 超时与部分提交

- **B089 配套扩展**　`UrmaGatherWrite` 在提交失败时检查 `bad_wr`，删除确定未提交的尾部事件，调用 `WaitGather` 收回已接受或状态不明的前缀。明确完成或确定 CQE 错误的项退出等待。无法确认的项保留源引用并留在事件向量中。多设备分支不再重复等待已由错误清理处理的键，其他设备仍然排空。
- **主线配套扩展**　`UrmaGatherWriteImpl` 通过 `postAttempted` 标识是否走到提交阶段。先前未尝试 post 的错误与可能存在在途访问的错误分别处理。后者及多设备 `WaitGatherEvents` 错误触发保守隔离。发送队列租用仍按主线的封闭和完成规则处理。
- **两版共同约束**　B 对未确认的源持有 `Fence<Sources>::Hold`，拒绝继续通过该类 packed DMA 使用源。A 对已经暴露给 B、却未取得确定回执的窗口调用 `Fence<ShmUnit>::Hold`。明确拒绝或明确要求重连可按协议处理，未确认的 RPC 超时不能直接复用目标。两个 Fence 是各进程内按类型静态保存的关闭标记和强引用集合，代码没有自动解封或逐请求回收。迟到 CQE 可以释放事件上的持有，仍不能解除进程级 Fence。出现隔离须停止相关压测、排空并按现场流程恢复进程，不能继续记为正常吞吐。
- **选择与复测**　这条协议可以直接用于高离散度对照，未实现基于开销的 READ → WRITE 自动选择。比较同一轨迹的 `D→A + 目录与分组 + A→B RPC + B 端 Pin/组链 + WRITE/完成 + A→D payload + 本地重排` 和 `READ 计划 + 提交 + 完成`，记录两端 CPU、p99。核对日志 `dma=1`、`gather_spans/gather_posts`、`pin_us/copy_or_plan_us/post_wait_us` 与每物理口计数，单独检查全单例、只命中本地和未启用 URMA 三种负对照。已发生部分传输的 READ 或 WRITE 不允许向原窗口直接发起另一种模式的重试。

**源码定位**　下表行号固定到前述 Extent 比较点，普通 Get 的源码基点见第 1 节。

| 文件与符号 | B089 `52e2f5dee` | 主线 `b5761dc6c` |
|---|---|---|
| `python/yr/datasystem/kv_client.py` | `_read_packed_intervals`、`read_intervals` | 同名入口 |
| `client/object_cache/object_client_impl.cpp` | `ReadPackedIntervals` 3779、`SetNonShmObjectBuffer` 4328 | 同名入口 4059、7128 |
| `worker/object_cache/service/worker_oc_service_get_impl.cpp` | `FetchPacked` 143–237，`GetPacked/LoadPacked` 668–903 | 334 起，858–1058 |
| `worker/object_cache/worker_worker_oc_service_impl.cpp` | `WritePackedRails/ReadPackedSources/BatchGetObjectRemoteImpl` 936–1137 | 1361–1570 |
| `worker/object_cache/packed_intervals.h`、`packed_gather.h`、`packed_multirail.h` | `Validate/Pin/Fence`、`SubmitGatherBatches`、`PlanRails/SubmitRailWaves` | 同名实现 |
| `common/rdma/urma_manager.cpp` | `WaitGather/UrmaGatherWrite` 2038–2219 | `WaitGatherEvents/UrmaGatherWriteImpl` 4001–4145 |

## 5. 带宽测试应保留的证据

先用连续 2 MiB 和随机 584 B 分别标定裸设备、bonding 与显式双设备。随后固定相同数据、访问序列和正确性检查，比较 DS 两条 READ 路径。每个实验记录提交者数、独立 Jetty 数、链长、深度、总 WR、实际完成、信用等待、有效字节、首发至末次完成的单调时钟区间、p50/p99、A/B CPU 和两端每物理口计数器增量。

```text
业务有效带宽 = 所有成功批次有效字节数 / 同一并发测量窗口
物理发送速率 = Σ B 各跨机物理口 TX 字节增量 / 同一窗口
端口份额[i]  = B 口 i 的 TX 增量 / Σ B 各跨机物理口 TX 增量
WR 处理率    = 完成 WR 数 / 同一窗口
```

用 A 的 RX 交叉核对，禁止把 TX、RX 或物理口与 bonding 逻辑口重复相加。计数器须注明单位和背景流量。若端口计数器不可用，只报告业务吞吐和软件调度，不给出物理口利用率。多线程重叠期间不可累加各线程的 READ 耗时作为吞吐分母。对失败、超时、隐式 TCP 降级和未排空的数据单独列项，不能纳入成功性能样本。
