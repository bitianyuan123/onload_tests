# R9 Worker 元数据与原生区间读取

[多口实现](r9-native-rails.md) · [精确读取](r9-exact-reads.md) · [现场任务](r9-lease-field.md)

## 一次准入与 128 次读取

以 A 运行推理、B 保存不可变历史页为例。下文的批次是一层的一次原生 packed Get。一次模型步可有多层，每层可以因为窗口、API 上限、多 owner 或不同请求拆成多批。命中 HBM 的行在上游已过滤。

| 记录 | 产生位置与粒度 | 后续读取语义 | 失效边界 |
|---|---|---|---|
| manifest 和逻辑引用 | 发布后的前缀页由准入流程解析为各角色的 ObjectRef | 在被持有的快照中按逻辑页及 role 查询，不需要每个 token 再解析一次共享 manifest | 请求结束、换代与显式释放。新生成 KV 走尾页和封页写入流程 |
| SDK ObjectRef | Python 的 `key, size, digest, durable, op_id, chunk_bytes, chunk_digests` | 固定内容身份、长度与可选校验信息。没有 Worker 地址、DMA 地址、注册权限或物理读租约 | 不可变对象变更使用新身份。持有引用不能阻止底层内存重用 |
| A 的 owner 提示 | Worker 的 `IntervalOwnerHints<master::QueryMetaInfoPb>`，键含租户前缀。不可变共享快照包含 `meta.object_key, data_size, version, primary_address, config` 等和响应的 `address` | 部分区间读可省掉 A 到目录的 QueryMeta。提示只选择远端和预期对象版本 | 固定 TTL、组内替换和明确失效。命中不延长 TTL |
| B 的 SafeObject 和 ShmGuard | 每次 `ReadPackedSources` 按唯一对象加读锁，检查版本、内容状态、长度和内存边界，固定源段 | 选区共享源，物理地址取自本次固定的对象，不能从 ObjectRef 导出 | 对象读锁释放后源仍由 guard 保护。DMA 完成未知时保留、隔离 |
| A 的 SDK 读租约 | 对象或精确选区对应的本地视图 | 本地租约或选区缓存足以覆盖本批时，可以省掉这一批的 Worker Get。本机内存和回收代价需计入 | 读操作排空、预算淘汰、显式失效与释放 |

**默认值决定了实际行为。** `--hisparse_owner_hint_entries=0` 时不建立 owner 表，A 本地没有数据且每次都走 packed Get 时，每个非空冷批均同步调用 `QueryMetadataFromMaster`。启用提示并稳定命中后，第一次查询某对象，随后同一对象内换行不再查目录。B 的批量读控制请求、版本校验、页固定、数据传输和 A 的完成等待依然存在。若 128 步各发 1 批、每批 4 个相同键、无缓存或重试，理想工况从 128 次目录函数调用降为 1 次，数据批仍为 128 次。跨 master 分组和重定向会让线上 RPC 数与函数调用数不相等。

## Worker 的同步路径

下列实现入口在两个 DataSystem 分支的 `src/datasystem/worker/object_cache/`。C++ 所有权和租户校验独立于 Python 模型身份。

```mermaid
flowchart TD
  G[Get / auth] --> V[GetPacked / validate]
  V --> P{A local}
  P -->|resident| C[Pin + Copy]
  P -->|absent| H{owner hint}
  H -->|hit| R[route by owner]
  H -->|miss| Q[QueryMeta]
  Q --> R
  R --> B[BatchGetObjectRemote]
  B --> T[B Pin / version]
  T -->|valid| W[gather WRITE or payload]
  T -->|stale hint| I[invalidate]
  I -->|once| Q
  W --> D[validate reply]
  D --> M[remember cold owner]
  C --> A[reply to A SDK]
  M --> A
```

1. `service/worker_oc_service_get_impl.cpp` 的 `Get` 先鉴权，`GetPacked` 构造租户限定键并验证每个对象的范围、排序、大小及总预算。仅接受即时、内存、无 L2 回退的区间请求。读完所有字节的请求不使用区间 owner 提示。
2. `LoadPacked` 逐键访问本地 SafeTable。新实现以 `FindIfPresent` 一次探测，普通缺失不再创建 `K_NOT_FOUND` 和 `K_WORKER_PULL_OBJECT_NOT_FOUND` 两次错误状态。存在的条目仍经 `packed::Pin` 的读锁及完整性检查。本地命中时 `packed::Copy` 按选区复制到 RPC payload，这里仍有 CPU 拷贝。
3. A 仅对未命中本地、未命中 owner 提示的键组成 cold 向量。B089 调用 `QueryMetadataFromMaster(cold,0,query,false,true,true)`，即禁用 etcd 元数据回退、跳过新增副本位置并要求完整响应。主线调用 `QueryMetadataFromMaster(cold,0,query,true)`，最后一项为 `skipAddLocation`。两版均按 master 分发，重定向时保持不新增副本约束，核验每项的键、对象大小、版本、内存写模式、位置和无内联数据。主线另排除 append 对象。
4. 同一 owner 共用一个 `BatchGetObjectRemote`，每对象写入键、目录版本、全页字节和该批的区间数。各区间偏移相对该页。A 端只格式化一次本地地址，用目录下标保存来源标记，回复完成后无需再次哈希长键来区分冷查和提示。批中不同 owner 可按 `--packed_read_parallelism` 有界并行。单个 B 的多物理口由 B 在这一次请求内分片。
5. `worker_worker_oc_service_impl.cpp` 的 `ReadPackedSources` 再验证对象，按 `unit->GetPointer()+metadataSize+offset` 找源。无 URMA 时按区间拷贝 RPC 数据。URMA 可用时调用 `UrmaGatherWrite` 将选区写入 A 授权的紧凑 SHM，A 复核回执再向 SDK 返回。只有成功后 A 才记住从目录查得且符合条件的主副本。不能据此推断 SDK 到 CUDA 没有额外复制。
6. 过期或替换造成普通冷查。若 B 明确拒绝旧版本并确认无未完成写，A 只按本次使用的提示指针做条件失效。已有成功输出的 owner 不重复取数。仅在失败组含旧提示且收到 `K_WORKER_PULL_OBJECT_NOT_FOUND` 时，`LoadPacked(...,false)` 禁用提示再查一次。一次连接重建是单独机制。连接失败、鉴权错误或未知完成不能当作对象迁移盲目重试，已暴露且不能确认安全的窗口继续隔离。

## 容量与开关

- A Worker 建议从 `--hisparse_owner_hint_entries=4096 --hisparse_owner_hint_ttl_ms=10000 --hisparse_owner_hint_ways=4` 开始。原单槽映射用 `ways=1` 复测。未设 entries 或 TTL 为零时关闭。容量最多 1,048,576 条，组宽钳制在 1–4，尾组只使用剩余槽，固定存活上限 60 s。
- `interval_owner_hints.h` 只接受租户限定的规范 `.m.data2.` 或 `.m.data3.` 内存键，元信息所述大小必须匹配。要求非零 version、无对象 TTL、非恢复条目、无内联 payload、响应地址为主副本且非空、编码不超过 1,024 B。此上限约束编码长度，实际 RSS 还包含 protobuf 和分配器开销。
- 一次字符串哈希定位集合，64 把按缓存行隔离的互斥锁分摊竞争。每组先看哈希标签，再比较完整键，碰撞不能共享租户身份。优先更新同键，随后选择空槽或最早到期条目。热命中不修改 LRU 或 TTL，无后台轮询。哈希标签额外耗费一个 size_t，64 位平台 4,096 槽多约 32 KiB，表中不存 KV 页。
- 一个 10 s 的固定期限无法承诺覆盖任意 128 步。每步 100 ms 的单请求已超过期限。访问分散、新增封页、容量不足、迁移和并发冷启动也会产生同步冷查。分布式读写锁会将无关层和请求串行化。受版本、目标及源许可约束的本地提示允许并发，数据仍由真正的持有者校验。
- RH2D required 的 B 端 `OwnerMetadata`、短句柄、源租约属于另一条链路。这里调的是 Worker packed 读取，不能把 A 的提示命中推算为 RH2D 的目录命中。远端 B WRITE 仍须授权控制请求。只有预先绑定并可撤销的导出段和经过硬件验证的 A READ 才可能消除稳态 B 发起请求。

## 开发机复核

两个版本分别通过 35 个定向 GTest，并完成 AArch64 下 `worker_oc_service_get_impl.cpp`、`worker_worker_oc_service_impl.cpp` 定向交叉编译。数据面硬件、服务 p99 和多 master 网络开销尚待现场确认。

`tests/ut/worker/object_cache/interval_owner_hints_test.cpp` 中 `RepeatedDecodeConsultsDirectoryOnceForFourConflictingOwners` 人为选择 4 个映射到同一槽的不同租户键，64 槽、128 步、TTL 10 s，各步先读后写回冷查记录。单路需要查询 128 批、385 键次，四路为 1 批、4 键次。该用例证明冲突可以使整批每次都冷，不能用作真实负载的加速比。

另用相同 C++ 模板及测试中的 `OwnerInfo` 做 128 步滑窗回放。第 j 个键为 `std::to_string(j) + "$" + IndexedKey()`，步 t 选择 `(7*t+i)%pool`、i 为 0–27，`Find(key,t,584,START+t ms)`，收齐本批缺失后再 Remember。下表仅统计需查目录的批次和冷键次，std::hash 分布随标准库而异。

| 工作集 | 槽数 | 直接映射，批/键次 | 四路，批/键次 |
|---:|---:|---:|---:|
| 28 | 512 | 128 / 155 | 1 / 28 |
| 28 | 4096 | 1 / 28 | 1 / 28 |
| 128 | 512 | 128 / 364 | 46 / 158 |
| 128 | 4096 | 46 / 166 | 16 / 128 |
| 512 | 512 | 128 / 815 | 128 / 746 |
| 512 | 4096 | 101 / 554 | 71 / 512 |

512 页、512 槽时即使减少了冷键，每批依然要查目录。应以整批无目录请求比例、同步等待时间和额外内存联合确定容量。工作集完全不重用时，预先为全部 KV 建本地元数据副本会放大初始化和失效成本。

## 现场诊断

仅在独立诊断轮给 A 打开 `--hisparse_owner_hint_trace=true`，按 trace ID 关联 Worker access、A INFO 和 B INFO。以相同 128 步、相同 owner 与精确模式先测 entries=0，再测 4096/1 和 4096/4。对热点、滑窗和每步全新对象分别记录。用实际日志数验证，不以配置值代替命中。

```text
HiSparse packed keys=N intervals=N hits=N cold=N owners=N refresh=N local_ns=N hint_ns=N query_ns=N route_ns=N ways=N
HiSparse packed fetch keys=N ranges=N elapsed_ns=N code=N
```

- 第一行每次成功构造目录路由后记录。local_ns 汇总本地查表、Pin 和本地选区复制，hint_ns 为实际查提示的耗时，query_ns 是本次同步目录函数用时，route_ns 为按 owner 归组与校验用时。启用时每个键额外读时钟，关闭时新增诊断不读时钟。字段不包含鉴权、队列排队、SDK 开销等。
- 第二行每次 FetchPacked 记录，含目标预留、取数请求、等待、可能的重连、回执检查。多 owner 可以重叠。不能相加得到关键路径，也不能再叠加 B 的 pin_us、copy_or_plan_us、post_wait_us。诊断日志中的失败和刷新另列，稳定单 owner 扫描器不接受这些记录。
- 汇报按 trace 有目录请求批数占比、提示命中键占比、每批冷键分布、目录 RPC 数、非空 owner 请求数、整层无目录请求率、query_ns 和 elapsed_ns 的分位数。单列无 Worker Get 的上游缓存命中。服务有多个 master 时分别统计实际 QueryMeta 与重定向。正式轮关闭详细日志，以端到端时延和吞吐评估收益。

## 单区间也走 packed 的协议检查

线性页每页命中一个连续行段时，区间数等于键数。旧客户端用区间数大于键数判定 packed，导致此类访问不能进入同样的精确读路径。两版新增的 `GetParam.packedIntervals` 仅供客户端装配请求使用。线协议仍为 v1，普通 Read 不必修改。

| 跳次 | 关键字段 | 单段的验证 |
|---|---|---|
| Client → A | `GetReqPb.object_keys, read_offset_list, read_size_list, read_interval_counts` | 每键均写一个 1，字段 40 非空。A 在鉴权、时间预算检查后以 `read_interval_counts_size()>0` 进入 GetPacked，直调与消息队列两种入口一致 |
| A → B | `BatchGetObjectRemoteReqPb.requests, read_interval_counts, interval_offsets, interval_sizes` | 每项的 `read_offset=data_size` 保留旧端拒绝保护。实际偏移在 `interval_offsets`，不可按 read_offset 读页。B 根据 counts 非空进入 ReadPackedSources，单键同样生效 |
| B → A | `BatchGetObjectRemoteRspPb.read_interval_version, responses` | 每对象响应大小匹配选中段，版本匹配 create_time，URMA 模式为 DATA_ALREADY_TRANSFERRED，普通 payload 模式为 DATA_IN_PAYLOAD。启用多口时另检查逐口字节 |
| A → Client | `GetRspPb.read_interval_version, payload_info[i]` | 每对象一个结果，`object_index=i,part_index=[i]`，有效长度为选区字节。索引 0 是合法值。缺少 v1 确认时客户端拒绝旧响应 |

A 的 `RecordPackedAccess` 在调用返回后记录 `DS_POSIX_GET`，成功按 `read_size_list` 求和，失败记录 0。这里反映 A 到 SDK 的响应字节，不能用作两机之间实际物理传输量。客户端访问日志中的普通 RPC 传输类型同样不能推翻 B 发起的 URMA 写，需要单独核实 B 端日志和物理端口。B089 的 Worker 间批处理先签名，B 校验签名及时间戳后处理。主线走既有 RPC 上下文与准入逻辑。两版未另开绕过认证的单段入口。

开发机使用匹配构建缓存的 libprotoc 25.5，对两版源码中上表的四类消息分别做 1 键和 28 键单段编码、解码、重编码，16 组合全部保持字节一致。检查了偏移 0、每项 count=1、576 B 长度、响应版本、目标与分片索引。另有 `PackedIntervalsTest.SingleRangePerKeyPreservesPayloadOrderAndUsesOneGatherList`，实际执行 1/28 键的区间验证、忽略元数据后的选区复制和链规划，拒绝 count 为零。4 SGE、8 WR 时 28 个独立小段可装入一条链。这里验证的是协议和操作函数，未运行实际服务认证、DMA 或 CUDA。现场需分别核对单键、28 键的全冷/目录热/数据热三组，要求 A 的 packed 日志存在，B 的 owner 请求符合冷批数，每批有效载荷分别为 576 B、16,128 B。
