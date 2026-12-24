# DataSystem 对象目录、读授权与回收

这里追踪一批远端缺行，从 DS SDK 已拿到对象键开始，到持有对象的 Worker 放开内存为止。源码基准为 DataSystem B089 `2833f598de7e`，末节对照主线 `27b504399e37`。文中路径均相对各自仓库的 `src/datasystem/`。调用栈来自静态源码，图中 RPC 次数为无重试、无迁移的成功路径。双机 DS RPC、硬件 DMA、故障恢复和跨进程时延需现场验证。

## 一次请求中哪些查找会重复

假设一次 decode 在不同层、不同步先后缺少 `[k0,k1]`、`[k1]`、`[k1,k2]` 三批对象中的若干字节。三个键都在 B，对应同一个远端 Master。此例固定同一 SDK 客户端、同一租户、同一会话，所有目标行都需要从远端读。A 为推理机上的 Worker，B 为数据所在 Worker。Master 是目录服务角色，可以与 A 或 B 同进程。

| 调用 | SDK → A 的 worker 模式 | A → Master | A → B | client 模式 SDK → B | 单边 READ 的实际内容 |
|---|---|---|---|---|---|
| 第 1 批 | `Get(READ,k0,k1)` | `QueryMeta(k0,k1)` | `BIND(k0,k1)` | `Get(BIND,k0,k1)` | 两个对象被选中的区间 |
| 第 2 批 | `Get(READ,k1)` | 无 | 无控制 RPC | 无控制 RPC | k1 本轮需要的区间 |
| 第 3 批 | `Get(READ,k1,k2)` | `QueryMeta(k2)` | `BIND(k2)` | `Get(BIND,k2)` | k1、k2 本轮需要的区间 |
| 正常关闭 | `Get(CLOSE)` | 无 | `RELEASE` | `Get(RELEASE)` | 无 |

两种模式分别执行。worker 模式的第二批仍有 SDK → A 请求、窗口分配、READ 和共享内存交接。client 模式直接连接持有对象的 Worker，绑定时只查该 Worker 的本地表。两者的授权命中均不保证 HBM 或本地 DRAM 已缓存该行。若框架已在上游满足全部缺行，这一批不会进入本表。

应用的前缀 `resolve`、DataSystem 的 `QueryMeta`、`BIND` 和传输层连接是四个不同动作。新对象、窗口轮换、多个 Master、多个数据 Worker 会改变调用数。SDK `rpc_calls` 在 `NativeReadRpc` 内按逻辑请求计数，无法得出 A → Master、A → B、底层重试或建连次数。见 `client/object_cache/object_client_impl.cpp:3109-3135,3163-3208,3239-3313`。

## 从一个 KV 对象键到四类本地表

`k` 表示上游的 DS 对象名，`K` 表示 Worker 内部键。有租户时 `K = tenantId + K_SEPARATOR + k`，否则 `K = k`。`IndexedMemorySize` 去掉至最后一个 `$` 的前缀，匹配 `hs1.<hex64>.m.data2.<hex64>.<bytes>.<hex64>` 或 `data3`。长度为正且无前导零，原键至多 512 字节。该函数只做格式和长度解析，未计算内容摘要。Master、B 的对象表都用完整 `K`，行号、offset 和长度只参与读取计划。

依据为 `common/iam/tenant_auth_manager.cpp:182-192,207-217`、`worker/object_cache/interval_owner_hints.h:35-78`、`worker/object_cache/packed_intervals.h:88-121`。

| 所在进程与结构 | 索引与具体容器 | 值及用途 | 并发与有效期 |
|---|---|---|---|
| A 的拓扑视图 | `RoutingSnapshot.sortedOwners_` 为有序 `vector<RoutingOwnerEntry>` | 哈希区间定位负责目录的节点。`BatchRouteDecision.perKeyDecision` 保存本批路由 | 批量获取只读快照并记录 `routingVersion`。`RoutingCache` 只在这次批处理内复用 |
| Master 的 `OCMetadataManager` | `array<MetaTableShard,64>`，分片内 `tbb::concurrent_hash_map<ImmutableString,ObjectMeta>`，键为 K | `ObjectMeta.meta` 保存版本、主副本地址、大小、模式、生命周期等。`locations` 为 `unordered_map<ImmutableString,AckState>`，另有 `multiSetState` 和时间戳 | `QueryMetaFromMetaTable` 在 B089 的只查目录路径用 `const_accessor`。创建等路径另持分片 `shared_timed_mutex` 的共享锁和键级独占 accessor。各键独立，无跨键快照 |
| B 的 `ObjectTable` | `SafeTable<ImmutableString,ObjectInterface>` 内部 TBB 并发哈希表，K → `shared_ptr<SafeObject<ObjectInterface>>` | `SafeObject.realObject_` 用 `unique_ptr` 管理实际对象。二进制对象提供 `GetCreateTime/GetDataSize/GetMetadataSize/GetShmUnit` | `FindIfPresent` 取得引用后短暂 `TryRLock`。对象锁为 `shared_mutex` 或 bthread 读写锁。表引用和底层内存的生命周期分开 |
| B 的 `native_read::Exports` | `unordered_map<principal+session, unordered_map<K,Pinned>>` | `Pinned = {packed::Source, NativeReadGrantPb}`。Source 持有 `shared_ptr<ShmUnit>`、`shared_ptr<ShmGuard>`、版本和头长 | 先逐键 Pin，再持 `mutex_` 核对重复键和总预算，合入会话。显式 RELEASE 才移除这份引用 |
| A 的 `nativeProxies_` | `unordered_map<principal+session, shared_ptr<Session>>` | `Session.bindings[K] → grant`，`peers[B地址] → 对端会话 UUID`，均为 `unordered_map` | 表锁保护查找与增删，单会话互斥覆盖绑定、传输、关闭。最多 4096 个代理会话 |
| SDK 进程的 `nativeReader_` | worker 模式 `unordered_set<string> proxyKeys`，client 模式 `unordered_map<string,NativeReadGrantPb> bindings`，使用 k | 前者用于控制窗口大小，后者直接装配 READ。单个 SDK 实例可跨请求复用 | `Session.mutex` 串行化。默认 `DS_NATIVE_READ_WINDOW_KEYS=32768`，新键超额时关闭旧会话后重开，整批超限则拒绝 |
| A 的 `SharedMemoryRefTable` | TBB 表一 `ClientKey → ObjectRefInfo<ShmKey>`，表二 `ShmKey → (shared_ptr<ShmUnit>,unordered_set<ClientKey>)` | 代理模式每批输出一个临时窗口，索引是新 `shm_id`，不以 K 发布副本 | `AddShmUnit` 增加客户端引用并记录过期检查，`RemoveShmUnit` 按 client 再 shm 的顺序加锁减引用 |

源码定位

- 分片与目录项见 `topology/routing/routing_snapshot.h:135-142,262-271,291`、`master/object_cache/oc_metadata_manager.h:91-98,221,1089-1102`、`master/object_cache/oc_metadata_manager.cpp:1262-1294`。
- Worker 的表和实际对象见 `worker/object_cache/object_kv.h:43`、`common/object_cache/safe_table.h:48-51,259-263`、`common/object_cache/safe_object.h:256-259`、`worker/object_cache/packed_intervals.h:124-161`。
- 授权与共享内存引用见 `common/object_cache/native_read.h:48-112`、`worker/object_cache/native_read_exports.h:30-130`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:414-465`、`common/object_cache/object_ref_info.h:434-442`、`common/object_cache/object_ref_info.cpp:128-155,201-221`。

## 代理读取的完整调用顺序

```mermaid
sequenceDiagram
    participant C as DS Client
    participant A as Worker A
    participant M as 目录 Master
    participant B as Worker B
    participant U as URMA
    loop 每批非空区间
        C->>A: NativeReadRpc → Get(READ, session, keys, counts, offsets, sizes)
        A->>A: HandleNativeRead → ReadNativeWindow → bindings.count(K)
        opt 有未绑定的键
            A->>A: BindNativeSources → QueryMetadataFromMaster → GroupKeysByMetaOwner
            loop 每个目录分组
                A->>M: QueryMeta(ids, address=A, skip_add_location=true)
                M->>M: QueryMetaFromMetaTable → SelectObjectLocation
                M-->>A: query_metas, info, not_exist_ids, deleting_versions
            end
            A->>A: ConfirmKeys → routes[address].add_requests()
            loop 每个远端地址
                A->>B: NativePeerRequest → BatchGetObjectRemote(BIND, peerSession, K, version, size)
                B->>B: ApplyPeerReadLease → Exports.Apply → packed.Pin
                B-->>A: native_read.grants, payload empty
                A->>A: CheckGrant → bindings.emplace(K, grant)
            end
        end
        A->>A: AllocateMemoryForObject(total, meta) → dest
        loop 每个相邻同地址同实例的区间组
            A->>A: native_read::Execute → bindings.find(K) → spans
            A->>U: UrmaReadRanges → PostNativeReads
            U-->>A: CQE(user_ctx, status)
            A->>A: WaitNativeReads → 检查 drained, bytes, completed
        end
        A->>A: AddShmUnit(client_id, dest, timeout)
        A-->>C: GetRspPb.objects[0], native_read
        C->>C: ValidShmWindow → SetShmObjectBuffer → GetReadMapping
    end
    C->>A: CloseNativeSession → Get(CLOSE, session)
    loop 每个 state.peers 条目
        A->>B: NativePeerRequest → BatchGetObjectRemote(RELEASE, peerSession)
        B->>B: ApplyPeerReadLease → Exports.Apply → Release
        B-->>A: native_read.session
    end
    A-->>C: GetRspPb.native_read.session
```

图中 Master 循环表示按目的节点分组，B089 允许并发查询。B 的授权 RPC 按地址顺序发出。URMA 从已授权的 B 内存读取字节，B 侧无需为每个 READ 再调用 `BatchGetObjectRemote`。A 与 Master 同进程时走本地方法。

### 本地调用栈和 RPC 边界

```text
SDK  ObjectClientImpl::ReadNativeIntervals("worker", ranges, window)
     ├─ BuildPackedRead → keys, window.sizes
     └─ NativeReadRpc(READ) → GetAvailableWorkerApi → ClientWorkerRemoteApi::Get
        ├─ PreGet → GetReqPb.native_read + read_interval_counts + offsets/sizes
        └─ GenerateSignature → DS_OC_DISPATCH(Get)                   [SDK → A]
A    WorkerOCServiceImpl::Get → ValidateWorkerState → WorkerOcServiceGetImpl::Get
     └─ Authenticate → GetPacked → packed::Validate → HandleNativeRead
        └─ ReadNativeWindow → BindNativeSources(cold)
           ├─ QueryMetadataFromMaster(cold, 0, query, false, true, true)
           │  ├─ ClusterManager::GroupKeysByMetaOwner
           │  └─ QueryMetaDataFromMasterImpl → SetQueryMetaInfo → GetWorkerMasterApi
           │     └─ RedirectRetryWhenMetasMoving → WorkerRemoteMasterOCApi::QueryMeta
           │        └─ GenerateSignature → brpcSession_ / rpcSession_->QueryMeta [A → M]
M    MasterOCServiceImpl::QueryMeta → VerifySignatureAndTimestamp
     └─ GetOcMetadataManager → OCMetadataManager::QueryMeta
        ├─ FillRedirectResponseInfos → QueryMetaFromMetaTable → SelectObjectLocation
        └─ FillRedirectResponseInfos → 填充删除版本 → TryToSubscribeCache(0)
A    CorrectQueryMetaResponse → QueryMetadataFromRedirectMaster → 合并结果 → ConfirmKeys
     └─ BindNativeSources → NativePeerRequest → CreateRemoteWorkerApi
        └─ WorkerRemoteWorkerOCApi::BatchGetObjectRemote → BatchGetObjectRemoteWrite
           └─ GenerateSignature → clientApi->Write                  [A → B]
B    WorkerWorkerOCServiceImpl::BatchGetObjectRemote → VerifySignatureAndTimestamp
     └─ PrepareBatchGetObjectRemoteReq → BatchGetObjectRemoteImpl
        └─ WorkerOcServiceGetImpl::ApplyPeerReadLease → Exports::Apply
           └─ packed::Pin → FillRequestUrmaInfo → CheckGrant → 写入 sessions_
A    rpc->Read → ReceivePayload → CheckGrant → bindings.emplace
     └─ ReadNativeWindow → native_read::Execute → UrmaReadRanges
        ├─ urma_read::Build → urma_read::Execute → PostNativeReads → WaitNativeReads
        └─ AddShmUnit → Write(GetRspPb) → SendPayload(empty)         [A → SDK]
SDK  ValidShmWindow → SetShmObjectBuffer → GetReadMapping → Session::Record
```

`BatchGetObjectRemoteWrite` 的 `Write` 指 RPC 请求发送。实际搬运数据的操作码为 READ。SDK 使用进程内 Worker API 时入口另见 `client/object_cache/client_worker_api/client_worker_local_api.cpp:178`。

| 调用段 | B089 源码 |
|---|---|
| SDK → A | `client/object_cache/object_client_impl.cpp:3109-3135,3239-3313`、`client/object_cache/client_worker_api/client_worker_base_api.cpp:374-397`、`client/object_cache/client_worker_api/client_worker_remote_api.cpp:508-557` |
| A 接收与分流 | `worker/object_cache/worker_oc_service_impl.cpp:1125-1132`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:705-770,468-490,414-465,330-411` |
| A → Master | `worker/object_cache/service/worker_oc_service_get_impl.cpp:2116-2139,2168-2313,2315-2347,2390-2403`、`worker/object_cache/worker_master_oc_api.cpp:364-395,1183-1199` |
| Master | `master/object_cache/master_oc_service_impl.cpp:268-308`、`master/object_cache/oc_metadata_manager.cpp:1176-1205,1221-1354` |
| A → B | `worker/object_cache/service/worker_oc_service_get_impl.cpp:258-327`、`worker/object_cache/worker_worker_oc_api.cpp:147-178` |
| B 接收与授权 | `worker/object_cache/worker_worker_oc_service_impl.cpp:877-911,1118-1121`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:237-255`、`worker/object_cache/native_read_exports.h:37-98` |
| A 提交和完成 | `common/object_cache/native_read.h:142-179`、`common/rdma/fast_transport_manager_wrapper.cpp:176-244`、`common/rdma/native_read_plan.h:111-142` |


### 字段如何从请求变成物理地址

| API | Input | Process | Output 与下游约束 |
|---|---|---|---|
| `PreGet → GetPacked` | `object_keys[i]`、`read_interval_counts[i]`、展平的 `read_offset_list/read_size_list` | `packed::Validate` 要求键唯一、每键至少一个区间，按起点递增、无重叠、无越界。`Group.first` 为此前各键区间数之和 | `Group{first,count,bytes,objectSize}` 分别表示区间起点、区间数、有效字节和整对象长度。禁止查 L2，`sub_timeout=0` |
| `ReadNativeWindow → SetQueryMetaInfo` | `K[i]`，`state.bindings` | 缺少授权的 K 才进入 `cold`。按目录节点分组，`req.address` 填 A 的地址，生成 `request_id` | `QueryMetaReqPb{ids, address, redirect=true, skip_add_location=true}`。`queryEtcdMeta=false` 和 `requireComplete=true` 只在 A 生效 |
| `QueryMetaFromMetaTable` | `ids[]` 与 A 的地址 | 拷贝 `ObjectMeta.meta`，补回键，选可用来源，计算 `single_copy` | `QueryMetaInfoPb{meta, address, single_copy}`。按 `meta.object_key` 关联请求，返回顺序可能改变。`address` 此时表示选中的源 |
| `BindNativeSources` | `query_metas[]` 和 `missing=set(cold)` | 每键恰好移除一次。要求版本非零、`data_size` 等于键内长度、`NONE_L2_CACHE`、无 `payload_indexs`。首选 `info.address`，为空时取 `meta.primary_address`，拒绝空地址和 A 自身 | `map<B地址,BatchGetObjectRemoteReqPb>`。每项传 `object_key/version/data_size`。`read_offset=data_size,read_size=1` 是 BIND 协议标志，B 专门校验，不请求越界字节 |
| `ApplyPeerReadLease → Exports::Apply` | A 的 `urma_instance_id`、`peerSession`、每键预期版本与长度 | `packed::Pin` 锁内校验 `IsPublished/IsBinary`、缓存有效、SHM 完整、内存模式和 `GetCreateTime == version`。`source.meta + data_size` 不得超过 `unit.size` | `NativeReadGrantPb{version,size,instance_id,urma_info}`。实例 ID 来自 B。A 按 BIND 请求次序核对数量、版本、大小、来源，写 `bindings[K]` |
| `Execute → urma_read::Build` | 按原请求顺序将相邻同实例的键组成一批。`offset/length` 使用 `Group.first+j` 访问展平数组 | 逐区间查 `bindings[K]`，验证 `offset+length ≤ grant.size`。输出累计长度必须恰好等于窗口有效容量 | `NativeReadSpan{remote,offset,length,instanceId}`。`src=seg_va+seg_data_offset+offset`，`dst=dest.data+此前有效字节和` |
| `ReadNativeWindow → SetShmObjectBuffer` | `AllocateMemoryForObject(keys.front(),total,meta,...)` 产生临时 `ShmUnit` | READ 排空、字节与完成数核对后，分配 `shm_id` 并持有用户引用 | 单个 `objects[0]` 含 `store_fd,offset,mmap_size,shm_id,data_size,metadata_size,is_seal`。SDK 将 `window.owner` 和 `window.mapping` 一起持有，按 `window.sizes` 切分 |

当 B 整段 arena 已注册，`FillRequestUrmaInfo` 取 `seg_va = unit.pointer - unit.offset`，`seg_data_offset = unit.offset + source.meta`。例如 K 内两个区间 `[64,80)`、`[320,352)` 只占 A 窗口的 `[0,16)`、`[16,48)`。第二段在 A 的起点为 16。K 内原偏移只用于源地址，不能直接加到紧凑目的窗口。

协议与地址依据为 `protos/master_object.proto:155-186`、`protos/worker_object.proto:62,349`、`protos/object_posix.proto:176`、`common/rdma/rdma_util.h:204-222`、`common/rdma/native_read_plan.h:111-142`。`Get` 可由消息队列转交线程池执行，见 `worker/object_cache/service/worker_oc_service_get_impl.cpp:739-756`。这类排队开销需与远端目录和传输耗时分开。

### 目录路由、候选副本和缺失项

1. **定位 Master。** `ClusterManager::GroupKeysByMetaOwnerImpl → LocateMetaOwnersBatch → PlacementFacade → WorkerLocator`。集中模式采用配置的 Master。分布式模式在同一快照上对 K 做 `MurmurHash3_32`，`RoutingSnapshot::FindEntry` 对有序区间做 `lower_bound` 和回绕判断。`ResolveWorker(ownerNodeId)` 检查目标 READY。成功项按 `MetaAddrInfo` 聚合，失败项按键保留。`routingVersion` 只描述拓扑。
2. **定位目录项。** Master 内部另用 `std::hash<string>(K) % 64` 选择进程内分片。B089 开启 URMA 且键数超过 128 时 `QueryMetaFromMetaTable` 允许四路并行。不可见的 `multiSetState == PENDING` 与未找到的键都进入缺失集合。`skip_add_location=true` 跳过附带数据和登记 A 的逻辑。
3. **选择持有数据的 Worker。** `SelectObjectLocation` 排除 A、自身状态为 UNACK 的来源，以及有 `CACHE_INVALID/PRIMARY_COPY_INVALID` 待处理的来源。多个候选先随机打乱。选不出时返回空地址，A 仍会尝试主地址。授权前必须依赖 B 再次检查真实对象。主地址、选中地址和目录节点可以各不相同。
4. **处理迁移和缺失。** Master 在查表前及处理未命中时检查重定向。A 对 `info[].change_meta_ids` 经 `GetPrimaryReplicaAddr(redirect_meta_address)` 再查，传 `redirect=false` 并保留 `skip_add_location`。`sub_timeout=0` 令 `TryToSubscribeCache` 直接返回。`not_exist_ids[i]` 和 `deleting_versions[i]` 需等长，A 写入本次请求的 `map<string,uint64_t> absentObjectKeysWithVersion`。若 `oc_io_from_l2cache_need_metadata` 开启，Master 将版本置零。否则在 `OCGlobalCacheDeleteManager.deleteIds_` 的 `map<string,DeleteMeta>` 上以 `K+"/"` 做 `lower_bound`，取待删除项最大版本，未找到为零。
5. **识别不完整响应。** B089 的 `ConfirmKeys` 接受显式“查无此键”作为已答复，漏答则返回查询错误、路由错误或 `K_TRY_AGAIN`。随后 `BindNativeSources` 仍要求 `missing.empty()`。两个基线的 `MasterOCServiceImpl::QueryMeta` 在调用管理器后都以 `Status::OK()` 结束，且部分串行循环未向上传播逐键返回值。必须检查结果集合，RPC 成功本身不足以证明所有对象可读。

`absentObjectKeysWithVersion` 不跨批复用。普通 `GetPacked → LoadPacked` 另有带 TTL 的正向 `IntervalOwnerHints`，可在远端失败后失效并重新查找。`GetPacked` 携带 `native_read` 时先进入 `HandleNativeRead` 并返回，绕开这张表。新会话没有通过该提示直接取得旧授权的路径。

依据为 `worker/cluster_manager/cluster_manager.cpp:150-152,1317-1325,1355-1403`、`topology/routing/worker_locator.cpp:65-145`、`master/object_cache/oc_metadata_manager.cpp:1176-1354`、`master/object_cache/oc_global_cache_delete_manager.h:207`、`master/object_cache/oc_global_cache_delete_manager.cpp:423-441`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:468-490,548-550,645-701,2244-2335`。

## 直连授权、权限与并发

```mermaid
sequenceDiagram
    participant C as 受信 DS Client
    participant B as Worker B
    participant T as B ObjectTable
    participant U as URMA
    loop 每批非空区间
        C->>C: PullNativeRanges → MatchRegistration → bindings.count(k)
        opt 有新键
            C->>B: NativeReadRpc → Get(BIND, session, cold, probes)
            B->>B: Authenticate → GetPacked → HandleNativeRead
            B->>B: Exports.Apply → packed.Pin(K, expectedVersion=0)
            B->>T: FindIfPresent(K)
            T-->>B: SafeObjType
            B->>B: 校验对象 → 构造 ShmGuard → FillRequestUrmaInfo → sessions_ 合并授权
            B-->>C: GetRspPb.native_read.grants
            C->>C: CheckGrant → bindings.emplace(k, grant)
        end
        C->>C: GetMemoryBufferHandle(total) → native_read::Execute
        C->>U: UrmaReadRanges → PostNativeReads
        U-->>C: CQE(user_ctx, status)
        C->>C: WaitNativeReads → 检查 drained, bytes, completed
    end
    opt 关闭会话或换批前绑定预算不足
        C->>B: CloseNativeSession → Get(RELEASE, session)
        B->>B: HandleNativeRead → Exports.Apply → Release
        B-->>C: GetRspPb.native_read.session
    end
```

- **请求身份。** SDK 校验注册的 `clientId` 与租户未变化，禁止切至备用 Worker。Worker 接收外部请求调用 `Authenticate`，从租户构造 K。外部授权的主体为 `"client/"+len(tenant)+":"+tenant+clientId`，Worker 间为 `"worker/"+A.urma_instance_id`。两者再拼接固定长度会话 ID。A → Master 和 A → B 的内部请求走签名与时间戳校验，B 的内部接口依赖可信 Worker 已构造正确的租户键。
- **直连限制。** `native_read_trusted_client` 默认关闭。开启后 SDK 直接向已连接的 B 发送每个新键的 `{k,0,1}` 探测。B 传入期望版本零，跳过目录版本比较，返回本地对象的实际版本。SDK 核对授权数量和必填字段。选错节点、本机对象不完整都会失败，没有在直连 BIND 内搜索其他节点的流程。整段注册也无法只靠 SDK 的区间检查提供硬件级逐对象权限。
- **并发边界。** `TryRLock` 在 Pin 结束即释放。`ShmEnable()` 为真时额外获取 `ShmGuard::TryRLatch`，随守卫最后一份引用销毁解除。复用依赖写端维持“同键同内容”，`IsPublished()` 检查 `OBJECT_PUBLISHED`，与检查 `OBJECT_SEALED` 有别。`IndexedMemorySize` 和 `NONE_L2_CACHE` 都无法单独保证内容不可变。授权建立后未逐步重新检查目录版本、TTL 或删除标志。可变键、强制撤销、跨租户共享不能直接套用。
- **传输边界。** `PostNativeReads` 在 `remoteMapMutex_` 共享锁内按地址查 `urmaConnectionMap_` 并比对实例 ID，取目的注册段，逐 WR 建立事件，按链执行 `ds_urma_post_jetty_send_wr`。`WaitNativeReads` 逐事件核对完成。一次 post 可以覆盖多个 WR。连接或段缺失时，A 只在 `K_URMA_NEED_CONNECT && wrs==0 && drained` 时尝试重连。实例重建后旧授权不能自动更新为新地址。

源码见 `client/object_cache/object_client_impl.cpp:3109-3135,3163-3237`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:98-99,237-255,374-385,414-445`、`worker/object_cache/obj_cache_shm_unit.cpp:64-97`、`common/object_cache/shm_guard.cpp:29-55,104-114`、`common/rdma/urma_manager.cpp:1610-1675`。

## 发布、复制、删除与物理回收

### 目录项怎样出现和更新

```text
WorkerOCServiceImpl::Publish
  WorkerOcServicePublishImpl::Publish → PublishImpl → PublishObjectWithLock
    PublishObject → RequestingToMaster
      IsInvalid   → CreateMetadataToMaster → CreateMeta             [Worker → Master]
      IsPublished → UpdateMetadataToMaster → UpdateMeta             [Worker → Master]
      UpdateMeta 返回 K_NOT_FOUND 时再试 CreateMeta
MasterOCServiceImpl::CreateMeta
  OCMetadataManager::CreateMeta → CreateMetaForBinaryFormat
    新键 → CreateMetaFirstTime → PersistCreatedMeta → SetMetaInfo
    已有键 → CheckExistenceOpt / CheckBinaryFormatParamMatch → DoBinaryCacheInvalidationUnlocked
Worker  成功响应的 version → SetCreateTime(publishVersion) → packed::Pin 读取 GetCreateTime()
```

这是普通单对象 Publish 的一条路径，批量创建另有 `CreateMultiMetaNtx/Tx`。首次创建用 Master 的微秒时间戳作为版本，`SetMetaInfo` 将发起 Worker 设为 `primary_address` 和 ACK，清除 value 内重复的 `object_key`。查询时从表键补回。`NONE_L2_CACHE` 对应 `ROCKS_ONLY`，元数据持久化开启时 `ObjectMetaStore` 维护 RocksDB。位置记录以 `workerAddr+"_"+K` 为键，空串表示 ACK，`"0"` 表示 UNACK。目录持久化不能恢复已经丢失的纯内存 KV 字节。

普通复制开启且允许新增位置时，查询可把 A 登记为 UNACK。`CreateCopyMeta → ProcessCopyMetaHelper` 检查版本并确认 ACK，旧版本上报被忽略，超过当前版本报错。原生 READ 使用 `skip_add_location`，没有把只含部分区间的 A 窗口登记成可供其他 Worker 读取的整页副本。

见 `worker/object_cache/worker_oc_service_impl.cpp:422`、`worker/object_cache/service/worker_oc_service_publish_impl.cpp:112-159,211-237,272,318,382,433`、`master/object_cache/master_oc_service_impl.cpp:121`、`master/object_cache/oc_metadata_manager.cpp:462-515,660-716,806,910,1064-1092,1141-1174,3770-3782`、`master/object_cache/store/object_meta_store.cpp:552,596-606`。

### 删除一条目录记录与释放一段内存

```mermaid
sequenceDiagram
    participant W as 发起删除的 Worker
    participant M as Master
    participant B as 持有副本的 Worker
    participant A as Worker A 或受信 DS Client
    W->>M: DeleteAllCopyMeta(object_keys 或 ids_with_version)
    M->>M: FindNeedDeleteIds → GetMetaInfoAndSetDeleting
    M->>B: DeleteNotification(keys, versions)
    B->>B: DeleteObjectFromNotification → ClearObject → SafeTable.Erase
    B-->>M: DeleteObjectRspPb
    M->>M: ClearMetaInfo → ClearOneMetaInfo → table.erase
    M-->>W: DeleteAllCopyMetaRspPb
    Note over B,A: 这里展示先删目录、后独立退租的交错。旧 ShmUnit 仍可能被持有
    alt Worker A 关闭代理子会话
        A->>B: BatchGetObjectRemote(RELEASE, peerSession)
        B->>B: ApplyPeerReadLease → Exports.Apply
    else 受信 Client 关闭直读会话
        A->>B: Get(RELEASE, session)
        B->>B: HandleNativeRead → Exports.Apply
    end
    B->>B: Exports.Release → retired.swap → sessions_.erase
    Note over B: 锁外析构 retired。最后一个引用释放后才可归还内存
```

上图为通知成功的一种顺序。删除可以先于或晚于授权释放，Master 也可异步应答。需要分别观察四个事件。

| 事件 | 实现与语义 |
|---|---|
| 删除请求和目录版本检查 | `WorkerOcServiceDeleteImpl::DeleteAllCopyImpl → DeleteAllCopyWithLock → DeleteAllCopyMetaFromMaster` 分组发请求。`MasterOCServiceImpl::DeleteAllCopyMeta → OCMetadataManager::DeleteAllCopyMetaImpl` 组装 `DeleteObjectMediator`，按记录位置和版本组织通知。`ClearMetaInfo` 跳过更新版本及 PENDING 项，普通删除遇到通知失败会跳过对应键 |
| Worker 移除可查对象 | `NotifyDeleteAndClearMeta → NotifyWorkerDelete → OCNotifyWorkerManager::DoNotifyWorkerDelete → DeleteNotificationSend/Receive`。接收端 `MasterWorkerOCServiceImpl::DeleteNotification → DeleteCopyNotification → DeleteObjectFromNotification`。取得对象写锁后 `ClearObject → SafeTable::Erase` 对照条目身份、`DeleteObject` 后从 TBB 表移除。淘汰还会走 `EvictObject` 的 DELETE 或 FREE_MEMORY 分支 |
| B 解除读授权 | `Exports::Release` 在互斥锁内交换出整个会话，扣减 `keys_/bytes_`，锁外销毁旧表。默认 `native_read_pool_mb=0` 禁用。启用后按完整对象大小计费，同会话重复键复用原授权，跨会话重复计费。最多 `2^20` 个绑定。`ShmUnit::~ShmUnit → FreeMemory` 归还内存或放开底层 owner。普通表删除不遍历 `Exports`，不能据此确认解除授权 |
| A 或 SDK 释放返回窗口 | A 的临时 `shm_id` 按客户端共享内存引用回收。直连模式由 `window.owner` 持有 SDK 的 `BufferHandle`。这些目标窗口与 B 的源授权独立，消费者须保留到最后一个 CUDA 操作完成 |

源码见 `worker/object_cache/service/worker_oc_service_delete_impl.cpp:75-105,145-185,188-210,228-320`、`master/object_cache/master_oc_service_impl.cpp:420-454`、`master/object_cache/oc_metadata_manager.cpp:1774-1835,1880-1917,1940-2025,2081-2142`、`master/object_cache/oc_notify_worker_manager.cpp:520-546,597-662`、`worker/object_cache/master_worker_oc_service_impl.cpp:205-226`、`worker/object_cache/service/worker_oc_service_crud_common_api.cpp:263-290`、`common/object_cache/safe_table.h:489-518`、`worker/object_cache/worker_oc_eviction_manager.cpp:420-458,1316-1352`、`common/shared_memory/shm_unit.cpp:54-103`。

**异常及部署限制。** `native_read::Execute` 在提交前保存目的窗口，确认 `drained` 后才清除隔离引用，并检查 `completed == wrs` 与总字节。未排空时 `CloseNativeSession` 拒绝解除授权。正常 CLOSE 逐 B 发 RELEASE，B 对重复释放返回成功。当前 `Exports` 未实现按会话超时自动撤销或与 Master 删除联动。客户端异常退出、部分 B 成功后另一 B 失败、关闭响应丢失都要专门核对源端预算。自动回收前要能证明旧发起者无法继续 DMA，不能仅依赖超时。见 `common/object_cache/native_read.h:72-81,142-179`、`client/object_cache/object_client_impl.cpp:3144-3160`、`worker/object_cache/native_read_exports.h:75-125`。

## 主线对照与复核方法

| 项目 | B089 | 主线 `27b504399e37` |
|---|---|---|
| 冷键目录调用 | 六参数，最后三个为 `queryEtcdMeta=false,skipAddLocation=true,requireComplete=true` | `QueryMetadataFromMaster(cold,0,query,true)`，最后一个参数仅为 `skipAddLocation`。`worker/object_cache/service/worker_oc_service_get_impl.cpp:492-520,3253-3274` |
| 分组与结果 | `ClusterManager`、`MetaAddrInfo`、`ConfirmKeys` | `MetadataRouteResolver::GroupOwners → placement_->LocateBatch`，保留 `topologyVersion` 和逐键失败，按 `HostPort` 分组。`ProcessQueryMetadataResults` 合并结果，`BindNativeSources` 再检查缺失集合。`worker/metadata_route_resolver.cpp:89-126`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:3214-3288,3290-3336` |
| Master 查表 | 只查目录走 `const_accessor`，大批次可并行 | 同为 64 分片，`QueryMetaFromMetaTable` 使用独占 `accessor` 并串行遍历。`skip_add_location` 仍跳过内联数据和登记。`master/object_cache/oc_metadata_manager.h:1234-1246`、`master/object_cache/oc_metadata_manager.cpp:1460-1509`、`master/object_cache/master_oc_service_impl.cpp:335-374` |
| B 的源校验 | `FindIfPresent`，只接受已发布的完整二进制对象 | `table.Get(key,entry)`，额外排除 `IsAppend()`。`worker/object_cache/packed_intervals.h:128-151` |

复核时固定三个批次的键和区间，分别记录 SDK `batches/rpc_calls/binds/hits/bytes/wrs/posts/completed/rotations`，在 A 按 `request_id` 关联 `QueryMeta`，在 B 按去标识化会话统计 BIND、RELEASE 和仍持有的字节。另测同键共享、目录迁移、过期版本、并发删除、进程退出、零提交重连和部分完成。将 SDK 计数、Worker 服务日志、实际 URMA 完成三者对齐后，再判断热批次省下多少 RPC，以及持有授权延后了多少内存回收。
