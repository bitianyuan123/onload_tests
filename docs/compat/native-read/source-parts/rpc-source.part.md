## DataSystem C++ 读调用链与 RPC 边界

沿用 D 的块 17。源对象名记为 `k`，Worker 鉴权后使用的键记为 `K`。本例一个对象、三个区间，共 2,336 B。假设推理进程需要真实取数，A 和 B 是不同 Worker，忽略轮换、重试和断线。表中的控制调用按一次已组成的 C++ 批次计算。

| 路径 | 本批含未授权对象 | 本批所有对象已授权或已在本机 | 字节落点 |
|---|---|---|---|
| `worker` | Client 调 A 的 `Get(READ)`。A 查目录，按源地址向 B 发 `BatchGetObjectRemote(BIND)` | Client 仍调用一次 A 的 `Get(READ)`，A 跳过目录和 BIND | A 发起 READ，落到 A 的临时共享窗口 |
| `client` | Client 直接向指定 B 发 `Get(BIND)`，不在此分支查 Master | 无本批原生控制 Get，仍提交 READ 并等待完成 | 推理进程发起 READ，落到其自身注册内存 |
| `off` 的本机命中 | 无原生授权步骤 | 独立部署仍调用 A 的 `Get` | 普通整页可返回 SHM 映射，packed 返回按区间复制的 RPC 数据 |

### Python 元组怎样进入 C++

{{src B python/yr/datasystem/kv_client.py 665-686}}

{{src B python/yr/datasystem/kv_client.py 191-212}}

{{src B python/yr/datasystem/kv_client.py 213-226}}

`groups[k]` 保存 `(offset,size,原序号)`。同一键的区间按偏移排序，检查非重叠、对象边界以及每键 256 段、整批 10,000 段和 64 MiB 限额。返回值先按键切，再按原序号还原。一次 Python 上层调用仍可能在这之前被 SDK 拆成几批。

{{src B src/datasystem/pybind_api/pybind_register_kv.cpp 595-595}}

{{src B src/datasystem/pybind_api/pybind_register_kv.cpp 263-284}}

绑定层释放 GIL 并把 `ByteInterval` 转成 `ReadParam`。每个 `NativeReadPage` 引用同一批次的 `Window`，按 `sizes` 推进起点。多个页共享输出窗口的寿命，和远端源分配的固定分开管理。

{{src B src/datasystem/protos/object_posix.proto 164-174}}

{{src B src/datasystem/protos/object_posix.proto 183-194}}

`session` 是会话标识，`operation` 选择绑定、读、释放、关闭。返回 `grants` 描述各键的授权，`hits/binds` 记录绑定复用和新建，`posts/wrs/completed/rails/bytes` 表示传输提交及完成情况，`bind_ns/read_ns` 是分段计时。这里的命中不等价于 attention 的行命中。

### 从 ReadNativeIntervals 到 Worker 的 Get

`ObjectClientImpl::ReadNativeIntervals` 持有会话锁，先用 `BuildPackedRead` 生成去重键和每键输出长度，检查模式和绑定额度。下段的 `mode` 决定在哪个进程提交单边 READ。代理返回的 `objects[0]` 描述整批窗口，`keys.front()` 仅用于构造本批 Buffer。

{{src B src/datasystem/client/object_cache/object_client_impl.cpp 3280-3304}}

`NativeReadRpc` 把操作码和会话 ID 放入标准 `GetParam`，拒绝切换到备用 Worker。`rpc_calls` 在调用 `worker->Get` 前增加，包含控制请求及失败尝试，不含 Worker 再发起的目录和绑定 RPC。

{{src B src/datasystem/client/object_cache/object_client_impl.cpp 3109-3136}}

`ClientWorkerRemoteApi::Get → ClientWorkerBaseApi::PreGet` 生成 `GetReqPb`。本例代理读的 `object_keys=[k]`、`read_interval_counts=[3]`、`read_offset_list=[25112,26864,31536]`、`read_size_list=[584,584,1168]`。直读冷键只发 `(k,0,1)` 探测，真实区间保留在 Client。

{{src B src/datasystem/client/object_cache/client_worker_api/client_worker_base_api.cpp 390-409}}

跨进程入口为 `ClientWorkerRemoteApi::Get → GenerateSignature → DS_OC_DISPATCH(Get)`。服务端 `WorkerOCServiceImpl::Get → ValidateWorkerState → WorkerOcServiceGetImpl::Get → Authenticate`。带区间计数的请求转入 `GetPacked`，启用消息队列时可转交线程池。普通整页读绕开此分支。

{{src B src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp 548-560}}

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 468-490}}

`GetPacked` 先把 `k` 转为 `K`，校验区间并构造 `Group{first,count,bytes,objectSize}`。有 `native_read` 时进入 `HandleNativeRead`。直读的 BIND 在 B 上执行，期望版本填零。代理 READ 在 A 上执行，要求本地 SHM 和已注册的 URMA 内存池。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 414-434}}

### A 的冷键怎样定位到 Master 和 B

A 按 `principal+session` 查 `nativeProxies_.sessions`，进入会话互斥区。`ReadNativeWindow` 只让缺少授权的键进入 `BindNativeSources`。`hits` 是授权命中的对象数，不能当作本机缓存命中的行数。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 330-349}}

B089 调用 `QueryMetadataFromMaster(cold,0,query,false,true,true)`，即不订阅、不另查 etcd 元数据、跳过副本登记并要求答复完整。`ClusterManager::GroupKeysByMetaOwner` 按目录节点拆批。下段展示单个目标的请求、重定向与响应处理。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 2116-2140}}

`SetQueryMetaInfo` 用新 UUID 标识这次查询。请求的 `address` 填 A，`ids` 填租户键。回复中的 `QueryMetaInfoPb.address` 表示所选的数据源。两处地址含义不同。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 2390-2403}}

同进程目录走 `WorkerLocalMasterOCApi::QueryMeta → masterOC_->QueryMeta`。跨进程由 `WorkerRemoteMasterOCApi::QueryMeta` 发送签名请求，见 `worker/object_cache/worker_master_oc_api.cpp:376–389`。一个框架读批可能对应多个 Master 和多次重试。

### Master 查对象表并组织回复

`MasterOCServiceImpl::QueryMeta` 先验签再取得 `OCMetadataManager`。管理器先分离需重定向的键，调用 `QueryMetaFromMetaTable`，再检查未命中键是否发生迁移。以下为验签后的服务入口与管理器最终填入的缺失结果。

{{src B src/datasystem/master/object_cache/master_oc_service_impl.cpp 281-309}}

{{src B src/datasystem/master/object_cache/oc_metadata_manager.cpp 1221-1247}}

{{src B src/datasystem/master/object_cache/oc_metadata_manager.h 91-98}}

{{src B src/datasystem/master/object_cache/oc_metadata_manager.h 221-221}}

{{src B src/datasystem/master/object_cache/oc_metadata_manager.h 1089-1102}}

{{src B src/datasystem/protos/worker_object.proto 349-361}}

| Master 保存的字段 | 用途 |
|---|---|
| `ImmutableString K → ObjectMeta` | 分片内的并发哈希表。键是租户隔离后的对象名，`meta.object_key` 在构造响应时可以从表键补回 |
| `meta.data_size/version/life_state` | 校验对象长度、对照创建版本、过滤不可用状态 |
| `meta.config/primary_address/ttl_second/existence` | 数据格式与存储属性、主位置、过期策略和存在性条件 |
| `meta.device_info/is_recovered` | 设备对象信息和恢复标志。本链使用主机二进制对象 |
| `locations[address] → AckState` | 可选位置的确认状态。Master 选出的地址尚不包含单边 READ 所需的注册描述 |
| `value / multiSetState / multiSetTimestamp` | 普通元数据的附加整数及批量写状态和时间。`value` 不存 KV 字节。查找时不会把未完成的批量写当作有效源 |

Master 内部按 `std::hash<string>(K)%64` 选分片，查 `metaShards_[shardIdx].table`。本次 `skip_add_location=true`，B089 取 `const_accessor`。查到 `PENDING` 也不交付。`SelectObjectLocation` 过滤请求方 A、未确认副本及待失效位置，返回候选地址。

{{src B src/datasystem/master/object_cache/oc_metadata_manager.cpp 1262-1275}}

`infos` 逐项移入 `rsp.query_metas`。启用 URMA 且本批超过 128 个键时，B089 可以并行查表。A 依据 `meta.object_key` 关联结果，不能假定回复顺序等于请求顺序。见 `master/object_cache/oc_metadata_manager.cpp:1296–1348`。

**需要逐键复核。** B089 的 `MasterOCServiceImpl::QueryMeta` 保存管理器返回值后，函数末尾返回 `Status::OK()`。前面的验签和获取管理器仍可直接报错。A 的 `ConfirmKeys` 和下段 `missing` 检查防止把不完整的成功回复用作读授权。

### A 向 B 绑定对象，B 只回复授权描述

`BindNativeSources` 首选回复的 `address`，为空时尝试 `primary_address`。要求目标在远端，版本非零，键内长度等于目录长度。`read_offset=data_size,read_size=1` 是本协议的识别字段，接收端必须走 BIND 分支，不能按普通读访问页尾之后的字节。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 286-308}}

A 为每个 B 保存独立会话 ID。`NativePeerRequest` 调用 `BatchGetObjectRemoteWrite` 发送 **RPC 请求**，回复只带描述符，数据面在稍后由 A 发起 READ。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 258-284}}

B 的 `WorkerWorkerOCServiceImpl::BatchGetObjectRemote` 验签后调用 `PrepareBatchGetObjectRemoteReq → BatchGetObjectRemoteImpl`。普通远端 packed 和授权复用同一个服务入口，由 `has_native_read()` 分流。

{{src B src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp 1114-1127}}

`ApplyPeerReadLease` 从请求提取 K 与目录版本，使用 A 的 URMA 实例身份标识调用方。直接 Client 的 BIND 则使用租户和注册客户端 ID。两条路径都进入 `Exports::Apply`。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 237-256}}

{{src B src/datasystem/worker/object_cache/object_kv.h 42-52}}

{{src B src/datasystem/common/object_cache/safe_table.h 47-51}}

{{src B src/datasystem/common/object_cache/safe_table.h 258-263}}

{{src B src/datasystem/worker/object_cache/packed_intervals.h 124-129}}

Worker 的 `ObjectTable` 查 `K → shared_ptr<SafeObject<ObjectInterface>>`。`FindIfPresent` 取表项指针，随后对象本身仍需加锁检查。`Source.unit` 持有共享内存分配，`meta` 是该分配内的元数据字节数，`version` 是创建版本，`guard` 保持访问所需的资源。计算载荷起点时需跳过元数据，避免把 DS 头部当作 KV 首行。

B089 的 `packed::Pin` 经 `ObjectTable::FindIfPresent` 查本机对象，短持对象读锁并检查状态、大小及版本。代理模式要求版本匹配，直读使用本机对象当前版本。返回后由 `Source` 持有原分配和按配置取得的读闩。

{{src B src/datasystem/worker/object_cache/packed_intervals.h 131-160}}

B 将源内存段、数据偏移、版本、大小和实例号装入 grant。会话表按整对象大小计费。通过预算与重复键检查后才合入会话。三段区间共用这份授权。

{{src B src/datasystem/worker/object_cache/native_read_exports.h 54-74}}

A 在返回路径按 BIND 请求次序逐一核对，写入 `state.bindings[K]`。下次读同对象的其他区间，整个目录查询和 BIND 分支均可跳过。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 309-328}}

### 直读冷键和两种模式共用的 URMA 提交

`PullNativeRanges` 从推理进程的 `nativeReader_.bindings[k]` 取授权。冷键向已连接的 B 发一次 `Get(BIND)`，经前述 `GetPacked → HandleNativeRead → Exports::Apply` 返回。若指定 B 没有可读对象，直读不会自动重新选择其他副本。热键直接进入窗口分配。

{{src B src/datasystem/client/object_cache/object_client_impl.cpp 3185-3208}}

Client 从注册池取得 `BufferHandle`。代理则由 A 的 `ReadNativeWindow` 分配 `ShmUnit`，按原顺序把相邻且来源实例一致的键分组。两者各自在本进程执行 `native_read::Execute → UrmaReadRanges`。只有尚未投递 WR、已确认排空且错误码为 `K_URMA_NEED_CONNECT` 时才允许刷新连接重试。

{{src B src/datasystem/client/object_cache/object_client_impl.cpp 3209-3235}}

`urma_read::Build` 把各区间换算成物理地址并按可用路径切分。`ReadWork::Prepare` 为每个片段设置一个源 SGE 和一个目的 SGE，通过 `next` 串联。`PostNativeReads` 对每条 WR 登记事件和 `user_ctx`，再投递整条链。三个区间不保证恰好三次提交。

{{src B src/datasystem/common/rdma/urma_manager.cpp 1571-1586}}

{{src B src/datasystem/common/rdma/urma_manager.cpp 1642-1669}}

完成线程 `PollJfcWait → CheckAndNotify` 用 `user_ctx` 查事件，提交线程 `WaitNativeReads → WaitToFinish` 逐项核对。代理读完成后 A 按组累加计数，登记一次输出 SHM 引用，写入 `GetRspPb.objects[0]`。Client 使用 `SetShmObjectBuffer → GetReadMapping` 获得本进程地址。直读直接持有本进程窗口。两种模式均在 GPU 消费后再释放输出。

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 387-412}}

### 普通本机 Get 和远端 packed 对照

| 入口 | A 上的实际分支 | 返回行为 |
|---|---|---|
| `GetReadOnlyBuffers`，整页 | `ObjectClientImpl::Get → GetBuffersFromWorker → Get → TryGetObjectFromLocal → RLockGetObjectFromMem` | 本机 SHM 可用时，`ReturnToClient` 返回对象映射信息。纯本机命中无需查目录，Client 仍需调用 Worker |
| `ReadIntervals`，普通偏移读 | `ObjectClientImpl::Read → GetBuffersFromWorker` 传入 `ReadParam` | 没有 `read_interval_counts`，不进入 `GetPacked` |
| `ReadPackedIntervals` | `GetPacked → LoadPacked` 先查 A 的对象表。命中后按区间复制到 `RpcMessage` | `SendPayload → SetNonShmObjectBuffer`。普通本地 packed 有 CPU 复制 |
| 普通 packed 在 A 缺失 | `ownerHints_->Find` 或查目录，`FetchPacked → BatchGetObjectRemote → ReadPackedSources` | URMA 可用时 B 向 A 的注册窗口写入，随后 A 向客户端返回 payload。未使用 URMA 时 B 返回 RPC 数据 |

{{src B src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 529-551}}

{{src B src/datasystem/worker/object_cache/packed_intervals.h 163-174}}

### 主线中影响读路径的差异

主线冷键调用改成四参数，末项仅表示 `skipAddLocation`。路由由 `MetadataRouteResolver::GroupOwners` 分组，见主线 `worker/object_cache/service/worker_oc_service_get_impl.cpp:3253–3271`。调用方仍用 `missing` 检查各键，另排除追加对象。

{{src M src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp 492-514}}

主线 `QueryMetaFromMetaTable` 使用独占 accessor，跳过登记时也取得该锁。逐项查表与 B089 大批并行实现的并发度不同，不能直接沿用其时延数据。B 的 `Pin` 改用 `table.Get`，同样拒绝追加对象，见主线 `worker/object_cache/packed_intervals.h:128–142`。

{{src M src/datasystem/master/object_cache/oc_metadata_manager.cpp 1480-1508}}
