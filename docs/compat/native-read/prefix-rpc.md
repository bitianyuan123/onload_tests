# 前缀准入与普通 Get 的跨进程调用栈

[设计总览](design.md) · [框架页表和多步 decode](framework.md) · [对象和引用](metadata.md) · [区间与原生 READ](transport.md) · [验证范围](README.md)

下文对照 DataSystem B089 `2833f598de7e` 和主线 `27b504399e37`。代码位置分别从这两个仓库根目录计算。默认部署是推理进程通过 SDK 连接独立的本地 Worker A，数据可能在 Worker B。Master 表示负责该键的元数据服务，可以与 Worker 同进程。时序图中的跨组件调用只有实际走远程 stub 时才是网络 RPC。

**本轮内存模式的准入有两条路径。** B089 用 `query_object_sizes → QuerySize → QueryMeta`。主线用 `exist → Exist`，Worker 本地不能确认的键才进入 `BatchExists`。两版均只对探测命中的 manifest 再调用普通 `get`。主线仅在 `durable=True` 时走本文的 `QuerySize` 旁支。

## 1. 一个 page key 如何成为一组 ObjectRef

`hisparse_onload/bridge.py:90` 导入的是安装的 `yr.datasystem.hisparse.HiSparseStore`。联合前缀查找使用 `_reader`，私有写入使用 `_writer`。即使 `native_read_mode=client` 令 `_native_reader` 指向连接 B 的写端，查询 manifest 仍然走 `_reader`。`host_only` 的调度侧也不启动物理 READ 会话。

```mermaid
sequenceDiagram
    participant F as PrefixScheduler 或 PrefixLookup
    participant S as HiSparseStore
    participant C as KVClient
    participant A as Worker A
    participant M as 元数据服务
    participant B as Worker B
    alt 调度器匹配
        F->>S: resolve(page_keys)
    else 页源获取准入快照
        F->>S: resolve_snapshot(page_keys)
        S->>S: _ResolvedPages.__init__
        opt 启用活跃清单缓存
            S->>S: _LiveManifests.lookup(page_keys)
        end
    end
    S->>S: _resolve_unique → _key → _read_records
    loop 每批最多 1000 个未命中的唯一 manifest 键
        alt B089 或主线持久化
            S->>C: _present → query_object_sizes(keys)
            C->>A: QuerySize(object_keys)
            A->>A: QueryMetadataFromMaster → GroupKeysByMetaOwner
            loop 每个目录分组，按需处理重定向
                A->>M: QueryMeta(ids, skip_add_location=true)
                M-->>A: query_metas, not_exist_ids 或错误
            end
            A-->>C: sizes, last_rc
            C-->>S: 按输入顺序的大小数组
        else 主线内存模式
            S->>C: _present → exist(keys)
            C->>A: Exist(object_keys, is_local=false)
            A->>A: IsLocalObject → existKeys, nonLocalKeys
            opt 存在未确认键
                A->>M: QueryExistMetadata → BatchExists(object_keys, source_worker)
                M-->>A: not_exist_indices, info, meta_is_moving
            end
            A-->>C: exists
            C-->>S: 按输入顺序的布尔数组
        end
        opt 探测有命中的 manifest
            S->>C: get(hits)
            C->>A: Get(object_keys)
            A->>A: TryGetObjectFromLocal
            opt 本机无有效副本且需远端字节
                opt 无可用位置提示
                    A->>M: QueryMeta(ids)
                    M-->>A: address, version, data_size
                end
                A->>B: BatchGetObjectRemote 或 GetObjectRemote
                B-->>A: 响应与数据完成
            end
            A-->>C: GetRspPb.objects 或 payload_info
            C->>C: CopyDataWithRLatch
            C-->>S: bytes[]
            S->>S: json.loads → _manifest_refs
        end
    end
    alt resolve
        S-->>F: 按输入顺序的角色表列表，缺页为 None
    else resolve_snapshot
        S-->>F: _ResolvedPages，尚未 retain
    end
```

| 阶段 | 输入与本地处理 | 输出及持有者 |
|---|---|---|
| 组键 | `_identifier(x)=SHA256(UTF8(x)).hexdigest()`。`scope="hs1."+_identifier(namespace)+(".p" if durable else ".m")` | `manifest_key=scope+".manifest."+_identifier(page_key)`。Worker 鉴权后再构造带 tenant 的内部键。不要把已摘要的框架 page key 直接拿去查 DS |
| 去重 | `resolve` 在此次调用内去重。`resolve_snapshot` 构造 `_ResolvedPages`，若配置 live manifest 预算，可命中当前进程已有的受保护记录 | 快照的 `_pages` 是只读 `MappingProxyType`。普通 `resolve` 不主动使用 `live.lookup`。读同一快照不重走查询，重新准入可能重查 |
| 探测 | `_read_records` 按唯一键分组。B089 取 `size>0`，主线内存模式用 `exist` 返回的布尔值 | B089 的尺寸是 manifest 的序列化长度。主线内存模式到 `get` 后才有 `len(value)`。两者均未固定物理内存 |
| 解码 | `get(hits) → json.loads → _manifest_refs`。核对 `record.page`、`type`、非空 `shards`、对象键作用域、确认策略 | `role → ObjectRef(key,size,digest,durable,op_id,chunk_bytes,chunk_digests)`。框架另行核对完整角色集合。公开引用不包含远端指针、URMA 访问凭据或永久租约 |
| 保留 | `PrefixLookup.retain(key)` 持有逻辑引用，之后按层、按块绑定。快照本身不为每个候选永久占用数据内存 | decode 命中框架页表时直接取得 `ObjectRef`。是否还需获取字节、建立或更新物理读租约由读取路径判断 |

源码定位见 B089 `python/yr/datasystem/hisparse.py:50`、`python/yr/datasystem/hisparse.py:73`、`python/yr/datasystem/hisparse.py:983`、`python/yr/datasystem/hisparse.py:1316`、`python/yr/datasystem/hisparse.py:1436`、`python/yr/datasystem/hisparse.py:1502`、`python/yr/datasystem/hisparse.py:1850`、`python/yr/datasystem/hisparse.py:1946`。主线对应快照、读取和解析在 `python/yr/datasystem/hisparse.py:973`、`python/yr/datasystem/hisparse.py:1492`、`python/yr/datasystem/hisparse.py:1936`。

**如何估算调用次数。** 设一次解析需要查询 1001 个不同且未缓存的 manifest，两批都有命中，则发起两次存在性探测和两次 `get`。内存模式下，探测分别为 B089 的 `query_object_sizes` 或主线的 `exist`。若第二批没有命中则只有一次 `get`。这是 Python 调用数。按 Master 分组、重定向、RPC 重试、远端物化、后续逻辑引用操作都可能增加实际消息量。两次调用之间对象消失时，`_read_records` 报错，不将空内容交给解码。

## 2. 两版如何判断 manifest 存在

### 2.1 主线内存模式的 Exist

`python/yr/datasystem/hisparse.py:1487` 的 `_present` 对易失对象直接返回 `client.exist(keys)`。以一次正常查询、无迁移为例，SDK 先选入口 Worker。只有未在入口确认的键，才按元数据归属分组查询 Master。这两次分组使用不同的表。

```text
SDK    KVClient.exist → _client.exist → ObjectClientImpl::Exist(keys,exists,true,false)
       → RunExist
         默认 enableLocalCache_=true
           RunControlQuery → GetControlWorker → 设置 request.singleTarget
         enableLocalCache_=false
           不指定 singleTarget，RunSelectedWorkers 用 PREFERRED_META_OWNER 分组
       → ExistHandler::Run → BuildExistKeyIndexes → RunSelectedWorkers
       → RunOwnerGroup 或 RunOwnerGroupsParallel
       → DoExistRpcCallWithConnectionRetry → DoExistRpcCall
       → ObjectControlRpcClient::Exist → BuildExistRequest → dispatcher_->Invoke
       → endpoint.InvokeObjectRpc → stub.Exist
A      WorkerOCServiceImpl::Exist → ValidateWorkerState → WorkerOcServiceGetImpl::Exist
       → AuthenticateRequest → ConstructNamespaceUriWithTenantId
       → IsLocalObject → objectTable_->Get + TryRLock
       → 未确认键 QueryExistMetadata → GroupOwners → DispatchExistsGroups
       → QueryExistMetadataGroup → QueryBatchExists → RedirectRetryWhenMetasMoving
         同进程 WorkerLocalMasterOCApi::BatchExists → masterOC_->BatchExists
         跨进程 WorkerRemoteMasterOCApi::BatchExists → brpcSession_->BatchExists
Master MasterOCServiceImpl::BatchExists → OCMetadataManager::BatchExists
       → FillObjectRedirectResponses → GetShardIndex → table.find → HasReadableLocation
A      CollectBatchExistsResults → 合并 existKeys → 按输入顺序填充 ExistRspPb.exists
SDK    ObjectControlRpcClient::Exist → ContinueOwnerGroupAfterResult → FillExistResults
       → KVClient.exist → _read_records → 对命中键执行 get
```

| 数据位置 | 输入、过程与输出 |
|---|---|
| Client 进程 | `BuildExistKeyIndexes` 建 `unordered_map<string,vector<size_t>>`，同一键可对应多个结果位置。按 Worker 分组的容器是 `unordered_map<HostPort,vector<string>>`。`FillExistResults` 将分组结果还原为原序的 `vector<bool>`。`ExistReqPb` 携带 `client_id/tenant_id/token/object_keys`、`is_routed=true`、`is_local=false` 和 `query_l2cache=true`。该 Worker 分支实际调用 `BatchExists`，未因最后一个标志去读取持久层数据 |
| A Worker 本地对象表 | `IsLocalObject` 尝试读锁，要求 `IsBinary() && !IsInvalid()`。这一批本地检查共用 50 µs 预算。锁失败、未找到以及预算结束后剩余的键都放进 `nonLocalKeys: vector<string>`。命中键加入 `existKeys: unordered_set<string>` 并调用 `evictionManager_->Add`。更新淘汰信息，不写入 KV 字节，也不保证随后的 Get 一定成功 |
| A Worker 路由 | `metadataRouteResolver_->GroupOwners` 按 Master 地址聚合 `nonLocalKeys`。`DispatchExistsGroups` 每组一个结果集合和状态，多组时最后一组本线程执行，其余可由 bthread 执行，提交失败则同步执行。汇合后检查所有状态，成功才合并集合。每组 `BatchExistsReqPb` 填入 `object_keys`、当前入口地址 `source_worker` 与 `redirect=true` |
| Master 分片 | `std::hash<string>(tenant_key) % 64` 选本进程的 `metaShards_`，`TbbMetaTable::const_accessor` 查 `ObjectMeta`。未找到、`multiSetState==PENDING` 或没有可读位置时，仅返回该组请求的零基缺失下标。没有返回对象地址、字节数或内容，也没有把请求者登记为新副本 |
| 可读性条件 | `HasReadableLocation` 允许请求方本身是主副本且是唯一 ACK 位置，或存在其他 ACK 位置且其上没有待处理的 `CACHE_INVALID/PRIMARY_COPY_INVALID` 通知。只获得 `UNACK` 的远端副本不能满足这个条件 |

**错误处理。** `GroupOwners` 有逐键路由错误时，`QueryExistMetadata` 立即返回错误。目录迁移时 `RedirectRetryWhenMetasMoving` 可重试。`CollectBatchExistsResults` 检查缺失下标严格递增且不越界，重定向键必须属于原批且不能同时缺失。对改属键再发 `redirect=false` 的 `BatchExists`，目标再次改变则返回 `K_TRY_AGAIN`。SDK 校验结果数量，`K_NOT_OWNER` 可触发重定向，最终非成功状态由 Python 抛出。正常全未命中返回全 false，不触发内容 Get。

| 主线复核位置 | 源码 |
|---|---|
| Python 与 pybind | `python/yr/datasystem/kv_client.py:884`、`src/datasystem/pybind_api/pybind_register_kv.cpp:742` |
| 控制查询与路由 | `src/datasystem/client/object_cache/object_client_impl.cpp:4828`、`src/datasystem/client/object_cache/object_client_impl.cpp:8132`、`src/datasystem/client/object_cache/exist_handler.cpp:139`、`src/datasystem/client/object_cache/exist_handler.cpp:381`、`src/datasystem/client/object_cache/object_control_rpc_client.cpp:54`、`src/datasystem/client/object_cache/transport/rpc/exist_request_builder.cpp:43` |
| Worker 接收与分组 | `src/datasystem/worker/object_cache/worker_oc_service_impl.cpp:3575`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:117`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:4690`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:4577`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:4529` |
| 目录服务与协议 | `src/datasystem/worker/object_cache/worker_master_oc_api.cpp:1021`、`src/datasystem/worker/object_cache/worker_master_oc_api.cpp:1531`、`src/datasystem/master/object_cache/master_oc_service_impl.cpp:910`、`src/datasystem/master/object_cache/oc_metadata_manager.cpp:5106`、`src/datasystem/master/object_cache/oc_metadata_manager.h:1234`、`src/datasystem/protos/master_object.proto:654` |

### 2.2 B089 的 QuerySize 与主线持久化旁支

B089 的 `_present` 不区分内存和持久化。下面表格右栏只描述主线 `durable=True` 时的探测，用于核对兼容性。主线本轮内存模式不执行右栏。

| 边界 | B089 | 主线 |
|---|---|---|
| Python → C++ | `python/yr/datasystem/kv_client.py:461` → `src/datasystem/pybind_api/pybind_register_kv.cpp:441` | `python/yr/datasystem/kv_client.py:471` → `src/datasystem/pybind_api/pybind_register_kv.cpp:487` |
| 调用者 | `ObjectClientImpl::QuerySize(keys,sizes,true) → GetAvailableWorkerApi → ClientWorkerRemoteApi::QuerySize → RetryOnError → DS_OC_DISPATCH(QuerySize)` | `ObjectClientImpl::QuerySize(keys,sizes,true) → BuildTransportRequestContext → RunControlQuery → GetControlWorker → ObjectControlRpcClient::QuerySize → dispatcher.Invoke → endpoint.InvokeObjectRpc → stub.QuerySize`。按首键选择控制面入口，失败可换入口 |
| 进程内特例 | 若使用嵌入式 Worker 实现，`ClientWorkerLocalApi::QuerySize → WorkerOCQuerySize`。同机独立进程的 SHM 模式不等于嵌入式模式 | 控制查询走路由客户端。请求包含 `is_routed=true`，按请求进行鉴权 |
| Worker | `WorkerOCServiceImpl::QuerySize → WorkerOcServiceGetImpl::QuerySize → Authenticate → ConstructNamespaceUriWithTenantId → QueryMetadataFromMaster(keys,0,result,true,true,req.require_complete())` | 同名服务入口 → `AuthenticateRequest` 或 `Authenticate` → 租户键 → `CollectLocalSizes → QueryMetadataFromMaster(unresolved,0,result,true) → QuerySizes`。`CollectLocalSizes` 的本地快速判断仅适用于可读的 Append 主副本，普通 HiSparse 不可变对象仍查目录 |
| 完整性 | `require_complete` 进入协议。`ConfirmKeys` 要求每个键有元数据或明确的不存在结果，否则返回查询错误、路由错误或 `K_TRY_AGAIN` | `requireComplete` 在 Client 校验 `last_rc` 和长度。此版 `QuerySizeReqPb` 没有对应字段，Worker 对结果表中缺失的键补零 |

B089 跳转点为 `src/datasystem/client/object_cache/object_client_impl.cpp:4829`、`src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp:1364`、`src/datasystem/client/object_cache/client_worker_api/client_worker_local_api.cpp:535`、`src/datasystem/protos/object_posix.proto:578`、`src/datasystem/worker/object_cache/worker_oc_service_impl.cpp:2327`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:3338`。

主线跳转点为 `src/datasystem/client/object_cache/object_client_impl.cpp:4333`、`src/datasystem/client/object_cache/object_client_impl.cpp:1265`、`src/datasystem/client/object_cache/object_control_rpc_client.cpp:144`、`src/datasystem/protos/object_posix.proto:682`、`src/datasystem/worker/object_cache/worker_oc_service_impl.cpp:3565`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:4497`、`src/datasystem/worker/object_cache/service/worker_oc_service_append_impl.cpp:1118`。

### 2.3 QuerySize 的 Worker 到 Master 分支

```text
B089    QueryMetadataFromMaster → clusterManager_->GroupKeysByMetaOwner
        其他组提交 workerBatchQueryMetaThreadPool_，一组在当前线程执行
主线    QueryMetadataFromMaster → metadataRouteResolver_->GroupOwners
        → DispatchQueryMetadataGroups
共同    每组 QueryMetaDataFromMasterImpl → SetQueryMetaInfo
        → GetWorkerMasterApi → RedirectRetryWhenMetasMoving
          同进程 WorkerLocalMasterOCApi::QueryMeta → masterOC_->QueryMeta
          跨进程 WorkerRemoteMasterOCApi::QueryMeta → RPC QueryMeta
        → MasterOCServiceImpl::QueryMeta → OCMetadataManager::QueryMeta
        → 重定向过滤 → QueryMetaFromMetaTable → GetShardIndex → table.find
        → SelectObjectLocation → QueryMetaInfoPb
        ← CorrectQueryMetaResponse → QueryMetadataFromRedirectMaster
B089    汇总各组 → 按配置查询 etcd 元数据 → require_complete 时 ConfirmKeys
主线    ProcessQueryMetadataResults → MergeQueryMetadataResults → FinalizeAbsentQueryMetadata
共同    Worker 按原键次序回填 sizes、last_rc → SDK 复核 → Python list[int]
```

Master 的 `metaShards_[i].table` 为 `tbb::concurrent_hash_map<ImmutableString,ObjectMeta>`，`ObjectMeta.locations` 为 `unordered_map<ImmutableString,AckState>`。`PENDING` 的多键写入不作为可见记录返回。`skip_add_location=true` 禁止把仅查询尺寸的 Worker 加入副本地址表，也跳过该分支的整对象内联返回。B089 此时使用 `const_accessor`，主线仍取得 `accessor`。常规整对象读取允许登记副本时，Master 可将新地址记为 `UNACK`，后续由 Worker 确认。即便 Master 与 A 同进程，也存在路由、锁和查表成本。

| 代码位置 | B089 | 主线 |
|---|---|---|
| 查询、分组及结果处理 | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2116`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2168`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2295` | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:3184`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:3214`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:3253` |
| RPC 与同进程调用 | `src/datasystem/worker/object_cache/worker_master_oc_api.cpp:364`、`src/datasystem/worker/object_cache/worker_master_oc_api.cpp:1183` | `src/datasystem/worker/object_cache/worker_master_oc_api.cpp:383`、`src/datasystem/worker/object_cache/worker_master_oc_api.cpp:1169` |
| Master 查询入口、表和位置 | `src/datasystem/master/object_cache/master_oc_service_impl.cpp:268`、`src/datasystem/master/object_cache/oc_metadata_manager.cpp:1221`、`src/datasystem/master/object_cache/oc_metadata_manager.h:221` | `src/datasystem/master/object_cache/master_oc_service_impl.cpp:335`、`src/datasystem/master/object_cache/oc_metadata_manager.cpp:1435`、`src/datasystem/master/object_cache/oc_metadata_manager.h:239` |

**仅主线持久化旁支存在以下待验证风险。** `GroupOwners` 的逐键错误写入 `result.routeFailures`。普通 Get 在 `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2206` 显式处理该表。`QuerySize` 没有同样的检查。若仅个别键路由失败且已分组的请求全部成功，`last_rc` 可能正常，补零又使长度检查通过。上层可能把路由错误当作前缀缺失。应将已有键、确实不存在的键和路由失败键放入同一批，分别核对两版的 `last_rc/sizes`、`_present` 和框架命中长度。当前没有该异常的双机实测依据。主线内存模式的 `QueryExistMetadata` 已显式检查 `grouped.failures`，不能将此风险套到该路径。

## 3. 普通 Get 如何返回字节

`get` 与 `get_read_only_buffers` 都从同一个 `ObjectClientImpl::Get(..., vector<Optional<Buffer>>&, ...)` 进入。Python 绑定直接持有 `ObjectClientImpl`，这条路径不经过 C++ 公共 `KVClient::Get` 包装。两者的关键差异在返回时。

| 调用 | Worker 返回对象后的处理 | 实际用途 |
|---|---|---|
| `KVClient.get(keys)` | pybind 释放 GIL 执行 Get，返回后 `Buffer::CopyDataWithRLatch → std::string → py::bytes`。取不到对象或复制失败时可能得到 `None`，还需检查批状态 | 读取 manifest、receipt 等小对象。即使 Worker 在本机命中共享内存，Python 仍获得一份字节副本 |
| `KVClient.get_read_only_buffers(keys)` | pybind 移动 `Buffer` 到 `StateValueBuffer`，Python 再包装成 `ReadOnlyBuffer`，按项保留缺失值 | 普通整页读取可用 `immutable_data()` 暴露只读视图。避免 Python bytes 副本不代表免 RPC、免校验、免 H2D |
| SDK `acquire_reads(refs)` | 对此前未持有的页调用 `_load_read_batch → _get_read_buffers`。普通模式才走上述整页 Get，native 模式则把完整对象表示为 `(key,0,size)` | 生成一组 `ReadLease`。调用名本身不能判定传输后端，更不能证明只读取了缺行 |

B089 `python/yr/datasystem/kv_client.py:782`、`python/yr/datasystem/kv_client.py:812`、`src/datasystem/pybind_api/pybind_register_kv.cpp:599`、`src/datasystem/pybind_api/pybind_register_kv.cpp:634`。主线 `python/yr/datasystem/kv_client.py:782`、`python/yr/datasystem/kv_client.py:809`、`src/datasystem/pybind_api/pybind_register_kv.cpp:645`、`src/datasystem/pybind_api/pybind_register_kv.cpp:680`。B089 可传子超时，主线这两个 Python 包装在绑定里传 0。0 表示不另等未就绪对象，查表和网络调用本身仍可能等待。

### 3.1 SDK 到 Worker A

```text
B089   ObjectClientImpl::Get → GetAvailableWorkerApi → GetBuffersFromWorker
主线   ObjectClientImpl::Get → CheckLocalUbNodeAdmission
         enableLocalCache_=true
           GetWithLocalPreference → GetFromLocalWorker
           → GetAvailableWorkerApi → GetBuffersFromWorker
           入口错误时可 RecoverWorkerAndRetryGet
           符合路由回退条件时仅将剩余未返回的键交给 GetFromTransportLayer
         enableLocalCache_=false
           GetFromTransportLayer → ReadTransportRound → transportLayer_->Get 等
共同   独立 A Worker 路径
         GetBuffersFromWorker → ClientWorkerRemoteApi::Get
         → ClientWorkerBaseApi::PreGet → RetryOnError → DS_OC_DISPATCH(Get)
         → WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get
         → 鉴权 → GetRequest::Init → ProcessGetObjectRequest
```

默认使用独立 A Worker 时，本机命中也发起 Get。B089 的嵌入式 `ClientWorkerLocalApi::Get` 可以在进程内调用服务。主线禁用本地缓存或发生路由回退后，不能再假定请求经过原定 A Worker。Client 与 Worker 未启用 SHM 且使用 UB 接收路径时，若没有预先配置接收容量，还可能先 `GetObjMetaInfo` 查询大小并分批。

| 调用位置 | B089 | 主线 |
|---|---|---|
| Get 与选择入口 | `src/datasystem/client/object_cache/object_client_impl.cpp:3006`、`src/datasystem/client/object_cache/client_worker_api/client_worker_local_api.cpp:178` | `src/datasystem/client/object_cache/object_client_impl.cpp:3318`、`src/datasystem/client/object_cache/object_client_impl.cpp:5919`、`src/datasystem/client/object_cache/object_client_impl.cpp:7782` |
| 组包、执行 | `src/datasystem/client/object_cache/object_client_impl.cpp:3463`、`src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp:508` | `src/datasystem/client/object_cache/object_client_impl.cpp:6086`、`src/datasystem/client/object_cache/client_worker_api/client_worker_remote_api.cpp:524` |
| Worker 服务 | `src/datasystem/worker/object_cache/worker_oc_service_impl.cpp:1125`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:705` | `src/datasystem/worker/object_cache/worker_oc_service_impl.cpp:2112`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:876` |

### 3.2 本机 SHM 命中

```mermaid
flowchart TB
    K[GetReqPb.object_keys] -->|GetRequest.Init| Q[objects_ 与 orderedObjectInfos_]
    Q -->|TryGetObjectFromLocal| T[PreProcessGetObject]
    T -->|RLockGetObjectFromMem| E{ObjectTable.Get 与 RLock}
    E -->|对象不存在或删除中| R[remoteObjectKeys]
    E -->|已发布或封存，有效且内存完整| P[GetObjEntryParams.Create]
    E -->|缓存无效或内存不完整| W[重新 Get 和 WLock]
    W -->|KeepObjectDataInMemory 成功| P
    W -->|缓存失效| H[TryGetObjectsFromPrimaryWorker]
    H -->|取得有效本机对象| P
    H -->|需远端读取| R
    W -->|本机不能满足| R
    P -->|UpdateAfterLocalGet 且 remoteObjectCount 为零| A[ReturnToClient]
    A -->|ConstructResponse → SetShmObjectInfoPb| S[store_fd, mmap_size, offset, shm_id]
    S -->|ProcessGetResponse → GetObjectBuffers| B[SetShmObjectBuffer]
    B -->|MmapShmUnit → Buffer.CreateBuffer| C[Client Buffer]
```

1. `GetRequest::Init` 以租户内部键建立请求级 `objects_`，`orderedObjectInfos_` 保留原请求顺序。同一键重复且 offset/size 不同的普通请求有冲突检查。多区间需要独立的 packed 或 native 接口。
2. `TryGetObjectFromLocal → PreProcessGetObject → RLockGetObjectFromMem` 查 `ObjectTable`。该表为 `SafeTable<ImmutableString,ObjectInterface>`，内部 TBB 并发哈希表保存 `shared_ptr<SafeObject<...>>`。读取检查锁、二进制对象、已封存或发布、缓存有效、区间合法和 SHM 完整性。主线一般经 `ProcessLocalGetObject`，多对象且异步落盘读取可用时还有 `LocalSpillReadBatch`。
3. 已有条目但不在内存时，可能升级到写锁重新确认、从落盘恢复或向主副本获取。纯本地命中经 `UpdateAfterLocalGet → ReturnToClient` 直接返回，不为该 Get 再查 Master。此前独立的 B089 `QuerySize` 仍有目录开销。主线内存模式的 `Exist` 若全部在入口 Worker 确认，可省去这次 Master 查询，Client 到 Worker 的调用仍存在。
4. `ConstructResponse → AddObjectToResponse → SetShmObjectInfoPb` 填入对象序号、`store_fd/mmap_size/offset/shm_id/data_size/metadata_size/version`，Worker 用 `shmRefTable_` 跟踪客户端对 SHM 的使用。Client 的 `ProcessGetResponse → GetObjectBuffers → SetShmObjectBuffer → MmapShmUnit → LookupUnitsAndMmapFd → Buffer::CreateBuffer` 查找或建立映射。映射指向本进程有效地址。没有 SHM 时可能返回 `payload_info`、RPC payload 或预分配 UB 缓冲。
5. `GetRequest` 的等待、线程池排队、读写锁、SHM 引用维护、首次映射、复制和校验都可能影响 SDK 墙钟时延。仅看到 `futex` 系统调用无法区分这些等待。可用同一请求标识关联 Worker 的 `WORKER_GET_THREADPOOL_QUEUE_LATENCY`、本地处理与返回时间、Client RPC 时段，再用调度轨迹识别等待线程和唤醒来源。

| 实现 | B089 | 主线 |
|---|---|---|
| Worker 查表 | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:945`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:1329` | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:1170`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:1707`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2037` |
| 表与响应 | `src/datasystem/common/object_cache/safe_table.h:51`、`src/datasystem/worker/object_cache/worker_request_manager.cpp:46`、`src/datasystem/worker/object_cache/worker_request_manager.cpp:428` | `src/datasystem/common/object_cache/safe_table.h:51`、`src/datasystem/worker/object_cache/worker_request_manager.cpp:576`、`src/datasystem/worker/object_cache/worker_request_manager.cpp:801` |
| Client 映射 | `src/datasystem/client/object_cache/object_client_impl.cpp:3755`、`src/datasystem/client/object_cache/object_client_impl.cpp:3382` | `src/datasystem/client/object_cache/object_client_impl.cpp:6505`、`src/datasystem/client/object_cache/object_client_impl.cpp:5999` |

### 3.3 A 缺失后向 B 获取普通对象

```text
A  TryGetObjectFromRemote → ProcessObjectsNotExistInLocal
   → BatchLockForGet → AttemptGetObjectsLocally  锁内再次查本地
   → QueryMetadataFromMaster → QueryMeta          仅剩余键
   → GetObjectsFromAnywhere
     已随 QueryMeta 返回字节时 → GetObjectFromQueryMetaResultOnLock 等本地处理
     批量路径 → GetObjectsFromAnywhereBatched → 按 address 分组切批
       → BatchGetObjectFromRemoteOnLock → BatchGetObjectFromRemoteWorker
       → ConstructBatchGetRequest → WorkerRemoteWorkerOCApi::BatchGetObjectRemote
       → BatchGetObjectRemoteWrite
B  RPC BatchGetObjectRemote → WorkerWorkerOCServiceImpl::BatchGetObjectRemoteImpl
   → GetObjectRemoteBatchWrite → GetObjectRemoteHandler → GetObjectRemoteImpl
   → LockEntryForRemoteGet → LoadPayloadAndFillResponse
   具备聚合条件时 → GatherWrite → UrmaGatherWrite
A  HandleBatchSubResponse → 按 data_source 接收数据或检查已完成的写入
   → ProcessObjectEntryAndSyncMetadata 等副本处理 → ReturnToClient
   → 前节 SHM 或 payload 返回路径
```

- `BatchLockForGet` 防止 A 上并发缺失时重复建立互相覆盖的本地条目。主线另有对迁移、未确认副本和逐读取者取数的处理。目录提供位置和版本，B 仍需锁定对象、校验版本和可读范围。B 能用 URMA 向 A 写入，无法从一条 Get 日志判断是否走了该传输。应核对 `data_source`、传输计数和实际字节。
- B089 关闭 `enable_worker_worker_batch_get` 时另走 `GetObjectsFromAnywhereParallelly/Serially → GetObjectFromAnywhereWithLock → GetObjectFromRemoteOnLock → GetObjectFromRemoteWorkerAndDump → GetObjectFromRemoteWorkerWithoutDump → PullObjectDataFromRemoteWorker → GetObjectRemoteWrite`。B 的 `GetObjectRemote → GetObjectRemoteHandler` 处理单对象。主线的 `GetObjectsFromAnywhere` 过滤 Append 请求后直接走批量路径，不能照搬此开关判断。
- 普通读取没有偏移且不属于特殊传输时，可以在 A 形成完整副本。后续 Get 可能本地命中。部分区间、每读取者独立取数等分支可设置 `skipAddLocation`。`ownerHints_->Find` 有 `key.readSize` 条件，不能把这项优化计入普通无区间的 manifest Get。
- B089 配置允许时还可能读持久层。`Get` 有未就绪对象时可受子超时、请求截止时间和重试影响。非全批失败也要检查每项，不能凭返回的整体 OK 推断所有键可用。

| 实现 | B089 | 主线 |
|---|---|---|
| A 重新查表与分流 | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:1377`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2433` | `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2105`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:3453` |
| A 批量远取 | `src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:220`、`src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:716`、`src/datasystem/worker/object_cache/worker_worker_oc_api.cpp:147` | `src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:248`、`src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:898`、`src/datasystem/worker/object_cache/worker_worker_oc_api.cpp:198` |
| B 发数 | `src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:877`、`src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:737`、`src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:352` | `src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:1362`、`src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:1150`、`src/datasystem/worker/object_cache/worker_worker_oc_service_impl.cpp:538` |
| A 完成与副本 | `src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:516`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:1652` | `src/datasystem/worker/object_cache/service/worker_oc_service_batch_get_impl.cpp:588`、`src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:2459` |

## 4. 何时能够省掉普通 Get

`_ReadPool.reserve` 以 `ObjectRef` 为键，在进程内锁下检查 `_pending`，仅为新增引用预留窗口。`acquire_batch → _fetch_batch` 每组最多 `_NATIVE_GET_LIMIT=10000` 个新引用。`_load_read_batch` 逐个调用 `_verified_buffer` 核对整页大小和摘要。`group.ready.result()` 让并发调用者共享同一次结果。失败时归还已创建的租约和剩余预留项。

最后一位使用者释放后，`_drop` 移除该组并退还窗口。因而一般的读合并只覆盖持有时间相交的读取。如果上层缓存没有保留数据，也没有仍持有数据的租约，下一次串行调用可能再次取数。单独保留 CUDA 地址映射不能保证原数据仍在窗口内。完整页使用 native 模式时走 `_native_batch`，按 64 MiB 分批。区间读取的完整性规则另行决定，不能将整页摘要开销套到每次精准读取。

| 本次调用的实质 | 判断证据 |
|---|---|
| 前缀查找 | `resolve_manifest_fetch_calls/keys` 对应存在性探测，内存模式分别为 B089 的 `QuerySize` 和主线的 `Exist`，`resolve_manifest_get_calls/keys` 对应命中的内容读取。这些是 SDK 层计数 |
| 普通 Get | 一般是 `GetReqPb` 的普通对象列表。A 可返回已有副本、物化新副本或按配置走其他后端 |
| packed 区间 | `GetReqPb.read_interval_counts_size()>0` 进入 `GetPacked`，跳过普通 `GetRequest::Init` 的多偏移限制 |
| 原生 READ | `_native_reader.native_read_intervals` 及 `read_native_worker_*` 或 `read_native_client_*`，还需核验 WR、完成和字节计数。详细调用见[对象目录与读授权](directory.md) |

源码定位见 B089 `python/yr/datasystem/hisparse.py:645`、`python/yr/datasystem/hisparse.py:742`、`python/yr/datasystem/hisparse.py:2058`、`python/yr/datasystem/hisparse.py:2083`、`python/yr/datasystem/hisparse.py:2394` 和主线 `python/yr/datasystem/hisparse.py:732`、`python/yr/datasystem/hisparse.py:2048`、`python/yr/datasystem/hisparse.py:2073`、`python/yr/datasystem/hisparse.py:2382`。普通与 packed 分支见 B089 `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:739` 和主线 `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp:919`。
