# 从 SetImmutable 到最后一次 GDecreaseRef

这一节从 DS 的 C++ 入口追踪三类调用。`SetImmutable` 写入单个数据对象、意图记录或 manifest。`ChangeReferences` 管理逻辑存活。`Del` 发起显式删除。一次应用层页提交可能写多个对象。下文的“每键”按 DS 对象键计算，不按 token、页或推理请求计数。

B089 源码为 `2833f598de7e`，主线为 `27b504399e37`。C++ 路径相对 `src/datasystem/`，Python 路径相对对应 DS 仓库根。下列调用数来自源码推导，未用现场抓包计数。W 表示目标 DS Worker，写入时为显式指定的 Worker，引用管理时为读客户端注册的 Worker，两者可能不同。

## 单键写入和发布顺序

```mermaid
sequenceDiagram
    participant P as Python KVClient
    participant C as ObjectClientImpl
    participant W as 写入 Worker
    participant M as 父对象 Master
    participant D as 依赖对象 Master
    P->>C: pybind SetImmutable → SetImmutableEntry(k, bytes, mode, owner, dependencies)
    C->>C: SetImmutableOnWorker → PutToWorker(NX, CAUSAL, ttl=0)
    opt ShmCreateable(size) 或 IsUrmaEnabled()
        C->>C: ProcessShmPut
        C->>W: Create(object_key, data_size)
        W->>W: AllocateMemoryForObject → AddShmUnit
        W-->>C: shm_id, metadata_size, SHM 或 urma_info
        C->>C: TimedMemoryCopyWithDeadline → Buffer.MemoryCopy
    end
    C->>W: Publish(k, shm_id 或 payload, nested_keys, NX)
    W->>W: Authenticate → ReserveGetAndLock(K)
    alt 本地已有有效条目且 NX 冲突
        W-->>C: OK，未写入新内容
    else 需要发布
        W->>W: PrepareForPublish → AttachShmUnitToObject
        W->>M: CreateMeta(meta, address=W, nested_keys)
        M->>M: CheckExistenceOpt
        opt 首次创建
            M->>M: CreateMetaFirstTime → PersistCreatedMeta
            opt 有效对象且 nested_keys 非空
                M->>M: HandleNestedRefsOnCreate → IncreaseNestedRefCnt(parent, children)
                opt 本 Master 管理的依赖
                    M->>M: IncreaseNestedRefCnt(child)
                end
                opt 其他 Master 管理的依赖
                    M->>W: NotifyMasterIncNestedRefs(child_keys)
                    W->>W: IncNestedRef → GroupKeysByMetaOwner
                    loop 每个依赖对象目录分组
                        W->>D: GIncNestedRef(object_keys, address=W)
                        D->>D: IncreaseNestedRefCnt
                        D-->>W: GIncNestedRefRspPb
                    end
                    W-->>M: NotifyMasterIncNestedResPb
                end
            end
        end
        M-->>W: CreateMetaRspPb.version
        W->>W: SetCreateTime → SaveBinaryObjectToMemory（仅 payload）
        W->>W: SetLifeState → SetPrimaryCopy → SetIncompleted(false)
        W-->>C: PublishRspPb
    end
    C-->>P: Status
```

图中展示 B089 的新建分支，省略了重试和失败处理。已有对象的更新与跨 Master 的依赖登记见下文。`NX` 表示“键不存在时写入”，`CAUSAL` 为该入口指定的一致性模式。目标参数 `owner` 是 DS Worker 的 `HostPort`，没有启动独立的数据服务进程。

### 字段级 IPO

| 执行点 | 输入 | 处理 | 输出和下一步 |
|---|---|---|---|
| `SetImmutableEntry` | 连续一维字节缓冲、键 k、模式、固定 host/port、去重后的依赖集合 | 从 `info.ptr/info.size` 建立 `StringView`，不在这里重新计算摘要。调用期间释放 GIL | `SetImmutableOnWorker(k, value, mode, owner, dependencies)` |
| `SetImmutableOnWorker → PutToWorker` | `owner`、`value`、`dependencies` | 限制 `NONE_L2_CACHE` 或 `WRITE_THROUGH_L2_CACHE`，检查固定 Worker、非空、依赖数量和自引用。B089 禁止 `enableCrossNodeConnection_`，并检查实际选用 `workerApi->hostPort_ == owner` | `FullParam.writeMode/consistencyType`、`ttlSecond=0`、`existence=NX`。固定 endpoint 可以是远端 Worker |
| `ProcessShmPut → CreateImpl` | `k,size,cacheType,client_id` | W 获得客户端与租户身份，分配 `size+metadataSize`，给 `ShmUnit` 分配 ID，向 `memoryRefTable_` 增加客户端引用 | `CreateRspPb.store_fd/mmap_size/offset/shm_id/metadata_size`。非 SHM 的 UB 客户端可得到 `urma_info`。此时尚未登记对象目录 |
| `Buffer::MemoryCopyWithTransport` | 用户字节、目标 SHM 映射或 `ubUrmaDataInfo` | SHM 分支写到 `pointer+metadataSize`。UB 分支走 `SendBufferViaUbFromPool` 或 `SendBufferViaUb`。UB 发送失败可改为分配缓冲并通过 TCP 发送 | `ubDataSentByMemoryCopy` 影响 Publish 是否附带 payload。未开启 UB 且不满足 SHM 条件时，`PutToWorker` 直接调用 Publish |
| `PublishImpl → PublishObjectWithLock` | `PublishReqPb.object_key,nested_keys,shm_id,client_id,existence,data_size` | 验证租户与 SHM 引用。将 k 及每个子键转换到租户命名空间，得到 K。调用 `ReserveGetAndLock`，在对象写锁下创建或修改条目并挂接 SHM | `PublishParams` 带生命周期、依赖、TTL、NX 等。该入口传 `isSeal=false`，目标状态是 `OBJECT_PUBLISHED` |
| `RequestingToMaster` | `ObjectKV`、`PublishParams` | `IsInvalid` 走 `CreateMetadataToMaster`，`IsPublished` 走 `UpdateMetadataToMaster`，后者未找到时重新创建。按 K 路由并处理迁移 | `meta.object_key=K, data_size, life_state, config, ttl_second, existence`，`address=W`。成功返回的 `version` 写到 `SetCreateTime`，供 BIND 校验 |
| `PublishObject` | 对象条目、Master 返回值、可能存在的 payload | 若有 payload，目录 RPC 成功后才调用 `SaveBinaryObjectToMemory`。写穿模式还要处理持久化失败回滚。随后通知等待请求、更新生命周期、主副本标志、完整性标志和淘汰队列 | 成功返回后释放对象写锁。读方还须检查 `IsPublished` 和内存完整性。DS 的一个 Publish 未定义多对象 manifest 的可见性 |

**先后次序决定了可见性。** SHM 或 UB 写入可以在目录请求前完成，而携带 TCP payload 的分支可以在目录返回后才保存字节。并发读者查到目录项时，仍可能因 Worker 在写、内存未就绪或版本变化而无法 Pin。必须将 BIND 拒绝反馈给读者，禁止把查到地址视为数据就绪。

### B089 调用栈和行号

```text
pybind SetImmutable → SetImmutableEntry → ObjectClientImpl::SetImmutableOnWorker
  PutToWorker → GetAvailableWorkerApi → 核对 requiredOwner
    可选 ProcessShmPut
      ClientWorkerRemoteApi::Create                           [SDK → W]
      WorkerOCServiceImpl::Create → WorkerOcServiceCreateImpl::Create → CreateImpl
      SDK  Build buffer → TimedMemoryCopyWithDeadline → Buffer::MemoryCopyWithTransport
    ClientWorkerRemoteApi::Publish → GenerateSignature → DS_OC_DISPATCH(Publish) [SDK → W]
W   WorkerOCServiceImpl::Publish → WorkerOcServicePublishImpl::Publish → PublishImpl
      RetryWhenDeadlock → PublishObjectWithLock → PrepareForPublish → PublishObject
        RequestingToMaster → CreateMetadataToMaster → RedirectRetryWhenMetaMoving
          WorkerRemoteMasterOCApi::CreateMeta                   [W → Master]
M   MasterOCServiceImpl::CreateMeta → OCMetadataManager::CreateMeta
      CreateMetaForBinaryFormat → CreateMetaFirstTime → PersistCreatedMeta
        SetMetaInfo → ObjectMetaStore::CreateOrUpdateMeta
      HandleNestedRefsOnCreate                                  [有 dependencies 时]
W   SetCreateTime → 保存 payload 或处理写穿 → 标记完整 → Release WLock
```

| 调用段 | 源码位置 |
|---|---|
| 入口与选路 | `pybind_api/pybind_register_kv.cpp:42-80,422-440`、`client/object_cache/object_client_impl.cpp:4297-4316,2686-2741` |
| 分配和复制 | `client/object_cache/object_client_impl.cpp:2544-2622`、`client/object_cache/client_worker_api/client_worker_remote_api.cpp:323,621-675`、`common/object_cache/buffer.cpp:206-259`、`worker/object_cache/worker_oc_service_impl.cpp:971`、`worker/object_cache/service/worker_oc_service_create_impl.cpp:58-150` |
| 对象锁与发布 | `worker/object_cache/worker_oc_service_impl.cpp:422`、`worker/object_cache/service/worker_oc_service_publish_impl.cpp:88-160,163-237,272-364,382-433` |
| 目录 RPC | `worker/object_cache/worker_master_oc_api.cpp:200,444,1119,1223`、`master/object_cache/master_oc_service_impl.cpp:121`、`master/object_cache/oc_metadata_manager.cpp:462-560,645-711,1004-1061` |
| 协议 | `protos/object_posix.proto:45-71,98-126,296-334`、`protos/master_object.proto:319-338,376-398` |

## NX 冲突、批量与校验

### 同一个成功状态有三种含义

| 前提 | B089 行为 | 应用需要保证的条件 |
|---|---|---|
| W 已有有效条目 | `ReserveGetAndLock` 在 `returnIfDuplicated` 且条目未标记 CacheInvalid 时返回 `K_OC_KEY_ALREADY_EXIST`，`PublishObjectWithLock` 转为 OK | 本次输入字节可能根本没有替换原对象。读取已有记录并与期望内容核对 |
| W 本地缺失，Master 已有该键 | `CheckExistenceOpt` 遇已创建项报键已存在，`CreateMeta` 可调用 `AddLocationForExistingKeyOnNx` 将 W 加入 ACK 位置并返回旧版本。该路径没有逐字节核对不同 Worker 的内容 | 数据键需绑定相同内容，固定写入 Worker。操作记录和 manifest 也必须服从一致的写入路由。跨 Worker 同键异值存在副本不一致风险，单节点读回无法证明所有副本一致 |
| Master 当前无可用记录 | 新键创建新版本。`NONE_L2_CACHE` 且 `locations.empty()` 的旧记录不触发通常的 NX 冲突。已有位置且多键创建未结束时可返回 `K_TRY_AGAIN` | 恢复时确认对象身份、长度和对应操作。不得复用上一次的物理授权来代替新版本检查 |

定位见 `common/object_cache/safe_table.h:412-455`、`worker/object_cache/service/worker_oc_service_publish_impl.cpp:327-330`、`master/object_cache/oc_metadata_manager.cpp:645-658,878-908,1014-1033`。跨 Worker 同键异值为代码审阅发现的风险，尚未在本分支的真实多机集群复现。

### 哪些批量操作减少了 RPC

| 对外调用 | C++ 实际执行 | 如何计数 |
|---|---|---|
| `set_immutable_batch(entries)` | Python 校验 1–256 个互异键，非 bytes 的缓冲可被复制。pybind 一次释放 GIL，`for i` 逐项调用 `SetImmutableEntry(...,{})` 并保存各自状态，无批量依赖参数 | N 个键仍有 N 次独立的 Put。正常新键且走 `ProcessShmPut` 时为 N 次 Create 和 N 次 Publish，再加 N 次逻辑 CreateMeta。进程内 Master 不产生网络 RPC。没有调用 `MultiCreate/MultiPublish`，组内部分成功不会自动回滚 |
| `_write_group` 的非 data 记录校验 | `writer.get(keys) → Get → ObjectClientImpl::Get → GetBuffersFromWorker`。pybind 按项 `CopyDataWithRLatch`，上层核对结果数并逐项比对记录字节 | 一次 Python Get 可以批量传键。B089 非 SHM 的 UB 普通 Get 在没有预置大小等条件下会先 `GetObjMetaInfo`，总量超过 UB 缓冲时再用 `GetBuffersFromWorkerBatched` 拆分。不可把 `verify_calls=1` 当成只发生一次网络往返 |
| `_write_group` 的 data 阶段 | 该子函数直接返回。外层 `_commit_group` 在 standard/sample 模式继续调用 `_verify_memory_commit`，按预算读回 payload 并比对。整对象消费校验另见 `_verified_buffer` | 字节比对记录、确认对象存在、消费时校验摘要应分开计时 |
| `query_object_sizes(keys)` | `QueryObjectSizes → ObjectClientImpl::QuerySize(...,true) → ClientWorkerRemoteApi::QuerySize → WorkerOCServiceImpl::QuerySize → WorkerOcServiceGetImpl::QuerySize` | 一个键向量交给 Worker，再按 Master 分组。B089 传 `queryEtcdMeta=true, skipAddLocation=true, requireComplete=req.require_complete()`。返回顺序按原键列表重建，已确认缺失填 0。SDK 检查 `last_rc` 和数量 |
| `increase_refs/decrease_refs` | 向量经 SDK 和 Worker 两次按引用状态筛选，按目录节点发送剩余键 | 可从零次 RPC 到多个分组 RPC。调用次数和逻辑引用数分别统计 |

`QuerySizeReqPb.require_complete` 是 SDK → Worker 字段。B089 的 Worker 将其作为本地完整性检查参数，Worker → Master 的 `QueryMetaReqPb` 不包含该字段。B089 的 `_present` 只检查 `size > 0`，无法验证字节、预期长度、物理驻留和版本。

依据为 `python/yr/datasystem/kv_client.py:401-466,812-832`、`python/yr/datasystem/hisparse.py:1442-1448,1497-1517,1592-1625,1675-1797,2040-2064`、`pybind_api/pybind_register_kv.cpp:56-80,441-446,599-673`、`client/object_cache/object_client_impl.cpp:3006-3029,3463-3564,3671-3720,4829-4856`、`client/object_cache/client_worker_api/client_worker_remote_api.cpp:1327,1364`、`worker/object_cache/worker_oc_service_impl.cpp:2327`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:3338-3374`。


## 引用表如何减少跨节点操作

`ChangeReferences(keys,increase)` 没有传入 `remote_client_id`。以下只展开注册客户端的普通路径。SDK、Worker、Master 对“谁持有 K”给出不同粒度的答案。

| 表的位置 | 容器及 key → value | 更新规则 |
|---|---|---|
| SDK `ObjectClientImpl::globalRefCount_` | `tbb::concurrent_hash_map<string,int>`，SDK 内部键 → 本进程持有次数 | `AddTbbLockForGlobalRefIds` 用有序 `map<string,GlobalRefInfo>` 将重复键合为次数。持 `globalRefMutex_` 共享锁和逐键 accessor，0 → 正数才上报增加，正数 → 0 或以下才上报减少 |
| W `ObjectGlobalRefTable<ClientKey>` | `clientRefTable_[client_id] → shared_ptr<ObjectRefInfo<string>>`，内部 TBB 表为 K → `uint32_t`。反向 `objectRefTable_[K] → unordered_set<ClientKey>` | 正反向均为 TBB 并发哈希表。按注册客户端去重，持有人从空变非空生成 `firstIncIds`，最后一个离开生成 `finishDecIds` |
| Master `ObjectGlobalRefTable<ImmutableString>` | 同一模板，持有人改为 `W.address`，反向记录 K → Worker 地址集合 | 对同一 Worker 重复增加去重。持久化开启时 `ObjectMetaStore::AddGlobalRef/RemoveGlobalRef` 维护 `GLOBAL_REF_TABLE[W.address+"_"+K]`，值为空串。`InitGlobalRef` 从 RocksDB 恢复并注册存取回调 |
| 父对象所在 Master 的 `OCNestedManager` | `unordered_map<ImmutableString,set<ImmutableString>> dependencyTable_`，父 K → 子键集合 | 发布带依赖的对象时记录关系，持 `shared_timed_mutex`，调用 `AddNestedRelationship` |
| 子对象所在 Master 的 `OCNestedManager` | `nestedRef_` 为 `ObjectRefInfo<string>(false)`，子 K → 父引用数 | 允许计数累加，更新嵌套计数。最后一个普通引用释放后仍须检查父依赖 |
| 物理源与输出窗口 | `Exports.sessions_`、`SharedMemoryRefTable` | 跨进程逻辑引用表不保存地址，不能用来发起 DMA。解除逻辑引用也不会直接解除原生 READ 的 BIND |

例如同一 SDK 连续获取某 K 三次，W 再接收另一个 SDK 对 K 的获取，计数依次为 SDK1 的 3、W 的 2 个客户端、Master 的 1 个 Worker。SDK1 完整释放三次后，W 仍有一个客户端，Master 未收到该 W 的减引用。此例仅计算显式逻辑引用，未计入并发失败与嵌套依赖。

`ConstructObjKeyWithTenantId` 的内部键与 RPC 中的租户键要分别记录。B089 有 token 时直接用原始 k。无 token 时先选择上下文或配置租户，实际拼接却读取 `g_ContextTenantId`。仅配置租户、上下文为空时可得到 `"$"+k`。主线相似地使用 `GetRequestContext()->tenantId`。服务端会重新鉴权、构造 K。跨租户复用 SDK 前要覆盖仅配置租户、上下文切换和 token 三种情况，避免错误地合并不同租户的计数。

源码见 `client/object_cache/object_client_impl.h:79-80,1638-1644`、`client/object_cache/object_client_impl.cpp:3952-4020,4057-4116,4217-4233`、`common/object_cache/object_ref_info.h:47-50,122-132,148-255,420-423,589-607`、`master/object_cache/oc_metadata_manager.cpp:303-332`、`master/object_cache/store/object_meta_store.cpp:831-854`、`master/object_cache/oc_nested_manager.h:178-181`、`master/object_cache/oc_nested_manager.cpp:26-65`。

### 从获取引用到删除候选

```mermaid
sequenceDiagram
    participant S as DS Client
    participant W as 注册 Worker
    participant M as Master
    participant B as 数据副本 Worker
    S->>S: GIncreaseRef → globalRefCount_.insert
    opt 该键在 SDK 首次持有
        S->>W: GIncreaseRef(client_id, object_keys)
        W->>W: BatchGRefLock → globalRefTable_.GIncreaseRef
        opt 该键在 W 的首个客户端
            W->>W: UpdateMasterForFirstIds → GroupKeysByMetaOwner
            W->>M: GIncreaseRef(address=W, object_keys=firstIncIds 分组)
            M->>M: RedirectObjRefs → globalRefTable_.GIncreaseRef
            M-->>W: failed_object_keys, last_rc
        end
        W-->>S: failed_object_keys, last_rc
    end
    S->>S: GDecreaseRef → globalRefCount_.find
    opt 该键在 SDK 最后一次释放
        S->>W: GDecreaseRef(client_id, object_keys)
        W->>W: BatchLockWithInsert → BatchGRefLock
        W->>W: globalRefTable_.GDecreaseRef
        opt 该键在 W 的最后一个客户端离开
            W->>W: UpdateMasterForFinishedIds → GroupKeysByMetaOwner
            W->>M: GDecreaseRef(address=W, object_keys=finishDecIds 分组)
            M->>M: GDecreaseRefImpl → globalRefTable_.GDecreaseRef → CheckIsNoneNestedRefById
            opt 已无其他引用且存在目录项
                alt async_delete 开启
                    M->>M: AsyncDeleteByExpired
                else 立即处理删除候选
                    M->>M: FindNeedDeleteIds → NotifyDeleteAndClearMeta 或 AsyncNotifyWorkerGDec
                    opt 需要通知副本
                        M->>B: DeleteNotification(keys, versions)
                        B-->>M: DeleteObjectRspPb
                    end
                    M->>M: ClearMetaInfo
                end
            end
            M-->>W: no_ref_ids, failed_object_keys, last_rc
        end
        opt 键属于 unAliveIds 或本地条目为空占位
            W->>W: ClearObject(objectKV)
        end
        W-->>S: failed_object_keys, last_rc
    end
```

**调用栈与拆批。** 成功路径按下列顺序进入各进程。Master 在本进程时 `WorkerLocalMasterOCApi` 直接调用 `masterOC_`，网络路径则经 `WorkerRemoteMasterOCApi` 的 RPC 会话。SDK 的 `address` 及 `client_id` 均填客户端 ID，W 转发后 `address` 变为 `localAddress_.ToString()`。GIncrease 与 GDecrease 两跳使用各自的协议类型。

```text
ChangeReferences(keys, true)
  ObjectClientImpl::GIncreaseRef → AddTbbLockForGlobalRefIds
  ClientWorkerRemoteApi::GIncreaseWorkerRef(firstIncIds)       [SDK → W]
  WorkerOCServiceImpl::GIncreaseRef → WorkerOcServiceGlobalReferenceImpl::GIncreaseRef
    Authenticate → BatchGRefLock → ObjectGlobalRefTable::GIncreaseRef
    UpdateMasterForFirstIds → GroupKeysByMetaOwner → GIncreaseMasterRef
    WaitForRedirectWhenRefMoving → WorkerRemoteMasterOCApi::GIncreaseMasterRef [W → M]
  MasterOCServiceImpl::GIncreaseRef → OCMetadataManager::GIncreaseRef
    RedirectObjRefs → ObjectGlobalRefTable::GIncreaseRef → AddGlobalRef

ChangeReferences(keys, false)
  ObjectClientImpl::GDecreaseRef → ClientWorkerRemoteApi::GDecreaseWorkerRef [SDK → W]
  WorkerOCServiceImpl::GDecreaseRef → WorkerOcServiceGlobalReferenceImpl::GDecreaseRef
    RetryWhenDeadlock → GDecreaseRefWithLock
    BatchLockWithInsert → BatchGRefLock → ObjectGlobalRefTable::GDecreaseRef
    UpdateMasterForFinishedIds → GDecreaseMasterRef → WaitForRedirectWhenRefMoving
    WorkerRemoteMasterOCApi::GDecreaseMasterRef                 [W → M]
  MasterOCServiceImpl::GDecreaseRef → OCMetadataManager::GDecreaseRefWithServerApi
    GDecreaseRefImpl → RedirectObjRefs → ObjectGlobalRefTable::GDecreaseRef
    CheckIsNoneNestedRefById → DeleteObjectMediator
      FLAGS_async_delete → AsyncDeleteByExpired
      其他 → FindNeedDeleteIds → NotifyDeleteAndClearMeta 或 AsyncNotifyWorkerGDec
    RollbackIfGDecRefFail → SetGDecreaseRefRspPb
  W  no_ref_ids → unAliveIds → ClearObject，失败键尝试恢复引用
  SDK 失败键 → GDecreaseRefRollback，清理零计数 → RemoveZeroGlobalRefByRefTable
```

- **持锁区间。** W 增引用时按 `set<K>` 的顺序获得 `SafeObject::GRefLock`，缺少条目可插入空对象。减引用先按序取得对象写锁，再取 GRefLock。两者都可能持锁等 Master RPC。B089 减引用的 `UpdateMasterForFinishedIds` 与内部 `GDecreaseMasterRef` 都有分组逻辑，看到两次路由计算不能据此断定发了两次 RPC。一个热点键的长 RPC 会让同批次其他键更晚解锁。
- **错误语义。** SDK 允许部分成功时总体返回 OK。必须同时检查 `failed_object_keys` 和 `last_rc`。`_hold_keys` 按成功键建立持有集合，部分失败会释放成功部分。逻辑增引用允许建立空占位，不证明对象数据存在。`_validate_retained` 再走目录校验，不能仅检查 GIncrease 的返回值。故障注入需逐键核对三层表，尤其是 RPC 已发送但应答丢失、持久化回调失败和并发迁移。
- **正常关闭与失联。** `AsyncClearClientRef` 可按注册客户端枚举逻辑引用，再批量 `GDecreaseRefWithLock`。这条清理路径未遍历 `nativeExports_`。应用仍需在 DMA 排空后显式关闭读会话。

| 调用段 | B089 源码 |
|---|---|
| SDK 与客户端 RPC | `pybind_api/pybind_register_kv.cpp:433-440`、`client/object_cache/object_client_impl.cpp:3952-4043,4057-4168`、`client/object_cache/client_worker_api/client_worker_remote_api.cpp:931-1014` |
| W 的入口及锁 | `worker/object_cache/worker_oc_service_impl.cpp:1210-1230,1525-1542`、`worker/object_cache/service/worker_oc_service_global_reference_impl.cpp:61-153,569-635,682-720`、`worker/object_cache/service/worker_oc_service_crud_common_api.cpp:300-323` |
| W 到 Master | `worker/object_cache/service/worker_oc_service_global_reference_impl.cpp:405-450,492-567,637-679`、`worker/object_cache/worker_master_oc_api.cpp:514-552,1251-1265` |
| Master 处理 | `master/object_cache/master_oc_service_impl.cpp:585-646`、`master/object_cache/oc_metadata_manager.cpp:3023-3039,3213-3289,3784-3800` |
| Python 接收结果 | `python/yr/datasystem/kv_client.py:447-459`、`python/yr/datasystem/hisparse.py:2018-2059` |

### manifest 依赖和显式删除

父对象的 `dependencies` 进入 `PublishReqPb.nested_keys`，再进入 `CreateMetaReqPb.nested_keys`。归属不同 Master 时，调用会经源 Worker 转发。创建的成功路径如下。

```text
父 Master  HandleNestedRefsOnCreate
  OCNestedManager::IncreaseNestedRefCnt(parent, children) → AddNestedRelationship
  同一 Master 的子键 → IncreaseNestedRefCnt(child) → UpdateNestedRefCount
  其他子键 → OCNotifyWorkerManager::IncNestedRefs → NotifyMasterIncNestedRefs [父 Master → W]
W  MasterWorkerOCServiceImpl::NotifyMasterIncNestedRefs → WorkerOCServiceImpl::IncNestedRef
  WorkerOcServiceGlobalReferenceImpl::IncNestedRef → GroupKeysByMetaOwner
  WorkerMasterOCApi::GIncNestedRef                                          [W → 子 Master]
子 Master  MasterOCServiceImpl::GIncNestedRef → OCMetadataManager::IncreaseNestedRefCnt
  OCNestedManager::IncreaseNestedRefCnt(child)
```

显式删除则从 `KVClient.delete → Del → ObjectClientImpl::Delete → ClientWorkerRemoteApi::Delete` 发送 `DeleteAllCopy`。W 的 `DeleteAllCopyWithLock` 持对象写锁，按目录归属发 `DeleteAllCopyMeta`。常规删除路径的 `FindNeedDeleteIds` 复查 `GetRefWorkerCounts` 和 `CheckIsNoneNestedRefById`。仍被引用的对象计入失败集合。发起 Worker 从目标通知列表中移除，等 Master 返回后自行清理成功项。父对象删除需要下调其他 Master 的嵌套引用时，`NotifyDeleteAndClearMeta` 调用 `AsyncDecNestedRefs`。异步过期入队成功、目录项消失、源 SHM 最终释放是不同时间点。副本通知、对象表和原生读授权的回收顺序见[对象目录与回收](directory.md)。

依据为 `master/object_cache/oc_metadata_manager.cpp:396,524-560,1844-1904`、`master/object_cache/oc_notify_worker_manager.cpp:1004-1065`、`worker/object_cache/master_worker_oc_service_impl.cpp:392-414`、`worker/object_cache/worker_oc_service_impl.cpp:390,1580`、`worker/object_cache/service/worker_oc_service_global_reference_impl.cpp:722-751`、`master/object_cache/master_oc_service_impl.cpp:86-102`、`pybind_api/pybind_register_kv.cpp:718-726`、`client/object_cache/object_client_impl.cpp:4200-4215`、`client/object_cache/client_worker_api/client_worker_remote_api.cpp:1046`、`worker/object_cache/service/worker_oc_service_delete_impl.cpp:228-320`。

## 主线有哪些实际差别

| 主题 | 主线实现及其影响 |
|---|---|
| 固定 Worker 写入 | `SetImmutableOnWorker → CheckLocalUbNodeAdmission → BuildSetRouteContext(owner) → ProcessTransportPut`。使用 `TransportLayer::Create` 获取缓冲，经 `HugeMemoryCopy` 或并行 `MemoryCopy` 写入，再 `TransportLayer::Set`。UB 分支由 `UbTransporter::Set → WritePayload → PublishSetPayload → InvokeSet`，UB 成功时 Publish 不带数据。不能直接沿用 B089 的 `ProcessShmPut` 打点。见 `client/object_cache/object_client_impl.cpp:2088,3962-3990,7479-7519`、`client/object_cache/transport/transport_layer.cpp:902,1059`、`client/object_cache/transport/data_plane/ub_transporter.cpp:1150-1215` |
| 跨 Worker NX 冲突 | Master 对冲突返回 `K_OC_KEY_ALREADY_EXIST`，写入 Worker 尝试清理本地新条目后返回 OK。与 B089 的新增 ACK 行为不同。`IsExpiredOrDeleting` 可使待删除键重新创建。不能以成功返回推断指定 Worker 本地可直接 BIND。见 `master/object_cache/oc_metadata_manager.cpp:747-764,1162-1195`、`worker/object_cache/service/worker_oc_service_publish_impl.cpp:573-616` |
| 批量与查存在 | `SetImmutableBatch` 仍逐项调用单键入口。主线内存模式 `_present` 调用 `exist`，详见[常规读取](prefix-rpc.md)。主线持久化分支的 `QuerySize` 由 SDK 控制 RPC 客户端转发，Worker 先 `CollectLocalSizes` 再查询未决键并处理 append。SDK 的 `requireComplete` 仍检查响应状态与数量。见 `pybind_api/pybind_register_kv.cpp:45-80,478-486`、`client/object_cache/object_client_impl.cpp:4333-4363`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:4497-4526` |
| 逻辑引用 | W 用 `MetadataRouteResolver::GroupOwners` 和 endpoint 检查。`RetryGIncreaseRef → TryGIncreaseRef` 及 `GDecreaseRefWithLock → TryGDecreaseRefWithLock` 保留迁移中需要重试的键。Master 对 GDecrease 的目录检查改为 `bthread::RWLockRdGuard`，仍受嵌套引用保护。见 `client/object_cache/object_client_impl.cpp:6722-6799,6837`、`worker/object_cache/service/worker_oc_service_global_reference_impl.cpp:190-280,798-849,943-1005`、`master/object_cache/oc_metadata_manager.cpp:3663,3849-3895` |

现场对比两版时，逐批记录对象数、Create/Publish/CreateMeta 次数、记录读回与 QuerySize / Exist 次数、引用的首增和末减键数、等待对象锁时间、跨 Master 依赖数以及最后一个释放完成时间。另设同键同值、同键异值、跨 W 并发发布、子对象在另一 Master、丢失应答和最后一次减引用遇到未排空 DMA 的用例。未完成上述验证前，写回耗时和可见性只能按各自版本描述。
