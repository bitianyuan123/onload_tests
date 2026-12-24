# 字节区间、URMA 提交与 GPU 搬移

`gather_scoped` 按共享的 `_lock` 对象识别可合批的读项，没有持锁跨越整个 I/O。`cold_union` 用于 profile 统计，实际请求在 `acquire_staged` 中按 ref 汇总并通过 `choose_ranges` 合并。

本章把一组 `(source_row, destination_row)` 一直追到源和目的物理地址。框架已完成缺行判定，SDK 已有页作用域。示例以 B089 为准。目录路由和两版差异见[Worker 与 Master](directory.md)。

## 逻辑页、物理块和对象

`RowLayout(page_rows,page_bytes,segments)` 描述一个页或热块。每个 `Segment(offset,stride,length)` 分别给起点、相邻行步长、有效字节数。`compile_spans` 的源与目标可用不同布局，分段有效长度序列必须相同。`page_rows` 不是全局常量。下式的 `p` 是已完成压缩与分片转换的源行号，不能无条件用原始 token id 代替。

```text
(page, i) = divmod(p, source.page_rows)
ref       = 本层页表[page] 指向的对象
src_off   = segment.offset + i * segment.stride
远端地址   = grant.urma_info.seg_va + seg_data_offset + src_off
批内起点   = window.data + sum(window.sizes[:object_index])
本地地址   = 批内起点 + RangeMap.offset(src_off, segment.length)
(blk, j)  = divmod(target_row, target.page_rows)
dst_off   = blk * target.page_bytes + dst_segment.offset + j * dst_segment.stride
设备地址   = target_base + dst_off
```

如果源张量本身包含多个页，`compile_spans` 同样把 `page × page_bytes` 加到源偏移。上式从单个远端对象开始，`src_off` 已是该对象内相对地址。`window.sizes` 对应同一 C++ 批内的各键，跨批切片或本地重组后必须以最终 `lease.view` 为准。`attn_idx` 由框架对热槽的索引规则确定，传输层不重排逻辑 top-k。

### C4 与线性布局

```mermaid
flowchart TD
  P["C4 · 64 行 · 37440 B"] -->|"Segment(0,576,576)"| V["value · [0,36864)"]
  P -->|"Segment(36864,8,8)"| S["scale · [36864,37376)"]
  P -->|"page_bytes 减有效区"| Z["padding · [37376,37440)"]
  V -->|"compile_spans · 行 37"| VA["[21312,21888)"]
  S -->|"compile_spans · 行 37"| SA["[37160,37168)"]
  VA -->|"choose_ranges · 576 B"| A["区间读取 → _compact_read"]
  SA -->|"choose_ranges · 8 B"| A
  A -->|"CompactSource._bind → RangeMap.offset"| G["紧凑 view · [0,576) 和 [576,584)"]
  G -->|"gather_rows 或 gather_registered"| H["HBM 目标行 j"]
  L["linear · 64 × 584 B"] -->|"compile_spans · 行 37"| Y["单区间 · [21608,22192)"]
```

| 示例 | 源与目的的约束 | 如何验证 |
|---|---|---|
| C4 两段加尾部填充 | 每块步长 37,440 B。第 37 行取 576+8 B，不读中间空隙和 padding | `native_read_probe.py:12–17,62–102` 先读 `value+7` 处 1 B，再重复三次两段读取。期望合计 1,753 B，热读 worker 3 次控制 Get、client 0 次。探针不跑 CUDA |
| 回放线性页 | 步长 37,376 B。目的请求间另隔 `HOT_STRIDE=576` 行，不能用 C4 的步长 | [逐行实例](walkthrough.md)以真实前四个位置复核 3 个区间。等宽的 584 B 不能推导出相同布局 |
| MHA 双平面，布局算例 | 令单行 K、V 均为 `w`，每块 `n` 行。分段为 `(0,w,w)` 和 `(n*w,w,w)`，块步长 `2*n*w`，可另带 padding | `RowLayout` 可表达同一逻辑存储中的双平面。两个独立存储需分别绑定。不能由此推断当前两个框架已支持任意 MHA 模型 |

## 从行对到一次批量调用

```mermaid
flowchart TD
  A["transfer, request_id, item"] -->|"gather_scoped → groupby(_domain)"| B["同组连续读项 · 共享锁对象标识组"]
  B -->|"_read_chunks → _gather_scoped_chunk"| C["items, scopes"]
  C -->|"acquire_staged → compile_spans"| D["int64[N,3] · src,dst,len"]
  D -->|"choose_ranges"| E["ref, ranges"]
  E -->|"启用区间缓存 → acquire_intervals"| R{"_plan → _subtract"}
  R -->|"全命中 → 复用 known"| J["lease.view, ranges"]
  R -->|"缺字节或旁路 → load"| F["_fetch"]
  E -->|"未启用缓存"| F
  F -->|"部分区间 → acquire_sparse_reads 或 acquire_scoped_sparse_reads"| G["_read_plan → _SparsePlan 或 ObjectRef"]
  F -->|"整批全页 → acquire_read / acquire_reads / acquire_scoped_reads"| O["ObjectRef"]
  G -->|"_reserve_reads 或 _reserve_scoped_reads"| Q["_ReadPool.reserve → acquire_batch"]
  O -->|"预留窗口"| Q
  Q -->|"已有在途计划 → _Fetch.ready"| A1["SDK ReadLease"]
  Q -->|"fresh 内的部分区间 → _load_sparse_batch"| H["_read_intervals → _read_interval_batch"]
  Q -->|"fresh 内的整页 → _load_read_batch"| W["_get_read_buffers"]
  H -->|"_native_batch"| I["KVClient.native_read_intervals"]
  W -->|"_native_batch"| I
  I -->|"_compact_read 或 _verified_buffer"| A1
  A1 -->|"无缓存或旁路 → 复用借用视图"| J
  A1 -->|"有 cold 和目标缓存槽 → _assemble → _publish"| J
  J -->|"CompactSource._bind → RangeMap.offset"| K["紧凑源偏移、目标偏移与长度"]
  K -->|"_copy_group → 等待复制完成"| M["热槽可读"]
```

### API 与字段装配

| 调用点 | 输入 | 处理 | 下游使用的字段 |
|---|---|---|---|
| `batch_groups.py:26–67` | 每项 `(transfer, request_id, (ref,dst,src_layout,dst_layout,pairs))` | `scoped_reads` 开启时按共享 `transfer._lock` 分连续组，`for_store` 还检查 `shares_read_session`。否则按 transfer 和请求分别处理 | `_gather_scoped_chunk` 生成 `items` 与一一对应的 `scopes`。跨请求共享批次不改变私有对象归属 |
| `layout.py:78–193` | 行对、源界限、目的界限 | 行对去重，拒绝同一目标的矛盾来源。检查布局、分段宽度、越界。逐行逐段计算偏移 | `spans[:,0]` 源偏移，`[:,1]` 目的偏移，`[:,2]` 长度。读取计划只取第 0、2 列，保留目的列用于回填 |
| `sparse_reads.py:69–121,264–334` | `ref, coords, policy, granularity` | exact 对同一 ref 汇总所有需求并合并重叠或相邻区间。按校验粒度向外对齐。可选缓存先减命中 | `requests[i]=(ref,((offset,length),…))`。仅当有部分页才走 sparse 接口 |
| `hisparse.py:2198–2328` | `(scope,ref,ranges)` 或 `(ref,ranges)` | `_check_ref` 检查归属，`_read_plan` 得到 `ObjectRef` 或 `_SparsePlan`。读池只为新计划计费，私有作用域先登记活动操作 | `_Fetch.ready` 关联等待者。已有在途计划可共用。窗口不足时只在确认未投递后拆批重试 |
| `hisparse.py:2329–2393` | `plans` | 将每页多个区间展开为 `(ref.key,start,length)`。受单键、整批与本机窗口上限约束，过长计划可切片重组 | `KVClient.native_read_intervals(mode,intervals,trusted=…)`。整页另走 `_get_read_buffers → _native_batch((key,0,size))` |
| `kv_client.py:191–228,670–688` | `intervals` 的原始顺序 | `groups:dict[key,list[(offset,size,index)]]`。键保留首次出现顺序，键内排序、拒绝重叠和越界 | `ReadNativeIntervals(mode,batch)` 返回每键一个 `NativeReadPage`。`_IntervalSlice` 按 `index` 还原请求顺序，`cursor` 在键内累加 |
| `pybind_register_kv.cpp:245–284,595` | `vector<ByteInterval>` | 转 `vector<ReadParam>`，释放 GIL 后进入 C++ 接口。`BuildPackedRead` 按键生成 `keys` 与 `window.sizes` | `NativeReadPage{shared_ptr<Window>,data,size}` 保活批窗口。依次前移 `data` 切出每个键 |
| `_compact_read → RangeMap` | 只读 buffer、实际覆盖区间、目标计划 | 校验长度和覆盖，能使用 `compact_view` 时直接持有。`starts/ends/biases` 三个数组，二分查找 `i=bisect_right(starts,x)-1` | `src=x+biases[i]`。若 `x+n>ends[i]` 则失败。`CompactSource._bind` 复用已验证的目的行计划 |

`_ReadPool._fetch_batch` 单批最多 10,000 个新计划。packed 下另有**同键最多 256 个区间、整批最多 10,000 个区间且至多 64 MiB**。碰到同键重复计划、整页与部分页混合、窗口紧张都可能多次提交。`_packed_rounds` 仅在减少批数时采用重排，再按原索引恢复。`prefetch(ref,executor=...)` 是可选整页预订，返回的 Future 仍需收取并释放。`PageTransfer.prefetch` 在 exact 路径跳过该类整页预取。

### 校验和读放大的关系

| 读策略 | 读取范围和约束 |
|---|---|
| `page` | 整页物化。原生模式可经同一 READ 后端读取整页 |
| `exact` | 原生路径未显式配置策略时的默认值。仅合并重叠和邻接区间。standard 的 data3 可精确到字节。strict 的 data2 至少覆盖所涉校验块。抽样要求整页时按抽样处理。能力不匹配时拒绝静默退化 |
| `sparse` | 可合并短间隙。超过区间上限时保留最大的间隙，以减少补读 |
| `auto` | `cost = total + fixed_cost_bytes + (nranges-1) × marginal`。packed 时使用 `sge_cost_bytes`。`100 × cost > page_bytes × max_percent` 或临时空间过大时改整页。系数是配置量，不是现场自学习值 |

对 37,440 B 只读一条 584 B 行，整页放大约 64.11 倍。即使精确读，若按 4 KiB 分块验证，第 37 行的 value 涉及 `[20480,24576)`，scale 涉及 `[36864,37440)`，需核验 4,672 B，恰好 8 倍。该例假定对象确实带 4 KiB 校验表，不能混入 standard 组。分块表原始大小为 `32 × ceil(page_bytes/chunk_bytes)`，同时增加引用记录、清单、内存与序列化开销。

## 控制消息与数据路径

### 两条原生 READ 的共同栈

```text
SourceLayer.gather / DataSystemPageSource.gather
  gather_scoped → PageTransfer._read_chunks
    _gather_scoped_chunk → _gather_chunk（同请求）或 _gather_selected
      acquire_staged → _fetch
        HiSparseStore.acquire_sparse_reads 或 acquire_scoped_sparse_reads → _acquire_sparse_reads
          _reserve_scoped_reads 或 _reserve_reads → _ReadPool.reserve
          _ReadPool.acquire_batch → _fetch_batch → _load_sparse_batch
            _read_intervals → _read_interval_batch → _native_batch
              KVClient.native_read_intervals → _read_packed_intervals
                pybind NativeIntervals → ObjectClientImpl::ReadNativeIntervals
                  BuildPackedRead → Session.mutex → 预算轮换判定
                  worker → NativeReadRpc(READ) → ClientWorkerRemoteApi::Get
                  client → PullNativeRanges → 仅冷键 NativeReadRpc(BIND)
```

单批全为整页时，`_fetch` 根据作用域和数量走 `acquire_read / acquire_reads / acquire_scoped_reads`。两种数据面的 RPC 接收及远端函数栈见[目录章节](directory.md)。以下补齐接口的线格式和进程内提交细节。

| 位置 | 在消息里的字段 | 消费方 |
|---|---|---|
| `GetReqPb` | `object_keys=2`，`read_offset_list=6`，`read_size_list=7`，`read_interval_counts=40`，`native_read=50` | `PreGet` 生成每键区间数和展平的偏移、长度。Worker 的 `packed::Validate` 还原 `Group{first,count,bytes,objectSize}` |
| `NativeReadRequestPb` | `operation` 为 BIND、READ、RELEASE 或 CLOSE，`session` 为 16 字节 | READ 申请代理读取。BIND 固定对象。CLOSE 关闭 A 代理及子会话。RELEASE 解除 B 的固定。控制操作可带 1 B 占位区间，不能计作 1 B 有效 READ |
| `BatchGetObjectRemoteReqPb` | 代理 BIND 的 `requests[]` 携带租户键、目录版本、长度，另有传输实例和 `native_read` | B 的 `ApplyPeerReadLease` 校验来源与版本。直接 BIND 走 Get，使用本地对象版本 |
| `NativeReadGrantPb` | `urma_info, version, size, instance_id` | `CheckGrant` 检查必要字段。`Session.bindings[key]` 保存复制后的描述符。没有拷贝页内容 |
| `NativeReadReplyPb` | `session, grants[], hits, binds, posts, wrs, completed, rails, bytes, bind_ns, read_ns` | 检查会话回显。代理另返回一个带锁头的 SHM 描述。`Session.Record` 累积计数，`rails` 为观测最大路数 |

详情见 `src/datasystem/protos/object_posix.proto:164–220`、`protos/worker_object.proto:68–86`、`client/object_cache/client_worker_api/client_worker_base_api.cpp:364`、`client_worker_remote_api.cpp:508`，以及 `client/object_cache/object_client_impl.cpp:3048–3320`。`GetAvailableWorkerApi` 选择已有连接并建立调用保护，不等于每批重新建连。

### 普通 off 与本地 DDR

以下时序针对确实进入 `ReadPackedIntervals` 的分支。两版的原生模式都将单区间键纳入 packed 批次。关闭原生 READ 后，B089 的 `HISPARSE_PACKED_SINGLETONS=1` 可以让整批单区间键继续走 packed。主线的 `KVClient.read_intervals` 只在有重复键时进入 packed，全部键都只有一个区间时使用 `ReadIntervals`。核对 `python/yr/datasystem/hisparse.py:186–216` 与主线 `kv_client.py:729–771`，不能按同一个开关推断实际路径。

```mermaid
sequenceDiagram
  participant C as DS Client
  participant A as Worker A
  participant M as Master
  participant B as Worker B
  C->>A: ReadPackedIntervals → Get(read_interval_counts)
  A->>A: GetPacked → LoadPacked → FindIfPresent
  alt A 有可读的整对象
    A->>A: packed::Pin → packed::Copy → RpcMessage
  else A 无可读源
    opt 已启用位置提示
      A->>A: ownerHints_.Find
    end
    opt 未启用、未命中或提示失效
      A->>M: QueryMetadataFromMaster → QueryMeta(skip_add_location=true)
      M-->>A: query_metas
    end
    opt A 已启用 URMA
      A->>A: FetchPacked → AllocateMemoryForObject → FillRequestUrmaInfo
    end
    A->>B: FetchPacked → BatchGetObjectRemote
    B->>B: ReadPackedSources
    alt URMA 已启用
      B->>A: WritePackedRails 或 UrmaGatherWrite → A 注册窗口
      B-->>A: responses[i].data_source = DATA_ALREADY_TRANSFERRED
      A->>A: ReceivePayload(empty) → 核对版本、长度 → ShmGuard.TransferTo
    else RPC 数据返回
      B->>B: packed::Copy
      B-->>A: BatchGetObjectRemoteRspPb 与 payload
      A->>A: ReceivePayload(out) → 核对版本、长度
    end
  end
  A-->>C: GetRspPb.payload_info → SendPayload(output)
```

- **本地 DDR**　`ReadPackedIntervals → workerApi->Get → WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::GetPacked → LoadPacked → objectTable_->FindIfPresent → packed::Pin → packed::Copy`。`Copy` 为每个请求区间向 `RpcMessage` 执行 `std::memcpy`。即便 A 已有对象，仍会发生本机请求与打包。普通整页 Get 的共享内存路径见[常规读取](prefix-rpc.md)。
- **远端 off**　`LoadPacked → FetchPacked → WorkerRemoteWorkerOCApi::BatchGetObjectRemote / BatchGetObjectRemoteWrite`，远端 `WorkerWorkerOCServiceImpl::BatchGetObjectRemote → BatchGetObjectRemoteImpl → ReadPackedSources`。启用 URMA 时 A 提供本机目的段，B 发起写入并回报状态。未启用时通过 RPC payload 返回。两者都不等同于持有 grant 后由 A 主动 READ。
- **原生 worker**　`GetPacked` 检到 `native_read` 后进入 `HandleNativeRead`，绕开 `LoadPacked`。成功时直接返回接收窗口的 SHM 描述。目标必须是可服务的远端对象。把同机数据强行配置成代理 READ 无法代表“本地 DS 命中”。

依据为 `worker/object_cache/service/worker_oc_service_get_impl.cpp:141–236,468–701`、`worker/object_cache/packed_intervals.h:164–173`、`worker/object_cache/worker_worker_oc_service_impl.cpp:936–1126`。


## 单边 READ 的提交与通知

图中 `UrmaManager` 的提交与等待在发起 READ 的调用线程执行，完成线程独立轮询。每轮先向有数据的各路投递，再按提交记录等待。每条 WR 对应一个事件，不创建独立的等待线程。

```mermaid
sequenceDiagram
  participant E as 代理或 Client
  participant R as UrmaManager 提交线程
  participant U as UDMA
  participant P as DS 完成线程
  E->>E: native_read::Execute → bindings.find(key) → spans
  E->>R: UrmaReadRanges → urma_read::Build
  opt 跨段且超链长，或达到多路分片阈值
    R->>R: CheckNativeReadSegments
  end
  loop 每轮链
    loop 有数据的每条路
      R->>R: PostNativeReads → GenerateReqId → CreateEvent(user_ctx)
      R->>U: ds_urma_post_jetty_send_wr(head, bad)
    end
    par 提交线程等待
      loop WaitNativeReads 依次遍历 submitted.keys
        R->>R: WaitToFinish(requestId) → Event.WaitFor
      end
    and 完成线程轮询
      P->>P: ServerEventHandleThreadMain → PollJfcWait
      U-->>P: CQE(user_ctx, status)
      P->>P: 更新 finishedRequests_ → CheckAndNotify → 查 tbbEventMap_
      P-->>R: Event.NotifyAll
    end
  end
  R-->>E: drained, bytes, wrs, completed
  E->>E: 校验完成状态、字节和 WR 数量
```

| 结构 | 键、值、生命周期 | 代码含义 |
|---|---|---|
| `Session.bindings` | 对象键 → grant，具体所在进程随模式变化 | `native_read::Execute` 逐区间 `find`，检查 `off < size`、`len ≤ size-off`，总长必须恰好覆盖输出。只复用地址授权，不复用上次结果 |
| `NativeReadSpan` | `remote,offset,length,instanceId` | 同一个 `UrmaReadRanges` 要求对端地址、实例一致。代理按原序相邻同源分组，交错来源可产生更多调用 |
| `urma_read::Plan.rails` | 固定路数组内每路是 `vector<Piece>`。`Piece{segment,source,destination,size}` | `Build` 按整个输出流的字节位置分路，`Plan::Add` 只在同段、源与目的同时连续且未超设备限制时合并。每路最多 65,536 个 Piece |
| `urmaConnectionMap_` | TBB 并发哈希表，`address → shared_ptr<UrmaConnection>` | 在 `remoteMapMutex_` 共享锁下匹配 `uniqueInstanceId`，`GetRemoteSeg(seg_va)` 取导入段。地址同名但实例更换时拒用旧授权 |
| `Submitted` | 连接的共享引用、`keys[32]` 和 `count` | 每条被接受 WR 的 `user_ctx` 是 `GenerateReqId()` 的结果。`Accepted` 用首个失败 WR 地址识别可能已接受的前缀，无法定位时保守处理 |
| `tbbEventMap_` | `tbb::concurrent_hash_map<uint64_t,shared_ptr<UrmaEvent>>` | `CreateEvent` 在提交前按 requestId 登记。轮询端处理成功与失败记录。`WaitNativeReads` 逐 ID 等待，未按投递顺序假设完成 |
| `Session.quarantine` | 持有当前目的分配的 `shared_ptr<void>` | 进入投递前保留。仅当 `drained` 可确认时解除。失败时还可能留存连接。隔离后的会话拒绝继续读取 |

**SGE、WR、提交、CQE**　当前 READ 的 `rw.src.num_sge=1`、`rw.dst.num_sge=1`、`complete_enable=1`。离散段由多条 WR 经 `next` 串起来。`DS_NATIVE_READ_CHAIN` 默认 32，范围 1–32。一次 post 可提交整条链，设备的实际 doorbell 次数需硬件证据。每条 WR 仍要求完成。`posts` 不能代替 `wrs`，一次轮询取出多条完成也不能称作一条 CQE。这里限定 DS 实现，不推断所有设备的散聚能力。

**多路**　`DS_NATIVE_READ_STRIPE_BYTES` 默认 16 KiB。小批按线程局部 `nextRail` 在可用路之间轮转，大批按 `ceil(total/count)` 切分紧凑输出流。每轮先投各路再等完成。实机必须核对设备、连接与端口计数。A Worker 可按部署使用多路，Client 主连接单独验证。对端缺段仅在 `K_URMA_NEED_CONNECT && wrs==0 && drained` 时允许一次刷新。未向已被部分写入的窗口重放整批。

**等待**　`ServerEventHandleThreadMain → PollJfcWait → CheckAndNotify` 查事件表。`Event::NotifyAll` 在锁内设置 `ready_`，再通知条件变量。`WaitToFinish → Event::WaitFor → cv_.wait_for` 可能表现为 futex 等待。已提前完成时谓词可立即满足。仅看到 futex 无法确定是 URMA 完成、RPC 返回、Python Future 还是其他线程锁。需要以等待线程的调用栈和同一批完成时间交叉核实。成功路径在 ARM64 执行 `dmb oshld`，随后核对 `stats.drained && stats.bytes==total && stats.wrs>0 && stats.completed==stats.wrs`。屏障不能替代 DMA 完成或 CUDA 事件。

### 目的窗口与 GPU 消费

```mermaid
stateDiagram-v2
  [*] --> Reserved: _ReadPool.reserve
  Reserved --> InFlight: Execute 持有目的窗口并提交 READ
  InFlight --> HeldDMA: 无法证明 drained
  InFlight --> Failed: 已排空但状态或长度校验失败
  InFlight --> Received: 已排空且完成数量和长度正确
  Received --> Verified: _compact_read 或 _verified_buffer
  Received --> Failed: SDK 校验失败
  Verified --> Mapped: gather_registered → ReadMappings.plan
  Verified --> Staged: gather_packed 或 gather_rows
  Mapped --> Staged: _Declined 且允许回退
  Mapped --> Failed: _Declined 且要求映射
  Mapped --> Ready: ticket.wait
  Staged --> Ready: Completion.wait
  Mapped --> HeldGPU: DrainError
  Staged --> HeldGPU: DrainError
  Ready --> Released: ReadLease.release → 最后一个用户触发 _drop 回收
  Failed --> Released: 清理已确认无在途访问的资源
  Released --> [*]
```

- **worker**　A 在 `ReadNativeWindow` 从已注册池分配含元数据头的 `ShmUnit`，把数据写在 `GetPointer()+meta`。成功才通过 `memoryRefTable_->AddShmUnit` 给调用者登记返回窗口。客户端 `ValidShmWindow → SetShmObjectBuffer → GetReadMapping`，本地有效数据从 `mmap_base + offset + metadata_size` 开始。
- **client**　`PullNativeRanges → UrmaManager::GetMemoryBufferHandle(slot,total)` 取得本机进程注册池的子区。`window.data` 指向 `slot->GetPointer()`。源授予仍在 B，只有接收区由进程管理。
- **CUDA 映射**　`PageTransfer._copy_leases → _copy_group → gather_registered → ReadMappings.plan`。校验 `base+offset` 与 Python buffer 地址一致，按不超过 64 KiB 的常规对齐粒度拆分。`regions:OrderedDict[address,_Region]` 保留注册、设备别名和 guard。`_MappedPlan` 将 `entry.alias + delta` 作为绝对源地址。`packed_reads._submit → hisparse_copy_registered → copy_kernel<false,true> → ticket.wait`。能省掉本机 payload 再打包，仍存在描述符准备和 PCIe 读取。当前映射路径拒绝 CUDA Graph 捕获。
- **未映射**　符合条件走 `gather_packed`，否则 `_copy_read → gather_rows`。可能存在本机打包、pinned 暂存、事件等待。CPU 路径可用 `_host_copy`。要求映射时打开 `HISPARSE_DS_MAP_REQUIRED=1`，映射失败就失败，不能把回退数据记为双注册收益。
- **最后释放**　借用完成后释放每个 lease。`_ReadPool._drop` 最后一个用户归还 SDK 窗口。CUDA 注册缓存可保留对映射的保护，但不能持有已释放字节的读取权。关停先确认没有在途引用，清空映射再撤销远端绑定。`HeldDMA` 由 `Session.quarantine` 保留传输目的窗口，`HeldGPU` 由运行库 `_quarantined` 保留未确认消费完成的资源。两种状态均不能仅凭超时回收。释放本批 `ReadLease` 不会撤销远端会话授权。

### 可逐段定位的源码

| 部分 | 路径与入口，C++ 路径相对 `src/datasystem/` |
|---|---|
| 计划与聚合 | `common/object_cache/native_read.h:48–176`，`common/rdma/native_read_plan.h:40–204`，`common/rdma/fast_transport_manager_wrapper.cpp:176–236` |
| 连接与事件 | `common/rdma/urma_manager.h:61–63`，`common/rdma/urma_manager.cpp:808–871,908–997,1069–1121,1578–1675`，`common/rdma/rdma_util.h:84–133` |
| 窗口和映射 | `hisparse_onload/bridge.py:788–1029`，`sparse_reads.py:199–251,335–397`，`mapped_read.py:32–229`，`packed_reads.py:167–273`，`ops.py:248–298,405–512`，`native/spans.cu:77–87` |
