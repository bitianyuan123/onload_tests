# RH2D 逐批换入的元数据、WR 规划与完成

[独立设备](r9-native-rails.md) · [读租约与计数口径](r9-leases.md) · [精确区间](r9-exact-reads.md) · [现场任务](r9-lease-field.md)

## 先区分三类命中

| 命中 | 数据结构和作用域 | 省掉的工作 | 仍要做的工作 |
|---|---|---|---|
| B 端本地元数据 | `OwnerMetadata` 的 scope、`_Entry`、可选短句柄索引 | 逐对象调用站点解析器 | 校验当前 scope、请求允许的对象、版本和读权限 |
| B 端数据 | `OwnerLeaseCache`，按授权条目查覆盖所需区间的 pin | 热对象的 SDK 取数和重复校验 | 本次借用、授权、URMA WRITE、完成确认 |
| 两端 WR 规划 | 每个 A 客户端和 B 服务各自的 `_GeometryPlans`，默认容量 0 | 对相同几何关系重新排序、切分、聚合和计数 | 真实对象身份、范围和设备限制检查，重新绑定实际地址与申请本次写授权 |

三项可分别启用。相同的页通常有不同的 miss 集合，元数据全命中时计划命中率仍可能接近零。相同的布局和目标槽位也可能来自完全不同的页。缓存几何关系不保留源视图、对象引用、目标地址、授权或数据。

### 同一请求的 128 次换入

[单测](../../onload_tests/test_owner_gather.py) `test_plan_reuse_does_not_reuse_grants_or_object_identity_over_128_gathers` 执行 128 次 CPU mock。4 个 16 B 对象轮换到 4 个目的槽，每个取首行 4 B，两个逻辑端口，B 在测量前预借对象，打开 v4、短句柄、向量聚合和按口绑定。每次校验字节和保护区。结果只适用于固定几何、热源、单批每步的测试。

| 计数 | 128 次合计 |
|---|---:|
| A→B 控制 RPC / 新目标授权 / 确认可见 | 128 / 128 / 128 |
| B 本地授权对象查找 / 逐对象解析回调 | 512 / 0 |
| B 租约整批命中 / 稳态 SDK 原生读取 | 128 / 0 |
| A 的计划命中 / B 的计划命中 | 127 / 127 |
| 写入目标 / WR / 源 SGE | 2,048 B / 256 / 512 |
| B 聚合工作区复制 | 0 B |

撤权后旧请求被拒绝，测试结束时 B 的窗口用量回到零。该计数没有覆盖准入、预借、真实 GPU 或写回。完整推理需累计各层的真实 miss 批数，可能少于或远多于 128。目标变化、owner 子批、对象数上限、源窗口、目的重叠或流变化都会迫使分批，HBM 全命中则无需本轮取数。

## 元数据与对象生存期

```mermaid
sequenceDiagram
    participant A as A / DeviceGatherClient
    participant B as B / OwnerGatherService
    participant M as OwnerMetadata
    participant L as OwnerLeaseCache
    participant D as B SDK
    participant Q as UDMA
    Note over A,M: admit / install / describe
    loop miss batch
        A->>A: route / plan / handle lookup
        A->>B: grant + entries + call
        B->>M: expand handles
        B->>B: plan / queue / claim
        B->>M: acquire scopes + permits
        B->>L: find ranges
        opt cold
            B->>D: acquire scoped ranges
            D-->>B: leases + counts
        end
        B->>Q: bind / post WR lists
        Q-->>B: CQEs
        B->>B: drain / release
        B-->>A: receipts
        A->>A: check / wait_visible / release
    end
    Note over A,M: discard / revoke / drain
```

1. 准入得到不可变的 `ObjectRef(key,size,digest,durable,op_id,chunk_bytes,chunk_digests)`。`_binding` 按分块校验描述计算。`ObjectRef` 只描述对象身份和内容，不含远端指针。A 在准入时安装已授权版本。B 的 [OwnerMetadata](../../hisparse_onload/owner_metadata.py) 用 `scope_id + generation` 和进程内 token 管理 `scope → store / is_live / entries`。`_index[key]` 按 scope 区分同一不可变键的不同授权，`_Entry` 持 `ref、version、active、revoked`。站点须把真实请求和版本生存期接入 `is_live` 及删除前回调，回调自身应读本地状态。
2. B 用 `describe` 产生不可循环复用的整数 ID。本次部署的可信准入通道将 `(number,key,size,digest)` 传给 A 的 [OwnerHandleTable](../../hisparse_onload/owner_handles.py)。A 按 `request_id + generation` 管理本地 scope，新增和退役通过连续 revision 更新。每次进入队列前取 snapshot，出队后再次检查 token 和 revision。v3 或 v4 compact 消息仅发送 `(number, spans, rails)` 与整批 `binding_tag`，B 先本地展开校验，再用当前 grant 的 `owner_scopes` 实际授权。两个阶段分别用于计划和真实访问，中间可能有撤权。ID 不能替代许可。
3. [gather_plans](../../hisparse_onload/owner_gather.py) 接收 `(ref, tensor, src_layout, dst_layout, pairs)`。SDK 每项取当前 guard，复核源和目标范围。请求按 `destination_bytes、call、grant、entries、read_policy、integrity、aggregation` 发送。无短句柄时每项保留完整的 `key,size,digest`。B 收到请求对照协议和策略；一个服务独占一组队列，`_lock` 覆盖申请目标授权到排空和释放。一个会话内无法把两个批次当作同时在同一 CQ 上执行的独立流水。
4. B 的 [acquire_verified_sources](../../hisparse_onload/registered_transport.py) 在授权表中按整批取 permit，每项对照本地版本。缺表的旧路径会逐对象调用 `_resolve(key)`。该回调是否跨进程由站点决定。v4 必须有本地授权表。`owner_resolve_calls=0` 只证明未调用旧解析器；检查 `owner_native_calls`、Worker 访问日志、站点 `is_live` 和 `claim` 才能判定无同步目录或本地 Get。
5. [OwnerLeaseCache](../../hisparse_onload/owner_leases.py) 可保留整页或已验证的稀疏视图。`find` 对全部请求区间检查覆盖，命中后增加借用计数。冷项先按 reader 分组，再按可共享的会话合并。采用 `acquire_scoped_sparse_reads / acquire_sparse_reads / acquire_reads_with_stats` 等路径。若希望把首次读移出 decode，可在准入阶段对有限热集执行 `prime_read_leases`。预借会占用 B 的 SDK 窗口和物理引用，记录准入时间、预借字节、峰值和撤权耗时，禁止默认预借整条历史。保留 cold miss 的窗口余量。
6. 新 KV 尾页完成后向 B 执行 `append`，通过可信消息增量更新 A。只在新版本可读后才切换逻辑引用。旧版本通过 `discard` 退役。请求结束时停止新授权，`revoke` 和 `trim_read_leases` 排空活跃引用再删除。共享前缀的另一 scope 可继续访问同一不可变对象。若完成未知，保持隔离，不能靠过期时间假定物理 DMA 结束。

## 数据量和聚合

- 每段 `(src_offset,dst_offset,nbytes)` 以字节计。B 原始源为 `lease.view + src_offset`。稀疏 lease 先用 `RangeMap.offset(src_offset,nbytes)` 换成紧凑视图偏移。每个远端目标落在已授权的 `GPU_base + dst_offset`。重复引用先在同一读域计算源区间并集。若同一数据需分别写至多个目标，物理写量可高于去重源量。源读取放大、目标扇出和额外打包分别统计。
- v4 [aggregate](../../hisparse_onload/owner_aggregation.py) 对每个端口按目标顺序排列，将多个对象的离散本地源组合到连续的远端目标。目标有洞、设备 WR 字节上限或 SGE 上限导致拆 WR。同口按链长和剩余信用形成 WR list，跨口分开。连续小对象可用 `batch_routing="contiguous"`。多口独立写入要求设备支持不重叠区间，单个源触及两口时两口分别持有授权。启用 `register_routed_vector` 后只给需要的端口绑定该源。
- 例如 C4 每个 37,440 B 对象选取 576 B value 和 8 B scale，32 个对象紧凑写 18,688 B。两口均分，每口 9,344 B，32 个源 SGE，4 SGE/WR 时各 8 WR。每口若有 8 个信用、链长 4，且无拆链和重试，理论每口 2 次 list 提交。合计仍有 16 个需确认的 WR。实际 CQ 批次受完成时间、轮询频率和 CQ 容量影响。不能用 4 次 API 调用推断 4 次物理门铃。
- [OwnerWriteGroup](../../hisparse_onload/urma_owner.py) 通过 `hso_urma_poll` 或 `hso_urma_poll_many` 取回多条 CQE，空轮询后可受限自旋，随后等待活动。`_Gather` 按 WR ID、口、状态和期望长度完成核销。目标可见性需 B 端排空和 A 的消费流确认。链长、SGE、CQ 批量收割分别改变提交、描述符与轮询成本。当前没有省略正常 WR 完成证据，也没有承诺 CQE 数按链数缩减。
- `exact + standard` 允许按离散需要的字节读取。`strict` 或抽样校验、源没有可验证切片时可能按校验块对齐，或退到整对象，某些无支持组合直接拒绝。取数放大用 `Σowner_materialized_bytes / Σowner_raw_cold_bytes`，另看 `owner_planned_bytes`。分母为零报告全热及覆盖率。`owner_sparse_pack_bytes`、`owner_sparse_contiguous_bytes`、`owner_copy_bytes`、`owner_pack_bytes` 和 GPU 实际写字节分别报告，避免把 B 侧 SDK 物化与网络重复发送混为一谈。
- 理想 RH2D 用 B 端已注册的源池和 A 端真实 GPU 映射。`vector` 消除额外的跨对象工作区打包，无法保证 SDK 给出的视图在取得前未发生复制。`pack` 使用 B 的 CPU 顺序复制换取较少的 SGE 和 WR。只有独立验证绑定源、无回退、无 A 端中转和 GPU 消费可见性后，才能报告真实 GPU 直写。A 的 DRAM 缓存若命中很多，staged 可能直接省掉整个远端请求。RH2D 的优势集中在 A 端冷数据、冷批足够大、目标相邻且 B 命中率高时。

## 本轮优化和实测

[规划器](../../hisparse_onload/owner_gather.py) 按以下规则执行。

1. 所有请求都先验证身份字段、目标界限、源界限、端口、设备上限和区间类型。单端口单段且不超 WR 字节上限时直接生成 WR。已按目标排序且无需折叠相邻段时复用 `_work_requests`，避免每个对象都经过 NumPy 转换和排序。多口、乱序和相邻合并等保留通用算法。v4 直接计数聚合后的 WR，省去聚合前无用的字典更新。
2. 新增 `gather_plan_cache_spans`。A 在 `rh2d_multirail` 指定，B 在 `OwnerGatherService` 构造时指定，两端可独立开关。范围 0–65536，默认 0。每条计划按输入段数和拆分后的 SGE 数取较大值扣减预算，每个实例最多 128 条，按 LRU 淘汰，超额计划按原流程即时计算。容量以段数衡量，内存预算还要实测进程 RSS。
3. 缓存键含目标长度、每个对象的长度、源和目标偏移、传输长度、端口次序、有效 SGE 与 WR 限额、独立写能力和聚合选项。仅复用已经验证过的完整几何关系。每次仍重新检查 session、对象、当前授权，重新将源偏移映射到当前 lease 并绑定。故障、撤权和窗口回收语义不变。

开发机固定单个 CPU，低优先级。每组 9 轮，每轮 120 次，表格是各轮平均规划耗时的中位数，单位 µs。计时仅含单端每批规划，不含选出缺行、路由选择、对象获取、授权、RPC、CQ 和 GPU。基线取 `a529585`。

| 目的紧凑、两口 | 旧规划 | 新规划，关闭缓存 | 同几何，缓存 4096 | 64 种轮换，缓存 256 |
|---|---:|---:|---:|---:|
| 4 对象、2,336 B | 46.624 | 30.747 | 14.170 | 34.145 |
| 32 对象、18,688 B | 360.170 | 206.445 | 90.578 | 212.113 |

预热后的相同几何命中 1080/1080，64 种轮换均为 0/1080。最后一列同时改变了访问轨迹和容量，仅用于说明低复用时仍需承担额外检查，现场要在同轨迹下开关配对。开发机测量不能外推到 ARM、真实网络或 token 时延。

```bash
python3 -B -m pytest -q onload_tests/test_owner_gather.py -k 'plan_reuse or cached_geometry or fast_entry or planning_receipt'
for n in 4 32; do
  for patterns in 1 64; do
    for capacity in 0 256 4096; do
      python3 -B -m onload_tests.r9_owner_plan_probe --objects "$n" --patterns "$patterns" --cache-spans "$capacity"
    done
  done
done
# 旧版按同一探针读取旧工作树的 Python 实现
prev=$(mktemp -d)
git archive a529585 hisparse_onload | tar -x -C "$prev"
for n in 4 32; do
  PYTHONPATH="$prev${PYTHONPATH:+:$PYTHONPATH}" python3 -B onload_tests/r9_owner_plan_probe.py --objects "$n"
done
```

## 现场需要单列的时间

A 端开启 `profile` 和 `rh2d_multirail.time_control_calls=true` 进行诊断。新增计时不会改变 v4 的版本号，新 A 可接受没有 `planning` 字段的旧 B。旧 B 缺数时不能据此报告零耗时。

| 计数 | 覆盖范围 |
|---|---|
| `device_plan_batches / device_plan_cache_hits` | A 的批次和几何命中 |
| `device_plan_ns / device_queue_ns` | A 路由及规划、排队。启用短句柄时 `owner_handle_queue_ns` 与同一排队区间重合 |
| `owner_plan_batches / owner_plan_cache_hits` | B 报告的规划批次和几何命中 |
| `owner_plan_ns / owner_queue_ns` | B 规划、B 独占队列锁等待，二者均包含于 `owner_check_ns` |
| `owner_claim_ns / owner_acquire_ns` | 目标授权、源访问和装配。`owner_resolve_ns` 与 `owner_assemble_ns` 属于后者 |
| `owner_bind_ns / owner_transfer_ns / owner_release_ns` | 绑定、提交与完成、释放。B 端各段均处于 A 的 `device_rpc_ns` 内部 |
| `visibility_ns` | A 从收到回复、核对回执到确认 GPU 可见。实际 GPU 屏障单独采样 |

建议先测 `0/0` 与 `4096/4096`，若有收益，再拆为 `4096/0` 和 `0/4096`。保持相同 owner 预算、预借、聚合及设备设置。用固定热点、滚动窗口、随机 miss 和突发换热点逐一确认计划命中。若 `owner_queue_ns` 主导，检查并发是否共用一个独占队列组。可对不同请求分配不同已授权会话，各自使用独立 CQ 和互不覆盖的目标区间，控制总在途和 CPU，不直接移除会话锁。若 B 全热但控制 RPC 仍主导，优先扩展同一目的视图的合法批宽并测实际每批对象数。A 主动 READ 需另行证明真实硬件目标映射和撤权，不能由此 WRITE 路线推断。
