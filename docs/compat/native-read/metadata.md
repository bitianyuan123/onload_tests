# 请求里的元数据与 DataSystem 里的对象

源码以 B089 `python/yr/datasystem/hisparse.py` 为准，简称 `hisparse.py`。`KVClient` 在同目录 `kv_client.py`。框架与 SDK 之间的装配代码在 `onload_tests/hisparse_onload/`。本文中的表名均为源代码成员或记录类型。

新请求如何算出可查的键、哪些本地结构共同描述一份 KV，见[请求入口与根元数据](catalog.md)。以下分别说明公开前缀、请求私有对象与一次 P/D 交接的记录格式。普通请求从已知 prompt 查共享内容，只有交接路径凭票据领取一份含长度和分片的快照。

## 从候选前缀到可用页

框架把 **token 序列与模型上下文** 转成累积页键。压缩率、角色、层、TP 与布局由框架适配器的兼容性规则解释，见[框架页表](framework.md)。SDK 把页键当作非空字符串。多个层的 KV、索引数据可以是同一页清单中的不同角色。对象键所带摘要不代替模型兼容检查。

```mermaid
flowchart TD
  I["page_keys · list[str]"] -->|"PrefixLookup → resolve_snapshot"| R["_ResolvedPages"]
  R -->|"启用活跃清单缓存"| L{"_LiveManifests.lookup 命中"}
  R -->|"未启用缓存"| K["_resolve_unique → _key(manifest, page_key)"]
  L -->|"未命中"| K
  K -->|"_read_records → _present"| S{"该 manifest 存在"}
  S -->|"否 → None"| N["停止连续前缀匹配"]
  S -->|"是 → KVClient.get"| J["JSON · page, shards"]
  J -->|"_manifest_refs → ObjectRef.from_dict → _check_ref"| P["role → ObjectRef"]
  L -->|"命中 → entry.shards"| P
  P -->|"缺少必需角色"| N
  P -->|"快照 retain 或 retain_group"| V{"epoch 有效，revision 变化时重新 resolve 一致"}
  V -->|"否"| X["前缀不可用"]
  V -->|"retain → _retain_shards"| G["_hold_keys → increase_refs(payload keys)"]
  V -->|"retain_group → 去重并分批持有"| G
  G -->|"有获取失败项"| F["release → decrease_refs 已持有项"]
  G -->|"成功 → _validate_retained → _present"| C{"依赖与清单仍存在"}
  C -->|"否"| F
  F -->|"错误上报"| X
  C -->|"是 → LogicalRef 或分组上下文"| B["框架绑定或恢复前缀"]
```

`resolve(page_keys)` 返回**按输入顺序**的 `list[dict[role,ObjectRef] | None]`，重复键查一次再展开。`resolve_snapshot` 创建一次准入用的只读映射。普通 `resolve` 不从活跃清单表直接返回结果，`resolve_snapshot` 才利用该表。清单解析成功仍可能在获取引用时失败。某页不满足全部角色或有效性时，框架终止连续前缀或重算。

### 落在 DS 的键和值

`H(x)` 为字符串 UTF-8 的 SHA-256 十六进制。`S = "hs1." + H(namespace) + (".p" if durable else ".m")`。为便于阅读，下表省略租户隔离前缀，Worker 内部的键见[目录和授权](directory.md)。`_encode` 使用排序、紧凑 JSON。表内的记录和数据本身都由 DS 对象服务存储，Master 只维护其目录元数据，不在目录行内保存清单正文。

| 应用对象键 | 值与生成函数 | 谁消费，何时变化 |
|---|---|---|
| `S.manifest.H(page_key)` | `{type:"manifest",page:page_key,shards:{role:ref.to_dict()}}` | 发布方 `_select_manifest` 设置依赖，按 NX 选定。后续准入用 `_manifest_refs` 解析 |
| `S.intent.H(op_id)` | 通常为 `{type:"object",ref:…}`。`publish_manifest` 的 intent 记录整份清单 | 写入前声明同一操作的预期内容。重试时验证现值，回收时按 intent 找回目标 |
| `S.data3.H(op_id).size.digest` | `size` 字节原始 KV，`digest` 为完整 payload 摘要 | standard / sample 的内存对象。内容相同但操作号不同仍可产生不同键 |
| `S.data2.H(op_id).size.binding` | 原始 KV。`binding` 绑定大小、整页摘要、分块大小和按序分块摘要表 | strict 分块校验。摘要表存在 `ObjectRef`，无需按行访问 DS 目录 |
| `S.data.H(op_id).size.digest` | 仅有整页校验的旧对象 | 普通路径可整页验证。新原生 READ 拒绝旧格式，需重新发布 |
| `S.receipt.H(op_id)` | 已提交对象记录或胜出的清单 | `query_commit`、发布前检查。显式开启私有 data-receipt 格式时以数据本身作确认，不写单独 receipt |
| `S.candidate.H(H(page_key)+"/"+attempt_id)` | 独立前缀生产者的暂存信息 | `PrefixCandidate` 隔离并发写者。失败清理以前先重放未确认的 NX，防止删掉胜出对象 |

`ObjectRef` 是冻结的 Python dataclass。字段 `key:str,size:int,digest:str,durable:bool,op_id:str,chunk_bytes:int,chunk_digests:bytes`。序列化时将分块表转 Base64。`_binding` 本地重算，算法为 `SHA256(utf8("hs2:{size}:{digest}:{chunk_bytes}:") + table)`。`_check_ref` 对照当前作用域重算键，不能从中得知 B 的网络地址、Worker 代次或 URMA 权限。

**私有作用域**　`private_request` 将随机 secret 变成 `parent._key("private", secret)`，再作为子 Store 的 namespace 计算新的 `S`。打开 `HISPARSE_PRIVATE_DATA_RECEIPT=1` 时新私有请求使用 `private-d1` 格式。框架请求 ID、源块号、操作号和 DS 键不可互换。跨请求共享必须经过公共前缀协议。`_PrivateStore.publish_manifest` 不允许直接发布私有对象。

### 准入与引用的调用关系

| 调用及参数 | 组件内处理 | 返回值或失败语义 |
|---|---|---|
| `PrefixLookup(store, keys)` | 去重，SDK 支持时建立快照。`_resolve_unique` 批量形成 manifest 键 | `manifests()` 给框架位置与角色判定。没有命中的页为 `None` |
| `_read_records(keys)` | 每 1,000 个不同键调用一次 `_present`。B089 走 `query_object_sizes`，主线内存对象走 `exist`，只对非空命中调用 `get`。按原顺序对齐结果 | JSON 字典，或不存在。返回缺项、错页和对象消失报错。RPC 细节见[常规读取](prefix-rpc.md) |
| `snapshot.retain(page_key)` | 对依赖键去重，`increase_refs`，校验依赖与清单仍存在。检查快照 epoch，活跃清单 revision 变化时复核 | `LogicalRef[role] → ObjectRef`。部分获取时先归还已成功部分。直接 `store.retain` 会先重新 `resolve` |
| `snapshot.retain_group(keys)` | 仅用于共同释放的多页。跨页依赖去重，按 `_NATIVE_GET_LIMIT=10000` 分批持有，检查依赖和所有清单 | 在上下文内返回只读页映射，异常回滚。SDK 分批上限与每次 1000 个清单探测是两处限制 |
| `LogicalRef.release()` | 在锁内调用 `decrease_refs`，只保留失败键，清理活跃清单用户 | 失败抛 `IncompleteRelease`，可携带原引用重试。不能用 `ReadLease.release` 替代 |
| `locations(refs)` | 每 64 个调用 `get_object_locations` | 位置诊断，不产生物理 grant。正常每步读取不要求调用 |

### 进程内的表和计数

| 所在对象 | 实现与键 | 值及修改时机 | 能避免的工作 |
|---|---|---|---|
| `_ResolvedPages._pages` | `MappingProxyType` 包装字典，页键 → 角色表或空 | 一次准入构造，附 `_epoch`，只读 | 消费同一快照时重复解析 JSON |
| `_LiveManifests._entries` | 带锁 dict，页键 → `_LiveManifest` | shards、记录大小、users。仅启用字节预算时存在。最后一个持有者离开即移除，冲突或失败使 revision 失效，fork 后拒用 | 有重叠请求时的清单读取。不能跳过逻辑引用与存活检查 |
| `_PrivateStore._ops / _active` | `set[op_id]` 和 `dict[op_id,int]`，同一个线程锁 | 写入登记操作。进入读写时增加计数，退出归零删除。关闭或封存后拒绝不合法操作 | 避免在本进程仍借用时删除私有键，不参与集群选主 |
| `_PrivateStore._cached_versions` | 惰性 `WeakValueDictionary`，操作号 → 本地版本令牌 | 与 `_cached_read_epoch` 一同返回。discard 弹出令牌，批量回收清表 | 阻止把过期本地内容当作新对象 |
| `_ReadPool._pending` | `dict[ObjectRef 或 _SparsePlan,_Fetch]`，`_SparsePlan` 含 ref、区间元组、总大小 | `_Fetch.ready` 是 Future，另有 users、buffer、view。相同在途计划合并。最后用户退出即释放 | 同时读取同一计划的重复物化。不提供跨批常驻数据 |
| `RangeCache` | 依据作用域身份、弱引用、ref、`cached_read_version` 组合索引 | 显式启用后持有已读区间与数据。`_subtract` 计算差集，`_assemble` 在 CPU 装配 | 可省重叠读取，增加本地 DRAM 与 CPU 复制 |
| `ReadMappings` | 登记对齐的本机地址范围、设备映射、guard 和借用数 | CUDA 注册成功后可复用映射。最后用户归还后才可淘汰 | 降低重复注册。地址仍映射不表示上批 KV 仍有效 |

这些表没有把整个分布式目录同步到推理进程。只读清单依赖不可变发布与逻辑引用，物理地址依赖在 B 保留的原分配。独占私有追加由单一请求作用域负责。当前没有整段 KV 的分布式读写锁、跨页事务提交或目录副本推送协议。

## 请求的私有作用域、交接快照与恢复边界

`private_request(request_secret=None)` 提供一组私有写入与回收操作。默认 secret 由 SDK 随机生成，作用域由命名空间和 secret 派生。`_PrivateStore.publish_manifest` 与 `prefix_candidate` 拒绝公开私有分片。已知 secret 时可重新打开指定作用域并检查封存、回收记录。已封存记录可含操作号，但操作号集合不等于按层排序的页表，没有普通 `rid → secret → 最新页版本` 的恢复接口。

| 代码 | 私有作用域如何分配 | 能否靠一条记录遍历整请求 |
|---|---|---|
| vLLM `SourceLayer._write` | 遍历发生变化的块。独占且仍未填满的可追加 `PrivateTail` 可以复用写入方。其他分支可为新块版本创建 `self.public.store.private_request()` | 同一请求可关联多个作用域。需结合组分配、每层 `pages`、有效位和公共绑定 |
| SGLang `DataSystemPageSource.new_request` | 每个活动请求创建私有写入方。`RequestPages` 还持有公共依赖与延迟回收项 | `requests[slot]` 在本机能遍历当前页源。私有写入方不包含公共前缀、设备位置或尚未备份的最新行 |

[八步回放的分组记录](scope-evidence.csv)中，两个请求第一步共取 60 个私有引用。vLLM 涉及 60 个作用域，SGLang 涉及 2 个。两者均可经一次 `acquire_scoped_sparse_reads` 调用合批。这里统计的是当前批中出现的作用域，不能据此推算整请求页数、远端 RPC 数或线上请求规模。

### SGLang 的一次 P/D 交接

显式配置 `compatibility_id` 与 `pd_handoff_secret_env`，并满足单 rank、完整 prompt 和分离部署条件，才会使用 `DataSystemPDHandoff`。这条路径给出了一份真实的请求级索引实例。时间边界是本次 prefill 结束，后续 decode 不向它追加页。

| 步骤与调用 | 输入和存放位置 | 处理结果与约束 |
|---|---|---|
| 约定接收者上下文，`key(req) / ticket(req)` | 本地以 `(rid, bootstrap_host, bootstrap_port, bootstrap_room)` 管理在途请求。双方用共享密钥和 namespace、兼容域、bootstrap、salt、prompt 摘要及布局等派生 HMAC 票据 | 集群交接键用 `ticket`，不含 `rid`。同一输入跨房间不能直接领取另一份交接 |
| P 端 `publish → _write_rows → seal_handoff` | `length=len(origin_input_ids)`，`public` 为连续公共页键列表。私有后缀按 `{page}/kv{layer}`、`{page}/index{layer}` 组织 | 冻结源作用域，记录 `fence` 和 `handoff-owner`。`handoff-offer` 对象保存 `{source,shards,metadata:{length,public}}`，以私有分片键登记依赖。公共键由接收者另行持有 |
| D 端 `accept → claim_handoff(ticket,nonce)` | 同一会话重试沿用同一 nonce。检查长度、重新计算的公共键序列和完整私有角色集合 | `_retain_prefix → _bind_prefix` 恢复公共段。私有 KV 通过 `acquire_read` 读取并写入接收者的新作用域，index 按布局恢复。不能把原端地址直接当作接收端地址 |
| D 端 `_confirm → _finish`，P 端 `poll → _settle` | 成功路径由接收者 `ack`，再安装 `requests[slot]`。发送者读取 `handoff_status` | 到达 `acked / aborted / cancelled` 终态后，发送者 `finish_handoff` 清理源私有对象和交接内容，归还公共引用。超时发起取消还要和领取竞争，不能仅靠计时器释放 |

未启用该机制时，`prepare_pd_receive` 还可在本机 `_pd_prefixes[rid]` 暂存公共引用，剩余部分由接收通道交付。该字典不能跨进程发现。上述 P/D 分支按源码核对，准入 CPU 测试没有运行 P/D。

代码见 SGLang `python/sglang/srt/managers/hisparse_datasystem.py:119–156,380–393`、`hisparse_datasystem_handoff.py:46–108,121–174,203–222,270–389`。SDK B089 `hisparse.py:2549–2577,2599–2655,2816–2820,2949–2993,3018–3038,3163–3218`，主线相应路径见 `2537–2565,2587–2643,2804–2808,2937–2981,3006–3026,3151–3206`。普通写入分配见 vLLM `vllm/v1/hisparse/external_source.py:127–222` 与 SGLang `managers/hisparse_page_source.py:100–200`。

### 若要按会话恢复持续 decode

以下为扩展设计，当前未实现。仅当目标包含进程丢失后续跑、主动迁移或跨机暂停恢复时，才需要在已有共享前缀之外持久记录一个恢复点。

1. **确定身份与进度。** 用经授权的 `(tenant, session_id, model_layout_id)` 定位已提交的 `generation`。记录已物化的 token 边界、token 历史摘要、公共页键、每层 KV 与必要 index 的分片引用、尾页有效范围。恢复推理还需另存已采样 token、采样状态等框架信息。
2. **先写对象，再公布版本。** 选择所有层均已完成的边界。排空未完成写入，把仍在设备或 `PrivateTail` 中且恢复所必需的数据封存。固定全部依赖，持久化不可变页索引。用带版本条件的原子更新发布新根，并隔离失去所有权的写者。此处需要新增协调协议，现有 `commit`、`publish_manifest`、一次交接票据均不提供该事务。
3. **先持有，再恢复。** 校验租户、模型与分片布局，取得该代的有效引用，重建本地块号、索引与页表。物理地址和设备槽重新分配，读授权重新获取。读者退出后才回收旧代。若只在固定间隔保存恢复点，需重算恢复点之后的 token。
4. **持续 decode 仍使用本地页表。** 恢复点频率决定最大重算量与写入成本。可只写变化的索引分片，不要求每个 top-k 或每个 token 往返读取整份目录。若目标包含节点失效，还需保证根和被引用对象具有相匹配的持久性或副本保障。

## 两个请求重叠时复用哪些元数据

这是独立的 **SDK 级 CPU 试验**，补足 Lab 私有历史回放未走共享前缀准入的空白。`capture_prefix.py` 写入一页、两个角色 `kv0 / index0`，调用 `publish_manifest`，由两个重叠的 `PrefixLookup` 分别持有引用。两者获取相同的 `[(25112,584),(26864,584)]`。待两人全部释放后再发起第三次准入。模拟端点只实现字典、计数与切片，不执行 DS 服务的分布式 NX、依赖登记、注册与 DMA。

| 探针阶段 | B089 的 `query_object_sizes` | 主线的 `exist` | 两版的其他调用及结果 |
|---|---|---|---|
| 请求 1，输入同一页键两次 | 2 次，共 4 个查找项 | 2 次，共 4 个查找项 | 清单去重后先查 1 个键，`get` 取清单，`increase_refs` 持有两角色，再复核 3 个键 |
| 请求 2，禁用活跃清单 | 2 次，共 4 项 | 2 次，共 4 项 | 与请求 1 相同，角色用户数各升至 2 |
| 请求 2，启用 64 KiB 活跃清单 | 1 次，共 3 项 | 1 次，共 3 项 | 节省一次清单探测与一次 `get`。仍需 `increase_refs` 和 3 个键的存活检查 |
| 请求 1 借读后，请求 2 同计划借读 | 0 | 0 | 第一次 `native_read_intervals` 取 1,168 B，第二次增加用户，不再次物化。窗口仍为 1,168 B |
| 归还两个读取窗口，再由请求 2 借读 | 0 | 0 | `window_used` 先归零，再发起一次 1,168 B 的区间读。两份逻辑引用仍有效 |
| 归还逻辑引用，再准入请求 3 | 2 次，共 4 项 | 2 次，共 4 项 | 两次 `decrease_refs` 后 users 归零。活跃清单不再命中，重新读取 `get` |

**结论**　同进程重叠引用、同时在用的数据窗口和跨批物理绑定有三个不同的命中条件。提前释放窗口会使下一次相同范围再次取字节。提前释放最后一个逻辑用户会使下次重新查清单。上述表格只统计 Python 接口。SDK 自身可能聚合引用变更，真实 RPC 数还取决于 Worker 本地命中与目录分组。

在与八步回放相同的隔离环境，导出 `LAB DS_B089 DS_MAIN`，运行 `python3 capture_prefix.py` 并对照[两版原始计数](prefix-evidence.csv)。[采集脚本](capture_prefix.py)在预置公共 manifest 后清空计数，`size_keys/exist_keys` 统计查找项总数，同一个清单可先后出现在探测与复核中。此处不将持有的逻辑引用次数解读成 Master 的实际引用数。


## 写一行、改页表、发布前缀

下图展示不走私有尾页的单页同步提交。共享前缀发布是另一项有独立条件的操作。提交私有行不会自动发布清单。

```mermaid
sequenceDiagram
  participant F as 框架页源
  participant T as PageTransfer
  participant S as HiSparseStore
  participant B as 写端 KVClient
  F->>T: write(op_id, src, layouts, pairs, size)
  opt 已有 base_ref，非私有尾页且基页缓存未命中
    T->>S: reader.acquire_read(base_ref)
    S-->>T: ReadLease.view
    T->>T: bytes(base.view) → 释放基页借用
  end
  T->>S: begin_write(op_id, size)
  S-->>T: WriteLease.view
  opt 保留基页中未更新的行
    T->>T: write.view[:] = original
  end
  T->>T: write_blocks(src, view, layouts, pairs) → Completion.wait()
  T->>S: commit_confirmed → commit(write)
  S->>B: set_immutable(intent) → get 确认
  S->>B: set_immutable(ref.key, payload)
  opt standard 或 sample
    S->>B: _verify_memory_commit → get_commit_buffers 或 get_read_only_buffers
  end
  opt 独立 receipt
    S->>B: set_immutable(receipt) → get 确认
  end
  S-->>T: ObjectRef
  T-->>F: ObjectRef
  F->>F: 安装 Page 和 valid 或更新 state.pages 与 length
  opt 另有完整共享页待发布，所有角色已准备
    F->>S: PrefixCandidate.publish(shards, required_roles)
    S->>S: _select_manifest → target = _key(manifest, page_key)
    S->>B: set_immutable(target, record, dependencies=payload_keys)
    S->>B: get([target])
    B-->>S: 实际胜出的 manifest
    S->>S: _confirm → 校验角色 → matches = _equal_content
    S-->>F: winner[role]，内容是否相同见 candidate.matches
  end
```

`begin_write` 在 SDK 本地做配额预留并创建可写视图。`write_blocks` 写本机窗口，GPU 路径有提交与确认两个时点。此时尚未提交给 B。`commit` 可能包含多次客户端调用。`abort` 结束尚未提交的本地租约，不能撤销已经成功的远端持久操作。`commit_confirmed` 在指定异常下用 `query_commit(op_id)` 回查，要求操作号、大小和对原 payload 重算的摘要一致。无法确认即不安装新引用。

| 动作 | 输入 → 处理 → 输出 | 可见范围 |
|---|---|---|
| 部分页更新 | `base_ref → acquire_read → bytes(base.view) → write.view[:]`，再按 `pairs` 覆盖新行 | 默认路径会读旧整页。旧页仍有读者时不能原址修改 |
| 尾页追加 | `append_tail` 检查私有作用域、有效位与独占条件，复用或分配 `TailPool`，`write_blocks → wait` | 持有 `PrivateTail.data + mask` 的本请求可以读已完成行。不产生公共 manifest |
| 异步封页 | 满页且满足 `DeferredSeals.accepts`，`submit` 后后台确认，调用方在 `_complete` 检查结果并 `install(ref)` | 未确认时保留完成的本机页。必须计入队列背压、最后封页和排空。两套框架的实际触发点以[框架章节](framework.md)为准 |
| 同步提交 | `_commit_group` 生成 intent、payload、可选 receipt。standard/sample 校验已有值，防止 NX 遇到旧键时误认为写入成功 | 确认后返回不可变 ref，调用方更新页表。只写数据或只收到部分确认均不可公布 |
| 公共页发布 | `_prepare_manifest` 核角色集合、收据、暂存归属和对象存在。`_select_manifest` 以依赖集做 NX，读回已选记录 | 同一键可能被不同生产者并发提议。`PrefixCandidate.publish` 返回胜出集合及 `matches` 状态。`publish_manifest` 对不同内容抛 `CommitConflict` |
| 释放与删除 | `_discard` 先查活跃用户和 intent，再删 payload/receipt，最后删 intent。`_discard_group` 保留同样的重试顺序 | 请求删除与解除远端原分配的物理授权分离。后者仍依赖 CLOSE/RELEASE |

**跨 Worker 竞争**　NX 返回成功并不足以证明指定 Worker 持有预期字节。B089 可能将另一写入者登记为旧版本的 ACK 位置，主线可能在回滚本地新条目后返回成功。固定写入端点、同键同内容、核验已选清单、确认直连 B 的实际持有状态缺一不可。并发异值写入的差异来自源码，尚待实机故障测试。

**可见性代价**　只要求同请求可用时，私有尾页可将多次整页提交合并。要求每步远端可恢复时，必须等待该步满足恢复契约，或另行设计持久追加日志。延后确认会改变语义。不能将未排空的前台耗时与全量同步提交直接排序。远端写入和全局引用的实际服务栈见[写入与回收](write-rpc.md)。

## 源码核对入口

| 文件 | 对应行号及符号 |
|---|---|
| `python/yr/datasystem/hisparse.py` | 42–129 键摘要与对象，327–385 窗口，638–831 读池与写租约，851–1075 活跃清单和快照，1151–1240 候选发布 |
| 同文件 | 1289–1375 端点和策略，1436–1529 键与读取，1578–1657 单写，1759–1915 成组提交与发布，1946–2056 解析和引用 |
| 同文件 | 2070–2159 整页，2198–2393 稀疏区间，2405–2446 作用域，2534 预取，2599–2927 私有请求 |
| `hisparse_onload/` | `prefix_snapshot.py:4–33`、`bridge.py:399–422,1140–1270`、`private_tail.py:41–147`、`async_seal.py:12–85`、`range_cache.py:104–201` |
