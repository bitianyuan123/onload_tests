# P/D 分离 · 如何让另一台机器接管完整历史

**版本说明**　本文固定在 NR 基线。已实现的 P/D 方案见[本轮设计](pd-runtime.md)与[现场复核](pd-results.md)。

Prefill 进程 P 计算输入历史，Decode 进程 D 在另一张卡或另一台机器继续生成。P、D 是推理角色，与 DataSystem 的本地 Worker A、数据 Worker B 分属两套命名。**D 需要能完整寻址的本地请求状态。P 的本机块号、Python 对象和虚拟地址无法直接充当这份状态。**

先说明请求根、逻辑页表和领取语义，再对照 vLLM 的实际导入流程。原生源码基线为 `9d96fcd5760a`，本分支为 `2aa0802ddf40`，DS B089 为 `2833f598de7e`，主线为 `27b504399e37`。SGLang 为 `d520d156edc6`。这是一份接口与正确性分析，本次没有新增 vLLM P/D 运行时。

## DS 应保存请求在交接时的逻辑页表

**建议在 DS 保存一次交接对应的不可变逻辑页表。D 在准入时把自己负责的分片全部解析到本机，后续只维护本地增量。** 如果业务只需要 P→D 交付一次，DS 不必始终知道 D 此刻生成到了第几个 token。只有在要求从另一台机器恢复 decode、分叉或者再迁移时，才需要发布下一代。

一个请求可以用三种不同的键访问。它们的边界决定了需要解决哪些并发问题。

| 查询问题 | 键 → 值 | 所有者与更新时机 |
|---|---|---|
| 哪些历史可供其他请求复用 | `prefix_key → {role: ObjectRef}` | DS 的公共 manifest。按完整联合单位发布，相同前文可由多个请求共享 |
| 指定请求这一次究竟交付了什么 | `(tenant, request_uid, generation) → snapshot_id → ordered entries` | 建议由 P 写入、DS 保存。包括公共引用和未公开的完整页、尾页。每代发布一次，发布后只读 |
| D 如何在本机访问这些行 | `(local_request, group, q) → block_id`，再按层查 `pages[block_id]` | D 的 block pool、页源、设备表。分配、CoW、驻留和回收只改本机结构 |

`request_uid` 标识一次独立请求，不能用相同 prompt 的摘要代替。`generation` 标识不可变的 KV 快照内容。`owner_epoch` 是推进中的写权代次，只在允许重新指派写者时需要。目标协议可以授权多个 D 只读同一历史，只有当前获得执行权的 D 能以原请求身份提交后续进度。现有私有票据只允许一个会话领取。明确的分叉要分配新的分支 ID。

### 哪些信息能够跨机复用

```mermaid
flowchart TB
  T["ticket · generation"] -->|"claim_handoff"| R["请求快照"]
  R -->|"public keys → retain"| U["LogicalRef"]
  R -->|"claim.shards[role]"| V["私有 ObjectRef"]
  U -->|"按组、层、页序号展开"| E["D 的逻辑页条目"]
  V -->|"检查权限与 valid"| E
  E -->|"allocate → get_block_ids"| B["D 的源块号 a"]
  B -->|"绑定 ref 与有效位"| L["SourceLayer.pages[a]"]
  E -->|"按角色 gather_batch"| I["D 的 indexer KV"]
  L -->|"首个真实缺行 → acquire_sparse_reads"| F["DS 读会话"]
  F -->|"bindings.find(key)"| G["已有授权或首次 BIND"]
```

| 内容 | DS 的逻辑页表 | D 进程实际保存 |
|---|---|---|
| 稀疏主 KV | 每层、每分片已封存的源块版本对应一个 `ObjectRef`，另记逻辑行范围、有效位和可解析的授权域 | `SourceLayer.pages[a] = Page(ref, transfer, valid, …)`，只为本机所在的层、分片建表 |
| 公共单位 | 有序的前缀键、覆盖区间及对应清单的身份。可引用已有清单，避免重复存储所有角色 | 准入时批量解析公共键，获得并持有依赖的 `LogicalRef`。本机条目直接指向解析后的 `ObjectRef` |
| 私有部分 | 包括任何未公开的整页和不满页。主 KV 与 indexer 都要有对应角色，依赖必须先于请求根受保护 | 有效位和授权范围随引用安装。尾页首次追加先转为 D 独占的可写页 |
| 算子与通信 | 只保存可移植的布局、角色、对象键、长度、版本约束及授权标识 | `PageTransfer`、`KVClient`、`HiSparseCacheHandle`、CUDA 事件、GPU 地址、热槽、LRU、读窗口和 URMA 授权均在本机建立 |

`PageTransfer` 持有具体连接、锁、读策略与本地缓存。`ObjectRef` 是可序列化的值。存储 `ObjectRef` 时还要能验证其作用域，知道对象名本身不代表获得读取权限。不能把私有 secret 写进公共清单。

**不必永久保留两套展开后的页表。** D 可在导入时构建临时向量，校验顺序、长度、有效位、角色和布局，再将引用直接安装到各层的 `pages`。完成后释放临时向量，只保留请求身份、快照代次、必要的依赖持有者和运行中的本机表。

### 现有 DS 已经提供的一次性交接

以下为 B089 `python/yr/datasystem/hisparse.py` 中的实际代码。主线有相同的交接接口。SDK 已有按票据存取私有快照的基础能力。vLLM 没有把这些字段组织成完整请求并接入该接口。

`PrivateRequest.seal_handoff` 第 2956–2963 行取单个私有作用域的角色引用。`metadata` 由调用方定义，SDK 没有从原始请求推断页表。

```python
        refs = {}
        for role, ref in shards.items():
            _identifier(role)
            store._check_ref(ref)
            refs[role] = ref.to_dict()
        record = {"source": store._source_scope, "shards": refs, "metadata": metadata}
        payload = _encode(record)
        reservation = {"source": store._source_scope, "digest": _digest(payload)}
```

`ClaimedHandoff._open` 第 3195–3199 行建立受限读入口。

```python
            p._checked_record(p._key("handoff-gate", self.ticket), self._gate)
            self.shards = MappingProxyType(shards)
            self.metadata = offer["metadata"]
            self.store = _SnapshotReader(self._source, shards.values())
            return self
```

`_SnapshotReader.acquire_sparse_reads` 第 3112–3115 行检查本次授予的对象集合。这里可以先领取引用，需要某一行时再读取。

```python
    def acquire_sparse_reads(self, items):
        items = [(ref, ranges) for ref, ranges in items]
        self._checked_refs(ref for ref, _ in items)
        return self._store.acquire_sparse_reads(items)
```

这与把一个长期可写请求根交给多个 D 的要求有明显区别。现有 `_checked_record` 使用不可变写入和回读比较。B089 见 `hisparse.py:1439–1448`，主线见 `1429–1438`。指定固定写入 Worker、租户与命名空间后，领取与取消可竞争同一条 `handoff-gate`。相同票据在同一存活会话使用相同 nonce 可重试。新会话即使使用同一个 nonce，也不会继承旧会话的领取权。这里没有可用于自动转移写权的通用版本 CAS。

## 两个 D 同时领取，一个 D 失联

### 不可变页多读，接管权单写

将协调点限制在领取、发布新一代和回收。表中的带版本条件更新是需要新增的机制。若没有可靠的条件写，第一阶段只支持固定写入端的一次性交接，拒绝自动抢占。

| 机制 | 合适的使用范围 | 代价和限制 |
|---|---|---|
| 请求级分布式读写锁 | 旧存储只能原地修改共享页时，短时保护冻结或切换操作 | 跨整个 decode 持读锁会阻塞交接和回收，失联需要租约和旧写者隔离。按 token 加锁会把同步操作放回热路径 |
| 不可变页 + 一次领取 + 单写者 | 当前 P→D 单次交付。公共页多读，私有部分由一个 D 接管，D 自身写追加区 | 现有 SDK 可验证单作用域的竞争与持有。领取成功后 D 崩溃，无法仅凭超时让另一会话安全接管 |
| 版本条件写 + 写权代次 | 支持重新调度、检查点或转移到另一台 D。先准备新对象，再按期望版本更新小型请求根 | 需可线性化的权威控制记录，或带持久化和故障隔离的唯一提交者。版本冲突方只清理自己的未发布对象 |

**一次交接的推荐选择**为第二行。需要跨 D 恢复时，再将第三行用于小型控制记录。现有普通 DS KV 接口不能直接假定具有这种条件写语义。强一致控制器可以只维护权属与最新根指针，无须接管载荷与逐页访问。

```mermaid
sequenceDiagram
    participant P as P
    participant S as DS
    participant A as D1
    participant B as D2
    P->>S: seal_handoff(ticket, shards, meta)
    A->>S: claim_handoff(ticket, nonce1)
    S-->>A: claim.store + shards + metadata
    B->>S: claim_handoff(ticket, nonce2)
    S-->>B: CommitConflict
    A->>A: 验证页表 · 导入索引 · 恢复末页
    A->>A: 本机可运行 · 允许调度
    A->>S: claim.store.acquire_sparse_reads
    S-->>A: ReadLease
    A->>A: wait → release → drain
    A->>S: claim.ack()
    P->>S: finish_handoff(ticket)
```

图中展示延后 ACK 的用法。D 本机可运行与下文权威记录中可领取的 `READY` 分属两个状态。**现有 SDK 的 `ack()` 会关闭快照读取入口。** 因而不能仅凭 D 已装好对象引用就通知 P 回收。上图允许 D 在仍持有 claim 时按需读私有对象，P 保留对应的交接资源。后续可按下列条件缩短持有期。

| D 的实际依赖 | 允许 ACK 的最早时刻 |
|---|---|
| 私有对象仍经 `claim.store` 读取 | 所有后续步骤都不再依赖原快照，且本地读租约、缓存借用及在途传输已排空 |
| 已将所需私有页和索引转移到 D 自有域 | 校验独立副本可读并排空旧读之后。P 可以在 D 继续 decode 时回收原私有对象 |
| 未来的免复制所有权转移 | DS 已原子建立 D 的独立逻辑持有权，旧授权的释放不会使 D 的对象失效。现有单次交接尚无此保证 |

### 允许故障接管时的乐观并发控制

下面是目标协议的伪代码，`CAS` 指只有当前记录符合期望条件才能原子更新。`revision` 防止覆盖并发提交，`owner_epoch` 隔离以前的写者。即使检查点复用同一份 KV 历史，接管后也必须推进写权代次。

```text
old = read_authoritative(tenant, request_uid)
require old.state == READY and old.snapshot_id == ticket.snapshot_id
won = CAS(key, expected=(old.revision, READY, old.owner_epoch),
          new=(old.revision+1, CLAIMED, old.owner_epoch+1, D_session, old.snapshot_id))
if not won: reload outcome and reject a different winner

# 仅在明确的检查点或再次交接时执行
next_snapshot = seal_changed_pages_and_index(parent=old.snapshot_id)
publish_if_current(key, expected=(revision, D_session, owner_epoch),
                   new_snapshot=next_snapshot)
```

- 两个 D 同时读取同一版本时，只允许一方提交领取结果。失败者从权威记录查询胜者，不能直接重试覆盖。只有相同提交身份和内容可幂等返回成功。
- D1 失联后，必须先取得新的写权代次。新对象使用独立代次和操作标识。请求进度、对外输出、根发布和销毁必须由校验代次的一方执行。只在本地判断时间或锁是否过期，挡不住恢复运行的旧进程。
- DS 与控制器之间不假设跨系统事务。先保护所需依赖并写完索引分片，再发布根。读取者先取得仍有效的快照持有权再展开，失败则从新根重试。未发布的新分片按写入尝试清理，已有读者仍在使用的旧代继续保留。
- 领取后失联和 DMA 超时都不能直接判定可回收。必须确认旧访问已排空、相关授权已撤销，或继续隔离那段分配。现有 SDK 不能安全判定时保留资源并报告待恢复状态。
- 若业务只记录 P 的快照，D 崩溃后只能从该交接边界及已有输入重算。若要求按最后输出恢复，还要提交追加页、索引、采样与输出进度。仅复制页表不能恢复任意时刻的模型执行。

## SDK 实测与证据范围

本次使用两版仓库自带的 `IntervalKV` 内存替身，各执行 10 项 SDK 用例。覆盖六个会话竞争同一票据、领取与取消竞争、结果不明后的重试、越权拒绝、读租约未释放时禁止 ACK、源端重开与离线清理等。六个会话共享同一个模拟存储，测试不能证明多机故障下的线性一致性。

另加一组 **四页逻辑表** 验证。构造 214 行，前两页公开，第三页是未公开的完整页，第四页仅 22 行有效。每页有一个主 KV 和一个 indexer 角色。D 从 `claim.metadata` 中提取长度与公共键，公共对象从 `snapshot.retain` 获取，私有对象从 `claim.shards` 获取。仅在本地用 `(reader,ref)` 表示访问方式，不创建 vLLM 运行时。

| 观测项 | B089 | 主线 |
|---|---:|---:|
| SDK 定向测试通过 | 10/10 | 10/10 |
| D 领取与保留引用时读取的 KV 载荷 | 0 B | 0 B |
| 按行读取 5、80、174、213 各 32 次 | 128 次 | 128 次 |
| 主 KV 区间读取总量 | 74,752 B | 74,752 B |
| 这 128 次行读期间普通 Get、大小查询、存在性检查、增加逻辑引用 | 均为 0 | 均为 0 |
| 越过有效尾行、带在用租约 ACK、ACK 前回收、ACK 后继续读取 | 均拒绝 | 均拒绝 |

测试只覆盖 SDK 的引用交接和读取，未执行完整模型的 128 步 decode。公布时 P 自身可能读取并验证载荷。D 建表时仍读取控制记录和清单。测试没有物理 URMA、真实 Worker RPC 或 GPU，也没有测试 D 加载索引张量的耗时。后面的 214 行 vLLM 实验另用三个公共页，与这里的输入不同。

```bash
python3 -B capture_pd_snapshot.py "$DS_B089"
python3 -B capture_pd_snapshot.py "$DS_MAIN"
```

[采集脚本](capture_pd_snapshot.py)和[原始结果](pd-snapshot-evidence.json)附在离线版末尾。

## 原生机制与本分支的分界

| 能力 | 原生 vLLM | 接入当前 DS 外部页源后 |
|---|---|---|
| 调度与驻留 | 已有 `HiSparseCoordinator`，绑定具体的缓存管理器，管理主机分配、迁移、可回收设备副本和增量同步 | 继续使用同一协调器。此分支在 coordinator 增加 `prompt_prefix_only` 及长度上限。请求页的 DS 引用由执行端的页源管理 |
| 执行和元数据 | 已有 `HiSparseConnector`，分调度和 Worker 两种角色。`HiSparseConnectorMetadata` 传迁移、CoW、失效块、镜像、全设备判定和驻留增量 | 新增 `prefix_loads / prefix_saves / released_sources / finished_prefix_requests`。`PrefixScheduler / PrefixWorker` 查、导入和发布公共前缀。`HiSparseStore` 属于 DS SDK |
| 跨进程传输 | 在受支持模型和拓扑上，`MultiConnector` 可以配合 NIXL 或 Mooncake 交付主 KV 到 D 的主机池、indexer 到 GPU 组。原生 HiSparseConnector 自身报告 `requires_kv_delivery=False`，外部匹配默认 `(0,False)` | 外部源模式的组合校验只允许独立联合模式，或明确限制的 HiSparse + Offloading 组合。`offloader` 负责 indexer 卸载，不提供 DS 私有历史交接 |
| 主机内存 | 原生 pinned 或共享主机池有可注册的实体后备。原生导入为全序列预留主机页 | `HiSparseHostPool.allocate` 可返回 `device="meta"` 的逻辑占位。`allocate_hisparse_kv_caches` 在此分支令 `host_reg=()`。不能把原生连接器配置限制去掉就向占位地址传输 |
| 私有后缀 | 真实传输连接器交付本机已算前缀之后应交付的块，并报告完成 | vLLM 联合前缀只覆盖完整公共单位。`request_finished_all_groups` 清理本地请求并返回 `(False,None)`，不产生私有交接票据。SGLang 另有显式一次性交接实现 |
| 普通 DS 存取 | 基线不会凭 DS 对象键自动推断本次请求的 KV | 已能 `put / commit / acquire_read(s)` 读写完整页，也能按区间读。缺少的是把一次完整推理请求按组封存、告知 D、再安装为 D 本地状态的 vLLM 协议 |

原生约束见 `docs/design/hisparse.md:61–74,146–148,253–263`。QSA 的 P/D 不在该基线支持范围内。自动配置可组合连接器并不代表所有缓存组都能跨机搬移。`vllm/v1/hisparse/layout.py:227–265,290–301,317–336` 使主机主 KV 和 indexer 组可参与交付，设备副本、热槽由本机重建。原生注册与创建见 `vllm/distributed/kv_transfer/kv_connector/factory.py:234–236`、`vllm/v1/core/sched/scheduler.py:199,426`。

### 原生导入何时算成功

下面以 NIXL pull 的主要控制依赖为例。传输参数通过请求路由传给 D，图中省略路由服务和协议握手。只描述原生支持的组合，DS 外部页源当前不能直接套用。

```mermaid
sequenceDiagram
    participant P as P 端 connector
    participant D as D 端调度
    participant W as D 端传输 Worker
    participant H as D 端 HiSparseCoordinator
    P->>P: request_finished → delay_free
    P-->>D: kv_transfer_params · remote_block_ids 等
    D->>D: get_num_new_matched_tokens → 未交付长度
    D->>H: record_pending_host_import(local + external)
    D->>W: update_state_after_alloc → build_connector_meta
    W->>W: start_load_kv → 主 KV 和 indexer 导入
    W-->>D: finished_recving / failed_recving
    D->>H: update_connector_output → finish_host_import
    alt 成功且请求仍存活
        H->>H: _revive_pending_gpu_copies → _plan_page_transfers
        H-->>W: page_transfers · is_restore=True
    else 失败
        H->>H: failed → 不标为已同步
    end
```

- P 端 NIXL 控制参数包括 `remote_request_id`、`remote_engine_id`、`remote_block_ids`、`remote_num_tokens`、端点、租约到期和注册代次。D 的传输层把远端块与新分配的本机块配对。Mooncake 的实现还可通过路由提供 `transfer_id` 等信息，不能假定它与 NIXL 的返回格式一致。
- D 端 `allocate_external_computed_blocks` 在有外部 token 时调用 `record_pending_host_import(rid, local+external)`。仅增加已算 token 计数不能使未完成的目标块可读。`MultiConnector` 的默认策略选择首个正命中者，其他连接器接收的外部长度可为零。不能让两个连接器独立报出重叠的外部长度再求和。
- `finish_host_import` 读取已登记长度，失败时不会将页标为可读。成功时登记完整的 host-synced 页，仍存活的请求才恢复尾页，并按水位提升较早的页。已取消请求的成功导入可参与前缀发布，不再恢复到运行中的 GPU 请求。

源码入口以 `vllm/distributed/kv_transfer/kv_connector/v1/` 为根，见 `hisparse/connector.py:276–288,341–423`、`multi_connector.py:777–793,915–996`、`nixl/pull_scheduler.py:37–67,124–185,228–291`、`mooncake/mooncake_connector.py:1976–2041,2139–2178`。分配与结果见 `vllm/v1/core/single_type_kv_cache_manager.py:3216–3239`、`vllm/v1/hisparse/coordinator.py:701–737`。本分支限制见 `vllm/v1/hisparse/source_config.py:32–78,92–144`、`graph_policy.py:19–88`、`runtime.py:267–335`、`binding.py:195–225`。

## 214 行实验能证明什么

P 的公开单位为 `[0,64)、[64,128)、[128,192)`，私有尾部为 `[192,214)`。D 只执行联合公共前缀导入时，可观察到下表。该用例在同进程中构造两个独立的 Worker 对象，存储由字典模拟。

| 逻辑范围 | P 的源块 | D 的源块 | D 的 indexer 块 | D 何时可用 |
|---|---:|---:|---:|---|
| `[0,64)` | 2 | 11 | 41 | `retain(K0)`、导入 index、`bind_public(11,...)` 后 |
| `[64,128)` | 4 | 4 | 42 | 同上，编号相同仅是巧合 |
| `[128,192)` | 6 | 17 | 43 | 对应 `K2` 角色已安装 |
| `[192,214)` | 8 | 计划为 9 | 未由公共路径交付 | P 的私有对象仍存在，D 查 `pages[9]` 失败。模拟本机重算后才有自己的 22 行主 KV |

即使 P 的 `_PrivateStore` 已经将数据提交到 DS，D 仍然缺少私有对象身份、读取权限、逻辑顺序、有效位和对应 indexer。`private_request(request_secret)` 只能重新打开一个已知作用域。vLLM 还可能为每一层的每个私有块版本建立不同作用域。复制一个 secret 无法恢复整请求，更不能把它作为普通用户参数传递。

结论适用于[准入与 128 步实验](request-128.md)所列的源码和配置。它验证了公开前缀和私有对象之间的边界。不能将其报告为真实 P/D 成功，也不能据此否定原生 NIXL 或 Mooncake 的物理池导入。

## 将完整交付和按需读分开实现

**本节至章末是方案建议，尚未接入 vLLM。** 两项职责应共享请求布局和所有权规则，但可以各自实现和验收。DataSystem 不需要接收或序列化 `HiSparseCoordinator`。该类引用本地调度器、请求状态与分配器，无法跨进程复用。

| 能力 | 输入 → 操作 → 输出 | 生命周期与完成条件 |
|---|---|---|
| 普通 KV 交付 | 一次交接身份、可传输组、源块与有效长度 → 分组写入不可变对象 → D 批量取得完整内容写入新分配的本地实体块 | 适用于非稀疏模型或兼容基线。所有要求的字节到达再通知完成。需要本地容量 |
| HiSparse 请求交付 | 同一交接身份和完整逻辑范围 → P 发布有序引用与私有尾部 → D 持有主 KV 来源，导入必要 indexer、尾页与强制驻留部分 | 完成条件是每一层都能合法取得所需行。主 KV 历史可以仅持有引用，避免整份落地 |
| HiSparse 持续读取 | 已装配的本机页表和可用 indexer → 设备判定、`SourceLayer.gather`、`PageTransfer`、DS 读租约 → GPU 热槽 | 每组每步按需执行，复用本机映射。无需每步查询交接记录。当前已有这条主体路径 |

普通整请求物化可以作为正确性对照，不是启用稀疏换入的前置依赖。两种交付策略最终都要向同一个 scheduler 报告可用范围，不能在同一请求上重复接管。

### 建议的 HiSparse 请求接口与本地查表

`hisparse_set / hisparse_get` 是建议放在适配层的语义接口，并非当前 DS 的方法名。它们可以由现有的 DS 对象和清单组成，不必让 DS 的 Master 理解 vLLM 的调度结构。固定一次交付时，请求路由可通过 `kv_transfer_params` 将 `ticket` 交给 D。票据已经唯一指向一个交接记录时，不必再设一张全局可写的 `request_id → ticket` 表。只有 D 必须独立按请求 ID 查最新进度时才需要可变入口。

| 拟议接口 | 输入 | 处理 | 结果与边界 |
|---|---|---|---|
| `hisparse_set` | 一次性交接身份、兼容摘要、已计算区间、公共清单键、各组私有页引用 | 等待 GPU 写和异步封页，确认所有必要角色已持有和可读，按序封存索引，最后发布根 | 返回可交付的票据。元数据发布本身不传整份 KV，尚在 `PrivateTail` 的行必须先写成可移交的对象 |
| `hisparse_get` | 票据、领取者、目标模型与分片 | 领取后验证代次和布局，批量解析并持有公共依赖，检查私有授权和有效区间 | 返回只读页描述及其持有者。按需加载主 KV。此时调度端还不能宣布请求已可运行 |
| D 的本地安装 | 本 rank 的页描述、D 分配的块号与设备槽 | 逐组安装源页，导入必需的 indexer KV，恢复末页和强制驻留块。必要时重算未交接部分 | 所需组均成功后一次性提交给调度器。任一组失败先排空再回滚，禁止半张页表生效 |

当前 vLLM 的 `PrefixWorker._load_request` 在 `external_prefix.py:437–473` 先导入索引，再走 `bind_public`。`external_source.py:272–278` 将公共页设为全有效，不能拿来安装只有 22 行的私有页。`coordinator.py:704–785` 还会处理导入完成与设备恢复。需要新增受限私有绑定，保存有效位与 claim 的持有者。现有 `_SnapshotReader` 支持自己的 `acquire_sparse_reads`，普通跨作用域批读拒绝此类 reader。首版按授权域拆批，不能绕过白名单合并。

**用第 213 行检查后续访问。** 下例使用每页 64 行、每行 584 B 的单平面测试布局。`p` 是已转换到当前组的逻辑行号。不同压缩组需先换算，带 scale 的分段布局应按布局表计算区间。表中只列一次未命中的地址转换。

```text
p = 213
q, i = divmod(p, 64)                 # (3, 21)
a = D.request_blocks[group][q]       # D 新分配的源块号，示意索引
src = a * 64 + i                     # 传给 SourceLayer.gather 的源行
page = layer.pages[a]                # 本地查表
require page.valid & (1 << i)        # 第 214 行对应位 22，尚不可读
ref = page.ref
ranges = [(i * 584, 584)]            # 对象内 [12264, 12848)
leases, _ = reader.acquire_sparse_reads([(ref, ranges)])
```

`request_blocks` 代表本机请求块表，`reader` 由页的授权域决定。上例简写了 GPU 驻留判定、`PageTransfer` 的布局和批量计划。真实 `SourceLayer.gather` 从 `src` 反解 `a,i` 并按页归组。D 在尾页追加新行时先建立自己的可写版本，保留旧页有效行。源快照仍停留在 214 行，其他读取者看不到未发布的追加内容。

| 每步可能发生的动作 | 是否查询请求根 | 控制通信 |
|---|---|---|
| HBM 或本机合法缓存命中 | 否 | 无本次补行 RPC |
| Client 直读，已持有有效物理授权 | 否 | 这一批可直接提交 READ。首次接触、换代和授权失效需要重新绑定 |
| A Worker 代理读 | 否 | 每个实际下发批仍有 Client 到 A 的 Get。A 命中授权可免去重复定位和绑定 |
| 写新对象、交接、检查点或回收 | 普通本地追加无需查根，变更全局归属需验证权威状态 | 仍可能有提交、引用管理、释放及协调 RPC |

**本地元数据也要做容量预算。** 假设每层 131,072 行、60 层、每页 64 行、每页仅一个主 KV 引用，则有 122,880 个条目。即使每项压到 64 B，单请求也要 7.5 MiB。此为估算，不是 `ObjectRef` 实测大小。实际还包括 key、digest、可选 `chunk_digests`、indexer 和解释器开销。公共区可共享只读索引分片，D 只展开本 rank 负责的部分。先按批解析逻辑引用，再按实际缺失建立物理授权，避免为冷页长时间占用固定内存。

### 建议交接记录与本地安装规则

下列字段为拟议的传输格式，未加入现有 SDK。设计只传可跨机器解释的标识及分片引用。

| 拟议字段 | P 如何生成 | D 如何消费和验证 |
|---|---|---|
| `transfer_id, generation, expires_at` | 服务端分配一次性交接身份和代次，绑定认证主体、目标与过期时间 | 通过 `kv_transfer_params` 传递不透明票据。校验范围与重试身份，拒绝过期或旧代重复领取 |
| `model_layout_id, prompt_digest, group_specs` | 固定模型修订、适配器、salt、dtype、布局、压缩、TP 分片、角色映射和块行数 | D 对本地配置与输入重算，不兼容时禁止绑定。初版只接受同构单 rank |
| `kv_length, computed_tokens, public_units` | 记录真正已写入 KV 的范围和调度进度。公共部分按次序列出 key 及边界 | D 重新计算公共键、验证前缀连续性并逐项持有。明确已采样但尚未产生 KV 的 token 由请求协议传递，不能用输出 token 数猜 KV 长度 |
| `private_units[(group,layer,q,part)]` | 将未公开的主 KV 与 indexer 归集到可交接的不可变对象，描述 `ref, valid_rows/bitmap, logical_start, layout_id`。操作中不能只封存最后半页，未发布的整页也须覆盖 | D 检查全层覆盖、位置无重叠、对象大小、有效位和版本。对 D 自己的本机组分配编号，按 `q` 建立 `pages[a]`。禁止把 `block_id`、设备句柄或远端虚拟地址当成索引 |
| `claimant, state, receipt` | 对同一代控制领取与取消竞争。授予的读取能力与具体授权域绑定 | D 完成安装且具备独立生命周期后提交确认。超时须确认对端状态，不能靠超时单方面释放在用对象 |

清单大时按固定逻辑页段或组拆成不可变索引分片，根记录仅存长度、版本、兼容摘要、分片键和覆盖范围。避免每行一个对象，避免每个 decode step 修改全局目录。普通一次 P/D 交接不承诺采样器、RNG、调度上下文的任意时刻恢复。

### 私有数据的所有权是实现难点

当前 SGLang 的 `DataSystemPDHandoff.publish → private_request.seal_handoff(ticket,shards,metadata)` 写出 `{source,shards,metadata:{length,public}}`。`accept → claim_handoff(ticket,nonce)` 检查公共键和私有角色，再将私有 KV 经 `acquire_read → bytes → owner.put` 写进 D 的作用域，恢复 index，确认后才把状态安装到 `requests[slot]`。P 可在终态执行 `finish_handoff`。仅限已配置的单 rank 等条件。它是有用的参照，不可直接套用到 vLLM 的多作用域模型。

以下是希望 P 尽早回收时的复制方案。若保留源端，D 可按前文的延后 ACK 方案持有快照，按需读取私有页，直至不再有依赖。两种方案都需处理 P 的多作用域归集。

1. **冻结可交付的源。** P 排空必须交付的行和异步封页，引用完整公共单位。将未公开的主 KV 和 indexer 转入一次交接专用的私有作用域，写入布局和有效区间。这样才能复用现有单作用域 `seal_handoff`。公共页无需复制。按页组分批归集以限制峰值内存。若存在大量未公开整页，该方法有额外读写成本。
2. **D 在临时表中完成安装。** 先领取，重新持有公共依赖，将必要的私有内容按页转成 D 自有对象，加载索引与恢复所需尾页。若 D 能独立读取和回收，才允许发 ACK，随后一次性把完整映射交给调度器。任一角色失败先排空再回滚。确认响应丢失时按同一票据和 claimant 查询终态，禁止重复安装。
3. **减少复制需要 DS 新能力。** 按交接代次一次持有多私有作用域对象，支持带版本条件的授权转移或可撤销的独立长期读引用。D 持有稳定来源后才能让 P 放弃所有权。若只把 P 的旧 `ObjectRef` 绑定给 D，随后按现有 `finish_handoff` 删除来源，会出现读失效。物理 URMA grant 也不能替代这一逻辑所有权。
4. **保持本地块表语义。** D 重建 `req_to_blocks`、index 位置和源层页表，再通过 `finished_recving / failed_recving` 交回既有导入流程。执行端才建立本机物理授权。后续首次改写共享基页执行 CoW。禁用无效目的区域，直到同一步所需数据全部可读。

### 接入点与验收

| 当前代码入口 | 建议增量 | 最小验收 |
|---|---|---|
| P 调度 `request_finished_all_groups` 与执行端实际计算完成通知 | 增加预先登记、延迟释放与发布完成反馈。调度进程没有 Worker 张量，不能在结束回调直接拼出 KV | 回调早于最后一次 GPU 写、请求取消、重复发布、延迟 ACK 均无提前释放 |
| D `get_num_new_matched_tokens / update_state_after_alloc / build_connector_meta` | 存在交接票据时由单一交付者接管可导入长度，区分已在本地、公共和私有段。无票据保持当前联合前缀行为 | 0、63、64、65、214 token，首段缺页、中间缺页、角色缺失、相同 prompt 不同私有数据。按已算边界验证 |
| `start_load_kv / get_transfer_results` 与 `HiSparseSourceProvider` | 增加可选的交接能力及临时绑定接口，保持普通 provider 无交接亦可用。联合模式由一个适配器同时负责 index 与 source | 两独立进程使用不同块号，P 完成清理后 D 继续 128 步逐行正确，含多层与尾页换代。延迟 ACK 版则须持有至最后一次使用 |
| DS 交接存储、`PrefixLookup` 和 `PageTransfer` | 先验证单作用域延迟 ACK 与复制版，分别计量，再评估多作用域转移。交接控制记录与逐批物理 READ 独立计数 | 并发领取、错租户、错代、过期、进程重启、半途断开、读超时与重复释放。不泄露部分状态。复制版确认后可独立读，延迟 ACK 版确认后拒绝读取旧来源 |
| 性能对照 | 同一 token 历史、同一本机预算，对比原生物理池、整份物化、按引用接管 | 分开统计 P 冻结与发布、D 查表与索引恢复、首个可执行时点、每步 onload、写回、回收以及峰值 DRAM。当前 CPU 数据不能给出跨机时延 |

优先通过既有 connector 生命周期交付可移植状态，保留原生协调器管理本机资源。为支持新的组合，需要在配置、目标内存注册和完成归属三处同时建立约束。仅添加工厂注册或放宽 `source_config.py` 校验不足以解决交接。
