## DataSystem 如何从前缀清单定位缺行并管理读租约

请求 D 的第三个完整前缀单位记为 `K2`。执行进程把它的 `source/L/0` 绑定到本机块 17。后续 `p=174` 对应 `g=1134`，查 `pages[17]` 得到 `ref`，页内行号为 46。**准入查清单，补行查对象，传输查授权**。这三次查找的键、存放位置和生命周期各不相同。

**数据单元**　DS 的基础索引是租户隔离的对象键。公共查询取一份 manifest 记录，记录的每个角色指向一个不可变对象。主 KV 的一个对象在这里装一层一个源块。索引对象的大小由索引张量决定。一个传输请求可以从一个对象读取多段，返回的每段不单独分配对象键。Master 管理普通对象的版本及位置，没有解析出第 174 行的模型含义。

### 两个客户端和一个读窗口

`HiSparseStore` 在推理进程内运行。构造参数 `client` 连接本机 A，`owner_client` 连接写入端 B。`_reader` 读取普通记录并持有逻辑引用。只有走原生 READ 的数据批才使用 `_native_reader`。`worker` 模式选 A，`client` 模式选 B。`owner_client` 是 SDK 实例，部署时无需单独启动 owner 进程。

{{src B python/yr/datasystem/hisparse.py 1306-1329}}

`_window` 统计当前占用的字节额度。`_reads` 按计划合并在途读取。可选 `_live_manifests` 默认关闭，启用后只复用仍有持有者的清单。`_cached_read_epoch` 用于拒绝过期的本地快照。

{{src B python/yr/datasystem/hisparse.py 1356-1366}}

{{src B python/yr/datasystem/hisparse.py 327-347}}

`limit / used / peak` 按字节计数。`reserve` 在锁内尝试记账，没有可用空间时先报 `ReadWindowFull`。它与底层物理内存是否连续、何时注册是两个问题。

### DS 中实际存储的键和值

令 `H(s)` 为 UTF-8 字符串的 SHA-256 十六进制。下表以 `S` 表示当前 Store 的 `_scope`，内存模式用 `.m`，持久化用 `.p`。原生 READ 只接受内存模式。Worker 鉴权后另加租户前缀。

{{src B python/yr/datasystem/hisparse.py 1374-1374}}

{{src B python/yr/datasystem/hisparse.py 1436-1437}}

| 对象键 | 存储的值 | 生产者和消费者 |
|---|---|---|
| `S.manifest.H(K2)` | JSON，含 `type=manifest`、`page=K2`、`shards[role]` | 框架提供完整角色集合。后续准入由 `_manifest_refs` 将各角色还原为 `ObjectRef` |
| `S.data3.H(op_id).size.digest` | `size` 字节原始页数据 | standard 或 sample 写入。区间读用 `ref.key` 和字节范围访问 |
| `S.data2.H(op_id).size.binding` | 原始页数据。分块摘要表随引用序列化 | strict 的分块对象。`binding` 覆盖页长、整页摘要、分块大小及按序摘要表 |
| `S.intent.H(op_id)` 与 `S.receipt.H(op_id)` | 普通写为 `{type:"object",ref:…}`，清单发布为相应清单记录 | 操作意图用于重试与清理，回执用于 `query_commit`。私有数据确认模式省去单独的 receipt |
| `S.candidate.H(H(K2)+"/"+attempt_id)` | `{page:page_key}` | `PrefixCandidate` 隔离并发生产者，按尝试记录检查待发布分片 |

`ObjectRef` 是冻结的值对象。`size` 限制读取范围，`digest` 标识整页内容，`op_id` 区分写操作，`durable` 必须匹配作用域。它不含请求 ID、本机块号、Worker 地址或远端内存指针。

{{src B python/yr/datasystem/hisparse.py 66-81}}

`key` 是 SDK 访问载荷的对象名。`chunk_bytes` 是校验单位，`chunk_digests` 拼接各块摘要，`_binding` 是派生的绑定值，防止把一份摘要表套到另一份对象描述上。它们不包含地址。实际能否读部分范围还要看对象格式与本次策略。

{{src B python/yr/datasystem/hisparse.py 82-96}}

{{src B python/yr/datasystem/hisparse.py 97-111}}

`_payload_ref` 从写入视图生成引用。旧格式 `.data.` 缺少分块信息，原生模式在 `_check_ref` 拒绝。私有和公共对象均须按各自命名空间重算键。

{{src B python/yr/datasystem/hisparse.py 1467-1495}}

### 写入确认与公共前缀可见性

| API 和输入 | 内部处理 | 输出、可见范围 |
|---|---|---|
| `begin_write(op_id,size)` | 窗口预留，创建 `WriteLease`。框架将设备行写入 `view` 并等待完成 | 得到本进程可写字节，此时尚无 DS 对象 |
| `commit(write)` | 锁内确认所属 Store 和状态，执行 `_commit_bytes`。standard、sample 进入 `_commit_group`，写载荷后读回确认 | 返回 `ObjectRef`，重复提交同一已完成租约返回原结果。框架随后更新本地页表 |
| `query_commit(op_id) / abort(write)` | 查已确认记录，或在设备排空后归还仍开放的窗口 | `None` 表示暂未见确认。abort 不撤销已抵达 DS 的操作 |
| `PrefixCandidate.publish(shards,required_roles=…)` | 验证角色、回执和对象存在性，对清单键执行 NX 并复读 | 返回实际获选的角色表。可见性单位是这一份清单，私有追加不会改写它 |

{{src B python/yr/datasystem/hisparse.py 813-829}}

`WriteLease.store` 约束提交者，`op_id` 用于重试查证，`size` 与 `view` 界定本次可写空间。`_lock` 保护 `_state` 和 `_receipt`。结束时归还额度并执行可选 `_on_release`。普通窗口的 `bytearray` 不能直接推定为注册过 URMA 或 CUDA 的内存。

{{src B python/yr/datasystem/hisparse.py 1578-1587}}

{{src B python/yr/datasystem/hisparse.py 1626-1647}}

{{src B python/yr/datasystem/hisparse.py 1772-1780}}

{{src B python/yr/datasystem/hisparse.py 1649-1656}}

{{src B python/yr/datasystem/hisparse.py 1839-1857}}

候选分片的操作号含页键摘要、尝试 ID 和角色摘要。两个写者构建各自的对象集合，共同竞争同一个清单键。

{{src B python/yr/datasystem/hisparse.py 1162-1166}}

清单落库时，`dependencies` 写入分片对象键。候选路径用 `matches` 记录内容是否相同，调用方应使用返回的获选引用。直接调用 `publish_manifest` 时，内容冲突会抛出 `CommitConflict`。

{{src B python/yr/datasystem/hisparse.py 1887-1910}}

{{src B python/yr/datasystem/hisparse.py 1205-1214}}

### 从 K2 取得角色与逻辑引用

`resolve(page_keys)` 接收框架已计算的候选键，去重后按输入顺序返回角色表或 `None`。`_read_records` 每批探测至多 1,000 个不同键，再对存在的键执行 `get`。框架据此选择连续前缀。SDK 没有接收 D 的请求 ID 或原始 token 串来遍历页树。

{{src B python/yr/datasystem/hisparse.py 1946-1968}}

{{src B python/yr/datasystem/hisparse.py 1982-1991}}

{{src B python/yr/datasystem/hisparse.py 1502-1528}}

执行端 `resolve_snapshot` 创建一次准入的只读映射。`snapshot.retain(K2)` 对去重的分片键增加逻辑引用，再复核分片和清单。引用保存在 `LogicalRef._shards[role]`，`_keys` 跟踪须归还的键。复核失败时释放已持有的部分，阻止安装残缺映射。

{{src B python/yr/datasystem/hisparse.py 983-1002}}

{{src B python/yr/datasystem/hisparse.py 1056-1074}}

{{src B python/yr/datasystem/hisparse.py 2017-2038}}

{{src B python/yr/datasystem/hisparse.py 2040-2055}}

{{src B python/yr/datasystem/hisparse.py 850-868}}

`_entries[page_key]` 只在同一认证会话和命名空间中复用活跃清单。`shards / size / users` 分别是角色映射、占用和正在使用的持有者数。`_limit / _used` 限制大小，`_pid` 防止跨 fork 复制客户端，`_revision` 表示本地集合的变动。快照 epoch 已失效时直接拒绝，版本变化时可能重新解析。这里没有维护其他节点全部对象的可写目录副本。

{{src B python/yr/datasystem/hisparse.py 943-960}}

`_client` 执行减引用，`_drop_manifest` 可在最后释放时撤销本机清单持有，`_lock` 串行化清理。`LogicalRef[role]` 只是字典取值，不会在这里向 DS 获取地址。

{{src B python/yr/datasystem/hisparse.py 962-974}}

B089 用 `query_object_sizes` 的非零长度判断存在。主线在内存模式改用 `exist`，持久化模式仍查长度。两版解码都从本地已安装的引用开始，不需要为第 46 行重新解析清单。

{{src B python/yr/datasystem/hisparse.py 1497-1500}}

{{src M python/yr/datasystem/hisparse.py 1487-1490}}

### 私有写怎样与公共读共用会话

新建 `private_request()` 时，SDK 生成随机 secret 并构造子命名空间。子 Store 使用它作为 `namespace` 再计算自身 `S`。不同私有 Store 可复用父端的窗口和读池。vLLM 可以为独立写入的块新建私有作用域，不能把它的数量等同于请求数。

{{src B python/yr/datasystem/hisparse.py 2599-2607}}

{{src B python/yr/datasystem/hisparse.py 2631-2644}}

| 私有 Store 本地表 | 写入和读取 | 回收 |
|---|---|---|
| `_ops: set[op_id]` | 写入登记，关闭时枚举已知操作 | 按 intent 找到目标，先删数据和适用的回执，最后删 intent |
| `_active: dict[op_id,int]` | `_enter_op / _leave_op` 在锁内跟踪在用次数 | `discard` 拒绝删除在用对象，`close` 拒绝关闭仍有活动访问的作用域 |
| `_cached_versions: WeakValueDictionary` | `cached_read_version(ref)` 返回 epoch 和操作令牌 | 删除时移除令牌，阻止旧缓存命中新版本 |

{{src B python/yr/datasystem/hisparse.py 2694-2709}}

{{src B python/yr/datasystem/hisparse.py 2816-2820}}

{{src B python/yr/datasystem/hisparse.py 2868-2881}}

### 块 17 的四行怎样变为一个读取计划

线性页有 64 行，每行 584 B，`ref.size=37376`。令本次没有可复用的本机数据，使用 standard、data3、exact。`acquire_sparse_reads` 接收 `(ref,ranges)`，跨作用域版本多传一个 `scope`。同一读池可合并相等的计划。目标行号只用于本地回填。

| 页内行 | 原对象区间 `(offset,length)` | 紧凑 `view` 中的起点 | 目标行 |
|---|---|---|---|
| 43 | `(25112,584)` | 0 | 64 |
| 46 | `(26864,584)` | 584 | 65 |
| 54、55 | `(31536,1168)` | 1168、1752 | 66、67 |

`_SparsePlan.size=2336`。`_read_plan` 选择部分区间或整页。strict 将范围向外对齐到校验块，sample 被选中时读整页。整页计划直接使用 `ObjectRef`。

| 客户端 API | 输入与返回 | 执行点 |
|---|---|---|
| `acquire_read(ref)` | 单个对象 → 一个 `ReadLease` | 读完整对象，或复用同一项正在进行的读取 |
| `acquire_reads(refs)` | 引用序列 → 按原序的独立租约 | 批量整对象读，调用失败归还本批借用 |
| `acquire_sparse_reads(items)` | `(ref,ranges)` 序列 → `(leases,stats)` | 按策略生成整对象或区间计划。`ranges` 中保存原始对象偏移和字节数 |
| `prefetch(ref,executor=…)` | 单对象 → 可等待的异步结果 | 先预留，用提供的执行器取数。消费端仍须归还租约。D 的缺行循环未把它作为前置操作 |

{{src B python/yr/datasystem/hisparse.py 2442-2445}}

{{src B python/yr/datasystem/hisparse.py 2152-2161}}

{{src B python/yr/datasystem/hisparse.py 2534-2536}}

{{src B python/yr/datasystem/hisparse.py 2401-2419}}

{{src B python/yr/datasystem/hisparse.py 114-125}}

{{src B python/yr/datasystem/hisparse.py 2198-2220}}

{{src B python/yr/datasystem/hisparse.py 2222-2228}}

`_ReadPool._pending` 以 `ObjectRef` 或 `_SparsePlan` 为键，`_Fetch` 保存 Future、用户数、底层 buffer 和视图。先锁内预留新计划的字节，再锁外取数。`acquire_batch` 同步等待每项完成，失败时归还这一批的所有借用。最后一人释放后 `_drop` 删除表项，下一步不同的区间仍需另取。

{{src B python/yr/datasystem/hisparse.py 637-652}}

{{src B python/yr/datasystem/hisparse.py 677-704}}

{{src B python/yr/datasystem/hisparse.py 742-757}}

`_read_interval_batch` 展开为三个 `(ref.key,offset,length)`。调用方按 `lease.ranges` 映射到 `ReadLease.view`。DataSystem packed 路径单键最多 256 个区间，每批最多 10,000 个区间、64 MiB。超限计划需要拆分，不能由页数直接推算 RPC 数。

{{src B python/yr/datasystem/hisparse.py 2272-2294}}

{{src B python/yr/datasystem/hisparse.py 2350-2363}}

{{src B python/yr/datasystem/hisparse.py 2070-2081}}

传输返回后，SDK 给每个借用者标记实际覆盖的原始范围。块 17 的第 46 行在紧凑视图的偏移是 584 B，在原始页的偏移是 26,864 B。

{{src B python/yr/datasystem/hisparse.py 2263-2270}}

**校验边界**　整页由 `_verified_buffer` 核对长度和整页摘要。data2 部分读取按原始偏移选取分块摘要。data3 的部分区间检查长度和覆盖，未重算整页摘要。多个区间能取得连续的 `compact_view` 时直接借用，否则可能组装副本。

{{src B python/yr/datasystem/hisparse.py 2057-2068}}

{{src B python/yr/datasystem/hisparse.py 157-169}}

### 一次输出与长期读授权分别由谁持有

`ReadLease.release()` 要等最后一次设备访问完成。释放输出窗口不会撤销 B 的授权。SDK 只有根 Store 能排空共享会话。

{{src B python/yr/datasystem/hisparse.py 350-377}}

{{src B python/yr/datasystem/hisparse.py 1406-1411}}

| 位置和索引 | 记录内容与作用 | 后续真实缺行 |
|---|---|---|
| 推理进程，`worker` 模式的 `proxyKeys` 集合 | 记录已见的 `k=ref.key`，用于计算会话预算 | 每个实际读取批仍向 A 发 `Get(READ)` |
| A，`nativeProxies_.sessions[principal+session]` | `bindings[K]` 保存 grant，`K` 是租户隔离后的对象键。`peers[B地址]` 保存对端会话 ID | 冷键查 Master 后按 B 分组绑定，已授权键直接由 A 读取到共享窗口 |
| 推理进程，`client` 模式 `nativeReader_.bindings[k]` | 可信客户端直接向指定 B 申请授权 | 已绑定且连接有效时，SDK 发起 READ 到本进程注册窗口，不再为该批发送控制 Get |
| B，`nativeExports_.sessions_[principal+session][K]` | `Pinned` 同时保留源分配及授权。grant 带版本、大小、实例和注册段信息 | `RELEASE` 移除固定。目录删除不会自动撤销在用授权 |

{{src B src/datasystem/common/object_cache/native_read.h 48-70}}

{{src B src/datasystem/protos/object_posix.proto 176-181}}

{{src B src/datasystem/worker/object_cache/native_read_exports.h 30-33}}

{{src B src/datasystem/worker/object_cache/native_read_exports.h 120-130}}

同一对象下次改读别的行，`bindings` 仍可命中。`Execute` 每次按新区间重建 `spans`，检查界限与目的总长度。传输完成未知时保留目的窗口，禁止把未确认的数据交给 attention。

{{src B src/datasystem/common/object_cache/native_read.h 142-162}}

{{src B src/datasystem/common/object_cache/native_read.h 163-180}}
