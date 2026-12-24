# 请求级租约、私有 Extent 与精准 READ

**一个请求领取一次根引用。一个 Extent 保活一次物理来源。一次 READ 只请求真实缺行所需的区间。** 三种粒度分别约束可见性、内存复用和传输。`extent_pages=1` 保持旧的对象布局，仍使用新的请求租约和回收协议。大于 1 时按下述规则合并写入。生产路径只包含推理进程内的连接器、适配库、DS Client 和 DataSystem 集群。

本轮新增[首次创建确认与私有封页](pd-write.md)。正常新建保留父摘要和请求根校验，省去载荷读回。只有单独启用的 D 私有终态页可省首次摘要。

## 1　需求和架构边界

同一个 D 同时解码多个请求，长上下文历史已经在 B 的内存池，A 的 DRAM 和显存都不足以复制全部 KV。容量成本既包括 KV 也包括键、对象头、页表、活跃注册和异常隔离中的内存。目标是把历史数据留在 B，让 A 按真实 miss 取回所需字节，降低进入 decode 前的授权成本和结束后的撤销成本。

| 4+1 视图 | 生产职责 | 不变量 |
|---|---|---|
| 逻辑 | 请求根 → 分片 → 不可变父对象。框架的 page、DS 对象和 URMA 注册段可分别设置粒度 | 同一父对象只容纳同一私有作用域、同一布局、同一生命周期的页 |
| 进程 | P 生成历史。D 领取、安装、提交读取。A Worker 可代理，B Worker 保留原池分配。Master 管理目录与引用 | 进程间只传票据与模型描述。D 自己建立物理授权 |
| 开发 | 框架识别完整页和拥有者。`hisparse_onload` 组装行映射。SDK 管理索引、资格、窗口。原生层管理授权和 DMA | Lab 负责测试。模型不依赖 URMA 类型，DS 不解释张量语义 |
| 部署 | GPU 在 A。A/B 双 Worker。Client 直连 B 或由 A 代理 B，使用匹配的协议和构建 | 只允许隔离信任域使用直读。无 GPU HBM 直写，本版为 DRAM 中转 |
| 用例 | 复用公开前缀、批量写入私有后缀、128 轮 decode、别名释放、异常重试 | 原有页不重打包。未封满尾页、共享冲突、单页余数走独立对象或私有尾页 |

```mermaid
flowchart LR
  P["Prefill Worker"] -->|"mirror / write_extent"| W["DS Client P"]
  W -->|"SetImmutable / publish_request"| B["Worker B · SHM"]
  B -->|"CreateMeta / nested keys"| M["Master"]
  P -->|"ticket, generation"| D["Decode Worker"]
  D -->|"claim_request / adopt"| C["DS Client D"]
  C -->|"BIND / URMA READ"| B
  C -->|"PREPARE / READ"| A["Worker A"]
  A -->|"BIND / URMA READ"| B
  A -->|"SHM offset"| C
  C -->|"ReadLease.view"| G["gather_rows"]
  G -->|"dst_addr / attn_idx"| H["GPU · HBM"]
```

整段注册解决 NIC 如何找到这段内存。B 在同一段内仍可以对多个对象独立分配、迁移、释放和复用地址。请求只持有目录引用时，不能凭上一次看到的地址读取。`packed::Source` 的 guard 和分配引用在 B 保住特定版本，`NativeReadGrantPb` 返回定位信息。一个物理段可能容纳不同请求，不能把整段生命周期等同于一个请求的生命周期。PageSlice 检查是受信 SDK 的访问边界，未提供针对恶意直读客户端的子页硬件隔离。

## 2　数据模型和接口

```mermaid
classDiagram
  class RequestClaim {
    ticket
    metadata
    shards
    adopt()
    ack()
  }
  class SliceTable {
    axes
    singles
    physical
    parent_for(role)
  }
  class PageSlice {
    parent
    offset
    size
    digest_optional_HSP3
  }
  class ObjectRef {
    key
    size
    digest
    op_id
    chunk_bytes
    chunk_digests
  }
  class Adoption {
    holds
    grant_set
    prepare_native_reads(roles)
    close()
  }
  class Session {
    bindings
    proxyKeys
    grants
    CanClear(group)
  }
  RequestClaim --> SliceTable : shards
  RequestClaim --> Adoption : adopt
  SliceTable --> PageSlice : lookup
  PageSlice --> ObjectRef : parent
  Adoption --> Session : prepare_native_reads
  Session --> ObjectRef : key
```

图中私有 Python 类省略开头的下划线。`_Adoption` 是请求的逻辑租约，已有 `_holds` 保存一个根 GRef。`_grant_set` 是当前 D 本地的物理集合 ID。一个 SDK 原生会话可容纳多个集合，多个请求能共享同一公共对象的显式授权。D 进程不持有从 P 复制来的 lease、虚拟地址、密钥或 GPU 槽。

| 所在位置 | 键与值 | 查找与更新 |
|---|---|---|
| B 的 DS 对象和 Master 元数据 | `pd-root(ticket) → {digest, parts, sources}`，`pd-index(ticket,i) → bytes` | P 校验所有对象后以 NX 写入。分片依赖父对象，根依赖分片。分片上限 1 MiB，每条依赖列表最多 10,000 键 |
| DS 控制记录 | `pd-gate → claimant/session`，`pd-live → gate` 并依赖 root，`pd-end → acked/aborted`，另有 reservation、retired、released、collector、collected | 固定写入端，按原票据和代次确认决定。live 防止客户端掉线、根 GRef 自动撤销时过早级联删除 |
| P 的私有 SDK | `_extents[parent] → (page_bytes,digests,live_mask)` | HSP4 的 digests 为 None，HSP3 按槽保留摘要。位图保护兄弟切片，最后一页才能 discard 父对象。写租约与登记期间持有操作引用 |
| D 的 SDK | `_SliceTable._axes[(prefix,suffix)] → (starts,runs)`，`_singles[name] → ref` | 二分定位序号所在区间，按需返回 PageSlice。`_SlicePermissions.parents` 验证父引用、起始及结束偏移、步长和对齐。单独导入一页不会给 SDK 用户整段读取权 |
| D 的框架 | vLLM `SourceLayer.pages[block] → Page`，SGLang `state.pages` 的层页映射 | 本机安装之后命中普通字典。页引用可为 ObjectRef、PageSlice 或本机尾页。失效、层号、有效行和目标槽由框架控制 |
| Client / A / B | `bindings[key]`、`proxyKeys`、`sessions_[principal + session][key]` | 哈希查找。原生授权按物理 key 唯一，`GrantSets` 共享稳定的键节点和引用计数。B 记录实例、版本、地址与 pin |

### HSP4 索引和升级顺序

一次请求可以同时引用公共对象、私有尾页和多个私有 Extent。SDK 只为实际存在的切片写目录。P、D 和离线回收端共享编码规则，Worker 继续管理不可变对象和嵌套引用。

| P 的 `request_index_format` | 条件 | 实际写入 | D 的行为 |
|---|---|---|---|
| `compact`，默认 | 至少一个切片 | HSP4 | 按角色区间还原 `PageSlice(parent,offset,size)`，`digest=None` |
| `hsp3` | 至少一个切片 | HSP3 | 区间后保留每页 32 B 摘要，可与上一版 Extent SDK 互通 |
| `compact` 或 `hsp3` | 没有切片 | HSP2 | 普通 ObjectRef。只配置 `extent_pages` 不保证发生合并 |
| `json` | 仅 `extent_pages=1` | format 1 | 保留单页兼容性 |

先升级 D、清理进程和适配层，再把 P 切到默认编码。旧 D 不能解析 HSP4。滚动升级期间让新 P 明确写 `hsp3`，旧 P 保持原配置。已有请求的根摘要绑定全部索引字节，不能用同一 ticket 换格式重试。回退时先让新请求写 HSP3，保留能读 HSP4 的进程至旧票据排空。升级 NR 到当前版另涉及原生会话协议，必须一起替换两端 Worker 和 Client。

```text
header       >4sII    magic, len(parent_index), len(directory)
parent_index HSP2     metadata, source_scopes[], physical_refs[]
directory    repeat   >IIIII  parent_no, role_bytes, offset, stride, count
                     UTF-8   first_role
                     HSP3    count * 32 bytes
                     HSP4    next run or end
```

例如 `source/L/17` 所在区间的起始角色是 `source/L/16`，首偏移 0，步长 37,440 B，页数 16。`_find` 按角色轴二分，计算 `i=17-16`，`offset=0+i*37440`。`__contains__` 和 `parent_for` 只查区间。`__getitem__` 按需构造切片，HSP4 跳过页摘要解码。逻辑角色不得重复，允许多个角色引用同一切片。`PageSlice.key` 仅用于本机，DS 始终接收 `parent.key`。

```mermaid
flowchart TD
  R["claim.shards[role]"] -->|"_find · ordinal - first"| S["parent, offset, stride"]
  S -->|"_check_ref · parent + bounds + stride"| A{"allowed?"}
  A -->|"false"| F["ValueError"]
  A -->|"true"| I["_requested_intervals"]
  I -->|"offset + row_range"| P["_slice_reads · group by scope and parent"]
  P -->|"_acquire_sparse_reads"| L["ReadLease.view"]
```

`_SlicePermissions` 对同一父对象可保留多段不连续授权。每段要求 `size == stride`、`offset >= start`、`offset + size <= start + count*stride` 且相对偏移整除步长。禁止从一个区间跨越空洞，禁止将切片升级成整父读取权。HSP3 额外比对已登记摘要。P 还检查 `live_mask`。HSP4 中，另一个已授权的合法偏移代表另一页。调用者必须根据已校验的角色表取引用，范围检查本身无法识别调用者想要哪个角色。框架仍校验层、布局、序号、有效行和目标槽。

### 准入时如何复用 D 已有的数据

```mermaid
flowchart TD
  A["HandoffPlan.local_tokens"] -->|"q * rows >= local_tokens"| B["install imported ref"]
  A -->|"q * rows < local_tokens"| C["check valid, size and layout"]
  C -->|"source"| D{"same immutable bytes?"}
  D -->|"same ref or equal parent digest, size and offset"| E["reuse local source"]
  D -->|"unknown"| F["matches_sources · _content_digests"]
  C -->|"indexer"| G["_index_batches · pack local bytes"]
  G -->|"claim.shards[role]"| F
  F -->|"stored digest or scoped acquire_reads"| H{"equal?"}
  H -->|"no or read failed"| J["abort and drain"]
  H -->|"yes"| E
  B -->|"gather_scoped for missing indexers"| K["prepare_native_reads"]
  E -->|"all roles verified"| K
  K -->|"ack"| L["publish SourceLayer.pages"]
```

- vLLM 的 `_prepare` 先核对布局、长度、有效行。相同引用可以直接复用。两个切片父对象内容摘要、父长度、切片偏移和大小全部相同也可直接复用。只有父摘要相同而偏移不同，仍需比较实际页内容。`None == None` 不构成匹配依据。
- 无法判定的**重叠页**使用已有页摘要，或在受限作用域内按父对象和读窗口分批 `acquire_reads`，仅为这次比较临时计算内容摘要，释放读租约后再继续。source 每组最多 256 页。Indexer 单独按布局打包 D 的已有字节后与 P 比较。公共前缀的 `_matches_local` 也复用源页比较逻辑。窗口不足以完成要求的整对象校验时安全失败。无重叠的主 KV 无需为比对而取回，未命中的 Indexer 仍需恢复。
- 对比成本可能随重叠比例上升。若频繁交接两份独立生成且切分不同的长前缀，HSP3 的预存摘要可能更省时间。必须拆开统计 P 端节省和 D 端增加的 CPU、读取字节、首次 BIND 与等待。无需把准入时的比较放到每一步 READ。
- SGLang 的 adopt 按角色校验页宽，直接向尚未发布的请求状态安装 KV 引用，恢复 Indexer、预绑定后 ACK。公共前缀内容校验继续执行。失败时状态不会交给 attention。
- `HostPageCache` 使用作用域、父对象身份、偏移、大小和读版本。仅支持完整对象的外置双注册填充遇切片时绕回受限读，记录 `slice_fill_bypasses`。原生直读和代理 READ 的预注册与读租约不变。

### 校验、性能计数和边界

| 阶段 | 保留的检查 | 观察项 |
|---|---|---|
| `_seal_extent` | HSP4 省掉逐页扫描。`_payload_ref` 保留父摘要。已确认首次创建跳过完整复核；其余由 Worker 校验或由 SDK 读回 | `extent_page_hashes / extent_page_hash_bytes / extent_page_hash_ns` 分别为次数、扫描的 KV 字节与耗时。父对象另看 `write_checksum_ns / write_confirm_ns` |
| `publish_request / claim_request` | 不可变回执、索引根摘要、角色唯一、区间和授权。分片每批最多读取 32 个 | `pd_hsp3_indexes / pd_hsp4_indexes` 统计编码次数，`pd_index_page_digest_bytes` 是目录内摘要占用，`pd_index_bytes / pd_index_parts` 是总字节和分片数。按调用前后差值看，重试会再次计入编码 |
| `standard` 局部 READ | 区间、长度、授权版本和完成。等长错误内容可能无法检出。读满父对象时校验其摘要 | `exact_bytes / verified_bytes`、WR、完成数、授权和 RPC |
| `strict / sample` | 依旧按块验证或抽中后校验整个父对象 | 单列扩大后的读取字节和窗口需求 |

P 仍要为每个逻辑角色组装 entries，D 的框架仍有逐页映射。HSP4 消除了随页数增长的**摘要列**，目录空间按连续区间和物理对象增长。碎片化角色、跨层与跨分片会增加区间数。物理授权数、原生会话表和 B 的保活字节不会因为更换索引编码而减少。


## 3　首次写入与交接

```mermaid
sequenceDiagram
  participant P as P Worker
  participant B as B Worker
  participant D as D Worker
  participant A as A Worker
  P->>P: begin_write(E*S) / write_blocks / wait
  P->>B: commit_extent / SetImmutable(parent)
  P->>B: publish_request / fence / index / root
  D->>B: claim_request / Get / gate NX
  D->>B: adopt / live NX / increase_refs(root)
  D->>D: restore indexers / select source roles
  alt Client
    D->>B: prepare_native_reads / BIND
  else Worker
    D->>A: prepare_native_reads / PREPARE
    A->>B: BIND
  end
  D->>B: ack / pd-end NX
  P->>B: finish_request / pd-retired
  loop steps 1..128
    D->>D: topk / residency / slice lookup
    opt real miss
      D->>D: acquire_scoped_sparse_reads / gather_rows
    end
    D->>D: attention / mirror / append_tail
  end
  D->>B: close / release / pd-released
  D->>B: collect / unlink dependencies
```

| API 与调用者 | 输入 | 处理 | 输出与边界 |
|---|---|---|---|
| `SourceLayer.mirror → _extent_groups` | 源张量、镜像 runs、请求到目标块的关系 | 按请求区分新写满的块。重叠归属、已存在块、部分行退出合并 | 一组完整页。写入原布局，页序由逻辑角色恢复 |
| `PageTransfer.write_extent` | `op_id, src_tensor, src_layout, dst_layout, page_pairs, page_bytes, stream` | 检查每页目标行完备且无冲突。把第 t 页目标行 i 变成 `t*page_rows+i`，一次 `write_blocks` 直写预留窗口，`wait` 后提交 | `tuple[PageSlice]`。未确认排空时隔离窗口。同步等待和提交仍有开销 |
| `_PrivateStore.commit_extent` | WriteLease、页步长 | 默认只为父对象计算内容摘要，复用提交、回执与丢答查询，再登记位图 | 不可变父引用与切片。原始字节已在窗口时无需额外拼接 |
| `PrivateRequest.put_extent` | `op_id, pages` | 把已在主机上的等长页拷入连续写窗口，调用同一封存逻辑 | 用于已打包的索引器和容量测试。此路径有主机拷贝 |
| `publish_request` | `role → (store, ref)` 与 prompt、布局、代次 | `_SliceTable.pack → _RequestIndex.encode`。锁定来源，复核切片，确认父对象，冻结源，先分片后根 | 只发布索引与依赖。已独占且已封存的历史移交时免复制 |
| `claim_request → adopt` | ticket、claimant、expected_metadata | 校验根和分片，重建目录，竞争 gate，创建 live，持有一个根引用，批量校验物理对象存在性 | D 获受限 reader。单 GRef 仍有一次 O(父对象数) 准入校验 |
| `prepare_native_reads(roles)` | 需要访问的主 KV 角色 | 按物理键去重，每次最多 10,000，按完整父对象字节计预算。`all` 装不下拒绝 ACK，`prefetch` 允许按需补，`lazy` 不预绑 | 返回准备的物理键数。调用者必须完整列出需要预绑的角色 |
| `ack → install` | 已完成校验的本机页表和索引器 | 确认 ACK 后使映射可用，丢答只重试原决定 | D 本地页表，P 可退役。后续追加不会修改 P 的根 |

vLLM 使用 `hisparse_pd=true` 和 `hisparse_source_store.extent_pages`。测试长私有历史时关闭两端 prefix caching。`_ExtentOwner` 统计存活页，`Page.users` 统计块别名。交接时检查整组独占性，不符合的页通过隔离副本移交。索引器按原物理平面打包并清零无效行。SGLang 需要 `pd_handoff_mode=adopt`，先复用已验证公共前缀，再按层将缺失后缀和索引页存入私有域。启用该选项时缺失后缀不自动成为新公共前缀。要比较原公共写入策略请用 `extent_pages=1`。两框架均需保证一组写入不超过 `min(window_bytes,64 MiB)`，SDK 允许 1 至 1024 页。

## 4　128 步中的每一层

```mermaid
flowchart TB
  T["top-k p"] -->|"residency map"| H{"HBM hit"}
  H -->|"hit: attn_idx"| K["attention"]
  H -->|"miss: divmod(p,64)"| Q["block, row"]
  Q -->|"Page.ref / state.pages"| S["PageSlice"]
  S -->|"offset + compile_spans"| R["_slice_reads"]
  R -->|"scope, parent, ranges"| X["native_read_intervals"]
  X -->|"client: PullNativeRanges"| C["Client URMA"]
  X -->|"worker: Get READ"| A["A Worker URMA"]
  C -->|"CQ drain"| V["compact_view"]
  A -->|"SHM lease"| V
  V -->|"_ExtentLoan.page"| L["lease.view / ranges"]
  L -->|"gather_rows / wait"| K
  K -->|"mirror"| W["private tail"]
```

以 C4 的完整 64 行页为例。一个 Extent 含 64 页，首逻辑页为 64。命中缺行 `p=65*64+21` 时，页号 65，行号 21，`PageSlice.offset=37440`。父内 value 为 `[49536,50112)`，scale 为 `[74472,74480)`。只读 584 B，不传 64 B 页尾 padding。D 紧凑缓冲内对应 `[0,576)` 与 `[576,584)`。框架示例的 37,376 B 线性页则用 `row*584`。两种布局不能混用。逐层真实计算采用模型定义的压缩组号与 TP 分片。

```text
D: SourceLayer / SGLang _apply_plan
   gather_scoped → PageTransfer._gather_selected → acquire_staged
   → acquire_scoped_sparse_reads → _slice_reads
   → _read_plan(parent, parent_offsets) → _read_intervals
   → _read_interval_batch → _native_batch → KVClient.native_read_intervals
   → ObjectClientImpl::ReadNativeIntervals
   client     PullNativeRanges → bindings.find(key) → URMA READ
   worker     NativeReadRpc(READ) → A Worker Get → proxy session → URMA READ
   cold       BIND → B Worker Get → native_read::Exports::Apply → packed::Source
   return     _compact_read → _ExtentLoan.page → RangeMap → gather_rows → wait
```

1. 框架只输入真实缺行。先检查源页有效行和目标槽。SDK 在任何 I/O 之前校验每个切片及其页内区间，再加上切片偏移。按 `(scope,parent)` 聚合物理区间，重叠或相邻时取并集。重复页的不同覆盖可保留独立计划。跨作用域共用一次底层批次需要相同的 reader 和窗口。不同权限的引用不会相互扩权。
2. `standard/data3` 允许精确字节范围。`strict/data2` 按实际校验块对齐，不整除页步长时不声明页内 exact 能力。`sample` 若抽中父对象，会扩大校验范围。`_PACKED_PER_KEY=256`，单批字节上限 64 MiB，超限走分拆、拼接和独立计数。单次 SDK 调用、一次 GET、一个 WR 和一个 CQE 不是同一计数单位。
3. Client 已有授权、路由与注册有效时，原生层在本进程提交 READ，读批无需本地 RPC。Worker 模式每个实际读批仍有 A 端 RPC。首次未绑定、授权窗口轮换、连接刷新、另需恢复的索引器、写入、ACK 与清理都要单独记账。窗口内的原生 SGE、WR 链、分组等待和 CQ 排空机制沿用现有实现，不保证所有区间合成一个 WR。
4. `_ExtentLoan` 保留紧凑视图、每个区间的结束位置和累积偏移。二分后裁出页内子视图，返回页相对 `ranges`，所有切片释放后才归还整笔窗口。`prefetch` 先预留并登记，再提交执行器。取消不能提前释放在途资源。单次批读失败时释放已取得的租约，禁止 attention 使用未完成结果。
5. 新行仍写 D 的私有页。首次改动继承的尾页先 CoW。连续追加可用本机尾页及有界异步封页。完整页及时提交，`commit_and_bind` 成功可以跟随发布得到直读授权。第 64、128 步的封页是否发生取决于初始有效行和模型粒度。只在完整、对齐的单行回放中固定为这两步。不会为了填满 64 页而延迟可见性。

## 5　回收、竞争与故障边界

```mermaid
stateDiagram-v2
  [*] --> Offered: publish_request
  Offered --> Drained: cancel_request
  Offered --> Claimed: gate NX
  Claimed --> Live: adopt / pd-live
  Live --> Bound: prepare_native_reads
  Bound --> Owned: ack
  Live --> Owned: lazy ack
  Live --> Drained: abort after drain
  Owned --> Retired: finish_request
  Owned --> Released: close
  Released --> Collect: finish_request
  Retired --> Collect: close
  Drained --> Collect: finish_request
  Owned --> Isolated: disconnect
  Isolated --> Collect: fence / recover / release
  Collect --> Done: unlink / pd-collected
  Done --> [*]: purge_requests_offline
```

**正常关闭。** `finish_request` 根据 reservation 和私有源 fence 回收未移交的 op，记录 pd-retired。`_Adoption.close` 要求没有借用，先撤销物理授权、释放根 GRef，再写 pd-released。ACK 的请求只有同时满足这两个条件才进入收集。P 先关闭或 D 先关闭均可。竞争一方以 NX 写入 pd-collector，失败一方放弃重复删除。取消或已排空的 abort 无需等待 D 的 ACK 后释放记录。

```text
pd-live → pd-root → pd-index[i] → private parent / receipt → intent
           ↓
      public manifest → shared KV    (independent retention)
```

上行按删除先后排列。共享 KV 的公共 manifest 单独保活，根不拥有 manifest。跨 Master 解除嵌套引用可能延迟。`_unlink` 只对可重试的非零引用或批量部分失败进行 1、4、16 ms 的有限退避，每次先检查尚存键。超过上限保留恢复记录和失败状态。DS 若已级联回收，按缺失键幂等推进。未完成操作清单在 fence 和 intent 中保留到清理结束。离线 `purge_requests_offline` 只能处理不再路由、永不重用的票据。

**授权集合。** Client 与代理共享 `GrantSets` 的键节点。`CanClear(group)` 要求单组覆盖所有驻留键、无待撤销和未知 DMA。满足时 `CLEAR` 或 `CLEAR_PROXY` 省掉逐键撤销载荷并复用会话。重叠组、仍有 lazy 绑定、部分封页释放使用原增量路径。CLEAR 有 O(父键数) 的本地检查与资源销毁，不能当作恒定耗时。代理还可能对多个 B 发送控制请求。

**失联。** 注册退出后禁止新授权。A 代理必须确认其本地在途操作已排空，才尝试释放 B 的路由。控制重试仍不能确认时保留隔离并要求运维处理。直读时 B 无法仅凭心跳丢失确认远端 DMA 已停止。保留 pin，用同租户、获批、独立的维护客户端执行恢复。

| 顺序 | 操作 | 证明与范围 |
|---|---|---|
| 1 | 数据进程在 BIND 前 `store.native_read_recovery_ticket(ref)` | 在隔离目录保存私密 bytes。会话轮换后需更新。原生会话可能包含多个请求 |
| 2 | 调度器撤销旧路由，外部确认旧进程和设备已隔离、所有 DMA 已终止，等待 DS 断连处理 | 仅超时、杀进程、重试次数耗尽均不足以证明硬件排空 |
| 3 | 维护端 `KVClient.recover_native_reads(ticket,dma_fenced=True)` | 原 B、同租户、已 detached 的直读会话。需可信直读与 `native_read_offline_recovery` 双开关。后者默认关闭。调用者声明外部事实，SDK 无法自行证明 |
| 4 | 核对根 GRef 和所有涉及的逻辑会话，独立维护实例 `request_session(ticket)`、`recover_request_offline(ticket,session=expected,dma_fenced=True)` | 匹配原领取会话，恢复终态并重做收集。中断发布时仅处理明确冻结的私有域，未接管作用域交还原写入者核对 |
| 5 | 清点 B 的 pin、隔离区、SHM、私有键和控制记录 | 空闲不代表已回收。确认静默后才 purge。旧票据和原生恢复凭证均不得进入日志或归档 |

该设计不提供跨租户硬件隔离、故障自动接管、旧客户端混连或应用写入前崩溃的全局对象枚举。授权绑定的是内存对象，在一个父对象中混放无关请求会增加权限与滞留内存风险。大粒度对局部热点也有代价，仅读一页仍要固定整个父对象。

## 6　10 GiB 容量验证和选型

开发机执行两种独立实验。`measure_extents.py` 按 286,791 个 C4 逻辑页生成合成标识，走真实 HSP2/HSP3/HSP4 编解码，校验边界和抽样页，未分配 10 GiB KV。`extent_memory.cpp` 用真实 Session、GrantSets、protobuf 和合成授权，通过 glibc `mallinfo2` 差值估算 Client 侧控制表堆占用。两个实验的角色名、操作 ID、摘要和作用域取法固定，用于比较不同粒度。以下为单请求单层连续序号、单私有域的合成结果。

| 每对象页数 | 物理键 | HSP3 索引 B | HSP4 索引 B | B089 Client 两张表 MiB | 模拟 BIND 入参和应答 MiB |
|---:|---:|---:|---:|---:|---:|
| 1 | 286,791 | 25,302,244 | 25,302,244 | 262.18 | 82.320 |
| 16 | 17,925 | 11,213,762 | 2,036,450 | 16.44 | 5.162 |
| 32 | 8,963 | 10,191,111 | 1,013,799 | 8.19 | 2.590 |
| 64 | 4,482 | 9,683,749 | 506,437 | 4.10 | 1.299 |
| 128 | 2,241 | 9,430,011 | 252,699 | 2.06 | 0.650 |
| 256 | 1,121 | 9,303,199 | 125,887 | 1.06 | 0.325 |

单页行两列均为 HSP2。E=64 时，最后一组有 7 页，所有逻辑页都在切片目录中。两版 SDK 实测均从 **9,683,749 B 降至 506,437 B**，恰好减去 `286791 × 32 B`。按当前 1 MiB 和依赖上限计算，示例中分片数由 10 减至 1。同一批 Get 最多读取 32 片，不能据此推导少了 9 次 RPC。若有单页余数，其独立对象仍保存父摘要。实际业务的对象 ID、角色名及布局会影响绝对长度。

前一版相同 C++ 探针在每页一键时两表约 332.17 MiB。共享长键节点后降到 262.18 MiB，再按 64 页聚合降到 4.10 MiB。两版 SDK 的索引长度相同。HSP4 在本例省去 9,177,312 B 页摘要。E=64 的原生控制表仍约 4.10 MiB，不能把索引节省量当作总内存降幅。框架按层、分片、请求、写入批和作用域分组，还要恢复索引器并处理尾页。工程容量按 `Σ ceil(n_group / E_effective) + singles` 估算，真实值读 `pd_index_objects`、`read_prebind_keys` 及 `resident_keys`。表格没有包含框架 Page、DS 对象头、B 的 pin、注册内存、IPC 和网络协议封装，更没有测量 GPU 延迟。

**选择方法。** 先测 32 和 64 页，比较单页、16、128、256 页。每次只取 1 行时，64 页对象的锁定字节可达 2,396,160 B，理想传输仍为 584 B。若准入和撤销主导、前缀很长且连续，提高粒度有利。若预算小、热点离散或频繁取消，优先减小父对象、按局部性排序或采用部分预绑定。`prefetch` 只限制预绑定字节，后续按需绑定仍可增长到会话和 Worker 配额。`all` 不节省远端 KV 容量。在同样字节、命中率和并发下，按准入 p99、持续读 p99、封页 p99、退出 p99 与 B 峰值共同选择。

### 从写入到 ACK 的小样本

`measure_seal.py` 走 SDK 普通提交和内存替身，按相同顺序写入预生成的 1,024 页共 38,338,560 B，E=64。两种格式各预热一次，随后按 AB/BA 顺序共测八对。表中为 x86_64 单线程 CPU 时间中位数，单位 ms。写入包含条目构造，发布和 D 的 claim、adopt、ACK 分开计时。无真实 Worker、预绑定、设备传输或模型计算。

| SDK 与格式 | P 写入 | 其中页摘要 | 父摘要 | 普通确认 | 发布请求 | D 领取至 ACK |
|---|---:|---:|---:|---:|---:|---:|
| B089 · HSP3 | 97.77 | 26.01 | 25.32 | 25.32 | 2.122 | 0.443 |
| B089 · HSP4 | 70.68 | 0 | 25.30 | 25.32 | 1.712 | 0.403 |
| 主线 · HSP3 | 97.51 | 25.97 | 25.30 | 25.30 | 2.097 | 0.447 |
| 主线 · HSP4 | 70.74 | 0 | 25.25 | 25.32 | 1.719 | 0.411 |

前版 CPU 替身中 P 写入时间约减少 27%。旧测试外层为线程 CPU 时钟，分段为经过时间，不能据此计算严格 CPU 占比。[新建确认实验](pd-results.md)已统一时钟并记录分组证据。下一步优先测真实 B089 上的 P 写、索引发布、D 恢复 Indexer、物理预绑定及大面积本地重叠的变化。这里没有测量 ARM 吞吐、真实 10 GiB 载荷和持续 decode 收益。在已加载配套 SDK 的环境进入 `docs/compat/pd-snapshot`，执行 `python -B measure_seal.py`。逐次数据在同目录 `seal_cpu.json`，运行方法见 `README.md`。

### HSP4 初版源码索引

以下固定行号对应本次提交确认优化之前的 HSP4 基线。当前实现见[提交协议与接口](pd-write.md)和[当前配套提交](pd-results.md)。

- B089 的 [PageSlice 与区间目录 · L118](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L118)、[合并与裁剪 · L650](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L650)、[封存 · L3215](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L3215)、[请求授权 · L3902](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L3902)和[依赖回收 · L4403](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L4403)。
- B089 的 [撤销决策 · L3214](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/client/object_cache/object_client_impl.cpp#L3214)、[B 断开隔离 · L50](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/worker/object_cache/native_read_exports.h#L50)和[A 代理清理 · L572](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L572)。
- [vLLM 镜像分组 · L174](https://github.com/bitianyuan123/vllm/blob/bd5b020ec4763d8e6ee299d4000a66f0d974cf3b/vllm/v1/hisparse/external_source.py#L174)、[vLLM 交接 · L178](https://github.com/bitianyuan123/vllm/blob/bd5b020ec4763d8e6ee299d4000a66f0d974cf3b/vllm/v1/hisparse/request_handoff.py#L178)、[SGLang 私有页 · L161](https://github.com/bitianyuan123/sglang/blob/e04e3d70f92330e53c614b4f0da3801b29819687/python/sglang/srt/managers/hisparse_datasystem_handoff.py#L161)和 `hisparse_onload/bridge.py::PageTransfer.write_extent`。
- `docs/compat/pd-snapshot/extent_codec.json` 和 `extent_memory.csv` 是开发机原始数据。`extent_decode.py`、`compare_extents.py` 用于真实 Worker 的实际字节验证。[验证记录与版本](pd-results.md)区分每项证据。[现场执行指南](field.md)只部署 B089。
