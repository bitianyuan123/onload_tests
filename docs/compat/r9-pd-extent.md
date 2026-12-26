# R9 P/D　完整私有页共用一份预注册分区

[现场 v15 复核](r9-v15-review.md) · [请求交接](r9-pd-design.md) · [准入批量化](r9-pd-scale.md) · [双版 32 组回环](r9-pd-extent-cpu.jsonl) · [B089 现场任务](r9-pd-field.md)

## 1　需求分析

长上下文 PD 分离面临两种不同的等待。D 第一次接管要解析历史、固定对象、导入各口的内存区域（MR）、恢复 Indexer。进入持续生成后，已持有的不可变历史可以从本地页表取地址，新增 KV 仍须写入、封页和退役。v15 已验证 A 主动 READ 的两种落点。慢批样本中提交占 77%–79%，它来自写路径。减少历史对象数主要缩短交接和释放，不能据此承诺消除封页等待。

设一份历史包含 L 个逻辑页，N 个不同物理对象，S 个独立可转让的私有写入域，R 个独立导入端口，K 为准备批量。忽略根、索引、重试、临时对象和已持有项，首次代价可以拆为

```text
offer     ≈ S × 有依赖的源发布 + 批量日志 + 根
D 准入    ≈ 页表装配(L) + 版本核验/引用(N) + ceil(N/K) × 批往返
            + N × R × 每口导入 + Indexer 恢复 − 实际重叠
持续一层   ≈ 驻留判定 + miss 计划 + 所选范围 READ + 按需 H2D + 可见性
退出       ≈ 最后一个使用者排空 + 每口解除导入 + 分组退役 + 引用释放
```

批量元数据操作降低往返，预注册提前支付 B 端注册开销，二者都保留逐对象逐口导入。让 P 在第一次写入时将**同一请求、同一层、同一物理 owner、相同读者和回收寿命**的若干完整私有页写入一个不可变对象，才能同时降低 N 与导入量。vLLM 初次写入形成的分区还减少独立源数 S。单个私有域持有很多对象的场景，S 本来就小，需看 N 的变化。仅将多个对象放在同一块 SHM、仅批量调用 SDK 或合并 WR 都不能使 N 自动减少。

## 2　实现思路和取舍

```mermaid
flowchart LR
  P[Prefill] --> C{完整私有页}
  C -->|否| T[前缀 / 尾页 / Indexer]
  C -->|是| E[同请求同层连续页]
  E --> W[预留写窗口]
  W --> O[一份不可变对象]
  T --> I[独立对象]
  I --> B[Worker 原池分区]
  O --> B
  B --> G[只读授权]
  G --> M[每口导入]
  M --> D[D 逻辑页表]
  D --> F[行偏移 / 段偏移]
  F --> A[双注册 DRAM]
  A --> H[GPU HBM]
  F -->|RH2D| H
```

| 数据 | 创建、复用与回收 | 授权边界 |
|---|---|---|
| 公共前缀 | 整页 manifest，可跨请求引用，最后一个读者结束后释放自己的读保护 | 不并进私有区，命中页不重复发布 |
| 完整私有主 KV | P 首写成组，D 持有相同 ObjectRef。单页可解除绑定、建立别名、按页 CoW | 一个对象、一份物理保护、每口一个只读段。最后一个物理读者退出前整段保留 |
| 部分页和未来追加 | 独立处理有效长度、尾部填充、同步或异步封页 | 未封存尾部不能借连续页目录扩大可见范围 |
| Indexer | 另行写入、分组导入 D 的本地索引位置，恢复完成可先退役 | 单独计入峰值，按模型布局校验 |
| 不同租户、不同授权集合、单页可撤权 | 保留单独对象，设 `HISPARSE_PD_EXTENT_PAGES=1` | 不允许依赖软件偏移检查隔离同一 MR 内的不同权限 |

**独立回收有两层。** 逻辑映射可先删除，别名依然读旧版本。URMA 的导入者仍拥有整个段的 READ 权限，单独删除一个页号无法撤销该子区间，也不能把几个空洞重新分配给其他请求。只有物理读保护、在途 DMA、请求逻辑引用及其他对象引用都释放后，DS 才能回收。当前框架的私有保护通常随请求结束一起释放。需要单页及时释放内存的工作负载用宽度 1 并按独立生命周期持有和释放。更细的硬件撤权需要独立受限段或硬件窗口，不能靠元数据隐藏地址。

### 与其他方案的关系

* 继承 `hisparse-lab-pool-read` 的准入预绑定和活租约内本地解析。继承 `hisparse-pd-snapshot` 的逻辑页表交接，以及 R9 已实现的 D1 校验结果复用、按源合批、分层准备与分组退役。所有权根继续由 DS 管理，D 的本地表固定一代。
* 单个 10 GiB 对象会放大准入失败代价，难以适应分块 prefill、临时写窗口、交错前缀、并发写入和部分复用。当前以同层连续段为单位，宽度有上限。不同层、不同请求没有共用大 MR。
* 不在 P/D 交接时把已经可以免复制转移的单页再读回并拼包。已经形成的大组若被共享，vLLM 只在原先需要复制的路径复制。完整共享组一次读出，释放租约后再写。被拆散的旧组按页切片，有整对象物化成本。
* 当前“预分配”指 P 写入前预留一个连续窗口、B 在 DS 创建该对象时分配页对齐的连续**虚拟**区间并可预注册。没有在请求到达前预留整条远端可写 arena，没有虚构物理连续页或新的设备权限。P→B 的首次写入成本仍计入 produce。

## 3　实现设计与 DataSystem 代码依据

以下路径相对于对应源码仓。两个 DS 分支使用相同的对象级接口与上游策略。版本固定在[版本表](r9-pd-design.md)。

| 调用点 | 输入 | 处理 | 输出与下一步 |
|---|---|---|---|
| P 框架、`PageTransfer.write` | 逻辑页号、层、布局、有效行、分区上限 | 排除公共、未满、不同请求的页。预留 `count × page_bytes`。按原始设备行和目标行组装写计划，完成后提交 | 一个不可变 `ObjectRef`，长度是物理组长度，摘要覆盖整个对象 |
| DS `worker/object_cache/interval_owner_hints.h`、`obj_cache_shm_unit.cpp` | 易失键、记录大小、元数据、缓存类型 | `WantsReadPartition` 检查开关和 `IsIndexedMemoryObject` 的大小匹配。`ReadPartitionLayout::Plan` 规划对齐与元数据间隔，`DistributeReadPartition` 安置对象 | 独立 payload，元数据和同 arena 其他对象不在可读窗口内。实际分配还含对齐余量和头部 |
| DS `worker_worker_oc_service_impl.cpp::PrepareReadPartition` | payload、口数、可用条目与预算 | 检查 URMA、整池注册配置和分区。按每口导出成本预留 credit，创建只读端点、保留 backing | 未领取的 reservation。不是永久共享授权，预算不足会缺失 |
| `ExportSource` | 已固定版本、物理 guard、会话、口数 | 核实 backing，尝试取走匹配的 reservation，否则借用隔离原池并即时注册。非隔离来源走快照复制 | 逐对象的描述符和每口授权。`prepared` 必须有真实领取计数，`partition` 不能悄悄退为快照 |
| [publish_request / claim_request](../../hisparse_onload/pd.py) | 按写入域归组的角色、引用、目录、公共键、ticket | 每个独立源仍需带依赖 offer，批量处理可独立确认的记录，最后封根。D 对同一 ticket 竞争唯一决定 | `claim.shards[role]`、`claim.store_for(role)`、公共清单与受保护的元数据。授权前不得对外安装 |
| [ReadAdmission](../../hisparse_onload/admission.py) | 按寿命组织的 `(store, ref)` 列表 | 同一会话下按版本去重，拒绝歧义域；分批 prepare，可重叠索引恢复；分配独立释放回调 | 共享同一物理授权的逻辑绑定。预算不足回滚，DMA 未知时隔离 |
| [DirectControl 和 DirectImports](../../hisparse_onload/ds_direct.py) | `keys, session, rails`、分口描述符和长度 | 验 key、epoch、ticket、长度和预算。[原生导入](../../hisparse_onload/native/urma_host_cache.c) `hso_urma_import_read_pool` 使用 URMA_ACCESS_READ | 每对象一条 ReadSlice。每个独立端口仍须导入一次，连接和会话可复用 |
| [布局视图](../../hisparse_onload/extents.py)、[读合批](../../hisparse_onload/batch_groups.py) | `ref, slot, rows, destination` | 计算精确来源段。按既有上限合并连续区间、SGE、WR 链、CQ 收割、跨源 READ。目的地保持独立 | staged 到 A 双注册区再 scatter/H2D，required 直接写 GPU 并确认可见。ACK 只给完整有效历史 |

B089 修复 Worker 物理租约使用的本地服务地址，来源为已初始化的 `GetLocalAddr()`。新版兼容线合入 `43f1bce60`，保留 R9 A 主动 READ。上游旧 NPU RemoteH2D 代码的移除与这条 READ 路径分开处理。两版 `python/yr/datasystem/kv_client.py` 增加每客户端 `immutable_group_stats()`。在分布式 master 明确拒绝整批多键 NX 且尚未写入时，`auto` 才会记住不兼容、改用独立 fixed-owner NX。`native` 用于原路径对照，`batch` 直接走独立 NX，`DATASYSTEM_IMMUTABLE_BATCH_WORKERS=1/2/4` 控制并发。超时、冲突、部分成功和含糊错误不能触发这种切换。逐键确认、依赖、最终根发布和未知结果恢复规则保留。group 的计数是 SDK 提交次数。

```mermaid
sequenceDiagram
  participant P as P
  participant B as DS Worker
  participant D as D
  participant A as Client issuer
  P->>B: Create / write / commit
  B->>B: Plan / PrepareReadPartition
  P->>B: offer(sources) / seal(root)
  D->>B: claim(ticket, nonce)
  B-->>D: roles / ObjectRefs / directory
  D->>D: validate / deduplicate
  D->>B: prepare_direct_reads(keys, rails, session)
  B-->>D: per-port descriptors
  D->>A: import / restore index
  D->>B: ACK
  P->>B: finish
  loop Decode
    D->>A: miss rows / offsets
    A->>B: URMA READ
    A-->>D: CQ / visibility
  end
  D->>A: drain / unimport
  D->>B: release grants / release ownership
```

## 4　详细设计

### 地址、校验与回收

```text
p → (q, r) = divmod(p, page_rows)
table[layer, q] → (scope, ref, first, count, valid)
slot = q - first
src[k] = imported_base[rail] + slot × page_bytes + segment[k].offset + r × segment[k].stride
dst[k] = destination_base + dst_page × dst_page_bytes + dst_segment[k].offset + dst_row × dst_segment[k].stride
```

C4 每页 64 行，37,440 B。value 为 `576 × 64`，scale 在 36,864 B，行长 8 B，最后 64 B 为 padding。第 3 页的第 64 行（零基 slot=2、r=63）读取 `[111168,111744)` 和 `[112248,112256)`，共 584 B。逻辑源布局用 `page_layout` 将各段偏移平移，物理大小设为组大小。行号越过本逻辑页时计算落到整个对象之外，计划必须拒绝。线性页可直接将组内行偏移加到源行号。只把行号偏移用于 C4 会读错 scale。目录和引用先验证，仅读授权内选择的字节，不使用逐行物化来重验整对象摘要。标准完整性模式、租约版本检查和设备可见性各自保留。

* vLLM 的 `HiSparseConnectorScheduler.build_connector_meta` 交付 `pd_extents`，`HandoffScheduler.bind` 通过可选的本地命中上限及 `HiSparseCoordinator.publish_when_host_synced` 的延迟发布上限，使指定请求的公共范围一致。只抵消同一请求状态、页号、块和未完成写回的那一份临时引用。已有 hash、其他共享引用、restore 和跨 chunk 不完整段都不作为独占新页。`SourceLayer._write` 只对本次首次完整写入的页建组，按窗口截断，仍保留逐页 `Page.users`。`HandoffWorker.publish` 再检查整组独占与顺序，目录 `source_extents=[[name,first,count],…]` 在请求元数据中，首角色为 `source/{name}/{first}`。D 校验层、宽度、整页终点、不重叠、角色全集和对象长度。别名修改只切出旧页，新建 1 页对象；罕见 CoW 的整组读成本在 `write_extent_base_bytes / write_extent_slice_bytes` 中单列。
* SGLang 的 `hisparse_datasystem_handoff.py` 只在 adopt 的初始 prefill 使用 `_private_extents`。`_write_rows` 直接生成同层线性对象，`state.pd_extents` 保存锚点和布局，`req_to_host_pool` 仍使用逻辑位置。v3 元数据约束双方的公共上限和宽度。只对完整私有页分组，尾页继续走各层增量追加；copy 对照保留旧协议。超出写窗口要缩小宽度。D 不接受变更角色、错误大小或无效绑定。
* 行缓存的键包括 scope、对象、版本与逻辑布局。同一物理引用下相同行号、不同页必须落到不同槽。原生与 Python 路径均测试冷热重复读。读取旧页作 CoW、切出公共副本及整对象 Get 仍可能物化大对象。需要精准读时必须选择 Client READ 或已验证的区间后端，按整对象 Get 的路径保持宽度 1。
* 使用两端一致的 `HISPARSE_PD_EXTENT_PAGES=1..256`，默认 1。`HISPARSE_PD_PUBLIC_PAGES` 未设时保留原公共候选，上限 0 为全私有，正数限制前导公共页数。两种框架的页分别按联合页和 SGLang 页解释。仅打开分组而保留全部公共候选，可能没有连续私有页。不要为了美化准入数字而移除业务依赖的跨请求复用。

### 容量、观测与本机结果

按 64 层、每层向上取整到整页、至少 10 GiB 私有主 KV、双口、4 KiB OS 页、K=128 估算。每层最后一组允许缩短。表中不含公共前缀、尾部、索引和额外会话。每口对相同 DRAM 的注册计费相加。准备下界假设不被层间屏障、SDK、Worker 和流水块再次拆开。

| 布局 | 每组上限 | 逻辑页 | 对象 | 分口导入项 | 准备批次下界 | 注册计费 GiB |
|---|---:|---:|---:|---:|---:|---:|
| C4 | 1 | 286848 | 286848 | 573696 | 2241 | 21.8848 |
| C4 | 4 | 286848 | 71744 | 143488 | 561 | 20.2437 |
| C4 | 16 | 286848 | 17984 | 35968 | 141 | 20.1069 |
| C4 | 64 | 286848 | 4544 | 9088 | 36 | 20.0044 |
| 1152 B 线性 | 1 | 145664 | 145664 | 291328 | 1138 | 20.0039 |
| 1152 B 线性 | 64 | 145664 | 2304 | 4608 | 18 | 20.0039 |

64 页 C4 对象为 2,396,160 B，单个写窗口还须留出并发和索引空间。8192 项可以容纳该例的主对象，512 MiB 仍然远低于字节预算。若按 64 KiB OS 页计费，应在现场重算。不可用“容量计划通过”替代真实分配、授权和导入。实际探针还保守按最大对象乘对象数预检预算。预注册覆盖率、写回分段开销和 D 端实际导入均须实测。

[开发机计数](r9-pd-extent-cpu.jsonl)采用每层 32 页、2 层、每层 8 个不同 miss、32 步、模拟双口、每批 16 键。两版 SDK 的数据和传输计数一致。B089 记录 `query_object_sizes`，新版记录 `exist`，保留各自证据。两种落点和两种布局共 32 组。

| 每组页数 | 私有域策略 | 源数 | 物理授权 | 计划分口导入 | offer 阶段 SDK 发布键数（含日志与根） | prepare 调用 |
|---:|---|---:|---:|---:|---:|---:|
| 1 | 每对象 | 64 | 64 | 128 | 195 | 4 |
| 4 | 每对象 | 16 | 16 | 32 | 51 | 1 |
| 16 | 每对象 | 4 | 4 | 8 | 15 | 1 |
| 16 | 每层 | 2 | 4 | 8 | 9 | 1 |

每组 C4 精读 299,008 B，线性精读 589,824 B。同布局的目的摘要一致，哨兵未变，稳定段被测 SDK 调用为零，未释放的物理授权与注册余量均为零。相同布局下模拟 staged 的 post 数没有随 N 下降，表明授权合并与数据面聚合必须分开测试。`--scope layer` 是控制变量实验，不能替代框架真实的写入域计数。该探针用同进程 P 和 D 的独立 store，带逐层同步及结果回读。控制面计数可复核，不能从它推导真实模型 TPOT 或吞吐。

```bash
HISPARSE_PRIVATE_DATA_RECEIPT=1 HISPARSE_PD_REUSE_COMMIT=1 HISPARSE_PD_JOIN_READS=1 \
HISPARSE_PD_GRANT_KEYS=16 HISPARSE_READ_PLANNER=native \
python3 -B -m onload_tests.r9_pd_extent --cpu-matrix
python3 -B -m onload_tests.r9_pd_extent --layout c4 --layers 64 --rails 2 \
  --plan-bytes 10737418240 --extent-pages 64
```

vLLM 回归包含真实块池的临时引用和前缀上限、不同 D 块号、独占移交、共享回退、CoW 与非法目录。SGLang 的双层 13 行样例含 1 公共页、5 私有整页和 1 尾页，宽度 1→8 时私有 KV 对象 12→4，活跃 KV 导入项 14→6，每轮仍为 42 B。两端均需在框架进程中复核 GPU Indexer、实际网络流量、内存和延迟。

[下一轮现场任务](r9-pd-field.md)先恢复 v15 控制，补测多键 NX、持续双口预注册、P/D 并发与规模，随后同负载比较宽度、域数、命中率和提交策略，计入 prepare 前移、首到次 token 空档以及退役代价。只有硬件时间线才能判断下一步应优先减少源数、减少物理组数还是缩短写回等待。
