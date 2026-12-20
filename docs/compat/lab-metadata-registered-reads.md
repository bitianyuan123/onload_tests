# HiSparse 单边批量 READ、聚合 WRITE 与读放大

> 本文保留初版协议与设计依据。当前执行请用[Worker 多步回放与流水设计](lab-worker-pipeline.md)和[现场任务](lab-direct-field.md)。协议 v2 增加 CTP/RTP 协商、紧凑表和双槽窗口。现场首先选择 CTP 与 arena。初版单缓冲与旧基线命令只用于历史复盘。

**设计结论**　在远端不可变 KV 已驻留、地址受保护、权限仍有效的时间段内，可以让推理进程直接发起单边 READ。每层先在本地求真实缺行，再执行一次或多次批量提交，检查完成和可见性后交给 GPU。稳态读不需要逐页 Worker RPC，不需要远端 CPU 按请求打包。读授权应随整组已封存页一起取得。迁移、续期、写回和回收另走控制路径。

**交付边界**　[Lab 代码 6fe6c8f](https://github.com/bitianyuan123/onload_tests/commit/6fe6c8fec89ba67e6bd79ae8d41d7eeee45c0459) 在原独立分支 `e06c7d9` 基础上实现了两条 staged 直填路径，使用 R9 的 DataSystem B089 兼容版 `0d7f0353c` 或主线兼容版 `adc5e5569` SDK。第 2 节解释读放大，第 3 节给出实装接口，第 4 节给出 UMDK 依据，第 5 节描述通用分布式扩展，第 7 节给出 B089 实验。硬件验收按[现场任务](lab-direct-field.md)执行。

[原始调用分析](lab-get-wait.md) · [有界读租约](lab-lease.md) · [精准读取](r9-exact-reads.md) · [CPU 规划脚本](lab-read-plan.py) · [区间统计](lab-read-plan.csv)

## 1　需求与约束

A 是运行推理进程和 GPU 的节点，B 为 KV 对象所在的池节点。A 的 DRAM 无法驻留全部活跃请求的 KV。目标是在共享长前缀的并发 decode 中把每步同步开销压到本地页表查找、所需字节的 DMA、完成确认及 GPU 消费。DataSystem 继续负责对象、发布、恢复和回收。

| 场景 | 稳态目标 | 必须重新进入控制路径的情形 |
|---|---|---|
| HBM 已有该行 | 直接使用热槽 | 槽代次变化、页面替换 |
| A 已持有合法本地视图 | 只对选中行做 H2D 或 GPU 映射读取 | 视图释放后再次借读、会话关闭 |
| B 的不可变历史页，已授权 | A 依据本地描述发起单边 READ。B 无逐批应用处理 | 新对象、租约续期失败、迁移、权限或节点代次变化 |
| 私有 decode 尾页 | 先在 A 维护尚未封存的可读行，提交成功后替换私有映射 | 新版本发布、跨机交接、容灾要求同步持久化 |
| 持久化冷页、尚未导出的页 | 批量恢复或走已有 Get，明确统计慢路径 | 加载后重新获得受保护的源段 |

**一次取得的边界**是一个限定读者、版本集合和生命周期的快照。若请求活跃期间整份历史都可在 B 固定到请求结束，确实能一次准入后持续只读。若 B 也需淘汰、迁移或恢复对象，只能保证授权覆盖区间内的读无 RPC。可以异步提前续约或扩展窗口，但不能承诺所有读永远无控制开销。单边 READ 仍有网络请求、数据返回、设备地址转换和完成确认。

## 2　读放大的根因、元数据与路径变化

| 内容 | 当前实现 | 什么情况下会远程访问 |
|---|---|---|
| 逻辑映射 | 请求持有页表。`p → divmod(p,64) → block/page → role → ObjectRef`。`Page.valid` 检查有效行，目标槽由独立的热区布局决定 | scheduler 前缀匹配和 worker 导入可以各自查一次，失败重入可能重查。私有写入直接拿到 ref，可以不查公共清单 |
| 共享前缀与存续 | `resolve_snapshot` 返回只读清单。`retain` 或相同释放边界下的 `retain_group` 增依赖引用并复核存在性。可选的活动清单缓存仅复用仍活跃的条目 | 准入、发布竞争、读者离开、清单异常或 epoch 变化。普通 `resolve` 不自动使用活动清单缓存 |
| 位置与副本 | A Worker 先查本机对象。符合条件的不可变内存对象可用 `ownerHints`，条目包含位置和版本 | 本机缺失且提示未命中时批量 QueryMeta。提示过期、明确的版本或位置拒绝需重新定位。TTL 仅限制路由陈旧程度 |
| 物理访问 | `ReadLease.view` 是当前可读的字节，不可变身份 `ObjectRef` 只携带 key、size、digest、durable、op_id 和可选分块摘要 | SDK 最后一个借用者退出后可能重新 Get。即使共享段已映射，Worker 仍管理本次对象引用、读保护及位置描述。当前普通 Get 未返回可长期单边读取的远端授权 |

[SDK 的 _ResolvedPages 与 LogicalRef](../../hisparse_onload/page_store.py) 和 [Lab 的物理租约缓存](../../hisparse_onload/lease_cache.py) 分属不同层。进程内 `Page.users` 只表示框架别名数。逻辑保活、物理可读、地址稳定、硬件读权限不能相互推导。

### 读放大从哪里产生

HiSparse 先找 HBM 热槽，再为当前层真实缺行取数。用一个样本看各层粒度的差异。第 2 步实际缺 108 行，分散在 28 个对象。每页 64 行，value 每行 576 B，scale 每行 8 B，末尾 64 B 填充。只选一行时，整页读取的载荷放大是 `37440 / 584 = 64.11×`。这组样本每页平均需 3.86 行，整页合计 `28 × 37440 = 1,048,320 B`，有效数据 `108 × 584 = 63,072 B`，放大 **16.62×**。只有所有请求页都冷、整页确实传过网络时，这也是网络载荷放大。A 本机副本命中时网络传输可能为零。

```mermaid
flowchart LR
    A["512 个候选槽"] --> B["108 行缺失"]
    B --> C["28 页"]
    C --> P["整页 1,048,320 B"]
    C --> E["精确 63,072 B"]
    C --> M["5% 上限 66,120 B"]
    C --> S["跨 scale 间隙 68,168 B"]
```

| 成因 | 具体发生点 | 本轮处理与剩余成本 |
|---|---|---|
| 对象粒度 | 普通 `get_read_only_buffers` 按键返回完整对象。先 Get 再在 A 切片，无法撤销已发生的整页交付 | B 端首次成组取得不可变对象，之后保留原始借读或有界快照。按对象授权，按区间传输。B 本机仍承担首次完整物化和验证 |
| 完整性 | 只拿到一行时无法独立重算整页摘要。严格分块验证还会把首尾扩到块边界 | 本轮只允许易失 `standard`。B 在获取时按原始引用验证整页。A 逐批检查版本绑定、边界、完成和可见性，不声称每行端到端内容验证。严格校验继续走旧路径 |
| 物理布局 | 同一行的 value 和 scale 分居两区。按首尾包络读取会夹带大量未选 value | 分别计算两个区间。默认只合并连续范围，可选只在 scale 内填间隙，绝不跨页、版本或未授权区域填空 |
| 访问稀疏 | 相同 miss 数分散到更多页，按页读取的无效字节上升。相邻行通常比随机行需要更少 WR | 页内排序、去重，保留多个热槽的扇出。精确读取的载荷由唯一缺行数决定，WR 数由相邻性决定 |
| 重复访问 | 同一步多次引用、跨步反复淘汰以及预取未用都会重复传输 | 同批只取一次。当前直读组不跨步缓存 A 数据，也不主动预取。跨步重复仍要传。整页借读缓存、区间缓存应单独作容量对照 |
| 调用与通知 | 逐行对象、逐行 RPC、逐 WR 敲门、逐项轮询会使精确读慢于粗粒度 | 对象、租约、注册和版本维持页或会话粒度，区间只存在于当前计划。READ 合并提交，WRITE 在 B 跨对象聚合，JFC 批量回收。它们减少控制工作，未必减少 payload |

### 不改变页号就能精准读取

设逻辑行 `p = 64 × g + i`。`g` 选择框架页，`i` 只用于计算页内源字节。若同页选中第 2、3、15 行，对应如下映射。区间均为左闭右开。

| B 页内地址 | 传到 A 的紧凑地址 | 说明 |
|---|---|---|
| `[1152,2304)` | `[0,1152)` | 第 2、3 行 value 合并 |
| `[8640,9216)` | `[1152,1728)` | 第 15 行 value |
| `[36880,36896)` | `[1728,1744)` | 第 2、3 行 scale |
| `[36984,36992)` | `[1744,1752)` | 第 15 行 scale |

A 无需分配 37,440 B 的稀疏页。`C4Plan.ranges` 描述 B 原始偏移到 A 紧凑偏移，`scatter` 描述 A 紧凑偏移到 GPU 热槽。假设第 15 行要进入槽 `j=66`，目标为热块 1 的第 2 行。两段分别写入 `37440+1152` 和 `37440+36880`，原 attention 索引保留。若合并 scale，额外取 88 B，第 15 行 scale 来源变为 `1744+88`，目的地址不变。**逻辑页、发布单位、物理取数单位和 GPU 消费地址可以分别定义。**

### 从普通 Get 到两条新传输路径

```mermaid
flowchart TB
    F["HBM miss"] --> T["页表 / ObjectRef"]
    T --> O["SDK Get"]
    O --> W["A Worker"]
    W --> H["本机共享缓冲"]
    W --> B["B 读对象"]
    B --> H
    H --> C["选行 / 打包"]
    C --> G["GPU 热槽"]
    T --> L["A 本地绑定表"]
    L --> R["A 发 READ 链"]
    L --> P["A 发一批范围"]
    P --> X["B 发聚合 WRITE"]
    R --> D["A 双注册紧凑槽"]
    X --> D
    D --> G
```

| 路径 | 准入和定位 | 同一版本的每批同步路径 | 回收责任 |
|---|---|---|---|
| 普通整页 Get | 逻辑页已有 `ObjectRef` | 无可用租约时请求 A Worker。本机可复用 SHM，冷对象再定位和取回 | 普通 SDK 读租约、缓存淘汰及对象删除 |
| R9 packed / exact | 可复用 owner 提示 | A Worker 仍接收读请求。B 按范围取数，结果经 A Worker 交付。可减读放大，保留控制开销 | 每批物理保护及紧凑结果的消费期 |
| Lab READ | B 批量核对位置、获取页和授权。A 导入只读源并缓存偏移 | A 只查进程内字典，UDMA 直接拉到 A 槽，无逐批 A/B Worker Get 和 owner 控制请求 | A 先等 DMA 和 GPU，再撤销导入，通知 B 释放 |
| Lab WRITE | B 持有相同源页。A 仅导出一块专用目的池，缓存每个对象的 ticket | A 通过持久 TLS 连接发一条紧凑范围命令，B 校验并聚合 WRITE 后回复。B 每批有 CPU 工作 | B 先完成发送并解除目的导入，A 收到关闭确认后注销目的池 |

判读指标时先区分 `U` 为本批去重的有效源字节，`S` 为所有输出槽所需字节，`P` 为 UDMA 应用载荷，`M` 为各级实际物化字节，`W` 为物理端口的增量。`P/U` 表示传输读放大，`M/U` 按 B 首次借读、A Worker、用户缓冲分别列出。`S/U` 揭示同一源多个消费槽。`W/P` 还包含协议、重传及背景流量，需用空窗噪声校正。零缺行只记绝对量。`read_object_bytes` 是框架引用的对象上界，不可当成已传输量。多次跨步复用要同时报告每步分母及全轨迹不同版本、行的并集。


### 既有对照实验

- [R5 共享前缀对照](residency-r5-metadata.md)中，4 个重叠请求、4 页各 2 角色、每请求 6 步。打开活动清单缓存后，准入清单 GET 键数 16 → 4，decode 清单解析均为 0。读者仍需独立保活。
- [R6 位置提示对照](residency-r6-design.md)中，首次整读前 8 次冷区间访问，A 的 QueryMeta 日志事件 8 → 1，B 拉取仍有 8 次。这一轮先于当前 packed 合批实现。两版 `hisparse_owner_hint_entries` 初值 0，TTL 默认 10 s，命中不续期。
- [B089 独立回放](lab-wait-tool.md)有 535 个完整本机读，29 个单次 SDK 超过 3 ms，慢调用累计 83.38% 时间位于 `RecvConnReply → Queue::Poll → cvEmpty_.wait_for`。futex 在等本机 Get 回复。等待区间覆盖 IPC、Worker 调度及回复投递，不能将它全部计为目录查询。原 Lab HS-089 的 3.011 ms 则是一步 14 批累计差值。
- [128 步 CPU 回放](lab-lease-results.csv)中，同一 36 页工作窗口下，28 页缓存命中 3,209/3,556 页次，整批免借读 0/162。32 页时命中 3,494 页次，整批命中 127/162。调整准入和预算可以降低本机 RPC，但靠整页常驻 A 无法覆盖目标场景。

### 两版 DataSystem 的现有调用

`GetPacked → LoadPacked` 先查本机。命中时 `packed::Pin + Copy` 生成紧凑结果，未命中时按 owner 分组。B 的 `ReadPackedSources` 可用 `UrmaGatherWrite` 把结果推到 A Worker。A 的 `GetPacked` 明确排除客户端传入的 `urma_info`，仍经 `SendPayload` 返回应用。主线还有 `QueryAndGet` 和 UB 客户端接收区可借鉴，它们仍有请求与响应。两版 `UrmaManager::UrmaRead` 都能提交真正的 READ，B089 的迁移代码已有调用。现有 HiSparse packed 链没有把这个入口和长期只读源绑定起来。

| 基线 | 关键入口 |
|---|---|
| B089 | [GetPacked / LoadPacked](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L218) · [UrmaRead](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/src/datasystem/common/rdma/urma_manager.cpp#L1436) · [迁移调用](https://github.com/bitianyuan123/yuanrong-datasystem/blob/0d7f0353c8870fad21423f55273389f60b22f1d4/src/datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.cpp#L649) |
| 主线兼容版 | [GetPacked / LoadPacked](https://github.com/bitianyuan123/yuanrong-datasystem/blob/adc5e55691079823cca0fc8b9b4f92bd64ba5ce4/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L427) · [UrmaRead](https://github.com/bitianyuan123/yuanrong-datasystem/blob/adc5e55691079823cca0fc8b9b4f92bd64ba5ce4/src/datasystem/common/rdma/urma_manager.cpp#L3067) · [QueryAndGet](https://github.com/bitianyuan123/yuanrong-datasystem/blob/adc5e55691079823cca0fc8b9b4f92bd64ba5ce4/src/datasystem/worker/object_cache/service/worker_query_and_get_impl.cpp#L88) |

## 3　运行架构与数据路径

```mermaid
flowchart TB
  subgraph A["A · 推理节点"]
    F["框架页表"] --> P["缺行计划"]
    S["本地快照"] --> P
    P --> T["READ 队列"]
    T --> C["双注册 DRAM"]
    C --> G["GPU 热槽"]
  end
  subgraph B["B · DataSystem"]
    D["目录 / 发布"] --> E["导出管理"]
    E --> M["固定只读段"]
  end
  E -.->|"准入 / 续约"| S
  T -->|"READ"| M
  M -->|"DMA"| C
```

上图的实线 READ 由 A 的应用内传输提供器发起。A Worker 若代发，每批还要从推理进程向本机 Worker 传计划并等完成。共享内存命令队列可以降低 IPC，但仍有跨进程同步。若要消除稳态的本机 IPC，首选应用内提供器。不能把大段内存授权给应用的部署可选受信 Worker 代理，并独立标记。

| 组件 | 输入 | 处理 | 输出 |
|---|---|---|---|
| 框架适配层 | 页、层、TP 分片、真实缺行和目标槽 | 校验有效位、去掉 HBM 命中，保留目的扇出 | `(page, role, row, dst_slot, slot_epoch)` |
| SDK 快照 | 前缀页键、模型和布局、权限域 | 去重解析、成组保活、按 owner 协商可导出的对象 | `snapshot_id, PageBinding[], ExportLease[]` |
| B 导出管理 | 受权读者、版本集合、驻留预算 | 校验不可变性、固定具体分配、注册并限定导出范围 | 可供该读者使用的远端段描述和稳定偏移 |
| A 传输提供器 | 段绑定、源范围、空闲目的槽 | 本地查授权，编排 WR，收割 CQE，处理排空与可见性 | `Completion + RangeMap + LocalLease` |
| GPU 搬移 | 数据视图、原始偏移到紧凑地址的映射、slot_epoch | 合并 H2D 或映射读取，等待消费流完成 | 本步可使用的热槽与 attention 索引 |

框架只面向逻辑引用、缺行和完成语义。URMA 段、认证材料、jetty、存储虚拟地址只在 transport 和 DataSystem 内可见。普通 KV API、持久化与未支持的客户端保持原行为。

### Lab 已落地的接口与数据流

本分支只为 C4 的私有版本增加直接路径。使用独立 B 端进程和匹配的 R9 SDK，原 DataSystem Worker、vLLM 与 hisparse-lab 参考源码保持原状。`lab_source` 继续在回放进程内加载固定版 `SourceLayer`，将其批量缺行入口委托给 `DirectGather.gather`。不改变注意力、热槽淘汰、索引计算、镜像或对象发布格式。

| 入口与实现 | 输入和处理 | 输出与下一步 |
|---|---|---|
| [Reader.prepare_direct](../../onload_tests/lab_staged.py) | 历史页已写入，检查 B 独占。创建 CUDA 消费器、打开双端控制会话和一个注册槽 | `DirectGather` 绑定 64 个历史页。初始化和批量准备分别计时 |
| [DirectGather.prepare](../../hisparse_onload/lab_ranges.py) | `Page.transfer.store` 必须属于同一父会话。取 `_source_scope`、`ObjectRef`，持有私有读保护 | 去重后传 `[(scope, ref)]`。`Page.users` 管本地别名，读保护阻止活跃版本在本进程中被删除 |
| [Owner.prepare](../../hisparse_onload/lab_direct.py) | 私有命名空间、key、op_id、长度、摘要、模式和 B 位置均核对。`acquire_scoped_reads` 成组取得只读页。未知版本、权限、预算、验证或注册错误均失败 | 返回与请求顺序一致的 `(ticket,offset,wire)`。`wire` 只在 READ 需要新段时下发。相同绑定复用，无 token 级目录记录 |
| [DirectSession.prepare / transfer](../../hisparse_onload/lab_direct.py) | `table[ref] = Binding(ticket,region,offset,size)`。局部查表，按 `ref_index` 关联本批 `refs`。检查每个区间不越界、输出连续、总长不超池 | READ 本地直接进 C，WRITE 发包含 ticket 数组和 `(index,src,dst,n)` 数组的一条命令。只传范围和编号，不发送 Python 对象、裸指针或 KV 载荷 |
| [hso_lab_transfer](../../hisparse_onload/native/lab_batch.c) | `source[s].segment.va + source[s].offset + src_offset` 到 `dst.va + dst_offset`。验证上下文、权限、长度、队列，按远端连续性和本地 SGE 能力组 WR | 每 WR 请求完成，按 `user_ctx` 匹配，批量 poll。成功返回聚合计数，A 执行已验证的主存可见性屏障 |
| [C4Consumer.copy](../../hisparse_onload/lab_ranges.py) | `C4Plan.scatter` 每项为 `(compact_offset,hot_offset,nbytes)`。默认紧凑 H2D 并复制描述表，`--mapped` 用 GPU 直接读页锁定主存 | 原 CUDA 字节搬运内核完成后才返回槽。逐步核对 hot、tag、LRU、slots 和 attention 输出。任何缺字节或失败均阻止本步继续 |
| [Reader.mirror / close](../../onload_tests/lab_staged.py) | 每 4 步生成一行新的压缩 KV，替换私有尾页前先 retire 最后别名对应的旧绑定。写回成功后 prepare 新版本 | 旧 ticket 不复用。同版本访问不会重新准备。关闭在 `SourceLayer.close` 删除对象之前执行，`--verify-reclaim` 查数据、intent、receipt |

```mermaid
sequenceDiagram
    participant F as SourceLayer
    participant A as A 读进程
    participant B as B 授权进程
    participant D as B DataSystem
    participant N as UDMA
    F->>A: 64 × (scope, ref)
    A->>B: prepare
    B->>D: locations + acquire_scoped_reads
    D-->>B: 已验证视图
    B-->>A: ticket / offset / segment
    loop 已绑定版本
        F->>A: 真实缺行
        alt READ
            A->>N: READ WR 链
            N-->>A: CQE 批次
        else WRITE
            A->>B: ticket[] + ranges[]
            B->>N: WRITE WR 链
            N-->>B: CQE 批次
            B-->>A: 已排空 / 统计
        end
        A->>A: 可见性，GPU 消费，返还槽
    end
    A->>B: retire(ticket)
    B->>D: 归还借读或释放快照槽
    B-->>A: 已解除绑定
    A-->>F: 允许删除旧版本
```

### 会话、物理读租约和回收边界

- **借读原缓冲**　`source=borrow` 时 B 在整个绑定期间保留 SDK `ReadLease`。READ 尝试按 SDK 只读视图的精确地址和长度注册远端只读段，WRITE 仅本地注册。不能在注册时扩大到相邻的 SHM 页。只读映射、对齐、设备或重复注册限制可能阻止这条路径。失败不自动替换测试组。
- **独立快照**　`source=arena` 给一个受信会话预留页对齐的独立内存区。B 每个版本复制一次且立即释放 SDK 借读，之后持有不可变快照槽。退役后清零槽再复用。整段授权仅适用于同一可信权限域，单槽 retire 是会话协议，不提供硬件级单槽撤权。每个会话结束销毁整段。A 只缓存注册信息和偏移。
- **容量**　默认最多 96 个活跃对象，B 限制借读窗口为 `96 × 37,440 = 3,594,240 B`。arena 另计向上取整到 OS 页的快照内存及准入时暂存。A 默认一个 1 MiB 载荷槽，另有对齐余量、GPU 暂存、元数据和描述表。A 对象绑定数同样有上限。预算不足直接拒绝。该实验未实现超出窗口后的后台替换。
- **权限与失效**　[控制协议](../../hisparse_onload/lab_control.py) 使用 TLS 1.3 双向认证、主机名校验、对端证书指纹、顺序号和有限长度帧。每个会话使用随机 Lab 命名空间，序号和 ticket 不跨连接使用。[原生端点](../../hisparse_onload/native/lab_endpoint.c) 使用独占 RM Jetty、RTP 和专用 JFC。注册与导入核对 EID、UASID、长度、权限和对端身份。A 的 WRITE 接收池因 UDMA 要求具备 READ 与 WRITE 权限，只用于相同权限域。控制连接没有提供数据链路加密。
- **完成**　一个线程提交并独占轮询 SQ/JFC。C 在调用开始前验证全批，逐条 WR 用队列槽号和单调序号关联。成功的发送 CQE 若报告 0 长度，仅在身份吻合时按已投递长度计账，单独记 `direct_zero_length_cqes`。非零短完成拒绝。明确拒绝后缀时先排空前缀。未知接收范围、陌生或重复 CQE、在途超时以及 GPU 失联进入隔离。B 失去关闭确认后保持资源并停止接新会话，不依赖超时释放 DMA 内存。
- **性能约束**　ARM64 上使用单提交者和独占 JFC，批次分配序号用一次 relaxed 原子操作。忙轮询在 C 内执行，空轮询每 64 次检查期限。当前未实现中断休眠，需测量 CPU 占用。按网卡和 GPU 所在 NUMA 比较绑核与默认设置。每批的 WR 上限、JFC 容量、`chain` 和 `cq_batch` 分开控制。按实际 UDMA 队列基础块消耗验收，遇部分接收即按错误路径处理。仅在平台验证 DMA 一致性后启用 ARM `dmb oshld` 屏障。该屏障不能替代非一致性平台上的缓存维护。

**与通用设计的差距**　实际快照是单 owner、单消费者会话、显式 prepare/retire、私有不可变 C4 对象。只要授权仍有效，READ 无需逐次控制面往返。每个新增版本、故障和退出仍有控制操作。跨进程共享前缀的独立持有、任期、迁移、弹性续约、跨租户硬件隔离及失联后的自动安全回收属于第 5 节的目标协议。未向 DataSystem 主库增加对外导出 API。


## 4　单条 READ 和批量提交的源码依据

**单条普通 READ WR 对应一个远端连续虚拟地址区间，允许分散写入多个本地目的区间。一次提交可以挂接多条 WR，读取多个离散远端源。** 连续只要求落在获准访问的一个远端分段内的连续地址，底层物理页可以不连续。既不要求整个对象连续搬回，也不要求每行单独发一次 API 或敲一次 doorbell。

### API、队列和设备描述符

| 层次 | 已核对的定义 | 影响 |
|---|---|---|
| [URMA API 中文指南 2.4.1.1.2](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/doc/ch/urma/URMA%20API%20Guide.ch.md#L6271) | 普通 READ 要求 `src.num_sge = 1`，普通 WRITE 要求 `dst.num_sge = 1`。超出的项可能被忽略或被拒绝 | 结构可填数量与协议允许数量有区别。[连续远端地址说明](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/doc/ch/urma/URMA%20API%20Guide.ch.md#L12130) |
| [urma_types.h 第 1065 行](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/lib/urma/core/include/urma_types.h#L1065) | `urma_sge_t` 描述一段地址、长度、段句柄。`urma_sg_t` 含数组指针与计数 | 每个 SGE 只标识一端。源和目的属于 [urma_rw_wr_t 的两个列表](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/lib/urma/core/include/urma_types.h#L1116)，没有逐下标配对的语义 |
| [urma_read](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/lib/urma/core/urma_dp_api.c#L162) | 便捷函数组装 1 个源、1 个目的、`next=NULL` | 多目的或多 WR 使用 `urma_post_jetty_send_wr` 或 `urma_post_jfs_wr`，按对象类型选择 |
| [UDMA 的 opcode 检查](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_jfs.c#L461) | READ 检查本地 `dst.num_sge`。该版本[上限为 6](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_jfs.h#L94)，还受创建的 SQ 等限制 | 设备报告的通用 SGE 上限不能直接当作远端 READ 源段数 |
| [udma_fill_read_sqe](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_jfs.c#L676) | 遍历 `wr->rw.dst.sge[i]` 生成地址和长度。切到 `wr->rw.src.sge` 后仅用 `sgl[0]` 取段、token 和远端地址 | [控制头](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_jfs.h#L17)只有一组远端地址字段。编码器没有第二个远端源地址可以交给硬件 |
| [udma_u_post_sq_wr](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_jfs.c#L1089) | 遍历 `wr.next`，逐条编码，再按队列模式提交。正常单 SQ 路径可以合并 doorbell | `bad_wr` 之前的前缀可能已被接收。一次 post、WR 数、队列基础块数、CQE 数互不等价 |
| 扩展与上层 | [WR_EX](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_ctl.c#L921) 复用 `udma_u_post_one_wr`。[bond](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/lib/urma/bond/bondp_datapath.c#L979) 可选路、改写段句柄及分批。[UMQ](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urpc/umq/umq_ub/core/private/umq_pro_ub.c#L213) 的 READ 设源数 1 | 已查代码中没有把多个离散远端源编码进同一条 UDMA READ 的例外 |

```text
单条 READ 允许
B  [ R+0 ... R+63 ][ R+64 ... R+95 ]     1 × src
           ↓                ↓
A  [ L+0 ... L+63 ]    [ L+4096 ... L+4127 ]  2 × dst

远端有空隙，保持精确传输
B  [ R+0 : 64 ]  ......  [ R+4096 : 32 ]
         ↓ WR0                 ↓ WR1
A  [ L+0 : 64 ]          [ L+64 : 32 ]
   wr0.next = &wr1       wr1.next = NULL
```

第一种布局把远端连续字节流按本地长度分割。第二种布局需要两条 READ。在同一队列可以一次 post 两条。另一种选择是让 B 通过 WRITE 把两个本地源 SGE 聚到一个连续远端目的地，此时 B 必须得到本次请求的范围计划。

### 现场记录为什么容易产生歧义

历史 `10_urma/patches/userspace/ubgpu_urma_writer.c` 的 `mode_rwbw3`（1591–1659 行）确实给两端都填了 N 个 SGE。两侧地址均按 `base + k × chunk` 连续等分。即使只编码远端首地址，然后按各本地目的长度之和连续取数，也能给出同样的字节流。该带宽路径主要看提交和 CQE，没有用不同源段的独立指纹及间隙哨兵区分两种语义。现场 “READ 1～6 通过” 与 6 个本地目的 SGE 相符。

UMDK 自带的 [urma_perftest](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/tools/urma_perftest/perftest_run_test.c#L883) 也给两边填写相同的计数，同样按 `addr[0] + sge_size * i` 构造连续地址。它解释了为什么实际能看到多源示例。将这段代码直接套到 KV 的离散远端地址上，有静默读错后续行的风险。合法用法应把远端描述改为单项，长度覆盖全部本地段的总长度。特殊的 WRITE_WITH_NOTIFY 有单独的通知地址，其第二项不承载第二段 KV。

另一组 `sg2read` 汇总的 744 行和 1,488 段是需求窗级统计。没有找到该轮 `urma_probe.c` 和逐 WR 的地址记录。不能据此反推单条 WR 支持多个不连续的远端源，也不能把该带宽当作随机缺行吞吐。后续探针修正为合法的 `1→N` 或 `N 条 1→1`，对最后一段余数显式处理，不以无报错作为数据正确的证据。

### 四版 ARM64 离线复核

[测试代码](lab-udma-sqe.c)直接链接每个版本未经修改的 `udma_u_jfs.c`，调用真实 `udma_u_post_sq_wr`。用普通内存代替队列和 doorbell，仅屏蔽日志并用模拟 UMMU 头满足编译。ARMv9 交叉编译后在 QEMU 上执行。无真实注册、设备、DMA 或 CQE。故意构造的越规输入只进入离线内存队列，现场不要向设备投递该输入。

| 编码对照 | 四版一致的实测结果 |
|---|---|
| 合法 `1→2`，源 96 B，目的为相隔 4 KiB 的 64 B 与 32 B | 控制头仅见 `0x100000`，本地地址和长度均可解码 |
| 离线改成 `2→2`，远端 64 B 和另一个地址 32 B，再改第二远端地址 | 与 `1→2` 的队列字节完全相同。第二远端地址没有生效 |
| 只改第二个本地目的地址 | 队列字节发生变化 |
| 两个 `1→1` READ 挂成链表 | 两条队列描述符分别包含 `0x100000` 和 `0x158000` |
| 本地目的 6/7 个，队列通用上限设 13 | 6 个编码成功，7 个拒绝。失败项之前的 WR 仍已提交到模拟队列 |
| 普通 WRITE，两本地源、单远端目的 | 修改第二本地源地址会改变编码 |

验证提交为 `v25.12.0@4e6be274`、`v25.12.0.B081@a4768b14`、`br_openEuler_24.03_LTS_SP3@5246216b`、`master@cc31636d`。缺少现场 B089 的精确 UMDK 源码包和已加载动态库，B089 DataSystem 分支不能替代该版本证据。[逐版编码记录](lab-udma-sqe.txt)和[复现脚本](lab-udma-sqe.sh)要求可信本地 UMDK 仓库包含上述提交，可指定 `ARM_CC`、`ARM_SYSROOT`、`ARM_EMULATOR`。

```bash
UMDK_ROOT=/path/to/umdk bash docs/compat/lab-udma-sqe.sh
python3 -B docs/compat/lab-read-plan.py /path/to/hisparse-lab
```

## 5　通用分布式设计与后续扩展

### 一份快照覆盖多少对象

读者按模型、TP 分片、布局版本、权限域和前缀身份打开快照。记录各逻辑页的有效行、各层各角色的对象版本。段描述由多个页共享。每个对象只保存指向段表的索引、有效范围与分配代次。token 到 value 和 scale 的偏移从布局计算，不为每行维护独立远端 key、租约和位置。不可把离散分配的对象假定为等步长的连续表。

以 10 GiB、每对象 37,440 B 估算，约 28.68 万个对象。假设每个绑定采用 96 B 紧凑记录，单份约 26.3 MiB。若为每个对象附带 65 个 32 B 摘要，还要约 569 MiB。实际还应计入索引、权限和分配器开销。共享只读前缀在同一权限域内复用，私有尾部独立。按验证策略分离摘要表，按需加载时必须计入首次等待。A 分别限制快照、已借页、热数据和在途缓冲的字节数。B 对固定中的不同分配计费，另计读者、段及队列数。长请求不得无限挤占可回收内存。

| 方案 | 可消除的等待 | 仍要解决的事 |
|---|---|---|
| 整份 KV 分布式读写锁 | 持有读锁期间无需反复检查逻辑版本 | 跨 decode 持锁会推迟追加、删除、迁移。锁还得覆盖分配器、淘汰和异常读者。整份 KV 已封存且短时禁止搬迁时才适合 |
| 只在 A 缓存 owner、版本并异步刷新 | 目录查询和重复解析 | B 仍须为当前读取取得对象。旧地址可能已经复用。事后检查无法撤销对其他对象的越界读取 |
| 不可变前缀快照、写时复制、只读导出租约 | 已覆盖对象无逐层控制请求，跨读者共享同一版本 | 按 B 的物理预算选择全历史或窗口。窗口外提前增补，未就绪时走慢路径 |

### 通用控制接口与版本协议

下表定义后续通用协议。Lab 实验子集的实际函数名和边界见第 3 节。两版 DataSystem 可由独立适配器提供相同语义。现有 `resolve_snapshot` 和 `retain_group` 处理逻辑依赖，不能单独承担导出。

| 调用 | 输入和动作 | 输出和下游用途 |
|---|---|---|
| `open_snapshot` | 批量解析命中前缀，在共同生命周期内保活，核对模型、分片、角色和完整性 | `snapshot_id, manifest_version, valid[], ObjectRef[]`。只交付连续且角色完整的前缀 |
| `export_read_snapshot` | 按 owner 分组，带读者身份和对象版本向 B 申请。B 校验授权、固定对应分配、导出只读段 | `lease_id, owner_incarnation, region_generation, auth_epoch, deadline, segments[], bindings[]`。绑定给出 `object_version, allocation_id, seg_index, offset, size` |
| `install` | A 导入各通道段、检查范围与快照版本。拒绝来自不同代次的拼接 | 原子发布本地只读表。部分失败释放已取得的导出，或只给已验证的对象启用直读 |
| `read_ranges_into_registered` | 依照有效快照、真实缺行、目的槽和最大在途字节，先取得本地使用引用，再检查授权与版本 | `Completion, RangeMap, LocalLease`。只在完成、可见和校验条件满足后交给 GPU |
| `renew / extend / revoke / close` | 后台续期、增量加入新对象、撤销或退出。按会话及操作序号幂等处理 | 发布新表或停止投递，旧表等待本地读者和在途 DMA 退出。推送序号缺失时重新同步受影响的绑定 |

多个读者可以共享 B 的同一份不可变分配，每个会话都有独立的授权和退出责任。最后一个读者退出前，删除可以隐藏新读者可见的入口，但不得把仍可访问的字节重新分配。只有共同释放边界的引用才能合并。A 的 `Page.users` 归零只触发本进程释放。跨机安全回收由 B 决定。

写入采用乐观并发控制。decode 向私有尾页追加，封页后生成新版本，提交成功才替换本地映射。共享发布先完成所有角色，再按不可变键条件发布清单。竞争者核对获胜版本并释放未被引用的对象。需要可变根指针时再引入带任期的条件更新操作。单键的不可变发布不提供跨多键事务。新对象的授权可以随提交回包一并返回，或在转为冷数据前批量扩展。旧读者继续读它们取得的版本。

### 失效和物理回收

```mermaid
stateDiagram-v2
    [*] --> Active: 固定并授权
    Active --> Active: 续约
    Active --> Closing: 到期前 / 迁移 / 撤销
    Closing --> Draining: 阻止新提交
    Draining --> Retired: 撤权和排空已证实
    Draining --> Quarantine: 失联或状态不明
    Quarantine --> Retired: 确认旧访问已隔离
    Retired --> [*]: 最后引用退出
```

- A 在保守截止时间前停止新投递，预留时钟误差和在途时间。提交与撤销使用同一个本地准入机制，避免“检查通过、立即释放、随后提交”。没有及时续期时改走常规 Get 或重取授权。异步通知只加速失效。
- B 固定数据至旧访问不可达且在途操作已排空。客户端超时、TTL 到期、本机解除导入、单个队列无完成项都不能单独证明安全。迁移先建新副本，再切换代次，最后回收旧分配。崩溃恢复要改变节点实例代次并隔离旧权限。无法确认的分配进入有限隔离区，超预算停止新导出。
- 硬件权限通常覆盖注册段。若一段含无权访问的对象，A 表内的边界检查不能提供租户隔离。应单独构造受权、只读的内存区域，或限制在可信的同一权限域，由 Worker 代读。禁止向普通客户端分发共享可写池的通用凭据。当前 [udma_u_ungrant_seg](https://github.com/openeuler-mirror/umdk/blob/cc31636d34bd4c5e443e6f2400d9104eeef44062/src/urma/hw/udma/udma_u_segment.c#L120) 在失败时记录日志，不能仅凭外层返回推定硬件撤权和排空均成功。
- 如果只能读变动中的远端版本字，可考虑有序地读“版本、数据、版本”，两次版本相同且为稳定状态才消费。需要额外的读依赖、严格的可见性和安全的地址生命周期，仍不能解决跨权限域的地址复用。不可变对象优先采用固定源和版本替换。

## 6　离散取数、批量提交和双注册

### 每一步如何生成合法的 READ

```mermaid
sequenceDiagram
    participant F as 推理框架
    participant A as A 进程
    participant B as B Worker
    participant N as UDMA
    participant G as GPU
    F->>A: open_snapshot
    A->>B: export_read_snapshot
    B-->>A: 受保护的段和对象绑定
    loop 每步每层有真实缺行时
        F->>A: page / role / row / slot
        A->>A: 查本地表并合并相邻源
        A->>N: post WR 链
        N-->>A: 本地槽可见，批量回收完成项
        A->>G: RangeMap + H2D 或映射读取
        G-->>F: 热槽就绪
        G-->>A: 消费完成，释放槽
    end
    A->>B: 关闭授权
```

图中省略未授权对象、失败和后台续期。UDMA 完成与 GPU 可用之间仍要执行平台规定的同步。

1. 先判 HBM 和持有有效借读的 A 端热数据。只处理剩余行。相同源对应多个目的时读一次，记录扇出。SGE 分散写会依次消耗源字节，不会自动广播。
2. 对 C4 页，以逻辑行 `p` 求 `page, i = divmod(p, 64)`。先按 `page, layer, role` 查对象。源段基址加对象偏移，再加 `576*i` 取 576 B value，加 `36864 + 8*i` 取 8 B scale。末尾 64 B 为 padding。仅取有效行，所有加法检查溢出和授权范围。
3. 按节点、队列、授权、分配及版本分组。合并相邻或重叠的远端范围。每个剩余区间生成一条 READ，段边界、最大消息长度和本地 SGE 上限可能要求再拆。紧凑接收只需一个连续本地槽。源连续而本地有多个空洞时，按字节流次序生成多个目的 SGE。
4. `RangeMap` 记录 `(object_version, source_offset, length, slab_offset)`。逻辑偏移 `u` 在覆盖区间内的实际地址为 `slab_base + slab_offset + u - source_offset`。只向算子提供完整覆盖并已验证的片段。目标热槽和 attention 索引仍由框架的 `slot, slot_epoch` 驱动。
5. 当前按 WR 深度、CQ 容量、目标槽大小和超时限制批量。未来扩展多队列时还应按 SQ 可用基础块和当前层截止时间限制批量。独立队列分开 post。小批量优先单队列，大批按字节和队列负载分配。每队列优先一个提交者，复用描述符和本地槽。按 NUMA 放置任务和内存，单独测量自旋时间、唤醒和队列等待。

下例展示描述符装配，假设地址、长度和注册句柄已核对，`out` 连续可容纳 96 B，两个区间属于同一读授权。生产代码须保存完成上下文并处理返回值。

```c
urma_sge_t src[2] = {
    {.addr = remote,        .len = 64, .tseg = imported},
    {.addr = remote + 4096, .len = 32, .tseg = imported},
};
urma_sge_t dst[2] = {
    {.addr = out,      .len = 64, .tseg = local},
    {.addr = out + 64, .len = 32, .tseg = local},
};
urma_jfs_wr_t wr[2] = {0};
for (int i = 0; i < 2; ++i) {
    wr[i].opcode = URMA_OPC_READ;
    wr[i].tjetty = peer;
    wr[i].rw.src = (urma_sg_t){.sge = &src[i], .num_sge = 1};
    wr[i].rw.dst = (urma_sg_t){.sge = &dst[i], .num_sge = 1};
    wr[i].flag.bs.complete_enable = 1;
    wr[i].user_ctx = ids[i];
}
wr[0].next = &wr[1];
urma_jfs_wr_t *bad = NULL;
urma_status_t rc = urma_post_jetty_send_wr(jetty, wr, &bad);
```

**完成与错误处理**　首版每 WR 请求完成，按批 poll JFC，用 `user_ctx` 关联队列、批次和区间，允许乱序。正常路径合并 doorbell 和软件完成通知。一次 poll 取多项仍可能产生每 WR 一个 CQE。只有在确证该传输模式的顺序、错误报告、排空和资源回收语义后才试验减少 CQE。不能用最后一项成功推断其他队列或前序失败项均已完成。提交失败按 `bad_wr` 分离已接受前缀与未提交后缀，未知部分保留。超时和部分失败均阻止本步使用不完整热槽。重读使用独立目的区间，旧区间保留至确认排空。

### 目前哪些拷贝可以去掉

| 路径 | 当前行为 | 优化边界 |
|---|---|---|
| 本地整页借读命中 | 已映射且仍有租约的共享缓冲可复用 | 复用期间省本次 Get。共享内存映射本身不保证 CUDA 已注册 |
| 普通 packed | 本机命中仍需按范围拼装。B 走 URMA 时可聚合 WRITE 至 A Worker，再由 Worker 交付应用 | 单片可以转移所有权，多片可能另行复制。要按实测记录每一段，不能从 URMA 开关推断没有 CPU copy |
| [Lab 的 mapped 计划](../../hisparse_onload/packed_reads.py) | `_MappedPlan.packed` 存在时仍做主机拷贝。已在同一可映射缓存中的数据可走 `gather_mapped_cache` | 映射只解决 GPU 如何访问源，无法自动消除上游打包 |
| [整页双注册](../../hisparse_onload/host_cache.py) | 先分配 CUDA 页锁定内存池，再按 URMA context 注册同一内存。[现有入口](../../hisparse_onload/page_store.py#L1312) 按完整对象填槽。[exact 策略](../../hisparse_onload/bridge.py#L458) 跳过整页预取和新准入 | 现有两个开关不能组合出精准直填功能 |
| Lab 精准直填 | A 从已授权的 B 段 READ 到双注册的紧凑槽，或 B 收到计划后聚合 WRITE 到同一槽 | 减少 A Worker 的载荷转交和 CPU 再打包。READ 可进一步消除 B 的逐批应用处理。WRITE 需要传递每批计划 |

B 端只需要源数据可被 URMA 安全读取。A 端的同一片物理内存由 CUDA 和 URMA 共同使用，按上下文记录注册和映射，不逐步注册。UDMA 已成功完成、平台可见性条件满足后，再提交 H2D 加设备侧 scatter，或让 GPU 从映射内存读取选中行。GPU 消费完成后才重用本地槽。映射访问仍会使用主机至 GPU 链路，不能把“无额外 CPU payload copy”记成“无 PCIe 流量”。参见 [CUDA 映射主存要求](https://docs.nvidia.com/cuda/archive/12.6.3/cuda-c-programming-guide/index.html#mapped-memory)。

本方案以 DRAM 中转为范围。以往 B 向 A 的 GPU WRITE 或 B 从 A 的 GPU READ，均不能证明 A 发起 READ 能把本机 GPU 显存作为目的段。该方向还要独立证实设备注册、拓扑、数据可见性和故障排空，参见 [GPUDirect RDMA 的同步要求](https://docs.nvidia.com/cuda/archive/12.6.3/gpudirect-rdma/index.html#synchronization-and-memory-ordering)。

## 7　把字节放大与 WR 数同时纳入决策

[规划脚本](lab-read-plan.py) 在可信的 hisparse-lab `45fe4a1` 上校验 HS-023 输入摘要，复用 `model_cache` 和 512 槽的热区规则。第 2 步有 108 行分布在 28 页，共 63,072 B 有效 KV。假定 A 无额外 DRAM 命中，各页为独立受保护对象，每条源区间均未触及消息和注册边界。这里只统计源区间和载荷，不含线缆协议、重传、控制消息和硬件对齐流量。

| 取数策略 | 载荷 B | 载荷 / 有效 | A 发 READ 的连续源段数 | B 发 WRITE 的估算 WR 数 |
|---|---:|---:|---:|---:|
| 整页 | 1,048,320 | 16.621× | 28 | 28 |
| 现有 value、scale 分区，精确取数 | 63,072 | 1.000× | 184 | 31 |
| value 精确，scale 按页取最小覆盖区间 | 68,168 | 1.081× | 120 | 28 |
| 576 B 校验块对齐 | 78,336 | 1.242× | 118 | 28 |
| 假设 B 改成 584 B 行内交错 | 63,072 | 1.000× | 92 | 28 |

WRITE 列假定每个对象单独分组，B 是发送方，每 WR 最多 13 个本地源 SGE，A 为连续目的。实际要取本机设备、队列、操作类型和协议共同允许的上限，并加入 B 处理、命令和完成通知时间。READ 列也不等于 post 次数或 CQE 数。多条 WR 可一次提交。最后一行是布局实验，需要版本化存储格式、封页转换和 GPU 解包支持。

用两次采集的选区交替生成 128 步，最新行单列，累计 3,556 页次、14,134 行。精确取数共 8,254,256 B 和 23,975 个源段，合并 scale 后为 8,946,848 B 和 15,542 个源段。该轨迹属于合成回放。[原始计数](lab-read-plan.csv)不能用来声称带宽或 p99 已提升。

**决策规则**　先按权限、完整性与预算排除不合法的方案，再比较关键路径。第 2 步合并 scale 多读 5,096 B，少 64 条 READ，平均每少一条多读 79.6 B。若额外字节及解包的边际时间小于省掉的队列、提交及完成处理时间，合并有利。按相同并发、批量和队列实测，避免把每条 WR 都当作独占一次 RTT。只允许在同一授权范围、同一不可变版本且允许读空隙时合并，严格精确模式禁用跨空隙读取。

整页摘要只能验证已经取得的整页。若要求接收端独立验证，可用有可信根的块摘要并完整读取涉及的校验块，或为真实取数粒度预制摘要。仅提供整页摘要且必须端到端验证时回退整页。若允许在可信只读路径上只执行版本、权限、长度、完成状态和可见性检查，需要显式选择该策略，并另列未执行的内容校验。校验方式与读取粒度分别记录。

### 有预算的合并与实装结果

`--direct-policy exact` 为默认。仅合并相邻字节。`scale-span` 填充同页 scale 中选中首尾之间的空隙。`adaptive --overread-bps 500` 为每一批设置 5% 额外字节上限，分母是去重后的有效载荷。只枚举同页 scale 相邻选区之间的空隙，由小到大填充，预算不足时停止。若每填一个间隙可减少一个源段，这会在预算内去掉最多的间隙。WRITE 的实际 WR 数还与 SGE 包装边界有关。不同预算要在现场按 p99 和 CPU 比较，5% 是实验起点。

```mermaid
flowchart LR
    M["实际缺行"] --> U["按对象去重"]
    U --> I["value / scale 区间"]
    I --> F{"策略"}
    F -->|exact| E["相邻合并"]
    F -->|adaptive| S["小间隙优先"]
    F -->|scale-span| H["scale 首尾范围"]
    S --> C["紧凑偏移表"]
    E --> C
    H --> C
    C --> W["WR 链"]
    C --> G["GPU scatter"]
```

[12 组逐组证据](lab-direct-loopback.jsonl)使用 B089 的真实两个 Worker、etcd、原生 Python 绑定、TLS 连接、实际 C 批量提交和完成处理代码。仅在本机测试中以进程内 URMA fixture 复制字节并反序产生 CQE，GPU scatter、热槽以及 attention 使用 CPU 参考。参数为 `depth=64, chain=16, cq_batch=16, max_sge=13`。A、B 共处同一开发虚拟机。下表各行在 borrow 和 arena 各跑一次，第二轮重新建立双 Worker 后复测，归档计数相同。每个表格单元中斜线左侧为 READ，右侧为 WRITE。

| 策略 | 第 2 步字节 | 第 2 步 WR | 第 2 步 post | 128 步字节 | 128 步 WR | 128 步 post |
|---|---:|---:|---:|---:|---:|---:|
| exact | 63,072 | 184 / 15 | 12 / 1 | 8,254,256 | 23,975 / 1,907 | 1,583 / 162 |
| adaptive 5% | 66,120 | 128 / 10 | 8 / 1 | 8,645,928 | 16,810 / 1,385 | 1,127 / 162 |
| scale-span | 68,168 | 120 / 10 | 8 / 1 | 8,946,848 | 15,542 / 1,322 | 1,064 / 162 |

- 第 2 步 exact 的 184 个源段打包为 `ceil(184 / 13) = 15` 个 WRITE。上文 31 个是每页独立打包的估算。实装允许同一授权会话内不同本地对象的 SGE 共用一条 WRITE，只要 A 目的地址连续，且各源都仍有各自的物理保护。
- 128 步有效载荷相同，三种策略的载荷放大分别为 1.000×、1.047× 和 1.084×。相同轨迹整页冷读模型为 133,136,640 B、16.129×。这里比较的是计划或模拟传输载荷，不能据此推出真实端口过线字节或延迟收益。
- 新路径每组有 161 次非空取数。A 读阶段 SDK Get 均为 0。READ 取数阶段控制请求为 0，WRITE 为 161。初始授权、尾页更新和退出另计。每组 64 个历史版本加 32 个新增版本，B 首次累计检查 3,594,240 B。borrow 额外快照复制 0 B，arena 复制 3,594,240 B，另有槽清零。每批精确读仍会重复拉取跨步复用的数据。
- 所有组输出摘要相同，逐步比对热槽和 attention 通过。A 无整页副本，退出前先撤销绑定，两端检查每组 96 个版本、288 个键均无残留。日志的 `copies` 是 B 建快照的复制量，`sdk` 为读时段 A 端诊断记录的 SDK 读调用，`metrics` 与 `step2` 均不含增量写回。
- 两版 R9 SDK 各跑专项测试 157 项通过、4 项 CUDA 跳过。ARMv9/QEMU 在第 4 节四版头文件下通过端点权限、连接、生命周期、300 组生成计划和乱序、短完成、队列错误、部分接收、超时等模拟测试。CMake 以模拟 liburma 构建并通过 host_copy。主线 Worker 本机缓存的服务 ABI 不匹配，完整双 Worker 只测 B089。未执行真实硬件时延、带宽、CUDA 或故障后硬件撤权验收。

复现本机集成需预先建立测试专用的两个 loopback Worker。固定的 Lab、vLLM 和 SDK 提交见[现场任务](lab-direct-field.md)。测试使用临时证书，`lab_direct_loopback` 仅允许 loopback 地址。正式硬件入口拒绝加载带测试标记的动态库。

```bash
export HISPARSE_UMDK_INCLUDE_DIR="$UMDK/src/urma/lib/urma/core/include"
export HISPARSE_URMA_INCLUDE_DIR="$HISPARSE_UMDK_INCLUDE_DIR"
bash onload_tests/lab_urma_check.sh
"$PY" -m pytest -q -rs onload_tests/test_lab*.py \
  onload_tests/test_{exact_reads,scoped_reads,packed_reads,host_cache_transport,urma_owner}.py
"$PY" -B -m onload_tests.lab_direct_loopback --lab-root "$LAB" --vllm-root "$VLLM" \
  --config "$LOOPBACK_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID"
```


## 8　现场复核与验收

**先核对 UMDK**　记录实际加载的 `liburma`、provider、内核、固件、设备和传输模式的版本及构建标识。定位匹配的头文件和编码器。先在离线队列检查分支差异，再上只含合成数据的独立注册区。公共 API 不支持的输入只做离线分析。如厂商另有明确支持离散源的扩展，独立协商并用下列不同指纹验证。

| 测试 | 输入 | 正确结果 |
|---|---|---|
| 一条合法 READ | B 的 `[0,64)`、`[64,96)`、`[4096,4128)` 分别填 X、Y、Z。A 两槽间放哨兵。单源 96 B，两个本地目的 64 B 与 32 B | 两槽分别为 X 和 Y，空隙、尾部不变 |
| 两条合法 READ，一次 post | 第 1 条取 B 的 0 起 64 B，第 2 条取 4096 起 32 B，写入 A 连续槽 | 得到 X 和 Z。再交换源的提交次序并检查映射、各项状态和边界 |
| B 聚合 WRITE | B 两个本地源 X、Z，A 单目的 96 B | 同样得到 X 和 Z，同时测量 A 到 B 发送计划的时间 |
| 故障和并发读者 | 注入部分接收、乱序、通道失败、旧读者延迟、迁移、超时和重启 | 不读错行、不泄露其他对象、不提前复用地址、失败数据不进入 attention。新旧版本分别可追溯 |

**现场顺序**　先用 `lab_direct_probe` 检验真实段注册、离散字节及版本替换，再用 `lab_staged` 比较整页、packed、单边 READ 与聚合 WRITE。出现部分提交、可见性或隔离失败时停止对应组，按[现场任务](lab-direct-field.md)处理。

**验收指标**　分别报告准入、持续 decode、增量授权与退出。逐批对齐本地和远端 Get RPC、QueryMeta、源固定与注册次数、按需及实际字节、WR、WQEBB、post、doorbell、CQE、poll、空轮询、CPU 打包、GPU 等待与可用时刻。固定授权覆盖的热身后 READ 组要求逐层 Worker 读 RPC 为零、B 无逐批软件参与、A 无多余 CPU 载荷复制。增量授权、扩展和回退单列，不能从端到端总时延中扣掉。

按相同输入和资源交替复测已有 packed、整页双注册、A 精确 READ、A 合并 scale、B 聚合 WRITE。当前会话使用单队列，扫描每次 post 的 WR 数、在途深度和批量 poll。多队列留待后续独立实验。保留每种方案的正确性、p50/p95/p99、CPU 时间、固定内存峰值、稳态带宽和失败排空证据。涉及现场数据时只在获准范围内保存脱敏文本，不导出原始环境与二进制跟踪数据。
