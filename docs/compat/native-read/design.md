# HiSparse 从 DataSystem 原生内存池取回缺行

本文对应 `codex/hisparse-native-read` 系列分支。先读本页，再看[版本、测试证据与限制](README.md)和[现场验收任务](field.md)。旧版独立进程的性能数字只用于提出假设。

## 1. 需求和架构判断

一张卡可以同时容纳多个请求的热行，整段历史却可能超过本机 DRAM。目标是在 Worker B 保存不可变 KV 页，让 A 只为实际缺行、写入尾页和有界复用区付出本机内存。要求同一步补齐、相同请求可读新行、其他请求只能复用已发布的完整前缀。先测资源占用与正确性，再比较相同负载的时延和 CPU。

过去的 C4 实验把 DS 接口不具备的源固定、地址导出、端点握手和释放放进独立 owner 服务，A 上由测试运行库处理队列、组包和完成。issuer 是提交工作的角色，历史版本中可能是进程内线程，不能凭名字多算一个进程。该结构影响故障恢复、权限、资源账本和计时归因。新部署只需要已有的 DS 集群、推理进程以及进程内 SDK。配置键 `owner` 仍表示存放对象的 B Worker。测试驱动只在回放时替代调用方。

### 全景和用例

```mermaid
flowchart TB
  R[连续 decode] --> F[框架驻留管理]
  V[轨迹回放] -.-> P[框架页适配器]
  F --> P
  P --> T[PageTransfer]
  T --> S[HiSparseStore / KVClient]
  S -->|worker| A[A Worker]
  S -->|client| C[进程内 URMA]
  A -->|冷键| M[DS 目录]
  A -->|BIND / RELEASE| B[B Worker]
  S -->|直接授权 / 写回| B
  B --> K[(不可变 KV 页)]
  K -->|READ| W[A 共享窗口]
  K -->|READ| D[Client 接收池]
  A -.-> W
  C -.-> D
  W --> G[CUDA gather]
  D --> G
  G --> H[HBM 热槽]
  H --> F
```

| 使用者 | 操作 | 必须满足 | 可见结果 |
|---|---|---|---|
| 调度器、前缀缓存 | 分配逻辑块，解析已有前缀 | 模型、层、分片、布局、角色与代次兼容 | 已确认的公共页及请求私有页表 |
| 执行器 | 逐层解析驻留，镜像新增行，补真实缺行 | 不重用仍被引用的槽，失败即阻止消费 | 当步 attention 能读取的物理行 |
| Worker A 或 Client | 申请物理租约并发起 READ | B 原页已提交且不可变，传输实例匹配，区间合法 | 同一批次连续的本地只读视图 |
| Worker B | 限额、保留、释放 | 认证、版本、对象大小、来源与授权范围一致 | 原页在途不被覆盖或复用 |
| 运维人员 | 关闭、回退和故障隔离 | 确认最后一笔 DMA 和 GPU 消费完成 | 新会话可重新绑定，未确认资源保持隔离 |

### 调整前后和侵入性

| 层 | 原生保证或历史问题 | 本轮代码处置 | 仍需验证或改造 |
|---|---|---|---|
| vLLM | 原生 host pool 有真实地址，外部逻辑块可能只有占位张量。旧的广播视图不能作为连续物理后备注册 | `vllm/v1/hisparse/source.py` 定义 `HiSparseSourceProvider`，`open_source_pool` 只在引擎初始化时选择内置 pages 或已安装的 `vllm.hisparse_sources`。绑定层保留逻辑编号，外部后备不进入 host 注册列表 | 调度器仍需知道逻辑容量。无跨 Worker 的容量预留协议。第三方 provider 不能宣称联合前缀兼容。保留图策略限制 |
| SGLang | ModelRunner 知道具体存储类型会增加耦合。逻辑主机编号与物理槽不能混用 | `coordinator_factory` 选择协调器，`DataSystemPageSource` 封装页读写，协调器维护 `req_to_token / req_to_host_pool / req_to_device_buffer`。销毁时先排空写、请求和缓存 | 支持范围受连续 MLA、DSA 和 eager 约束。新适配不等于自动支持全部 HiCache 组合 |
| 共享运行库 | 旧通用构建混入测试 issuer、端点和 GPU 实验。默认运行库反向加载实验缓存 | 默认 CMake 不编入 Lab 服务，`RangeCache` 移入独立模块，C4 写基页由旧测试显式注入。原生模式拒绝旧 Lab 环境覆盖。生产导入不使用源码替换 | 仓库仍保留历史实验文件与部分旧计数名。发布 wheel 仍需单独审核内容 |
| DS Client | 普通 Get 无法表达跨批复用的物理授权 | SDK/pybind 增加可选接口，C++ `ObjectClientImpl` 负责会话和提交。普通调用默认 off，无集中注册服务 | 持久化、任意路由、跨信任域不在本版本承诺范围内。协议、ABI 与 SDK 必须配套 |
| DS Worker | 普通 Buffer 释放只反映本地用户。SDK 无权独自固定远端内存 | 在已认证的 Get 和 Worker 间 BatchGetObjectRemote 中增加可选控制字段。两类申请共用 B 的 `Exports`，A 返回 DS 原生带锁头的共享内存 | 这是必要的服务端改造。整段导入扩大权限，异常失联后自动撤销和安全回收仍未闭环 |
| Lab | 历史 owner 及专用运行库改变生产路径 | 新脚本只产生输入、调用已安装接口、验证、采样。移除 owner 启动命令，拒绝加载旧数据面模块。旧基线可以在原提交独立复现 | 测的是实际框架页适配器。完整模型、调度、attention、TP、真实请求长尾另验 |

工厂查找、依赖注入、模块校验均在初始化执行。运行时继续承担注册身份检查、地址校验、完成和释放。Worker 每个读批仍有一次本机 Get，Client 免去这次调用但扩大了授权边界。用相同配置的 off 组回归，避免把“理论上无额外开销”当成结论。

## 2. 实现思路

### 语义与粒度

- **逻辑对象**。共享前缀的 manifest 按页、角色和代次引用对象。`resolve` 在前缀准入或显式重新解析时工作，没有公共前缀可以零次。返回的 `ObjectRef` 包括键、大小、摘要、操作标识等，不含可永久访问的远端地址。请求页表本地更新，无逐 token 的目录对象。
- **物理授权**。首次读取或轮换后按不同键绑定，Worker 模式只有冷键需要查询目录。Client 模式以已明确放置的 B 为直接目标。B 保留 `ShmUnit` 和读保护。同一不可变快照可以被多请求读取，逻辑引用、物理授权和每批输出分别计数。删除目录项不等于现有物理授权已释放。
- **数据粒度**。对象是页，读取单位是字节区间。一个请求可以有多个页，每页多个区间，跨请求合批只在同一 SDK 读取会话内成立。默认原生策略 exact。整页模式用来对照。分段校验模式可能扩大实际读取范围，单独标注。
- **三级驻留**。HBM 的热行和位置由框架决定。本地 DRAM 的接收窗口按需分配，CUDA 注册复用只保存映射。可选 `HISPARSE_RANGE_CACHE_BYTES` 另存已消费字节并按差集补齐，会产生 CPU 组装和额外常驻数据。它和原池映射互斥。B 持有已提交的原页。该版本没有把 GPU 命中事件全面反馈给 DS，也没有完整的全局热度淘汰器。

```mermaid
classDiagram
  class HiSparseSourceProvider {
    +bind_layer(host_cache)
    +check()
    +stats()
    +close()
  }
  class PageSourcePool
  class SourceLayer {
    +mirror(tensors,runs)
    +prepare_misses(plan)
    +gather(target,pairs)
  }
  class DataSystemPageSource {
    +new_request(id)
    +append(state,start,rows,tensors)
    +gather(requests,plan,layer)
  }
  class PageTransfer {
    +for_store(scope)
    +gather_batch(items)
    +write(...)
  }
  class HiSparseStore {
    +acquire_scoped_sparse_reads(items)
    +native_read_stats()
    +release_native_reads()
  }
  class KVClient {
    +native_read_intervals(mode,intervals)
  }
  class Session {
    +bindings
    +peers
    +quarantine
  }
  class Exports {
    +Apply(...)
  }
  HiSparseSourceProvider <|.. PageSourcePool
  PageSourcePool *-- SourceLayer
  SourceLayer --> PageTransfer
  DataSystemPageSource --> PageTransfer
  PageTransfer --> HiSparseStore
  HiSparseStore --> KVClient
  KVClient --> Session
  Session ..> Exports : bind / release
```

### 页、行和地址换算

```text
逻辑位置 p  → (page, i) = divmod(p, 64)
              → 本层页表[page] → ObjectRef.key → grant
              → (offset, length) = (segment.start + i × stride, width)
远端地址     = seg_va + seg_data_offset + offset
紧凑窗口     = [区间 0][区间 1]…   地址 = view + 对应区间前缀和 + 段内偏移
热槽编号 j  → (block, slot) → target + block × block_stride + segment.start + slot × stride
              → 完成后才允许 attention 使用原计划中的目标槽
```

| 布局 | 物理组成 | 示例 |
|---|---|---|
| C4 协议探针 | 64×576 B value，64×8 B scale，64 B 末尾填充，共 37,440 B | 行 37 的 value 偏移 21,312，scale 偏移 37,160。选中 584 B 读入紧凑窗口偏移 0 与 576 |
| 框架回放 | 64×584 B 线性，37,376 B，无额外填充 | 行 37 偏移 21,608。不能用这一结果证明双平面、C4、不同 TP 或非连续张量的性能 |
| Host 代理窗口 | `mmap_base + shm_offset + metadata_size` 后开始存储紧凑结果 | DS 的锁头始终保留。只读 1 B 也按对应 Worker 的 metadata_size 分配，锁头不会覆盖数据 |
| 进程内窗口 | 进程级传输池分配 BufferHandle | 持有窗口到最后一次读取完成，映射保护对象保留到 CUDA 注销 |

读放大按相同采样区间的 `Δnative.bytes / Σselected_bytes` 计算。包括本地缓存命中的分母可使比例小于 1，需同时报告仅对网络缺行的比值、去重和缓存命中。示例只读 1 行时整页与有效载荷之比为 37,440 / 584 ≈ 64.11。不能把 37,440 B 页与其他布局的有效载荷直接混算。


## 3. 实现设计

### A Worker 代理

```mermaid
sequenceDiagram
  participant F as 框架
  participant K as A SDK
  participant A as A Worker
  participant M as DS 目录
  participant B as B Worker
  participant U as URMA
  F->>K: refs + ranges
  K->>A: Get(READ, session, counts, offsets, sizes)
  opt 首次或新增键
    A->>M: QueryMeta(cold, skip_add_location, require_complete)
    M-->>A: key, version, size, address
    A->>B: BatchGetObjectRemote(BIND)
    B-->>A: grants + session
  end
  A->>A: allocate SHM(header + sum(length))
  A->>U: READ B segments into A SHM
  U-->>A: all WR completed
  A-->>K: fd, mmap_size, offset, metadata_size, shm_id
  K-->>F: ReadLease.view + ranges
  F->>F: CUDA gather + Completion.wait
  F->>K: lease.release()
  opt 根关闭或达到授权预算
    K->>A: CLOSE
    A->>B: RELEASE per peer
    B-->>A: ack
    A-->>K: ack
  end
```

一次 Get 可以跨请求和对象。A 按冷键批量查 Master，按 B 的地址分组绑定，按输出顺序处理同源连续批。不同源交错时可能有多个提交组。A 不为紧凑窗口登记完整副本。首次映射可能还需获取 fd，DS 仍维护 SHM 引用，不应将 SDK 的 Get 计数当成全部系统调用次数。A 端每批分配 SHM，尚无跨进程共享提交环。

### DS Client 直读

```mermaid
sequenceDiagram
  participant F as 框架
  participant K as SDK 内部 C++
  participant B as B Worker
  participant U as URMA
  F->>K: native_read_intervals(client, intervals)
  opt 冷键
    K->>B: Get(BIND, session, keys)
    B->>B: auth / Pin / quota
    B-->>K: version, size, instance, segment
  end
  K->>K: check registration, ranges, local pool
  K->>U: chained READ
  opt 缺段且没有 WR 在途或已投递
    K->>B: DS 原生握手刷新
    B-->>K: 同一实例的段信息
    K->>U: retry once
  end
  U-->>K: CQEs and DMA fence
  K-->>F: compact windows
  F->>F: gather and wait
  F->>K: release views
  K->>B: RELEASE on close or rotation
```

两条路线共用 `UrmaReadRanges`。绑定在热路径命中时，直读可以省去每批数据 Get。SDK 仍执行本地注册上下文检查、范围解析、池分配、提交和等待。`rpc_calls` 不含 DS 后台心跳、底层重试和刷新。直读只支持显式 B 端点，不能用它遍历任意 Worker 托管的对象。Client 目前仅验证主连接。

### 多步 decode 与写回

```mermaid
flowchart TD
  A[准入与可选前缀 resolve] --> B[请求页表]
  B --> C[step / layer]
  C --> D[生成本层新增 KV]
  D --> E[镜像或私有尾页追加]
  E --> F[驻留解析]
  F -->|全部命中| I[验证热槽可用]
  F -->|真实缺行| G[按 scope 与目标合批]
  G --> H[acquire / gather / wait]
  H -->|成功| I
  H -->|未确认| X[隔离并终止该次消费]
  I --> J[attention]
  J -->|下一层或下一步| C
  J -->|结束| K[排空封页和读写]
  K --> L[关闭请求、映射和授权]
```

此图表达可见性的先后约束。具体模型的镜像可能由独立 stream 提交。当前行可以直接在设备消费。需要回读它时，先保证私有尾页已可见或等待对应写入完成。Lab 用预先构造的计划和字节检查替代模型计算。

1. 准入解析是可选的应用操作。每步每层做驻留判断，命中不申请冷页。`prefetch` 只是一种提前执行策略，常用入口是 `acquire_reads` 或 `acquire_scoped_sparse_reads`。GPU 计划通过框架 exporter 导出，SGLang 可选 `IndexerQueue`。依然可能等待计数或事件。
2. vLLM 的 mirror 将设备行映射到逻辑块，别名仍有 `Page.users` 时按写时复制处理。更新有效位的前提是本地尾页已写完或新对象的提交已确认。旧视图在消费和引用释放后回收。SGLang 的 append 更新本请求页和长度，协调器负责外层映射。
3. 普通写入为 `begin_write → write_blocks → Completion.wait → commit → ObjectRef → 替换页表`。前两步只预留和写窗口。提交失败要查询原操作是否成功并核对完整引用，不能用一条成功日志推断整组可见。异步封页允许继续读本机已完成尾页，只有确认后才能安装远端引用。跨请求可见另需 manifest 发布。
4. 新读协议未修改发布协议。写回和前缀共享仍依赖既有 SDK 的确认、作用域和释放。尤其不能把 BIND 当作发布、把源页 pin 当作续租完整会话，或者在本地尾页确认前返回可跨请求共享的引用。

### 字段级 IPO 与协作

| 调用者 → 接收者 | 输入 | 处理 | 输出交给谁 |
|---|---|---|---|
| vLLM Worker → `SourceLayer.prepare_misses` | `MissRows`、请求和状态索引 | 按导出策略压缩真实缺行，验证可读行 | `SourceLayer.gather(destination,pairs)` 的源行、目标行 |
| SGLang → `export_miss_plan` | `sources,targets,counts,slots,columns` | 有效列过滤或索引队列 | `DataSystemPageSource.gather(requests,plan,layer)` 的 `(slot,source,target)` |
| 页适配器 → `gather_scoped` | `(transfer,request_id,(ref,dst,src_layout,dst_layout,pairs))` | 按相容会话分组，检查目标冲突，提取各段 | `scope,ref,ranges` 和原始目标计划 |
| `PageTransfer` → `HiSparseStore` | 对象、选定区间与读取策略 | 校验代次，按区间并集预留窗口，按限额切分，可选缓存先扣除命中 | `(ref.key,offset,length)` 列表 |
| `KVClient.native_read_intervals` → pybind | `mode, intervals, trusted` | 检查模式及非负边界，按键组装原生参数并保留原序索引 | `ObjectClientImpl::ReadNativeIntervals` 的有序键和字节区间 |
| SDK → A 或 B | `NativeReadRequestPb.operation/session`，原 Get 的键和每键区间数 | `READ` 在 A 代理，`BIND` 在 B 固定。只接受回显相同 session 的响应 | `NativeReadReplyPb` 计数和按序 grants 或单个 SHM 描述符 |
| A → B | 签名的批请求、对象键、目录版本、长度、A 实例 | `ApplyPeerReadLease` 与直接申请共用 `Exports::Apply`。B 对照本机对象、读保护和预算 | `grant.urma_info / version / size / instance_id` |
| `native_read::Execute` → URMA | 绑定、区间、目标起点和容量 | 越界、代次、目标总长检查，形成 `NativeReadSpan`，规划每条链 | 每条 WR 的源段、源地址、目标地址、长度、完成键 |
| 传输 → SDK | `bytes,wrs,completed,drained` | 检查已完成 WR 和总量，ARM64 读可见性屏障，按键切视图 | `NativeReadPage`、只读 buffer、`ReadLease.ranges` |
| SDK → CUDA | `shm_region()` 的 base、length、offset、mapping guard，加区间映射和目标地址 | `ReadMappings` 按对齐区域注册并缓存，`hisparse_copy_registered` 按绝对源地址 gather。未要求强制注册时可走普通拷贝 | 完成后归还借用；注册缓存仅淘汰无用户区 |
| 根会话 → DS | `release_native_reads()` | 检查仍在途的用户，注销 CUDA，发送 CLOSE 或 RELEASE | 释放确认后清本地绑定，保留累计计数 |

`NativeReadRequestPb` 是现有 Get / BatchGetObjectRemote 的可选消息。`session` 使用新生成的 16 字节标识，服务端结合客户端身份和租户，或对端传输实例区分。它不替代 DS 认证。旧节点没有对应确认时返回错误，部署时统一升级，不依赖旧节点忽略未知字段。


## 4. 详细设计和工程约束

### 生命周期

```mermaid
stateDiagram-v2
  [*] --> Empty
  Empty --> Bound: BIND ack
  Bound --> InFlight: validate and post
  InFlight --> Bound: all CQEs + barrier
  InFlight --> Bound: zero posted, refresh once
  InFlight --> Quarantine: missing completion
  Bound --> Closing: rotate or close
  Closing --> Empty: release ack
  Closing --> Closing: ack lost, retry close
  Quarantine --> [*]: external drain and endpoint teardown
```

- **B 对象**。`native_read_exports.h` 的 `Exports` 以角色、认证主体或 Worker 实例、会话标识分组。重复 BIND 对相同代次返回原授权，变更则拒绝。`packed::Pin` 校验本机可读、长度、完整性和 memory-only 写模式，持有原分配及读锁。授权表不持有另一份页内容。A Worker 代理和直接 Client 导出共用该 Worker 的额度。
- **读会话**。`common/object_cache/native_read.h` 把绑定、对端子会话、计数和异常目标放在 Session 中。每个会话用互斥锁串行控制提交和释放，避免关停和提交交叉。多请求靠一次合批降低锁频率。不同会话可并行。SDK 注册身份或租户改变时拒绝复用。B089 还会拒绝备用节点切换。
- **窗口**。代理通过 `AllocateMemoryForObject` 初始化元数据头。按原始地址取得 arena，再偏移到数据首字节发起 READ。成功后进入 DS 的 `memoryRefTable_`。SDK 用逐项减法校验 `offset + metadata_size + data_size ≤ mmap_size`，再走 `SetShmObjectBuffer`。直读通过 `UrmaManager::GetMemoryBufferHandle` 取得进程池的子区。释放本批输出不撤销其他批次仍可用的源授权。
- **关停**。确认所有流、future 和借用已经结束，再释放映射及远端会话。显式关闭允许幂等重试。客户端异常退出、重注册或遗失授权确认可使 B 继续持有源页。没有将 TTL 视为 DMA 栅栏。生产化前需把失联会话接入端点撤销、设备排空和可观测回收流程，验证崩溃恢复和长时间额度稳定性。
- **异常**。部分提交也要等待已受理前缀。完成数不明时保留目的窗口、阻止重入和释放，不触发普通 Get 覆盖原目标。错误不能把部分热槽标记成可读。若只能确认软件超时，应隔离测试域，按设备规范确认旧连接与 DMA 已失效再回收。进程退出本身不构成远端撤权证明。

### 合批和提交

1. `BuildPackedRead` 要求同键连续、区间有序不重叠。单次最多 10,000 个区间、单键 256 个、64 MiB，并同时受 SDK 窗口和 DS 批量上限限制。相邻的精确区间可合并，绝不为减少 WR 而擅自填补空洞。
2. `common/rdma/native_read_plan.h` 只把同段、源和目标都相邻的传输合并，受设备最大长度约束。原生 READ 使用每 WR 一个源、一个目标 SGE，离散源通过多 WR 链提交。这里描述的是本实现选择，不能从它推出所有 UMDK 设备对多 SGE 的限制。
3. `DS_NATIVE_READ_CHAIN` 默认 32，范围 1–32。一条链可以共用一次提交，完成仍按 WR 跟踪。每轮先投递各路再等完成，避免串行等待放大。`DS_NATIVE_READ_STRIPE_BYTES` 默认 16 KiB，小批轮转，大批按输出流字节分片。Worker 采用 DS 已配置的主路或多路。传输计数可证明逻辑路数，不能证明物理端口均衡。
4. 需要跨链或跨路的段预检在首次提交前完成，避免第 33 条 WR 缺段时前 32 条已写入。`K_URMA_NEED_CONNECT` 只在零投递且已排空时允许一次原生刷新。Client 刷新校验目标、Worker 版本和实例。不同实例不可沿用旧授权。
5. `PostNativeReads / WaitNativeReads` 复用 DS 完成管理，pybind 调用释放 GIL。CPU 不新增永久忙轮询线程。ARM64 在已确认设备完成后执行 `dmb oshld`。它不能替代 CQE、设备一致性和 CUDA 流完成。等候时长、NUMA 和线程绑定需按现场实际 CPU 与网卡拓扑评估。

### 配置、预算和性能归因

| 位置 | 设置 | 生效范围和成本 |
|---|---|---|
| A、B Worker | `native_read_pool_mb`，默认 0 | B 按原对象字节计费，每次独立授权重复计费，最多 2²⁰ 个绑定。A 的代理表最多 4096 会话。与 DS 共享池容量分别核算 |
| B Worker | `native_read_trusted_client`，默认 false | 允许直接 Client 申请原池授权。普通服务保持关闭。软件范围检查无法把整段访问变成硬件逐页授权 |
| SDK | `native_read_mode=off/worker/client` | 默认 off。client 另需 `native_read_trusted=true`，两端显式地址不同。直读要求固定显式目标 |
| SDK | `DS_NATIVE_READ_WINDOW_KEYS`，默认 32768 | 仅在新增键超过预算时关闭全部旧绑定再开新会话。设置过小会重复绑定，过大可能先耗尽 B 的字节预算 |
| 进程 | `fast_transport_mem_size` | 两个 KVClient 参数相等，默认 256 MiB。独立于 `window_bytes`，进程内共享底层管理器 |
| 运行库 | `HISPARSE_DS_MAP_BYTES / HISPARSE_MAX_PINNED_BYTES` | CUDA 映射缓存与整个运行库锁页上限，按页对齐的子区计费。`HISPARSE_DS_MAP_REQUIRED=1` 禁止期望映射时回退 |
| 运行库 | `HISPARSE_RANGE_CACHE_BYTES` | 限定已需求字节复用容量，默认 0。仅适合 standard、data3、exact。与映射、整页缓存分开评价 |
| 运行库 | `HISPARSE_PRIVATE_TAIL_BYTES / HISPARSE_ASYNC_SEAL_DEPTH` | 新行在私有尾页可见，封页成功后切换引用。相同写回语义下比较排空在内的总时延 |

例如 4096 个 37,440 B 页约占 146.25 MiB 授权额度。四个独立会话即约 585 MiB。服务端配额应覆盖当前工作集和并发，不为全体请求无限预留。即便 A 未保存整页，B 的长租约也会影响淘汰。若 `rotations` 和 `bind_ns` 一起升高，先分离授权预算、访问局部性和页回收，再考虑按键分批撤销。不能通过放大本机 DRAM 掩盖读路径成本。

### 上游拆分和性能边界

1. 先提交框架 provider、逻辑容量与物理注册分离、生命周期钩子和默认路径回归。扩展点对齐调度、索引器和模型已有语义。拒绝不兼容配置比扩大未经验证的模型支持更重要。
2. DS 先审查通用只读区间、不可变代次、会话作用域与完成栅栏，再独立审查 URMA。当前实现复用原有的 data2/data3 键格式和 Get 入口，尚有业务耦合。上游长期接口宜显式传对象不可变属性、版本和权限，逐步消除服务端对键格式的识别。
3. 默认优先考虑 Worker 代理。只有测得本机代理成本显著且能隔离端点时再评估直读。生产推广需要来源权限收窄、故障后可证明的回收、跟随上游拓扑准入及混版能力协商。若本机 Get 成为主要开销，可用原生 SHM 请求队列、批量完成和事件唤醒继续实验，需保留认证、背压和断连清理。
4. 保留多请求合批、精确区间、CUDA 映射、可选本地复用、尾页、异步封存及索引导出。历史专用 owner、跨进程私有控制协议、与其绑定的 GPU mailbox/常驻 issuer、独立 WRITE 目标环未接入新路径。没有声称移植旧版所有收益、彻底消除 D2H 同步、实现原生全图捕获或批量单 CQE。未来若需队列消费，应在框架与 DS SDK 之间约定缓冲所有权、完成票据和取消接口。
