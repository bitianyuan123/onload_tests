# HiSparse 跨框架接入与稀疏读取设计

> 本文记录前一阶段基线。R9 的精准读取、可信易失对象和 owner v2 以[读路径设计](r9-exact-reads.md)和[现场任务](r9-exact-field.md)为准。原有 strict 配置继续有效。

2026-12-19　·　R9 兼容分支　·　适用于 DataSystem B089、较新分支和 Mooncake 适配器

**建议保留页级发布、对象级寻址与保护。把分块校验、区间物化和设备行写入分开选择。** 先减少每步重复的目录操作和多余的整页物化，再用同一条缺行轨迹判断多发几段的成本。无需给每个 token 建独立对象，也无需为了记住 owner 在 A 留整页副本。

本报告分别标注上游已有能力、项目已实现路径、CPU 回放、待验证设计。A 是运行推理的节点，B 是持有历史 KV 的节点。staged 通过 A 的主机内存中转，RH2D 指从远端主机直接写入 A 的设备内存。`required` 是本项目的严格直通策略。对照实验还要排除显式允许的主机命中。

| 需要决策的问题 | 结论 | 最有用的证据 |
|---|---|---|
| 能否只装一个存储插件 | 可以做整页前缀复用。持续 decode 还需要驻留判断之后、attention 之前的缺行接口 | SGLang 两类扩展点、vLLM R9 源接口，见第 1、2 节 |
| 要不要把全部元数据放到本机 | 活跃请求保留逻辑页表，物理位置可过期，校验表应有单独的预算 | 第 3、6 节。每 10 GiB 的 576 B 行，逐行摘要原始空间约 569 MiB |
| 读放大是否已解决 | 能按区间读，整页仍是默认。要分别量化 A、B、链路和目标写入 | 第 4、5 节。相同 16 行，C4 连续与跨步选择可能分别物化 9,792 和 37,440 B |
| 先改哪一层 | 先测区间上限、批读、索引成本与位置提示。再按证据推进分层索引和跨层重叠 | 第 7 至 10 节。按路径、负载和内存上限选策略 |

## 1　社区已有接口与正在讨论的方向

按上述日期核对公开仓库和讨论。源码快照用于确认实际入口，合入记录用于判断交付状态，路线图和开放 PR 只代表方向。现场 wheel、分支和公开主线可能不同。

### SGLang

| 范围 | 公开证据和状态 | 适配决策 |
|---|---|---|
| 原生驻留 | [HiSparse 指南](https://github.com/sgl-project/sglang/blob/fc969a676cf88e76881a5c946bf4f62471d730d4/docs/docs/advanced_features/hisparse_guide.mdx#L7-L49)和 [HiSparseCoordinator](https://github.com/sgl-project/sglang/blob/fc969a676cf88e76881a5c946bf4f62471d730d4/python/sglang/srt/managers/hisparse_coordinator.py#L1583-L1636)有选择、共享计划、预取流与事件。[ModelRunner](https://github.com/sgl-project/sglang/blob/fc969a676cf88e76881a5c946bf4f62471d730d4/python/sglang/srt/model_executor/model_runner.py#L1260-L1283)直接创建协调器 | 沿用原生 TopK、LRU、槽分配、共享索引与回滚。未见可通用替换的远端缺行 provider 工厂 |
| 页池与前缀 | [#49473](https://github.com/sgl-project/sglang/pull/49473) 的 HiCache 缓冲数据面、[#40363](https://github.com/sgl-project/sglang/pull/40363) 的完成后异步批量写穿已合入。[存储 ABI](https://github.com/sgl-project/sglang/blob/fc969a676cf88e76881a5c946bf4f62471d730d4/python/sglang/srt/mem_cache/hicache_storage.py#L493-L578)和[动态工厂](https://github.com/sgl-project/sglang/blob/fc969a676cf88e76881a5c946bf4f62471d730d4/python/sglang/srt/mem_cache/storage/backend_factory.py#L115-L165)提供整页或池操作 | 通过 `batch_get/set_v1`、`batch_exists/get/set_v2` 适配已验证的池布局。整页 API 没有本次真实缺行与目的槽 |
| 后续规划 | [原路线图 #28874](https://github.com/sgl-project/sglang/issues/28874) 已关闭，清单未全部完成。[V2 #32314](https://github.com/sgl-project/sglang/pull/32314) 提议 HiCache 持有逻辑池和锁，[共享前缀 #50811](https://github.com/sgl-project/sglang/pull/50811) 仍开放。[#53712](https://github.com/sgl-project/sglang/issues/53712) 讨论经过主机与直达设备的加载、备份和等待时间 | 把逻辑分配权留给框架。按层传输与整页可见性分离。报告被拒绝的预取、用前淘汰、重复拉取与真正阻塞 attention 的时间 |
| 远端缺行 | [#56669 草案](https://github.com/sgl-project/sglang/pull/56669)和 [MORI #1187](https://github.com/ROCm/mori/pull/1187) 讨论共享索引 MLA 在首层提交后续层读取、到消费层才等待。草案有 eager、模型与本地备份限制 | 最适合讨论的切入点是缺行描述、提交、完成和取消。保留全量本地副本时，不能用该路径证明主机容量释放 |
| 硬件和表示 | [NPU RFC #45547](https://github.com/sgl-project/sglang/issues/45547)、[地址别名 #59067](https://github.com/sgl-project/sglang/pull/59067)、[槽代次 #56070](https://github.com/sgl-project/sglang/pull/56070)、[唯一 miss 重排 #56712](https://github.com/sgl-project/sglang/pull/56712)、[MXFP8 #59373](https://github.com/sgl-project/sglang/pull/59373) 提供讨论或候选实现 | 显式传编码、地址空间和代次。相同行宽可能有不同的 scale 表示。按源排序后必须保留反向目的映射 |

### DataSystem

公开资料可确认 [KV 池与推理实践](https://www.openeuler.org/zh/blog/20260226-openYuanrong_04/20260226-openYuanrong_04.html)、[vLLM-Ascend 接入讨论](https://github.com/vllm-project/vllm-ascend/issues/7649)、[多路 URMA](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/73f56d23e6694784bc7a2a4211f6aa5392297907)和[端口故障处理](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/37b2cb86e69b61eaec5a30af351dca15141e0ca5)。本次没有查到公开主线承诺交付的 HiSparse 缺行规范或时间表。以下差异会直接影响上游方案。

- B089 对应基线有 [KVClient.read](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1/python/yr/datasystem/kv_client.py#L564-L595)。[!2681](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/e4075947d59ddb653fc1b680cbf79105291a7798) 已删除公开偏移读入口。向社区提案前应说明新接口的版本保护、聚合与用例，先确认当时删除原因，避免依赖历史 ABI。
- [MGetH2D](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/e3a477dc6932fd01ba2de5a5b8c5894fe642f7d7/include/datasystem/kv_client.h#L256-L276) 有设备流和缓冲保活约束。[mget_h2d_from_multi_buffers](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/e3a477dc6932fd01ba2de5a5b8c5894fe642f7d7/python/yr/datasystem/hetero_client.py#L280-L326) 可为一键传入多个目的缓冲。目标散布无法表达同一源对象的多个离散偏移，HCCS 还有总长度约束。
- 项目的 `read_intervals`、`GetPacked`、`HiSparseStore` 和 owner 提示属于项目分支。[vLLM-Ascend 规划草案 #26546](https://github.com/vllm-project/vllm-ascend/issues/26546) 中的共享池和 D2RH 属于消费侧规划。D2RH 把设备数据送往远端主机，RH2D 的方向相反。

### Mooncake

- [Store 路线图](https://github.com/kvcache-ai/Mooncake/issues/1883)和[当前绑定](https://github.com/kvcache-ai/Mooncake/blob/f455d904a399222d8fee22cdade421d928858e49/mooncake-integration/store/store_py.cpp#L3995-L4072)支持通用区间读。`get_into_ranges` 按键组织多段，`prepare_get_into_ranges_snapshot` 准备复用句柄，`get_into_ranges_from_snapshot` 按快照读取。调用者负责有效的目标缓冲及范围。已有 API 足以承载页内稀疏选择。
- [#6064](https://github.com/kvcache-ai/Mooncake/issues/6064) 明确提到 vLLM-Ascend HiSparse。提议独立映射 Host 区、远端写 Host、NPU 用设备描述符在本地恢复稀疏行。目前处于 RFC 阶段。它适合主机槽复用和本地稀疏复制，无法直接证明 URMA 直写 GPU HBM 成立。
- [快照实现](https://github.com/kvcache-ai/Mooncake/blob/f455d904a399222d8fee22cdade421d928858e49/mooncake-integration/store/store_py.cpp#L636-L672)关联 Store 生命周期、租约刷新和互斥锁。[原生读取](https://github.com/kvcache-ai/Mooncake/blob/f455d904a399222d8fee22cdade421d928858e49/mooncake-store/src/real_client.cpp#L5608-L6097)仍可能涉及逐键查询及续租。[#6617](https://github.com/kvcache-ai/Mooncake/issues/6617) 和 [#6643](https://github.com/kvcache-ai/Mooncake/pull/6643) 正在讨论减少冷查、缩小锁范围和加速注册区查找。一次调用、一次目录 RPC、一次物理传输是三个不同的计数。
- [#6428](https://github.com/kvcache-ai/Mooncake/pull/6428) 已合入 owner 主动写的一部分能力。[GatherRead 规划器](https://github.com/kvcache-ai/Mooncake/blob/f455d904a399222d8fee22cdade421d928858e49/mooncake-store/src/gather_read.cpp#L137-L235) 按 owner 和目标缓冲分组，要求目标连续。常规自动触发需至少 256 个不连续源区段且总量至少 64 KiB，强制写有不同规则。[该服务路径](https://github.com/kvcache-ai/Mooncake/blob/f455d904a399222d8fee22cdade421d928858e49/mooncake-store/src/client_service.cpp#L4530-L4557) 有经典 RDMA 和 CPU 源限制。9,216 B 的小批不满足常规阈值，不能直接移植其阈值或据此认定通用 GET 支持直通。

## 2　架构边界与南北向适配

北向指推理框架交给共享库的页、缺行和写回语义。南向指共享库调用的存储、设备、内存注册及传输。目标是允许单独替换其中一项，同时保留原生调度和设备算子。

```mermaid
flowchart TB
    V[vLLM] --> R[Resolver]
    S[SGLang] --> R
    N[vLLM-Ascend] --> R
    V --> K[Prefix cache]
    S --> K
    K --> P[Manifest]
    P --> L[LogicalRef]
    R --> M[Missing rows]
    L --> T[PageTransfer]
    M --> T
    T --> Q[ReadPolicy]
    Q --> D[DataSystem]
    Q --> C[Mooncake]
    D --> A[Host lease]
    C --> A
    D --> B[Owner lease]
    C --> B
    A --> G[Gather H2D]
    B --> W[Direct WRITE]
    G --> H[HBM]
    W --> H
    H --> X[Attention]
```

图示为目标协作关系。任一条实际可用路径同时受框架入口、存储能力、设备绑定和完成语义约束。每次只由一个组件决定源对象的生命周期、一个组件分配目的槽。

| 接入层 | 本项目已完成 | 仍需解决 |
|---|---|---|
| [vLLM R9](residency-r9-design.md) | [HiSparseSource](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/source.py) 分离缺行、镜像、CoW、释放与失败。joint 联合发布，offloader 配合 MultiConnector 仅补 Indexer，取主 KV 与索引共同的连续前缀 | 联合发布仍依赖具体页池。offloader 需要本机主 KV 映射。混合缺行仍可能有 GPU→CPU 描述符，PIECEWISE 的 eager 边界仍执行外部调用，完整远端 CUDA Graph 未证实 |
| [SGLang 插件](../../hisparse_onload/framework_sglang.py) | HiCache 动态注册、rank 内整页、多池子集。DataSystem、Mooncake 同用 | 拒绝统一后缀、统一 chunk/span 和统一 pool plan、按头拆分、分片存储。应先编译 pool plan 到按角色的物理段，逐一验证覆盖与形状，未知布局继续拒绝 |
| [SGLang R8 缺行分支](https://github.com/bitianyuan123/sglang/blob/c50af1a2085ee5ed27703c6443196105215b6588/python/sglang/srt/managers/hisparse_datasystem.py#L750-L832) | 原生 resolver 之后按槽和源页分组，`gather_scoped` 只处理真正缺行 | CUDA DSA、连续 MLA、单索引池等限制。存在 `.tolist()` 同步，共享索引的后续层仍逐层处理。禁用 draft 和 CUDA Graph。与上游新增缓冲生命周期需重新对接 |
| [Ascend 桥接](r7-ascend-bridge.md) | 显式 worker 发布和绑定接口，原生 resolver、映射 Host 窗口、LMCache 页交换原型 | 仍依赖完整主机镜像。普通启动不会自动导入，eager 下才支持。NPU 真机、共享 MemFabric 池、直通和图执行均待验证 |
| [通用 SDK](../../hisparse_onload/session.py) | `PageSchema`、`admit_layers`、`MissingRows`、`ReadCapabilities` 和 `negotiate`。CPU/CUDA 可用共同会话接口。NPU 另走 `AscendPageSource` | 通用入口尚未贯穿每个原生插件。逻辑键、校验表、位置缓存与设备注册没有完整跨项目标准 |
| [DataSystem](r8-datasystem-native.md) | 两版项目分支有多区间、owner 提示、多 owner 有限并行及版本错误恢复 | 私有键格式进入 worker，原生 packed 只覆盖合格内存对象。通用不可变对象契约和混部协商待做 |
| [Mooncake](r8-mooncake.md) | 原生范围读、按键聚合、有界快照和注册缓冲。可以通过项目 provider 接入设备路径 | 快照刷新、跨进程删除、原生分配保活需要后端保证。[当前注册验证](mooncake-transports.md)不能证明任意版本的内部存储池都能直接导出或直写 GPU |

**判断**　架构已经有两端适配点。当前兼容范围适合做可选插件和小范围框架改动。任意框架、模型、存储和设备的组合还没有形成可互换的运行时。最需要收敛的是逻辑计划与设备行号的转换、不可变对象版本保护、异步完成与地址有效期。

### 接口协作与字段级 IPO

以下对应[共享会话](../../hisparse_onload/session.py)、[页布局](../../hisparse_onload/portable.py)、[读写实现](../../hisparse_onload/page_store.py)和[传输编排](../../hisparse_onload/bridge.py)。原生 vLLM 的 `MissRows`、SGLang 的计划与共享库的 `MissingRows` 通过适配器转换，字段不可直接互传。

| 调用与责任 | 输入 | 处理 | 输出交给谁 |
|---|---|---|---|
| `negotiate(transfer, device, require_*)` | 后端实例、设备、强制能力 | 检查快照、区间、持久化策略和严格直通条件 | `ReadCapabilities.backend/placement/route/intervals/window_bytes/owner_batch_limit` 约束计划。软件检查通过后仍须验证实际内存和设备 |
| `PageSchema.page_key(prefix)` | 模型摘要、TP、层、压缩倍率、角色、编码、形状、步长与段，累积前缀身份 | 序列化规范化，算存储布局指纹，结合前缀 | `hp1.…` 交目录。租户、缓存盐和模型版本需参与隔离。原生框架键要显式映射 |
| `admit_layers(transfer, layers, prefixes, …)` | 各层源与目的 schema、按序前缀 | 批量 `resolve_snapshot`，在任一必需层首个缺页处截断，`retain_group`，绑定每个角色的布局 | `layer → AdmittedPrefix`。内部页序号索引 `role → ObjectRef` 和 `(src,dst)`。跨 rank 共同长度须由集成方协调 |
| 原生驻留判断与源适配 | TopK、原生块表、热槽代次、共享索引组、有效长度 | 去除 padding、空块、命中和重复源，保留一源多目的。原生层负责选择受害槽和 attention 索引 | `MissingRows(page,role,pairs)` 中的 `pairs=(页内源行,目标行)`。vLLM 的物理源号含 null block，必须先查映射 |
| `AdmittedPrefix.gather` / `PageTransfer.gather_batch` | 缺行、按角色的目的缓冲、流、请求身份 | 绑定引用与布局，检查源/目标范围，编译字节段并分窗口 | `(ref,dst,src_layout,dst_layout,pairs)` 转为源区间和目的写入列表 |
| `acquire_read(s)` / `acquire_sparse_reads` | 对象引用或 `(ref,[(offset,length),…])` | 去重、预留窗口、取数、核对摘要与覆盖，失败清理 | 普通租约给 `view/release`，按整页偏移读。稀疏入口另附 `ranges`，交给地址映射和 `gather_rows` |
| `OwnerGatherService` | 受保护的目标、对象身份、分段、流与批号 | B 取本地可读视图，检查版本和目标，编译 WR 并跟踪完成 | 回执、完成字节、错误和可见性条件，交 A 校验后使用。设备分支不返回 A 的 Host 视图 |
| `mirror → PageTransfer.write` | 新生成行、逻辑写入位置、设备流 | 私有尾页或写窗口。封存后更新请求引用，全部角色就绪才发布 | `ObjectRef` 给请求页表，`manifest` 给下一次准入。未完成写入不能跨请求可见 |

```mermaid
classDiagram
    class PageSchema {
      model_digest
      layer
      shards
      page_key(prefix)
    }
    class AdmittedPrefix {
      reference(page,role)
      gather(misses,destinations)
    }
    class ObjectRef {
      key
      size
      digest
      chunk_bytes
      chunk_digests
    }
    class MissingRows {
      page
      role
      pairs
    }
    class PageTransfer {
      gather_batch(items)
      write()
    }
    class ReadLease {
      view
      release()
    }
    PageSchema ..> AdmittedPrefix : bind
    AdmittedPrefix --> ObjectRef : lookup
    AdmittedPrefix ..> MissingRows : consume
    AdmittedPrefix --> PageTransfer : dispatch
    PageTransfer ..> ReadLease : hold
    PageTransfer ..> ObjectRef : request
```

## 3　元数据管理范围与生命周期

### 六种不同的寿命

| 数据 | 粒度、权威位置 | 本地保留与失效 | 每步是否访问远端 |
|---|---|---|---|
| 前缀与逻辑身份 | 共享完整页及其必需角色。目录 manifest 为准 | 按请求持有页表，活跃引用可共享。页缺失、会话关闭或版本冲突时重建 | 正常 decode 不重复解析整条前缀 |
| 对象引用 | 每个不可变分片一份。`ObjectRef(key,size,digest,durable,op_id,chunk_bytes,chunk_digests)` | 请求用页和角色找到引用。内容或校验粒度变化产生新身份 | 逻辑查找本地完成。引用中没有远端地址、有效租约、固定 owner 或设备指针 |
| 校验索引 | 当前每对象分块 SHA-256 表，由引用绑定 | 当前随对象引用进入记录和 manifest，可能多处复制。建议分层按需读 | 当前有表时本地查。建议方案仅在索引分片未命中时批取 |
| 物理位置与版本 | 目录负责副本、owner、版本、资格 | A worker 的短期提示或 Mooncake 客户端快照。过期、迁移、删除、权限变化需重验 | 冷查、刷新、冲突可能访问目录。提示命中仍要向持有数据的一侧取数 |
| 读取保护与注册 | 单次读、内存区域、连接和注册代次 | 读租约覆盖取数至消费者完成。注销前排空关联任务，DMA 未决保留目的区 | 有实际远端读取就有访问与完成成本。不能以 TTL 取代保护 |
| 行坐标与活跃槽 | 每请求、层、步或共享索引组，框架权威 | 本地计算。模型、TP、层、角色、对象版本和槽代次共同确定可复用性 | 不按 token 查询远端目录。需要 CPU 发起的路径仍可能导出缺行计划 |

**一次 resolve 的精确含义。** `admit_layers` 对本次非空准入把所有本地层的候选键交给一次 `resolve_snapshot`。内部存在批量存在性检查、取 manifest、依赖加引用、持有后校验和分批上限。活跃表修订发生变化时还会重查。重调度、跨 worker 导入和新请求各自有准入。正常多步 decode 沿用已保留页表。B 端按键找引用、SDK 调 worker、worker 查目录和物理读保护是另外四个动作。

**跨请求共享。** 两个请求可以持有同一前缀的不同 `LogicalRef`。vLLM 的 `Page.users` 保护本进程共享页，CoW 构造新版本，`released_sources` 驱动块回收。`ReadLease` 保护当次可访问的字节，两者都不能代替分布式保活。SGLang 的 `req_to_token`、`req_to_host_pool`、`req_to_device_buffer` 由各自池管理，适配器不能把可回收的主机槽号当成全局对象键。Mooncake 适配器的删除互斥限定在本客户端，跨进程删除需要协调者或受控排空。

### 一次准入和多步 decode

```mermaid
sequenceDiagram
    participant F as Framework
    participant A as SDK A
    participant D as Directory
    participant B as Owner B
    participant G as GPU
    F->>A: admit(prefixes, schemas)
    A->>D: resolve + retain + validate
    D-->>A: manifests
    A-->>F: held prefix
    loop step × layer
        F->>G: TopK + residency
        G-->>F: slots + misses
        opt cold rows
            F->>A: page, role, pairs
            opt stale route
                A->>D: lookup / renew
            end
            A->>B: version + ranges
            alt staged
                B-->>A: compact bytes
                A->>G: gather_rows
            else RH2D
                B->>G: WRITE
                B-->>A: receipt
            end
            A-->>F: visible / error
        end
        break failed / unknown
            A->>F: invalidate + drain
        end
        F->>G: attention
        F->>A: mirror(new rows)
        opt sealed page
            A->>B: commit
            B-->>A: ObjectRef
            A-->>F: update mapping
        end
    end
    F->>A: drain + release
```

出现失败或未决完成时退出当前路径，屏蔽当步 attention，排空或隔离后再由框架处理。图中 A 合并表示本机 SDK 和可能参与的 worker。目录可在本地，B 也可由本机持有。镜像点随模型的 KV 更新 hook 变化，新行必须在下一次可能读取之前可见。`prefetch` 可选，实际前台可能直接 `acquire_reads`、取区间或设备批读。全命中跳过取数，私有尾页可先在本地吸收新行，异步封页要等提交成功再替换正式引用。镜像频率、物理写次数、对象提交次数和共享发布次数应单独统计。

- 整页写路径按 `begin_write → write_blocks → Completion.wait → commit → ObjectRef → 更新页表` 处理。预留不修改有效长度，写字节不发布 manifest。提交结果不确定时先查 `query_commit`，按协议恢复或中止，禁止发布半页。
- `publish` 只在页完整、依赖角色齐全且校验通过时开放共享。以页作为可见性边界仍然允许只迁移一层、校验一组行。缺少整页的任一必需角色就截断共享前缀。私有 decode 尾页默认不参与跨请求复用。
- 同一逻辑页可以有多个层、TP 或角色对象。框架 block 是分配单位，逻辑 page 是共享和匹配单位，object 是存储与租约单位。三者可由映射关联，不能假设总是 1∶1。


## 4　把读放大分解到正确的位置

### 同一个请求至少有五种字节数

统计范围固定为一个 decode 步、一个层、一个读取批次，最后对同口径的分子分母分别求和。去重键至少含租户、不可变对象版本、物理段坐标与时间范围。复用一份源数据写多个目标槽时，源和目的必须分开算。

| 指标 | 定义 | 主要原因与动作 |
|---|---|---|
| `U` 唯一冷源 | 消除 HBM、私有尾页、本机命中后，按对象对有用源段求并集 | 切分前记录。不要用已对齐到校验块的计数反推。`U=0` 单列命中请求，不计算比值 |
| `V` 校验覆盖 | `U` 按校验块边界扩展并取并集 | `V/U` 高时改校验块或重新排列数据。换传输协议不会自动降低它 |
| `P` 计划读量 | `V` 经合并、段数上限、缓存准入和整页回退后总量 | `P/V` 高时查最大段数、空隙和整页准入。记每次回退原因 |
| `M_A, M_B` 实际物化 | 每侧 SDK 实际取得的内容，含重复和安全重试 | 分别除以同批 `U`。明确读的层次。已有视图不等于 CPU 读过全部 cacheline，需另报校验与复制量 |
| `W, D` 传输和交付 | `W` 分开记投递、成功完成的应用载荷以及物理链路计数。`D` 是有效目标写入量 | `W/D` 评估交付，`D/U` 解释一源多目的。重传、头部、总线最小事务用端口计数另证 |
| `I, C` 元数据与控制 | 摘要表、manifest、位置缓存、租约常驻字节，以及批次描述符、查询、RPC、WR、CQE 的次数和 CPU 时间 | 报峰值与时间积分。将首次构建、共享复用、每次刷新分开，不能只优化物化量 |

R4 的旧计数器不能完整复原上述口径。以下按[原始复盘的分母](residency-r4-review-and-r5.md)逐项解释，避免把逻辑页体积写成总线性能。

| 现场记录 | 复算 | 对方案的含义 |
|---|---|---|
| staged 运行 4 | 37,330,944 / 13,264,384 = 2.81×。只看当时口径的冷行则为 37,330,944 / 2,695,424 = **13.85×** | 本地热缓存降低总体取数压力，剩下的冷页仍很稀疏。A worker 有副本，不能由此推导跨机字节 |
| staged 运行 16 | 316,633,088 / 26,507,264 = 11.95×。扣除旧页更新读取 78,643,200 B 后为 **8.98×** | 写新 token 引起的旧页读取单列。先控制私有尾页策略，再比较稀疏读 |
| required 运行 6 | 成功写入 31,166,464 / 31,166,464 = **1×**。触达对象逻辑体积 5,632,950,272 / 31,166,464 = **180.74×** | A 的目标载荷很紧凑。180.74× 是按访问次数累加的整对象体积比，缺少对应 B 侧读量，不能当实测 B 读放大 |
| required 运行 22 | 13,233,408 / 13,233,408 = **1×** | 即使 A 目标没有多写，B 的取数、校验、控制与完成等待仍可能主导。优先量 B 的真实路径 |

生命周期另计 prefill 建对象、摘要计算、发布、首次准入和最终回收。稳态只计多步 decode 的读、attention、追加行以及阻塞当步的封页等待。后台封页和清理的服务时间、积压和最终排空也要记录，防止把成本移出采样区间。

### 逻辑地址与紧凑物理地址

```mermaid
flowchart LR
    p[p] --> q[page / row]
    q --> x[role + ref]
    x --> s[segment]
    s --> o[src offset]
    o --> m[RangeMap]
    m --> a[view + offset]
    j[j] --> d[block / slot]
    d --> t[dst offset]
    t --> b[dst + offset]
    a --> g[gather]
    b --> g
    d --> i[attn_idx]
```

1. 先按模型把 token 位置映射为有效的物理 KV 行序号 `p`。若每页 64 个物理行，`(page,row)=divmod(p,64)`。压缩、滑窗、null block 和组内位置由框架映射。压缩倍率不为 1 时，64 行未必对应 64 个原始 token。
2. 以 `(layer,page,role)` 找 `ObjectRef`。每个物理段计算 `o=segment.offset+row×segment.stride`，取 `segment.length` 字节。一行可以有多个物理段，padding 不属于缺行有效载荷。
3. 全页直接用 `lease.view+o`。稀疏读取实际返回按起点排序的 `(s_i,n_i)`，若 `[o,o+len)` 被第 i 段覆盖，紧凑偏移为 `Σ(k<i)n_k + o − s_i`。用 [RangeMap.offset](../../hisparse_onload/sparse_reads.py) 验证。覆盖不足立即失败，不用原页偏移读取紧凑窗口。
4. 目标 `j` 由框架解析为设备块和槽，设备布局给出物理行与各段目标地址。attention 索引保持框架语义。重排只改变提交次序。重复源允许扇出，不同内容写重叠目标必须拒绝。

**例**　线性行宽 576 B，选 0、16、32、48。读回四段起点为 0、9,216、18,432、27,648。第 32 行在紧凑窗口的偏移为 1,152 B。物理页号和原始行号都未改变。若选择四行校验块，紧凑偏移改为 4,608 B，来自前两个区间各 2,304 B 的累加。

**布局约束**　C4 样例的 value 起点为 0、步长 576，scale 起点为 36,864、步长 8，尾部 padding 为 64 B。16 行有效字节为 16×(576+8)=9,344 B。只看 value 的 9,216 B 得出 4.0625×，连同 scale 则是 37,440 / 9,344 ≈ 4.007×。另一个 32× 样例是四个 73,728 B 的线性对象，各取两行 1,152 B。MHA 双平面要分别解析 K、V 的偏移和步长，不能用逻辑向量宽度推断物理跨度。

## 5　开发机回放与可立即验证的参数

本次新增[可复现脚本](read_cost_probe.py)和[完整 CSV](read_cost.csv)。使用真实 `put_batch → PageTransfer.gather_batch → 规划与校验 → 紧凑映射 → CPU gather`，底层为内存替身，分别模拟多轮和一次返回紧凑视图。每项对照独立构造的目标，检查未写字节、摘要表字节、物化量与窗口释放。**没有运行 URMA、真实 GPU、NPU 或端到端推理。** 模拟调用次数只用于核对分组，不可等同于 worker RPC。

### 同一页大小、不同局部性

64 行 × 576 B，共 36,864 B。每页四个有效行共 2,304 B。连续取 8、9、10、11，分散取 0、16、32、48。除整页基线外使用 `auto`，允许 8 段，边际成本设 0，模拟 packed。表中索引与提交记录均为每对象的字节。

| 写入时校验块 | 原始摘要 | Base64 表 | 提交记录合计 | 连续物化 | 分散物化 | 分散放大 |
|---|---:|---:|---:|---:|---:|---:|
| 无索引，整页 | 0 | 0 | 726 | 36,864 | 36,864 | 16× |
| 576 B，1 行 | 2,048 | 2,732 | 6,266 | 2,304 | 2,304 | 1× |
| 1,152 B，2 行 | 1,024 | 1,368 | 3,540 | 2,304 | 4,608 | 2× |
| 2,304 B，4 行 | 512 | 684 | 2,172 | 2,304 | 9,216 | 4× |
| 4,608 B，8 行 | 256 | 344 | 1,492 | 4,608 | 18,432 | 8× |

`write_record_bytes` 在本次默认配置下包括 intent 和 receipt 两份序列化记录，包含对象标识和表，未含 manifest、协议头或分配开销。记录长度随操作 ID 和回执模式变化。若沿用 576 B 初始块，`HISPARSE_CHUNK_INDEX_MAX_BPS=200` 得到 4 行块，`100` 得到 8 行块，`1` 容不下两个摘要时关闭分块。预算限制的是单表编码字节。

**局部性改变最优选择。** 这里对齐的四行连续访问，4 行校验与逐行校验的读取量相同，Base64 表从 2,732 B 降至 684 B。分散访问每读一次则多物化 6,912 B。连续但跨块边界时也会多读。调优要使用分布，单看 miss 数或 TopK 无法选块。

### 相同摘要表，调整区间上限

| 访问轨迹 | 策略 | 实际区间数 | 物化 B | 有用 B | 放大 |
|---|---|---:|---:|---:|---:|
| 16 个偶数行，线性 576 B | auto，上限 8 | 8 | 13,824 | 9,216 | 1.50× |
| 同上 | auto，上限 16 | 16 | 9,216 | 9,216 | 1.00× |
| C4 连续 16 行 | auto，上限 8 | 2 | 9,792 | 9,344 | 1.048× |
| C4 每隔 4 行取一行 | auto，上限 8 | 整页 | 37,440 | 9,344 | 4.007× |
| 同上 | auto，上限 16 | 16 | 11,520 | 9,344 | 1.233× |
| 同上 | auto，上限 32 | 17 | 9,792 | 9,344 | 1.048× |
| 四个线性对象各取两行 | page | 4 个整页 | 294,912 | 9,216 | 32.00× |
| 同上 | auto，1,152 B 块 | 8 | 9,216 | 9,216 | 1.00× |

C4 的 scale 和 padding 恰好落在最后一个 576 B 校验块内。上限 8 时补空隙的成本超过 65% 门槛，触发整页。允许 17 段后，16 个 value 段加一个校验块就够了。**优先做段数上限对照，无需改存量对象。** 额外段可能增加描述符、校验调用、WR 和 CQ 成本。packed 把四个分散行的模拟调用从 4 降到 1、SDK 二次整理从 2,304 B 降到 0，替身内部仍有拼接，不能据此宣称全链路零拷贝。

同一四页线性样例，576 B 与 1,152 B 块都物化 9,216 B，后者的四份 Base64 表从合计 21,856 B 减至 10,928 B。线性布局应首先对齐完整物理行。C4 等分段布局还需按平面分别建模。


## 6　选择校验粒度和元数据预算

### 写入时确定校验粒度，读取时确定覆盖范围

[当前实现](../../hisparse_onload/page_store.py)保留整对象摘要。写入时生成分块表，并把大小、整对象摘要、块长与表绑定到对象身份。每次区间读取必须覆盖完整校验块，最后一块按对象长度截断。无可信分块信息时，只有取得完整对象才能执行现有的整对象验证。

设对象长 `L`，校验块长 `c`，表中摘要数 `n=ceil(L/c)`。原始表占 `32n` 字节，编码为 `4×ceil(32n/3)` 字节。当前每对象最多 4,096 个摘要。`HISPARSE_SPARSE_CHUNK_BYTES` 默认为 0，即不建表。`HISPARSE_CHUNK_INDEX_MAX_BPS` 默认为 0，表示不额外限制编码比例。正预算以万分之一为单位，SDK 根据可放下的摘要数，将请求的块长按 2 的幂放大。预算过低会放弃索引。

| 10 GiB，按 36,864 B 对象等比例估算 | 原始表 MiB | 单份 Base64 表 MiB | 可接受的使用方式 |
|---|---:|---:|---|
| 1 行 | 568.9 | 758.9 | 极稀疏或高重复、校验确实在关键路径，且表能由多个请求共享 |
| 2 行 | 284.4 | 380.0 | 相邻行常共同命中，仍要限制分散读放大 |
| 4 行 | 142.2 | 190.0 | 对齐簇状访问的首选试验点 |
| 8 行 | 71.1 | 95.6 | 可用 DRAM 紧张且每次常读成片数据 |
| 整页 | 0 | 0 | 稠密、旧对象、无区间能力或一次性写后少读 |

这是单份摘要表的容量估算，忽略最后不足一页。数据集占用按**唯一不可变对象**计算，请求另算引用。表随对象记录、manifest 复制和在进程展开时，实际常驻量可能更高。容量决策还要计入 worker 副本、主机镜像、注册池、双缓冲、私有尾页、任务积压、解释器对象和隔离区。

**写入策略建议。** 对历史 trace 按层、编码、访问稀疏度和重用间隔分桶。对同一组 trace 离线重放候选块长，先排除超预算或破坏发布时延目标的方案，再比较生命周期成本。对于每个不可变对象，令 `N` 为预计跨请求冷读次数，细粒度优于粗粒度的条件是

```text
N × E[Tread(coarse) − Tread(fine)]
  > ΔTbuild + ΔTpublish + ΔTadmission + ΔTrefresh + ΔTreclaim
peak_host_bytes ≤ host_budget
```

左侧应采用用户可见的等待节省。额外拉取摘要表的等待只记一次，归入准入或首次读取。主机预算单独作硬约束。例中分散四行每次最多比四行块少物化 6,912 B，单份 Base64 表增加 2,048 B，默认两份提交记录增加 4,094 B。三者可能分属不同节点、操作和带宽，不能直接相减后宣称性能收益。已有对象可调整段数或读取更多校验块。想精确到更小的块，需重建可信索引并发布新版本或采用兼容的新校验格式。

### 本地只读元数据副本的可行边界

**已实现。** `HISPARSE_LIVE_MANIFEST_BYTES` 默认 0，可对受活跃持有保护的 manifest 做有界复用。`retain_group` 批量取得依赖引用并校验，批量上限仍然生效。DataSystem 提示和 Mooncake 快照减少定位开销，不要求 A 额外保留整页数据。

**建议增加的两级索引。** 先测索引是否挤压有效缓存。若确有压力，先把同版本的引用与摘要表在进程内共享，再考虑引入新格式。以 64 行页为例，单页的摘要索引往往只有几百至几千字节。逐页额外 RPC 可能得不偿失。

```mermaid
flowchart TB
    H[Active page table] --> K[Version + layout]
    K --> F[Inline digest]
    K --> I[Index directory]
    I --> C{Cached}
    C -->|yes| V[Verify blocks]
    C -->|no| B[Batch index fetch]
    B --> T[Check partition digest]
    T --> V
    V --> L[Read lease]
```

1. **第一级**保留本次活跃连续前缀的紧凑表。每层共享布局实例，每页保留对象身份、长度、校验版本、根摘要和索引定位。页 → 对象、层 → 角色编码用稠密数组或字典编码。地址、设备注册、到期时间不写入共享 manifest。
2. **第二级**只缓存被访问的索引分片。新格式把同一发布域内相邻小表合并成不可变索引分片，按对象记录表偏移、长度和受信摘要。大对象才再分表。第一级绑定索引格式、对象版本、页大小、块长和各分片摘要或其认证根。验证后才能使用，禁止把未校验的外部表当作完整性依据。
3. **构建与回收**先写数据和索引，再按现有事务规则发布引用二者的 manifest。活跃引用同时保护数据和索引。缺分片可回退经过整页校验的读取，摘要不符按完整性错误处理。旧读者无法理解新格式时使用隔离键空间或旧版 manifest，不能静默跳过校验。
4. **取数与淘汰**按租户、版本、分片号合并在途请求，消费者各自持有引用，最后一个退出后才允许取消。索引 I/O 与数据读在有受信边界时可以并行，验证成功前不可交给 attention。按真实字节和在途峰值限流，先淘汰无持有的冷表。命中低、首次访问等待高时保留内联表。
5. **不引入全局同步副本作为前置依赖。** 当多个 worker 在同一主机高频共享时，可再评估节点级只读表与代次快照。必须按租户隔离，支持增量安装、丢事件后快照重建、版本过期重查、权限撤销和读者退出。没有这些条件时，保留进程内共享与权威目录即可。

## 7　读取时的决策和时延模型

### R9 实际规则

[ReadPolicy 与 choose_ranges](../../hisparse_onload/sparse_reads.py)在 staged 消费侧以及[已接入的 B 端 owner 批读](../../hisparse_onload/registered_transport.py)使用。A 的环境变量不会自动传给 B。单对象设备 provider 是否使用同一策略须看实际实现。

```mermaid
flowchart TB
    M[Unique misses] --> H{Local hit}
    H -->|yes| G[Local gather]
    H -->|no| C{Verified ranges}
    C -->|no| P[Whole page]
    C -->|yes| A[Align + union]
    A --> L[Merge + cap]
    L --> E{Cost and window}
    E -->|pass| R[Read ranges]
    E -->|fail| P
    P --> V[Verify]
    R --> V
    V --> D[Map + deliver]
```

| 选项 | 默认与当前行为 |
|---|---|
| `HISPARSE_READ_POLICY` | `page/0` 默认整页。`sparse/1` 尽量按区间，仍受能力、准入、段数和窗口限制。`auto/2` 再比较估算成本 |
| `HISPARSE_READ_MAX_RANGES` | 默认 8。对齐并合并后仍超限，保留最大的若干空隙，其余补读。这个算法在每段等成本和固定段数时使总读取量最小 |
| `HISPARSE_READ_MERGE_GAP_BYTES` | 默认 0。auto 还与单段边际字节成本取较大值。相邻或相交区间本来就会合并 |
| `HISPARSE_READ_FIXED_COST_BYTES`、`HISPARSE_READ_RANGE_COST_BYTES`、`HISPARSE_READ_SGE_COST_BYTES` | 默认均为 0。非 packed 用 range 成本，packed 用 SGE 成本。参数单位为等价字节。不能直接填入纳秒数 |
| `HISPARSE_READ_MAX_PERCENT` | 默认 65。auto 比较 `P + fixed + (段数−1)×marginal` 与 `L×65%`。非 packed 多段另考虑临时拼接，auto 在 `2P>L` 时回退。窗口和后端上限仍独立约束 |
| `HISPARSE_PACKED_INTERVALS`、`HISPARSE_PACKED_REORDER`、`HISPARSE_SHARE_RANGES` | DataSystem 显式选 packed 时要求配套客户端与 worker。重排默认 1，按键跨计划共享默认 0。共享需同一不可变源和有效范围，受窗口、段数和预算约束，不填充未请求的空隙 |

整页策略、显式整页准入、缺少可信校验表或缺少后端支持，都会让读取回到整页。`sparse` 不能覆盖这些限制。把 `READ_POLICY` 从 page 改为 auto 不会给已写入的对象增加表。

### 建议扩展的成本模型

对相同的未命中源集合枚举少量候选，包括精确校验块、限制到不同区间数、按层或平面分组、整页不缓存、整页入缓存。仅在布局和硬件允许的情况下比较路径。严格 required 不允许切换到 staged。

```text
Tservice = queue + metadata + lease + source_read + verify
         + pack + post + transport + completion + visibility + scatter
Texposed = max(0, ready_time − consumer_need_time)
ΔTmerge  = gap_bytes / BW_effective + Δverify + Δcopy + Δqueue
           − saved_RPC − saved_WR − saved_CQE − saved_CPU
```

这里的服务时间分量用于分段记账。并行执行按依赖图求关键路径，多 owner 同轮近似取最慢组，分轮再累加。不能把重叠时间或各阶段 p99 相加。`ΔTmerge < 0` 才有合并收益，且合并后的读必须合法，不能把额外字节写进未授权的 HBM 槽。

- **估计边际成本。** 用相同对象、相同有效字节、相同命中状态，改变段数和目标连续性，量真实 API、RPC、WR、SGE、CQE、CPU 和排队变化。等价字节为 `BW_effective × 实际节省的边际秒数`。同一 packed 调用中减少一个 SGE 可能一个 WR 都省不下。消除一次完整 RPC 的收益不能摊给每一段。
- **算例。** 假设有效吞吐为 20 GB/s，跨过某个 WR 边界实测能省 0.1 μs，则上限约 2,000 B，再扣校验和复制。若只少一项描述符且省 0.01 μs，上限约 200 B。同一个 576 B 空隙在前者可补读、后者应保留。该数值仅演示单位换算。
- **先离线再在线。** 从实际分布得到 `(后端,路径,布局,对象大小,源段数,目的连续度,队列档位)` 的少量配置。运行期先查表，使用当前算法生成候选，跨 WR 上限时额外比较相邻段数。按批次采样，限频更新、留出滞回，避免每对象在线求解。样本不足沿用配置基线。
- **控制最坏情况。** 先按 owner、授权域、目的视图、流和 deadline 分组。目标不连续时保留多个 WR 或显式采用独立临时缓冲。不能因源连续就跨目的槽写空隙。队列饱和优先保证本步读，限制投机请求、窗口和注册区占用。


## 8　两种路径如何执行与恢复

### DataSystem 的目录、位置和区间读取

**已实现。** 项目 B089 `237c4e4f1` 与较新分支 `17619dc46` 都提供 `KVClient.read_intervals`。兼容模式按重复键分轮，启用 `set_packed_intervals(True)` 时，同一合格内存对象的有序、不重叠多段可以合并为一项。每键最多 256 段，多段批次最多 10,000 段、64 MiB。仅包含单段的批次可走普通读。旧 worker 不支持新功能时要显式处理。

```mermaid
flowchart LR
    A[Reader] --> W[Worker A]
    W --> C{Replica}
    C -->|hit| X[Local read]
    C -->|miss| H{Hint}
    H -->|miss| Q[QueryMeta]
    H -->|hit| B[FetchPacked]
    Q --> B
    B --> K{Version}
    K -->|stale once| Q
    K -->|valid| O[Owner read]
    O --> V[Verify]
    X --> V
```

1. 消费方已有 `ObjectRef` 仍可调用 A worker。`GetPacked` 优先查可用完整本地副本，再看有时限的 owner 提示。未命中按键批量查目录，按 owner 分组，成功后才记位置。一个 owner 的一组请求可含多个键，同键多段可共用一次定位和一份对应的源保护。跨分区、分批、重试仍会增加 RPC 和保护次数。
2. 只在提示命中且 B 明确拒绝旧版本时，对相应失效组强制重查一次。保留成功的组。权限失败、校验错误和不确定完成不得套用位置重试逻辑。多 owner 并行默认 1，`--packed_read_parallelism=2` 只对多个实际 owner 有意义。B089 还需启用已有 worker 批量线程池。
3. [位置提示实现](https://github.com/bitianyuan123/yuanrong-datasystem/blob/17619dc46dab5cbacba4949ad549d70225311b49/src/datasystem/worker/object_cache/interval_owner_hints.h#L32-L76)目前解析 `hs1.…m.data2.…` 私有键格式。上游改造应改为由服务端在成功不可变写入时记录对象版本、长度、可读范围能力及租户。worker 只接受受信元数据，旧键识别留在兼容层。提示命中也要按本次授权与版本重新验证。
4. [原有本机三 worker TCP 验证](r8-datasystem-native.md)中，首次四键冷查，之后 21 次提示命中，重建后仅刷新失效 owner 的两键。并行度 1→2 时，六轮 p99 的中位数为 7.059→5.765 ms，最差轮为 27.79→41.82 ms。结果支持继续测试，尚不足以提高默认并行度。只有 A 和一个 B 时，多端口不等于多 owner。

### Mooncake 的快照范围

[现有适配器](../../hisparse_onload/mooncake.py)按键合并，映射各段源偏移与目标偏移，保留原始调用顺序。`snapshot_keys=0` 默认关闭快照，`snapshot_cover_factor=1` 默认仅完全相同的键组。打开覆盖后，候选快照须包含本次所有键，额外键不会加入本次数据读取，但可能增加续租和锁竞争。`warm_ranges=True` 可用于支持该能力的 staged 会话。纯 required 要在实际读取的 B 预热。

| 原有本机 Mooncake 0.3.14 TCP 实验 | 关闭快照 | 精确键组 | 8 键覆盖 2 键 |
|---|---:|---:|---:|
| 轮换请求，acquire p99 μs | 801.99 | 665.36 | 432.94 |
| 固定请求，acquire p99 μs | 938.18 | 540.64 | 674.63 |

[历史实验](r8-mooncake.md)每组独立六轮，每轮 512 步，每步从两个对象取六段共 3,456 B。表格为逐轮 p99 中位数，不能跨轨迹比较绝对值。轮换时显式准备次数含预热由 544 降到 1，固定集合反而以精确组为优。建议先看每组键的复用距离、子集命中、临期比例、准备与锁等待，按请求或层分组。避免所有 worker 共享一个超大快照。已有位置信息时可按 owner 重排目标再反向映射，不单独为排序新增逐键查询。

### 三级缓存和两条数据路径

| 阶段 | staged | 严格 RH2D |
|---|---|---|
| 先判命中 | 框架 HBM、私有尾页、A 的有界 Host 页缓存，按需等在途填充 | 框架 HBM 命中免读。直通冷读不借 A 的 Host 命中。另开混合实验 |
| 取冷数据 | A 的 SDK 取整页或校验区间，映射紧凑窗口，目标逐行 H2D。支持的 Host provider 可把整页填入已注册槽 | B 在受保护的可读视图上取整页或区间，映射紧凑源，写入 A 的目标 HBM。B 的本地物化和校验仍需单独统计 |
| 缓存准入 | 已有 `HostPageCache` 整页准入。`RangeHistory` 仅限受支持的 staged + auto 且未建 Host 缓存的路径，按累计预算触发整读。不能据此保证 worker 副本一直驻留 | 一次直写不会顺便填充 A 的主机缓存。想保留 A 热页需单独安排填充、计入额外字节，或切换到允许本地命中的混合模式 |
| 目标保护 | 校验后映射，最后一个异步消费者完成后释放 | 授权目的视图与代次，校验 WR 完成及设备可见性，再交 attention。失败后不能直接改用 Host 覆盖仍可能被写的区间 |

**建议的准入规则。** 统计每页最近若干步的唯一行覆盖、复用距离、本地有效命中、排队和被淘汰页面的损失。若预计剩余生命内节省的多次远端读成本，大于额外整页填充、注册摊销、本地 H2D 和受害页损失，且内存预算有余，再考虑整页准入。重复少量热点行时先用区间读取或可选的有界校验块缓存。后者是待开发项，需记录版本和已验证覆盖，不能把部分块登记成完整副本。

建议的可选热度反馈按 `(tenant,object_version,layer,role)` 在本地聚合请求次数、真实冷读字节、唯一块位图、复用距离与消费前等待时间。批量、采样、限频提交到存储侧，供预取和放置参考。现有本地统计与提示没有形成统一的跨框架全局热度控制，尤其是存储端看不到被 HBM 消除的请求。丢失采样只影响优化，不影响一致性。

### 传输和未决状态

[项目 WR 规划](../../hisparse_onload/rail_plan.py)在目标连续、源 SGE 数与单 WR 长度允许时把非连续源放入一个 WR。目的有洞要拆 WR。可按目的区间切分大包、多连接并行，小包按请求选路。批量 post 可减少通知，批量 poll 可减少调用。是否减少硬件 doorbell 或生成的 CQE 必须用 provider 和端口证据核对，不能由 API 调用数推断。

```mermaid
stateDiagram-v2
    [*] --> Planned
    Planned --> Posted
    Planned --> Rejected
    Posted --> Completed
    Completed --> Visible
    Visible --> Consumed
    Consumed --> Released
    Posted --> Draining
    Draining --> FailedDrained
    Draining --> Quarantined
    Quarantined --> FailedDrained : proven drain
    Rejected --> Released
    FailedDrained --> Released
```

这是统一完成契约的设计状态。未投递可按模式和剩余时间重选路径。多轨乱序完成按请求、代次、轨和 WR 标识核账。任一轨失败都屏蔽本次结果，记录已完成范围。只有确认排空后才允许重新规划。超时或完成不明时继续保护源租约、目的区和注册，直到有可证明的排空或按现场隔离流程恢复。设备可见性失败也须屏蔽消费。队列释放、CQ 完成与设备可见是不同事件。

## 9　可向社区提交的最小接口与实施顺序

以下是**拟议接口**。名称用于说明参数和责任，不能按现成 API 调用。优先用已有扩展点，保持原生路径可独立启用。硬件地址、设备流、传输句柄只在本地有效。

```text
Framework
  submit(misses, dst_region, stream, deadline) -> ticket
  wait_visible(ticket, consumer_stream)       -> ready | failed | unknown
  cancel(ticket)                              -> not_posted | draining
  release(ticket)                             -> drained | retained

Store
  acquire_many(scope, [{object, version, ranges[]}], deadline)
    -> [{identity, version, coverage[], view, lease, status}]
  release_many(leases)                        -> released | retained

Transport
  bind(region, access, generation)            -> binding
  post(binding, src_segments, dst_spans, epoch) -> completion
  drain(completion)                           -> completed_spans | unknown
```

| 边界 | 最少字段与不变量 | 实现归属 |
|---|---|---|
| `misses` | 请求代次、层或索引组、页、角色、有效长度、源行、目的槽、槽代次。只复用共享索引计划，每层重新绑定对象与布局 | 原生 resolver 生成，适配器做坐标转换。保持一个 plan 的所有权，避免重复导出 CPU |
| `object/version/ranges` | 授权域内对象身份、服务端版本或等价不可变身份、长度、有序半开区间。重复请求按一份保护合并，返回覆盖与原始项映射 | Store 接受批量，同一保护期内不得混读不同副本版本。SDK 保留算法和校验策略 |
| `dst_region` | 内存类型、地址空间、Host 与设备别名、设备号、容量、注册代次、授权范围 | 框架持有槽，后端验证地址与可见性，不把裸指针放入持久目录。跨进程只传受限导出句柄 |
| `ticket` | 提交 ID、拥有者、流依赖、版本与目标代次、已完成范围、终态、资源持有者 | 成功后才发布就绪，取消不等于排空。错误时使相关计划失效并交框架回滚或重算 |

**建议的共享索引流水。** 首层产出真实 miss，按受信共享组只导出一次逻辑计划。对后续层分别绑定源版本、目的区域与流，最多提前一层开始，实际并发深度受读窗口、队列和持有量限制。消费层在最后依赖点等待。若层间 TopK、有效长度、目标槽或依赖不同，则重新解析。请求取消时先停止新投递，再排空后续层并释放。远端 I/O 及依赖主机的校验留在图外，设备侧固定地址和有效计数可单独捕获。没有稳定外部事件与错误传播前不能宣称完整图回放。

### 可借鉴的开源经验

| 参考 | 可直接借鉴 | 需要针对 HiSparse 调整的地方 |
|---|---|---|
| [RocksDB MultiGet](https://github.com/meta/rocksdb/wiki/MultiGet-Performance) | 一批键共享查找、按共同资源分组、流水处理独立 I/O | owner、授权和目的视图是新边界。保护逻辑键的顺序和错误映射 |
| [RocksDB 分区索引](https://github.com/meta/rocksdb/wiki/Partitioned-Index-Filters) | 小型上层常驻、下层按需读取和缓存 | 需对不可变对象、分片摘要和发布事务建立绑定，测新增索引往返 |
| [Apache Arrow CacheOptions](https://github.com/apache/arrow/blob/298b42e3b08fa84e685eb3172adb5ce9f69eb38a/cpp/src/arrow/io/caching.cc#L46-L105) | 用网络延迟和带宽估计值得合并的空隙 | 对已在一次调用内的区间，应使用实际减少的边际提交与通知开销 |
| [LMCache StorageManager](https://github.com/LMCache/LMCache/blob/5d2c55ca3093a2d786b22d0e8aca85193d1e55cb/lmcache/v1/distributed/storage_manager.py#L414-L682) | 区分提交、查询、读取结果、消费结束与放弃预取 | 需要再绑定本步真实缺行、槽代次、设备可见和部分失败隔离 |
| [NIXL 预制描述符](https://github.com/ai-dynamo/nixl/blob/8f1e6d8fb10e6bbda6be0aff3973edd6f6bbfa99/src/api/cpp/nixl.h#L196-L423) | 长期注册和预制区域列表，逐步按索引生成传输请求 | 持久对象身份、原生租约和设备注册分开失效，取消后仍要确认终态 |
| Mooncake 区间与快照、SGLang 共享计划 | 多区间合并提交，按访问集合复用元数据，在消费点才等待 | 每层对象独立校验。限制快照覆盖和并发，不能扩大访问授权 |

### 可并行的修改包

| 负责方 | 第一批可独立交付的工作 | 接口验收 |
|---|---|---|
| 框架 | SGLang 先补 HiCache 统一池布局测试，再在原生缺行点加可选提交和等待。vLLM 对齐现有源接口，将联合发布与读源能力分开。Ascend 先消除全量 Host 号与物理镜像的硬绑定 | 关闭插件与原生结果一致。全命中无外部读取，相同请求多层结果逐字节一致，取消后无旧目标可见 |
| SDK 与算子 | 先调现有段数限制和读策略，按版本共享索引，增加统一的原始冷源计数和阶段计时。按证据引入校验表分片与异步票据 | 覆盖紧凑地址、分段布局、扇出、填槽代次、混合命中、窗口上限和校验失败 |
| DataSystem | 先提出版本化多区间读 RFC，复用现有目录与副本锁，移除通用 worker 解析业务键的要求。B089 保留兼容层 | 多键多 owner、同一对象多段、过期刷新、拒绝越权、旧版能力探测、超时隔离 |
| Mooncake / 传输 | 优先沿用公开 ranges/snapshot，补快照锁与续租观测。后端导出源内存前验证分配保活、注册代次和排空 | 双客户端、跨租约暂停、部分目标、低并发和饱和、单轨与多轨故障均有独立证据 |


## 10　验证、性能对照与发布建议

### 本次开发机验证

基线为 [onload_tests 419045a2](https://github.com/bitianyuan123/onload_tests/tree/419045a2ea7fc5f8a69b3c10261538f7b3f906d0)、[vLLM 2f339416](https://github.com/bitianyuan123/vllm/tree/2f33941603bd79ea542be621f704d76238fe2533)、[DataSystem B089](https://github.com/bitianyuan123/yuanrong-datasystem/tree/237c4e4f1326d73244fd0c43fdfb779ce9b5e6da) 与[较新 DataSystem](https://github.com/bitianyuan123/yuanrong-datasystem/tree/17619dc46dab5cbacba4949ad549d70225311b49)。SGLang 项目分支按 [R8 固定版本](residency-r8-field.md)核对。此次只增加设计、可复现的读量探针和结果，未切换现场验收代码或运行默认值。

| 验证 | 结果 | 能证明的边界 |
|---|---|---|
| 共享库、B089 与较新分支的 Python 页协议分别加载 | 每份 134 项，三份 CSV 逐字节一致。共享库文件与较新 SDK 文件一致 | 规划、索引构造、字节结果、CPU 搬移和窗口释放一致。这里未启动 DataSystem 原生 worker |
| 16 个相关测试文件，Python 3.13 CPU | 186 项通过，75 个子测试通过，5 项跳过 | 两项需要 CUDA，三项真实 Mooncake 需要独立运行环境，子测试不与主测试累加 |
| 另用 Python 3.11、Mooncake 0.3.14 客户端和配套临时 master、回环 TCP | 上述 3 项真实存储测试全部通过 | 双客户端、快照子集跨租约刷新、真实 Store 加模拟 URMA/CUDA。没有真实跨机及硬件性能结论 |

在 R9 仓库根目录执行。使用下载包时将 `AUDIT` 设为解压目录，`DS_B089` 与 `DS_NEW` 分别指向两棵可信源码树。脚本通过文件路径加载各自 Python 协议，不混用 DataSystem 原生动态库。

```bash
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
AUDIT=${AUDIT:-docs/compat}
work=$(mktemp -d)
python3 -B "$AUDIT/read_cost_probe.py" > "$work/shared.csv"
cmp "$AUDIT/read_cost.csv" "$work/shared.csv"
for tree in "$DS_B089" "$DS_NEW"; do
  python3 -B "$AUDIT/read_cost_probe.py" \
    --sdk-file "$tree/python/yr/datasystem/hisparse.py" > "$work/replay.csv" || exit 1
  cmp "$work/shared.csv" "$work/replay.csv" || exit 1
done
sha256sum "$work/shared.csv"
```

预期 SHA-256 为 `b242072099e157165a364b0306db3cf7e103230add55c8bee53930b0d73a181d`。CSV 每行的 `index_bytes/base64_bytes/record_bytes` 按本用例全部对象合计。`intervals=0` 表示走整页入口。`simulated_calls` 为内存替身报告的 API 轮数。`sdk_copy` 仅含 SDK 计量的拼接字节。

```bash
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python3 -B -m pytest -p no:cacheprovider -q -rs \
  onload_tests/test_{session,portable,portable_onload_probe,host_cache,registered_transport}.py \
  onload_tests/test_{sparse_reads,sparse_probe,packed_reads,packed_interval_probe,packed_owner_probe}.py \
  onload_tests/test_{owner_gather,owner_metadata,owner_hint_recovery,mooncake,mooncake_snapshots,mooncake_transport}.py

# 在配套的 Mooncake Python 环境中，指向临时 master 可执行文件
MOONCAKE_TEST_MASTER="$MASTER_BIN" python3 -B -m unittest -v -k test_real_ \
  onload_tests.test_portable_onload_probe onload_tests.test_mooncake_snapshots \
  onload_tests.test_mooncake_transport
```

### 现场优先顺序

遵循[现场基线和归档边界](residency-r8-field.md)以及 [R9 兼容验收](residency-r9-field.md)。先做下面的最小配对，得到可重复信号再扩展矩阵。每轮保留代码版本、配置、输入与输出摘要、随机种子、轨迹和失败样本。

| 顺序 | 固定条件与变量 | 必须保留的证据 |
|---|---|---|
| 1　正确性和路由 | 同轨迹对比 HBM、原生 pinned、A 本地存储、B 远端 staged、B 远端 required。先单轨，再验证多轨。混合缓存单列 | 全量参考输出、行、scale、槽旁哨兵、命中不写和空批。证明后端位置、A 是否有副本、是否实际经由 B 及是否回退 |
| 2　区间上限 | 同一批已经建表的对象，固定校验块和缓存。C4 连续与跨步、四页线性、MHA 双平面。上限 8、16、32。先测零成本，再按实测校准 | `U,V,P,M_A,M_B,W,D`、源和目标段、整页回退原因、每侧校验字节、WR、SGE、CQ 批、控制 CPU、消费前等待 |
| 3　元数据 | 独立命名空间重写无表、1、2、4、8 行等效块。固定数据策略再比较 DS 提示关闭/开启、Mooncake 快照关闭/精确/有限超集。固定/轮换/突发+跨租约暂停 | 首次建表、写记录与发布、准入和刷新开销、实际 QueryMeta 和续租、峰值 RSS、索引与受保护对象数、重用距离 |
| 4　并发与流水 | 同一数据量，单/双端口，单/多连接，单/多 owner 独立对照。调整批量、深度和提前层数。设备负载和线程绑定固定 | 队列等待、空轮询、唤醒、post、完成、可见性、打包、A/B CPU、每口有效流量。无物理口计数则只报告逻辑轨 |
| 5　容量与业务 | 单请求 KV 1、10 GiB 及更大可行规模，固定 A DRAM 总上限。batch 1/4/8/16 量力扩展，miss 0/1/4/16/稠密，热点、均匀、漂移、长尾。对照降低本地并发与远端高并发 | 真实可容纳请求数、排队、吞吐、拒绝率、同一到达流下端到端 p99、TTFT/TPOT。只有 replay 时明确为代理量，单层搬移测试不能换算成模型 TTFT |
| 6　故障 | 对象迁移或同键重建、跨请求回收、过期提示、错误摘要、短读、窗口不足、取消、乱序完成和单路失败 | 无错误结果可见、无提前复用、无二次提交未决目标。验收已排空与隔离中两种状态 |

**计时和接受标准。** 分层计 admission、plan D2H、查找/续租、锁、SDK、源校验、打包、传输、完成、设备可见、消费前等待、attention、尾页写与封存。CPU 共用单机单调时钟，GPU 用流事件，跨节点按请求与批号关联，未经同步的两机时间戳不直接相减。全量 HBM 也出现慢层时同步看 GPU 执行、CPU 提交间隙、抢占、频率和后台任务。计时轮关重采样，另开诊断轮使用可用的 perf、SPE、BPF 或 ftrace，记录采集开销。

建议在相同轨迹上交替顺序、每组至少六轮独立重复。每轮尽量收集至少 10,000 个有效层样本，另按步和请求报告各自样本数。用成对轮次和按请求或时间块的置信区间判断，模型规模不足时仅报告原始结果和不确定性。先满足正确性与内存上限，再选择暴露等待或目标业务 p99 改善、吞吐和 CPU 未超预设预算的配置。在独立保留轨迹上复验，结果不稳就保留默认并记录反例。

**建议第一轮只改变两个读侧因素。** 在现有具备校验表的对象上分开测试段数上限和位置复用。C4 跨步优先试 16 与 32，固定工作集优先试精确快照，轮换工作集再试小范围覆盖。若数据量下降但 p99 上升，先核对额外 WR、锁、排队和校验成本。若元数据已占明显内存或准入预算，再建设分层索引。只有证据显示预取能缩短消费等待且未推高常驻内存，才扩大异步深度。
