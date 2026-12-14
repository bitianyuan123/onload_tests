# HiSparse on DataSystem · 全景设计

读路径可在消费端增加比 GPU 热槽大、比全量活跃 KV 小的 pinned 缓存。A worker 的对象副本和推理进程的就绪页分别计量；完整 KV 的发布与持久化仍由 DataSystem 负责。[架构、API 与验收](compat/hisparse-host-cache.md)

长上下文并发时，即使 GPU 只保存热门 KV 行，每个推理节点仍可能因为保存所有活动请求的历史 KV 而耗尽本机 DRAM。阶段一把历史页放在 DataSystem 管理的 host 池。计算节点只保留受预算约束的写入缓冲、读取窗口和 GPU 热槽。一次预取猜错可以推迟当前层，但每个有效 top-k 位置仍须参与本层 attention。

[在一个页面看架构、场景时序、对象关系和接口表](hisparse-onload-on-datasystem-架构与场景图册.html) · [按开发职责选文档](README.md)

<a id="panorama"></a>

## 数据在哪里，谁决定何时可以使用

读一页远端 KV 要跨两条链路。远端 worker 先经 host URMA 把对象送到计算节点的本地 DRAM。推理进程取得该版本的读租约、绑定本地内存后，搬运插件经 PCIe 把选中的行写到 HBM。写回沿相反方向进行，本机 D2H 完成、池 owner 确认和持久后端确认分别发生在不同位置。

```mermaid
flowchart TB
  subgraph C["控制面 · 谁决定取哪些行、哪些字节可读"]
    direction LR
    F["推理框架<br/>L1 驻留 / L2 请求编排"]
    W["DataSystem 客户端与 worker<br/>L3 放置 / L5 清单"]
    B["进程内设备绑定器<br/>L4 设备与访问范围"]
    X["搬运插件<br/>L4 GatherRows / WriteBlocks"]
    F -. "对象读写" .-> W
    W -. "物理租约" .-> B
    B -. "Binding" .-> X
    F -. "传行计划，取 Completion" .-> X
  end
  subgraph D["数据面 · 远端缺页时的实际读路径"]
    direction LR
    S["L5 持久后端"]
    R["池 worker<br/>owner DRAM"]
    H["本机 worker<br/>有界 DRAM"]
    G["GPU<br/>HBM 热槽"]
    A["L0 稀疏 attention"]
    S -->|按需恢复| R
    R -->|URMA 按对象| H
    H -->|PCIe 按需搬行| G
    G -->|全部就绪| A
  end
  C ~~~ D
  classDef framework fill:#e8f3fa,stroke:#457692,color:#12384a
  classDef pool fill:#e8f4ee,stroke:#4a7a66,color:#1b4536
  classDef op fill:#f9efd9,stroke:#9b782f,color:#533e16
  class F,G,A framework
  class W,B,S,R,H pool
  class X op
```

**三个可以在故障日志中区分的时刻。** 目录发布清单后，新请求才可发现完整前缀。客户端固定并绑定具体分配后，设备才可读取该区间。搬运成功且对计算流可见后，框架才向 attention 发布热槽。一个请求可以持有前缀清单而不占用它的全部本地内存。

L1 管驻留工作集，L2 编排请求，L3 管池容量与放置，L4 提供传输，L5 管对象、目录和持久化。设备搬运核运行在 L0，实现 L4 的搬运接口。DataSystem 自身的 *L2 cache* 指它的二级存储。[六层参考模型](llm-kvcache-architecture.html#s14)

<a id="modules"></a>

## 模块怎样配合

| 组件与运行位置 | 谁调用，传入什么 | 持有的状态、返回结果和使用者 |
|---|---|---|
| 请求调度与前缀适配器 · 框架进程 | 准入时接收 token、模型版本、mask、租户和分片要求，向 DataSystem 查候选清单 | 保活最长连续完整前缀，恢复所需 indexer 等状态，把可跳算长度交给调度器 |
| 驻留管理与 indexer · 框架执行进程/GPU | 每层接收真实 top-k、请求页表和热槽身份，先查 HBM | 保留热命中的原生下标，记录待取行、目的槽和原选择位置。计算流在全部有效行可用后消费 |
| 目录与池 worker · DataSystem 服务进程 | 接收写入意图、确认等级、版本查询和物化请求 | 选择持有权威副本的 worker（owner），管理对象、清单、预算、收据和恢复。向框架返回逐项结果及版本引用 |
| 绑定器 · 推理进程内的 DataSystem 客户端 | 用读写租约、设备上下文和方向校验区间 | 交付本次设备可用的映射或有界 staging，持有至末次访问排空。worker 无需理解 GPU 地址 |
| 搬运插件 · 推理进程和设备流 | 框架传入绑定、两端布局、源行或写回范围、目的视图和生产事件 | `GatherRows` 填热槽，`WriteBlocks` 填 host 区间。返回状态和可等待的完成事件，由框架决定发布、提交或重试 |

上游可选插件通过通用计划、绑定与完成接口协作。关闭插件走原生推理路径。增加硬件时由 DataSystem 和搬运后端协商端点、方向及完成语义，增加模型布局时由框架给出双端布局和字节样例。[接口签名](hisparse-onload-on-datasystem-详细设计.md#contracts) · [三个团队的独立交付](hisparse-onload-on-datasystem-阶段一并行任务清单.md#work-packages)

<a id="coordinates"></a>

## 跟踪一行 KV，从请求位置到 attention 下标

以每页两行、每行两字节为例。第二个请求的 top-k 为 `[3,0,3,padding]`，两次选择位置 3，只需要搬一次它的字节。

| 在哪里看 | 位置 3 对应什么 | 可用于什么 |
|---|---|---|
| 框架请求页表 | 请求内第 1 页、第 1 行（从 0 起算）。vLLM 按源块表换算行号，SGLang 先按请求映射到 host loc | 定位逻辑行，并记录 top-k 的第 0、2 项都等它 |
| DataSystem 清单 | 该页、该层或平面对应的 ObjectRef 和内容版本 | 确定要找回哪份字节。迁移后仍可通过这一引用找到同一内容 |
| 本地物化窗口 | 读租约固定当前分配，绑定器交付本波页表。示例为线性行，页内字节偏移为 2 | 搬运插件读到 `22 23`。窗口下次换代时重新绑定 |
| HBM 热槽与 attention 视图 | 示例给位置 3 分配槽 7、位置 0 分配槽 2，输出 `[7,2,7,-1]` | 两个选择位置共享已搬字节。该示例中槽号与 attention 下标相同，实际布局由框架分别换算 |

真实模型的源端与目的端分别按段寻址，vLLM 的 attention 视图可能带有块间 padding。请求页号、对象版本、窗口地址、设备物理行和 attention 下标各自有作用域。[两框架的坐标与驻留](hisparse-onload-on-datasystem-推理框架改造.md#framework-resolver) · [双端字节布局](hisparse-onload-on-datasystem-算子设计.md#op-layout)

<a id="use-cases"></a>

## 谁使用这些能力

```mermaid
flowchart LR
  Producer["Prefill 实例"]
  Reader["新请求 / Decode 实例"]
  Runtime["调度器或恢复过程"]
  subgraph System["HiSparse 与 DataSystem 协作范围"]
    Publish(["发布完整提示词页"])
    Reuse(["复用连续前缀"])
    Onload(["按本层 top-k 补齐热槽"])
    Tail(["写回私有 decode 尾页"])
    Transfer(["交接 PD 请求"])
    Recover(["取消、重试或故障恢复"])
  end
  Producer --> Publish
  Reader --> Reuse
  Reader --> Onload
  Reader --> Tail
  Producer --> Transfer
  Reader --> Transfer
  Runtime --> Recover
```

| 场景 | 调用方需要的结果 | 如何判断这次操作完成 |
|---|---|---|
| Prefill 写回 | 生产实例把完整页交给池，供新请求发现 | 所有必需分片及辅助状态达到指定确认等级，目录条件发布不可变清单。[写回时序](hisparse-onload-on-datasystem-详细设计.md#publish-reuse) |
| 跨请求前缀复用 | 同一授权域的请求复用相同输入语义下的最长前缀 | 首个缺页或缺分片处截断，保活命中版本并恢复必要辅助状态，之后才登记可跳算 token 数。[前缀导入](hisparse-onload-on-datasystem-详细设计.md#publish-reuse) |
| 当层稀疏换入 | indexer 选中的历史行在 HBM 可供本层消费 | 本地或远端缺行按需分批补齐，计算流等到全部有效行和平面可见。失败时隔离受影响槽。[换入时序](hisparse-onload-on-datasystem-详细设计.md#sparse-onload) |
| Decode 新行写回 | 正在生成的请求可读回已接受 token，其他请求保持隔离 | 提交私有版本和有效长度，拒绝的推测行不推进水位。[私有写回](hisparse-onload-on-datasystem-详细设计.md#private-handoff) |
| Prefill/decode 分离部署 | 接手实例取得已确认的前缀、尾页和写权 | 新写者取得同代写权并确认接手，源实例收到匹配回执后才释放。[交接时序](hisparse-onload-on-datasystem-详细设计.md#private-handoff) |
| 取消、重试、重启 | 请求可确定哪些分片已提交、哪些缓冲还能复用 | 按操作标识查明提交结果，排空旧设备访问。持久恢复逐项核对清单与载荷。[故障与恢复](hisparse-onload-on-datasystem-详细设计.md#faults) |

<a id="request-lifecycle"></a>

## 一个请求从准入到回收

```mermaid
flowchart TB
  Start["收到请求，计算兼容域和连续页键"] --> Lookup["查清单，保活完整的连续前缀"]
  Lookup --> Prefix["恢复必要辅助状态，登记可跳算长度"]
  Prefix --> Compute["Prefill 计算剩余 token"]
  Compute --> Write["完整页写分片并发布清单，未满页保留在请求内"]
  Write --> Handoff{"需要交给 decode 实例？"}
  Handoff -->|需要| Transfer["密封私有尾页，接手方取得写权并确认"]
  Handoff -->|同一实例| Choose["每层 indexer 选择历史行"]
  Transfer --> Choose
  Choose --> Load["复用热命中，分波补齐有效冷行"]
  Load --> Attend["消费流运行 attention"]
  Attend --> Append["保存已接受的新行，推进私有水位"]
  Append -->|继续生成| Choose
  Append -->|请求结束| Finish["排空访问，归还租约与逻辑引用"]
  Load -->|取消或失败| Stop["隔离旧计划，排空后精确重试或结束请求"]
```

<a id="capacity"></a>

**容量与流量口径。** 只计 61 层、每层每 token 1152 B 的一份 MLA 数据，131,072 个 token 占 8.58 GiB，分片、辅助状态与填充另计。取 batch 32、每层 top-k 2048、行 miss 率 20%，一层有效 miss 载荷约 14.4 MiB。若其中 5% 的行在远端，61 层合计约 46 MB/步。假设每个冷行各占一个不同的 64 行页、整页取回，网络载荷约 2.95 GB/步。多行共页时按唯一冷页计数，实测还须计入填充、协议与重试。[论文的配置与适用范围](hisparse-onload-on-datasystem-现状盘点与决策记录.md#research) · [双机测量口径](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

<a id="phases"></a>

## 当前交付与后续拓扑

| 阶段 | 拟支持的数据路径 | 能力门槛与交付 |
|---|---|---|
| **1 · GPU 有 host 中转** | 远端 host DRAM → URMA → 本地有界 DRAM → PCIe → GPU；本机命中省去 URMA。写回反向分步提交 | 本期实施范围。单 GPU 验证字节与事件，两机验证真实 URMA、远端写入及本地容量上限。CPU 假后端用于协议联调 |
| **2 · GPU 级联直通** | 远端 host → URMA → 本地适配器经 PCIe peer DMA → GPU，目标是省去本地 host **载荷**中转 | 固定设备探针已验证物理路径。两个 SDK 和共享读层已提供可选 RH2D 接口，框架分配需要受支持的 provider 并通过设备可见性验收。[分支及验证](hisparse-rh2d.md) |
| **3 · DataSystem on UB.MEM / RH2D** | 池可放在 UB.MEM 区域；可达的平台通过映射读写或 RH2D 远端 host → device | 区域分配、映射撤销、跨域授权与 RH2D 单向/双向能力分别探测。UB.MEM 的存储介质和 RH2D 的传输能力可独立启用 |
| **4 · NPU 多 UB 拓扑** | Ascend 950/A5 的 NPU ↔ host 池，按可用路径选 UB.MEM 或 UB.URMA | 预留多区域绑定、设备队列、图与完成桥接。kvaf 的访问表和设备核作为参考；新 NPU 组合须单独验收 |

阶段 2–4 共用同一套读写和完成语义，排期不进入阶段一。阶段二的目标是网卡/适配器与 GPU 的 peer DMA，阶段三的目标可含可寻址内存，二者的发起方、权限和可见性要求各异。[穿刺设计与硬件验证前提](gpu_ub_puncture_design.md) · [NVIDIA GPUDirect RDMA](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html)
