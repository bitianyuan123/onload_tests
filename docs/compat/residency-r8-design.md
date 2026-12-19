# R8　前缀复用与逐层稀疏换入的上游接入设计

完整设计见[需求、架构与实现细节](../hisparse-r8-design.html)和[页块、地址与布局图册](../hisparse-r8-layout-atlas.html)。本文保留上游评估、版本差异、开发机实验与复现命令。

2026-12-19 · [现场执行](residency-r8-field.md) · [框架接口与配置](r8-framework-upstream.md) · [DataSystem 原生实现](r8-datasystem-native.md) · [Mooncake 快照与传输](r8-mooncake.md) · [基线协议](residency-r7-design.md)

## 1　需求和判断

目标是在本地 DRAM 放不下全部活跃 KV 时，利用远端容量维持并发。共享完整页可帮助新请求减少 prefill。持续 decode 还必须在本层 attention 前只补 HBM 真正缺失的行，并保证目标槽不会被迟到的 DMA 覆写。这两类工作负载需要不同的接入点和验收标准。

**先发布框架外的整页插件和通用客户端，再向框架提小范围的逐层接口。** 新插件通过原版工厂构造，能独立测试前缀复用。只部署插件时仍由框架管理 CPU 主缓存，无法据此宣称解决活跃请求的本机内存上限。持续 decode 用现有 worker 分支，逐项把后端选择、页表、区间规划、校验和租约移到公共包。上游只保留它独有的信息，包括调度阶段接受了哪些 token、哪些块仍共享、哪一层需要哪些行、哪些目标槽可安全复用。

| 阶段 | 需要降低的代价 | 实际落地 | 剩余风险 |
|---|---|---|---|
| 准入 | 每层和每页重复查目录、固定对象和匹配布局 | 同一会话跨层批查，逐请求成组加引用，逐页核对完整性，复用已校验的布局 | 多 rank 共识、撤销和模型有效长度由调度端保证 |
| 持续 decode | 同键分散在多批，重复搬共享块，键组变动使位置缓存失效 | DataSystem 重排，公共区间并集，Mooncake 有界覆盖和同键准备合并 | 收益取决于共享度、热点稳定性和硬件并行度 |
| 传输和失效 | 多 owner 串行、局部失效导致整批重取 | DataSystem 有界并发、定向重查，Mooncake 注册区和删除互斥 | 同一 B 的多口带宽、CQE、GPU 可见性须单独实测 |
| 回收 | 每个历史操作单独查删、等待租期 | 隔离命名空间按依赖顺序分组回收，可重试 | 离线维护不能代替运行中的分布式引用 |

## 2　社区现状、冲突与拆分依据

以下是检索日的官方源码、公开 issue 和 PR 快照。路线图体现讨论意向，最终以合入代码为准。右侧两列是我们的交付选择与提案。未向任何社区代发 issue 或 PR。

| 软件 | 依据与阻力 | 先交付什么 | 需要社区共同决定什么 |
|---|---|---|---|
| vLLM | [多级缓存规划 #61024](https://github.com/vllm-project/vllm/issues/61024)、[分层卸载 #33689](https://github.com/vllm-project/vllm/issues/33689)、[HiSparse #60072](https://github.com/vllm-project/vllm/issues/60072)。整页 tier 已有工厂，稀疏 worker 还持有镜像、CoW 和驻留决定权 | `HiSparseTier` 由 `module_path` 加载，异步查询和有界任务队列，整页 staged | 暴露已接受的增量行、块代次、缺行与失败后的驻留回滚，避免后端改写调度器 |
| SGLang | [HiCache 规划 #53712](https://github.com/sgl-project/sglang/issues/53712)、[分段放置 #55312](https://github.com/sgl-project/sglang/issues/55312)。可用 dynamic，fork 专用基类在官方快照不存在 | `HiSparseStorage` 直接继承公开基类，支持主池和已兼容的附属池 | 由 controller 继续分配槽，coordinator 在驻留解析后提交缺行，约定完成事件和取消 |
| vLLM-Ascend | [Yuanrong KV Pool #7649](https://github.com/vllm-project/vllm-ascend/issues/7649)、[已有后端](https://github.com/vllm-project/vllm-ascend/blob/main/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/backend/yuanrong_backend.py)、[选中冷行 #26043](https://github.com/vllm-project/vllm-ascend/issues/26043)。已有池和 P/D 传输不提供所有逐步语义 | 复用 resolver 和 AIV，新增跨层引用及整组 Host 块绑定 | 调度端稳定块身份与 ready、代次、撤销。完整主机镜像、图捕获和 NPU 直通仍需集成 |
| DataSystem | 见下方合入记录。上游接口和恢复路径变化快，B089 原生接口、集群和默认传输参数不能直接复制给主线 | 请求级 Python 协议、通用只读多区间原语、有界并行取数分别评审 | 不可变标识、租约与版本检查、协议协商、客户端窗口授权和宕机清理 |
| Mooncake | [路线图 #1883](https://github.com/kvcache-ai/Mooncake/issues/1883)、[区间读 #6617](https://github.com/kvcache-ai/Mooncake/issues/6617)、[已有 GatherRead #6428](https://github.com/kvcache-ai/Mooncake/pull/6428) | 直接使用 get_into_ranges 和快照，应用包管理预算、并发和回收。没有新增一套原生 KV API | 经典 RDMA CPU owner-push 的能力边界、TENT 和 UB 注册生命周期、终止确认 |

### DataSystem 的版本分界

[官方镜像](https://github.com/openeuler-mirror/yuanrong-datasystem) 的 master 核到 `e3a477dc6`。未找到可用的完整产品路线图。[仓库的 context roadmap](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/.repo_context/roadmap.md) 是工程上下文建设计划。下述方向是从已合入工作推导的切入点，不能当成社区承诺。

* [!2779](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/e3a477dc6932fd01ba2de5a5b8c5894fe642f7d7) 已将单次多键 Get 中独立 SSD 回填做有界并行。R8 在已有远端 Get 池上拆 owner，保留调用线程进度和串行默认，避免增设常驻轮询线程。两者处理不同的数据源。
* [!2679](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/bf9f3c668f8d2df808e68902f489cd9dac496e8c) 修复 RH2D 后的存在性和位置登记，[!2782](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/03d729a38b6c3a70b8023b9c6470e29567b6b5c0) 处理复用连接的新段导入。位置提示只能减少查找，不能替代逐次固定、版本与范围验证。部分读和临时副本不得登记成完整位置。
* [!2728](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/ec43867dc6b4165ba5b15f036416ee41788c4016) 涉及事件模式与通知顺序，[!2758](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/37b2cb86e69b61eaec5a30af351dca15141e0ca5) 处理 bonding 故障端口。[!2785](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/8df0b7de457ac4d55a6decf36921915be72eae0a) 让异构客户端按 worker 设置注册显存。优先复用已有连接、注册和故障恢复。任意减少 CQE、跨进程复制句柄或忽略未决 DMA 会破坏这些约束。
* [!2741](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/ca06651250a6b8f4e92c2ba8b1ad9ce1190a84fe) 把集群管理切到 Coordinator。B089 用配套旧栈单独验证。主线用独立的成套构建，不能只换一个 worker 动态库。[#1315 的兼容处理](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/e20c927e494f572e2991fff76afc31707f72b709) 保留旧 API 转发，可借鉴其先兼容再收敛的方式。

**原版客户端的边界。** 对比 [B089 起点](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/abbfde3b6fbdf3f94a7cc3417ec326c4b129bac1/python/yr/datasystem/kv_client.py) 和 [主线 KVClient](https://github.com/openeuler-mirror/yuanrong-datasystem/blob/e3a477dc6932fd01ba2de5a5b8c5894fe642f7d7/python/yr/datasystem/kv_client.py)，两版 msettx 均已废弃并报告失败，B089 的 mset 文档还标注 NX 不支持。即便可用 mset NX，也不能同时表达依赖固定、指定 owner、分布式引用以及已验证区间。这次没有用进程锁或先查后写模拟跨节点原子性。完整 DataSystem 功能仍需配套分支。建议先提普通 KV 可用的只读向量 API 和混部拒绝测试，再独立提不可变发布与引用，最后讨论位置提示及目的区注册。当前 worker 还解析 hs1 键格式，这是上游改造的具体阻力。目标由服务端元数据标记 immutable、generation、object_size 和校验能力，以权限和版本校验替换应用键前缀依赖。

### 用代码核对长期维护成本

以原 fork 的实际分叉提交做 `git diff --shortstat`，计入文档和测试。vLLM 从 `b940971320` 到 `baa782ca6c` 改动 15 文件，SGLang 从 `880073fee8` 到 `381a7c1405` 改动 14 文件，vLLM-Ascend 从 `b8a915851e` 到 `c59a2b2590` 改动 3 文件。R8 整份 DataSystem 改动累计为 B089 60 文件、主线 38 文件。建议把评审按通用原语和功能风险分开。

* SGLang 对官方 `5a035f770d` 的 `git apply --check` 通过。将同一差异应用到干净索引后生成 [c50af1a2](https://github.com/bitianyuan123/sglang/commit/c50af1a2085ee5ed27703c6443196105215b6588)。移植后的 CPU coordinator 测试搭配两版 SDK 各 39 项通过。
* vLLM 对官方 `9d96fcd576` 首次检查在 worker、runtime、单测和文档四处冲突。运行测试又发现块池的参数已删除，补丁能应用也可能在运行时失败。独立分支 [61f82a79](https://github.com/bitianyuan123/vllm/commit/61f82a792bb21af7b25db19c86c6a5368440c650) 保留上游每个 microbatch 的事件、偏移和缺行计划，适配新版回收。详见[移植记录](r8-vllm-port.md)。旧 torch 的两处兼容逻辑投稿前单拆。
* 两个新分支用于持续 decode 的深度验证。验证整页插件时用官方未打补丁的源码，才能证明插件可以独立安装。

## 3　公共接口与调用边界

```mermaid
flowchart TB
    S[调度器和前缀索引] -->|框架整块键和布局域| H[外置 HiSparseTier 或 HiSparseStorage]
    H --> P[HostPages]
    S -->|累计前缀及完整页边界| A[admit_layers 或 admit_ascend_layers]
    A -->|同一会话批查和持有| K[Store]
    S --> R[worker 驻留表与目标槽分配]
    R -->|仅本层真实缺行| T[PageTransfer]
    T -->|staged 读租约| K
    T -->|required 目标授权| B[owner gather 与设备可见性确认]
    P --> K
    K --> D[DataSystem SDK 与 worker]
    K --> M[Mooncake 原生客户端]
    K --> X[安装的第三方 Store]
    D --> L[有界主机窗口或热缓存]
    M --> L
    L --> G[设备热槽]
    B --> G
    G -->|完成后才可读| F[attention]
```

| 调用和输入 | 处理与输出 | 使用边界 |
|---|---|---|
| [open_store](../../hisparse_onload/bridge.py) | 内置 DataSystem 和 Mooncake 保持原配置。第三方明确设置 `backend=plugin` 和 `store_plugin`，只解析已安装的 `hisparse_onload.stores.v1` 项，调用 `factory(StoreRequest)` | 同名多项、缺少必需方法或改变窗口、路由、持久化语义时拒绝。部署方决定可信发行包 |
| [StoreRequest v1](../../hisparse_onload/store_plugins.py) | `namespace, window_bytes, durable, route, host_only, require_prefix_candidate, profile, options`。插件私有字段只在 `store_options` 内，顶层映射只读 | 基本要求 `resolve_snapshot, put, publish_manifest, acquire_read, acquire_reads, close`。前缀插件还需 `resolve, put_batch, prefix_candidate`。required 需要设备租约。异步写、清理和探针各有额外能力 |
| [negotiate](../../hisparse_onload/session.py) | 公开 `supports_read_intervals()`、`packed_intervals`、`sparse_read_granularity(ref)` 和 `acquire_sparse_reads`。兼容旧 SDK 能力探测 | 协商不保证每个对象有索引。纯直写拒绝 CPU、NPU、自动降级和混合命中。每次仍需设备确认 |
| `admit_layers(tx, [(storage,destination), ...], prefixes, device=...)` | 每层的 `PageSchema.page_key(prefix)` 形成键表，一次 `resolve_snapshot` 后按页取所有必需层的连续交集。返回按层号索引的只读映射，值为 `AdmittedPrefix` | 一个模型、TP 分片、逻辑页长和同一 Store 会话。各层物理编码可不同。单层 `admit_prefix` 复用这条路径 |
| `snapshot.retain_group(keys)` | 去重分片键，分批持有依赖并校验清单和对象。每批最多 10000 键，失败释放成功部分。每层只装配一次布局，后续页逐个核对角色和长度 | 只在共同退出时合批。独立淘汰保留 `retain(key)`。一次接口调用允许分多次 RPC，未承诺分布式事务快照 |
| [admit_ascend_layers](../../hisparse_onload/ascend.py) | 共享同一 Store 的各层批查，显式 Host 块映射必须全部存在，绑定冲突回滚。退出先卸载绑定再放引用 | 须在没有并行 forward 的调度边界调用。调用者仍需逐层装入 worker 映射、保证块代次及跨 rank 一致。没有自动回退到历史镜像 |
| `MissingRows(page,role,pairs)` | `pairs` 为源行和目的槽。校验设备、物理地址重叠及越界，短计划减少数组转换。按不可变 ObjectRef 取得紧凑读视图，重映射后 gather | 空计划不发 I/O。取数失败屏蔽本次层绑定，调用者中止推理并按框架协议撤销驻留。保留可能被 DMA 使用的槽和租约直至排空 |

```mermaid
sequenceDiagram
    participant F as 框架
    participant P as 页协议
    participant K as Store
    participant W as owner
    participant G as 设备
    F->>P: 累计前缀与每层源和目标布局
    P->>K: 批查清单并持有连续命中的依赖
    opt 预热位置
        P->>K: 每层 prepare_read_ranges
    end
    loop 每步每层
        F->>F: 判 HBM 命中并预留缺行目的槽
        F->>P: 缺行和槽号
        alt staged
            P->>K: 同键计划重排或取并集
            K->>W: 位置提示或目录查询后固定对象并读区间
            W-->>P: 可验证的紧凑租约
            P->>G: gather 与完成依赖
        else required
            P->>W: 目标授权与精确行
            W->>G: 经批准的 WRITE 与可见性确认
        end
        G-->>F: 允许消费或报告失败
        F->>F: attention 与确认新增 KV
        F->>P: 新行镜像或私有尾页封存
    end
    F->>P: 等待排空并释放引用
```

按层准入在框架已提供累计身份时使用。调用者自行确定模型需要的完整层集合，其他 rank 需另做前缀长度共识。现有框架分支各自管理可独立释放的页，没有把所有请求强制改为共同释放。

```python
from hisparse_onload import PageTransfer, admit_layers, open_store

tx = PageTransfer(open_store(config))
with admit_layers(tx, schema_pairs, cumulative_prefixes, device="cuda") as layers:
    for step in steps:
        for layer in required_layers:
            misses, destinations = resolve_residency(step, layer)
            layers[layer].gather(misses, destinations, stream=stream)
            run_attention(step, layer, stream)

from hisparse_onload.ascend import admit_ascend_layers

with admit_ascend_layers(sources, {1: "prefix-a", 2: "prefix-b"}, local_blocks=[3]):
    run_bound_ascend_worker()
```

以上为两个独立集成点的伪代码。框架提供流、驻留和 attention。昇腾还需 [R7 的映射和 worker 上下文](r7-ascend-bridge.md)，禁止在映射已经释放后复用目标槽。

### 如何接入第三种存储

在部署方的 Python 包中注册入口。下面的 `site_store` 是第三方示例名，需由部署方实现对应工厂，本项目没有预装这个第三方后端。

```toml
[project.entry-points."hisparse_onload.stores.v1"]
site_store = "site_store.hisparse:open_session"
```

```json
{"backend":"plugin","store_plugin":"site_store","namespace":"isolated-test","window_bytes":1048576,
 "rh2d_mode":"staged","durable":false,"store_options":{}}
```

`open_session(request)` 先验证 version、命名空间和预算，创建只属于当前进程和租户的会话。工厂可用包内 `HiSparseStore` 组合底层 KVClient，或返回遵守同一语义的对象。返回对象须报告 `rh2d_mode`、`window_bytes` 和 `durable`。快照实现至少提供只读键访问及 `retain(key)` 上下文。批读按输入顺序返回 `view` 与 `release()`，区间读另带原始 `ranges`。跨进程不能传裸指针。工厂检查只验证基本形状，第三方须用故障注入证明字节完整、旧版本拒绝、持有期、清理和幂等。示例见[插件契约测试](../../onload_tests/test_store_plugins.py)。

### 独立发行

Mooncake 默认使用包内 [page_store.py](../../hisparse_onload/page_store.py)，无需导入 yr 或推理框架。它与 DataSystem 主线 Python 页协议保持字节一致，B089 仅允许 `_present` 的存在性查询差别。暂时随包保留一份源码，以维持两边可以单独安装。发行前运行 [protocol_parity](../../onload_tests/protocol_parity.py) 捕获漂移，后续应抽成独立发行包并在原 SDK 保留兼容导出。跨包通过版本化字典或 manifest 传值，不比较不同 Python 模块里的类身份。`HISPARSE_PROTOCOL_FILE` 仅供受信任的配套源码测试，指定文件会执行。

上游 API 建议只标准化逻辑身份、校验单位、读取计划、可见性和撤销。CUDA event、AIV、URMA SGE、RDMA MR 和 CPU 地址留在本机适配器。跨进程只传租户范围内的页键、版本、范围、目标能力令牌和状态。新整页插件按模型、框架、布局域隔离，跨框架共享还需要规范化布局转换和一致的前缀身份计算。

## 4　详细设计和收益边界

### 4.1　同一对象有多个消费位置

一个 64 行页，读者一要 1、3、5，读者二要 3、5、7。逻辑输出有 6 行。对 DataSystem 原生 packed 请求，每个键只能出现一次。同一个批次四个不同对象，输入顺序为 AA、BB、CC、DD。原算法遇到重复键就切批，形成 A / AB / BC / CD / D 五次调用。

1. **保持各自读范围。** SDK 的 `_packed_rounds` 按同键第几次出现分组，得到 ABCD 和 ABCD 两批。先验证全部计划，再按单键 256 段、每批 10000 段和多区间 64 MiB 上限重新切批。已有一到两批、没有重复键、重排不能减批时沿用原序。每项独立校验，按原输入位置交付结果或异常。不会扩大读者的租约。packed 下默认开启，`HISPARSE_PACKED_REORDER=0` 在创建会话前关闭。
2. **复用一份已校验数据。** `HISPARSE_SHARE_RANGES=1` 时，[区间策略](../../hisparse_onload/sparse_reads.py) 在同一授权组、同一不可变引用内取现有计划的并集。示例物化 1、3、5、7 四行，读者写回原来的 6 个不同目的槽。重叠或相邻区间才连接，不再跨额外间隙。进入 SDK 后相同计划共享物理读，每个使用者独立释放。所选区间仍须符合窗口、段数、回执容量以及 auto 下的字节和等价成本限制。整页准入、超预算或无 packed 能力保持原计划。默认关闭。
3. **两种传输分别归因。** staged 在 A 取并集。required 由 [B 端授权组](../../hisparse_onload/registered_transport.py) 在读源前处理；只在经过该代码的 owner gather 生效。B 端少读不会自动减少不同目的槽要求的 GPU WRITE 字节。各逻辑租约的 `read_sparse_bytes` 或 `owner_sparse_bytes` 可能重复统计同一视图。物化以 SDK `materialized_bytes` 或 B 端 `owner_materialized_bytes` 为准，链路流量另看每口完成字节。A 和 B 的策略签名必须匹配。
4. **失败和资源。** 新批次只调整已固定的不可变源，不跨租户、授权组或会话拼接。校验后才允许目标写入。跨 owner 并发默认 1，最大 8，共用既有池，队列忙由调用线程继续。只在明确旧版本拒绝时定向重查一次。异常也需等已投任务退出，未决 DMA 继续隔离。Arm 上不新增自旋或全局原子计数，保留分片锁和可关的剖析。跨 NUMA 带宽和事件/轮询阈值在目标机测定。

### 4.2　元数据和回收

`resolve` 得到完整清单的角色到对象引用，包含键、大小、校验和与可选分块索引。准入后每步只查当前逻辑表。物化冷数据仍要向存储端固定对象。不可变内容不代表位置永久有效。位置提示、逻辑引用、原生快照、读租约、设备授权和完成凭证分别到期。

* DataSystem 共享依赖一次加引用，额外检查所有清单。活跃清单缓存按引用生命周期撤销。清理时先删除 manifest，再删除对象，数据与回执每批最多 1000 键，确认后才删除意图。部分失败按原清单重试。仅限全部读者已退出、有完整操作清单的隔离命名空间。
* Mooncake 仅在预算允许时预热键组。子集命中使用原生快照，实际请求只交所需键和区间。相同准备操作合并，失效按键撤销，删除与活动注册区互斥。公共引用不能替代跨进程防回收承诺。未获得可撤销原生副本租约前，不从副本地址直接发起 URMA。
* 持续写回保留已有私有尾页、CoW、流水提交、异步封存和共享发布屏障。整页复用不得绕过所有必需角色完成。此轮没有把尾页回收改为离线批删，也没有用一次历史发布耗时估算每步时延。

### 4.3　开发机实测

[35 条分组记录](r8-local-results.jsonl) 含准入 8 条、离线回收 8 条、跨层正确性 1 条、共享读 18 条。双 worker 使用配套 B089 旧原生二进制与新 Python SDK，隔离验证客户端变化。另有[重链后的三 worker 验证](r8-datasystem-native.md)及[12 轮记录](r8-owner-results.jsonl)。全部为 x86 虚拟机回环 CPU/TCP。以下是每轮指标再取中位数，不能外推到双机 URMA、设备直写或模型 TTFT/TPOT。

| 对照 | 主要结果 | 可下的结论 |
|---|---|---|
| B089，8 页 × 2 角色，4 个重叠请求，64 KiB 清单缓存 | 每轮 4 个请求累计准入中位 104.802 → 31.483 ms，验证调用 32 → 4，仍检查 96 个键，输出相同，窗口归零 | 降低准入往返。每请求仍做一次快照查询 |
| 四层共 12 个候选键，第三层第二页缺失 | 命中 11 键，全部层只准入第一页。一次 resolve、一次 8 键存续检查、三步共 12 次数据读取。HostPages 同时验证重写、冲突、缺页、重复目标 | 不能把非连续命中拼成前缀。数据读取没有消失 |
| Mooncake 0.3.14，4 个数据对象及 4 个清单 | 离线 purge 中位 4096.47 → 1027.78 ms，四轮各自对照。在同一适配器下切换 R7 与 R8 协议 | 租期和重试退避影响很大，只用于维护阶段 |
| B089，两个远端 owner，并行度 1 → 2 | p99 中位 7.059 → 5.765 ms，调用线程 CPU p50 0.747 → 0.853 ms。并行最慢一轮 p99 41.82 ms | 保持串行默认，单个 B 无此收益 |
| Mooncake，8 键轮换取 2，关闭、精确、预热覆盖 | p99 中位 802.0 → 665.4 → 432.9 µs。固定两键时精确 540.6 µs，覆盖 674.6 µs | 覆盖仅在键集变化下有优势，默认因子保持 1，[逐轮记录及反例](r8-mooncake.md) |

**共享读专项。** 每轮预热 8 步，计 128 步，每步 4 个对象、每对象两个逻辑消费者，每个消费者取 3 行，连续两个消费者重叠 2 行。每行 576 B，页长 64 行。采用 ABC、BCA、CAB、CBA、BAC、ACB 六种顺序，同一 trace 和输出摘要。此处 fanout 是同一授权批次的合成扇出，未启动真正的并发推理请求。

| 策略 | 每轮原生调用 | 原生键次 | 实际物化 B | 步 p50 / p99 ms | 调用线程 CPU p50 ms |
|---|---:|---:|---:|---:|---:|
| A 原序 | 640 | 1024 | 1,769,472 | 13.537 / 17.764 | 3.320 |
| B 重排 | 256 | 1024 | 1,769,472 | 6.265 / 9.948 | 2.091 |
| C 重排及区间共享 | 128 | 512 | 1,179,648 | 3.602 / 7.865 | 1.518 |

B 每轮少 384 次调用，A 和 B 的物化字节相同。C 每轮 512 个逻辑读加入已有物理读，输出仍为 1,769,472 B。C 的 SDK 物化量比逻辑输出量小，是因为同一源可被写入多个槽。三组 sparse_copy_bytes 均为 0，只表示 SDK 未做额外整理。A 有一轮 p99 达 33.73 ms，所有数据均保留。现场需增加独立重启及长时间样本，并做无共享、均匀随机、低重复率和密集区间反例。

## 5　开发验证与仍需完成的工作

本轮在 4 核、约 8 GiB 虚拟机上做定向增量编译。只编译变动的 worker 单元和测试，B089 重新链接 worker，另做 Neoverse N2 启用 USE_URMA 的交叉编译。主线没有全量链接部署。下表计数有交集，不相加。

| 检查 | 结果 |
|---|---|
| B089 / 主线 SDK 和原生 | Python 122 / 121 项通过。packed_intervals 与 interval_owner_hints 两组合计每版 20 项 C++ 通过。每版原生探针单测 19 项通过 |
| 共享套件分别挂载两版 SDK | 每版发现 733 项，717 通过，16 跳过。其中 4 项需要真实 Mooncake master，已另跑，另外 12 项需要 CUDA |
| Mooncake 0.3.14 真实 TCP master 专项 | 缺省包内协议、B089 和主线三组各 73 项通过，包括有真实双客户端的测试及模拟硬件路径。不能把整组计为 73 项真机传输 |
| 原 fork CPU 回归 | 每版 SDK 下 vLLM 24 项、SGLang 39 项通过。新分支另见第 2 节。vLLM 移植专项 131 通过、2 个已标记的严格预期失败 |
| 发行包与工程检查 | 从 pyproject 和包目录构建 wheel，隔离安装，禁用 yr 导入后执行写、发布、成组持有、读取、释放。未加载 torch。三份协议比对通过，B089 / 主线元数据分别 19 / 16 项通过 |

下列命令在共享仓库根目录执行。设置 `DS_MAIN`、`DS_B089` 和 `VLLM_ROOT` 以及对应的依赖路径。临时包仅隔离 SDK 纯 Python 协议，不能用于真实 worker。原生测试二进制需按该版本构建的库路径设置 LD_LIBRARY_PATH。本轮原生验证按两版 compile_commands.json 分别编译 worker_oc_service_get_impl.cpp、worker_worker_oc_service_impl.cpp、packed_intervals_test.cpp 和 interval_owner_hints_test.cpp，限制为单编译任务，测试进程限制在单个逻辑核。

```bash
set -eu
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
python3 -B -m onload_tests.protocol_parity --mainline "$DS_MAIN" --b089 "$DS_B089"
python3 -m pip wheel --no-deps --no-build-isolation . -w "$WHEEL_DIR"
for repo in "$DS_MAIN" "$DS_B089"; do
  (cd "$repo" && git diff --check HEAD~2 HEAD && python3 -B scripts/ai_context/validate_module_metadata.py)
  pkg=$(mktemp -d)
  mkdir -p "$pkg/yr/datasystem"
  ln -s "$repo/python/yr/datasystem/hisparse.py" "$pkg/yr/datasystem/hisparse.py"
  PYTHONPATH="$pkg:$PWD" python3 -S -B -m unittest discover -s "$repo/tests/python" -p test_hisparse.py
  (
    export PYTHONPATH="$pkg:$PWD:$VLLM_ROOT:${PYTHONPATH:-}"
    nice -n 12 python3 -B -m unittest discover -v -s onload_tests -t . -p 'test_*.py'
    python3 -B -m unittest -q onload_tests.test_packed_owner_probe onload_tests.test_packed_interval_probe onload_tests.test_owner_hint_recovery
    python3 -B "$VLLM_ROOT/tests/v1/kv_connector/unit/test_hisparse_external_source.py"
    python3 -B "$SGLANG_ROOT/test/manual/mem_cache/test_hisparse_datasystem_cpu.py"
  )
done
```

单独在安装匹配 Mooncake、CPU torch 的环境运行。vLLM 和 SGLang 的源码快照路径按[框架文档](r8-framework-upstream.md)准备。缺少它们时检查跳过原因。

```bash
export MOONCAKE_TEST_MASTER="$MOONCAKE_MASTER_BIN"
for file in "" "$DS_B089/python/yr/datasystem/hisparse.py" "$DS_MAIN/python/yr/datasystem/hisparse.py"; do
  HISPARSE_PROTOCOL_FILE="$file" python3 -B -m unittest -v \
    onload_tests.test_mooncake_snapshots onload_tests.test_mooncake onload_tests.test_mooncake_transport \
    onload_tests.test_mooncake_frameworks onload_tests.test_portable_onload_probe \
    onload_tests.test_framework_pages onload_tests.test_ascend onload_tests.test_session
done
```

后续仍有三类工作。第一，社区需要就调度端可见性、跨 rank 取消与未决目标归属确定接口，当前原型尚未消除所有 fork 差异。第二，完整主线集群、持续断连和重启恢复需要成套构建与隔离集群。第三，物理多口、设备直写、GPU/NPU 真实流、模型和容量曲线需要现场验证。下一轮先做物理准入，再验证共享度收益、元数据与并行上限，最后决定是否改变默认策略。
