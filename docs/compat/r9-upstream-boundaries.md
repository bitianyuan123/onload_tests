# R9 接入上游的架构边界与迁移顺序

> [v15 更新](r9-v15-design.md) 增加了 B 端原池隔离分配与可选预注册，保留快照对照。新一轮现场验收使用 [v15 任务书](r9-v15-field.md)。

> [v14 更新](r9-v14-design.md) 已在两版 DS 接入 Worker 授权与 Client 发起的 READ，较新分支已合入上游 d880fd19a。本文保留原版本的判断和对照路径。

核查截止 2026-12-24。下文的“已有”限定于表中的 R9 v12 基线和上游源代码快照。后续改造按独立提交验收。本文没有把方案、社区提议或 CPU 回放算作已经完成的硬件验证。

[Worker 元数据与区间读](r9-worker-read.md) · [主动读与框架验证](r9-v11-return.md) · [私有追加](r9-v12-design.md) · [分段注册与权限](r9-append-urma.md)

## 1　哪些职责需要回到 DataSystem

HS-110a 的 `lab_direct_owner` 在 B 端持有自己的 DS Client，负责解析对象、固定地址、授权和释放。A 端的原生提交线程在客户端进程内。把前者从部署拓扑中移除有价值。后者是降低每批调度和 Python 开销的机制，可以保留。判断依据是**谁能保证对象在 DMA 结束前不会搬迁、复用，谁能在读者消失后安全撤销授权**。

R9 与该实验的交集是远端物理访问权。两者的进程部署和接入深度有差别。

| v12 路径 | 已有调用点 | 谁维护远端状态 | 改造决定 |
|---|---|---|---|
| 普通本地或远端 staged | [open_store、PageTransfer](../../hisparse_onload/bridge.py) → SDK → Worker Get / packed Get | `local`、`owner` 是打开 DS Client 的 Worker 端点。B 通过自身的对象、版本及内存保护机制服务请求 | 保留现有原生路径。无需为这条路径部署独立 owner 服务 |
| RH2D，由 B 发起 WRITE | `rh2d_mode=required` 配置设备读能力或 [provider](../../hisparse_onload/providers.py) | A 提供 GPU 目标，B 执行写入。B 如何得到命令和源租约取决于实际 provider | 保留 B WRITE 和多设备实现。用 DS 的对象保护、传输命令和完成协议承接生产路径，分开记录 provider 的来源 |
| A 发起 READ 到 DRAM 或 GPU | 可选 `read_transport` → [PullTransport](../../hisparse_onload/pull_transport.py)。[私有读实验](../../hisparse_onload/private_read.py)另有 `open_private_owner` 和 `open_private_reader` | 私有协议由 B 固定并导出可读范围，A 导入、缓存和释放。工厂入口自身不保证权限由 DS 管理 | 优先迁移物理读租约。保留既有分批、原生发起和目的地选择。只将明确使用 DS 签发与回收的后端标作原生 |
| 私有 decode 追加 | [AppendOwner](../../hisparse_onload/append_control.py) 和 [URMA 注册](../../hisparse_onload/append_urma.py) | `append-private` 在本次请求内使用，不生成 D1 对象。`append-owner` 在 B 端分段封存，另行管理连续水位和退役 | 写授权独立迁移。v12 只在共享库和回放接入。只读租约不能授权追加，D1（请求私有的易失对象格式）封存也不能代替前缀发布 |

**不应以进程名判断改造完成。** 将 Python 控制器放进 Worker 进程，若仍有第二套键空间、独立生命周期、访问检查和故障恢复，问题依然存在。反过来，Worker 保有权威租约，A 的原生线程依据有限授权构造 WR，就能同时满足分布式安全边界和热路径性能要求。

### 接口分工

以下是建议的职责和数据依赖，字段表达语义，具体绑定以各版本 SDK 为准。

| 角色 | 读入 | 处理 | 产出与不变量 |
|---|---|---|---|
| 框架调度器 | 请求、布局、可用额度、可复用前缀长度 | 预留容量、管理逻辑页、CoW 和取消 | 提交成功后才让请求运行。分配了逻辑块不代表某层的内容已经可读 |
| 框架执行器 | Indexer 选中行、HBM 驻留状态、有效长度 | 过滤命中、去重、给真实缺行预留目标槽 | 层、角色、逻辑行及目标槽的计划。框架掌握本步 attention 依赖 |
| 客户端适配器 | 缺行计划、布局、请求持有的快照 | 映射到 ObjectRef 与字节区间，按版本和源分组，核验覆盖范围 | 精准读取向量、不透明的租约引用、目标缓冲区。禁止把物理地址写进 manifest |
| DS 目录和源 Worker | 租户身份、对象键及预期版本、授权范围 | 路由、鉴权、检查版本与封存状态、固定物理段并计费 | 有边界的读权、代次和有效期。迁移、删除或失联由 DS 发起撤销并等待排空 |
| 传输后端 | 有效读权、源区间、可达的目标区间 | 组装 SGE、WR list，处理跨设备完成、失败隔离和设备可见性 | 只有本批所需区间全部成功且对消费流可见，执行器才能提交映射 |
| 写回适配器 | 已接受的新行、层覆盖、水位、独占的写授权 | 向预留尾页追加，异步封页，按连续完成位置推进 | 私有可读长度、封存 ObjectRef、公开 manifest 分别推进。取消须排空写入后退役 |

对连续 128 步 decode，准入时导入一次稳定的前缀快照。每层依然要解析本次选中行。物理授权覆盖、租约有效、设备注册未变且路径可达时，A READ 可在本地构造并提交传输。未覆盖的对象按 owner 合批续取，租约过期、Worker 重启、对象换代和新写成的页需要重新处理。仅缓存 owner 可以省去目录查询，无法省去 B 的逐批请求。B WRITE 即便命中缓存也需要收到本批的目标和数据选择。

### staged 对照与两条 RH2D 路径

| 方向 | 可复用优化 | 新增验证责任 |
|---|---|---|
| A READ 到 A 的双注册 DRAM，随后本机 gather | 精准区间、冷热并行、跨请求合批、落槽后免整页 CPU 复制 | 证明 URMA 目标与 CUDA 源使用同一分配。计入本机 DRAM 预算和 H2D 耗时 |
| A READ 到 A 的 GPU | 同一个源租约及分流器、固定 GPU 目标、原生提交线程 | A 的发起进程须实际能导入 B 的只读源并使用本进程可达的 GPU 目标。验证映射、范围、写入可见性和消费流依赖 |
| B WRITE 到 A 的 GPU | 同一份缺行计划、多口分流、SGE 和 CQE 合并 | 严格区分远端命令、B 源固定、DMA、通知和 GPU 可见性。完成未知时保留目的地区间 |

部署先验证 DS Worker 能访问的 DRAM 路径。GPU 的 CUDA 上下文和注册可能仅在推理进程中可用，此时由受信任的 DS Client 传输模块提交，Worker 继续管理物理授权。不要假设把发起线程搬进 Worker 后 CUDA 指针仍可用。`required` 约束目标路径，不能单独证明传输方向。准入前协商不支持的能力，严格模式明确失败。已接受的 DMA 未确认完成前禁止重用目标或发起覆盖式重试。

## 2　现有改动有多大

基线取各分支的实际分叉提交。对照点用官方仓库快照，避免取本地过期的跟踪分支。`onload_tests@56ad81d` 是共享库、实验工具与文档的独立仓库，不计入任何上游代码量。

| 仓库 | 分叉点 → R9 受审提交 | 上游对照 | 全部文件与增删行 | 排除测试和文档后 | 其中修改已有文件 | 与上游同时修改的代码路径数 |
|---|---|---|---:|---:|---:|---:|
| vLLM | `9d96fcd576` → `1e6d8931b3` | [283fe116fa](https://github.com/vllm-project/vllm/commit/283fe116fa30a362596aaa8f10bdf6fbd93c5a5f) | 28，+5369/−40 | 20，+2432/−28 | 12，+494/−28 | 8 |
| SGLang | `880073fee8` → `ae2a15c985` | [0c28cf6993](https://github.com/sgl-project/sglang/commit/0c28cf699375a2fad2714b986c0e1fb9b3fa435b) | 18，+4300/−97 | 14，+2207/−96 | 9，+279/−96 | 8 |
| DS B089 | `abbfde3b6` → `59ad3d39e` | [d880fd19a](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/d880fd19a8bd521b595d2c0a6b8e1dff7337b42e) | 75，+12983/−279 | 57，+6708/−277 | 50，+2207/−277 | 47 |
| DS 较新基线 | `8d528e853` → `902acd810` | 同上 | 71，+12899/−141 | 45，+6476/−117 | 38，+1990/−117 | 16 |

用 `git diff --numstat BASE R9` 统计，排除仓库根目录下 `docs/`、`test/`、`tests/`、`.repo_context/`，保留构建文件。已有文件取 `--name-status` 中的 `M`。路径重叠取两侧相对分叉点变动路径的交集。另执行 `git merge-tree --write-tree --no-messages --name-only UPSTREAM R9` 检查文本合并，未改工作树。

| 仓库 | 实际文本冲突 | 移植判断 |
|---|---|---|
| vLLM | `kv_connector/v1/hisparse/worker.py`、`v1/hisparse/coordinator.py`、`v1/hisparse/runtime.py` | 重接准入、行镜像和运行时缺行计划，逐一校验上游的行单位和流语义 |
| SGLang | `python/sglang/srt/disaggregation/decode.py` | 将 PD 交接单独移植，先跑单机 decode 和原生 PD 回归 |
| DS 较新基线 | `client_worker_remote_api.cpp`、`urma_resource.cpp`、`worker_oc_service_get_impl.cpp` 和对应头文件 | 分开移植能力协商、连接资源和 Worker Get。重新验证断线、扩缩容、旧端兼容 |
| DS B089 | 未尝试与新 master 合并 | 作为现场维护版本，复用契约测试和协议规范。避免整条旧分支前移 |

这次核查说明上游已经同时改变核心路径。即使没有文本冲突，准入容量、索引布局、并发流和回收时机依旧可能发生语义变化。每次更新都要重新跑兼容性测试。

## 3　vLLM 的最小扩展

上游 [HiSparse 外部容量及复用 RFC #75778](https://github.com/vllm-project/vllm/issues/75778) 将共享容量、前缀复用、原地稀疏访问分别讨论。[外部分配器 RFC #75953](https://github.com/vllm-project/vllm/issues/75953) 讨论预留、提交和最终释放。这两项是提议。已合入的[准入与预留统一 #75724](https://github.com/vllm-project/vllm/pull/75724) 和 [QSA 标准分页输入 #74770](https://github.com/vllm-project/vllm/pull/74770) 已改变需要接入的代码。

| 需求 | R9 已有 | 上游建议与原因 |
|---|---|---|
| 整块卸载和回装 | [HiSparseTier](../../hisparse_onload/framework_vllm.py) 实现 `SecondaryTierManager` 的 lookup、submit_load/store、完成查询及 drain | 在仓外发布适配器。先验证整块缓存和前缀连续命中。这个扩展点无法独立处理 Indexer 刚产生的逐层缺行 |
| 外部容量 | `vllm/v1/hisparse/source.py` 的 `HiSparseSource` 与 `external_source.py`、`external_prefix.py` 分离。`block_pool.py` 转交 `released_sources` | 上游仅保留通用的预留、提交、撤销和最后引用释放接口。沿用 [Coordinator](https://github.com/vllm-project/vllm/blob/283fe116fa30a362596aaa8f10bdf6fbd93c5a5f/vllm/v1/hisparse/coordinator.py) 的容量核算。按共享页、CoW、异步读和取消逐一验证 |
| 稀疏访问 | `prepare_misses`、`gather`、`gather_mask`、设备路径及 `mirror` 等由 source 实现 | 上游生成缺行、目标槽和流依赖。外置适配器返回完成对象。保留原版 host 源为默认实现，按组解释 `rows_per_unit`，避免固定每块 token 数 |
| Indexer 与前缀 | `source_config.py` 的 `joint` 或 `offloader` 明确谁维护索引前缀 | 独立模式由同一发布者保证索引与 KV 完整。联合模式以较短的连续可用前缀为上限。禁止两个 connector 重复回装或释放同一角色 |
| 特定模型与编译器 | 修改了 DeepSeek V3.2 attention、CUDA kernel、并行状态与 FX 后端 | 将计划导出、设备快路径、FX 兼容修复分开评审。先提交无 DS 依赖的行为测试。处理重叠执行时按请求代次和流持有映射 |

R9 的 `MultiConnector` 仅允许内置 `HiSparseConnector` 与 `OffloadingConnector`，两者均为 `kv_both`，默认加载策略，索引归 offloader，预算显式指定。启用外部前缀缓存要求及时镜像。`mapped_history_bytes` 限于本机 DS、staged 且无其他行缓存和主动读配置。远端 RH2D 的模型端 CUDA Graph 需单独证明指针稳定、异步失败可见和重放无悬挂引用。加载第三方 connector 自身覆盖不了 [worker 的行复制与 forward 准备](https://github.com/vllm-project/vllm/blob/283fe116fa30a362596aaa8f10bdf6fbd93c5a5f/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py)。

## 4　SGLang 的最小扩展

[HiSparse 路线 #28874](https://github.com/sgl-project/sglang/issues/28874) 涵盖长上下文、卸载和 PD 等组合。[HiCache 数据面 #49473](https://github.com/sgl-project/sglang/pull/49473) 及[混合 DSA 池的 PD 支持 #43533](https://github.com/sgl-project/sglang/pull/43533) 已合入。[HiCache/linker 路线 #53712](https://github.com/sgl-project/sglang/issues/53712) 讨论主机中转、设备直连 L3 及性能测量。它支持保留 RH2D 研究方向，但没有为 R9 的 URMA 授权实现提供兼容承诺。[按主机地址排序 #56712](https://github.com/sgl-project/sglang/pull/56712) 和 [MXFP8 DSA 行布局 #59373](https://github.com/sgl-project/sglang/pull/59373) 核查时仍在评审。

1. **先走现有存储工厂。** 上游 [StorageBackendFactory](https://github.com/sgl-project/sglang/blob/0c28cf699375a2fad2714b986c0e1fb9b3fa435b/python/sglang/srt/mem_cache/storage/backend_factory.py#L115-L162) 有动态加载能力。[HiSparseStorage](../../hisparse_onload/framework_sglang.py) 可以在仓外实现 `batch_exists_v2`、`batch_get_v2`、`batch_set_v2` 等整页操作。先验证多池角色、部分命中、连续前缀与释放。R9 另行修改 `hicache_storage.py` 并添加内置 DS 存储模块，这部分不宜作为提交上游的先决条件。
2. **逐层读取只增加通用回调。** [HiSparseCoordinator](https://github.com/sgl-project/sglang/blob/0c28cf699375a2fad2714b986c0e1fb9b3fa435b/python/sglang/srt/managers/hisparse_coordinator.py) 已负责 `req_to_device_buffer`、`req_to_host_pool`、上一 token 备份和 swap。建议保留框架的 `req_to_token`、主机槽及设备槽语义。把外部页标识放在适配器的请求表中。本层存在真实缺行时，让通用的源接口接收计划并返回完成依赖。无外部源时保持原核函数和备份行为。
3. **将 PD、全图和模型差异拆开。** R9 的 `DataSystemCoordinator` 在 `model_runner.py` 通过配置选择，并同时改动调度、前缀分配、PD 两端和图执行器。当前限制包括单步 CUDA DSA、`index_kpool=1`、连续 MLA 行、无投机草稿。映射图限本地，前缀和私有 PD 有额外单 rank 约束。先对单机 eager 建立语义测试，再独立扩展 PD 的跨 rank 提交、投机接受长度、压缩行布局和图捕获。勿将这些特性随存储插件默认开启。

## 5　DataSystem 的合入单元与验收

上游已有[有序 Client TCP 与 URMA 传输](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/5063d5e448cdf7392870ad261fc3b8a78cdd2be0)、[追加对象读取](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/9d4d39efae4ba5df7f03cb3ca5f40ec14f928b4c)、[复用连接时导入新段](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/cd5b4e6ffee563806a1cfe6c5c3b868d1e642d62) 和[默认 arena 握手前注册](https://github.com/openeuler-mirror/yuanrong-datasystem/commit/28b1945a5aa4a5b8da421544e13af2bbf4a9a99a)。这些提交构成可复用的连接和对象能力。核查未发现上游对 HiSparse 专用协议或 A READ 直达 GPU 的交付承诺。

B089 的 `worker_oc_service_migrate_impl.cpp` 已在迁移场景使用 `UrmaRead`。较新版本的 `client/object_cache/transport/data_plane/ub_transporter.cpp` 仍可进入 `InvokeBatchGetObject`。使用 URMA 和消除逐批控制请求必须分开验收。两个版本的 `common/rdma/urma_manager.cpp` 均可见含读写及原子访问的通用注册配置。向非可信客户端导出整个 arena 会突破按对象授权的边界。必须验证硬件可强制限制的可访问范围，或将发起者限定在具备相应信任级别的传输域。仅在 SDK 校验 offset 不足以保护同一大段内的其他租户。

| 迁移单元 | DS 应承载的通用能力 | 验收证据 |
|---|---|---|
| 原生向量区间读 | 一个对象一次固定，多区间、批处理和确定的部分失败语义 | 整页、精确读和合并间隙三组对比。分别统计目录 RPC、Worker RPC、实际字节、WR、SGE、CQE |
| 物理读租约 | 受控导出、代次、配额、续取、撤销、排空与隔离 | 停掉独立 owner 实验服务仍能成功。只在授权覆盖期间要求稳定热读无控制 RPC。杀客户端、重启 Worker、并发删除、迁移和超时后禁止旧授权访问新内容 |
| 后端与目标注册 | 现有连接管理、分流与能力协商。支持本地 DRAM 或设备目标 | 调度层无设备名和私有端点。分别证明 A READ→DRAM、A READ→GPU、B WRITE→GPU。单路失败和迟到完成不得暴露部分结果 |
| 私有追加 | 单写者、限界授权、连续水位、异步退役、幂等封存 | 验证中止、乱序、重试、未满页退出和读写竞争。授权过的范围不等于已写范围。封存后旧写权不能修改已公开数据 |
| 仓外适配器 | 模型布局、Indexer、前缀策略和推理统计继续留在上层 | DS 的原生 API 可用普通字节向量独立测试。关闭扩展后旧客户端、默认 Get 和原生框架仍可工作 |

建议首先提交通用能力及失败路径测试，再接设备 provider。两个版本共享字段约束和故障样例，各自使用本版本的身份校验、对象锁、目录和连接设施。对现有 R9 路线保留固定版本回放作为性能对照，额外记录每租户固定字节、待退役字节和最长滞留时间。同一请求序列在三种路径上逐行核对结果、层就绪时间和 p99。未经真实框架及硬件验证的路径持续标为实验功能。

## 6　v13 改造后的复核

[实现与协议](r9-v13-design.md)记录本轮 Worker READ。统计范围是相对上表 R9 基线的单次增量，不能与上表的累计文件数直接相加。

| 分支 | 受审提交 | 本轮文件及总增删行 | 排除测试和文档后 | 其中既有文件 |
|---|---|---:|---:|---:|
| vLLM、SGLang | 沿用上表 | 0 | 0 | 0 |
| B089 | `1c379690e` | 35，+1887/−33 | 27，+1414/−32 | 22 |
| 较新 DS 线 | `35c6422f0` | 37，+1891/−33 | 29，+1421/−32 | 24 |

在较新 DS 仓库重跑 `git merge-tree --write-tree --name-only 35c6422f0 d880fd19a`，仍为第二节列出的四处路径。此命令只生成合并树，不改变任何分支。两版 Worker 均把消费端授权和 READ 生命周期放在独立的 `worker_oc_service_read_lease.cpp`，保留原有 Get 鉴权、目录查询及分组。新增协议、鉴权、GC、SHM 计费、构建目标和 URMA 等修改涉及较多基础设施，存在版本维护成本。

[DataSystem 项目定位](https://gitcode.com/openeuler/yuanrong-datasystem)覆盖分布式分级缓存和共享内存访问。公开信息不足以确认上游已安排本文的单边读租约协议。建议先提交通用多区间 Get 和测试，再提交受限的 Worker 读租约、断连回收与观测，将现有 `hs1.*.data2/data3` 键格式判断改为由 DS 自身验证的不可变对象属性和租户策略后再泛化。协议中的实验字段编号要和上游协调，不能把本分支实现当作公共 ABI。最后才讨论设备映射和受限导出。GPU 端地址、模型、排布、逐层选择及私有写入水位不要进入通用 Get。

[SGLang 的缓存调度方向](https://github.com/sgl-project/sglang/issues/43098)仍在演进。跟随 HiCache 的缓冲区和请求所有权，在可表达逐层缺行、同一步消费、失败屏蔽之前继续保留现有适配器。vLLM 优先对齐外部容量与 allocator RFC，提交通用接口时保留默认 host 实现。每次升级先对齐接口语义，后做性能复验。
