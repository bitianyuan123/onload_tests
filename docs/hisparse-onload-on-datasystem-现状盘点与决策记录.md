# HiSparse onload on DataSystem · 现状盘点与决策记录

本页记录源码基线、DataSystem 与两个框架现在已经具备的能力，以及阶段一共用的架构决策。决策按主题命名，评审时可以直接引用。[源码基线](#baselines) · [架构决策](#decisions)

<a id="baselines"></a>

## 1. 源码基线

下表是本工作区实际检出并核对过的版本。文中的源码链接都相对工作区根目录。

| 本地检出 | 本次核对的入口 |
|---|---|
| SGLang `700e3eeca346` | 按函数名定位当前的调度和驻留路径。[coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) |
| vLLM `650396c3f6a5` | 核对 backend 与原生 CUDA 核。[HiSparse backend](../vllm/vllm/v1/hisparse/backend.py) |
| DataSystem `14e5e0e3940b` | KV、对象引用与发布路径已经有实现。本文的 `AcquireRead`、设备绑定与清单发布属于拟议的接口。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h) · [worker 发布](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_publish_impl.cpp) |
| DataSystem `abbfde3b6` | 测试环境里实际部署的版本。上面核对过的能力在这个版本里同样存在，客户端接口上的差别见[版本基线与兼容性](hisparse-onload-on-datasystem-版本基线与兼容性.md)，签名见[稳定版本接口说明](hisparse-onload-on-datasystem-稳定版本接口说明.md) |
| BoostKit `7209193b3814` | 核对读快照、写入预留与 NPU 的执行分派。各硬件后端的验证进展见仓库说明。[RuntimeCore](../kvaf_boostkit/runtime/src/runtime.cc) · [执行器调度](../kvaf_boostkit/runtime/execution/execution_dispatcher.cc) · [后端状态](../kvaf_boostkit/README.md) |

## 2. DataSystem 已有什么，离稀疏 onload 还差什么

| 领域 | 现有能力与局限 | 对应的架构决策 |
|---|---|---|
| 对象与写入 | KV 支持 Create、MCreate、Set、MSet、Append、Exist、QuerySize、Expire。NX 遇到已有的键时可能返回成功并保留旧值；批量接口可能部分成功。通用的 KV 允许修改。键最长 1024 字节，字符集受校验器约束。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h)、[Validator](../yuanrong-datasystem/src/datasystem/common/util/validator.h) | 以不可变的版本、内容摘要和操作标识来查证结果；页键使用合法的字符，授权域取自已鉴权的会话（见"数据库可见性"） |
| 位置与引用 | ObjectClient 已经公开 `GetObjMetaInfo`、`GIncreaseRef`、`GDecreaseRef`；worker 的 QueryAndGet 与 EncodeShm 能返回本机共享内存的信息，并持有已有的引用。对象级的引用、TTL、客户端缓冲区各有各的作用域。[ObjectClient](../yuanrong-datasystem/include/datasystem/object_client.h)、[QueryAndGet](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_query_and_get_impl.cpp) | 物理租约必须固定具体的分配和版本，每个读写者在自己的设备进程里绑定（见"绑定与布局"） |
| 放置与内存上限 | worker 有主、从副本与淘汰；远端 Get 可以为远端写入先准备本机的共享内存。已经有迁移与目录换主的逻辑。远端读取会在本地产生副本，如果所有请求都继续保留完整的本地副本，本机 DRAM 仍会耗尽。[远端 Get](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp)、[迁移接收与换主](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.cpp)、[淘汰](../yuanrong-datasystem/src/datasystem/worker/object_cache/worker_oc_eviction_manager.cpp) | 固定本机的字节上限，把写入窗口、读缓存、残缺副本和隔离中的区间都计入（见"放置与窗口"） |
| 本机读取与设备内存 | Get 有字符串、Buffer 等多种重载；本机共享内存的映射取决于路由。CUDA 注册可以关闭，部分分片可能注册失败；主机内存成功锁页之后，仍然要针对目标设备取得有效的读或写映射。`MGetH2D` 以"每个键一个连续的设备缓冲区"为单位，使用外部 stream 时必须持有返回的缓冲区直到完成。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h)、[共享内存分片的锁页](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)、[CUDA 回调](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_host_memory.cpp) | 在可以验证的区间上做映射读取，其余通过有界的暂存搬运（见"绑定与布局"） |
| 传输抽象 | 对象级的 `IDataTransporter`、设备管理、worker 的 URMA、独立 transfer engine 的本地注册与接收方驱动的读取，属于不同的调用路径。Ascend 有 RH2D 的分散读取接口，CUDA 上对应的方法返回不支持。单一的注册接口不能证明 GPU 已经能够从远端直接读取行。[对象传输](../yuanrong-datasystem/src/datasystem/client/object_cache/transport/data_plane/i_data_transporter.h)、[URMA](../yuanrong-datasystem/src/datasystem/common/rdma/urma_manager.cpp)、[Ascend](../yuanrong-datasystem/src/datasystem/common/device/ascend/acl_device_manager.cpp)、[CUDA](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_device_manager.cpp)、[transfer engine](../yuanrong-datasystem/transfer_engine/include/datasystem/transfer_engine/data_plane_backend.h) | 端点的可达性与读写方向分别验证，测量按实际使用的传输协议归类（见"四阶段隔离"与"绑定与布局"） |
| 持久化 | 本地溢写用于内存压力下的周转。写策略还包括不使用二级缓存、同步写穿、异步写回及其可淘汰的变体；持久化接口可以按版本保存、恢复和删除。"异步接受"与"写入后端完成"是两个不同的状态。[写入模式](../yuanrong-datasystem/include/datasystem/object/object_enum.h)、[异步发送](../yuanrong-datasystem/src/datasystem/worker/object_cache/async_send_manager.cpp)、[持久化接口](../yuanrong-datasystem/src/datasystem/common/l2cache/persistence_api.h) | 把 owner 的接收与指定后端的耐久分开报告，按清单校验所有的依赖（见"数据库可见性"） |

工作区里 vLLM-Ascend 的对接证据，是一份针对 v0.13.0rc1 的集成补丁。补丁中的 YuanrongBackend 使用 exist、mget_h2d、mset_d2h 搬运整个块，可以作为对象级接入的参考；本次分析的 vLLM 主仓 HiSparse 没有通过这个补丁提供按层的稀疏读取。[YuanrongBackend 补丁](../yuanrong-datasystem/tests/kvconnector/patch/v0.13.0rc1/0001-Implement-yuanrong-backend.patch) · [DataSystem 的 KVCache 部署示例](../yuanrong-datasystem/docs/source_zh_cn/best_practices/best_practices_for_kvcache.md)

## 3. 框架与算子的现状

| 路径 | 当前实现 | 框架与算子的接入位置 |
|---|---|---|
| vLLM | source、resident、hot 三种行号各有不同的步长。`HiSparseBackend` 可以由平台选择；runtime 从 `cache_ops` 调用 resolve，以及按行的 compact 或 masked gather。connector 的外部匹配入口 `get_num_new_matched_tokens` 在这个检出里返回 `(0,False)`。写入经过 worker 的溢写、行镜像、restore 等路径。[runtime](../vllm/vllm/v1/hisparse/runtime.py)、[connector](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py)、[worker](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py) | 替换的范围包括外部前缀导入、有界的 host 存储、物理块的写入、compact 与 masked 计划、延迟发布和流依赖。只更换 backend 的选择器，无法闭合写回与生命周期 |
| SGLang | 历史位置按请求翻译成 host 位置；单步的融合核可以记录 `int64` 的 miss 源位置、`int32` 的 miss 目的位置和每个请求的计数。`SkipIO` 跳过字节搬运，但驻留状态和 LRU 仍然更新。当前的 `validate_hisparse` 要求关闭 radix cache；PD 接收有直接准入，普通 prefill 的结果也有 staging 入口。[协调器](../sglang/python/sglang/srt/managers/hisparse_coordinator.py)、[单步核](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh)、[配置校验](../sglang/python/sglang/srt/arg_groups/hisparse_hook.py) | 开放通用的可选 IO 插件，框架把本步的热槽隔离到所有平面都成功为止；跨请求导入需要恢复配套的状态、重建索引，并测试短序列的快速路径。外部前缀命中不能靠删除配置检查来启用 |
| BoostKit | 当前 InMemoryMetaManager 的键绑定在定长的槽位上；runtime 按"写入预留、搬运、提交"和"读快照、锁页、释放"工作，执行器里有 URMA AIV、UB.MEM AIV、AICPU 等不同的机制。UB.MEM 的设备映射与 URMA 队列各有自己的资源、生命周期和图方面的约束。[单区域元数据](../kvaf_boostkit/meta_manager/src/in_memory_meta_manager.cc)、[运行时](../kvaf_boostkit/README.md)、[设备映射](../kvaf_boostkit/access_operator/transports/ubmem/device_mapping.cc) | 借鉴读快照、写入的终态和执行器的分派方式。对象的命名、分布式放置、配额与持久化继续由 DataSystem 负责；槽位编号、单个内存注册、固定的 AIV 资源都属于后端的细节 |

<a id="research"></a>

## 4. 研究动机与实验范围

SAC 论文在它的 SGLang、DeepSeek-V3.2、H20 与 CXL 池配置中实现了按层的 top-k 读取，并把新生成的 KV 回写。论文第 4.3.3 节把单个请求的 KV 放在同一台 CXL 设备上，按 GPU rank 轮转分布访问；附录 A 的 RDMA 基线把数据放在本机 DRAM，通过网卡的回环来模拟远端。这个结果支持研究细粒度池化的价值，但没有测量本文的 host URMA 加 PCIe、GPU 的 peer DMA 或 Ascend 950 链路，也没有给出这些路径的带宽门槛。[SAC 原文](../paper_research/papers/arxiv/2026/sac-cxl-sparse-attention-kv/paper.pdf)

阶段一分别测量远端池的容量、整页取回的字节和 PCIe 上的有效行字节。[容量与流量的口径](hisparse-onload-on-datasystem-设计总览.md#capacity) · [双机测量的条件](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

<a id="decisions"></a>

## 5. 架构决策

| 决策 | 采用的方案、取舍与可以复核的条件 |
|---|---|
| 上游接入 | 框架模块保留推理的语义和调度，通过通用的钩子把有效的计划交给可选的插件。算子模块独立实现行的搬运，避免两个上游仓库各自维护每一种设备和 DataSystem 专用的内核。关闭插件时必须通过原生路径的回归；被上游接纳仍然需要各社区的评审 |
| 复用 BoostKit | 借鉴它稳定的访问表、对未决操作的保护和 provider 的结构。两套完整的 DDR 池并排部署会重复保存字节和生命周期；照搬它"单域内键对应槽位"的规则，会限制多个实例之间的共享与迁移。Ascend 的 provider 随第四阶段单独交付 |
| 四阶段隔离 | 阶段一采用可以分别验证的两段：host URMA 与本机 PCIe。后续的拓扑按端点、读写方向和驱动能力逐个开放，保持对象、计划与完成契约的兼容。[各阶段的数据路径与能力门槛](hisparse-onload-on-datasystem-设计总览.md#phases) |
| 放置与窗口 | 逻辑页的身份与本地的物理槽位解耦。不同的对象可以放在不同的 owner 上，按绑定表建立有限的本地窗口。只有存在预算约束时，连续固定区域才可以作为窗口的内部实现。数据集大于本机 DRAM 时，系统仍然必须能够推进，并且可以观察到远端占用增加、本地占用回落 |
| 精确性与发布 | 本步被选中的远端行保持待取状态。框架可以等待、重试、精确重算或显式失败；输出 `-1` 来跳过有效的 top-k、或者下一步才补读，都会改变当前的输出。预留的槽可以分波填充；完成之前不能对后续的读者声明命中。失败时必须使可能已被覆盖的身份失效，排空之后重建 |
| 前缀收养 | 以完整、不可变并且兼容的对象清单导入前缀，按需复制到 HBM 或本地的暂存区。只读的别名只有在物理租约、代次、授权和写时复制都明确时才可以使用。写者按实际拥有分片的一方来确定；所有 TP、PP 的分片必须齐全。可以验证内容相同的复制型布局，可以选一个代表写者 |
| 绑定与布局 | 服务端只返回位置的提示，或者受限并带版本的读写租约。进程内的 `Bind` 根据端点生成设备的映射或队列式的描述符，读和写的方向分别探测。计划同时描述源与目的的布局，完成时带回终态和可以等待的依赖。新增 NPU 或拓扑时复用这组契约 |
| 数据库可见性 | 先完成分片与 owner 的确认，再按策略发布带有摘要和依赖的不可变清单。选择耐久恢复时，校验所有子对象和清单在后端的收据；decode 的暂存、TTL、溢写或单次传输成功，都不足以证明共享的前缀可以恢复 |

<a id="v3-plan"></a>

## 6. 早期算子方案与现行设计的对应关系

早期方案（已经归档）用到的几个名称，与现行设计的对应如下，供查阅旧文档时对照。

| 早期的名称 | 现行设计 |
|---|---|
| `split_plan_by_reach` | [按可达性拆分计划](hisparse-onload-on-datasystem-算子设计.md#op-by-reach)：拆分真实的 miss，两份计划都保留原选择的位置 |
| `compact_masked_plan` | [按掩码压紧计划](hisparse-onload-on-datasystem-算子设计.md#op-by-mask)：按原顺序输出 prefill 掩码选中的源行与目的行以及计数，框架保留未选位置的来源和依赖 |
| `rollback_remote_identity` | [身份回滚](hisparse-onload-on-datasystem-算子设计.md#op-rollback)：清除身份只能防止之后的假命中，旧的字节和 LRU 仍要在隔离的区间排空之后补齐或重建 |
| 融合在解析核里的 `resolve + reach`（vLLM 与 SGLang 各一种） | [vLLM 驻留核扩展](hisparse-onload-on-datasystem-算子设计.md#op-v0)与[SGLang 驻留核扩展](hisparse-onload-on-datasystem-算子设计.md#op-g2b)：两者都必须先识别真实的 miss，并在本层补齐。可选的扩展与适配器的图外分流遵守同一语义 |

早期方案把实现细节分成三份按分工组织的文档，并以编号的任务排列。其中可以采纳的实现细节和反例，已经归并到[设计交叉审视记录](hisparse-onload-on-datasystem-设计交叉审视记录.md)；原文保存在仓库根目录的归档包 `docs_agent_t*.tar.gz` 中。

---

## 附录 · DataSystem 现有的传输与设备抽象

本附录是设计之初对 DataSystem 的盘点，用来判断稀疏换入是否需要新的一层。代码事实仍然有效；由此得出的接口以《DataSystem 改造》第 3 节为准。

### 对象模型与池的能力

| 能力 | 代码事实 | 对换入的含义 |
|---|---|---|
| 对象模型 | 键指向一个不透明的二进制对象，键最长 1024 字节；没有按偏移、长度或版本读取的接口（[kv_client.h](../yuanrong-datasystem/include/datasystem/kv_client.h)） | 一个 host 页对应一个对象；token 的粒度靠对象内的偏移 |
| 内存池 | worker 侧使用 jemalloc 的内存场，每个内存场对应一个 memfd 映射；`shared_memory_size_mb` 默认是 1024 | 这是 L3 的本机 DRAM 池 |
| 淘汰 | 有 clock 与 heat 两种策略，高、低水位为 0.9 与 0.8（[worker_oc_eviction_manager.cpp](../yuanrong-datasystem/src/datasystem/worker/object_cache/worker_oc_eviction_manager.cpp) 中的 `IsObjectEvictable`） | 池的策略由 DataSystem 拥有；可淘汰的判定目前不检查引用计数 |
| 跨节点的副本 | 跨节点的 Get 由本机 worker 从远端拉取，并登记为新的副本；非主的副本被淘汰时直接删除 | 这是 L5 的目录与副本 |
| 位置查询 | `Exist`、`QuerySize`、`GetObjMetaInfo` | 可以作为对象解析的基础，但不直接回答"是否在本机、能否被设备读取" |
| 持久化 | 淘汰会触发向本地文件的溢写，`spill_directory` 为空时关闭；二级缓存可以选择 OBS、SFS 或者不使用 | 可选的下沉层，不是主路径 |
| 租约 | 只有 `ttlSecond` 与 `Expire`；内部有 `GIncreaseRef` 与 `GDecreaseRef`，但没有对外公开的读租约 | 需要补上固定物理区间的读租约 |
| 写入 | `Create / MCreate` 在 worker 的共享内存里建立缓冲区，填写之后用 `Set(buffer)` 发布；`MSet` 一次最多 2000 个键，每个值小于 500 KiB | 整页的写入不需要额外的拷贝 |
| 读取（主机侧） | `Get(keys)` 以零拷贝的方式返回 worker 共享内存的映射 | 只能给出指针，不能写入调用方提供的缓冲区 |
| 读取（设备侧） | `MGetH2D` 对每个键执行一次 `cudaMemcpyAsync` | 整块的复制可以使用；按 token 粒度的 gather 不能使用 |
| 共享内存的注册 | 客户端映射 worker 的共享内存，并调用 `cudaHostRegister`（按 64 MiB 分片，见 [shm_mmap_table_entry.cpp](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)）；可以使用大页 | 注册可以关闭，分片也可能只注册了一部分；一段内存能否被设备直接读取，需要按区间验证 |
| 客户端与 worker 之间的选路 | 同一台机器上传递共享内存的文件描述符；跨机器并且启用 URMA 时走 UB，否则走 TCP | 本机没有 RPC 的开销；跨机是消息的语义 |
| 前缀缓存 | 服务端没有前缀匹配；`kv_event` 发布 `block_hashes`，哈希来自键名的约定 | 前缀的语义完全属于框架 |
| 已有的框架对接 | vLLM-Ascend 的 `YuanrongBackend`：读取用 `mget_h2d`，写入用 `mset_d2h`，都是整块 | 整块复制已经有了雏形；按行读取没有 |

### 四套传输与设备的抽象

| 抽象 | 位置 | 语义的边界 |
|---|---|---|
| 客户端的数据面 `IDataTransporter`（共享内存、TCP、UB） | [i_data_transporter.h](../yuanrong-datasystem/src/datasystem/client/object_cache/transport/data_plane/i_data_transporter.h) | 对象的粒度，目的地是调用方的内存或 worker 的共享内存；没有"按索引数组取子区间" |
| 设备管理 `DeviceManagerBase`（NVIDIA 与 Ascend 两个插件） | [device_manager_base.h](../yuanrong-datasystem/src/datasystem/common/device/device_manager_base.h) | 提供主机内存的分配、异步复制与批量复制，以及点对点接口 `P2PRegisterHostMem`、`P2PImportHostSegment`、`P2PScatterBatchFromRemoteHostMem`（Ascend 有实现，CUDA 返回不支持）。这是最接近设备直接读取的一套，但描述符由主机预先准备，仍然是复制的语义 |
| RDMA 与 UB 的库（UCP、URMA、RH2D） | `yuanrong-datasystem/src/datasystem/common/rdma/` | 全部是消息的语义，以写为主；有内存的注册，但注册的结果没有作为可以寻址的句柄交给设备端的线程 |
| 独立的 `transfer_engine` 中的 `IDataPlaneBackend`（HIXL） | [data_plane_backend.h](../yuanrong-datasystem/transfer_engine/include/datasystem/transfer_engine/data_plane_backend.h) | 注册本地的内存，由接收方驱动读取，带有读租约；只有一个后端，没有接入 KV 客户端的路径 |

### 面向稀疏换入还缺什么

| 需要 | 客户端数据面 | 设备管理 | RDMA 与 UB 的库 | transfer engine | L3 worker |
|---|---|---|---|---|---|
| 把一段池内存注册为设备可达，并返回句柄 | 无 | `P2PRegisterHostMem`（Ascend） | RH2D 的内存注册接口 | `RegisterLocalMemory` | 无 |
| 句柄可以跨进程或跨节点传递 | 无 | `P2pSegmentBase` 可以导入 | 远端的段描述 | 无 | 无 |
| 由键得到"句柄加偏移" | 无 | 无 | 无 | 无 | 无 |
| 设备按索引张量读取 | 无 | 无 | 无 | 无 | 无 |
| 读取期间不能淘汰或删除 | 无 | 无 | 无 | `ReadLeaseTtlMs`（只在本组件内） | 内部的引用计数没有公开 |
| 提前建立本机的副本 | 无 | 无 | 无 | 无 | 无（副本由读取触发） |

四套抽象各有一部分能力，但没有一套是完整的，注册得到的句柄类型也互不兼容。盘点的结论是：不新增一个层，而是在现有的 worker 与客户端之上补齐四类能力——对象版本与位置的查询、固定物理区间的读租约、预取与物化、进程内的设备绑定；设备侧的搬运交给按布局寻址的行搬运算子。

### 现有的框架接入形态

```
 vLLM-Ascend 推理进程                         DataSystem worker（本机）          远端 worker
   AscendStoreConnector                       对象元数据（键 -> 共享内存单元）
     +-- YuanrongBackend       共享内存零拷贝   DRAM 池（jemalloc 内存场）
         exists -> hetero.exist   <--------------> 副本 / 淘汰 / 溢写         <-- UB / TCP --+
         get    -> hetero.mget_h2d                                                             | 远端副本
         put    -> hetero.mset_d2h              （整块、按键搬运）---------------------------+
```

现有的接入对每个键执行一次 H2D 或 D2H，搬运整个块；没有 token 粒度的访问，也没有对外暴露地址表。Yuanrong 后端不接受主机侧的缓冲区，HiSparse 配合 AscendStore 只能使用 memcache 后端。补齐的途径见[上游推进方案](hisparse-onload-on-datasystem-上游推进方案.md)。
