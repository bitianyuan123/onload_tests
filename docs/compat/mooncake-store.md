# 在 Mooncake Store 上执行 HiSparse 稀疏换入

[后端实现](../../hisparse_onload/mooncake.py) · [注册与传输](../../hisparse_onload/mooncake_transport.py) · [R7 接线和验证](mooncake-transports.md) · [真实 TCP 探针](../../onload_tests/mooncake_probe.py) · [故障测试](../../onload_tests/test_mooncake.py) · [对象和布局](residency-r5-sparse-design.md) · [DataSystem 位置提示与实测](residency-r6-design.md)

## 1　适用范围和决策

长前缀、多请求持续 decode 需要受控的本地窗口。框架只传递本步真正缺失的源行和目标槽。Mooncake Store 已有多对象、多区间读取和可续约的元数据快照，因此本次在共享工程新增传输及存储适配器。沿用现有 HiSparse 纯 Python 页协议、PageTransfer、行算子和校验，进程可以只连接 Mooncake，无需启动 DataSystem worker。保留完整页的共享发布语义。

当前实现面向同一受信租户、独立命名空间、内存副本、整页发布。默认走 staged，配置已授权的设备传输 provider 后可使用 required 模式。支持整页、分块校验、自动选区间、重叠前缀、独占尾页和逻辑引用。主机窗口中的数据可供现有行搬运算子消费。已经用真实 Mooncake CPU 客户端验证，尚未验证 GPU、NPU、RDMA、UB 或双物理机。只有在可控内存和可协调离线回收的测试空间使用。

## 2　源码对照

基于用户指定的 [Mooncake 5370adc8](https://github.com/bitianyuan123/Mooncake/tree/5370adc8975ad6971fc1fa35938d3ae5beef39e8) 和本工程 B089、较新开发线两版 DataSystem。以下 Mooncake 路径对应 C++ Store 的 Python 绑定，不适用于独立 Rust 后端。

| 机制 | DataSystem | Mooncake 与适配选择 |
|---|---|---|
| 分配和位置 | worker 管理对象缓存，master 给出目录和副本。可独立配置本地 reader 和远端 writer。完整副本与临时区间的语义不同 | 客户端贡献 memory segment，master 管理对象、分配及 replica。消费端可以设置 global_segment_size=0，只有供给端贡献主存时更容易验证放置。A 仍需本地读缓冲 |
| 新建对象 | set_immutable、带依赖的清单、逻辑引用，按配置支持持久化 | [Client::Put](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/client_service.cpp#L2323) 使用 PutStart。已有键可返回成功，故上层仍要核对 intent、receipt 和当选清单。只使用 put / put_batch，不调用 upsert |
| 读数据 | 原有 KVClient 按轮取数。[R7](residency-r7-design.md) 的内存索引对象可显式开启同键多段单次提交，worker 负责定位和固定 | [RealClient::get_into_ranges_internal](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/real_client.cpp#L5608) 检查注册目标上界，同一调用按 key 复用元数据，适用的内存路径会调用 SubmitScatterNative。一个批次可含多个 key 和每个 key 的多个区间 |
| 重复定位 | 逻辑 ObjectRef 可长驻。位置和授权按 worker 能力管理 | [RangedReadSnapshot](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/include/pyclient.h#L283) 保存原生 QueryResult，按最早剩余租期的一半刷新。[绑定](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-integration/store/store_py.cpp#L628) 校验客户端归属并锁住同一快照的刷新和读取。应用只有不透明快照 |
| 搬运与完成 | 既有 URMA、staged、站点 RH2D 具有独立注册、排空、GPU 可见性约束 | [TransferEngine](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/include/transfer_engine.h#L159) 支持 segment、注册、批量提交和完成查询。默认由 Store 封装。R7 可单独为冷读选择站点 URMA 传输，owner 端仍由 Store 提供校验过的源。Store、Transfer Engine 和 HiSparse 三层计数分别解释 |
| 保活和删除 | 共享依赖可使用分布式引用管理，私有请求另有作用域 | [MasterService](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/master_service.cpp#L8724) 检查读租约和在途状态，hard pin 阻止常规淘汰。本适配器为新建的所有数据和记录启用 with_hard_pin，独立记录进程内读者计数，删除始终使用 force=False |

**可复用的分界**是不可变的页内容和按次获得的物理读权限。Mooncake snapshot 直接提供后者的版本与续约机制。DataSystem 的 owner 缓存仍需遵守其实际提供的 stale 判定和远端权限契约。不应把任一方的 endpoint、裸指针和内存注册标识写入公共 manifest。

### 从 Store 到 Transfer Engine 和 UB 的逐层对应

| 阶段 | Mooncake C++ 源码 | 对照 DataSystem 和本项目的含义 |
|---|---|---|
| 首次查找和重复使用 | `real_client.cpp::get_into_ranges_internal` 按 key 保存调用内的 metadata_cache，检查目标指针所属可写注册区和剩余容量。按副本路径选择本地 memcpy 或构造 memory_transfers。普通读允许等待期间更新租约的分支通过 BatchQuery 复查副本。快照读由 Python 绑定在下次提交前检查中点刷新，原生调用传入缓存并关闭该轮主动查询刷新 | DS 位置表属于 A worker，命中仍联系 B。Mooncake 的原生快照属于创建它的 Store 客户端，受其租期和并发规则限制。应用 snapshot_reuses 不能换算成省下的 master RPC |
| 数据面提交 | [Client::SubmitScatterNative](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/client_service.cpp#L1904) 转给 [TransferSubmitter](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/transfer_task.cpp#L1699)，按编译和运行配置走 TENT 或传统 engine.submitScatter。原生按 fragment 返回成功长度或错误 | DS 的 ReadKey 在同键上按轮组织，每轮可以批量拉多个对象。Mooncake 有机会把同键离散区间一次提交。一次 Python 调用仍可能产生多次实际搬移 |
| 内存注册和设备选择 | [Store 安装 ub](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-store/src/client_service.cpp#L1208) 时解析设备列表、发现拓扑并安装 transport。`common/client_buffer_allocation.cpp` 在对应构建下调用 ub_allocate_memory。`UbTransport` 按 context 注册并按分片大小和区域边界组织任务 | 需要在各自栈里证明使用了哪套分配器和设备。A 的 Mooncake BufferPool 注册只覆盖其原生传输需要，不能推断已被 CUDA 注册。DS 的 URMA + CUDA 双注册池需另行核验 |
| 硬件投递和通知 | [Kunpeng URMA endpoint](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/src/transport/kunpeng_transport/urma/urma_endpoint.cpp#L982) 用 wr.next 链接多个 WR，一次调用 urma_post_jetty_send_wr。此处每个 WR 源、目标各一个 SGE，逐个启用完成通知 | 这个分支提供链式提交。验证多 SGE、抑制中间 CQE 或多物理口仍需要分别采证。DS 站点 provider 也应逐层记录批、片、WR、SGE、CQE 和可见性 |
| 超时与回收 | [TransferEngine API](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/include/transfer_engine.h#L329) 区分 cancel、任务完成和 freeBatchID。传统 RDMA 已提交的 WR 可在取消后完成，其他传输实现行为不同。批通知还依赖显式启用及后端支持 | 两套实现均应将操作超时和物理排空分开。在 completion、读授权和设备可见性都可证明前，禁止复用地址 |

在现场尝试 `protocol="ub"` 前先核对 [Kunpeng 构建规则](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-transfer-engine/src/transport/kunpeng_transport/CMakeLists.txt)。该快照在找不到 liburma 时包含 mock_urma.cpp 的处理。核实 USE_UB、链接库、运行时实际加载、设备发现、端口统计与故障反证。不要将 ub 协议名、UB.MEM、Ascend transport、NPU MemFabric 和远端直写 GPU 视作等价。当前代码把原生 setup 参数透传，已执行的探针限定 TCP。

## 3　默认 staged 流程与公共接口

~~~mermaid
sequenceDiagram
  participant F as 框架
  participant P as HiSparse 纯 Python 页协议
  participant K as MooncakeClient
  participant M as Mooncake master 与 segment
  F->>P: prefill 写入页内各角色
  P->>K: put_batch 意图、对象和收据
  K->>M: put 或 put_batch，hard pin
  P->>K: 核对依赖并发布整页 manifest
  F->>P: 准入 resolve_snapshot 和 retain
  P->>K: 查询清单或复用只读映射，逐请求复核
  loop 每步每层
    F->>P: ObjectRef、布局和缺行
    alt 完整对象
      P->>K: batch_get_buffer
    else 校验块范围
      P->>K: 多组 key、原偏移和长度
      K->>K: 申请 BufferPool，生成连续目标偏移
      opt 启用快照且键组在预算内
        K->>M: 首次准备，后续由原生层按租约刷新
      end
      K->>M: 同批多键多段 get_into_ranges
    end
    K-->>P: 只读缓冲，保留所有者
    P-->>F: 完整或分块校验，重定位并 gather
    F->>P: attention 后私有追加或 CoW
  end
  F->>P: 排空并释放引用
  P->>K: 私有回收或全局静默后离线回收
~~~

| 输入 | 装配、调用点 | 输出与约束 |
|---|---|---|
| backend、namespace、window_bytes、mooncake | open_store 选择 open_mooncake_store，MooncakeDistributedStore.setup 接收 mooncake 内的关键字 | 返回支持同一 HiSparseStore API 的实例，传输走 Mooncake。根实例额外提供 close、注册源池和挂载存储池接口 |
| page、role、payload、op_id | 页协议写 intent → 数据 → receipt，检查角色和依赖，读回清单。冲突按协议处理 | 不可变 ObjectRef，包含可选 chunk_bytes 和 chunk_digests。各请求通过 snapshot.retain 复核存续 |
| 逻辑行和目标槽 | 保持原页号和行偏移，布局编译成字节跨度。校验块外扩和自动粒度选择沿用共享代码 | 常规整对象走 batch_get_buffer，预注册源池和范围读按 key 分组，保留源、目标和长度的一一对应 |
| [(key, src, n)] | 申请一个装得下全部原生范围的 BufferPool 租约，每个 dst 为分组前原输入次序的前缀和。将 buffer_ptrs、all_keys、all_dst_offsets、all_src_offsets、all_sizes 提交给 Store | 逐维校验实际完成长度，导出只读切片。分段乱序或重键均按原次序返回。SDK 继续验证每个块，R6 直接校验连续目标中的实际字节并交付只读视图，省去多段的二次拼接和等长临时窗口预留 |
| 重复键组 | 在单 client 内按排序后的去重键组管理有界 LRU，命中后调用 get_into_ranges_from_snapshot。预算不足的键组直接 get_into_ranges | 重排和偏移变化仍可复用同组位置快照。同一快照的调用在原生层串行。删除触及的键、关闭均移除快照。准备与删除并发时丢弃旧代结果 |
| 本地守护与结束 | 窗口、主机缓存版本、独立逻辑引用和原生 BufferHandle 共同约束生命周期。仅在读、写、预取和设备拷贝均排空后关闭 | [BufferLeaseViewNative](https://github.com/bitianyuan123/Mooncake/blob/5370adc8975ad6971fc1fa35938d3ae5beef39e8/mooncake-integration/store/buffer_pool.cpp#L206) 持有租约，最后一个 view 释放前不会复用该槽。原生范围读异常或返回短结果时隔离租约与客户端，停止该会话，禁止自动降级和重试 |

### 配置示例

使用当前配套的 HiSparse SDK，或将环境变量 HISPARSE_PROTOCOL_FILE 设置为受信任、只读的本地配套源码文件绝对路径，例如下文的命令。该变量指定的 Python 文件会被执行。不要让远端请求或不受信客户端设置它。Mooncake 库独立安装。只有启用该后端时才加载。

~~~python
from hisparse_onload import open_store, PageTransfer, ReadPolicy

cfg = {
    "backend": "mooncake",
    "namespace": "isolated-hisparse-r6",
    "window_bytes": 4 << 20,
    "profile": True,
    "mooncake": {
        "local_hostname": local_host,
        "metadata_server": "P2PHANDSHAKE",
        "master_server_addr": master_endpoint,
        "global_segment_size": 0,
        "local_buffer_size": 16 << 20,
        "protocol": "tcp",
        "rdma_devices": "",
    },
    "mooncake_options": {
        "ranges": "required",
        "snapshot_keys": 256,
        "remove_timeout_ms": 15000,
    },
}
store = open_store(cfg, require_prefix_candidate=True)
transfer = PageTransfer(store, read_policy=ReadPolicy("auto"), profile=True)
~~~

- 上例假设已有独立供给端，消费端不提供全局容量。推理框架传入相同结构的配置，继续使用既有页和行接口。进程启用 HISPARSE_SPARSE_CHUNK_BYTES 后新写对象才有索引。HISPARSE_READ_POLICY 仍按 0、1、2 控制整页、优先区间、自动选择。HISPARSE_NATIVE_NX_BATCH=1 可启用原生批写。按需配置 HISPARSE_LIVE_MANIFEST_BYTES。
- ranges 默认为 auto。绑定同时具有 get_into_ranges 和 BufferPool 时启用区间，off 固定整页，required 在缺能力时拒绝启动。这个开关仅检查区间能力。rh2d_mode 可选 staged 或 required，主机缓存可选 copy、mooncake 原生目标、dualreg 站点注册。请按 [R7 接线与能力矩阵](mooncake-transports.md) 组合使用。DataSystem worker 整页提升开关须关闭。
- snapshot_keys 默认为 0，按各缓存键组的键数之和计费，最大 1,048,576。开启需要 prepare_get_into_ranges_snapshot 和 get_into_ranges_from_snapshot。该配置限制的是键数，实际元数据占用取决于副本数量及容器大小。SDK 窗口、注册池、客户端 local_buffer_size 与应用热缓存分别核算。
- 监控 profile_snapshot 的 mooncake_range_batches、mooncake_range_keys、mooncake_range_fragments、mooncake_range_bytes、mooncake_snapshot_prepares、mooncake_snapshot_reuses、mooncake_snapshot_keys 及 mooncake_logical_holds。复用计数只表示进入原生快照入口，原生刷新可能继续访问 master。
- 先完成私有 request.close、release 所有读者和读租约，最后 store.close。若开启缓存，结束前先停止调度该 store，等待设备与后台任务排空。任何清理异常均需保留现场并检查实际租约、对象和进程状态。不能在 fork 后沿用客户端。

## 4　安全、开销和推广边界

`packed_intervals=True` 承诺 `compact_view(index, count)` 返回该段组在注册目标中的连续视图。每个视图都保留底层租约，最后一个使用者释放前可能保留整批槽。按原始对象 offset 分别验摘要，检测长度、错序与损坏。读取器缺少该能力时，旧的分离缓冲仍须暂存和拼接。该优化只消除了 SDK 拼接，不消除网络、主机到设备或设备内部搬移。

**切断失败后的进一步操作。** 多段读返回长度异常、提交抛错、单写或批写返回错误时，适配器隔离本会话并持有可能在用的目标或输入。它无法替换原生写入端的取消或远端分配器的隔离机制。特别是 [Mooncake #4491](https://github.com/kvcache-ai/Mooncake/issues/4491) 涉及的迟到写，单靠 Python 无法保证远端槽不会由另一进程复用。出现未知完成应停止该隔离实例的所有读写，由站点验证排空，必要时重建测试实例。禁止对共享生产集群放行，禁止自动切换到新客户端重试。

**共享对象必须使用独占的不可变命名空间。** hard pin 保护常规淘汰，无法提供节点失效后的持久恢复，也不能阻止其他有权限的进程强删或改写。父 store 的引用计数仅覆盖该客户端。跨客户端复用要求租户隔离、统一的硬固定写策略、无外部改写，且仅在所有 reader 退出后由唯一回收者按完整操作清单执行 purge_offline。不得在仍有读者的集群上做在线公共回收。未获得独立权限、容量和静默保障时不要用于生产。未支持 DataSystem 的持久化、分布式依赖计数、在线跨进程 GC、自动恢复。双注册与设备直写已接入适配层，尚需真实站点硬件验收。

当前回收使用 batch_remove(force=False)，已删除对象按幂等处理，仍持有读租约时只重试对应键，按 2 ms 至 200 ms 退避并设置每组超时。默认最长 15 s，不能保证一定成功。SDK 的多个回收阶段可能分别等待。要把退出和清理计入生命周期。禁止为提升吞吐关闭租约或强删。共享对象会一直占用容量，发布前需核算数据、intent、receipt、manifest 和副本。进程故障遗留对象由现场受控的命名空间盘点回收。长期工程方向为有失败恢复的跨进程引用协调、持久化退役清单与按租约批量回收。

进一步优化按热路径定位。对同键离散选择，优先利用单次原生多段读取。重复键组稳定时测量原生快照，随机组应评估排序、LRU 抖动和原生锁串行。连续目标已支持校验后的免拼接视图。站点实施 GPU 直写时要验证目标授权、同步可见性、超时隔离和回收顺序。NPU 还需要独立的目标导出和消费流同步适配。仅凭 Transfer Engine 能接收目的地址不足以开放设备路径。Ascend 的框架限制见[昇腾源码调研](hisparse-ascend-survey.md)。

## 5　开发机复验与现场任务

在共享仓库根目录激活隔离的 Python 3.11 环境。以下命令在无业务的私有测试机执行。探针只启动本机短生命周期 master，绑定回环地址，创建两个真实 Store 客户端，使用随机命名空间，设置 MC_STORE_MEMCPY=0 和测试租期 250 ms。不要调整业务 master 的租期。准备对应版本的 CPU/TCP 构建或配套的正式 wheel 和运行依赖。

~~~bash
export HISPARSE_PROTOCOL_FILE="$DS_TREE/python/yr/datasystem/hisparse.py"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
python -B -m unittest -q onload_tests.test_mooncake
python -m onload_tests.mooncake_probe --master-bin "$MOONCAKE_MASTER" --whole
python -m onload_tests.mooncake_probe --master-bin "$MOONCAKE_MASTER" --snapshot-keys 0
python -m onload_tests.mooncake_probe --master-bin "$MOONCAKE_MASTER" --snapshot-keys 8
~~~

R6 核验使用 mooncake-transfer-engine 0.3.14 的 Python 3.11 x86_64 wheel 和同包 master。wheel 依赖 CUDA 动态链接，本机仅为装载 CPU/TCP 测试进程使用 Toolkit 12.8 的 runtime 和官方驱动链接桩，未使用 CUDA 能力。源码对照固定到上述 fork SHA，未把 wheel 当作该 SHA 的自编译产物。分别使用 B089 和较新开发线纯 Python 协议。每个版本通过 17 项单元测试，覆盖只读缓存、同键多段、乱序键组、拒绝不受支持模式、不可变冲突、缺片、摘要破坏、部分完成隔离、重试及并发删除。每版完成三次独立真实进程探针，结果一致。

| 真实 TCP 测试 | 触及对象的逻辑字节 | 选中行字节 | 换入阶段 SDK 物化字节 | 应用准备 / 复用快照 |
|---|---:|---:|---:|---:|
| 整页 | 221,184 | 20,736 | 221,184 | 0 / 0 |
| 区间 | 221,184 | 20,736 | 20,736 | 0 / 0 |
| 区间加原生快照 | 221,184 | 20,736 | 20,736 | 1 / 11 |

生产端贡献 16 MiB，消费端贡献 0，各使用 4 MiB 客户端缓冲。两个逻辑请求重叠持有同一页的 KV 和 index 两个 9,216 B 对象，各执行 6 步，累计 36 行，范围模式 12 批。清单 GET 一个键，复用一次。两组区间读各有 13,824 B 多段数据直接从目标视图校验，SDK 拼接复制 0 B。读取前使用 [PageSchema](portable-page-schema.md) 绑定两种角色。额外验证私有行 CoW、原共享页未变、清理后前缀消失、逻辑持有与窗口归零。输出 SHA-256 为 `83db7a382696df7c74a1ede688970aa453f4f9065dce20833a147c9aa51604eb`。10.67 倍是该布局下的物化比，不能据此推断吞吐或 p99 改善。两个客户端同进程，master 另进程。没有测物理端口或证明跨机路径。

R7 增加真实原生注册读、注册源池复用及真实 Mooncake 配合模拟 URMA/CUDA 的双模式闭环，数据及命令见 [R7 接线和验证](mooncake-transports.md)。

现场延伸应分别部署独立供给进程和消费进程，校验真实放置，预热和冷启分开。先做同一选行序列的整页、区间、原生快照三组，再加入本机热缓存。记录首个快照、原生租约刷新、同组并发锁等待、B 端容量、校验和拼接 CPU、退出时等待、实际跨机字节与 onload p50/p99。针对随机与热点选择分别比较。异常时不扩大测试范围，不以单机结果代替双机验收。
