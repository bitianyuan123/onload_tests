# R7　同一 KV 对象的多区间读与跨后端换入

[现场任务与命令](residency-r7-field.md) · [逐轮记录](r7-local-results.jsonl) · [页契约](portable-page-schema.md) · [Mooncake 注册与传输](mooncake-transports.md) · [昇腾接入](r7-ascend-bridge.md) · [R6 位置提示基线](residency-r6-design.md)

## 1　需求分析与决策

长上下文并发 decode 的约束是 A 的 HBM 和本机主存同时受限。希望保留整页前缀共享、按层的不可变对象和私有增量写回，又能只取本步缺行。R6 在同一键上有三个离散区间时，要么分三轮读再拼接，要么读取两个间隙。对象不变时，可以在一份读计划内共享身份、位置、源端固定和物理读窗口。R7 在 DataSystem 两条开发线加入这一入口，默认关闭，先在隔离环境验证。

**“一次”的单位是一个有界批次中的一个对象。** 一个请求可涉及多层、多角色、多 owner。一次准入解析累计前缀，后续每步不重新解析整张 manifest。一次批量 SDK 调用内，合格的同键区间对应一份计划、一份紧凑只读租约和一次成功的源端固定。A 已有完整对象或命中有效位置提示时可零次查目录。冷键一起定位，跨 master 分区可产生多次 RPC，每个 owner 分别拉取。切批、同键不同计划、整页混合、过期拒绝和重试均要另计。租约不跨 decode 步长期占用远端物理地址。

| 路径 | 已落地 | 证据边界 |
|---|---|---|
| DataSystem B089、主线 | SDK、原生绑定、Get v1、按 owner 分组、B 多区间固定及 URMA gather、版本拒绝与保留 | B089 真实双 worker 回环 CPU/TCP、ARM64 编译。主线定向编译与单测。真实 UDMA、双口、GPU 未验收 |
| staged | A 按需取得连续缓冲，按原页偏移重定位行。整页热缓存另行准入 | Get v1 仍有 A worker 到客户端的 payload 边界。原生连续视图仅消除 SDK 再拼接 |
| RH2D required | B 可对本地对象执行相同的多区间读，再由受权 provider 向 A 设备写选中行。无隐式主机回退 | 真实 B 本地 SDK 及模拟双轨与故障测试。GPU 目标授权、URMA 和消费流可见性待现场 |
| Mooncake | 原生 get_into_ranges、快照复用、注册主机槽、B 注册源池、可选自有存储段、两种传输模式 | 真实 TCP、原生注册普通主机内存，CUDA pin、外部 WR 和设备端模拟。自有段挂载需对应源码构建 |
| vLLM、SGLang | 保留已有框架钩子，复用后端工厂、缺行计划与 PageTransfer | CPU 执行实际框架适配器。SGLang 设备计划用替身，未验模型或 HiCache 工厂自动接入 |
| vLLM-Ascend、LMCache-Ascend | 新增 eager 显式页发布及绑定，C8 有界映射窗口。LMCache 单平面 CPU 页交换函数 | 仍需调度集成方提供页身份，原 Host 镜像仍全量，未实现自动扩容、NPU 直写、MP 服务或 IPC |

## 2　实现思路与架构

~~~mermaid
flowchart TB
  V[vLLM 热块与 CoW] --> R[模型 resolver 先查 HBM]
  S[SGLang 请求行表] --> R
  N[vLLM-Ascend eager] --> R
  L[LMCache 已锁 CPU 页] --- X[AscendPageSource]
  R -->|全命中| A[attention]
  R -->|物理缺行| P[页身份与角色 目标槽]
  P --> X
  X --> T
  P --> T[PageTransfer 校验布局与计划]
  T --> H{A 有已验证热页}
  H -->|允许命中| G[本机行搬运或 AIV]
  H -->|staged 缺行| K[Store 按对象取校验块]
  H -->|纯 required| O[B 请求授权与源租约]
  O --> K
  K --> D[DataSystem 目录与 owner]
  K --> M[Mooncake 快照与副本]
  D --> C[已验证的紧凑视图]
  M --> C
  C -->|A| G
  C -->|B| U[受限 WRITE 与 CQ 排空]
  U --> F[目标消费流可见]
  G --> F
  F --> A
  A --> W[新增行写回 私有尾页]
  W --> I[封存对象 共享整页显式发布]
~~~

用例有三类。长前缀被多个请求复用时，每个请求独立保留引用，同一页可共享物理副本。持续 decode 时每层每步先解析驻留，只有 miss 才产生传输。故障或回收时先停止准入，再等待所有引用、排队传输和目标可见性，结果不明就隔离。全命中不发 I/O，纯 required 不读 A 主存缓存。混合命中单列。

### 能共用到哪一层

| 接口或职责 | 共同语义 | 留给后端的实现 |
|---|---|---|
| 身份和寻址 | PageSchema v1、模型兼容摘要、TP、层、压缩率、累计前缀、role、编码、形状、有效段。物理地址不入键 | vLLM、SGLang、Ascend 分别从 block、请求映射和 Host 物理行恢复逻辑身份，负责有效行及 CoW |
| 元数据和放置 | manifest 只指向已提交对象。ObjectRef 含不可变键、尺寸、摘要和可选分块索引。错误代次不能读取 | DS 固定写入端、目录和提示，Mooncake master 选副本与有期限的元数据快照。位置只作提示，不作为权限 |
| 分布式管理 | namespace 加可信身份，按请求授权、撤销和排空。长寿命逻辑引用保护可达性，短寿命物理租约保护字节 | DS 节点版本与本地授权表，Mooncake 受控租户、锁定客户端缓冲和协调回收。两目录未互通，跨存储迁移须重新验证、提交和发布 |
| 传输 | 原页区间、目标区间、容量、完成、错误、取消后排空。整批成功才允许消费 | CPU 拷贝、PCIe H2D、URMA WRITE 和 NPU AIV 分开实现。RDMA、UB.mem、其他 PCIe P2P 后端须分别提供注册、授权、写序与可见性，不能仅凭总线型号启用 |
| 特性协商 | [negotiate](../../hisparse_onload/session.py) 返回 backend、device、route、placement、durable、intervals、owner_batch_limit、host_fill、window_bytes 和 version | 这是本进程软件配置快照。协商成功之后还需验证对端协议、目标注册和实测路径。缺少硬约束即拒绝 |

借鉴 Mooncake 的同键多个源偏移共用一次目录结果、用户指定目标偏移、按批拿到连续缓冲以及有界位置快照。在 DataSystem 复用原有身份与鉴权，目录授权不移到推理框架。反向让 Mooncake 复用分块校验、预算约束、清单复用、私有尾页、共享异步写回、缓存准入、批量 owner、链式提交和完成隔离。写入批量和快照按后端能力开启。DS 的 worker 副本提升和 Mooncake 的位置快照不可互换。

~~~mermaid
classDiagram
  class PageSchema {
    page_key(prefix)
    bind_manifest(destination, roles)
  }
  class AdmittedPrefix {
    reference(page, role)
    gather(misses, destinations)
  }
  class MissingRows {
    int page
    str role
    pairs
  }
  class PageTransfer {
    gather_batch(items)
    write()
  }
  class Store {
    resolve_snapshot(keys)
    acquire_sparse_reads(plans)
    publish_manifest()
  }
  class ReadLease {
    view
    ranges
    release()
  }
  AdmittedPrefix --> PageSchema
  AdmittedPrefix --> MissingRows
  AdmittedPrefix --> PageTransfer
  AscendPageSource --> PageTransfer
  PageTransfer --> Store
  Store --> ReadLease
  Store <|.. HiSparseStore
  Store <|.. MooncakeStore
~~~

图中 Store 表示结构化协议，未引入新的抽象基类。当前公共实现使用 DataSystem 的 Python 页协议文件，Mooncake 可以独立启动，通过 `HISPARSE_PROTOCOL_FILE` 指向匹配文件。若推进社区，先独立发布协议、布局测试向量和失败用例，再按插件注册各适配器。跨语言线上 ABI、统一分布式锁服务和跨存储透明迁移均未实现。

## 3　实现设计与字段流

~~~python
from hisparse_onload import MissingRows, admit_prefix, negotiate

caps = negotiate(tx, "cuda", require_direct=strict_direct)
with admit_prefix(tx, stored, hot, cumulative_prefixes, device="cuda",
                  require_direct=strict_direct) as request:
    for step in steps:
        misses = [MissingRows(page, role, pairs) for page, role, pairs in step.misses]
        request.gather(misses, step.destinations, stream=step.stream, request_id=step.request_id)
        step.attention()
~~~

示例为框架接线，`tx` 是已配置的 PageTransfer。实际可执行回放见 [portable_onload_probe](../../onload_tests/portable_onload_probe.py)。`admit_prefix` 每层每 TP 分片保留最长连续前缀，调用方检查 `len(request)`，缺口后由框架重算或使用自己的尾页。CPU/CUDA 使用此入口，NPU 用 [AscendPageSource.admit](../../hisparse_onload/ascend.py) 绑定已知块。strict direct 排除混合命中。`require_packed` 只证明本地 reader，远端 owner 的 packed 需实际回执。

| 过程和输入 | 模块内处理 | 输出交给下游 |
|---|---|---|
| storage.page_key(prefix) | 规范化存储布局指纹和累计前缀，按逻辑页序批量 resolve_snapshot，遇首个洞停止 retain | 每页 role → ObjectRef 与逻辑持有者，目标布局由 bind_manifest 逐角色检查 |
| resolver → MissingRows(page,role,pairs) | pairs 为页内源行和目标物理行。按页角色合并，用两套布局 compile_spans，核对设备、边界及不同角色目标地址冲突 | PageTransfer.gather_batch 的每项为 ref、目标缓冲、源布局、目标布局、pairs |
| choose_ranges(ref,spans,policy) | 仅计算有效字节段，向校验块边界取整并取并集，按最大段数、合并和整读阈值选择 | 原对象字节坐标的有序 (offset,length)，不为每行创建对象或租约 |
| acquire_sparse_reads(plans) | 一次预算预留，分离整页和局部计划。按每项长度、对象身份、块摘要验证。任一项失败释放已取得结果 | 只读 lease.view 和 lease.ranges，统计实际调用、键数、物化、拼接、校验和回退 |
| RangeMap → gather_rows 或 B 端 WRITE | 原偏移 x 映射为前面各段长度之和加 x 减本段起点。目标仍按热槽字节步长和段偏移定位 | 搬运完成与消费流依赖。attention 索引仍按模型自己的 stride 生成。失败停止本步 |
| 设备新增行、尾页与共享页 | write_blocks 只搬行，commit 成功后更新页引用和有效行。所有必需角色完整再 publish。私有增量可累积至封页 | 本请求新页表和可选共享 manifest。发布、清理和异步排空分别计时 |

例如一页 64 行，每行 576 B，选择 0、2、4 行。原偏移为 0、1152、2304，三个块紧凑放在 0、576、1152。传 1728 B，跨间隙读 2880 B，整页 36864 B。块宽更大、C4 中不同段或不足一块的尾部需要按实际索引重算。逻辑行号和块内偏移规则不变。

### 时序与故障边界

~~~mermaid
sequenceDiagram
  participant F as 框架
  participant A as A SDK 与 worker
  participant M as master
  participant B as B owner
  participant D as A 设备
  F->>A: 批量准入累计前缀并 retain
  loop 每步每层 有真实 miss
    F->>A: 页角色 行对 目标授权
    alt staged 远端冷页
      opt 无有效位置提示
        A->>M: 仅冷键 QueryMeta 不登记整页
        M-->>A: owner 与创建版本
      end
      A->>B: 每 owner 一个向量请求
      B->>B: 每键检查并固定一次
      B-->>A: 紧凑字节和协议确认
      A->>A: 验证各块并重映射
      A->>D: 行拷贝
    else required
      A->>B: 授权的目标区间与原页 spans
      B->>B: 本机按对象读并验证 重映射
      B->>D: 分轨 WRITE
      B-->>A: 完成回执及计数
    end
    D-->>F: 确认消费流可见后执行 attention
  end
  F->>A: 等待写回与传输排空 释放引用
~~~

~~~mermaid
stateDiagram-v2
  [*] --> Held: 逻辑准入
  Held --> Reserved: 有缺行且预算足
  Reserved --> Pinned: 授权与源版本正确
  Pinned --> Submitted: 投递
  Pinned --> Failed: 拒绝且未投递
  Submitted --> Drained: 所有完成可核对
  Submitted --> Quarantine: 超时或未知前缀
  Drained --> Held: 校验与消费依赖成功
  Drained --> Failed: 短写或摘要错误
  Failed --> [*]: 屏蔽本步且安全释放
  Held --> [*]: 请求排空
  Quarantine --> [*]: 仅经确认排空及受控恢复
~~~

租约与完成的单位不同。一个逻辑页可以被多个请求保留，一次读取可有多条 WR。完成之前不能覆盖源、目标或注册凭证。校验前可能已有部分目标被修改，错误时整步不可执行 attention，重建污染的热槽。普通重试仅允许已证明尚未写入的失败，或已确认排空后开启新操作。

## 4　详细设计与修改点

### DataSystem 客户端、路由和源

两条线的 [B089 SDK 指南](https://github.com/bitianyuan123/yuanrong-datasystem/blob/32af62a0b4890fda9e0452de2d3d4ce96fa7d66c/docs/source_zh_cn/best_practices/hisparse_host_pool.md) 与 [主线 SDK 指南](https://github.com/bitianyuan123/yuanrong-datasystem/blob/56a7ed3a43ab6494355670eb456bc5029f01e0ec/docs/source_zh_cn/best_practices/hisparse_host_pool.md) 使用同一应用 API。R6 老调用方保持原路径。

1. 写入方先用 `HISPARSE_SPARSE_CHUNK_BYTES` 建立分块 SHA-256 索引。显式 `packed_intervals=True` 优先于 `HISPARSE_PACKED_INTERVALS=1`。显式开启不支持持久对象，旧对象和整页走原有接口。生产默认关闭，升级须重建协议生成物、原生 client、pybind、SDK 和两端 worker。不能混装新旧 worker 做 URMA 实验。
2. `python/yr/datasystem/hisparse.py` 的 `_packed_batches` 对重复键的不同计划切批。每键最多 256 段，每批最多 10000 段和 64 MiB，多段单计划超限直接报错。所有键各一段时沿用单段接口，密集页保留整读。高层按原坐标做区间并集，低层 `kv_client.py::read_intervals` 按键排序、拒绝重复或重叠并恢复调用顺序，`compact_view` 只向有序的连续组交付只读缓冲。下游只读期间持有整个底层缓冲。
3. `ObjectClientImpl::ReadPackedIntervals` 生成唯一键、每键段数 `GetReqPb.read_interval_counts` 和扁平 offset、size。拒绝备用 worker、长度溢出、非正长度、无多段键及不完整的回执。客户端和 owner 两级都要收到 `read_interval_version=1`。旧 owner 会看到从对象末尾开始的非空单段哨兵，防止按旧协议误读。此防护不能代替成套发布。
4. `WorkerOcServiceGetImpl::GetPacked` 在认证并构造租户名字后校验整个向量，只允许可识别的内存索引对象。先尝试完整本机源，再按带租户键查有界位置表，未命中键执行批量 `QueryMetadataFromMaster`，跳过登记整页副本。命中的 owner 提示携带数据大小与创建版本，不能授权读取。按位置分组，当前按组顺序执行 `FetchPacked`。每组一个 BatchGetObjectRemote，首项携带紧凑目标描述。过期位置被明确拒绝后作废提示，禁用提示重新定位整批一次。握手重连有界，结果不确定的 DMA 不重放。
5. `packed_intervals.h::Pin` 在短读锁内取得 ShmUnit 和 ShmGuard，检查发布、完整性、类型、版本、尺寸和模式。B 的 `ReadPackedSources` 对整批逐键固定，再构造所有源段。TCP 对每键复制紧凑 payload。URMA 从对象数据区加原偏移发起 gather，写入 A 每 owner 独占的有界临时 SHM，跳过对象头。A 校验每项序号、创建版本、长度和载体，归还本地客户端后按原块序号逐块验摘要。失败不交付部分租约。
6. `ReadPolicy` 把分轮和增加 SGE 的边际成本分离。令 n 为段数，T 为覆盖字节，F 为固定代价，R 为多一次调用的等价字节，S 为一个额外源段的等价字节。auto 在 packed 下使用 S，分轮时用 R，阈值取显式 gap 与对应边际成本的较大值。超过段数上限保留最大的间隙。若 `T + F + (n-1) × 边际成本` 超过页预算（默认 65%）就整读。分轮还检查双缓冲。显式 sparse 仍受校验块、段数和显式 gap 约束。R、S、F 默认零，用实机同字节曲线分别标定，不能直接沿用 R6 的 RPC 成本。

### URMA 与设备直写

| 层级 | 合并的对象 | 不能省略的检查 |
|---|---|---|
| DS worker gather | 每组最多 256 个源项，再按当前实现每 WR 最多 13 个源 SGE 生成 WR 链。B 使用既有 UrmaGatherWrite / WaitGather | 校验源注册范围、对象头和目标偏移。各 WR 保留完成信号，逐项核对和排空。多 SGE、一次 doorbell、一次 poll 取回多个 CQE 是三种不同优化 |
| 外部 registered provider | 原始缺行先在 B 变为验证后的紧凑偏移。仅当目的连续且同一授权范围时可共用多源 WR。按 rail 做分流和分片，链长度与 CQ 批宽独立 | 硬件能力约束 max_src_sge、max_wr_bytes、queue_depth。链式 post 默认 1，cq_batch 默认 16。不能用最后一个成功 CQE 推断整批所有连接成功 |
| 失败处理 | B 保留未确认事件可访问的源，A 对已暴露但收不到安全确认的 SHM 隔离，后续相关 DMA 路径关闭 | `packed::Fence` 是进程内故障隔离，不能自动回收。外部设备区间由 provider 保留到可信排空。短写、错 WR、迟到、单路错误、无流可见性全部阻止本步 |

主线同步补齐 gather 的注册段边界、地址溢出、投递尝试状态与未决事件保护。B089 复用原有 gather 管理器。原生 worker 的 WR 完成和外部 [URMA owner](../../hisparse_onload/urma_owner.py) 的轮询配置分别计量。当前没有引入无信号 WR，也不保证 DS worker 的一批自然跨两块 UDMA 设备。硬件结论要看每端口差分与故障反证。

通知与调度以减少提交次数和空轮询为先。ARMv9 上先让队列、内存和处理线程在同一 NUMA 域，避免一个共享原子计数器由全部连接写入。原子发布只用于状态交接，不代替设备可见性。诊断时按队列汇总再合并，忙等只做有界短扫，记录空 poll、唤醒延迟、CPU 和 p99。当前隔离标志只在异常时写入。新的线程亲和策略、跨 owner 并发和硬件无信号完成均待有证据后决定。

### Mooncake 与昇腾

- [存储与传输的实际 API](mooncake-transports.md) 分开 A 的 CUDA pinned 热槽、B 的长期注册 BufferPool、自有全局存储段和 GPU 热槽。原生 `register_buffer`、站点 `register_source_pool` 和 `mount_segment(buffer_ptr=...)` 生命周期各自独立。自有存储段需要具备对应 API 和 CUDA 的节点。B 无 GPU 时不强迫全局段 CUDA pin。B 的原生物化仍存在，取副本描述符无法证明外部 CQ 完成前副本不会迁移或回收。
- `mooncake_options.ranges=required` 约束原生区间 API，`rh2d_mode=required` 约束设备直写。固定逻辑引用、原生位置快照、客户端 BufferHandle 和站点临时访问授权不可互代。源池空间不足时拒绝，未完成的原生请求隔离整个受影响缓冲。存储段仅允许确认全租户静止后离线卸载。
- [Ascend worker 改动](r7-ascend-bridge.md) 复用原生 resolver、映射窗口和 AIV。LMCache 仅通过 `publish_lmcache_group`、`restore_lmcache_group` 交换已持有的 CPU 页。解除全量 Host 池仍需调度端稳定页身份与代次、私有尾页重映射、镜像和 CoW 目的地改造、发布确认及回收联动。

## 5　开发验证与性能结论

[本机数据](r7-local-results.jsonl) 为隔离开发机生成的合成数据。B089 在同一 x86 虚拟机以 etcd、独立 A/B worker 和真实 SDK 运行 CPU/TCP，相关目标以低资源开发参数构建，服务与探针共用两个逻辑 CPU。启用 worker batch get、4096 项提示、2000 ms TTL、提示诊断和 VLOG 1。每轮 8 个对象、每页 16 × 576 B，每批抽 4 键、每键取 3 个相隔一块的区间，seed 917。每组预热 8 次，计时 120 次，测 `acquire_sparse_reads`，每次计时外逐段验证并释放，每 30 次及边界复核位置。三条路径六种顺序各执行一轮。下表取每轮 nearest-rank 分位数的中位数，未合并样本。

| 方法 | 每批调用 / 键次 | 物化 / SDK 拼接 B | 窗口峰值 B | p50 / p99 ms | 调用线程 CPU p50 ms | native / 摘要 p50 ms |
|---|---:|---:|---:|---:|---:|---:|
| legacy 分轮 | 3 / 12 | 6912 / 6912 | 13824 | 12.698 / 20.241 | 2.094 | 12.162 / 0.216 |
| merged 跨间隙 | 1 / 4 | 11520 / 0 | 11520 | 4.092 / 7.689 | 0.789 | 3.834 / 0.107 |
| packed 多区间 | 1 / 4 | 6912 / 0 | 9216 | 2.552 / 5.756 | 0.677 | 2.316 / 0.090 |

- 窗口峰值包含 9216 B 测试页发布。packed 比合并少物化 40%，对分轮节省两次原生调用。最终 6 轮 p99 均优于分轮，5 轮优于合并，另 1 轮为 9.713 对 7.424 ms。访问记录修复前的试跑单列为 `before_access_record`，不可混入 `final`。两次实验基线波动大，且 worker 分发、目录、校验和 payload 路径同时变化，不能归因为纯带宽或预言现场收益。调用线程 CPU 不含 worker 总成本。
- 恢复探针每次每键两段，共 6 次 Get、16 段。两端 trace 摘要相同，冷、混合、热、同键重建、新提示、过期的 QueryMeta 事件为 1/1/0/1/0/1。重建时 B 拒绝旧代后才定位成功。A 无整页副本。最终同进程组另计 804 次 4 键 12 段的调用，包含 768 次三路实验中的 packed 和 36 次公共回放，787 次全命中提示、17 次全冷。探针本身不推断位置提示是否生效。
- 边界试跑 2/12/13/14/64/256 段，再验 2/14/64 段。计数修正后另用两种开关和 576/4096 B 校验块跑通四组双 worker 探针，再次核对单键 13/14/26/27 段和两键各 127/128/129 段，全部通过并释放窗口。B 本地源探针两对象四段一次取 2304 B，无 SDK 拼接。CPU 数据不能证明发生过 SGE 或设备 DMA。
- 开发验证包括两版 C++ packed 单测各 6 项，Python 页 SDK 主线 115 项、B089 116 项，项目发现各 694 项、各跳过 14 项。框架 CPU 用例每版 vLLM 24 项、SGLang 39 项。独立的 Mooncake 0.3.14 TCP 环境另跑两版协议与框架、传输及桥接用例，和默认套件有重叠。B089 对五个改动单元使用 Neoverse N2、USE_URMA 与配套头文件交叉编译，主线只做客户端、pybind、worker、URMA mock 管理器和 wrapper 的定向编译，未重链整套主线集群。
- 同一 32 步混合轨迹（4 个对象、每页 64 行、每步每对象 3 行、576 B/行、seed 1、预热 4）在真实 B089 双 worker 和 Mooncake TCP 双客户端得到同一整目标摘要 `8d82ccb6e1a56e0b9a06e43d7a33c4b21c8010fa6a7640a29e01dc2734073648`。DS 分轮为 96 次原生调用、384 键次、221184 B 拼接。两套 packed 均为 32 次原生调用、128 键次、384 段、221184 B 物化、零 SDK 拼接。全命中控制未触发取数。Mooncake 早期通用计数把 384 段误记为 384 键次，发现后以原生分组数修正并复测，旧数列单独标注 before_counter_fix。两套环境的进程结构、客户端和传输开销不同，不据此给后端排名。
- 独立 Mooncake 运行每版协议 52 项通过，包含双客户端、两框架、设备传输模拟和公共回放。C8 在真实 B089 和 Mooncake 上各选中并物化 1968 B，整目标摘要相同。全部是 CPU 硬件测量。
- 复算时按 series、run、position 分组。命令及实机验收规则见[现场任务](residency-r7-field.md)。

~~~bash
python3 - <<'PY'
import json, statistics
with open("docs/compat/r7-local-results.jsonl") as f:
    rows = [x for x in map(json.loads, f) if x["series"] == "final"]
assert len(rows) == 18 and len({x["workload_sha256"] for x in rows}) == 1
for m in ("legacy", "merged", "packed"):
    group = [x for x in rows if x["mode"] == m]
    assert {x["run"] for x in group} == set(range(6))
    print(m, [round(statistics.median(x["wall_ns"][q] for x in group) / 1e6, 3)
              for q in ("p50", "p99")])
PY
~~~
