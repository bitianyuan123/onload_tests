# Lab 与 R9 的 DataSystem 单边 READ 实现对照

**对照基线**　本文冻结 Lab `48e166b` 和 R9 `75872e3`。两边都能在 B 借用 DataSystem 原对象，在 A 保留读取所需的物理映射，按本步真实缺行发起 READ。两边的授权协议、设备接线和行槽布局不同。后续 Lab 代码变更与验收以[本轮实现与验证](lab-v3-next.md)为准。

**现场结论**　Lab v3 已在跨机 CTP 环境验证 `arena` 的单边 READ。它将 B 的页预先复制到一块注册内存。直接注册 B 原池、从原池直填 A 的行槽、两端并行访问相邻地址及多口加速，都要分别取证。v3 的结果不能证明其中任何一项。

## 1　版本和职责

| 工程 | Lab | R9 |
|---|---|---|
| onload_tests | [codex/hisparse-lab-pool-read](https://github.com/bitianyuan123/onload_tests/tree/48e166b9945e6e136f9c4ea57b73c80e3569aa78) · `48e166b9945e6e136f9c4ea57b73c80e3569aa78` | [codex/hisparse-r9-compat](https://github.com/bitianyuan123/onload_tests/tree/75872e3ddffee7afed30a2ccc949c45de730b63f) · `75872e3ddffee7afed30a2ccc949c45de730b63f`，执行代码 [7c45b1b](https://github.com/bitianyuan123/onload_tests/commit/7c45b1bc21f525300838f7a360e385391e565812) |
| DataSystem B089 | [codex/hisparse-pool-read-b089](https://github.com/bitianyuan123/yuanrong-datasystem/blob/a6a85130efbbafa4f3455691986e394bf471041f/python/yr/datasystem/hisparse.py) · `a6a85130efbbafa4f3455691986e394bf471041f` | [codex/hisparse-r9-compat-b089](https://github.com/bitianyuan123/yuanrong-datasystem/blob/5c50cdd14138aab4a429ae292067805af2327e1b/python/yr/datasystem/hisparse.py) · `5c50cdd14138aab4a429ae292067805af2327e1b` |
| DataSystem 较新基线 | [codex/hisparse-pool-read-mainline](https://github.com/bitianyuan123/yuanrong-datasystem/tree/a752d93c62b68345120607ee5621987c4ad1583e) | [codex/hisparse-r9-compat-mainline](https://github.com/bitianyuan123/yuanrong-datasystem/tree/b308c674a2b5cb76638d71e210535fcbfdf1f168) |
| 框架和入口 | [原 Lab 45fe4a1](https://gitcode.com/weixin_43325008/hisparse-lab/tree/45fe4a1ccdae192987f0ef3e867b910e5b80cce5) 的 HS-023 轨迹与 HS-074 Worker，配套 [vLLM 31c9d6c](https://github.com/bitianyuan123/vllm/tree/31c9d6cc8950172e767c019109c39cbb39944166)。[回放驱动](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/onload_tests/lab_staged.py)注入 `source.private_batch` | [vLLM bc0c5ce](https://github.com/bitianyuan123/vllm/blob/bc0c5ce6da5296238aff340b3981d209461cc10c/vllm/v1/hisparse/external_source.py) 包含共享前缀释放和池排空。[便携探针](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/onload_tests/portable_onload_probe.py)直接调用公共换入路径，不运行 vLLM Worker |

两个 DataSystem 分支均提供 `ReadLease.shm_region()`。B089 两快照的差异还包括 R9 的[单区间 packed 开关](https://github.com/bitianyuan123/yuanrong-datasystem/blob/5c50cdd14138aab4a429ae292067805af2327e1b/python/yr/datasystem/kv_client.py)及[组相联 owner 提示](https://github.com/bitianyuan123/yuanrong-datasystem/blob/5c50cdd14138aab4a429ae292067805af2327e1b/src/datasystem/worker/object_cache/interval_owner_hints.h)。[Worker 开关](https://github.com/bitianyuan123/yuanrong-datasystem/blob/5c50cdd14138aab4a429ae292067805af2327e1b/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L90-L94)中 `hisparse_owner_hint_entries=0` 默认禁用，组相联路数默认 4，TTL 默认 10 s。`HISPARSE_PACKED_SINGLETONS=1` 允许全为单区间的批次选择 packed。两者影响 SDK 冷读，不能解释已经导入的单边 READ。复测时分别固定两端 Worker、SDK、原生绑定和实际动态库摘要。不要将不同版本的 Python 包、Worker 和 pybind 混装。

### 原生能力的边界

| 层次 | 共同契约 | Lab | R9 |
|---|---|---|---|
| DataSystem | 不可变页、作用域、对象位置、内容租约、SHM 映射和映射 guard | B 的实验进程使用原生 SDK 绑定。`Owner._open` 还依赖 SDK 私有 `_PrivateStore`、`_check_ref` 和 `_reader` | B 的 `OwnerReadPool` 同样在应用侧获取本机租约。`packed` 另走正常 Worker 的区间 Get |
| 远程控制 | 认证、授权、prepare、排空、退役 | 自带 [mTLS 通道](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_control.py)、[Owner 与 DirectSession](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_direct.py) 和连接管理 | 自带[许可表](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/owner_metadata.py)和[请求协议](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/pull_control.py)。认证、可信授权来源、控制连接和失联处置由现场提供 |
| URMA | B 只读注册，A 导入并使用本机目的注册 | [Endpoint](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_fabric.py) 和 [C 端点](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/native/lab_endpoint.c) 直接建链，含 CTP/RTP 配置 | [原生段适配](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/urma_read_segments.py)与 [NativePullBinder](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/pull_native.py) 使用现场已建的 context、Jetty、CQ 和可见性回调 |
| 消费 | 当前 HBM 缺行、目标槽、消费完成事件 | C4 专用的紧凑计划、映射主存消费和混合消费 | `PageTransfer` 支持多布局、staged、GPU READ、B WRITE 及独立后台回填。GPU 授权、目的映射和屏障须外部验证 |

这里的“远端租约”由 **B 本机内容租约、B 端授权、设备段凭据、A 本机索引和完成协议**共同维持。Worker 没有向网络直接发放可供任意客户端 READ 的句柄。两套实现均由 B 端应用进程注册 SDK 的共享映射，未跨进程借用 Worker 已有的 URMA 队列和内存句柄。若 Worker 已登记同一物理页，仍需统计重复登记和设备资源。

## 2　从页元数据到物理地址

`resolve` 在这里有两种含义。R9 前缀准入可按内容键查询 manifest，得到按角色组织的对象引用。Lab 每步执行的 Worker 驻留解析或 `work.bound.resolve()` 处理 HBM 热槽和 miss。Lab 私有页直接使用写回返回的 `ObjectRef`。按步解析驻留不意味着按步远程查 manifest。

```mermaid
sequenceDiagram
    participant W as Worker
    participant A as A Reader
    participant B as B Owner
    participant D as B DataSystem
    participant Q as UDMA
    W->>A: prepare(refs)
    A->>B: fresh identities
    B->>D: locations + scoped reads
    D-->>B: ReadLease + SHM guard
    B-->>A: segments + bindings
    loop decode step / layer
        W->>A: misses + dst
        A->>A: guard, dedup, hot rows
        opt cold rows
            A->>Q: READ list
            Q-->>A: CQEs + visibility
        end
        A-->>W: gather + completion
    end
    W->>A: last user
    A->>A: drain + invalidate
    A->>B: retire tickets
    B->>D: release leases
```

| 操作 | Lab `48e166b` | R9 `75872e3` |
|---|---|---|
| B 端输入与授权 | A 的 `records=[[scope, ref.to_dict()], …]`。B 验证命名空间格式、私有作用域、`data3`、C4 页长、重复键和独占位置。信任已认证的实验对端提供作用域和引用 | 可信准入方先 `OwnerMetadata.install`。服务端 `authorize` 将 `(key,size,digest)` 解析为已有 `(token,ref,handle)`。`OwnerReadPool.prepare` 取得 permit 并核对代次、对象、许可及存活状态。应配置真实 `owner_id` 复核放置 |
| B 端固定 | `acquire_scoped_reads` 批量借读，位置查询按最多 64 键分批。[PoolExports](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_pool.py) 规划共享段。`arena` 拷入发送池后可释放原租约 | [OwnerReadPool](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/read_segments.py) 按读取方分组，给 SDK 预留周转空间，分别限制对象、字节、段数和按系统页计费的注册字节 |
| A 端收到 | `segments=[id,size,wire]` 仅新增，`bindings=[ticket,offset,segment_id]` 与已提交的引用按序对应。`table[ref]=Binding(ticket,region,offset,size)` | `segments=[index,size,descriptor,binary]`，`bindings=[ticket,index,offset,key,size,digest]`。`ReadPoolImports` 验身份、顺序和边界，形成 `ReadSlice`。控制报文携带会话、代次、序号和方向 |
| A 端稳态 | [DirectGather](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_ranges.py) 持页级 guard 和绑定，核对 scope。`_BindingCache` 可复用整组有序源描述，目标和本步范围重验 | [PullTransport](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/pull_transport.py) 检查本地版本与活性。每个导入窗口最多 64 个段，`_Lane` 按目的、流和段集合复用 session。每次计划最多 4,096 个 span，超限切批 |
| 新版本与回收 | `page.users == 1` 时可排空、逐页清行索引、退役 ticket 并释放 guard。整会话关闭可一并收回其余页 | `retain` 计共享用户，最后释放时归还不再自动持有的授权。`discard` 拒绝仍有共享用户的引用。`_retire` 排空相关前后台 session，批量退役并等待确认 |

`ReadLease.shm_region() → (base,length,payload_offset,guard)` 中的 `base` 是 **B 进程本地**映射。`lease` 固定对象内容直到最后一次读完成，`guard` 在注销前保留映射。只保留 guard 会允许对象槽重用。设备描述符必须经受保护的通道导入，不可把一个进程的虚拟地址当另一端可用的本地指针。

```text
p -> page, r = divmod(p, 64)
page -> (scope, immutable ObjectRef) -> segment + payload_offset_in_segment
B value -> payload_offset_in_segment + r*576             [576 B]
B scale -> payload_offset_in_segment + 36864 + r*8        [  8 B]
A       -> registered slab + planned destination offset
j -> block, slot = divmod(j, 64)
HBM value -> block*37440 + slot*576
HBM scale -> block*37440 + 36864 + slot*8
```

一页是 `64 × 584 + 64 = 37,440 B`。元数据粒度仍是不可变对象版本，选中行只是页内偏移。紧凑槽的本地地址由计划给出，不能继续以完整源页步长访问。不同请求可以在授权允许时指向同一页，扇出目标需要逐个填充。跨请求前缀共享还需框架的逻辑引用和最后用户释放。Lab 私有序列不能充当分布式复用的验证。

### 授权撤销与异常

Lab 的双向 TLS 和证书指纹证明通信对端，不能替代 B 对每页的独立授权。若接入多请求服务，应在写入或可信准入时按连接和代次安装可见对象，禁止用收到的 `prepare` 自动创建访问权。R9 已有这套控制接口，许可来源和每端失联策略仍依赖站点实现。两边的硬件可读范围均覆盖整个已登记段，包括相邻对象、空隙及后续复用的空间。单个 ticket 退役只解除软件授权。跨信任域重用前必须排空、撤销导入并注销相关段，或者使用物理隔离的读源。

开始退役时先拒绝新读。确认所有在途 READ、CUDA 消费和可能的后台回填结束，才可回收源和目的。A 最后解除导入，B 最后注销段并释放 guard。遇到未知提交、CQ 超时、排空失败或丢失确认时隔离绑定和资源，不得把 TTL、断连或一次失败返回当作 DMA 已停止的证据。两条路径都不能据此宣称支持跨租户的即时硬件撤权。

## 3　各段到底有没有复制

| 路径 | B 的 CPU 复制 | A 的主存写入与重排 | GPU 消费 |
|---|---|---|---|
| Lab `arena READ` | 每个新版本复制整页到 arena 一次 | A 发 READ 到注册窗口。不开行池时无需额外逐行拼页 | 显式 H2D 后 scatter，或 GPU 从 mapped 主存读取 |
| Lab `borrow READ` | 逐对象注册租约视图，成功时不复制 | 同 arena。注册次数、页边界和 VMA 限制不同 | 同上。v3 的借读注册失败，不能外推 `pool` 也失败 |
| Lab `pool READ` | 借住 B 的页，原映射按整段或对齐窗口只读登记 | [pinned_slab](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_fabric.py#L96-L103) 在 A 申请 CUDA 锁页并对齐，同一块目的内存做 URMA 注册。行缓存是否另有复制取决于模式 | 显式 H2D、mapped 或 hybrid，均经过 A 主存 |
| R9 `packed-rows` | 由 Worker 的区间 Get 实现决定，需独立观测 | SDK 物化紧凑租约后，[fill_packed](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/row_io.py) 复制到行槽。可选原生 unpack 合批校验和复制 | 使用行槽下发 H2D 或 UVA gather |
| R9 `pull-host-rows` | B 注册原池，保留对象租约和许可 | [read_rows](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/pull_transport.py) 直接写已预留的双注册主存槽。槽不足或准入延迟时可使用临时槽、分批 | 同上。仍有 GPU 侧搬运和描述符开销 |
| R9 `pull-gpu-rows` / `write-rows` | 前台分别为 A 发 READ / B 发 WRITE | 前台冷行目标为 HBM。A 的热行池由受预算约束的独立后台 READ 填充。额外 H2H 流量应单独核算 | 仅在设备目标、授权、完成可见性均通过时成立。Lab 不提供这两条路径 |

**节省量要按时间范围核算。** `arena → pool` 主要改变准入时 B 的复制、额外常驻内存和版本更替。两者稳定期都能直接 READ。`compact → mapped` 主要改变 A 的热行重排与 GPU 消费。`mapped → direct` 另减少冷行填池的 CPU 复制。即使 B 不复制、A 不重排，UDMA 写 A 主存和 GPU 经 PCIe 读主存仍有真实字节和等待。绝不能用 `source_copy_bytes=0` 证明整条路径零拷贝。

注册范围与实际有用数据也要分开。[Lab 双 Worker 记录](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/docs/compat/lab-pool-read.md)中 64 页有效对象共 2,396,160 B，整映射按 4 KiB 对齐计费达到 2,753,232,896 B。2 MiB 窗口样本降至 33,554,432 B。数据来自软件注册计划，未测真实锁页量。两边都要求一个对象完整落在已登记的单个范围，跨越已有段边界时应停止该组、排空并重建，不能静默扩大注册或读取范围。

## 4　WR、SGE、完成队列和多口

在这两套代码针对的设备接口里，READ 把一个连续远端区间分发到本地 SGE，WRITE 将本地 SGE 聚合到连续远端目的。结构中有 SGE 列表，不代表这里实现了任意多组离散远端源的一一配对。以两个相隔的 C4 value 为例，不额外搬入间隙就要至少两个 READ WR。可把它们链接在一次 post 中，每个 WR 仍须取得对应成功完成。以下上限是代码的适配限制，实际配置还须满足现场设备能力。

| 机制 | Lab | R9 |
|---|---|---|
| 计划与边界 | [lab_batch.c](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/native/lab_batch.c) 接收 `(source_index,src,dst,n)`。紧凑 ABI 要求 dst 从 0 连续递增。仅在远端段相同且地址连续时续写一条 WR，相邻本地片段再合并 | [urma_pull._plan](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/urma_pull.py) 先检查本地目的不重叠，再按远端源形成连续组。注册段之间保留逻辑隔断。允许多个目的 SGE 和对 GPU 多目标的源扇出 |
| 提交 | 单会话一个发起线程、一组发送队列和 JFC，C 端建 WR 链。READ 最多 6 个本地 SGE，WRITE 最多 13，默认 chain 16、depth 64、cq_batch 16 | [RegisteredReadSession](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/urma_pull.py) 对 READ 限制 6 个目的 SGE、32 个链上 WR，并按 provider 上限缩小。可用[向量队列](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/urma_read_queue.py)统一提交不同源段的 WR |
| 完成 | C 端按序号和槽索引核对乱序 CQE，失败保留已接受的前缀并处理排空。`completion_len=0` 单列，无法据此确认实际字节 | 逐 WR 跟踪状态，每口独立完成，并核对所有口字节和、代次、复用及可见性回调。批量 poll 降低调用频率，未以一条 CQE 替代多条 WR 的完成 |
| 多口 | 可选择单个设备入口。系统 bond 的内部调度不等于应用显式跨口分片 | `batch_routing="contiguous"` 下小请求可按请求亲和或轮转选口。大批优先保留连续 WR 组，失衡时尝试按 WR 负载分配或按字节切分。每口须有匹配的注册、导入、Jetty 和 CQ，隔离前后台队列 |

精确读取的正确分母是本批 **唯一冷源字节**。用 `payload / unique_cold_bytes` 看线上放大，另报目标扇出、跨 tile 重复、SDK 物化、后台回填与重试。全部命中时分母为 0，报告没有冷读。将 `SGE/WR`、`WR/post`、`CQE/非空 poll`、空轮询、设备端口增量和 CPU 核时一起看。少 SGE、少 WR、少 post、少 CQE 是四个不同结果。

## 5　行池与尾部时延

Lab [原生行表](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/native/lab_c4_rows.cpp)的键为会话内页编号和页内行。热行保护、准入、淘汰和发布在 C++ 内完成，页号退役后才能复用。`compact` 将冷行置于周转区前部，复用已有热行位置，分别管理消费窗口。`mapped` 让 GPU 直接读取热槽，冷行仍可先到周转区再复制入池。`direct` 在所有冷行都能准入且有安全连续槽时直填，保留已有双平面分组的边界，碎片时回到周转区。`hybrid` 只给冷行做显式 H2D。`off` 旁路行表。[自动选择](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_row_auto.py)在消费排空后切换，不允许把切换前的临时内容视为新命中。

R9 [行目录](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/row_directory.py)以 `Page(scope,ref,version,layout) + row` 为键，分离槽位和消费者。可配置准入次数、保护比例、历史条数和复用字节距离。[C++ 引擎](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/native/row_engine.cpp)处理输入几何、命中分组、部分 LRU 和重映射，Python 仍持有真实目录、guard、锁和预留/发布流程。默认 Python。`slot_segments=[576,8]` 使用跨整个行池的平面布局，K 个槽中槽 i 的 value 位于 `576*i`，scale 位于 `576*K+8*i`。Lab 的 packed 是安全连续组内按页打包，不能套用这个全局公式。

**并发访问约束。** `48e166b` 的 [NativeRowCache._mixed](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/hisparse_onload/lab_row_cache.py) 以最少热行数选择 mapped 热读与冷传输并行，先持有热槽，确认热事件及冷读后才能交给后续消费。两个逻辑行不重叠，仍可能共享设备的一次访问粒度，尤其是相邻的 8 B scale。R9 [separate_slots](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/row_io.py) 和 [RowCache._stage](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/row_cache.py) 支持按现场确认的绝对地址粒度检查冲突。本轮已在 Lab 增量中对每个热源区间和冷写区间实施同类检查。任一共享粒度就串行。没有平台保证时保持关闭。不要把 CPU cacheline 长度直接当作硬件保证。

## 6　哪些机制值得移植

| R9 实现沿革 | Lab 基线已有部分 | 建议及判定方法 |
|---|---|---|
| `a1ac5a3`、`5c4fd86`、`4b4c973` · 校验与区间策略分离、跨作用域合批及有界持租 | 已有固定 C4 精确读取、内容租约和有界映射。`adaptive` 可允许少量多读，行池限 exact | 优先把 SDK 对照和持租 READ 分开。若要启用多读，按缺行分布估算每减少一个 WR 的额外字节。不能把额外读入的行直接发布成命中 |
| `388957d`、`e39ec3a` · 权限复核、按段复用、共享引用与成批退役 | `pool` 已有原池注册，`prepare` 已合批，整会话 `close` 可收尾。运行期单页 `retire` 一次控制请求 | 多请求接入优先补 B 端授权表、代次、批量退役及丢回复对账。以多请求共享一页、最后用户退出、撤销和旧票据重放为验收，不增加热读远程调用 |
| `21e26ab`、`bae256a`、`f5fca85`、`78d3282` · 有界 READ、向量提交、跨口分配 | Lab 已有 C 原生链、原生 CQ 批量检查及紧凑 ABI | 先确认单口设备饱和或队列积压，再做多口。新增独立 lane 及每口凭据，保留单口。比较总深度固定和每口深度固定两组，故障时只要一口状态未知就不得复用整批目的 |
| `ec49acc`、[58de0a3](https://github.com/bitianyuan123/onload_tests/commit/58de0a3aaadc0a8dc37cf29cd681ba19d19ae775) · 行计划、按目标重映射、分平面与冷热并行 | 已有 C4 原生规划、热行窗口复用和按阈值并行 | 优先减少 Worker 计划导出后的 Python 分组及重复遍历。保留每步新目标和边界校验。区分计算时间和等待，增加按安全粒度退回串行的次数及原因 |
| [d68d257](https://github.com/bitianyuan123/onload_tests/commit/d68d2578d1441c4e0da1ccd189a4f866b29a458a) · SDK 原生解包 | 只适用仍由 SDK 物化紧凑读租约的路径 | 在 packed 对照单独评估。已经 READ 到最终槽的路径无需再做一次 unpack。若改 Lab 为任意离散落槽，须一起修改紧凑目的校验、预留范围、故障回收和 CUDA 消费，不能只替换偏移 |
| `7c45b1b` · C4 移动目标及相同命中率的冷批对照 | 已有 HS-023 回放、latest 合批和配对用例 | 加入集中冷读和分散冷读两组，再回到原轨迹。按唯一冷行、冷页、物理段、最新行和首次绑定给同一批 p99 样本分解耗时 |

## 7　证据和现场对照

| 来源 | 观察结果 | 结论范围 |
|---|---|---|
| 现场脱敏 `archive-v3/versions.txt`、`probes-wrcqe.md` 和 `gaps-unproven.md` | [历史基线 66a6b87](https://github.com/bitianyuan123/onload_tests/commit/66a6b874cbc89f159358dae812300a71f9958643)，跨机 CTP、arena。方向探针 READ 为 673 WR、673 CQE，WRITE 为 129 WR、129 CQE。稳态控制请求分别为 0 和 48。borrow 注册与同机 CTP 对照未通过 | 实际设备证据限该实验。`48e166b` 的 pool、行池及 R9 provider 均不在该次验收内。组合优化还改变了封页及流水语义 |
| [Lab 本机双 Worker](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/docs/compat/lab-pool-validation.json) | 同一 128 步 exact 的 READ 从 arena 切至 pool，B 额外源复制 3,594,240 → 0 B；两者传输 8,254,256 B、23,975 WR | B089 真实 SDK 和 SHM，模拟 URMA 和 CPU 消费。解释源复制变化，不支持跨机带宽结论 |
| [Lab CPU 配对](https://github.com/bitianyuan123/onload_tests/blob/48e166b9945e6e136f9c4ea57b73c80e3569aa78/docs/compat/lab-row-tail-v8.md) | 8 对独立进程，最新行合批把 Worker 调用 161 降至 128，活跃 p99 从 441.53 到 396.87 µs，配对差 95% 区间为 [−121.35, +12.12] µs | 置信区间跨零。没有证据证明开启该项一定改善硬件长尾 |
| [R9 行池计数](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/docs/compat/r9-row-engine.md)与[同直方图对照](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/docs/compat/r9-row-cost.md) | 500 步轮换模拟中分平面让目的 SGE 从 32,000 降至 8,374，WR 和 CQE 仍各 8,187。另两组 95% 命中试验均冷读 467,200 B，冷批分别为 25 和 500 | 软件队列和 CPU 回放。关键量是每步冷批规模和出现次数，不能把相同总体命中率换算成相同 p99 |

### 同机同负载的验证顺序

1. 固定相同机器、方向和拓扑，在各自独立检出和 Worker 环境中运行，前一组排空后再换组。Lab 先在相同传输配置对照 `arena READ / pool READ`，再分别切换行池、消费和流水。保持相同 HBM 初始状态、选择、写回语义、线程与总 DRAM 预算。
2. R9 先按[现场指南](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/docs/compat/r9-pull-field.md)第 1 至 3 节分别核对 B 的 SHM 与 A 的 host READ。`r9_shm_owner_check` 采用真实 SDK 配软件传输。`r9_read_probe --factory site_read:make_probe --route read --target host` 需要现场方向工厂。[插件加载](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/hisparse_onload/providers.py)使用 `hisparse_onload.pull_transports` 下安装的 `site_pull` 工厂，返回 `PullTransport`。工厂需绑定站点鉴权、实际命名空间、设备与完成回调。仓库未随附可直接用于任意现场的这两个工厂。
3. 仅做 staged 时独立比 `packed / packed-rows / pull-host / pull-host-rows`。按[第 4.2 节](https://github.com/bitianyuan123/onload_tests/blob/75872e3ddffee7afed30a2ccc949c45de730b63f/docs/compat/r9-pull-field.md)用 `--layout c4 --page-rows 64 --row-bytes 584`，先跑 `burst / spread` 及移动目标。只设置 584 B 仍为线性布局。该工具不直接执行 HS-023，不能将 R9 探针和 Lab Worker 两张分位数表直接相减。若要比较实现，需导出同一真实缺行序列、扇出、目标和步界，分别走两套驱动，核对每步输出与保护区。
4. 采集准入、首步、持续 decode、最新行步、退役和关闭。按 A/B 控制调用、Worker Get/QueryMeta、源端复制、实际注册字节、端口流量与 CUDA 消费交叉核验。`physical_transport_verified=false` 或缺失硬件归因时只报告软件结果。每臂单独核对注册、授权、临时槽和在途量清零，未知完成的资源应隔离并报告。
