# R9 v15　直接从 DataSystem 原池读取不可变 KV

[现场执行与验收](r9-v15-field.md) · [开发机回放计数](r9-v15-cpu.jsonl) · [Client READ 与队列](r9-v14-design.md) · [Worker 租约](r9-v13-design.md) · [上一版上游分析](r9-upstream-boundaries.md)

## 1　需求分析

A 是推理主机，B 是持有 KV 的 DataSystem Worker。v14 已把 READ 发起器移进 A 的 Client 进程。问题在 B 的 `ExportSnapshot`。每次新建一项物理授权，B 都执行 `mmap → memcpy → 逐口只读注册`，随后释放原对象的读保护。一个进程内多个请求可复用授权，但独立客户端的授权会各复制一次。没有逐步取数 RPC 也可能有可观的准入成本。

对象不可变使多个读者可以共享同一份字节。v14 的快照同时解决了相邻键隔离和物理寿命问题。原始 DS 分配可能是同一 `ShmOwner` 里的紧邻切片，前面有锁与元数据；通用 arena 的注册还允许不同操作。只按逻辑长度检查偏移无法约束已导入凭据的硬件访问范围。v15 把隔离放到分配位置，用物理租约延长原页寿命。

**验收目标**　新的原池授权必须满足 `MR.va == unit.GetPointer() + metadata`，所有端口指向同一份 DS 数据。授权不复制 payload，不为每个读者分配额外整页，不向客户端暴露 DS 通用 arena 的凭据。只有已发布、可读、精确匹配的对象才可获取授权。撤销一个客户端不能让另一个客户端的授权或正在传输的字节失效。

| 阶段 | 快照对照 | 原池按需注册 | 原池预注册 |
|---|---|---|---|
| 写入 | DS 现有布局 | 独立 SHM 页 | 同左，可先注册未公开 MR |
| 新物理授权 | 复制一次，每口注册 | 原地址每口注册 | 首次匹配直接领取，否则按需注册原地址 |
| 同一授权内重复读取 | 按行 READ | 相同 | 相同 |
| 新客户端访问相同前缀 | 独立副本与授权 | 共享物理数据，独立凭据 | 同左，已领取的凭据不复用 |
| 删除与重建 | 原快照单独存活 | 老页由租约持有，新写入换地址 | 同左，未领取注册随原分配注销 |

收益应在**发布、准入、稳定 decode、退出和峰值容量**上分别测量。存量页上的单次 READ 具有相同的 WR 和 CQ 路径，稳态 p99 可能基本相同。预注册将一部分成本移到写入，不能据此宣称总耗时下降。写入本身的网络、D2H、必要的初始数据填充、页尾清零及 staged 的 H2D 仍然存在。

## 2　架构和实现思路

```mermaid
flowchart LR
  subgraph B[DS Worker B]
    W[Create / Publish] --> U[ShmUnit]
    U --> O[ShmOwner]
    O --> P[Payload pages]
    U --> R[ReadReservation]
    L[ReadLedger] --> G[PhysicalPin]
    R -->|take once| G
    G --> H[ShmGuard]
    G --> M[ReadExportRegion]
    M --> O
    M --> E[READ MR per rail]
    E --> P
  end
  subgraph A[Host A]
    C[KVClient] --> A1[Worker A]
    C --> I[DirectImports]
    I --> N[NativeIssuer]
    D[Registered DRAM] -->|H2D| V[HBM]
  end
  A1 -. mode 4 / 5 .-> L
  N -. WR list .-> E
  P ==>|staged| D
  P ==>|RH2D| V
```

### 2.1　物理页与逻辑地址

```text
B  ShmOwner
   base                                                          base+backing
    |   skip   | metadata |       payload       |  zero tail  | unused slack |
               ^          ^                     ^             ^
          unit.pointer    MR.va                 +D            +L
                          <------ hardware READ extent ------->
                          <--- logical object -->
A  page,off = divmod(token, page_rows)
   ref = page.roles[role]             src = MR.va + layout.offset(off)
   target = local_slab + compact_pos  OR    BAR1 + hot_slot_stride * slot + plane_offset
```

令 `D` 为对象数据长度，`M` 为原有 SHM 元数据大小，`P` 为 OS 页长。`L=ceil(D/P)*P`。普通分配保证对齐 `A`，且 P、M 均为 A 的整数倍时，申请 `L + M + P - A`，其他情况预留 `L + M + P - 1`。根据实际首址计算 skip，清零 `[D,L)`，原始 owner 负责分配和释放。`ShmUnit.offset` 和逻辑大小仍对应元数据与 payload。所有对齐计算做溢出和边界校验。逻辑 token 页与 OS 页无固定比例。

| D | P | L | 原池申请量，例 M=A=64 | 旧快照每新增一个物理授权的额外数据页 |
|---:|---:|---:|---:|---:|
| 584 | 4,096 | 4,096 | 8,192 | 4,096 |
| 37,440 | 4,096 | 40,960 | 45,056 | 40,960 |
| 65,536 | 4,096 | 65,536 | 69,632 | 65,536 |
| 37,440 | 65,536 | 65,536 | 131,072 | 65,536 |

这是请求的分配量。实际 DRAM 要看 allocator size class、已驻留页、元数据和回收滞留。跨客户端重用时原池只分配一份，MR 数量仍按独立授权增长。单个很短的对象在 64 KiB 系统页上可能比快照占用更多。应将同一请求、相同可见性和寿命的增量按层组封装，测量 `group / both-pipe / page` 的取舍。不能越过身份或可见性边界合并。保留对照路径用于不适合页隔离的工作负载。

### 2.2　发布、准入和退役

```mermaid
sequenceDiagram
  participant W as Publisher
  participant B as Worker B
  participant P as SHM
  participant A as Worker A
  participant C as Client A
  participant G as GPU
  W->>B: Create / MultiCreate / Publish
  B->>P: allocate + align + clear tail
  opt preregister budget
    B->>P: register READ per rail, keep private
  end
  W->>B: fill / publish
  C->>A: prepare_direct_reads
  A->>B: LeaseRpc + version
  B->>P: Pin + match + charge
  alt reservation matches
    B->>P: Take
  else no reservation
    B->>P: register same VA
  end
  B-->>A: grant + source flags
  A-->>C: ordered grants
  loop step x layer
    C->>P: exact READ
    P-->>C: data + completion
    C->>G: H2D or visibility fence
  end
  C->>C: drain + unimport
  C->>A: release_direct_reads
  A->>B: retire
  B->>P: unregister + release owner
  B-->>A: ACK
  A-->>C: ACK
```

设备返回数据的箭头表示 DMA。RH2D 的数据直接落到 GPU 映射，A CPU 负责发起和检查完成。A Worker 不接收这些字节。固定前缀准入后，命中区间内不发授权 RPC。新增对象和新版本仍要获取授权。写路径沿用已有 DataSystem 协议，原生只读 MR 不允许 WRITE。

## 3　实现设计和 API

| 入口 / 调用者 | 输入 | 处理 | 输出与约束 |
|---|---|---|---|
| `WantsReadPartition`，Create / MultiCreate | 对象键、D | 检查开关及 `IsIndexedMemoryObject`，目标键跳过聚合切片 | 新建 data2 / data3 内存对象进入独立分配。普通 KV 保持原处理 |
| `AllocateMemoryForObject` | 物理键、D、M、缓存类型 | 由 DS allocator 为原生 SHM owner 申请 backing，再 `DistributeReadPartition` | 逻辑切片保存完整物理键、D、M 和 owner。无元数据的临时缓冲、聚合 owner 和特殊设备路径不适用 |
| `AttachShmUnitToObject / SaveBinaryObjectToMemory` | shmId 或 payload | 已创建分区必须匹配键和大小；无 shmId 的新分区只允许初次填入，后续同尺寸重写也换分区 | 版本切换不复用尚有物理租约的内容 |
| `PrepareReadPartition` | 单个未发布切片、口数、预算 | 原生分配完成后调用只读注册，所有凭据保存在 B 端 | 未领取的 `ReadReservation`，可选。超额跳过；部分注册失败撤销。未公开任何访问权 |
| `ManagePackedLeases → ExportSource` | 身份、版本、逻辑大小、session、serial、rails | 鉴权，查对象、Pin、核实发布状态和分区，按 L×rails 扣活动额度 | 领取预注册或新建同址只读 MR。指定分区时，旧布局、版本不符、权限不足均失败 |
| `ReadReservation::Take` | 精确 VA、D、rails、backing、guard | 检查所有口完整与 backing 一致，互斥转交单个授权，释放预注册额度 | `ReadExportRegion` 同时持有底层 owner 和 SHM guard。其他客户端独立注册 |
| `DirectReadGrantPb → pybind → KVClient` | 原有有序 grant 以及新增 bool 字段 9、10 | 校验对象、代次、端点、长度、只读权限和字段组合 | `read_partition` 表示来自隔离原页，`preregistered` 表示领取成功。旧协议缺字段按快照处理 |
| `DirectControl → DirectImports` | `read_transport.options.read_source` | `partition` 或 `snapshot` 强制来源，`any` 兼容旧调用。来源不符在导入前撤回整批 | 原 48 B rail 描述符不变；只有本地 ticket 参与后续按行寻址 |
| `NativeIssuer` | 缺行计划、已导入源、目标窗口 | 多 UDMA 分流、WR list、单连续源多目标 SGE、逐 WR 核对批量 CQE | staged 双注册目的槽或 GPU BAR1。继续支持缓存与冷热重叠 |
| `release_direct_reads → Revoke` | 原 session 与键集、排空证明 | A 停发并解除导入，B 逐口注销，全部成功后解除保护 | 保留重试和按组退役。任何不确定的在途访问均禁止回收 |

### 3.1　注册生命周期与并发

```mermaid
stateDiagram-v2
  [*] --> Allocated
  Allocated --> PrivateMR: pre-register
  Allocated --> Resident: publish
  PrivateMR --> Ready: publish
  PrivateMR --> Retiring: cancel
  Ready --> Held: validate and claim
  Resident --> Held: register
  Held --> Held: READ
  Held --> Retiring: drain and unimport
  Ready --> Retiring: evict unused
  Retiring --> Released: revoke all
  Retiring --> Quarantined: uncertain
  Quarantined --> Released: confirmed retry
  Released --> [*]
```

状态机描述一份注册。原对象可同时有多个独立注册。原页只有在 DS 逻辑对象与所有物理使用者都释放后才能由 allocator 回收。对尚未领取的预注册，销毁时注销失败会保留底层页、端点和额度并记错；当前没有后台强制回收器。已领取的授权走原 mode 5 重试。已经公开的 token 不进入缓存空闲列表。

- `ReadOwner.direct.transaction` 串行化同一 Worker 上的 direct 授权与撤销。对象表用 `TryRLock` 校验并取得 SHM guard。分配阶段用进程内初始化回调，预注册独立预算，不反向持有租约事务锁。回调只在分配隔离对象时读取；READ 热路径没有新增轮询、线程、系统调用或原子计数。
- 预注册仅在创建时写入分区。每口共用同一专用 RM 端点，多连接共享端点身份，独立登记 READ 段。`Take` 只有一个成功者。先计活动租约，再从预注册额度扣减，避免空窗。当前预注册同步发生在分配阶段，持锁和跨页开销需要测量。用 0 关闭预注册后保留原池按需注册。
- 本进程中 `retain_read_cache` 的共享引用仍然合并，跨进程或跨实例复用物理数据。硬件访问权限跟随 MR，独立读者共享同一已公开的 token 会使提前退役的读者继续拥有访问能力。v15 选择独立 MR，实际 provider 对同一地址重叠注册的支持以及代价需要现场检查。
- 只支持已认证、受信任的 DS 集群和遵守协议的生产者。这里隔离的是**新发给 READ 客户端的能力**，没有取消原 DS 写路径已拥有的权限。两级安全条件是只读且有界的 MR，以及协作式停发、排空、解除导入、撤销。B089 与较新 UMDK 的 `udma_u_ungrant_seg / udma_u_free_tid` 存在底层失败仅记录错误的路径。心跳超时、服务重启和 RPC 成功均不能单独证明失联设备的强撤权。监测 UMMU 日志，异常隔离，不能仅凭 TTL 复用。互不信任的写方需分离写权限和 arena。
- 本方案没有修改 durable 数据、磁盘格式、manifest 和框架 page/block 契约。旧进程的授权不可恢复。切换布局需排空、重启匹配服务、以新命名空间重写数据，避免旧布局命中。没有为旧布局做自动迁移或静默快照降级。

## 4　开发者修改点和验证

| 模块 | 实现 |
|---|---|
| B 端存储 | `common/shared_memory/read_partition_layout.h`、`shm_unit.{h,cpp}`；`worker/object_cache/obj_cache_shm_unit.cpp`、`service/worker_oc_service_{create_impl,crud_common_api}.cpp`。主线重平衡查询底层 owner 的实际分配大小。B089 保持原 cacheType 过滤 |
| 权限与传输 | `worker_worker_oc_service_impl.cpp`、`common/rdma/packed_read_export.h`、`urma_manager.{h,cpp}`。原位注册与快照共用撤销状态机。原池只清页尾，新凭据不进入通用 arena 表 |
| SDK | `protos/object_posix.proto`、`pybind_api/pybind_register_kv.cpp`、`python/yr/datasystem/kv_client.py`。协议追加字段，模式 4、5 及请求结构保持不变。两端 Worker、原生 SDK、Python 绑定必须一起更新 |
| 客户端 | [ds_direct.py](../../hisparse_onload/ds_direct.py)、[回放验证](../../onload_tests/read_replay.py)、[B 端证据核验](../../onload_tests/r9_export_evidence.py)。vLLM、SGLang、GPU 算子、WR/CQE 协议均无需改动 |

较新版本核查时 `origin/master` 为 `d880fd19a8bd521b595d2c0a6b8e1dff7337b42e`，已确认是本次主线提交的祖先。B089 的系统鉴权、缓存类型参数和新版的认证开关与重平衡计费沿用各自版本，两个分支共享同一协议。

### 4.1　配置和可观测性

| 设置 | 默认值 | 生效范围 |
|---|---|---|
| `hisparse_direct_read_exports` | false | B 允许认证控制面授权，沿用 v14 |
| `hisparse_direct_read_partition` | false | B 开启后严格导出原生分区。只改配置而不重新发布旧对象会失败 |
| `hisparse_direct_read_preregister_bytes` | 0 | 预注册额外额度，按 L×口数计费，条目上限为 `hisparse_worker_read_lease_entries`。活动授权另外受 `hisparse_worker_read_lease_bytes` 约束 |
| `hisparse_direct_read_preregister_rails` | 0 | 0 选择全部配置口，正值选择首 N 口，必须与计划读取的设备集合一致才能领取 |
| `read_source` | any | 推荐现场两条 Client READ 都固定为 `partition`，快照对照固定为 `snapshot` |
| `hisparse_owner_hint_trace` | false | 只在诊断组开启，发出 `direct_preregister` 与 `direct_export`，记录阶段耗时和计数，不含对象键、地址或授权令牌 |

A 的 `pull_ds_logical_bytes` 统计授权逻辑字节，原 `pull_ds_snapshot_bytes` 改为快照来源的字节，新增 `partition_bytes / partition_grants / preregistered`（同前缀）。这些字段反映授权来源，实际 READ 字节看各口计数。在独占的成功窗口对比 A 与 B，模式 4 应满足 `registered = (changed - prepared) × rails`，模式 5 满足 `revoked = changed`。单独统计写入时的 `direct_preregister`，防止将迁移到写路径的成本误作消失。B 端证据工具核对窗口边界、计数、字节、来源和退役，不代替硬件证明。

### 4.2　已执行验证

以开发机低并发脚本限制编译和内存，以下前缀 `../v15-` 的脚本是相邻工作目录的本机驱动，依赖机器上的编译数据库和缓存。测试源码、回放及现场工具已入仓。不要拿开发机缓存替代生产构建。

| 范围 | 实际执行命令 | 结果 |
|---|---|---|
| 两套 SDK 共享回归 | `bash ../v11-ext`，内部为 `python -B -m pytest -q -rs onload_tests` | 各 1,421 通过、27 跳过、1,173 子测试通过，1 个 vLLM 源码树版本警告 |
| 实际 SHM 分配 | `python3 ../v15-alloc-physical.py`，增量链接 `tests/ut/common/shared_memory/read_partition_test.cpp` | 两版各 4 通过。检查 4 KiB / 64 KiB 布局、溢出、真实 DS allocator、584 / 37,440 / 65,536 B 三种对象原址导出，模拟注销失败时用量不变，确认后恢复 |
| C++ 授权与撤销 | `bash ../v14-gtest`，编译 `g++ -std=c++17 -Wall -Wextra -Werror -Isrc tests/ut/client/packed_read_mode_test.cpp tests/ut/worker/object_cache/packed_read_{lease,cleanup}_test.cpp -lgtest_main -lgtest -pthread` 并执行 | 各 29 通过，覆盖同址两份独立授权、8 线程争用单份预注册、错误几何、部分注册和撤销失败 |
| 端点与 SDK | `bash ../v15-final-check` 运行两版 `tests/ut/common/rdma/urma_read_export_cpu.cc` 模拟 provider 和模块校验，`bash ../v14-runkv` 运行 `python -m unittest test_kv_cache_client.TestReadIntervalBatches` | 两版端点通过，模块元数据 19 / 16，SDK 23 / 24 通过 |
| 编译 | `python3 ../v15-syntax.py gen pybind_register_kv.cpp`；`python3 ../v15-syntax.py arm worker_worker_oc_service_impl.cpp obj_cache_shm_unit.cpp shm_unit.cpp worker_oc_service_create_impl.cpp worker_oc_service_crud_common_api.cpp urma_manager.cpp`；同一命令去掉 arm 并以 pybind_register_kv.cpp 替换最后一项 | 重新生成协议。两版 ARM64 USE_URMA 和 x86 无 URMA 各 6 个关键单元通过 `-fsyntax-only`，最后重查 ARM64 Worker |
| 固定及增长回放 | `python3 -B -m onload_tests.r9_client_loopback --steps 128 --source prepared`，另测 partition / snapshot | 两版两目标共 12 组，各 1,048 个 miss，544 个对象全部退役。每组逻辑授权 8,704 B，模拟快照对照复制 8,704 B，原池两组为 0。预注册命中数由夹具设定，不能外推现场 |

`test_ds_direct_native.py` 在 CPU 上用真实 UMDK 头、模拟设备和原生 C++ 发起线程验证预注册双口 staged / GPU 目标各 128 轮，逐字节检查，覆盖逆序 CQE。A、B 的真实硬件、双机集成、全量 DS 链接、真实模型和 p99 未在本机验证。验收步骤见[任务书](r9-v15-field.md)。

现场任务书中的 14 段 Bash 已做语法检查。三种导出配置各生成 17 份计划，另用合成的 A 回执与 B 日志运行标记和核验命令，均通过。这只验证命令与计数逻辑。
