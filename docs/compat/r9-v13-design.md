# R9 v13 ｜DataSystem 管理物理读租约

> [v14 更新](r9-v14-design.md) 已在两版 DS 接入 Worker 授权与 Client 发起的 READ，较新分支已合入上游 d880fd19a。本文保留原版本的判断和对照路径。

[上游变更和冲突](r9-upstream-boundaries.md) · [现场验收](r9-v13-field.md) · [原生 packed Get](r9-worker-read.md) · [GPU 主动 READ](r9-bar1-read.md) · [私有追加](r9-v12-design.md)

## 1　需求分析与判断

HS-110a 中的 `lab_direct_owner` 另开 B 端服务，负责对象授权、固定和释放。A 端 issuer 是进程内的原生提交线程。R9 有三种容易混淆的角色。

| 名称 | 实际职责 | 决定 |
|---|---|---|
| DS 的 owner、配置中的 `owner` | 前者是目录所指的对象来源，后者是写入端点。写入端点不保证成为目录当前选择的来源 | 保留。读取由 DS 检查版本和来源，不能从写入配置拼一个读地址 |
| `PrivateOwnerReadControl`、`OwnerReadPool`、`AppendOwner` | 现场 provider 可以在 B 常驻，持有另一套授权、内存固定、私有水位和退役状态 | 与 DS 存在重叠。原生 staged 试验不启动它们。已有 GPU 与私有追加试验隔离保留 |
| `NativePullBinder`、本地发起线程、GPU miss 队列 | 控制 WR 构造、合并、完成和目标可见性 | 保留在有设备上下文的一侧，不承担目录和分布式回收 |

外部管理的风险集中在删除与在途 DMA 相撞、进程退出无人退役、Worker 换代仍使用旧地址、两套配额互相不可见。目标是让真实对象及其物理固定责任处于同一服务体系。

**交付边界**　B089 和较新 DS 研究线增加可选 Worker READ。常规 Get、packed、B WRITE 到 GPU、A 直接 READ 到 GPU、A 主动 READ 到双注册主存和私有写回保持原实现。有效授权覆盖期间，新增路径可以省掉向 B 逐批下发取数命令和再次查询目录。每个原生批次仍有 SDK → A Worker 本地 Get 及返回 payload。断线、换代和真机耗时必须另验。

## 2　实现思路与组件边界

```mermaid
flowchart LR
  subgraph A["A · 推理侧"]
    F[Indexer / HBM slots] -->|miss| P[PageTransfer]
    P -->|ObjectRef + ranges| K[KVClient]
    K -->|Get| W[DS Worker A]
    W --> D[DRAM] -->|payload| K
    K -->|ReadLease| G[gather_rows] --> H[HBM]
    P -.->|研究路径| I[Native issuer]
  end
  W -->|cold key| M[DS Master]
  subgraph B["B · 数据侧"]
    O[DS Worker B] --> S[ShmUnit]
    X[GPU / append provider]
  end
  W <-->|pin / retire| O
  S ==>|A Worker READ| D
  I -.->|设备授权| X
  S -.->|A READ / B WRITE| H
```

粗线是本次新增的数据方向，虚线表示并存的设备试验。两类路径并未共享授权。

| 阶段 | 上游输出与下游输入 | 处理与输出 | 生命周期 |
|---|---|---|---|
| 准入 | 连续前缀、schema、层、role | `resolve_snapshot` 和 retain 形成 manifest 快照与逻辑引用。私有历史也可以直接持有写入返回的 ObjectRef | 公共页持有到最后使用者释放，写入新版本触发替换 |
| 物理准备 | `ObjectRef.key,size` → tenant key | `QueryMetadataFromMaster` 返回位置、版本、长度。B 校验封存、非 append、版本、完整 SHM、大小，持有 `ShmGuard`、`ShmUnit` 和适用的读闩 | 有上限的跨步物理固定。逻辑引用和路由提示都不能代替它 |
| 层内查找 | token p、页行数 R、缺行和目标槽 j | `page=p//R, row=p%R`。每段 `offset=base+row*stride`，带独立 length。合并同源重叠或相邻区间，保留消费者和目标偏移 | 每步每层生成。HBM 命中不提交传输 |
| 批量取数 | `(key,offset,length)` 与原顺序 | SDK 按键排序，A 按 owner 分组，验证会话与段范围，从 `seg_va + seg_data_offset + offset` 读 length 字节。A DRAM 目的偏移为之前各段长度之和 | 完成本批所有事件后才返回。短读、错误回执和未知完成均不交给 attention |
| 物化与消费 | `ReadOnlyBuffer → _IntervalSlice → ReadLease.view` 和 `lease.ranges` | 紧凑视图用选中区间的前缀和寻址，目标按设备布局映射 j。`gather_rows` 完成后消费 | 本机返回缓冲与 B 固定分离，本机 lease 约束本机读者 |
| 追加与退出 | 新行、层覆盖、提交收据、退出事件 | 原写协议继续执行。`_delete_known` 先退役本会话物理 pin，成功后才调用 writer.delete。公共绑定最后一个使用者释放物理读权 | 退役没有删除权，不更新 manifest，不改变其他客户端的逻辑引用 |

同一会话下的私有请求共享预算。一个公共键的多次绑定由 `_binding_users` 计数。两个客户端读同一对象分别获得授权，B 对共享的底层分配去重计费，最后一个固定引用退役才归还对应预算。不同租户使用各自的命名空间。

## 3　接口和调用时序

```python
from hisparse_onload import PageTransfer, open_store
from hisparse_onload.session import negotiate
store = open_store(dict(
    local=local_endpoint, owner=remote_endpoint, window_bytes=64 << 20,
    namespace=namespace, durable=False, rh2d_mode="staged",
    integrity_mode="standard", packed_intervals=True,
    worker_read=dict(max_entries=4096, max_bytes=256 << 20, preauthorize=True)))
transfer = PageTransfer(store)
caps = negotiate(transfer, "cuda", require_worker_read=True, require_packed=True)
```

`worker_read` 缺省时跟随原配置。指定后只允许独立的 DS staged 会话，拒绝混入 `read_transport`、RH2D provider、host/row cache 或持久对象。`standard` 精准读只做协议、身份、长度和边界校验，整页读保留摘要。`sample` 有抽样整页校验。`strict` 需 data2 分块索引，小于等于块长的未索引对象无法使用这条路径。默认 Worker 字节额度为零，单独更换 Python 文件无法启用新能力。

| API | 输入 | 功能与结果 |
|---|---|---|
| `KVClient.supports_worker_read()` | 本机绑定、路由能力 | 仅证实客户端有接口。双方 Worker 需实际回执 |
| `prepare_worker_reads(refs)` → `prepare_worker_intervals(keys)` | 准入阶段已确认的不可变对象 | mode 3，每键 count=0，零区间，零数据。返回本次预授权对象数，只使用剩余额度，不驱逐。默认不开启 |
| `acquire_sparse_reads`、`acquire_scoped_sparse_reads`、`acquire_reads` → `read_worker_intervals` | 有序的选区或整页范围 | mode 1。返回原顺序只读视图。每键最多 256 区间，原生批次最多 10000 区间及 64 MiB。超过预算先分批，单对象超限报错 |
| `release_worker_reads(refs=None)` → `release_worker_intervals(keys)` | 本次尝试过的键 | mode 2。按键去重、分组退役。无参数仅在整会话排空后调用。已释放的键可重复退役 |
| `worker_read_stats()`、`profile_snapshot()` | 本会话 | 可观测调用、确认、准备、首触及、区间和有效字节、峰值、逐出、待退役与在途数。首触及不等于目录查询数 |
| `negotiate(...,require_worker_read=True)` | 目标设备和读策略 | `read_authority=datasystem-worker` 与 `preauthorize` 描述本地所选协议。外置设备路径标 `provider`。能力协商不能替代现场传输证据 |

```mermaid
sequenceDiagram
  participant C as SDK
  participant A as Worker A
  participant M as Master
  participant B as Worker B
  opt 准入预授权或第一次读未覆盖的键
    C->>A: Get(3, keys) 或 Get(1, spans)
    A->>M: QueryMeta(cold, skipAddLocation)
    M-->>A: version, address, size
    A->>B: BatchGetObjectRemote(pin, epoch, token, serial)
    B-->>A: descriptor, epoch, token
    opt mode 3
      A-->>C: ACK(3, 0)
    end
  end
  loop 每个有 miss 的批次
    C->>A: Get(1, keys, counts, offsets, sizes)
    A->>A: lookup / validate / post READ
    B-->>A: URMA 数据
    A->>A: wait CQ / verify
    A-->>C: ACK(1, bytes) + payload
  end
  C->>A: Get(2, keys)
  A->>B: retire(token, serial, epoch)
  B-->>A: retired
  A-->>C: ACK(2, 0)
```

首次 mode 1 的准备和取数属于同一次 Get。后续发起者是 A Worker。单边 READ 的数据箭头没有对应的 B 应用层逐批处理器。新写成的页有新身份，按需取得授权。回放中 `prepare_reads(origin="history")` 只在历史准入触发，`origin="write"` 不为每个 token 增加一个准备 RPC。准入预授权可增加 TTFT 和远端固定量，必须与按需获取成对比较。

## 4　详细设计与故障处理

客户端复用 `object_posix.proto` 的 Get。请求字段 44 指明模式，响应字段 40、44、45 分别返回区间版本、模式和 READ 字节。旧端无确认，即使传回等量数据也拒绝。控制调用使用零 count，普通 packed v1 必须拒绝。未选择扩展时模式为零，旧协议不增加线上字段。

Worker 间通过 `worker_object.proto` 的 `BatchGetObjectRemote` 携带 44–48 的租约操作、peer、token 数组、owner 代次和序号数组。回复 44–47 包含操作、回显 token、源描述列表和 owner 代次。A 以 `(client_id, tenant_key)` 管理元数据快照、token、序号、地址、实例代次和状态。B 以 `(reader_worker,token)` 持有版本、对象身份、读取方代次和内存保护。

协议只在通过认证的 Worker 间传递段信息，SDK 与框架只收到数据和状态。必须启用系统身份认证，生产环境还须启用租户鉴权。B089 检查系统签名和 AK 类型，较新版本使用已注册 BRPC 鉴权服务。服务端原池描述符有更宽的硬件权限，信任边界仍是受控的 DS 集群。

```mermaid
stateDiagram-v2
  [*] --> PENDING: miss / prepare
  PENDING --> READY: 身份、版本及回执匹配
  READY --> READY: 新区间 + 完成
  PENDING --> RETIRING: 获取结果不明
  READY --> RETIRING: 最后读者 / 预算 / 退出
  RETIRING --> RETIRING: 回执丢失后重试
  RETIRING --> [*]: 已退役
  READY --> QUARANTINED: DMA 完成不明
```

- `worker_oc_service_read_lease.cpp` 负责申请、连接代次、传输、退役。`worker_oc_service_get_impl.cpp` 复用租户检查、目录查询、owner 分组和响应。并发事务按客户端和键互斥，不同键允许并行。B 使用退役序号窗口拒绝迟到申请。实例变化后禁止以旧地址继续投递。
- `ReadFromWorkerEpoch` 在选定连接后再次核对 epoch。每区间调用 READ，按累计 16 个事件为目标分波等待，单个大区间可生成多个事件。`ShmGuard::TransferTo` 会转交当前持有权，每个响应分片必须单独建立 guard。当前没有把多个区间合成单个 READ WR，也没有把旧 WRITE 的多口计数当作 READ 证据。
- `_WorkerReads` 只保存 SDK 本次使用过的键、完整大小、活动数、LRU 次序和待退役状态。普通读不持 Python 锁等待 RPC。驱逐串行处理，调用中和退役中的键不能作为受害者。回执不明保留退役清单，重试成功前禁止重新读这些键。上层 `ReadLease`、逻辑引用和 B 端物理租约分别释放。
- `RefreshMeta` 在客户端退出或心跳断开时通过 GC 线程退役。旧身份未注销、身份被替换、重试耗尽和 DMA 状态未知均不能推断已回收。A Worker 整机故障时，B 仍可能保留旧 pin。禁止仅按 TTL 重用源地址。停止准入、隔离链路，取得 DMA 排空或设备撤销证明后再由运行方清理。
- `max_bytes` 计入远端对象的完整逻辑大小，不是 A 端新增内存。A 的 `window_bytes`、Worker 目标 SHM、RPC 缓冲、B 的物理单元、连接和硬件注册开销独立统计。留出对象头、对齐和其他会话余量。并发调用可能遇到配额拒绝，不能通过退回整页 Get 消除错误。

## 5　保留 GPU 路线的迁移判据

优先研究 A READ 到 HBM。A 进程的 GPU 指针、BAR1 别名、CUDA 流和可见性屏障均有上下文，向 Worker 传一个设备地址不足以授权写入。当前 Worker 原池注册含读写和原子操作权限，禁止直接把它交给框架。下一步有两条可验证的实现路线。

1. 在 A Worker 实际拥有可导入的 GPU 映射时，由持有方注册有界目标，校验设备、地址代次、长度、方向和消费栅栏。A 继续在 Worker 内持有 B 的授权。需要实测跨进程映射、失效和 CUDA 可见性。
2. 若目标只能由推理进程操作，保留原生 issuer。B 通过 DS 签发硬件可限制到只读区间的源权，A 凭授权使用原生队列。先验证越界与写入被硬件拒绝、撤销和完成排空，再把 `provider` 改标为 DS 管理。软件边界检查不能代替硬件限制。

B WRITE 仍需接收每批的目标与选择，保留 WR list、SGE、多设备和 CQ 聚合做对照。私有追加另需写范围、连续可见水位、取消、异步封存及重放协议。只读授权不得升级为追加写权。两项能力在 v13 都未迁入原生 Worker。框架无需知道传输端口，也不应缓存远端指针。

原生 Worker READ 的收益上限取决于省掉的目录与 B 控制时间，额外的本地 RPC、目标分配和逐段投递可能超过这部分收益。没有现场配对数据前，不更换默认策略。

## 6　开发机验证记录

两套 DS 工作树的分支和版本见[现场任务](r9-v13-field.md)。本地 4 核 8 GiB，测试与编译限制并发。以下均为本轮开发机实测。

| 验证 | B089 | 较新 DS | 能支持的结论 |
|---|---:|---:|---|
| 原生 C++ GTest | 17 通过 | 17 通过 | 4 个模式和回执用例、8 个读租约用例、5 个断连回收用例。涵盖重放、共享计费、互斥、收割失败和重试 |
| Python `TestReadIntervalBatches` | 17 通过 | 18 通过 | 以各版 Python 源码和模拟 native 调用验证排序、旧端、控制与异常。导入使用本机既有扩展 |
| 共享 `onload_tests` | 1379 通过，27 跳过 | 1379 通过，27 跳过 | 每版另有 1117 个子测试。选择对应 SDK 文件，启用 CPU 原生行规划。各有一次 vLLM 无法读取版本提交的警告 |
| 128 步追加回放 | 4 组通过 | 4 组通过 | staged/required × private/owner，每组 1016 行读、1024 次 attention、8192 B 校验。`hardware=false` |
| 仓库上下文校验 | 19 个模块 | 16 个模块 | `python3 scripts/ai_context/validate_module_metadata.py` 成功 |

各 DS 根目录复现独立 C++ 测试。需安装 gtest。

```bash
g++ -I src -std=c++17 -Wall -Wextra -Werror -g0 -O0   tests/ut/client/packed_read_mode_test.cpp   tests/ut/worker/object_cache/packed_read_{lease,cleanup}_test.cpp   -lgtest_main -lgtest -pthread -o /tmp/r9-worker-tests
/tmp/r9-worker-tests
PYTHONPATH="$PWD/tests/python:$PYTHONPATH" python3 -m unittest test_kv_cache_client.TestReadIntervalBatches
```

共享仓根目录使用每版 SDK 的 `yr.datasystem.hisparse`，确保所加载的源文件路径正确。完整回归还需 R9 的 vLLM、SGLang、CPU 算子库和可选依赖。精简环境可先跑下列目标。

```bash
python3 -B -m pytest -q -rs onload_tests/test_{worker_reads,r9_worker_probe,replay_evidence}.py
HISPARSE_APPEND_WORKERS=2 python3 -B -m onload_tests.r9_append_loopback --steps 128 --chunk 33
HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=1 HISPARSE_READ_PLANNER=native python3 -B -m pytest -q -rs onload_tests
```

两版重新生成相关 protobuf 头，使用已有编译数据库的包含路径与宏，以 `-O0 -g0 -fsyntax-only` 检查改动后的客户端、Worker 读取、退役和绑定单元。在 `-mcpu=neoverse-n2 -DUSE_URMA` 条件下交叉检查核心 C++ 单元，包括较新 DS 的 BRPC 鉴权与服务初始化。Python 绑定在 x86 检查。原生 `urma_writes.c`、`urma_host_cache.c`、`urma_post_probe.c` 分别用两组 URMA 头文件按 `-march=armv9-a -Wall -Wextra -Werror` 生成目标文件，B089 额外链接 liburma 并检查未定义符号。未做完整 Worker/Wheel 链接部署。没有把主机模拟当作双机 URMA、CUDA、端口带宽或真实模型验证。
