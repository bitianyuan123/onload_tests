# R9 P/D · 长上下文的准入成本与批量交接设计

[分区实现和精读验证](r9-pd-extent.md) · [完整请求设计与版本](r9-pd-design.md) · [双版 CPU 记录](r9-pd-scale-cpu.jsonl) · [现场步骤，仅 B089](r9-pd-field.md)

## 1　需求分析

目标是让同一段历史只在 D 准入时装配一次。D 需要可信的逻辑历史、可独立释放的物理授权、可用的 Indexer 和明确的最终所有权。不能把几十万个同步调用从每步 decode 挪到第一步，也不能用扩大主机副本掩盖控制面成本。

原版共享代码 `d84cdb1`、vLLM `b0ebfc3`、SGLang `db1a169` 和 B089 `806c26e` 的工作量取决于三个计数。`N` 是去重后的物理 KV 对象数，`S` 是要转移的私有写入域数，`I` 是临时 Indexer 对象数。公共清单数另外记录。一个框架 block、一个角色、一份物理对象和一个私有域不能直接画等号。

| 原路径 | 源码依据 | 复杂度及风险 |
|---|---|---|
| P 生成 | vLLM `SourceLayer`、`HandoffWorker.publish`，SGLang `DataSystemPDHandoff` | 共享、独占、活动尾页处理不同。P 可能已给历史申请授权用于 chunked prefill。不能全局关闭镜像后历史读取 |
| P 冻结与发布 | `RequestSender._publish → seal_handoff` | vLLM 多源逐域处理。私有 D1 内存对象可在交付前再次读取和验证。SGLang adopt 以一个源封存，多角色的校验和序列化仍随对象数增长 |
| D 逻辑准入 | `RequestClaim._open / ack`、`claim_handoff / adopt` | 根竞争一次。vLLM 每个子域分别读控制记录、写 gate、增引用和确认，最坏 S 接近 N。SGLang 走单源接口 |
| D 物理准入 | `PullTransport._install → DirectControl.prepare_scoped → KVClient.prepare_direct_reads` | 原本就能批量准备，默认 128 键。分散的调用者和不同释放周期使小批很多。B 仍需逐对象 Pin，A 仍需按对象、按口导入 |
| 稳定历史 | `gather_scoped → PullTransport` | 活租约内查本地表。数据面按缺行取数。增量、新版本、过期和恢复应单列，不能从准入时间推算 TPOT |

### 1.1　10 GiB 的数量级

以下是容量推算。以完整、同长对象承载至少 `10 × 2^30` B 主 KV，最后一页按整页分配，假设全冷、固定 B、无索引、无副本、统一布局。不同对象尺寸是独立算例。1 MiB 是对象长度敏感性分析。默认宽度 1。选择按层成组后必须按各层末组、公共范围、尾页和写窗口重算，见[分区容量表](r9-pd-extent.md)。

| 每对象字节 | N | 128 键准备 | 1024 键准备 | S=N 时 256 域分组数 | 双口注册计费，4 KiB / 64 KiB 系统页 |
|---:|---:|---:|---:|---:|---:|
| 37,440 | 286,791 | 2,241 | 281 | 1,121 | 21.88 / 35.01 GiB |
| 73,728 | 145,636 | 1,138 | 143 | 569 | 20.00 / 35.56 GiB |
| 1,048,576 | 10,240 | 80 | 10 | 40 | 20.00 / 20.00 GiB |

`N=ceil(bytes/object_size)`。物理准备次数为各次入口、各流水块的 `Σ ceil(fresh_keys / grant_keys)`。表中为单个连续集合的理想值。每个 37,440 B 对象的 C4 有效行内容为 `576+8` B，64 行另含 64 B padding。双口需要处理 573,582 个对象与端口的组合。若有效串行准备往返为 100 µs，2,241 次或 281 次的往返项分别是 224.1 ms 或 28.1 ms。若另有一个不可合并操作每域耗 100 µs，286,791 个域对应 28.68 s。二者只用于预算敏感性，不能当作现场均值、p99 或预测总时延。

* `extent_i=ceil(payload_i / OS_page) × OS_page`。A 侧按 `Σ payload_i`、`Σ extent_i × rails`、对象条目和段数约束。双口对同一底层字节注册两次，不能把注册计费当作两份 DRAM。
* B 侧活动租约与未被领取的预注册分开计费。底层分配还要计入 metadata、对齐余量和 jemalloc size class。`ReadPartitionLayout::Plan` 依据实际对齐保证选 `page-alignment` 或 `page-1` 余量。新版 `MultiCreateFits` 和 NX 复核已用相同的 backing，单独计费，聚合分配跳过隔离对象。B089 继续沿用对应版本的独立分配。
* 现场起始预算 8,192 条、512 MiB 远不足以容纳这个例子。串行和流水都要保留**全部主 KV 授权**。另算临时 Indexer 峰值、并发请求、P/D 重叠、B 的预注册未领取量、可用 MR、NUMA 内存、A 的导入能力和 CPU 页表占用。GPU BAR1 预算只针对目标映射。先算再试，不能直接把限额提到理论值。
* D 就绪延迟有可能主导交接。若 P 已向客户端流式送出第一个 token，D 领取主要影响首个生成间隔。若网关等待 D，或 P 必须完成发布才回首 token，相关阶段才进入 TTFT。必须同时记录首 token 对外可见时间、第二个 token、D 首次可运行、首个 READ 与首次 attention，不能仅报告 D 的计时。

## 2　实现思路

`codex/hisparse-lab-pool-read`（`58c110af44`）采用分组预绑定和活租约内的本地查表。`codex/hisparse-pd-snapshot`（`40b634ba9f`）区分逻辑交接与 D 自有的物理授权。这里沿用两者的寿命划分和固定历史/增长分开测量的方法，复用 R9 v14 Client READ、v15 原池分区与 v12 增量写回。保留双口与 GPU 目标，不依赖额外 owner 进程，未移植独立分支的票据格式或实测数字。

```mermaid
flowchart LR
  P[Prefill] -->|role / ref| F[seal_handoffs]
  F --> O[(DS owner)]
  O -->|root / offers| C[claim_handoffs]
  C --> L[local table]
  L --> Q[ReadAdmission]
  Q -->|keys / session| W[DS Worker]
  W -->|Pin / Take| M[(B read partitions)]
  W -->|grants| A[DirectImports]
  A --> D[Decode]
  D -->|miss intervals| R[Client READ]
  M --> R
  R --> H[A DRAM]
  H -->|gather| G[HBM]
  R -->|RH2D| G
```

逻辑授权按请求组织，固定 owner 对单键不可覆盖写入做裁决。物理隔离和最后释放仍落实到对象，跨域复用只合并控制操作。P 的地址、MR、令牌、会话、Jetty 均不写入根。B 在分配时可预注册。D 以自己的身份领取，命中有效本地授权时只增加本地使用者。READ 由 A 发起，staged 写到本地注册窗口后搬到热槽，required 使用已验证的 GPU 映射和完成可见性。原有区间、SGE、WR list、CQ 批取、超时隔离语义保持不变。

## 3　实现设计

### 3.1　控制面接口和字段协作

| 调用者 → 入口 | 输入 | 处理 | 输出与消费方 |
|---|---|---|---|
| P → `HiSparseStore.seal_handoffs` | `{ticket:(PrivateRequest, {role:ref}, metadata)}`、`parent_ticket`、可选 executor | 固定顺序取源锁，验证无借用、角色、提交、不可变性。批写 fence 与 owner 记录，回读每项。带依赖的 offer 单独发布 | `source / shards / metadata / parent_ticket` 进入 offer，摘要与冻结操作清单绑定。全部成功后才发布请求根 |
| D → `claim_handoffs` | 根中 `parts[].ticket`、同一 claimant、父票 | 根 gate 获胜后批读 offer、end、owner，验父票、身份、顺序和摘要，批写并回读子 gate | `ticket → ClaimedHandoff`，`store_for(role),shards[role]` 成为授权输入 |
| 框架 → `PageTransfer.begin_read_groups` | 按独立寿命分组的 `[[(store,ref)]]` | 验同一 DS 会话和唯一授权域。组内去重，跨组共享同一物理引用。预检新引用总量，持有访问 guard | `ReadAdmission.finish() → [release_i]` 与输入组一一对应。同步 `retain_read_groups` 直接返回回调，单组接口仍可用 |
| DirectControl → `prepare_direct_reads` | `ref.key[] / rails / session` | Worker 按键核实状态、Pin、申请只读 MR 或领取预注册。D 校验 key、长度、owner、epoch、版本、端点和段边界 | `ticket → segment[rail]` 在 A 导入，`ref → (scope,cached_read_version)` 与本地 offset 一起供精确 READ 使用 |
| D → `adopt_handoffs` | 同根同 claimant 的已领取子源 | 核对完整冻结清单，分块增引用、写入接管结果。保留原快照读者和既有物理授权 | `ticket → AdoptedHandoff`。全部子项确认后 ACK 根，再公开页表。SGLang 单源直接 adopt |
| P → `finish_adopted_handoffs` | `{ticket:原作者}` | 验证该域、冻结代次和终态，批量结束已移交源 | P 解除责任，不删除 D 正在使用的对象。取消与失败走可逐项核对的恢复路径 |
| D → `release_adopted_handoffs` | 已确认接管的持有者 | 等 DMA、借用、物理授权释放后批量减引用，清理 offer、依赖链接、数据和意图，写退役标记 | 确认后才能移除活句柄。无进程会重试时 `purge_handoffs_offline` 按批先写 GC 日志，最后删日志 |

```mermaid
sequenceDiagram
    participant P as P
    participant S as DS
    participant D as D
    participant A as Admission
    participant I as Indexer
    P->>S: seal groups
    P->>S: publish root
    D->>S: claim root + children
    S-->>D: ObjectRef[]
    D->>S: prepare index
    D->>A: begin_read_groups
    A->>S: preflight + first chunk
    par ordered KV
        loop fresh chunks
            A->>S: prepare_direct_reads
            S-->>A: grants
            A->>A: validate + import
        end
    and temporary index
        D->>I: gather_scoped
        I-->>D: visible
        D->>S: release index
    end
    D->>A: finish
    D->>S: adopt + acknowledge
    D->>D: install
    P->>S: finish_adopted_handoffs
```

时序图展示启用流水时的依赖，不保证每段都能并行。SGLang 单源省略多源根。小请求的 Indexer 若一批放得下，vLLM 串行配置可把公共、私有主 KV 和临时 Indexer 合成一次准备。4 个主 KV 加 2 个 Indexer 的测试只授权一次，恢复后立即归还 2 份临时授权。多批按目标连续区间和字节预算拆分。两种配置都要求 Indexer 在 attention 前就绪。

### 3.2　发布、校验和大源

* DS 的 `set_immutable_group` 适用于易失、同一固定 owner 的独立 NX 值。能力不足时使用单键批提交或逐项路径。批写不具备跨键事务性，错误后必须回读每个键并逐项比对。`_handoff_write` 不把部分成功当整批完成。group 在本轮只合并元数据，未删去 offer 的依赖参数。
* 私有 D1 的 `.m.data3.` 数据可能在 commit 已校验过。`_confirm_handoff_sources` 每组再按至多 1,000 个引用装配，位置查询每次至多 64 个。两个版本的 `ObjectClientImpl::GetObjMetaInfo` 都将 `OBJ_META_MAX_SIZE_LIMIT` 定为 64，不能把物理授权的 1024 键直接套到位置查询。启用 `HISPARSE_PD_REUSE_COMMIT=1` 时，仅对 standard、易失、固定 expected_owner_id、新建作者、同进程、同一已验证 `ObjectRef` 实例使用弱引用证明。仍校验意图或绑定、位置、长度和固定持有端。恢复会话、反序列化出的等值引用、缺少证明及严格校验均不能利用该捷径。此优化不影响首次提交时的校验，也不适用于任意旧收据。
* 单源超过 10,000 个依赖时，`_HandoffOffer.write` 创建带分块摘要和依赖的中间记录，offer 再依赖它们。D 接管增减引用同样按 10,000 分批。`shards`、冻结清单和请求根仍整体编码，元数据字节、反序列化与临时内存仍随请求增长。分段依赖不能保证任意大记录都低于真实 Worker 的消息限制。
* P 仍为每个有独立所有权的源提交一条带依赖的 offer。`HISPARSE_PD_OFFER_WORKERS=2/4` 可受控并发，所有在途任务结束后才返回或回滚。单域单对象的极端情况优先减少源数，再考虑原生带独立依赖的批量不可覆盖发布。直接用不带依赖的批写会丢失父子保活关系。

### 3.3　授权、流水和销毁

```mermaid
flowchart TD
  R[role / ref / scope] --> U{same session}
  U -->|no| X[reject]
  U -->|yes| V{live version}
  V -->|same| H[hold]
  V -->|stale| X
  V -->|new| B{budget}
  B -->|ok| T[guard + prepare]
  B -->|full| X
  T --> I[validate + import]
  I --> H
  H --> J[split by lifetime]
  J --> D[release callbacks]
  T -->|uncertain| Q[cancel + reconcile]
  I -->|failure| Q
  Q -->|unknown| K[quarantine]
```

[admission.py](../../hisparse_onload/admission.py) 负责组装和回滚。[pull_transport.py](../../hisparse_onload/pull_transport.py) 用 `_control` 串行化授权变更，各执行队列保留自己的锁。[ds_direct.py](../../hisparse_onload/ds_direct.py) 校验和导入。先预检，实际安装时再查容量，预检不预占其他请求的配额。同步路径每次最多暂存四个授权批次，避免收齐整个请求的描述符后再导入。流水模式前台完成第一块，后续交给每个传输实例最多一个后台任务。已有任务时当前调用在前台继续。无无限队列、无新增忙轮询或每页线程。前后台仍可能竞争 Python 执行、控制锁、导入锁和内存带宽。

组内重复角色只记一次使用，跨组共享按组增加使用数。最后一个使用者归还且无自动持有才撤销。提前 close 等后台工作停下，回滚已经获得的前缀。会话失效、结果不明或 DMA 无法证明排空时保留资源并隔离。逻辑持有、物理授权和框架页别名按各自寿命计算，任何一层在用都不能复用其底层存储。

**已实现的是按层组织输入、按引用数切块，并将后续主 KV 授权与 Indexer 导入重叠。** vLLM 按 binding 分组，SGLang 按层遍历主 KV。切块可以跨层，所有主 KV 仍须在交接确认前准备完成。vLLM 并持预算不足可回到串行导入，SGLang 流水超限会拒绝本次准入，按较小 Indexer 批或关闭流水重试新请求。两者都不能在授权缺失时启动下一层。真正的滚动授权必须另做按层就绪屏障、跨步保留与回收协议，否则每步重新授权会破坏稳态目标。

## 4　详细设计、调参与验证

| 设置 | 默认 | 范围和作用 |
|---|---:|---|
| `HISPARSE_PD_BATCH_SCOPES` | 1 | 共享请求根多域合批，0 保留单域对照。仅在具备批量方法时启用 |
| `HISPARSE_PD_SCOPE_KEYS` | 256 | 1–256 个私有域。与物理 READ 键数相互独立 |
| `HISPARSE_PD_OFFER_WORKERS` | 1 | 1、2、4。只并行化同一批中独立 offer 的发布 |
| `HISPARSE_PRIVATE_DATA_RECEIPT`、`HISPARSE_PD_REUSE_COMMIT` | 均关 | 前者选择新私有 D1 源，后者对符合条件的交付复用提交校验。应分开测成本 |
| `HISPARSE_PD_GRANT_KEYS` | 继承 read_transport.options.batch_size，通常 128 | 1–1024 个键。仅影响共享准入调用，不修改普通写后准备 |
| `HISPARSE_PD_PIPELINE` | 0 | 1 启用具备 scoped admission 的前台 Client READ 流水。按需授权、host_cache 等不启用 |
| `HISPARSE_PD_LAYER_KEYS` | 同 GRANT_KEYS | 1–65536，打开流水后每个导入块的最大引用数。宜从 GRANT_KEYS 的整数倍开始 |
| `HISPARSE_PD_INDEX_BATCH` | 128 | vLLM 和 SGLang 均允许 1–1024，受目标布局、窗口和临时预算约束 |
| `HISPARSE_PD_PUBLIC_BATCH` | 1 | SGLang adopt 的公共依赖合批。7 页共 14 个角色的增减引用各由 7 次变成 1 次 |
| `HISPARSE_PD_JOIN_READS` | 1 | 稳态跨域精确 READ 合并，和准入分组分别消融 |

### 4.1　可复核结果

运行 [r9_pd_scale.py](../../onload_tests/r9_pd_scale.py)，每种 SDK 独立启动 Python，`--cpu-matrix` 固定 6 个组合、staged/required 两种模拟目标。`scalar` 在同版代码关闭跨域批量处理，不能等同旧二进制。以下取 N=S=256、每对象 4096 B、D1、新建固定 owner、模拟双口，均包含根。统计 `phase` 各段的 SDK 方法入口，排除 `*_keys` 数量和时间。group 模拟支持多键 NX。真机可能在 SDK、Worker、分片和重试中再次拆分。

| 阶段 | scalar | group | reuse | 观察 |
|---|---:|---:|---:|---|
| P offer | 3,080 | 278 | 277 | 位置查询 256→4，单键写 771→259。含根和各源的依赖发布 |
| D claim | 1,028 | 8 | 8 | 含根，get 514→4 |
| D prepare | 2 | 2 | 1 | 前两列 128 键，第三列 256 键。物理授权始终 256 个 |
| D adopt | 1,538 | 8 | 8 | 其中 increase_refs 256→1，键数仍 256 |
| P finish | 2,060 | 14 | 14 | 正常成功路径。异常逐项恢复另测 |
| D 重新绑定活授权 | 0 | 0 | 0 | 使用同一会话同一版本，未传输 KV |
| D 逻辑退役 | 3,072 | 12 | 12 | decrease_refs 256→1，delete 1,024→4 |
| 交付额外复验字节 | 1,048,576 | 1,048,576 | 0 | 合批本身不消除复验。首次 commit 的数据验证未省略 |

离线 GC 不在 TTFT 内。原本 257 个票据各清理一次，计 2,570 次调用。引入批量日志后，三列都为 20 次。1025 个独立源按 1024 键准备只需 2 次，流水块若选 256 键则变成 5 次。单源 10,001 个对象的回放验证了 10,000+1 的增减引用分块与 10 次物理准备。所有记录比对原引用并核对物理和逻辑回收。规模探针不执行 H2D、GPU READ、attention 或真实调度，`required` 只表示选择该授权客户端。真实的取数与可见性由独立的 `r9_pd_probe` 和框架测试覆盖。

### 4.2　开发机复核与现场选择

```bash
python3 -B -m onload_tests.r9_pd_scale --cpu-matrix
HISPARSE_PD_GRANT_KEYS=1024 python3 -B -m onload_tests.r9_pd_scale \
  --plan-bytes 10737418240 --page-bytes 37440 --align 4096 --rails 2
python3 -B -m pytest -q onload_tests/test_pd.py onload_tests/test_pd_admission.py
```

本地用两个 SDK 源树分别导入，运行 `tests/python/test_hisparse.py` 与上述测试、`pytest -q -rs onload_tests`、两个框架的 CPU 适配测试。工作树验证命令为 `SDK=$sdk ../run-adaptive -m pytest -q ../ds-$sdk/tests/python/test_hisparse.py onload_tests/test_pd.py onload_tests/test_pd_admission.py --tb=short`。共享整套使用原生 CPU 读计划及行算子，分别指定配套 URMA 头。vLLM 测试范围为 `tests/v1/kv_connector/unit/test_hisparse_*.py` 与 `tests/v1/core/test_prefix_caching.py`，SGLang 运行 `test/manual/mem_cache/test_hisparse_datasystem_cpu.py`。结果见[版本和测试表](r9-pd-design.md)。

新版 Worker 按已有 compile_commands.json 和缓存的生成头，分别以 x86 和 AArch64 `-mcpu=neoverse-n2 -DUSE_URMA` 对 `worker_oc_service_create_impl.cpp`、`obj_cache_shm_unit.cpp` 做 `-fsyntax-only`。`worker_oc_service_impl_test.cpp` 做 x86 语法检查。另用真实 jemalloc 搭配提取的预检函数和模拟请求运行 12 条容量、NX、布局断言。两版均通过 `python3 scripts/ai_context/validate_module_metadata.py` 与差异空白检查。没有完整链接 Worker 或运行真实 Worker 单测。B089 新增集成测试需在现场执行。未测新版本实机。

现场先判断是 P 的对象发布、D 的控制等待、A/B 的 MR 操作还是 Indexer 搬移占关键路径。按相同角色数和布局测量，补录元数据字节、RSS 峰值和每层第一次触碰时间。若 offer 仍主导，先试较少的源与有限并发。若导入主导，测试已经接入的同层私有页分组，按页保留逻辑身份与区间边界。不能给整座混租 arena 签发读权限。若只有小批长尾，先关流水，观察固定批量和重叠竞争。若要让 D 在全量授权完成前开始计算，需要新的模型层屏障和失败撤销设计，此版本没有开放。
