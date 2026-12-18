# HiSparse on DataSystem　R4 现场复核与下一轮优化

2026-12-18　[工程设计](residency-r4-design.md) · [UB 环境与站点适配](rh2d-environment.md) · [离线复核工具](../../onload_tests/residency_r4_audit.py) · [同条件对照工具](../../onload_tests/residency_matched.py)

**优先降低每次稀疏 miss 引起的远端控制开销。** R4 单路 URMA 已跑通合成 KV 写入、直通换入、消费结果校验和请求释放。当前可先用有界缓存、私有尾页和批量读的 staged 路径评估容量方案。直通在 A 的 DRAM 预算很紧时有独立价值，现有数据还不能证明它在相同策略下的端到端速度优势。本页用 R5 指代本轮开发候选，所有新增性能结论均待双机复验。

## 1　先校正对照条件

R4 对应共享工程 `89c81e2`、DataSystem B089 `1ce04e7cf`、vLLM `81ac44df`、SGLang `f561e120`。以本机归档 `results-r4-20261218/review/runs.jsonl` 的 `run` 为索引。复核了 manifest、归档计划、带附注的验收回执、6 个清单所列文件、64 组来源和 18,933 条样本，合计 28 次校验和 28 次计时。校验覆盖留存的文件与对应关系，无法还原未留存的内核事件。报告中现场插件的三项修复仅有函数级说明，没有可执行的版本差异。

| 现场运行 | 观测 | 对评估的影响 |
|---|---|---|
| 19、20、31、32 与 22 | HBM、pinned、DS 本机、远端 staged 未打开增量写回，required 打开。32 与 22 的选行轨迹也不同 | 五条路径能运行，吞吐排序尚缺等价负载。HBM 与 pinned 还需拆开索引、热槽和 attention 路径 |
| 16 staged 与 12 required | 同一保留集，64 个请求，每次最多活跃 4 个，每个历史 512 KiB。两组均生成 80 步，4 层 | 64 是请求总数。两组同时驻留的初始历史均约 2 MiB，不能解释为并发数增加或越过本地容量阈值 |
| 4 staged 与 2 required | 同一选择序列，32 请求。staged 用 256 KiB 缓存、2 个 I/O 线程、异步封页等，required 用 1 个线程和同步封页 | 可以定位瓶颈。两组相差多项策略，且诊断采集影响计时，不能将差值全部归给传输介质 |
| 6 required | 1 个请求，40 层 × 256 页 × 1 MiB，12 步，9 个独立稳态间隔。尾页没有填满 | 验证了 10 GiB 历史的正确性和可容纳性。不能外推到 8 × 10 GiB 或报告稳定的请求 p99 |

### 64 请求的反转主要发生在写回

| 保留集计时 | 16 staged | 12 required |
|---|---:|---:|
| 全生命周期 token/s | 5.87 | 8.13 |
| 发布历史，秒 | 91.904 | 92.175 |
| 活跃 decode，秒 | 774.081 | 531.634 |
| 其中 onload，秒 | **39.423** | **499.575** |
| 其中写回，秒 | **731.902** | **28.326** |
| decode 提交次数 | 20,480 | 1,280 |
| 更新前重读旧页，字节 | 78,643,200 | 0 |
| 稳态 batch 每层 onload p99，毫秒 | 14.837 | 138.951 |
| 稳态请求 ITL p99，毫秒 | 670.306 | 749.294 |

16 每步每层提交一整页，旧版本回收计时约 285.8 秒，写元数据约 300.1 秒。12 使用私有尾页，16 行满后才封页，少了 19,200 次提交。两者写回差约 704 秒，足以盖过换入多花的约 460 秒。生命周期吞吐和 ITL 长尾还给出了不同排序。候选组合运行 26 只有 6.33 token/s，原基线约 8.1。运行 38 只把直读深度提到 2，仍有 28,951 次 finish CQ。保留单变量复测，停止叠加未经证明的开关。

### 真正的直通热点

运行 22 活跃 decode 266.539 秒，onload 250.196 秒，约占 **93.87%**。PageTransfer 记录读 249.498 秒，其中获取约 100.65 秒、提交 37.36 秒、排空与释放 111.23 秒。相同种子的诊断运行 2 给出了更细的分解。

| 2 的控制计时 | 总秒数 | 每个直通源对象平均毫秒 |
|---|---:|---:|
| 获取与校验源 | 46.40 | 1.60 |
| 导出目标和绑定 | 50.61 | 1.75 |
| 提交响应 | 36.33 | 1.25 |
| 等待 CQ | 36.25 | 1.25 |
| 消费流可见 | 1.43 | 0.05 |
| 释放 | 73.99 | 2.56 |

两张计时表分别来自不同运行。同一路径内外层计时也有包含关系。等待 CQ 包含控制通道等待，不能直接解释为硬件执行时间。运行 2 共 28,951 个直通源对象、46,871 个 WR、51,368 个源 SGE，写入 13,233,408 B，平均 **457 B/对象**。2,304 个稳态层样本中，onload 与直通对象数、WR 数、有效字节的 Pearson 相关系数分别为 0.957、0.544、0.437。相关性、逐对象完成次数和分段耗时共同支持先合并控制操作。尚缺 B 端原生取数、校验与服务线程排队的独立归因。

v2 大块连续 WRITE 报告单路约 11.44–13.61 GB/s。R4 的直通对象平均花约 8.6 ms，按大块带宽换算的有效载荷时间只有几十纳秒。这个换算只说明量级。即使 10 GiB 请求的 31.17 MB 选中数据，按 11.44 GB/s 计算的纯序列化时间也仅约 2.7 ms，实测累计读 49.06 **秒**。应先测控制合并和池端取数，再决定是否加端口、扩大 CQ 批次。B 发起 URMA WRITE 与 A 从 UB.MEM CC 窗口发起 CE/SM 读是独立后端，R4 没有测试后一条路径。

## 2　从前缀身份到每步换入

### 数据和所有权

| 对象 | 保存的字段及用途 | 有效期与远端交互 |
|---|---|---|
| 前缀页键与 manifest | 框架根据模型、布局、前缀链和隔离信息生成页键。清单将层、分片、indexer 等角色映射到对象 | 同一命名空间内按不可变依赖整页发布。调度器或 worker 可批量查目录和读取清单，缺页截断连续前缀 |
| `ObjectRef` | `key, size, digest, durable, op_id`。R5 分块版本还可带 chunk_bytes 和 chunk_digests。描述已确认的不可变对象版本 | 可放进本地页表。没有 worker 地址、内存指针、GPU 注册或访问权限，不能直接推断副本位置 |
| `LogicalRef` | 本次请求持有的角色映射、去重后的依赖键和负责归还的 client | 各请求独立增加、归还分布式引用，部分成功需撤销。vLLM 本进程的 Page.users 和 PrefixBinding 只管理本地别名及最后一次释放 |
| `ReadLease`、设备授权 | 有限时间内可读的已验证缓冲视图，或授权范围内的设备操作 | 物理资源占用从取得到读完成、排空、释放。缓存命中仍校验作用域和版本，未知完成状态继续隔离 |

DataSystem 的 `HiSparseStore.resolve(page_keys)` 仍将逻辑页键解析成与输入对齐的角色映射，未命中返回 `None`。旧实现已在读取记录时按键去重，每 1,000 条先查存在性，再 GET 命中的清单。B089 使用 `query_object_sizes`，较新非持久版本使用 `exist`。这里未提供将逻辑键永久转换为物理地址的接口。原设计中的 `skip_add_location`、`require_complete` 也不是这个 Python 方法的形参。完整角色由候选发布及框架匹配检查。

R5 的 `resolve_snapshot(keys)` 还去重解析与对象构造，返回只读映射。一次准入内，`snapshot.retain(key)` 复用结果，保留独立增引用和清单及依赖存在性检查。若命中为空而刚完成发布，调用普通 `retain` 读回竞争胜者。旧 SDK 由 [PrefixLookup](../../hisparse_onload/prefix_snapshot.py) 兼容。快照只在一次准入内使用。R5 另支持[持有期间跨请求复用底层只读角色映射](residency-r5-metadata.md)。本地 epoch 无法广播全局失效，跨进程共享仍依赖同租户、同版本命名空间、不可变非 TTL 依赖、离线清理和每个 reader 的独立引用。请求私有的新行与公共前缀隔离，分叉时遵循写时复制。重连、前缀再匹配、PD 交接都要重新确认权属。

| 时刻 | 实际调用与变更 |
|---|---|
| vLLM 准入 | `vllm/v1/hisparse/external_prefix.py` 的 `PrefixScheduler.match → matched_pages` 可多次探测。worker 的 `PrefixWorker._load_request` 独立确认连续页、保留引用、批量导入 indexer 再绑定源。发布时 `flush` 也要查重 |
| SGLang 准入 | `managers/hisparse_datasystem.py` 在 `_retain_prefix`、恢复 prefill、补写和交接时按需查清单。遇缺页停止扩展。已覆盖的页和新尾页由请求的 `state.pages` 管理 |
| 稳态 decode | vLLM `SourceLayer.pages` 或 SGLang `_apply_plan` 先查本地行驻留。仅真实 miss 分解成页号、页内行、目标槽位。按层取齐、等待完成和可见性后才能参与 attention。通常没有重复解析公共清单 |
| 新行写回和结束 | vLLM `mirror → _write`、SGLang `_write_rows` 更新私有尾页或安装已确认的新引用。成功提交后替换对象版本，发布公共前缀还要整页清单确认。结束需排空封页、读操作和回收。失败禁止消费部分结果 |

所以“一次准入后 N 步”描述的是正常稳态。一次请求跨调度、worker、发布和交接不保证全局仅一次 resolve。R4 的 [合成回放](../../onload_tests/replay_kv.py) 主要由 `_publish_layer → private_request.put_batch` 直接取得引用，没跑完整的分布式公共前缀导入。运行 2 的历史写元数据 31.015 秒属于 **45.624 秒历史发布**，不能算作 resolve 热点。

### 哪一层仍访问 worker

`open_store` 初始化 reader 和 writer，之后复用客户端。每个新对象批次仍可能触发一次或多次 worker 调用。底层重连另计。B089 的 `ObjectClientImpl` 在 `object_client_impl.cpp` 的 Get 路径选择已有 worker API 后调用 `GetBuffersFromWorker`，较新版也可走 `GetWithLocalPreference` 或 `GetFromTransportLayer`。

| 分支 | 是否需要新取 payload |
|---|---|
| GPU 热槽命中 | 直接消费。没有 PageTransfer 取数 |
| A 私有尾页或经 guard 校验的 A 缓存命中 | 本地选行，按需 H2D。可选预取与当前需求的处理相互独立 |
| 普通 staged 冷读 | `acquire_reads` 预留窗口，共用批内或在途的相同对象。新对象按 `_NATIVE_GET_LIMIT=10000` 及外层窗口分批调用 `get_read_only_buffers`，逐项验证长度和摘要。最后一份租约释放后读池不保留该视图。worker 已有本地副本时可以没有跨机传输 |
| 双注册 staged | B 可直接填入 A 的已注册主存槽，按需 H2D。消除一次 A 端复制仍可能取整页 |
| 纯 required | A 端原有 `acquire_device_read` 或新增设备批读，B 按会话授权并取得源数据。授权、源获取与设备映射各自可能耗时。批量协议不要求 A 先把远端负载 GET 到 DRAM；混合模式需另计 A 侧预取与命中 |

运行 4 的 SDK 原生读约 8.25 秒，4,295 次调用取 9,114 个键，累计 onload 墙钟约 11.24 秒。多线程服务时间可重叠，不能直接相减或相除为独占占比。运行 22 的主要成本在设备 provider 链上。单看 A 的 `acquire_reads` 会遗漏 B 的物化与控制开销。

## 3　读放大要分开量

分母按问题选择。先排除 HBM 命中和重复位置，用实际 miss 行字节衡量业务负载。分析冷读时再排除 A 热缓存和私有尾页。有效载荷是按需要交付到目标的字节，和物理链路字节有差别。

| 比值 | 本次证据 | 能说明什么 |
|---|---|---|
| staged 的 SDK 物化 / 全部有效行 | 16 为 316,633,088 / 26,507,264 = 11.95×。其中旧页更新读 78,643,200 B，扣除后约 8.98× | 读放大里混入写放大。先给两组同样的尾页预算，避免每行改写旧页 |
| 缓存后的物化 / 全部有效行 | 4 为 37,330,944 / 13,264,384 = 2.81×，稳态按有效字节计缓存命中约 82.31% | 缓存显著减少需要物化的页。此运行还改变了其他配置，不能单独归因吞吐收益 |
| 缓存后的物化 / 仅冷行 | 4 为 37,330,944 / 2,695,424 = **13.85×**。冷行之外仍有 19,834 个缓存命中、124 个尾页命中 | 冷页内部的有效行稀疏，值得缩小取数粒度。4 的抽样还看到 A worker 有副本，SDK 物化量无法代表跨机字节 |
| required 的已完成 WRITE / 直通选中行 | 22 为 13,233,408 / 13,233,408，6 为 31,166,464 / 31,166,464，均为 **1×** | 已避免 A 端整页有效载荷。未计协议头、重传、总线最小事务、B 侧整页读及校验 |
| 10 GiB 请求触达的整对象逻辑量 / 直通选中行 | 6 为 5,632,950,272 / 31,166,464 = **180.74×** | 这是按触达次数加总的逻辑体积。B 侧若每次都完整物化和校验，工作量可能很大。R4 没有对应的 B 侧字节证据 |

### 按原选择轨迹估算控制批数和子区间

[复算工具](../../onload_tests/residency_r4_audit.py) 使用原 `ReplaySpec`、HBM 行 LRU 和逐步增长的上下文。逐请求、逐层统计仅指向已封页的 miss。核对 `trace_id`、`batch_schedule_id`、直通对象数、选中有效字节、私有尾页命中，任一不符即拒绝投影。仅支持同步尾页、对齐历史、无 A 主存热缓存、线性布局和同时到达。按同一目的视图、相同流、无重叠且 B 窗口足够估计，真实框架的视图切分可增加批数。

| 运行 | 逐对象 | 每批 2 | 每批 4 | 每批 8 | 每批 16 |
|---|---:|---:|---:|---:|---:|
| 22，32 请求 | 28,951 | 16,880 | 10,708 | 10,240 | 10,240 |
| 12，64 请求 | 57,882 | 33,740 | 21,363 | 20,478 | 20,478 |
| 6，10 GiB | 5,372 | 2,808 | 1,516 | 945 | 945 |

表中是候选协议的**逻辑批次数**。相对逐对象，对 22 和 6 的预计降幅分别为 64.6% 和 82.4%。R4 每对象含多个控制环节，表中没有假定其对应的实际网络包数。运行 6 的 8 MiB 窗口一次最多容纳 8 个 1 MiB 源对象。扩大 `device_gather_limit` 超过 8 在该配置下没有收益。把每对象绑定、处理 CQ 都挪到 B 后仍有本地工作量，不能按批次降幅折算时延收益。

若保持 6 的逻辑页及封存边界，仅将冷读细分为页内对齐的可验证子区间，无跨批缓存时 256、64、16、4 行粒度对应理论读量分别为 5,632,950,272、1,820,852,224、487,587,840、124,059,648 B。这是按原选择序列估计的逻辑量。R4 使用整对象摘要和整对象物化。R5 后续已在两版 DataSystem 引入同一对象的可校验区间、元数据预算和整页选择，见[设计与本地验证](residency-r5-sparse-design.md)。跨机字节和时延仍需单独测量。

## 4　本轮工程实现

### 多页合并到池端的一次调用

~~~mermaid
sequenceDiagram
    participant F as 框架与 PageTransfer
    participant A as A 的 SDK 与设备导出器
    participant B as B 的授权服务
    participant S as B 的缓存与 DataSystem
    participant Q as B 的 URMA 队列
    F->>F: 只计划真实 miss，按同一视图和流切批
    F->>A: gather_device_batch(refs 与 spans)
    A->>A: 校验作用域，保留读保护，导出一次受限目标
    A->>B: 一次授权调用，携带请求标识和全批范围
    B->>B: 重算计划，校验授权，锁定独占队列
    B->>S: 逐项匹配身份，缓存命中持有保护，冷页分组批读
    loop 每个已验证源
        B->>Q: 绑定源，提交 WR，核验并收齐完成
        Q-->>B: 排空，归还子绑定和源租约
    end
    B-->>A: 撤销授权，返回每路 WR、SGE、字节与耗时
    A->>A: 检查回执和消费流可见性，释放目标
    A-->>F: 返回可见字节，允许 attention
~~~

- [PageTransfer](../../hisparse_onload/bridge.py) 仅在 `rh2d_mode=required`、`rh2d_provider=multirail`、`rh2d_multirail.device_gather_limit=1..64`、`HISPARSE_DIRECT_DEPTH=1` 且能力齐全时走新路径。默认 0 保留旧路径。1 可单独测量把控制环节移到 B 的收益，4 和 8 再测合并。即使字节地址相邻，不同视图、不同消费流、目标别名、窗口或范围超限也要切批。vLLM 的不同物理块视图可能无法合并。没有跨请求共享目标授权。
- 两版 SDK 的 `HiSparseStore.gather_device_batch(items, destination, stream=...)` 首先检查对象所属范围和私有读保护。每项为 `(ObjectRef, [(src_offset, dst_offset, nbytes), ...])`。送给 provider 的是受限对象身份和不可变计划。原来的单对象 API 保留。[池端实现](../../hisparse_onload/owner_gather.py) 按批次重算并对账。最多 4,096 个区间、65,536 个 WR，必须满足两端源字节预算。B 端仍逐源绑定和排空，复用已有 SGE、链式提交和批量 CQ 逻辑，不抑制完成事件。
- [B 端取数](../../hisparse_onload/registered_transport.py) 先授权全部对象，按实际 store 分组 `acquire_reads_with_stats`。已校验的不可变页可选 `source_cache_bytes` 有界缓存，默认关闭。`admission_hits=2` 时第二次才复制整页，后续命中仍查授权和版本，读到排空才归还。此缓存消耗 B 主存及填充复制，底层绑定需支持该内存来源。它不会给 A 自动填一份缓存。A 的混合缓存需独立预取或已有本地副本。
- [异步封页](../../hisparse_onload/async_seal.py) 增加 `HISPARSE_DIRECT_ASYNC_SEAL=1`，默认关闭。仅用于非持久、独占、顺序补齐的私有尾页，需给出 `HISPARSE_ASYNC_SEAL_DEPTH` 和足够的 `HISPARSE_PRIVATE_TAIL_BYTES`。回放预算至少为 `page_bytes × (layers × active + depth)`。满页待确认期间可从不可变本机尾页读，单列 `read_sealing_pages/bytes`，不记成 RH2D。确认后替换本地引用，释放时排空并传播错误。与旧策略比较要包括退出等待。运行 4 有 64/640 次封页确认发生在逐层计时之外，另有约 0.352 秒等待，边界 p50 不代表总成本。

### 现场插件还需实现的契约

本地已实现共享端、两版 SDK、B 端服务和 CPU 模拟。R4 的 `dualreg-site` 没有随归档交付源码，无法在开发机接好站点的认证、GPU 映射管理和实际 RPC。**旧插件维持 0**，禁止把无能力的回退结果当作批量直通。

| 所在端 | 入口和输入 | 必须保证的输出 |
|---|---|---|
| A 目标导出器 | `export_device_batch(destination, stream=..., call_id=..., rails=..., regions=...)` | 返回带不透明字符串 `descriptor`、`wait_visible(timeout_s=...)`、`release()` 的一次性目标。regions 是有序的字节偏移与长度。授权绑定当前会话、实际分配与代际、范围、端口和调用标识。禁止传裸指针 |
| A 到 B | `gather_device_batch(request)` | 通过已认证、限长、带超时的站点通道同步转发到 B 的 `OwnerGatherService.gather_device_batch`，返回完整回执。网络层不可自动重放。服务按会话和独占 CQ 组构建，限制 B 窗口、WR、SGE、队列深度和调用时限 |
| B 授权与子绑定 | `claim(grant, call_id=..., rails=..., destination_bytes=..., regions=...)` | 防重放，返回带 `descriptor` 和 `release()` 的授权。原有 `bind_registered_group` 仅释放子绑定，不能每次拆除父映射。原有 `resolve_object` 必须确认当前请求的权限、引用和实际作用域 |

A/B 返回错误、丢回执、部分提交、短完成或可见性不确定时，停止消费、隔离相关资源和会话，禁止盲目回退、覆盖或 unmap。服务的时间预算不能中断阻塞中的站点 RPC，现场还必须配置 socket 和驱动层的等待上限。CPU 测试不覆盖 GPU 映射生命周期。R4 记录了 `nv_dma_buf_unmap_pfns` 崩溃，并发残留进程是现场推测的触发因素。复压前要核实独占映射、在途引用、进程退出顺序和驱动修复或经现场批准的隔离措施。进程清理本身不能证明竞态消失。站点还应轮换已出现在原手册中的凭据，清理副本，手册和密钥均不得进入仓库。

### 应该怎样读新增计数

- `resolve_calls/keys/unique_keys/hits/ns` 与 `retain_snapshot_calls` 按准入阶段统计。`read_requested_refs - read_joined_refs` 表示需要新预留的引用数，实际取数看 `read_native_calls/keys`。不能从预留数推导网络 RPC 数。
- `read_owner_batches == device_gather_calls`，`read_owner_batch_pages == device_gather_objects == read_rh2d_pages`。计数按所有 rail 求和，批次公共计时归到首个活动 rail，不能当作单口负载。每路 WR 与完成字节独立对账。
- B 的 `owner_logical_bytes` 统计整对象触达量。单批 SDK 只对本次新触发的 GET 计 `owner_native_calls/keys/ns`、`owner_materialized_bytes` 和 `owner_checksum_ns`，不减全局快照。旧 SDK 回退时 `owner_unmeasured_groups>0`，此时不能把缺测解释为零读。另看 `owner_cached_pages/bytes` 与 `owner_copy_bytes`。
- 诊断开启时 A 采集 `device_export_ns/device_rpc_ns/visibility_ns/release_ns`。B 的 `owner_check_ns` 含排队，另有 claim、acquire、bind、transfer、release。B 各阶段包含在 A 的 RPC 中，native 和 checksum 又包含在 acquire 中。用受控采样对照 B 服务端 CPU、调度和线程等待，避免重复累加。

## 5　首批 R5 改动的验证与复测顺序

本节数字对应引入分块前的开发快照。实际执行请用[最新现场任务](residency-r5-field.md)，含原生升级、冷读副本检查和分块对照。

### 先在开发机复现

在共享仓库根目录执行。设置 `R4_ROOT` 指向现场交付的 `results-r4-20261218` 目录。前两条只依赖标准库，CPU 测试另需 PyTorch、NumPy 和本次配套的 SDK Python 源文件。

~~~bash
python3 -S -m onload_tests.residency_r4_audit "$R4_ROOT" \
  --compare 32 22 --compare 16 12 --compare 4 2 \
  --runs 2 4 6 12 16 22 32 --project 6 12 22
python3 -S -m onload_tests.residency_matched plan --five
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python3 -m unittest onload_tests.test_owner_gather onload_tests.test_dual_mode_replay \
    onload_tests.test_residency_r4_audit onload_tests.test_residency_matched
~~~

| 本地 CPU 验证 | 结果 |
|---|---|
| DataSystem `tests/python/test_hisparse.py` | B089 76 项、较新版本 75 项通过。128 页 × 4 角色，先解析再逐页持有时清单 GET 从 129 降到 1，目录检查从 257 降到 129，增减引用各 128 次不变。两个独立会话、3 个并发读者得到 3 份逻辑引用和 2 次物化 |
| 框架适配 | 两版 SDK 下，vLLM `test_hisparse_external_source.py` 各 24 项、SGLang `test_hisparse_datasystem_cpu.py` 各 38 项通过。旧 SDK 兼容路径另做 CPU 验证。这里只覆盖适配代码与模拟存储 |
| 共享工程 `unittest discover -s onload_tests -t .` | 两版 SDK 各发现 542 项，通过 530 项，12 项 CUDA 相关测试跳过。未运行 GPU、UB、原生双机 worker 或真实模型 |
| [池端批读及故障注入](../../onload_tests/test_owner_gather.py) | 4 个 16 B 对象，1 次导出、1 次池端调用、1 次 B 原生批读、64 B 物化、32 B 有效写入。重复读 3 次、准入阈值 2，B 物化 2 次。校验乱序完成、单路失败、丢回复、身份变化、目标冲突与拒绝复用。合并换入和异步封页组合回放覆盖 40 次 attention、40 个新增行和 8 次封页确认 |

### 现场执行

1. 按[环境重建指南](rh2d-environment.md)和 [R4 基线任务](residency-r4-field.md)的部署部分复核 B089、worker 身份、同平面路由、注册和释放。保留现场修复的 post_batch 回复、按 rail 与 wr_id 记账、共享 JFC 进展和提前到达 CQE 处理。核对映射隔离后先验单路、单目标、循环导出释放及失败排空。未确认安全时仅运行 CPU、主存和 staged 验证。
2. 使用同一安装、同一客户端配置、相同读窗口、相同预热与写策略。R4 原基线保持 `device_gather_limit=0`。以下命令复用站点私有变量，输出目录应全新，命令不打印认证参数。先跑小型校验，再跑五路径，后续单变量调优可去掉 `--five` 只做远端两臂。
3. 另开采样运行，测量开销不要混入正式计时。使用 `--diagnostic --rounds 1 --system-interval-ms 100` 时同时检查 A 提交线程、B 服务线程的排队、syscall、CPU、CUDA event、CQ 和映射拆除时间。先比较无采样基线，再选择 perf、SPE、BPF 或 ftrace 逐个定位。若 `device_rpc_ns` 远大于 B 内部总和，查报文、序列化和两端调度。若 B 的 `native_ns/checksum_ns` 主导，优先试有界缓存与读粒度。若 `bind/transfer/release` 主导，检查资源复用和实际 doorbell、CQE 计数。只有未决传输并发安全且大块已压满单口后，才评估多口收益。

~~~bash
umask 077
printf '%s\n' '{"seed":93143}' > "$PRIVATE/r5-hold.json"
common=(--config "$A_CONFIG" --consumer-id "$A_ID" --owner-id "$B_ID"
        --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY")
python3 -m onload_tests.residency_matched run "${common[@]}" \
  --case smoke --rounds 1 --out "$PRIVATE/r5-smoke"
python3 -m onload_tests.residency_matched run "${common[@]}" \
  --five --workload "$PRIVATE/r5-hold.json" --out "$PRIVATE/r5-path"
python3 -S -m onload_tests.residency_matched compare --out "$PRIVATE/r5-path"
~~~

默认 origin 对照为 64 请求、4 活跃、4 层、80 步、每请求 512 KiB，3 轮交错。DataSystem 各臂自动提供相同的活跃尾页预算，核对实际提交、旧页读取、末尾状态、写协议、软件和轨迹。使用 `--group strategy --policies 文件` 比较不同的缓存或异步策略，复算时同样传入 `--group strategy`。诊断、少于 3 轮、稳态层或独立稳定批间隔不足 1,000、缺少直接读或关键指标跨轮 CV 超过 5% 等情况标为 `EXPLORATORY_ONLY`。独立批间隔数不等于 batch 内重复的请求 ITL 数。正式报告同时给出生命周期 token/s、含退出时间的吞吐、稳态吞吐、层 onload 与请求 ITL p50/p95/p99、CPU ms/token、双方峰值内存、历史发布和封页等待。

| 尝试 | 只改变的条件 | 可证伪的期望 |
|---|---|---|
| 旧路径对新协议 | 0 → 1，保持单路、同步封页、无缓存 | 目标不变，跨机往返减少，若耗时未降则重查 B 侧处理和真实调用次数 |
| 批大小 | 1 → 2 → 4 → 8，再看窗口 | 每批对象数上升，所有字节与完成对平。若 CPU、ITL 或内存恶化，保留较小批量 |
| B 端热页 | 禁用 → 固定字节预算，准入 1、2，改变热点和散布 | 物化与校验下降应覆盖新增整页复制成本。分别公布双方 RSS 和 DRAM 预算 |
| 私有封页 | 先固定同一尾页预算，再改异步深度 0、2、8，最后单测借用 | 满页尖刺、后台确认、末尾 drain 与失败传播一起核对。避免只把等待挪到请求结束 |
| 真实容量压力 | 固定总请求和到达序列，单请求 10 GiB 起，单独提高 max_active 和 batch，限制 A 的主存 | 本机 pinned 降并发排队与两种远端模式按同 SLO 比较。B 内存需覆盖活跃历史、增量、暂存和回收余量。独立验证真实模型 TTFT、TPOT 前只报告代理指标 |

训练种子 42601 选择参数，保留集 93143 独立复验。每次修改都要在干净基线重放，保存假设、单变量修改、负结果、正确性及回滚理由。A/B 两端只在现场保留经审核的脱敏文本，合计最多 50 个文件，每个最多 5,000 行，不包含二进制、原始凭据或地址，不传出文件，不推送现场资料。遵循[现场归档规则](field-archive.md)，手写文档也需审核。
