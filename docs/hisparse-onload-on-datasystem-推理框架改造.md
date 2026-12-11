# vLLM 与 SGLang 如何接入 DataSystem 的 KV 池

请求能否跳过一段 prefill、某个 token 是否已在 HBM、attention 应读哪个槽，都由推理框架决定。新加的适配器在需要字节时调用 DataSystem 的对象与租约接口，把受保护的本地页交给设备算子。对于已经命中 HBM 的行，decode 继续走框架热路径。

| 开发场景 | 从哪里进入 | 首次接入的配置 |
|---|---|---|
| vLLM | scheduler 的 HiSparse connector 处理匹配，worker 处理 spill/restore 和行镜像，GPU runtime 解析 source/resident/hot 并调度逐层搬运。 | CUDA DSA、单步 decode、线性行，同进程 prefill/decode。[vLLM 修改点](#framework-vllm) |
| SGLang | scheduler 或 PD 队列把请求交给 `HiSparseCoordinator`，协调器处理本地 prefill 备份、PD 准入和逐层 swap-in。 | CUDA DSA、单步 decode、线性行，覆盖 PD 接收与普通 prefill 的 staging 来源。[SGLang 修改点](#framework-sglang) |

初始化时核对设备、布局、图模式与本地预算。显式选择池化而能力不足时，在准入前返回具体原因。vLLM 现有平台接口还包含 ROCm，本阶段验证 CUDA。

<a id="framework-components"></a>

## 谁保存请求状态，谁可以放行 attention

调度器登记每个请求可跳过的 token 数。执行进程持有该请求的设备视图与事件，只在本进程绑定设备地址。进程间传递对象版本、请求代次和完成回执。

```mermaid
flowchart TD
  subgraph Framework["推理框架"]
    direction TB
    sched["调度与准入 · 请求代次及可跳算长度"]
    prefix["前缀与写回 · 分片清单及私有水位"]
    idx["indexer · 当层 top-k"]
    resid["驻留解析 · HBM 命中与候选槽"]
    adapt["执行适配器 · 对象版本与页内行"]
    ready["层完成与槽位发布 · 计划代次"]
    attn["attention 消费流"]
    sched -->|准入或交接| prefix
    sched -->|调度就绪请求| idx
    idx --> resid
    resid -->|行计划与原位置| adapt
    prefix -->|写回或导入意图| adapt
    adapt -->|提交回执或导入完成| prefix
    prefix -->|可跳算的连续长度| sched
    adapt -->|字节完成与可见事件| ready
    ready -->|设备下标与消费依赖| attn
  end
  pool["DataSystem 客户端 · 取得对象租约并绑定设备"]
  ops["设备搬运算子 · 读取或写回字节"]
  adapt -->|查清单、取源、提交分片| pool
  pool -->|版本、受限绑定、确认等级| adapt
  adapt -->|GatherRows 或 WriteBlocks| ops
  ops -->|Completion| adapt
```

vLLM 的 scheduler 通过 HiSparse connector 和 coordinator 对接请求与分片回执，worker 处理页/行写回，GPU runtime 持有 index group、计划缓冲与逐层事件。SGLang 的调度器与 PD 队列负责准入/交接，HiSparseCoordinator 同时掌管 req pool、每层热槽和写回/预取流。适配器据此分布在两侧已有入口，跨进程共享的是同一份逻辑协议。[vLLM connector](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py) · [vLLM runtime](../vllm/vllm/v1/hisparse/runtime.py) · [SGLang coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py)

<a id="framework-scenarios"></a>

## 从 prefill 到下一个请求

| 何时调用 | 框架记录什么 | 框架何时推进状态 |
|---|---|---|
| Prefill 为共享页生成分片 | 登记各层组、平面、TP/PP 分片及必要 indexer 的实际写者，汇集对应版本和等级的回执 | `PublishManifest` 成功后增加可共享前缀。写入结果未决先 `QueryCommit`。半页尾部可作为私有状态交接或重新计算 |
| 新请求匹配外部前缀 | 在兼容域内按页序 `Resolve` 与 `Retain`，恢复必要的辅助状态，释放首个缺口之后多取的引用 | 只登记完整的连续区间，已由本机计算的 token 单独扣除，末 token/logits 遵循框架的重算规则。各实例独立分配本地槽和绑定 |
| Decode 即将覆盖最新 token 槽 | 冻结源或转入受保护缓冲，将已前向生成且已接受的有效行写入请求私有分片 | 源读完方可复用槽，私有水位按相应池提交推进。EOS、抢占或迁移要覆盖最后一行，刚采样但尚未执行 forward 的 token 还没有 KV |
| PD 接手 | 接手端保活交接清单与请求代次。短序列预装直通路径所读的全部热行，长序列从空热身份开始 | 接手端恢复必要辅助状态，以旧写者代次为条件取得新写权并回传 ACK。生产端收到同代 ACK 后释放最后一份私有状态 |
| 请求取消 | 停发新操作，隔离在途槽，排空后 `Abort` 未提交写、`Release` 物理读租约、`DropLogicalRef` 逻辑引用 | 迟到回执只归属原代次。区间重新分配前须排空原设备访问 |

分片写回和前缀导入的消息顺序、发送方与接收方见两条时序。[共享前缀](hisparse-onload-on-datasystem-详细设计.md#publish-reuse) · [私有快照与 PD 交接](hisparse-onload-on-datasystem-详细设计.md#private-handoff)

## 推理框架如何调用适配器

下表是拟议的接入契约。vLLM 和 SGLang 沿用各自的调用约定，由适配器把请求、预留槽和流依赖翻译为对象读写与设备搬运。关闭插件时运行原生路径，开启时才加载 DataSystem SDK 和设备算子。

| 钩子与调用时机 | 上游交给插件的输入 | 插件交回的结果及上游动作 |
|---|---|---|
| 选择后端，分配 KV 池前 | 设备上下文、布局、执行模式、本地预算 | 支持的布局/模式与窗口约束。框架据此选择可用配置并建立逻辑页表 |
| 查询与导入前缀，请求准入时 | 请求代次、兼容域、有序块哈希、全部必需分片和 indexer 状态规格 | 连续候选区间和导入完成状态。框架验证辅助状态已恢复后，登记实际可跳算的 token 数 |
| 交付待写数据，prefill 分片或已接受的 decode 行生成时 | 分片所有者、覆盖区间、设备视图、源就绪依赖、共享或私有用途 | 源读完的设备依赖、池提交回执及逐项失败。框架分别决定何时能复用源槽、交接或推进已写水位 |
| 提交当层 miss，indexer 与热命中判定完成时 | 框架原生选择、已解析的逻辑源行、已预留的目的槽或待配槽的位置、两端布局、请求/计划代次、消费流 | 与该计划对应的完成状态及 fence。框架在全部有效行就绪后发布驻留身份，按原选择顺序向 attention 提供下标。失败时冻结或失效受影响槽 |
| 结束、抢占或 PD 交接时 | 请求代次、应保留的已接受范围、在途读写及对端接手状态 | 本代操作的排空和交接结果。框架据此释放热槽和逻辑页映射 |

### 把框架下标翻译成源行和目的槽

适配器把框架本地编号翻译为同一内容版本的页内行和预留热槽。对象查找、租约和搬运的签名、状态及释放条件见[跨模块接口](hisparse-onload-on-datasystem-详细设计.md#contracts)。

**SGLang** 的单步 DSA 输入是请求内位置 `p`，热区身份是 `(req_pool_idx,p)`。现有 miss 计划的源是 `req_to_host_pool[req_pool_idx,p]`（int64），目的为绑定表给出的 device 行（int32）。可给 source 页分配稳定的逻辑行段，增加逻辑页到对象版本/页内行的映射。若段内不连续，在生成计划时保留请求身份与原始位置。热区返回给 attention 的仍是 device 行。C4 的一行对应压缩位置，MiniMax 路径选择块后展开为 token，均须由布局和选择策略显式声明。

**vLLM** 用 `batch_idx` 查当步 source/hot 块表，用稳定的 `req_state_idx` 查跨步状态。源行 `g = source_block[p // B] * B + p % B` 是本机 source 命名空间，物理目的行 `d` 由 hot 租用块和槽偏移得到。attention 索引为 `(d // B) * attention_block_stride + d % B`，步长单位为行。以 B=64、块 41、块内偏移 7、步长 256 为例，搬移写第 2631 物理行，attention 读第 10503 个视图下标。适配器将 source block 映射至池中对象/版本，再绑定到有界的本地窗口。框架 source id、GPU 物理块号、CPU 虚拟地址都不能跨实例作为数据库主键。source id 或请求槽回收前必须等旧事件完成，递增 generation，清除旧热区身份和映射。

## 一个 decode 层怎样按需取行

```mermaid
sequenceDiagram
    participant F as 框架调度器或 worker
    participant R as 本地索引与驻留逻辑
    participant D as DataSystem 客户端及池
    participant O as Onload 算子
    participant A as 本层 attention
    F->>D: 按请求和预算预取可能用到的页
    F->>R: indexer top-k 和当前热区状态
    R-->>F: attention 下标及真实 miss 行
    opt 含尚未就绪的必需页
        F->>D: 图外按真实 miss 精确补取并校验
        D-->>F: host URMA 到本机缓存窗口完成
    end
    F->>D: AcquireRead 校验版本与范围并 pin，Bind 本设备视图
    F->>O: GatherRows 读取绑定页，写入 HBM 已预留槽
    O-->>F: 当前批次的完成状态和依赖事件
    F->>A: 全部该层有效行成功，计算流等待事件
    F->>D: 最后使用源页的读者完成后 Release
```

- **逐波取数。** eager 路径将紧凑的 miss 页编号和有效计数从设备取回。适配器按不同源页合并取数，每波只向 GPU 搬所选行，末次读后释放该波源页。命中 HBM 的层直接消费。
- **图回放。** 启动前在固定缓冲中安装本轮可读的映射并持租。无法证明本轮可能选中的页全部可读时，走 eager 或分段执行，由图外路径处理远端缺页。
- **身份与失败。** 原生 resolve 可更新身份和 LRU。执行进程冻结目的槽直至本层完成。失败后排空旧传输，再重试原计划或失效受影响的身份并重建。共享计划逐层提交完成状态，参与同一 collective 的 TP rank 协调退出或回退。
- **本地预算与页表。** 将逻辑 source 容量与读窗口、锁页和在途写额度分开核算。单个最小物化单元装不下时在准入阶段报错。按分片保存内容版本和本地分配代次，只刷新新增、失效或本步需要的绑定。两层代次从 `[7,2]` 变为 `[7,3]` 时第二层必须重新绑定。池失联时仅允许使用同版本的完整本地数据或精确重算。

<a id="framework-resolver"></a>

### 在哪个源码入口区分热命中与待取行

驻留解析器保存每个待取逻辑行及其在原 top-k 中的全部位置。以下三个入口采用相同的本层完成条件，区别在于确定真实 miss 的时机和输出视图。

| 框架入口和计划形状 | 在该入口生效的行为 | 何时能交给 attention |
|---|---|---|
| vLLM decode，`_resolve_residency` → `_swap_rows`。原生输出含分段的 `swap_host_physical_rows / swap_device_physical_rows / swap_counts` | 保留 resident block 表直接翻译及 hot identity 命中。可选的驻留核扩展用 `reach[g // B]` 标示 host 页可取性。在验证两种 HBM 命中**之后**对真正需要 host 字节的行分流，保留重复选择的原位置。普通 source 块没有 resident 副本时仍可能命中热槽 | 同一 index group 可复用解析计划，每个消费层等待自己的换入结果。HBM 全命中时不触发远端读取。[vLLM 驻留核](../vllm/csrc/hisparse_kernels.cu) |
| SGLang 单步，`swap_in_selected_pages` → `_run_swap_in_kernel`。anchor 可产出 `miss_src / miss_dst / miss_count`，skip 层重用计划 | 保留 newest、原生直接映射和每层热槽命中。可选的驻留核扩展以 `h = req_to_host_pool[rid,p]` 查 host 行。现核第一轮建的是 top-k 哈希，随后扫描 device buffer 才得知哪些位置命中。在真正 miss 已知、配对驱逐槽之前分流。外部路径须连 anchor 本层一起搬入 | anchor 与各 skip 层用各自完成事件。适用共享计划的前提是各层槽位映射同步。独立 index 层按自己的 top-k 解析。[SGLang 驻留核](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh) |
| vLLM prefill staging，`gather_prefill_cache` 提供 `row_ids / dst_rows / miss_mask` | 目的为本次 prefill 的 staging 视图。resident 行沿用 D2D。需要 host 字节的有效项可用 `compact_plan<ByMask>` 形成搬移对。若后端直接消费原生 mask，保留相同的选中位置与目的偏移 | staging 的 D2D 和各必需 H2D 均成功后，允许本次 prefill 消费。共享前缀写回另走发布接口。[vLLM staging 入口](../vllm/vllm/v1/hisparse/runtime.py) |

对尚未分配目的槽的待取项，执行进程保存逻辑行及其全部选择位置。物化后在同一层分配或重放，已命中和已填好的槽继续受保护。若原地 resolve 提前更新身份，须隔离该组，失败时排空后重建被覆盖的槽与映射。私有计划可暂记未就绪位置。交给 attention 的结果中，只有原已屏蔽的位置才允许为 `-1`。[按 reach 分流](hisparse-onload-on-datasystem-算子设计.md#op-by-reach) · [身份回滚的适用条件](hisparse-onload-on-datasystem-算子设计.md#op-rollback)

<a id="framework-changes"></a>
<a id="framework-cross-review"></a>

## 修改哪些文件

先实现后端选择与逻辑 source 页表。写回及准入可用逐分片收据替身开发，读路径可用静态计划和受控完成事件开发。各项的前置依赖和独立交付见[框架交付物与依赖](hisparse-onload-on-datasystem-阶段一并行任务清单.md#framework-tasks)。

<a id="framework-sglang"></a>

### SGLang

**分块 prefill 怎样接上外部前缀。** 当本机已完成若干页，且池中还有连续的后续候选页时，协调器先核对已有部分各层 KV 与 indexer 分片的大小和内容摘要。只有前段一致才恢复后续页并增加命中长度。发布重复候选时也按完整清单核对，出现分歧的活动请求保留私有数据。HiCache 的独立整页 API 按 `pool_name` 操作，每个池有自己的发布边界。[分块导入与发布](../sglang/python/sglang/srt/managers/hisparse_datasystem.py) · [三方竞争契约](hisparse-onload-on-datasystem-详细设计.md#upstream-publication)

**同一步补齐由哪种 miss 触发。** 普通 HiSparse 将已经备份的历史行映射到物理 host 槽，即使 GPU 热槽 miss，本机也已有读取地址。启用 `--hisparse-config` 中的 `datasystem` 后，model runner 选择 `DataSystemCoordinator`。准入或备份后，`req_to_host_pool[slot,p]` 存请求内位置 `p`，每个请求按层和逻辑页另存对象引用。物理 P/D 入站槽只在接收和必要的短请求预加载期间使用。只配置 HiCache 的整页存储插件会沿用 HiCache 自己的槽位管理。[构造入口](../sglang/python/sglang/srt/model_executor/model_runner.py) · [准入与页映射](../sglang/python/sglang/srt/managers/hisparse_datasystem.py) · [HiCache 存储插件](../sglang/python/sglang/srt/mem_cache/storage/datasystem.py)

原生驻留核在 top-k 中选出 GPU 热槽缺少的历史行，记录逻辑源行、目标热槽和有效数量。`DataSystemCoordinator` 使用仅生成计划的分支，按请求和页归并有效项。本机读租约保证该对象页可用，算子只搬选中的行。anchor 和共享该计划的层都完成后才能使用这些热槽。已在本机 DataSystem worker 的页可由本机提供，因此热槽 miss 次数和远端取页次数要分别计数。当前 eager 实现将计划取回 CPU 并逐页等待。短请求走预加载后的直接映射，验证冷读须选超过热区容量的历史并令 top-k 选中被换出的行。[原生 miss 记录](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh) · [计划执行](../sglang/python/sglang/srt/managers/hisparse_datasystem.py) · [读租约与等待](../hisparse_onload/bridge.py)

| 修改位置 | 开发内容与影响 |
|---|---|
| 后端和 host 池配置。[配置校验](../sglang/python/sglang/srt/arg_groups/hisparse_hook.py) · [HiSparseCoordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) | 在 `HiSparseCoordinator.__init__` 接入可选 provider。独立分配逻辑源编号和有限的 host 窗口，初始化时验证布局、图模式和本地额度。HiSparse 当前要求关闭 radix，外部 provider 需另接前缀查询与导入。 |
| HiCache 整页存取。[动态工厂](../sglang/python/sglang/srt/mem_cache/storage/backend_factory.py) · [HiCache 接口](../sglang/python/sglang/srt/mem_cache/hicache_storage.py) · [KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h) · [设备 Blob 接口](../yuanrong-datasystem/include/datasystem/hetero_client.h) | `StorageBackendFactory` 的动态插件可沿用 `HiCacheFile` 的 `get_data_page / set_from_flat_data_page`。按 `PoolTransfer.name` 选择已注册的 host 池，用 `keys` 与 `host_indices` 对接 DataSystem **host Get/Set**，逐池、逐页返回结果。`batch_get_v2 / batch_set_v2` 的缓冲位于 host，设备 Blob 需走设备端点。整页往返与稀疏 decode 分别验证。 |
| Prefill 发送、PD 与 staging 准入。[prefill 队列](../sglang/python/sglang/srt/disaggregation/prefill.py) · [decode 队列](../sglang/python/sglang/srt/disaggregation/decode.py) · [batch 结果处理](../sglang/python/sglang/srt/managers/scheduler_components/batch_result_processor.py) | 从 `send_kv / _send_kv / process_disagg_prefill_transfer_queue` 的 chunk 与完成队列导出 manifest 及配套状态。在 coordinator 的 `admit_request_into_staging / move_ready_reqs / admit_request_direct` 接入 provider，按 TP 收据确认 KV、indexer 等必需池可读后准入。 |
| 逐层换入与共享计划。[CUDA wrapper](../sglang/python/sglang/kernels/ops/kvcache/hisparse.py) · [DSA backend](../sglang/python/sglang/srt/layers/attention/dsa_backend.py) | `swap_in_selected_pages / _run_swap_in_kernel / _run_copy_only_kernel` 接入生产用的仅计划分支，基于 `RecordMissPlan` 交付原位置与搬运计划。单独启用 debug skip_io 会略过必要字节。anchor 与 skip 的命中判定、回放及等待点见[计划入口](#framework-resolver)。 |
| 私有尾页与释放。[coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) · [allocator](../sglang/python/sglang/srt/mem_cache/allocator/hisparse.py) | 在 `_eager_backup_previous_token / map_last_loc_to_buffer / wait_for_pending_backup / release_request` 保留最新 token 槽覆盖前的生产者依赖、压缩比例和尾页有效范围。投机解码只发布已接受部分，映射与源租约持有到末次访问完成。 |

<a id="framework-vllm"></a>

### vLLM

**逐行镜像怎样形成可共享页。** `_enqueue_row_dma` 在生成物理 DMA 地址之前仍有 resident 源行、逻辑目的行和行数。启用 `hisparse_source_store` 后，此处将行段交给每层的 `SourceLayer.mirror`。worker 按逻辑块、块内偏移归并，对局部覆盖读取旧版本中应保留的字节，写入新版本，整页提交成功后更新映射和有效行位图。首次写某块即可取得私有对象引用。默认开启的 `eager_host_mirror` 每步镜像相应行，稀疏读可以消费已提交的有效行。一行更新也可能读、写各一整页，测量时应分别记录有效行和对象字节。[行镜像入口](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py) · [源页与有效位图](../vllm/vllm/v1/hisparse/external_source.py) · [部分页写入](../hisparse_onload/bridge.py)

共享发布有独立条件。调度器按兼容域、cache salt 和 prompt token 链计算候选键，把将于本轮凑齐的完整前缀单元及其 source、indexer 块号发给 worker。单元行数取两类块行数的最小公倍数。worker 在 `finish_forward` 完成镜像后，检查 source 行覆盖、写入全部必需分片，再发布 manifest。decode 新行只沿私有写路径提交。开启外部前缀共享时，启动校验要求即时镜像，使最后一个 prefill token 单独成步也能在发布前写回。同批同键先合并目录查询。跨 worker 同时观察到缺页时，各自备齐全部分片，由 DataSystem 选出完整胜者。只有各角色内容一致才绑定，分歧请求保留当前页和后续历史的私有版本。[候选键与发布](../vllm/vllm/v1/hisparse/external_prefix.py) · [当前实现边界与测试记录](hisparse-阶段一开发与双机测试.md#framework-publish-review)

| 修改位置 | 开发内容与影响 |
|---|---|
| 后端选择与 cache ops。[backend](../vllm/vllm/v1/hisparse/backend.py) · [runtime](../vllm/vllm/v1/hisparse/runtime.py) | `get_hisparse_backend` 已按平台类名选择并缓存实例。可新增显式覆盖选项，`create_cache_ops(runtime)` 为每个 runtime 建代理。四个实际核调用中保留驻留解析与写后失效，接管 compact gather 和 prefill masked gather。请求状态、租约和完成事件按 runtime 或会话隔离。 |
| source 页表、设备布局与逐层读取。[create_hisparse_layout](../vllm/vllm/v1/hisparse/layout.py) · [分配与绑定](../vllm/vllm/v1/hisparse/binding.py) · [runtime](../vllm/vllm/v1/hisparse/runtime.py) | 在 `allocate_hisparse_kv_caches / bind_hisparse_kv_caches` 将依赖连续 host tensor 的逻辑块映射到本地有限窗口。`_resolve_residency / _swap_rows / gather_prefill_cache / wait_for_staged_swap` 按[三种计划入口](#framework-resolver)处理 compact、mask 及逐层依赖。保留 resident 的 D2D、resident/hot 别名及 stride。HMA 目的块字节跨度取热张量 `stride(0) × element_size()`，attention 的块跨度另以行为单位。通用 `wait_for_layer_load` 自身不执行热区 gather。 |
| D2H 写回、H2D 恢复、CoW 与分片写者。[worker](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py) · [共享池布局](../vllm/vllm/v1/hisparse/layout.py) | `_submit_dma_descriptors` 的 spill/行镜像做 D2H，保留 `_enqueue_row_dma` 的逻辑目的、有效范围、生产事件与描述符。`_restore_pages` 虽也调用 `swap_blocks_batch`，须申请读绑定并做 H2D。`_copy_host_blocks` 的 CoW 同样使用版本化视图。保持 draft 镜像晚于 target，并在 `start_step / finish_forward / _finish_previous_step` 处理完成与资源回收。通用 `save_kv_layer` 是空钩子。关闭共享 host 池后，各 rank 默认都会写。GQA 分片也不走原生共享池。只有可证明字节一致且各消费者能读取同一供给时，才可为该副本组选代表写者。 |
| 连续前缀与异步导入。[connector](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py) · [匹配契约](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/base.py) · [coordinator](../vllm/vllm/v1/hisparse/coordinator.py) | 原生 `get_num_new_matched_tokens` 返回 `(0, False)`。接入后按 `num_computed_tokens` 扣除本机已算长度，返回额外连续 token 数和异步标志，未能判定时把返回元组的第一项设为 `None`，由 scheduler 稍后重查。在 `update_state_after_alloc / build_connector_meta / update_connector_output` 传播导入及逐分片结果。`finish_host_import` 按此前登记数量完成，较短的可用前缀须先修正登记长度。`update_spills / _publish_host_blocks_if_ready` 仅推进该代完整页。 |

**vLLM 导入时如何处理 indexer。** `get_hisparse_kv_cache_groups` 的组装路径分别建立 host source 组和支持 KV transfer 的 `HISPARSE_INDEXER` 组。后者存放下一次计算 top-k 所需的索引状态。原生 `finish_host_import` 推进 host source 的可读页并可发起 resident 恢复，它自身没有跨实例装载 indexer 字节。请求留在同一个进程时，已有且匹配的 GPU indexer 块可继续使用。跨实例跳过 prefill 之前，连接器须在接手端核实同版本 indexer 已就绪，或安排传输/精确重建后再确认相应长度。仅收到外部 KV 页时，应缩短命中并重算缺口。indexer 作为清单的必需依赖，可以通过它自己的传输入口恢复。[两组的创建与传输属性](../vllm/vllm/v1/hisparse/layout.py#L249) · [host 导入的实际生效范围](../vllm/vllm/v1/hisparse/coordinator.py#L694) · [前缀对 indexer 的依赖](../vllm/vllm/v1/hisparse/coordinator.py#L728)

两侧均对源编号先检查范围再转换（vLLM 的 source row 默认 i32，SGLang 的 host loc 可为 i64）。图路径使用稳定地址表与设备端有效计数。跨对象偏移及长度使用足够宽的整数。替换传输后端时，框架继续交付对象版本、源行和目的视图。

<a id="framework-acceptance"></a>

## 怎样从真实框架入口验证

测试从框架原有的准入、worker 和 attention 路径进入，接入进程内 provider 替身。让测试替身逐分片返回收据、改变绑定代次，或延迟某次搬运。可复用现有夹具。[SGLang coordinator 单元测试](../sglang/test/registered/unit/managers/test_hisparse_unit.py) · [vLLM connector 单元测试](../vllm/tests/v1/kv_connector/unit/test_hisparse_connector.py) · [vLLM 端到端用例](../vllm/tests/v1/e2e/general/test_hisparse.py)

| 输入或故障 | 应观察到的框架结果 |
|---|---|
| 本地全热、远端全冷、预取错页。另关闭插件运行原配置 | 热命中直接消费，全冷用有界窗口分波且所有有效行到齐后才执行 attention。与原生后端逐字节比 KV、逐项比索引，并按其既有数值容差比输出。关闭插件时沿用原路径 |
| 两 rank 写同页的不同分片，延迟一份收据。候选前缀 A、B、C 中 B 缺 indexer | 只发布完整页，C 的命中不延长连续前缀。vLLM 已算 128、完整覆盖 192 时，在页边界和末 token 规则允许下新增 64。租户、模型或语义变更重新匹配，其他请求看不到私有尾页 |
| 同一后端先 spill 再 restore，交错两个请求并注入迟到回执 | 比对双向源、目的和页尾 padding。只推进对应代次的可读水位。跨分片完成后再消费，池提交与持久化回执分别核对 |
| 短序列 PD 导入、取消时半页已写、旧 DMA 迟到 | 直通的槽均已预装。已取消代次无法覆盖复用槽或发布私有水位，排空后引用与注册额度归还 |
| 本地预算小于逻辑源总量，另施加图回放和版本失效 | 准入时识别不支持的组合。受支持的图路径与 eager 的同批结果一致，冷页未就绪时进入图外等待。本地读写缓冲峰值在预算内 |

单机 GPU 的跨流验证、两机传输容量与性能指标、故障恢复的环境与通过条件统一见[三方集成验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。
