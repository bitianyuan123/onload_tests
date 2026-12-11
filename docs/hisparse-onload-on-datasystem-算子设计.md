# HiSparse 换入与写回算子设计

一次 decode 可能只缺一个历史 token 的 KV 行。框架知道这个 token 和目标热槽，DataSystem 知道哪份源页可读。两者准备好后，推理进程里的搬运后端把选中行写进热槽，并告诉计算流何时可读。反向写回同样需要终态，只有目标绑定范围的字节完整可读，框架才可请求提交。[读写接口签名](hisparse-onload-on-datasystem-详细设计.md#contracts) · [操作目录](#op-catalog)

## 谁负责选行、固定内存和搬字节

- **框架适配器**持有 top-k、热槽身份表、LRU 和 attention 消费流。它为真实 miss 预留目的槽，保留每个选择位置。页内容迁移或搬运失败时，由框架决定如何重新解析本层。
- **DataSystem 客户端**在当前设备上下文绑定受版本和权限保护的源或目的区间。worker 在预算内物化远端页。设备算子收到绑定后才能使用该区间，页地址无需暴露给调度器。
- **搬运后端**执行按段读取、打包、DMA 和散布，返回带错误状态和设备流依赖的完成对象。阶段一从线性布局、CUDA 单步 eager、经本机 PCIe 的有界 staging 开始。通过逐区间设备映射检查的组合可直接执行行读取。两条路径以同一字节参考和完成条件验收。

<a id="op-layout"></a>

## 布局、绑定和计划的表示

设备 ABI 可按后端实现。下表规定搬运后端在执行前必须检查的字段及其有效期。调用参数以[跨模块签名](hisparse-onload-on-datasystem-详细设计.md#contracts)为准。`Resolve` 指 DataSystem 解析对象位置，与框架的 residency resolve 分属不同层。

| 类型 / 操作 | 输入与输出 | 所有者与约束 |
|---|---|---|
| `Binding` | 绑定 id、租约/写事务、对象版本与区域代次、provider、设备上下文、权限、各局部页的长度/有效行及就绪依赖 | DataSystem 客户端在本进程为目标设备构建，按版本和权限绑定。页号是 batch 局部表下标。VA、MR、token 留在 provider 私有载荷中，搬运完成前保持映射 |
| `RowLayout` | 单端布局描述。`pageTokens`、`pageBytes`、页表或块步长，按行定义有序的 `(offset, tokenStride, bytes)` 段 | 框架依据实际 tensor、层、dtype 和 padding 提供。**源端和目的端各一份**（合称 `LayoutPair`），每段逻辑含义和长度一一匹配。支持的布局由 provider 声明 |
| `GatherPlan` | 有效项 `(srcPage, srcOffset, dstPhysicalRow)`，`count`、`capacity`，可附分块 permutation 或原始位置映射 | 框架产生，适配器把逻辑位置转成与该 `Binding` 相符的页下标。源位置使用足够宽的整数，SGLang 的 `int64` host loc 不能静默窄化 |
| `Completion` | 提交错误，或异步 ticket，可查询/等待终态及获取设备可等待的 fence | 搬运后端保留绑定、表和临时缓冲，调用方保留 tensor 与 stream 上下文。完成区分数据可见、确定失败、在途未决。CUDA event 只代表该流的进度 |

**按字节寻址**　给定单端页 `p`，行内序号 `t`、段 `s` 的起点为 `pageBase[p] + segment[s].offset + t × segment[s].tokenStride`。热区同理，将 `dstPhysicalRow` 用目的 `pageTokens` 做商余分解，线性块用 `base + p × blockStrideBytes`，非连续块用绑定页表。每侧仅复制本行各逻辑段，保留两侧原有 padding。`WriteBlocks` 可在独占、布局相同、整个目标对象（含允许写入的填充）由本批覆盖时走整页 DMA。

| 布局 | 两端布局的构造方式 | 核验点 |
|---|---|---|
| 连续 MLA / fp8 | 从张量实际的 dtype、stride 和有效宽度推导段，可含 scale。每侧独立传块步长 | 一行只复制有效 payload。vLLM `cache_row_ptr` 用 `hot_block_stride` 跨过块尾间隙，attention 的索引换算由框架完成。[vLLM CUDA 源码](../vllm/csrc/hisparse_kernels.cu) |
| DeepSeek V4 C4 | 源、目的分别按 64 行寻址，value 段 `(0,576,576)`、scale 段 `(36864,8,8)`。每页 37,440 B，含 64 B 尾部填充 | 原生 `transfer_item` 两次调用 `get_pointer_paged`。第 0 行的 8 B scale 应写在偏移 36,864。若从偏移 576 开始写，会覆盖第 1 行 value。用第 0、63、64 行和 padding 哨兵验证。[C4 双端页寻址](../sglang/python/sglang/kernels/jit/include/sgl_kernel/deepseek_v4/kvcacheio.cuh#L31) |
| 多层页 | `page_first` 在 token 维与层维交错，层 `l` 的段偏移 `l × rowBytes`，行步长 `L × rowBytes`。`page_first_direct` 对应 `[page, layer, token, ...]`，需重新计算两者 | 每个布局按实际 buffer stride 构造，同页其他层保持原字节。[SGLang MLA host pool](../sglang/python/sglang/srt/mem_cache/pool_host/mla.py) |
| MHA 的 K、V | 各平面分别给布局、源表和目标视图 | K、V 均成功，再发布共用的槽身份；一边失败使整步不可读 |

构造时检查 `pageTokens > 0`、段数量与设备能力相符、段长匹配、目的逻辑段无重叠，并以溢出检查的 64 位算术验证最后有效行的 `offset + t × stride + bytes` 没有超出该对象或 tensor 可访问区间。执行时检查有效行数、计数、下标和版本。两个活动条目写同一目的槽需证明同源且先去重；冲突源返回计划错误。空计划返回成功的空完成对象。只有框架显式 mask 掉的项可以剔除。

## 一层解码从准备源页到消费热槽

```mermaid
sequenceDiagram
    participant F as 框架适配器
    participant D as DataSystem 客户端与 worker
    participant O as CUDA 搬运插件
    participant A as Attention
    F->>F: 从本步 top-k 生成 miss 计划，预留目的槽
    F->>D: Resolve(对象和版本)
    opt 远端或溢写
        F->>D: Prefetch(去重后的页)，等待本地可读
    end
    F->>D: AcquireRead，Bind(租约、设备、访问范围)
    D-->>F: 本地视图与 ready 依赖
    F->>O: GatherRows(计划、源/目的布局、依赖)
    O-->>F: Completion
    alt 全部平面和分批传输成功
        F->>F: 发布本步索引和驻留身份
        F->>A: 带设备依赖的完整输入
    else 失败或取消
        F->>F: 阻止消费，排空在途写并作废受影响槽
    end
    F->>D: 搬运排空后 Release(租约)
```

<a id="op-catalog"></a>
<a id="op-t-review"></a>

### 七项操作怎样接在一起

| 调用入口 | 调用者及触发点 | 返回值及其使用者 |
|---|---|---|
| [GatherRows](#op-gather) | 框架已为一批 decode miss 或 prefill staging 行取得读绑定 | 设备后端写目的行，返回 `Completion`。计算流汇合各波和各平面后读取 |
| [WriteBlocks](#op-write) | prefill 分片生产完成，或 decode 新行被接受，框架已取得写绑定 | 设备后端写指定范围并报告终态。框架据此向 DataSystem 提交该分片 |
| [compact_plan&lt;ByReach&gt;](#op-by-reach) | 框架拿到真实 miss 的分段计划，需区分本地可搬与待取源 | 返回两组带计数和位置映射的计划。框架据此申请物化、绑定并分波换入。eager 路径也可以在适配器中完成同样的拆分 |
| [compact_plan&lt;ByMask&gt;](#op-by-mask) | prefill staging 已有 host 拷贝掩码，后端接受紧凑行对 | 返回选中的源、目的行及计数。框架绑定源页后提交读取 |
| [rollback_remote_identity](#op-rollback) | 原地解析已改写身份，框架取消该代预留或搬运失败 | 逐项返回身份失效结果。框架负责受影响槽的隔离与重建，采用延后发布的实现可省略此操作 |
| [vLLM 驻留解析](#op-v0) | runtime 在 HBM 常驻页与热槽都未命中后，按源块区分真实 miss | 原生索引、局部可搬计划和保留所有选择位置的待取计划。框架可在图外完成相同分流 |
| [SGLang 驻留解析](#op-g2b) | coordinator 在热槽命中判定后、驱逐配对前检查 host 行位置 | 可搬条目和待取条目。调度器在本层完成数据搬运后发布 `top_k_device_locs` |

```mermaid
flowchart TB
    Written["Prefill 分片或已接受的 decode 行"] --> Writable["DataSystem 授予写租约，客户端绑定目标"]
    Writable --> Offload["WriteBlocks 写回"]
    Offload --> Receipt["框架确认目标可读后提交，等待所需等级的分片收据"]
    Receipt -->|共享页| Manifest["全部必要分片就绪，DataSystem 发布清单"]
    Receipt -->|私有页| Watermark["框架记录私有版本及有效水位"]
    Selection["当层 top-k"] --> Resolve["框架判定 HBM 常驻和热命中"]
    Resolve -->|HBM 命中| Hot["保留已有热槽及原选择位置"]
    Resolve -->|真实 miss| Split["框架驻留钩子或 ByReach 拆分可搬和待取项"]
    Split --> Pending["保存原选择位置与请求代次"]
    Resolve -->|原地改写后取消| Repair["回滚同代槽身份，排空后补齐或重建"]
    Mask["Prefill staging 的 host 拷贝掩码"] --> Compact["ByMask 压紧源目行对"]
    Pending --> Source["DataSystem 逐波物化，客户端获取读租约及绑定"]
    Compact --> Source
    Source --> Read["GatherRows 写入本波目的热槽"]
    Read --> Publish["框架确认所有必需行和各平面就绪，再交给计算流"]
    Hot --> Publish
```

下述逻辑签名用 `R` 表示计划行数，用 `K` 表示每行容量。vLLM 的一行可对应一个 query token，SGLang 单步路径的一行对应一个活动请求。`count` 的单位为搬运条目，`srcOffset` 为页内行号，布局的偏移/步长以字节计。框架保存每个有效选择在原 top-k 中的位置。多个位置可引用同一物理槽，搬运计划压缩或重新排序后仍由框架恢复原顺序。目录给出的可达性是某一版本的位置提示，DataSystem 的有效绑定才授权本次设备访问。

<a id="op-gather"></a>

### GatherRows · 把一波选中行放入目标槽

**调用和结果。** 框架在 decode 当层或 prefill staging 拿到本波 `ReadLease`、绑定和预留目的槽后调用 `GatherRows`。输入是一组带有效计数的（绑定内页号、页内行号、物理目的行）、双端布局和依赖。处理单位是一个逻辑行在一个平面中的全部字节段。输出是一批目的槽的更新和 `Completion`。搬运后端只写计划授权的字节。框架在所有必需平面和波次到齐后发布 decode 的热槽与下标。prefill staging 还要汇合 resident D2D 分支，向本次 prefill 交付就绪视图。

1. DataSystem 为本机已就绪页建只读视图。能逐范围验证 CUDA 可读映射时，binder 取该设备的 device alias。DataSystem 现有 host 注册回调使用 `Portable`，且分片 pin 允许部分失败；一个 `pinCompleted` 标志不构成每个分片可被 SM 直接访问的证据。[注册回调](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_host_memory.cpp)、[分片注册](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)、[CUDA 内存管理](https://docs.nvidia.com/cuda/cuda-driver-api/group__CUDA__MEM.html)
2. 可映射路径上传本波页表，在设备上读取 `count ∈ [0,capacity]`。每段按源地址、目的地址及段长选择 16 B、4 B 或逐字节复制。vLLM 连续行入口要求 16 B 对齐的行宽、连续热行及二维连续计划，其分段实现使用 512 线程、二维 grid，每个 warp 搬一行。flat 计划可用有界 grid 按 warp 步长遍历，独立测量并发度。[行拷贝原语](../vllm/csrc/hisparse_kernels.cu#L89) · [原生入口与 launch](../vllm/csrc/hisparse_kernels.cu#L1430)
3. 通用 staging 路径按可用预算分批。CPU 可从就绪对象按计划打包行，也可复制整页；经 pinned host buffer 和 PCIe H2D 到临时 device buffer，再由设备 scatter 按目的布局写槽。若计划只在 GPU 上且 CPU 要用它，图边界异步 D2H 计划并等待该依赖。每批引用保留至对应 DMA/kernel 完成，固定大小环形缓冲满时背压并保序重用。
4. 有效条目的源越界、目的越界、`count > capacity`、过期映射或异步复制错误均使本次结果无效。提交前可校验的形状、计数和合法范围须先校验。设备端校验先于相关指针解引用。某批若已写入部分行，未确认的槽保持隔离，排空后才可重试或回收。原生 vLLM 对某些非法 host 行清零是其自带内存池的防御行为；DataSystem 的已提交对象与版本是精确读，有效行被清零、截断或跳过都会改变 attention 的输入。

**验收样例。** 源页 B 的两行为 `20 21 | 22 23`（十六进制）。计划 `(B,1,7)` 完成后槽 7 为 `22 23`，相邻槽和块尾 padding 保持哨兵。再覆盖错位段首、非 4 B 段长、C4 跨页和 MHA 的 K/V 平面仅一侧完成。任一必需项失败都不能发布热槽。[两端布局与 C4 预期偏移](#op-layout) · [跨模块单窗口样例](hisparse-onload-on-datasystem-详细设计.md#test-vector)

<a id="op-write"></a>

### WriteBlocks · 写回已生成的分片或有效尾行

**调用和结果。** 框架按生产进度，在 prefill 的页/分片完成时或 decode 行被接受后调用 `WriteBlocks`。每个范围指定设备源起始行、目标绑定内页及起始行、有效行数、平面/段，覆盖写租约允许的区间。搬运后端在两端各自的布局下复制，返回所写范围与终态。一页 KV 和一页 indexer 可分开完成。DataSystem 持有未发布对象，框架只有在当前分片成功后才可调用 `Commit`。失败由框架停止发布并请求 `Abort`，DataSystem 在收到搬运后端的排空确认后才可回收该写区间。

1. 框架在 producer 流记录源就绪依赖，DataSystem 在 `BeginWrite` 中分配事务、预期范围及版本。搬运后端在拷贝流等待 producer 后才能读 HBM。
2. 双端连续、布局一致且范围独立时，在 host 构造源、目的和长度数组。vLLM 在 CUDA 12.8+ 编译分支动态查询驱动批量 API，以 stream 有序的源访问提交。legacy 默认流或缺少该符号时，逐项提交异步 D2H。搬运后端逐批检查提交与异步终态，并持有描述符及两端缓冲至完成。[批量分派与回退](../vllm/csrc/cache_kernels.cu#L141) · [描述符生命周期](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L599)
3. 稀疏行或跨层页可先在 device scratch 按段打包，经有界 D2H staging，由 host scatter 写到绑定目标。设备写映射须单独校验写权限与 fence。D2H 事件结束后可解除设备源的在途使用，待目标字节完整可读，搬运后端才返回成功、覆盖范围和有效长度。框架据此提交分片并查收 owner 或所需耐久级别的确认。超时未决时保留隔离区间，以原幂等标识查证终态。

**验收样例。** DataSystem 私有页初值为 `ee ee | ee ee`，写入第一行 `32 33` 后，目标为 `32 33 | ee ee`。此时搬运完成仅说明目标绑定中的第一行已写好。收到覆盖该行、该请求代次和所需确认等级的 `Commit` 收据后，框架才将可交接、可从池恢复的已提交水位推进一行。其他请求仍无法通过共享前缀查到它。对整块输入强制走批量与逐项路径，比对目标字节。再注入第二批提交失败，排空可能在途的写，保持未决分片隔离。提交错误下标只标识失败位置，签发完整分片收据还须核验所有范围的终态。

<a id="op-by-reach"></a>

### `compact_plan<ByReach>` · 拆分已选中的真实 miss

框架先从原生解析器取得 `swap_host_rows[R,K]`、`swap_device_rows[R,K]`、`counts[R]`，再交出该计划代次的可达性快照和原选择映射。压缩返回两份带有效计数的计划。**本地候选**保留源行、目的槽；**待取项**保留源引用、页内行、原选择位置，以及已预留的目的槽。框架若在重放时才分配待取项的槽，就随计划保留重放输入。压缩操作只读取这些记录，物理租约和驻留身份分别由 DataSystem 与框架维护。

1. 只枚举每行 `0 ≤ j < counts[r] ≤ K` 的有效前缀，忽略槽尾旧值。vLLM 的源行 `g` 通过 source 块大小 B 得到 `g // B` 和页内行。SGLang 的 `int64 h` 通过框架映射定位对象和页内行，保留完整宽度。先检查映射、代次和范围。越界、计数溢出或容量不足使本批分流失败。
2. 框架在同一计划代次提供稳定的 reach 快照。阶段一将本地物化就绪的候选归入本地候选，其余归入待取项。待取项标明远端、待恢复、未知/缺失，分别触发物化、L5 恢复或重查/重算。DataSystem 在 `AcquireRead` 发现本地候选的版本或位置已变时，框架保留原行并重新定位。
3. 两份计划按原输入位置构成不相交的分区，两者的并集覆盖所有有效条目。框架可按 ObjectRef 合并预取或相同的字节拷贝，保留全部消费者。框架给本地候选绑定并调用 GatherRows，待取项逐波就绪后继续该层。

<a id="op-compact"></a>

**两种压缩共用的设备实现。** 分段计数，用块间 exclusive scan 定出各段输出区间，再按原位置稳定 scatter。按一个 warp 处理一行时，1,024 线程上限、warp 宽 32 的 CTA 同轮最多处理 32 行，更多行需分片或循环。对 33 和 1,025 行、不等长计数、重复源行、跳号 mask 做顺序差分。固定地址连续回放时依次传入满、零和非满计数，检查槽尾旧值没有进入消费视图。[SGLang 原生 64 位 miss 源行](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh#L812)

**例。** 每页两行，分段源为 `[[3,0,x],[2,x,x]]`，目的为 `[[7,2,x],[5,x,x]]`，计数为 `[2,1]`。源页 A（0、1）在本机，B（2、3）待取。本地项为 `[(0,2)]`，待取项为 `[(3,7),(2,5)]`，只需为 B 请求一次物化。任一待取项未确认，本层仍处于等待。原生分段布局与调用入口见 [vLLM runtime](../vllm/vllm/v1/hisparse/runtime.py)。

<a id="op-by-mask"></a>

### `compact_plan<ByMask>` · 压紧 prefill staging 的 host 拷贝

prefill staging 将有效的 host 拷贝掩码交给 `compact_plan<ByMask>(missMask[R,K], src[R,K], dst[R,K], capacity) → flatPairs, count`。框架提供同形状的掩码、源行和目的行。vLLM prefill staging 原生路径已从有效行和 resident group 计算 host miss mask。掩码为零可能表示该行由 GPU 路径供给，也可能是 padding。两者的来源和最终依赖由框架保留。[PrefillStagingPlan 与 gather 调用](../vllm/vllm/v1/hisparse/runtime.py) · [原生 masked gather](../vllm/csrc/hisparse_kernels.cu)

按行优先枚举 `mask != 0` 的项，用[共用压缩实现](#op-compact)得到输出位置与 `count = Σ(mask != 0)`。仅校验真值位置的源和目的，空掩码产生零工作。维度不匹配、有效项错误或计数超限时整批失败，框架丢弃部分输出。框架按对象引用向 DataSystem 查询当前版本，按需将远端页物化到本机。保留原生 masked 搬运的后端可直接消费同一输入。

**例。** `mask=[0,1,0,1]`、`src=[x,3,x,0]`、`dst=[x,7,x,2]` 产生 `[(3,7),(0,2)]`。若第一个零由 resident 行提供，框架仍须等待对应的 device copy 才能消费完整的 prefill staging。

<a id="op-rollback"></a>

### `rollback_remote_identity` · 处理提前发布的槽身份

当原生 resolve 已分配槽并覆写身份，后续读取可能把未到账的行判为命中。此时适配器需要让本代槽身份失效。设备工具可将身份表条目标为 `-1`。槽中的字节、LRU 顺序、attention 下标和共享层映射仍需另行恢复。

**输入、修改和终态。** 框架优先使用本步私有的驻留/LRU 计划或冻结整组，等 gather 成功后再发布。失败时可以丢弃私有元数据。若任一目的槽可能已被写过，须同时失效对该槽原有字节的映射，等待在途访问排空，再从正确版本重建。若接入点必须原地解析，框架在解析前记录请求及槽位代次、预期身份和受影响组。调用补偿时提供 `(stateRow, logicalSlot, expectedIdentity, reservationEpoch)`，逐项返回已失效、重复完成或代次不符。由适配器在同流或受保护的同步点验证代次与身份，再使对应条目失效。vLLM 用持久请求状态行和**逻辑热槽**索引身份表，SGLang 用 req pool 行和所选 evict slot；API 返回的物理目的行不能直接充当该下标。若原生输出不足以找回这两个坐标，必须隔离并重建受影响组。

**触发、恢复与例。** 槽 7 原属 X，resolve 拟把它交给远端行 B，但 B 的传输失败。框架阻止使用旧、新任何身份，等先前写槽的工作排空，从权威页补齐/重建字节及元数据，再恢复调度。旧 epoch 的补偿在槽重新分给 C 后只能返回过期。搬运后端的设备工具即便把对应身份填为 `-1`，框架仍拥有恢复和 attention 放行责任。首版可以通过隔离、延后发布完全避免调用此工具。[vLLM 身份与 LRU 更新](../vllm/csrc/hisparse_kernels.cu) · [SGLang 淘汰槽与身份写入](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh)

<a id="op-v0"></a>

### vLLM 在驱逐配对前分流真实 miss

vLLM 可在 `hisparse_resolve_residency` 增加可选的 `reach_table[nSourceBlocks]`，历史设计称此钩子为 `resolve + reach (V0)`。源行翻译后先查常驻和热身份，确认 miss 后才检查该源块当前是否可取。若 `g` 所在页在远端但该行仍在 HBM，当前层应直接消费已有槽。[热身份分类](../vllm/csrc/hisparse_kernels.cu#L640) · [真实 miss 与槽配对](../vllm/csrc/hisparse_kernels.cu#L724) · [runtime 输出张量](../vllm/vllm/v1/hisparse/runtime.py)

**输入和输出。** 框架给出原生的 top-k、request row/state row、source/resident/hot 块表、hot identity 与 LRU，外加按 source 块编址的同一计划代次的可达性快照。输出为原生热行、attention 索引、可执行的本地 miss 计划，以及待取源行和可追溯的原始选择位置。例如选择 `[g7,g9,g7]` 时，`atomicAdd` 仅追加源行和计数不能确定原位置。应同时保存从原位置到唯一源项的映射，或保留同代输入用于完整重放，确保第 0 和第 2 个选择均被回填。设备端待取计数不能超过各行容量。未提供可达性表或关闭 provider 时走原生接口。

**生效顺序。** 先翻译有效位置，再解析 resident 和 hot 命中。对仍需从 host 换入的唯一源行检查 reach，在真实 miss 与可驱逐槽配对前将其分流。HBM 命中保留现有物理行和 attention stride。对本地候选在隔离的状态中分配热槽，其他候选进入本步待取表。只要还有有效行尚未换入，输出下标就是待补的工作表，框架保留所有有效位置和逻辑有效数，阻止 attention 消费。框架经图外物化后在该代计划中补配槽或重放，再按原选择顺序发布。旧方案由 `-1` 或截短 `valid_counts` 让本层先算的行为会漏读有效行。

**差分与故障。** 当 source 页标为远端但 `g` 已在 hot 槽时，期望零次远端读取并直接复用该槽。再令同页另一有效行未驻留，只有后一行进入待取表。关闭可达性输入后，对照原生路径的索引、LRU 和搬运行。版本过期、待取表容量不足或预取失败时，保留请求代次，回到 eager 精确补取或按可恢复策略重算。

<a id="op-g2b"></a>

### SGLang 在热槽扫描后分流真实 miss

SGLang 的可选驻留钩子在历史设计中称为 `resolve + reach (G2b)`。对真实 miss，取 `h = host_cache_locs[rid,p]`，按对应源页查询当前可达性。当前 CUDA 核第一遍把 top-k 的 token 放入临时哈希表，第二遍扫描 `device_buffer_tokens` 才认出热区命中，第三遍才给真实 miss 选择 evict slot。`SkipIO` 跳过字节传输，`RecordMissPlan` 导出 miss 计划，两者仍可更新身份/LRU。[SGLang resolve、LRU 与 copy](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh) · [SGLang 算子包装](../sglang/python/sglang/kernels/ops/kvcache/hisparse.py)

**输入和输出。** 框架从 coordinator 提供 req pool id、请求内位置 `p`、top-k、序列长度、热槽身份与位置表、host 映射和对应版本的 reach 快照。若采用原提案的稠密 `reach_table[h]`，需证明 `h` 属于这张表的有效区间；池化路径可让框架先把 `int64 h` 规范化为逻辑页索引。普通 ready miss 产出与原生类型相容的 `miss_src:int64`、`miss_dst:int32` 及每请求计数。待取表记录 `(rid, p, h, 原选择位置, planEpoch)` 等待图外补齐。DataSystem 只解释对象和绑定。

**生效顺序。** 保留短序列、最新 token 专用槽及已启用的 pass-through 快路径。对普通请求先扫描热身份，得出尚未命中的选择，再按 `h` 分类并分别计算 ready 与 pending 的计数，只有 ready 子集参与当前波 evict slot 配对。待取项保留在本层工作表，其槽及 attention 下标须在补齐后确定。对于共享 index 的 anchor/skip 层，只在源/目的映射与预留一致时回放同一计划；各层仍需自己的绑定与完成事件。首版由框架在图外做这些步骤即可。未提供可达性表走原生融合路径。

**差分与故障。** 让最新 token 和另一个已在热槽的 `p` 对应的源对象都位于远端，另加一个真正的冷 miss。前两项沿用设备槽，仅冷 miss 触发 DataSystem 预取。共享计划任一必要层 gather 失败，框架隔离受影响的映射、等待旧写完成，再重建该层或组。单个 `miss_count=0` 只说明本波无复制，框架还须检查本层待取表才可放行对应的 attention。

## CUDA Graph、取消和失败后的内存回收

- **预热与捕获**。初始化阶段分配容量固定的计划、页表、错误状态、hot scratch 和事件。每个在途 stream/graph replay 有自己的 slot 或顺序化使用，同一页表更新后通过依赖交给 kernel。注册、RPC、等待 URMA 完成及申请 staging 放在图外。被捕获地址在整个可回放期有效，每次回放重新确定内容的租约，回放完成前不回收映射。
- **图的边界**。若本次实际所需页在进入图前已准备好、行计划和双方布局有可信上界，并且 provider 声明支持捕获，可捕获本地 gather 路径。若本层 top-k 才揭晓远端页，按 `selector/plan → 图外恢复/绑定 → gather → attention` 分图，或退回 eager。可预测预取只降低等待时间，遗漏的有效页仍需补取。若异步校验可能在图内失败，就在 attention 前设置图外状态检查；单纯记录/等待 event 不检查 kernel 写出的错误状态。
- **发布与取消**。需要跨流协调时，发布前确认所有子传输成功，再让计算流等待相应数据就绪 fence。在保护期内禁止另一批或另一层覆盖目标槽。取消后 drain 才可释放源租约，目标槽还要等所有消费者结束才能重用。设备状态未知时隔离绑定并重建上下文，绑定和地址表继续保活直至确定排空。
- **反馈与可观测性**。请求诊断记录操作 id、设备、provider、对象版本、布局、请求字节/实际 URMA/H2D 字节、staging 高水位、各段耗时和错误阶段。按批聚合，不逐 token 输出地址。压缩/分组可以改变搬运顺序，不能改变注意力输入排列。

## 适配后续设备和传输路径

DataSystem 依据端点（host、远端池、GPU、NPU）、链路、可用 provider、方向、布局和内存预算选择路线，`Bind` 返回对应实现的有类型视图；搬运后端按视图分发。provider 报告读/写能力、支持的布局、最大项/字节、对齐、注册粒度、图捕获和完成/可见性机制。读、写及图模式分别探测，失败返回可诊断原因。优先使用已验证的较短路线，其余回落到合法路线。新增 provider 在注册处接入，无需在上游框架的每个请求分支判断硬件代号。

阶段一的 CUDA provider 只绑定本机端点，worker 管理跨主机数据传输。后续 provider 可按绑定后端、设备上下文和读写方向分批，保留各批到原输入的位置映射，汇合所有必需批次的终态。对 peer DMA 或远端可寻址内存，验证队列和完成令牌所有权、跨流可见性与撤销后的排空。[四阶段边界](hisparse-onload-on-datasystem-设计总览.md#phases) · [UrmaManager](../yuanrong-datasystem/src/datasystem/common/rdma/urma_manager.cpp) · [穿刺方案](gpu_ub_puncture_design.md)

BoostKit 的 dispatcher 按资源与地址快照分派执行。URMA READ/WRITE 各自生成 WQE 并处理 CQ，UB.MEM 从设备可见 VA 搬运。`RuntimeCore` 的写入预留和 access table pin 可用于对照并发生命周期。目录、权限与持久化归 DataSystem。HCCP/Jetty 字段和核配置封装在 provider 内。在 A5 单独验证多区域权限、每个 WQE 支持的段、读写方向以及队列错误后的排空。[KVAF 验证状态](../kvaf_boostkit/README.md) · [执行调度](../kvaf_boostkit/runtime/execution/execution_dispatcher.cc) · [URMA 读](../kvaf_boostkit/access_operator/algorithms/get/direct/urma_aiv/kernel/execute_batch_get_aiv.asc) · [URMA 写](../kvaf_boostkit/access_operator/algorithms/put/urma_aiv/kernel/execute_batch_put_aiv.asc) · [UB.MEM 搬运](../kvaf_boostkit/access_operator/algorithms/get/direct/ubmem_aiv/kernel/execute_batch_get_ubmem.asc)

<a id="op-changes"></a>

## 从源码入口做字节和并发差分

| 任务 | 拟改位置 | 开发者在该处交付的实现 |
|---|---|---|
| 字节参考 | 拟增客户端 `hisparse_ops/reference/` | 实现可比较整块内存的参考结果、合成绑定及可控完成/取消。按[双端布局](#op-layout)生成不同页粒度和步长，覆盖 MHA K/V、多层页、短尾、64 位下标与非法计划。现有 CPU 示例覆盖的子集见[复跑说明](hisparse-onload-on-datasystem-阶段一并行任务清单.md#cpu-example)。 |
| 本地读 | [DataSystem NVIDIA 设备目录](../yuanrong-datasystem/src/datasystem/common/device/nvidia/)的可选客户端构建目标 | 新增布局检查、映射读取、staging scatter 与能力查询。对照 CPU 字节参考、vLLM 连续行核、声明支持时的 SGLang C4，分别测映射和强制 staging 路径。[GatherRows 实现与样例](#op-gather) |
| 本地写 | 同一可选目标，DataSystem 客户端接写事务 | 新增范围 pack、DMA 提交和 Completion。用延迟、部分失败和取消后的迟到完成验证 Commit 时机、跨流依赖和区间寿命。[WriteBlocks 实现与样例](#op-write) |
| 计划与驻留差分 | 框架在 [vLLM backend](../vllm/vllm/v1/hisparse/backend.py) 和 [SGLang coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) 提供可选钩子，搬运后端提供设备压缩实现 | 将两框架静态计划的每个有效位置与参考结果对照。框架验证热槽命中优先、过期回滚无效以及失败后的身份恢复。[ByReach](#op-by-reach) · [ByMask](#op-by-mask) · [回滚](#op-rollback) · [vLLM 钩子](#op-v0) · [SGLang 钩子](#op-g2b) |
| 后续拓扑 | [DataSystem Ascend 设备目录](../yuanrong-datasystem/src/datasystem/common/device/ascend/)或外部插件 | GPU peer DMA 与 NPU 后端分别验证设备访问能力、跨流可见性和队列完成。 |

**性能差分。** 固定设备、batch、top-k、行宽、命中率、计划形状、执行模式与内存预算，以原生连续行路径作基线。分别记录 host 物化、映射读取、staging pack、PCIe、scatter、写回的有效字节与延迟。同机线性读取带宽差 5% 是独立方案的候选目标，须在相同配置实测。[vLLM 连续行基准](../vllm/benchmarks/kernels/benchmark_hisparse_gather.py#L29) · [独立方案证据与适用范围](hisparse-onload-on-datasystem-独立方案交叉审视.md)

有了字节参考，读后端和写后端可独立实现，计划压缩可先使用两框架的静态输入做差分。模块交付、依赖和集成环境见[算子任务](hisparse-onload-on-datasystem-阶段一并行任务清单.md#operator-tasks)及[三方验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。
