# HiSparse 行搬运算子设计

M3 在推理进程中为 vLLM 与 SGLang 执行按行换入和按范围写回。两种搬运、两种压缩、身份回滚及两个框架钩子的调用方、适用条件和逐项 IPO 见[七项操作目录](#op-catalog)，开发落点见[源码修改点](#op-changes)。

## 1. 设备后端的执行边界

M1 持有 top-k、身份表、LRU、槽位和消费流，给出源与目的布局及有效行。M2 选择路径，提供带版本、权限和合法区间的 Binding，并管理窗口预算。M3 在该区间内完成 pack、DMA、scatter，报告终态并释放在途引用。插件按需加载，框架可沿用原生融合核，DataSystem worker 可独立部署。

阶段一首先支持 eager、线性布局、CUDA 单步 decode 与相应写回。基线使用有界 staging 经本机 PCIe 搬运。M2 验证某段内存对当前设备和方向可映射后，M3 可直接访问该段，沿用同一套完成条件。

<a id="op-layout"></a>

## 2. 开发接口与字节布局

设备 ABI 可按后端实现。下表规定 M3 在执行前必须检查的字段及其有效期。调用参数以[跨模块签名](hisparse-onload-on-datasystem-详细设计.md#contracts)为准。`Resolve` 指 DataSystem 解析对象位置，与 M1 的 residency resolve 分属不同层。

| 类型 / 操作 | 输入与输出 | 所有者与约束 |
|---|---|---|
| `Binding` | 绑定 id、租约/写事务、对象版本与区域代次、provider、设备上下文、权限、各局部页的长度/有效行及就绪依赖 | M2 在本进程、本设备构建，按版本和权限绑定。页号是 batch 局部表下标。VA、MR、token 留在 provider 私有载荷中，搬运完成前保持映射 |
| `RowLayout` | 单端布局描述。`pageTokens`、`pageBytes`、页表或块步长，按行定义有序的 `(offset, tokenStride, bytes)` 段 | M1 依据实际 tensor、层、dtype 和 padding 提供。**源端和目的端各一份**（合称 `LayoutPair`），每段逻辑含义和长度一一匹配。支持的布局由 provider 声明 |
| `GatherPlan` | 有效项 `(srcPage, srcOffset, dstPhysicalRow)`，`count`、`capacity`，可附分块 permutation 或原始位置映射 | M1 产生，适配器把逻辑位置转成与该 `Binding` 相符的页下标。源位置使用足够宽的整数，SGLang 的 `int64` host loc 不能静默窄化 |
| `Completion` | 提交错误，或异步 ticket，可查询/等待终态及获取设备可等待的 fence | M3 保留绑定、表和临时缓冲，调用方保留 tensor 与 stream 上下文。完成区分数据可见、确定失败、在途未决。CUDA event 只代表该流的进度 |

**按字节寻址**　给定单端页 `p`，行内序号 `t`、段 `s` 的起点为 `pageBase[p] + segment[s].offset + t × segment[s].tokenStride`。热区同理，将 `dstPhysicalRow` 用目的 `pageTokens` 做商余分解，线性块用 `base + p × blockStrideBytes`，非连续块用绑定页表。每侧仅复制本行各逻辑段，保留两侧原有 padding。`WriteBlocks` 可在独占、布局相同、整个目标对象（含允许写入的填充）由本批覆盖时走整页 DMA。

| 布局 | 两端布局的构造方式 | 核验点 |
|---|---|---|
| 连续 MLA / fp8 | 从张量实际的 dtype、stride 和有效宽度推导段，可含 scale。每侧独立传块步长 | 一行只复制有效 payload。vLLM `cache_row_ptr` 用 `hot_block_stride` 跨过块尾间隙，attention 的索引换算由 M1 完成。[vLLM CUDA 源码](../vllm/csrc/hisparse_kernels.cu) |
| DeepSeek V4 C4 | 源、目的分别按 64 行寻址，value 段 `(0,576,576)`、scale 段 `(36864,8,8)`。每页 37,440 B，含 64 B 尾部填充 | 原生 `transfer_item` 两次调用 `get_pointer_paged`。第 0 行的 8 B scale 应写在偏移 36,864。若从偏移 576 开始写，会覆盖第 1 行 value。用第 0、63、64 行和 padding 哨兵验证。[C4 双端页寻址](../sglang/python/sglang/kernels/jit/include/sgl_kernel/deepseek_v4/kvcacheio.cuh#L31) |
| 多层页 | `page_first` 在 token 维与层维交错，层 `l` 的段偏移 `l × rowBytes`，行步长 `L × rowBytes`。`page_first_direct` 对应 `[page, layer, token, ...]`，需重新计算两者 | 每个布局按实际 buffer stride 构造，同页其他层保持原字节。[SGLang MLA host pool](../sglang/python/sglang/srt/mem_cache/pool_host/mla.py) |
| MHA 的 K、V | 各平面分别给布局、源表和目标视图 | K、V 均成功，再发布共用的槽身份；一边失败使整步不可读 |

构造时检查 `pageTokens > 0`、段数量与设备能力相符、段长匹配、目的逻辑段无重叠，并以溢出检查的 64 位算术验证最后有效行的 `offset + t × stride + bytes` 没有超出该对象或 tensor 可访问区间。执行时检查有效行数、计数、下标和版本。两个活动条目写同一目的槽需证明同源且先去重；冲突源返回计划错误。空计划返回成功的空完成对象。只有框架显式 mask 掉的项可以剔除。

## 3. 阶段 1 的读、写流程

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

### 七项操作的调用关系

decode 走驻留判断、计划分流与逐波换入，prefill staging 走掩码压缩与换入，产生新字节后走写回。各节列出输入、输出、失败边界和源码基线。旧版接口的取舍可查[决策记录](hisparse-onload-on-datasystem-现状盘点与决策记录.md#v3-plan)。

| 操作 | 谁调用 / 谁提供 | 触发、输出及下一站 | 阶段一取舍 |
|---|---|---|---|
| [GatherRows](#op-gather) | M1 层适配器 / M3 | 当前波有已绑定的 miss 行，输出热槽字节与完成事件，交 M1 汇总层就绪 | 必需的换入语义 |
| [WriteBlocks](#op-write) | M1 写回适配器 / M3 | 已生成的分片或私有尾行需要写回，输出指定 host 绑定内的字节与终态，交 M1 请求 M2 提交 | 必需的写回语义 |
| [compact_plan&lt;ByReach&gt;](#op-by-reach) | M1 / M3 可选设备工具 | 原生按请求分段的 decode miss 计划按可取性拆成当前候选与待取项，交 M1 物化、绑定、逐波换入 | 可在 M1 的 eager 适配器中等价拆分 |
| [compact_plan&lt;ByMask&gt;](#op-by-mask) | M1 / M3 可选设备工具 | prefill staging 已有稠密 mask，输出需从 host 读取的紧凑行对，交 M1 获取源后调用 GatherRows | 只在后端需要 flat 计划时使用 |
| [rollback_remote_identity](#op-rollback) | M1 驻留适配器 / M1 所有的状态修改，设备实现可由插件提供 | 兼容原生 resolve 已提前写身份表的分支，撤销指定身份，后续仍由 M1 重建可用状态 | 历史过渡方案，首选隔离计划、成功后发布 |
| [vLLM 驻留核扩展](#op-v0) | vLLM runtime / M1 vLLM 驻留核 | 从真实 decode miss 中提前产生待取页及原选择位置，交 vLLM 适配器 | vLLM 可选优化，首版可用原生计划加隔离 |
| [SGLang 驻留核扩展](#op-g2b) | SGLang coordinator / M1 SGLang 驻留核 | 在真实 miss 与 LRU 候选配对前分出待取项，交 SGLang 适配器 | SGLang 可选优化，首版仍须能导出 plan-only 结果 |

```mermaid
flowchart TB
    Write["M1：prefill 分片或已接受的 decode 行"] --> WBind["M2：BeginWrite 和 Bind"]
    WBind --> WOp["M3：WriteBlocks"]
    WOp --> Commit["M1 在绑定字节就绪后请求 M2 提交分片"]
    Commit -->|完整共享页| Publish["M2 按 M1 请求发布完整清单"]
    Commit -->|请求私有| Private["M1 记录私有快照与有效水位"]
    Decode["M1：真实 top-k 与本组驻留状态"] --> Native["原生 resolve，隔离本步状态"]
    Decode --> Hook["可选的框架驻留核扩展：vLLM 或 SGLang"]
    Native --> Split["适配器或 ByReach：分出当前可取与待取项"]
    Hook --> Pending["M1：保留本层计划和原选择位置"]
    Split --> Pending
    Mask["prefill staging 的 host miss mask"] --> Compact["ByMask：有效源行和目的槽"]
    Compact --> Acquire["M2：按波预取、AcquireRead、Bind"]
    Pending --> Acquire
    Acquire --> Read["M3：GatherRows，返回本波完成"]
    Read --> Gate["M1：全部必需行及平面成功后发布，计算流等待"]
    Native -.-> Repair["rollback_remote_identity：同代身份失效，M1 负责隔离与重建"]
```

下述逻辑签名用 `R` 表示计划行数，用 `K` 表示每行容量。vLLM 的一行可对应一个 query token，SGLang 单步路径的一行对应一个活动请求。`count` 的单位为搬运条目，`srcOffset` 为页内行号，布局的偏移/步长以字节计。M1 保存每个有效选择在原 top-k 中的位置。多个位置可引用同一物理槽，搬运计划压缩或重新排序后仍由 M1 恢复原顺序。目录给出的可达性是某一版本的位置提示，M2 的有效绑定才授权本次设备访问。

<a id="op-gather"></a>

### 3.1 `GatherRows`

**调用及 IPO。** M1 在 decode 当层或 prefill staging 拿到本波 `ReadLease`、绑定和预留目的槽后调用 `GatherRows`。输入是一组带有效计数的（绑定内页号、页内行号、物理目的行）、双端布局和依赖。处理单位是一个逻辑行在一个平面中的全部字节段。输出是一批目的槽的更新和 `Completion`。M3 只写计划授权的字节。M1 在所有必需平面和波次到齐后发布 decode 的热槽与下标。prefill staging 还要汇合 resident D2D 分支，向本次 prefill 交付就绪视图。

1. M2 为本机已就绪页建只读视图。能逐范围验证 CUDA 可读映射时，binder 取该设备的 device alias。DataSystem 现有 host 注册回调使用 `Portable`，且分片 pin 允许部分失败；一个 `pinCompleted` 标志不构成每个分片可被 SM 直接访问的证据。[注册回调](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_host_memory.cpp)、[分片注册](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)、[CUDA 内存管理](https://docs.nvidia.com/cuda/cuda-driver-api/group__CUDA__MEM.html)
2. 可映射路径上传本波页表，在设备上读取 `count ∈ [0,capacity]`。每段按源地址、目的地址及段长选择 16 B、4 B 或逐字节复制。vLLM 连续行入口要求 16 B 对齐的行宽、连续热行及二维连续计划，其分段实现使用 512 线程、二维 grid，每个 warp 搬一行。flat 计划可用有界 grid 按 warp 步长遍历，独立测量并发度。[行拷贝原语](../vllm/csrc/hisparse_kernels.cu#L89) · [原生入口与 launch](../vllm/csrc/hisparse_kernels.cu#L1430)
3. 通用 staging 路径按可用预算分批。CPU 可从就绪对象按计划打包行，也可复制整页；经 pinned host buffer 和 PCIe H2D 到临时 device buffer，再由设备 scatter 按目的布局写槽。若计划只在 GPU 上且 CPU 要用它，图边界异步 D2H 计划并等待该依赖。每批引用保留至对应 DMA/kernel 完成，固定大小环形缓冲满时背压并保序重用。
4. 有效条目的源越界、目的越界、`count > capacity`、过期映射或异步复制错误均使本次结果无效。越界检查须先于任何指针解引用。原生 vLLM 对某些非法 host 行清零是其自带内存池的防御行为；DataSystem 的已提交对象与版本是精确读，零填、截断、跳过都不能算作成功。

**验收样例。** 源页 B 的两行为 `20 21 | 22 23`（十六进制）。计划 `(B,1,7)` 完成后槽 7 为 `22 23`，相邻槽和块尾 padding 保持哨兵。再覆盖错位段首、非 4 B 段长、C4 跨页和 MHA 双平面只完成一侧。任一必需项失败都不能发布热槽。[两端布局与 C4 预期偏移](#op-layout) · [跨模块单窗口样例](hisparse-onload-on-datasystem-详细设计.md#test-vector)

<a id="op-write"></a>

### 3.2 `WriteBlocks`

**调用及 IPO。** M1 按生产进度，在 prefill 的页/分片完成时或 decode 行被接受后调用 `WriteBlocks`。每个范围指定设备源起始行、目标绑定内页及起始行、有效行数、平面/段，覆盖写租约允许的区间。M3 在两端各自的布局下复制，返回所写范围与终态。一页 KV 和一页 indexer 可分开完成。M2 持有未发布对象，M1 只有在当前分片成功后才可调用 `Commit`。失败由 M1 停止发布并请求 `Abort`，M2 在 M3 排空后才可回收该写区间。

1. M1 在 producer 流记录源就绪依赖，M2 在 `BeginWrite` 中分配事务、预期范围及版本。M3 在拷贝流等待 producer 后才能读 HBM。
2. 双端连续、布局一致且范围独立时，在 host 构造源、目的和长度数组。vLLM 在 CUDA 12.8+ 编译分支动态查询驱动批量 API，以 stream 有序的源访问提交。legacy 默认流或缺少该符号时，逐项提交异步 D2H。M3 逐批检查提交与异步终态，并持有描述符及两端缓冲至完成。[批量分派与回退](../vllm/csrc/cache_kernels.cu#L141) · [描述符生命周期](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L599)
3. 稀疏行或跨层页可先在 device scratch 按段打包，经有界 D2H staging，由 host scatter 写到绑定目标。设备写映射须单独校验写权限与 fence。D2H 事件结束后可解除设备源的在途使用，待目标字节完整可读，M3 才返回成功、覆盖范围和有效长度。M1 据此提交分片并查收 owner 或所需耐久级别的确认。超时未决时保留隔离区间，以原幂等标识查证终态。

**验收样例。** M2 私有页初值为 `ee ee | ee ee`，写入第一行 `32 33` 后，目标为 `32 33 | ee ee`，私有水位可推进一行。其他请求仍无法通过共享前缀查到它。对整块输入强制走批量与逐项路径，比对目标字节。再注入第二批提交失败，排空可能在途的写，保持未决分片隔离。提交错误下标只标识失败位置，签发完整分片收据还须核验所有范围的终态。

<a id="op-by-reach"></a>

### 3.3 `compact_plan<ByReach>` · 拆分已选中的真实 miss

**契约。** 早期方案中的 `split_plan_by_reach` 接收 `reach`、`swap_host_rows[R,K]`、`swap_device_rows[R,K]`、`counts[R]`。当前设计另由 M1 关联请求/计划代次、源页映射以及原生 resolve 给出的目的槽或选择位置映射。输出为两份带有效计数的计划 D、P。D 项保留源行和目的槽，是本波可以尝试绑定的候选。P 项保留源引用、页内行、原选择映射及已预留的目的槽，供 M1 向 M2 请求补齐。若框架还未给 P 分配目的槽，由 M1 在该代计划重放时分配。M3 的压缩工具不持租，无权更新目录、身份或 LRU。

1. 只枚举每行 `0 ≤ j < counts[r] ≤ K` 的有效前缀，忽略槽尾旧值。vLLM 的源行 `g` 通过 source 块大小 B 得到 `g // B` 和页内行。SGLang 的 `int64 h` 通过框架映射定位对象和页内行，保留完整宽度。先检查映射、代次和范围。越界、计数溢出或容量不足使本批分流失败。
2. M1 在同一计划代次提供稳定的 reach 快照。阶段一将本地物化就绪的候选送入 D，其余候选送入 P。P 中标明远端、待恢复、未知/缺失，分别触发物化、L5 恢复或重查/重算。M2 在 `AcquireRead` 发现 D 的版本或位置已变时，M1 保留原行并重新定位。
3. D、P 按原输入位置构成不相交的分区，两者的并集覆盖所有有效条目。框架可按 ObjectRef 合并预取或相同的字节拷贝，保留全部消费者。M1 为 D 绑定并调用 GatherRows，待 P 逐波就绪后继续该层。

<a id="op-compact"></a>

**两种压缩共用的设备实现。** 分段计数，用块间 exclusive scan 定出各段输出区间，再按原位置稳定 scatter。按一个 warp 处理一行时，1,024 线程上限、warp 宽 32 的 CTA 同轮最多处理 32 行，更多行需分片或循环。对 33 和 1,025 行、不等长计数、重复源行、跳号 mask 做顺序差分。固定地址连续回放时依次传入满、零和非满计数，检查槽尾旧值没有进入消费视图。[SGLang 原生 64 位 miss 源行](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh#L812)

**例。** 每页两行，分段源为 `[[3,0,x],[2,x,x]]`，目的为 `[[7,2,x],[5,x,x]]`，计数为 `[2,1]`。源页 A（0、1）在本机，B（2、3）待取。D 为 `[(0,2)]`，P 为 `[(3,7),(2,5)]`，只需为 B 请求一次物化。任一 P 项未确认，本层仍处于等待。原生分段布局与调用入口见 [vLLM runtime](../vllm/vllm/v1/hisparse/runtime.py)。

<a id="op-by-mask"></a>

### 3.4 `compact_plan<ByMask>` · 压紧 prefill staging 的 host 拷贝

**契约。** 早期方案中的 `compact_masked_plan(mask, src, dst)` 对应 `compact_plan<ByMask>(missMask[R,K], src[R,K], dst[R,K], capacity) → flatPairs, count`。M1 提供同形状的掩码、源行和目的行。vLLM prefill staging 原生路径已从有效行和 resident group 计算 host miss mask。掩码为零可能表示该行由 GPU 路径供给，也可能是 padding。两者的来源和最终依赖由 M1 保留。[PrefillStagingPlan 与 gather 调用](../vllm/vllm/v1/hisparse/runtime.py) · [原生 masked gather](../vllm/csrc/hisparse_kernels.cu)

按行优先枚举 `mask != 0` 的项，用[共用压缩实现](#op-compact)得到输出位置与 `count = Σ(mask != 0)`。仅校验真值位置的源和目的，空掩码产生零工作。维度不匹配、有效项错误或计数超限时整批失败，M1 丢弃部分输出。M1/M2 按引用决定是否恢复远端源。保留原生 masked 搬运的后端可直接消费同一输入。

**例。** `mask=[0,1,0,1]`、`src=[x,3,x,0]`、`dst=[x,7,x,2]` 产生 `[(3,7),(0,2)]`。若第一个零由 resident 行提供，M1 仍须等待对应的 device copy 才能消费完整的 prefill staging。

<a id="op-rollback"></a>

### 3.5 `rollback_remote_identity` · 处理提前发布的槽身份

**早期方案。** 早期给出的操作是 `rollback_remote_identity(identity, state_rows, pendingSlots)`：在原生 resolve 已分配槽后，按待取项的 `(stateRow, slot)` 将身份表填为 `-1`，使下次查找重新 miss。它写入框架的身份表，无法还原被驱逐的字节、LRU 顺序、attention 下标或共享层的映射。

**阶段一契约。** M1 优先使用本步私有的驻留/LRU 计划或冻结整组，等 gather 成功后再发布。失败时可以丢弃私有元数据。若任一目的槽可能已被写过，须同时失效对该槽原有字节的映射，等待在途访问排空，再从正确版本重建。若接入点必须原地解析，M1 在解析前记录请求及槽位代次、预期身份和受影响组。调用补偿时提供 `(stateRow, logicalSlot, expectedIdentity, reservationEpoch)`，逐项返回已失效、重复完成或代次不符。由适配器在同流或受保护的同步点验证代次与身份，再使对应条目失效。vLLM 用持久请求状态行和**逻辑热槽**索引身份表，SGLang 用 req pool 行和所选 evict slot；API 返回的物理目的行不能直接充当该下标。若原生输出不足以找回这两个坐标，必须隔离并重建受影响组。

**触发、恢复与例。** 槽 7 原属 X，resolve 拟把它交给远端行 B，但 B 的传输失败。M1 阻止使用旧、新任何身份，等先前写槽的工作排空，从权威页补齐/重建字节及元数据，再恢复调度。旧 epoch 的补偿在槽重新分给 C 后只能返回过期。M3 设备工具即便把对应身份填为 `-1`，M1 仍拥有恢复和 attention 放行责任。首版可以通过隔离、延后发布完全避免调用此工具。[vLLM 身份与 LRU 更新](../vllm/csrc/hisparse_kernels.cu) · [SGLang 淘汰槽与身份写入](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh)

<a id="op-v0"></a>

### 3.6 vLLM 驻留核扩展 · 在解析时分流

**扩展内容与源码落点。** 扩展 `hisparse_resolve_residency`，增加可空的 `uint8 reach_table[nSourceBlocks]`、`remote_src[R,K]` 和 `remote_counts[R]`。这种做法在 `translate_topk_entry` 返回 source 行 `g` 且 resident group 未命中时，按 `reach_table[g // B]` 直接过滤远端源。当前核随后还要在 hot identity 表中查命中。若将过滤放在翻译阶段，已在 hot 槽的有效行也可能被重新派去远端。[vLLM 驻留解析核](../vllm/csrc/hisparse_kernels.cu) · [runtime 的调用及输出张量](../vllm/vllm/v1/hisparse/runtime.py)

**输入和输出。** M1 给出原生的 top-k、request row/state row、source/resident/hot 块表、hot identity 与 LRU，外加按 source 块编址的同代 reach 快照。输出为原生热行、attention 索引、可执行的本地 miss 计划，以及待取源行和可追溯的原始选择位置。多项共享 `g` 时保留每个消费者。设备端 P 计数不能超过各行容量。空 reach 或关闭 provider 时走原生接口。

**生效顺序。** 先翻译有效位置，再解析 resident 和 hot 命中。对仍需从 host 换入的唯一源行检查 reach，在真实 miss 与可驱逐槽配对前将其分流。HBM 命中保留现有物理行和 attention stride。D 项在隔离的状态中分配热槽，P 项进入本步待取表。只要 P 尚未换入，输出下标就是待补的工作表，M1 保留所有有效位置和逻辑有效数，阻止 attention 消费。M1 经图外物化后在该代计划中补配槽或重放，再按原选择顺序发布。用 `-1` 或截短 `valid_counts` 让本层先算的做法会漏读有效行。

**差分与故障。** 当 source 页标为远端但 `g` 已在 hot 槽时，期望零次远端读取并直接复用该槽。再令同页另一有效行未驻留，只有后一行进入 P。要求空 reach 与原生路径索引、LRU 和搬运行等价。版本过期、输出不够容纳 P 或预取失败时，保留请求代次，回到 eager 精确补取或按可恢复策略重算。

<a id="op-g2b"></a>

### 3.7 SGLang 驻留核扩展 · 在配对前分流

**扩展内容与源码落点。** 扩展方案提出取 `h = host_cache_locs[rid,p]`，检查可空的 `reach_table[h]`，把待取 `h` 提前分出去。当前 CUDA 核第一遍把 top-k 的 token 放入临时哈希表，第二遍扫描 `device_buffer_tokens` 才认出热区命中，第三遍才给真实 miss 选择 evict slot。`SkipIO` 跳过字节传输，`RecordMissPlan` 导出 miss 计划，两者仍可更新身份/LRU。[SGLang resolve、LRU 与 copy](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh) · [SGLang 算子包装](../sglang/python/sglang/kernels/ops/kvcache/hisparse.py)

**输入和输出。** M1 从 coordinator 提供 req pool id、请求内位置 `p`、top-k、序列长度、热槽身份与位置表、host 映射和对应版本的 reach 快照。若采用按 host 行号直接索引的稠密 `reach_table[h]`，需证明 `h` 属于这张表的有效区间；池化路径可让 M1 先把 `int64 h` 规范化为逻辑页索引。普通 ready miss 产出与原生类型相容的 `miss_src:int64`、`miss_dst:int32` 及每请求计数。P 记录 `(rid, p, h, 原选择位置, planEpoch)` 等待图外补齐。M2 只解释对象和绑定。

**生效顺序。** 保留短序列、最新 token 专用槽及已启用的 pass-through 快路径。对普通请求先扫描热身份，得出尚未命中的选择，再按 `h` 分类并分别计算 ready 与 pending 的计数，只有 ready 子集参与当前波 evict slot 配对。P 项保留在本层工作表，其槽及 attention 下标须在补齐后确定。对于共享 index 的 anchor/skip 层，只在源/目的映射与预留一致时回放同一计划；各层仍需自己的绑定与完成事件。首版由 M1 在图外做这些步骤即可。空 reach 走原生融合路径。

**差分与故障。** 让最新 token 和另一个已在热槽的 `p` 对应的源对象都位于远端，另加一个真正的冷 miss。前两项沿用设备槽，仅冷 miss 触发 M2 预取。共享计划任一必要层 gather 失败，M1 隔离受影响的映射、等待旧写完成，再重建该层或组。单个 `miss_count=0` 只说明本波无复制，M1 还须检查 P 表才可放行对应的 attention。

## 4. 图捕获、并发与失败

- **预热与捕获**。初始化阶段分配容量固定的计划、页表、错误状态、hot scratch 和事件。每个在途 stream/graph replay 有自己的 slot 或顺序化使用，同一页表更新后通过依赖交给 kernel。注册、RPC、等待 URMA 完成及申请 staging 放在图外。被捕获地址在整个可回放期有效，每次回放重新确定内容的租约，回放完成前不回收映射。
- **图的边界**。若本次实际所需页在进入图前已准备好、行计划和双方布局有可信上界，并且 provider 声明支持捕获，可捕获本地 gather 路径。若本层 top-k 才揭晓远端页，按 `selector/plan → 图外恢复/绑定 → gather → attention` 分图，或退回 eager。可预测预取只降低等待时间，遗漏的有效页仍需补取。若异步校验可能在图内失败，正确的第一版在 attention 前设图外状态检查边界；单纯记录/等待 event 不检查 kernel 写出的错误状态。
- **发布与取消**。需要跨流协调时，发布前确认所有子传输成功，再让计算流等待相应数据就绪 fence。在保护期内禁止另一批或另一层覆盖目标槽。取消后 drain 才可释放源租约，目标槽还要等所有消费者结束才能重用。设备状态未知时隔离绑定并重建上下文，绝不提前 unpin 或把部分成功报告为整体成功。
- **反馈与可观测性**。请求诊断记录操作 id、设备、provider、对象版本、布局、请求字节/实际 URMA/H2D 字节、staging 高水位、各段耗时和错误阶段。按批聚合，不逐 token 输出地址。压缩/分组可以改变搬运顺序，不能改变注意力输入排列。

## 5. 拓扑扩展与 BoostKit 参考

M2 依据端点（host、远端池、GPU、NPU）、链路、可用 provider、方向、布局和内存预算选择路线，`Bind` 返回对应实现的有类型视图；M3 按视图分发。provider 报告读/写能力、支持的布局、最大项/字节、对齐、注册粒度、图捕获和完成/可见性机制。读、写及图模式分别探测，失败返回可诊断原因。优先使用已验证的较短路线，其余回落到合法路线。新增 provider 在注册处接入，无需在上游框架的每个请求分支判断硬件代号。

阶段一的 CUDA provider 只绑定本机端点，worker 管理跨主机数据传输。后续 provider 可按绑定后端、设备上下文和读写方向分批，保留各批到原输入的位置映射，汇合所有必需批次的终态。对 peer DMA 或远端可寻址内存，验证队列和完成令牌所有权、跨流可见性与撤销后的排空。[四阶段边界](hisparse-onload-on-datasystem-设计总览.md#phases) · [UrmaManager](../yuanrong-datasystem/src/datasystem/common/rdma/urma_manager.cpp) · [穿刺方案](gpu_ub_puncture_design.md)

BoostKit 的 dispatcher 按资源与地址快照分派执行。URMA READ/WRITE 各自生成 WQE 并处理 CQ，UB.MEM 从设备可见 VA 搬运。`RuntimeCore` 的写入预留和 access table pin 可用于对照并发生命周期。目录、权限与持久化归 DataSystem。HCCP/Jetty 字段和核配置封装在 provider 内。在 A5 单独验证多区域权限、每个 WQE 支持的段、读写方向以及队列错误后的排空。[KVAF 验证状态](../kvaf_boostkit/README.md) · [执行调度](../kvaf_boostkit/runtime/execution/execution_dispatcher.cc) · [URMA 读](../kvaf_boostkit/access_operator/algorithms/get/direct/urma_aiv/kernel/execute_batch_get_aiv.asc) · [URMA 写](../kvaf_boostkit/access_operator/algorithms/put/urma_aiv/kernel/execute_batch_put_aiv.asc) · [UB.MEM 搬运](../kvaf_boostkit/access_operator/algorithms/get/direct/ubmem_aiv/kernel/execute_batch_get_ubmem.asc)

<a id="op-changes"></a>

## 6. 源码修改点与差分验收

| 任务 | 拟改位置 | 开发者在该处交付的实现 |
|---|---|---|
| 字节参考 | 拟增客户端 `hisparse_ops/reference/` | 实现可比较整块内存的参考结果、合成绑定及可控完成/取消。按[双端布局](#op-layout)生成不同页粒度和步长，覆盖 MHA K/V、多层页、短尾、64 位下标与非法计划。现有 CPU 示例覆盖的子集见[复跑说明](hisparse-onload-on-datasystem-阶段一并行任务清单.md#cpu-example)。 |
| 本地读 | [DataSystem NVIDIA 设备目录](../yuanrong-datasystem/src/datasystem/common/device/nvidia/)的可选客户端构建目标 | 新增布局检查、映射读取、staging scatter 与能力查询。对照 CPU 字节参考、vLLM 连续行核、声明支持时的 SGLang C4，分别测映射和强制 staging 路径。[GatherRows 实现与样例](#op-gather) |
| 本地写 | 同一可选目标，M2 客户端接写事务 | 新增范围 pack、DMA 提交和 Completion。用延迟、部分失败和取消后的迟到完成验证 Commit 时机、跨流依赖和区间寿命。[WriteBlocks 实现与样例](#op-write) |
| 计划与驻留差分 | M1 在 [vLLM backend](../vllm/vllm/v1/hisparse/backend.py) 和 [SGLang coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) 提供可选钩子，M3 提供设备压缩实现 | 将两框架静态计划的每个有效位置与参考结果对照。M1 验证热槽命中优先、过期回滚无效以及失败后的身份恢复。[ByReach](#op-by-reach) · [ByMask](#op-by-mask) · [回滚](#op-rollback) · [vLLM 驻留核扩展](#op-v0) · [SGLang 驻留核扩展](#op-g2b) |
| 后续拓扑 | [DataSystem Ascend 设备目录](../yuanrong-datasystem/src/datasystem/common/device/ascend/)或外部插件 | GPU peer DMA 与 NPU 后端分别按第 5 节的要求验证能力协商及队列完成。 |

**性能差分。** 固定设备、batch、top-k、行宽、命中率、计划形状、执行模式与内存预算，以原生连续行路径作基线。分别记录 host 物化、映射读取、staging pack、PCIe、scatter、写回的有效字节与延迟。同机线性读取带宽差 5% 是独立方案的候选目标，须在相同配置实测。[vLLM 连续行基准](../vllm/benchmarks/kernels/benchmark_hisparse_gather.py#L29) · [交叉审视记录](hisparse-onload-on-datasystem-设计交叉审视记录.md)

字节参考结果就绪后，本地读与本地写可以并行开发，计划差分可以先用 M1 的静态计划开始。模块交付、依赖和集成环境见[算子任务](hisparse-onload-on-datasystem-阶段一并行任务清单.md#operator-tasks)及[三方验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。
