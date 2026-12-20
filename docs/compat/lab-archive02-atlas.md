# C4 页块与内存布局、控制流与数据流图册

## 1　四种驻留方式与一个定位对照

**读图约定**　A 是运行推理的节点，B 是远端存储节点。owner 是持有可读源段的服务进程。归档中的 a1、b1 等表示实验批次，不代表物理节点。本图册只描述经主存中转的 C4 回放，单位为字节。

```mermaid
flowchart LR
  H[HBM 全历史] --> F[Attention]
  P[框架 pinned] --> N[Lab CUDA copy]
  N --> T[HBM 热槽]
  L[A · DS] --> C[CPU pack]
  L --> O[A · owner]
  B[B · DS] --> R[B · owner]
  C --> S[A · pinned slab]
  O -->|loop| S
  R -->|READ / WRITE| S
  S --> G[C4 scatter]
  G --> T
  T --> F
```

| campaign 名称 | 历史页与数据路径 | 必须核实的差异 |
|---|---|---|
| `hbm` | 全量 HBM，直接索引 | 没有普通缺行回载。保留 attention、同步及输出检查 |
| `native` | 框架 pinned 池，原始 resolve 和 copy | 计时内不导出 CPU 缺行清单。`pinned` 是共用算子对照 |
| `local` | A 的 DataSystem 借读，CPU 精准打包 | 会话持有读租约，仍有 CPU 数据复制 |
| `read / write` | B 的 DataSystem，经授权的 B 源段到 A 注册窗口 | A 发起 READ，或 B 收到区间请求后发起 WRITE。要求 A 没有对应历史副本 |
| `loop-read / loop-write` | A 的 DataSystem 与 owner 同置，走传输接口 | 分离本地 pack 与传输栈成本。不能作为跨机带宽证据 |

**归档 02 对应最后一行的 READ 语义。** 源为 arena，A 的历史副本数为 64，固定重放第 2 步，新增行数为零。汇总中 `physical_urma_verified` 为空。新入口用 `--worker` 补测完整 Worker 适配流程，旧记录只支持已采集的调用层次。所有组另留完整 HBM 作为校验参照，无法用本回放推算可承载的最大请求数。

## 2　从压缩行到对象，从热槽到注意力索引

C4 每 4 个原始 token 对应 1 个压缩行。源页以 64 个压缩行为单位，等于 256 个原始 token。此处一个逻辑页对应一个物理布局块，已封存的一个版本对应一个 DataSystem 对象。设备热块与源页独立分配，热槽可以装入任意源页的行。

```mermaid
flowchart TB
  X[TopK · 512] --> R[resolve]
  R -->|hit| I[output slots]
  R -->|miss| P[p · 源行]
  R -->|miss| J[j · 热槽]
  P --> Q[page / row]
  Q --> V[Page.ref]
  V --> B[lease 或 binding]
  B --> U[源区间]
  J --> D[block / slot]
  D --> E[热区偏移]
  U --> S[scatter]
  E --> S
  S --> K[热区 KV]
  I --> F[Attention]
  K --> F
```

| 地址域 | 映射 | 可变性 |
|---|---|---|
| 历史逻辑页 | `g,r = divmod(p,64)`，`SourceLayer.pages[1+g]` | 4,096 行使用页 1 至 64。新增行落入第 65 页 |
| 源段 | 本地取 `table[ref] → (ReadLease,ptr)`，传输组取 `Binding(ticket,region,offset,size)` | 源基址只在所属授权期有效。票据不能充当指针 |
| Worker 行号 | 适配层将 `(p,j)` 注入 `external_plans` 时两端各加 64 | 块 0 保留给 Worker。进入去掉保留块的字节视图后勿重复加偏移 |
| 热区 | `b,s = divmod(j,64)`，`block_base = hot_base + b×37440` | 9 块容纳 512 个普通槽及最新槽 512。普通槽按标签和 LRU 复用 |
| attention | `output` 保留选择顺序，内容指向热槽 | 合并传输区间不能改变槽号和选择顺序。命中直接使用原槽 |

### 一个物理块内的两个平面

```mermaid
flowchart LR
  R[行 r] --> V["value · 576 B"]
  R --> S["scale · 8 B"]
  V --> A["0 … 36,863"]
  S --> B["36,864 … 37,375"]
  A --> O["块 · 37,440 B"]
  B --> O
  C["padding · 64 B"] --> O
```

| 平面 | 页内字节范围，右端开区间 | 精准读取源偏移 | scatter 目标偏移，相对 hot_base |
|---|---|---|---|
| value | `[0,36864)` | `576r` | `37440b + 576s` |
| scale | `[36864,37376)` | `36864 + 8r` | `37440b + 36864 + 8s` |
| padding | `[37376,37440)` | 不读 | 不写，校验时仍检查 |

**例**　源行 65 到热槽 3。源为第 2 页第 1 行，读取 `[576,1152)` 和 `[36872,36880)`。若本批只有这一行，则窗口内两个起点为 0 与 576，目标偏移为 1,728 与 36,888。紧凑窗口不保留页间空洞，因此不能用 `p×584` 推算来源或目标。

## 3　一次精准读取的装配过程

```mermaid
flowchart TB
  M["108 pairs"] --> G["28 ObjectRef"]
  G --> P[plan_c4]
  P --> U["184 ranges"]
  P --> D["216 scatter"]
  U --> A["slab · 63,072 B"]
  D --> B["descriptor · 5,184 B"]
  A --> H["H2D · 68,256 B"]
  B --> H
  H --> K["scatter → 108 slots"]
```

| 阶段 | 输入 | 处理与输出 |
|---|---|---|
| 页级分组 | `pairs = (p,j)` | 检查源行有效位，按不可变页版本归组。相同源行可分发到多个槽，同一目标不能接收冲突来源 |
| 规划 | `refs, (r,j), policy, capacity` | 对页内行排序。exact 只合并各平面相邻区间。生成 `uint32[N,4]`，每项 16 B |
| 数据面 | `[ref_index, page_offset, compact_offset, length]` | 从指定版本的页偏移读取，写入 `slot_base + compact_offset`。按本轮 v2 紧凑格式计算，2,944 B 区间表由提交端使用，未计入 H2D |
| GPU | `[compact_offset, hot_offset, length]` | 每行两个 `int64[3]` 描述符，指向紧凑窗口与原热槽。区间合并不减少逐行分发数量 |

归档定点的整页等价量为 `28 × 37440 = 1,048,320 B`，有用字节为 `108 × 584 = 63,072 B`。整页取数相对有用字节为 16.62 倍。exact 实际请求载荷为 1 倍。若把 GPU 描述符也计算在内，H2D 为 1.082 倍。三者统计边界不同。初次安装 arena 另复制 `64 × 37440 = 2,396,160 B`，应按请求生命周期单列。

**可选策略**　adaptive 在全批预算内优先合并同页较短的 scale 间隙，scale-span 覆盖每页选中 scale 的首尾。比较时并列记录多读字节、范围数、WR、post、CQE 和端到端 p99。分片先决策全批预算，再重定位每片的源索引和窗口偏移。

## 4　授权、传输与回收

```mermaid
sequenceDiagram
    participant A as A · Session
    participant O as Owner
    participant D as DataSystem
    participant Q as URMA
    A->>O: prepare(refs)
    O->>D: acquire
    D-->>O: ReadLease
    O->>O: borrow / arena
    O-->>A: bindings
    loop active version
        A->>A: lookup + validate
        alt READ
            A->>Q: post chain
            Q-->>A: CQEs
        else WRITE
            A->>O: tickets + ranges
            O->>Q: post chain
            Q-->>O: CQEs
            O-->>A: completion
        end
    end
    A->>A: drain GPU
    A->>O: retire
    O->>O: invalidate + release
```

- `prepare` 只安装还未绑定的私有版本。borrow 保持源租约，arena 先检查并复制到注册区再释放 DS 读租约。前者约束对象回收，后者增加源端主存占用。A 的逻辑保护、源段授权、在途窗口分别计数。
- 稳态 READ 通过本地版本表得到源段，不必每步向 owner 发送应用层请求。WRITE 每个传输批都要发送票据与区间。批缓存以**有序版本集合**或对应的票据序列为键，只复用装配好的基址、源描述或票据。新计划仍检查区间与目标边界。版本退役时驱逐含该版本的批记录。
- 本项目适配的 UDMA 路径按远端连续区间安排每个 WR。READ 对离散远端源拆 WR。WRITE 可将多个本地源 SGE 拼到单个连续远端目标。此约束取决于具体 provider，不能由通用 API 的 SGE 列表推断所有设备能力。
- 定点 READ 有 184 个 WR，链长 16 时至少 12 次 post，深度 64，poll 每批最多 16 个 CQE。批量轮询仍核对 184 条完成及其唯一标识。汇报的完成长度均为 0，字节数取自已确认的提交计划，同时核对最终热区。软件 post 计数不能转写成硬件 doorbell 计数。

## 5　Worker 中的多步 decode

```mermaid
sequenceDiagram
    participant W as Worker
    participant S as SourceLayer
    participant A as DirectGather
    participant G as CUDA
    participant T as SnapshotWriter
    W->>S: register + mirror
    S->>A: prepare
    loop decode
        opt C4 append
            W->>S: enqueue row DMA
            opt checkpoint
                S->>T: frozen page
                T->>T: put + acknowledge
            end
        end
        W->>G: resolve
        G-->>W: misses
        W->>S: _swap_rows
        S->>A: private_batch
        loop tiles
            A->>A: reserve + transfer
            A->>G: scatter + event
        end
        W->>G: _forward_decode
        G-->>W: output
        W->>A: drain
    end
    W->>T: finish
    W->>A: close
```

这是 `--worker`、DataSystem 直读组、私有尾页和 CUDA 的组合流程。回放驱动负责装配调度输入和注入选择计划。适配层执行提取的 Worker 注册、镜像、换入与 V4 解码调用，未启动完整推理服务。CPU 夹具使用参考选择和注意力，不能证明 CUDA 或 FlashInfer 的时延。

| 生命周期 | 操作 | 元数据与可见性 |
|---|---|---|
| 创建 | `register_kv_caches → _set_row_mirrors → _enqueue_row_dma` | 历史镜像封存后建立 64 个版本，再批量 prepare。私有回放没有公共前缀 manifest 查询 |
| 读取 | `resolve → export → _swap_rows → gather` | 每步 resolve 检查 GPU 驻留，export 取真实 miss。最新行单独处理，热区补齐后才可由同流 attention 消费 |
| 更新 | 每 4 步写入一行 C4，使用设备保留块 0 暂存 | 同步模式提交并更换版本。私有模式要求单写者、连续有效位，先在 A 可见。冻结快照后原页可继续追加 |
| 删除 | `finish → drain → retire → close` | 确认最后检查点、排空消费、撤销绑定、释放租约与私有对象。检查回收残留和未决操作 |

连续 128 步共追加 32 行。同步封存 32 次。私有策略 `--seal-every 1 / 4 / 0` 分别对应 32、8、1 次提交，0 表示结束时统一封存。后台最多一个在途快照，前一版本确认前需背压。只有已确认版本具备本实验定义的恢复边界，结束清理后不保留跨请求数据。这里的写入与向 A 回载数据的 URMA WRITE 是两个不同操作。

## 6　双槽流水与失败边界

```mermaid
stateDiagram-v2
    [*] --> Free
    Free --> Filling: reserve
    Filling --> Visible: pack or CQEs
    Visible --> InUse: GPU submit
    InUse --> Free: event done
    Filling --> Quarantine: DMA unknown
    InUse --> Quarantine: CUDA unknown
    Quarantine --> [*]
    Free --> [*]: close
```

每槽单独维护目的区间、源视图、设备暂存与事件。`sync` 逐批等待。`event` 交替使用两个槽。`tiled` 可按 8 页把 28 页拆为 4 片，使后片取数与前片 GPU 消费重叠。每片网络提交仍等待本片 CQE，WRITE 控制往返可能由 1 次增至 4 次。不存在提前猜测下一步 TopK 的跨步预取。

| GPU 路径 | 源区与提交 | 风险与验证 |
|---|---|---|
| 常规 | pinned 载荷和描述符独立，2 次 H2D | 归档 02 使用的路径。检查两段字节与 kernel、事件时钟 |
| `HISPARSE_LAB_FUSE_H2D=1` | 在可读载荷后按 8 B 对齐放入描述符，1 次 H2D | 新候选。仍传 68,256 B。先验证槽容量及偏移，再比较提交 p99 |
| mapped | GPU 直接访问已映射主存，0 次显式 H2D | 仍有总线访存，主存窗口必须保持到 GPU 完成 |

若 post 部分成功，必须处理已接受的 WR。若完成状态不明，隔离受影响的注册区、窗口与引用，禁止复用或将这一步送入 attention。性能复测同时核对 `output`、标签、LRU、热区字节与完整历史 attention 结果。异步收益以含写整步和最终排空共同判断。

**源码导航**　驱动和计时见 `onload_tests/lab_staged.py`，Worker 见 `lab_worker.py`，尾页见 `lab_tail.py`。规划、槽和 CUDA 提交见 `hisparse_onload/lab_ranges.py`，授权与数据面见同目录 `lab_local.py`、`lab_direct.py`、`lab_fabric.py`，原生规划与批处理见 `native/lab_c4_plan.cpp`、`native/lab_batch.c`。归档计数复核见 `onload_tests/lab_archive02.py`。
