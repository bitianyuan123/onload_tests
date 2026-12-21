# HiSparse Lab　GPU 驻留分流、缺行通知与 CUDA Graph

本设计用于 `codex/hisparse-lab-pool-read` 独立实验分支。与 [V7.1 分流方案](lab-v71-review.md)、[计时约定](lab-fair-timing.md)和[原池分段](lab-pool-v71.md)共用同一条 HS-083 轨迹。参见[本机验证](lab-miss-queue-validation.json)和[现场任务](lab-miss-queue-field.md)。

## 1　消除哪一次同步

`GpuHits.split` 先在流上做分流，把计数和冷行写进映射主存，记录事件，提交命中 COPY，主线程随后执行 `ready.synchronize()` 并读取首个 32 位字。即使没有冷行，主线程也必须确认这件事才能决定下一次提交。旧路径不一定有一次独立的 4 B cudaMemcpy。该依赖的代价包括排队、唤醒、Python 调度与第二次提交，不能按 PCIe 带宽折算。

新路径将普通行的分流结果留在设备。仅冷批次发布请求。GPU 自己验证完成状态、翻译下标并决定是否执行 attention，主线程可以一次提交整张图。三个边界要分别理解。

|边界|行为|
|---|---|
|全命中，包括 HBM 已覆盖、普通缺行数为零|不读取或写入主机通知队列，不要求 CPU 确认，不发 READ。命中本机 DRAM 时仍要通过原生 COPY 读映射的主机 KV。设备上仍有分流、空队列路径、下标转换与 IF 的费用。|
|有真实冷行|每步至多一次 GPU → CPU 批通知。CPU 服务线程读本地持租对象或发起一批单边 READ。GPU 在同一步等待 ACK 后散射，才能运行 attention。异步性针对提交线程，冷数据依赖仍在。|
|回放验证|标准模式保留步前输入准备和同步、步末完成计时、计时外读取原计划并比对热区和输出。GPU 将每步 32 B 审计写入预分配设备数组，整段结束后只回读一次。不能据此宣称整步无同步。`GRAPH_BURST` 在热稳态把审计与输出留在 GPU，连续提交后统一检查。写回、调度和整模型不在该图中。|

适用范围为单 Worker、单请求、单层、固定 SM89、C4、Top‑512、单流、最多一个未消费冷批次。当前实现已接实验回放，尚待实卡确认。没有改上游框架默认路径、DataSystem SDK、owner 的协议或已验收基线。真实模型的动态 batch、多个流并发、CUDA Graph 分桶和失效后的重新准入需要单独实现。

## 2　数据流和控制流

```mermaid
flowchart LR
  I[TopK · tags · LRU] --> R[V4 resolve]
  R --> H{DRAM index}
  H -->|hit| C[Lab COPY]
  H -->|miss| P[device tickets]
  C --> Q[queue kernel]
  P --> Q
  Q -->|n > 0| M[request]
  M --> T[CPU issuer]
  T --> L[LocalSession]
  T --> U[DirectSession READ]
  U --> S[registered slab]
  L --> S
  S --> A[refill · ACK]
  A --> Q
  Q -->|ready| X[slot translation]
  X --> G{Graph IF}
  G -->|1| F[FlashInfer]
  G -->|0| E[discard]
```

```mermaid
sequenceDiagram
  participant W as Worker
  participant G as GPU stream
  participant I as CPU issuer
  participant B as B memory
  W->>G: GraphLaunch
  G->>G: resolve · partition · native COPY
  alt cold > 0
    G-->>I: release(request, seq)
    I->>I: acquire · miss_plan · binding
    I->>B: WR chain / READ
    B-->>I: payload to A · CQE
    I->>I: verify · cache fill · spans
    I-->>G: release(ack, seq)
    G->>G: acquire · validate · scatter
  end
  G->>G: translate · IF(success) · SM89
  G-->>W: end fence / deferred audit
```

B 端没有逐批控制 RPC。`LocalSession` 走本地租约和 CPU 打包。远端 arena 准入仍有源复制，pool 从已注册的原池读，使用既有分段、SGE、WR 链与 CQ 验证。A 的 slab 前部为冷读 scratch，末端为整页对齐的有界行缓存。GPU 从 scratch 直接散射到 HBM，CPU 将准入行复制到缓存尾部。该路径仍有一次本机回填，属于 staged。GPU 不直接读 B 内存。传输失败不能借用上一轮数据。

### 为什么采用一个槽

当前一次 attention 的下一次消费严格同流。先执行原生命中 COPY，再通知 CPU。这样新行覆盖 FIFO 槽位时，旧行已经读完。下一张图的请求表示上一次散射已经完成，归还 scratch 后才允许下一次 READ。若后续一直命中，scratch 直到结束排空才归还，占用有上界。提前到 partition 就发布请求会使 CPU 覆盖尚在使用的命中行。若要重叠这两段，需要独立 payload 和延后回填的完成协议。多流不能直接共享该槽或当前 FIFO。

### 模块和接口

|入口|输入|处理|输出和依赖|
|---|---|---|---|
|`_Replay.mirror`|4096 行 prefill、每四步追加一行|实际 Worker 写回保持不变。队列在 prefill 最后一块清空前保留 4095 行，后续保留新增行|写入设备最新槽 512，首行和追加行不查历史。第 65 页仍 commit、计入回收|
|`GpuHits`、`ColdService`|64 个已持租不可变页、绑定、预算|固定 page/ref/lease，校验完整性与 owner，读操作的所有权交给单独线程|本机只读表，读时复核所选页。没有逐 token QueryMeta。退役或混代即中止|
|`hisparse_lab_partition_queued`|`sources:int64`、`targets:int32`、`counts`、GPU 正反索引与 FIFO|检查范围与重复，命中写物理行槽，缺行按原顺序分配目的槽及缓存槽|原生 COPY 计划和 1025 个设备端 32 位字。首字为 `hit<<16 \| miss`，之后每行两个字|
|`hisparse_lab_queue`|设备计划、mail、scratch、hot、audit、超时|空批次直接成功。冷批次发布，等完成，检查全部描述符再写 value / scale|`audit[0]` 成功标志，HBM 热区。所有目标均相对去掉保留块后的热区|
|`Issuer`、`ColdService.read`|`int32[n,2]` tickets、先前预留的绑定|`miss_plan` 直接消费连续内存，按页和行构造精确区间。旧扩展可走 `worker_plan`，记录真实分支|`refs`、`ranges:uint32[:,4]`、`scatter:int64[2n,3]`。`transfer` 只读 `584n` 字节，传输完成并回填后输出 32 位 scatter 与确认|
|`ReplayPath._bind`、`_capture`|固定 query、Worker 实际 `_forward_decode` 生成的参数|捕获前检查几何形状、页表、有效长度，预热原生 launcher 和工作区。运行时把索引映射改成等价固定步长 kernel|连续页表为 0..8 或 1..9，物理 ID 为 `slot+0/64`。每步重检槽 0..512。IF 内调用同一 FlashInfer SM89 launcher，回放时没有逐步执行 Python Worker 函数或 `_swap_rows`|
|`MissQueue.observe`、`ReplayPath.verify`、`_check_gpu_submits`|完成后的审计、后台读量、计时|交叉验证请求号、命中、冷字节、批次、回填数、读量、图调用以及完整输出|序号不一致、虚假热命中、重复 H2D、输出错误均失败|

C4 每页 64 行，步长 37,440 B。逻辑行 `p` 属于 Worker 块 `1+p//64`，行号 `p%64`。value 偏移 `576r`，scale 偏移 `36,864+8r`，页尾保留 64 B。冷票据分别为 `(p<<16)|dst` 和 `fifo_slot`，后者为 −1 表示只补当前 HBM。CPU 生成 `(packed_offset, hot_offset, length)`，每行各一个 576 B 和 8 B 描述符，验证连续覆盖、目标集合和两平面。块 0 仅作保留块，热区目的地址已经偏移，不能再加一次页长。

## 3　内存顺序、完成与异常

|映射队列 int32 索引|写入方|语义|
|---|---|---|
|0，1|GPU|请求序号，冷行数|
|32，33，34|CPU|完成序号，非零错误，停机信号|
|64..1087|GPU|最多 512 个票据|
|1088..4159|CPU|最多 1024 个三元组|

队列 16,640 B，首地址和双向通知字相隔 128 B。GPU 写完票据后经过块屏障再 `st.release.sys`，CPU `__atomic_load_n(acquire)` 后读取。CPU 等待 READ 真正完成，写完数据和状态，再 release 发布 ACK。GPU `ld.acquire.sys` 观察到相同序号、块内同步后才读取 scatter 和 payload。使用自然对齐的 32 位 load/store，映射主存没有跨总线 RMW。参见 [NVIDIA CUDA Memory Model 5.8.3](https://docs.nvidia.com/cuda/cuda-programming-guide/05-appendices/cuda-cpp-memory-model.html) 和 [CUDA Graph 条件节点](https://docs.nvidia.com/cuda/archive/12.8.1/cuda-c-programming-guide/index.html#conditional-graph-nodes)。该规则不能替代 URMA provider 的 DMA 完成及可见性保证，实机必须交叉验证 CPU、GPU 和 NIC。

```mermaid
stateDiagram-v2
  [*] --> Ready
  Ready --> Ready: all hit
  Ready --> Posted: misses
  Posted --> Reading: acquire request
  Reading --> Acked: payload visible
  Acked --> Ready: scatter done
  Posted --> Failed: timeout
  Reading --> Failed: READ error
  Acked --> Failed: bad descriptor
  Failed --> Drained: stream + issuer + DMA
  Failed --> Quarantine: unconfirmed ownership
  Ready --> Drained: close
```

设备审计 8 字依次为 success、seq、sticky error、hits、misses、wait_ns 低/高字、保留。翻译 kernel 顺序追加审计，首行存计数，总空间为 32 × (回放次数 + 1) B。步末统计先根据已完成的后台读和已知选行数构造，结束后逐条核对设备实际序号、命中、缺失和成功标志，再补入 GPU 等待时长。出错时允许单独读取错误码。错误码 1–9 依次为非法计划、超时、CPU 失败、非法 scatter、序号耗尽、陈旧通知、设备不支持、非法 attention 槽、审计容量耗尽。序号从 1 开始，只在冷批次递增，最大 2³¹−1。失败后目录可能已更新，保留失败标志，禁止再次消费或当命中复用。IF 只接受 1。GPU 超时并不取消 DMA。只有 GPU 排空、线程退出且传输可证完成后才能关闭会话和释放绑定。无法证明则隔离对象、线程所有权及注册资源，禁止原地重试。

## 4　配对实验与成本模型

|campaign|原生算子与图边界|区分的因素|
|---|---|---|
|`native` / `native-graph`|框架 pinned。后者把 resolve、COPY、翻译和 attention 放进一张条件图|图本身、预分配、移除动态 Python 校验、固定 query D2D 的净影响|
|`local-gpu-keep` / `local-gpu-graph`|仍有原 4 B 决策，后者用图执行翻译与 attention|attention 提交开销|
|`local-queue` / `read-queue` / `pool-read-queue`|固定全图，分别用本地租约、远端 arena、原池|消除控制等待与合并提交的联合收益。`read-gpu-graph` 和 `pool-read-gpu-graph` 保留同步作对照|
|`--fence`|将前缀改为流上单独提交，显式等待后启动条件 attention 图|用相同边界比较搬入完成。不得将此结果替代整图性能|

全命中收益取决于消去的主机等待是否大于新增设备校验、IF 与图提交。设 `p` 为有冷行的**步比例**，`H` 为热步平均节省，`C` 为冷步平均新增代价。预期平均节省为 `(1−p)H−pC`，还需核算准备和线程 CPU。该式不能预测 p99。即使仅 3% 步有缺行，也可能由冷步决定 p99。空闲时服务线程仍检查请求字。默认 256 次 pause/yield 后请求休眠 10 µs，实际调度延迟可能远超此值。忙轮询须独占核，并同时报告服务 CPU 和总核时。

本机 128 步 CPU 参考在 262144 B 预算下可放 448 行，冷步为 1、2、3、5、7。首步之后 127 步仅 4 个冷批、177 行、103,368 B，旧 gpu-keep 与 queue 读量相同。减至 37,440 B 后每步都要读，适合作为反例。单层短轨迹、CPU 模拟和离线编译均不能给出 GPU 延迟收益。现场需验证有无额外同步、图的真实执行、可见性、冷读长尾和整轮资源成本。
