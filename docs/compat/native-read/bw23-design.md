# BW23　从 GPU 缺行到私有页提交的性能分析和设计

电站优先缩短本地路径和写回，光站并行拆解 SDK 的查表和提交。两边都跑单进程 SDK。现场只用 B089。所有候选可以在同一份二进制上组合、禁用和复测。操作见[共同步骤](bw23-field.md)、[电站](bw23-electric.md)、[光站](bw23-optical.md)、[系统采样](bw23-system.md)。

## BW22 支持的结论

[电站原表复算](bw23-bw22-curves.csv)来自 `electric-bw22.log` 的 final.csv 正反序两次。每列取两次对应统计量的均值，`wall_p50_us` 包含 128 步。表中每格为毫秒 / 千请求步每秒，吞吐分母含末次 drain。各一层，16K 上下文，K1024，656 B/行，复用 90% 的 top-k。A 挂 GPU，D 在 A 机运行，B 提供远端池。

|Batch|全 HBM|vLLM pinned|A 本机 DS|B 远端 DS|
|---:|---:|---:|---:|---:|
|1|0.143 / 3.70|0.180 / 3.22|0.714 / 0.83|1.090 / 0.70|
|4|0.149 / 14.49|0.197 / 12.23|0.828 / 3.69|1.411 / 2.09|
|16|0.164 / 55.15|0.267 / 40.30|1.116 / 9.58|1.896 / 5.04|
|64|0.189 / 203.27|0.621 / 83.23|1.826 / 16.65|3.651 / 7.24|
|256|0.191 / 819.30|1.983 / 116.30|4.609 / 18.97|14.744 / 6.72|

`bw20_runtime_backend.py` 调 vLLM 的 HiSparseRuntime、HiSparseMLAIndexGroup、真实 CUDA 驻留解析与换入，外部程序装配单层、生成历史、top-k 和新行。每步同步，校验在计时区外。未运行模型服务、Attention 和真实采样。这里不能推算 TTFT / TPOT。BW22 归档复算覆盖 252 例和 118 组对照，缺逐步原始数据，电站 ICE 适配后 A/B 的实际二进制和差异须重新核验。光站 `optical-bw22.log` 的 656 B 留出只见 A1/B1，不能给 ABBA 胜负。`optical-bw18.1.log` 仅作链路背景。

### 本地差距有多少来自复制

B256 同一批，pinned 主机 onload p50 113 µs，GPU 事件跨度 1566 µs，末端同步 1359 µs。本地 DS 分别 2398、2398、4.7 µs。原生异步提交把等待留在后面。DS 要导出缺行、解析跨 Extent 映射并管理源引用。直接相除会夸大搬移差距。事件之间也含 CPU 供给空档，不能当成 CUDA 内核独占时间。

有两项独立证据支持优先优化写回。

* B16、128K、fixed 经过首步后 HBM 全命中，pinned / 本地 DS / 远端 DS 稳态约 232 / 771 / 821 µs，写回 p50 约 67 / 509 / 541 µs。无新历史 READ 仍有差距。B256 常规三者写回 p50 分别 0.423 / 2.104 / 2.450 ms。
* B256 正序本地、远端 write p99 分别 479.708、1279.568 ms。最近秩在 128 点中取第 127 个，故 `2 × p99(write) / (Σwall + drain)` 至少 53.8%、52.9%。只能断言两次最慢写的下界。历史对齐使 1/65 开页、64/128 封页。原批追加只覆盖中间 124 步，深度 32 时一波 256 页会持续反压。不能把这两个最大值直接指定为某次 RPC。真实连续组批可摊开封页，需另测错峰。

### 远端增量和带宽

B64→256 远端比本地的 p50 差从 1.83 ms 增至 10.13 ms。两条曲线不平行。57 组远端/本地含排空时长比的中位数 2.009。将请求放在 B 也会改变新页提交、授权和回收。相减包含路线、提交和完成等待的变化。

|远端 16K|B64|B256|口径|
|---|---:|---:|---|
|plan / acquire|157 / 1596|399 / 8645|每步均值 µs|
|gather / 其中 map prepare|446 / 234|1727 / 942|每步均值 µs，嵌套|
|窗口等待及释放|433|1832|每步均值 µs|
|进程 CPU|6.76 ms|28.20 ms|多线程 CPU 总和 p50|
|WR / post|893632 / 13970|3578368 / 55912|128 步合计|
|有效字节 / Σwall|0.609|0.499|GB/s，含写回，不含 drain|

一次请求内耗时随页、父授权、行、窗口和 WR 增加。只有提交、网络、回收能持续重叠且剩余容量足够时，增批才可能不明显增加时延。即便有链路余量，串行规划、有限窗口和等待下一窗的空档仍会延长一步。字节除以整步时间很低，无法排除发送期间瞬时饱和。

最有价值的反证是 B256 正序 16K 和 mixed128 的 0% 本地端点。两次都是 2,347,409,408 B、3,578,368 WR、55,912 post、540 次 indexed，物理快表累计命中由 493,569 升到 2,487,145，acquire 由 1.072 s 升到 2.703 s，均摊增加 12.74 ms/步。命中次数允许同一父对象跨窗重复。584 B 的 B80×64 同样固定行数，短范围和全域约触及 160 和 4899 个父对象，电站 plan 368→713 µs、native 680→1977 µs，光站 236→524 和 514→1025 µs。仍要分别验证查表、UMMU、NUMA 和提交供给。

## 目标结构与生效条件

```mermaid
sequenceDiagram
    participant V as vLLM Worker
    participant T as SourceLayer / PageTransfer
    participant D as DS Client
    participant B as DS Worker
    participant G as GPU
    D->>B: claim_request / prepare_native_reads
    B-->>D: PageSlice / ReadGrant
    loop 128 steps
        V->>G: convert_logical_to_physical_topk
        G-->>V: MissRows(src,dst,count)
        V->>T: gather(pairs)
        alt local mapped history
            T->>G: hisparse_copy_registered(spans)
        else prebound remote
            par window i
                T->>D: acquire_indexed_rows(pairs,capacity)
                D->>B: URMA READ (remote segment, offset, length)
                B-->>D: DMA bytes, local completion
                D-->>T: lease(view,spans)
            and prior window
                T->>G: gather_rows(view,spans)
                G-->>T: Completion.wait / release
            end
        end
        V->>T: mirror(src,dst,1)
        T->>G: write_tail_batch / wait
        opt mask becomes full
            T->>D: submit_many / commit_decode_batch
            D->>B: NX intent, data + optional grant, receipt
            D-->>T: independent ObjectRef per op_id
            V->>T: poll_seals / install
        end
    end
    V->>T: drain_resident / drain seals / close
```

图中远端 READ 表示设备访问，B 的 CPU 无需逐行响应。准入、发布、失效、异常和回收存在控制操作。进程保持 A/B Worker 与 D。现场通过 `bw20_sources.remote_claim` 真实发布和接收，P 和 D 的调用在测试进程内，保留 DS 服务端。无独立 owner 或 issuer 服务。代码的开关通过 [bw23-env.sh](../pd-snapshot/bw23-env.sh) 在启动 D 前配置。`base` 也是本轮二进制，必须另留一次 BW22 原始版本对照。

|路径与入口|输入、处理和输出|失效与观测|
|---|---|---|
|`HostPlanExporter._decode`，`cpu_plan.pack_misses`|GPU 导出的源行、热槽、逐请求计数。合格 int32 二列快路直接生成 N×2 缺行对，复用线程内路由 scratch。空计划不申请 READ|不连续、带额外请求映射或缺符号走原逻辑。`native_miss_pairs`、plan wait、route|
|`ResidentSource.gather`|已绑定本地 SHM 地址表按页取基址，行偏移生成绝对 spans，注册窗口直接 H2D。同流的纯只读历史可推迟回收描述符|换流、可变行、混合来源和 close 排空。保留 CUDA 事件和绑定，禁止提前复用。`local_deferred_batches`、`shm_rows`|
|`SourceLayer._batch_boundaries`，`write_tail_batch`|同批的独占新页、追加行、封页行按目标组装，私有 slab 一页一个视图，pinned 足额且支持时由 GPU scatter 直写。完成后更新 mask 和 Page|共享、CoW、已写槽和不兼容布局走原检查。固页配额不足退回普通存储。分记创建、提交、等待、scatter、整页数与 pinned 行|
|`DeferredSeals.submit_many` → `_PrivateStore.commit_decode_batch`|满页冻结，按数量和窗口字节限流，借用只读页。独立 scope、op_id、grant_set、receipt。复用配置不复用锁或可变集合|只在原页仍对应其槽时安装，未提交完成不得发布前缀。部分成功按原标识幂等恢复。记录 backpressure、排队、服务、安装、drain、retire|
|`SetImmutableBatchConfirmedGroups`|同一固定 Worker，跨请求向量一次进入 C++，逐项保留授权与确认，GIL 在批内释放|内部仍逐键 `SetImmutableOnWorker`，不具备跨对象原子性，不能把一次 Python 调用计作一次网络 RPC。旧绑定回退。持久化写不走此路径|
|`RowIndex` → `BindingIndex::Resolve`|源行按 64 分页，表项指向 Extent 父对象、切片、有效行。会话两路缓存按哈希选桶，再比不可复用的父身份。首次或冲突回查键|指示标识不持有授权和页，撤销同步清槽。保留越界、版本、有效行和目标不重叠校验。观察 `physical_index_identity_hits`、回退、实际触及父数|
|`HiSparseStore.acquire_indexed_rows` → `AcquireIndexedPairs`|按窗口预留精确字节，窄快照防止 GIL 释放后输入被改。单层纯历史、单段路径在一次原生调用内计划、固定、读取，返回 lease 及 scatter spans|含尾页、未匹配尺寸或旧 SDK 等走兼容计划。只在未产生传输前允许拒绝。`read_index_fused_calls`、declines、精确字节|
|`row_batch._pipeline` → `SessionAccess`|同 Worker 的一批切成互不覆盖的窗口，常驻线程提交下一窗，调用线程按序发 GPU 搬移，完成才归还。预绑定物理读可并行持有授权|小批保留单窗。`PublishIo` 仅发布 I/O 期间放行已绑定 Client 物理读，更新授权前禁新读并等待读者，控制序列独占。异常隔离，排空在途。记录 `peak_active_reads`、`commit_bind_*_ns`|
|`PipelineWorkers::TryRun`|D 的多组常驻提交线程分片驱动原有多 Jetty / JFC。已有 WR 模板、批固定、完成分组和 CQ 软件回收策略可组合|1–8 组，每组 2–8 个提交核，总数不超过 32。忙或形状不合格会退共享执行器，核对 `URMA_NATIVE_READ_TEAM_POOL`。多组共用底层资源，不会凭空增加 SQ|

历史请求同批共享一次缺行计划。窗口之间仍由有界 Python 执行器调度，计划与 READ 在 C++ 释放 GIL。这里只实现每窗原生调用。全批 C++ future、持久 CUDA Graph 内设备通知、逐授权集合的批量协议尚未实现。盲目并发化全部不可变写会打破原有控制序列和错误恢复。新协议需要 Worker 端逐项状态、异常后对账和混版本协商，不能把不同请求合用一个授权来规避。

## 参考实现与取舍

* KVAF `execute_batch_get_aiv.asc` 的 `FillBatchGetReadWqes / PreparePostVectorStage / PreparePostMte3Stage / CommitPostScalarStage / WaitForCompletion` 交错构造、复制、发门铃和回收。借用按组在途、复用资源和按完成释放的思路。950DT 的 4096×656 B 核内 45.19/53.72 GB/s、主机调用 19.56/21.11 GB/s 对应不同终点和时钟。DS 通过 UMDK 的共享进程资源不能照搬设备私有 WQE。CQ_FOLD 是软件处理合并，未经保序、错误、回绕、超时和可见性证明不减少硬件回执。
* DS 原生固定内存池注册、Worker 的对象寿命和 Client 侧队列可复用。窗口对齐/映射缓存降低注册开销。B256 正序每步映射准备约 0.92 ms，其中注册约 0.010 ms，优先减计划和等待。UMMU 的映射步长仍须单独取证。
* hisparse-host `l1core/resolve_core.c` 的 S2 以 rank 分片、单写者、最早位置消除 CAS，历史 11.6→2.63 µs。`bench/results/ddr_multidie.csv` 对 744 行、4 die、16–32 线程中位约 82 GB/s，未含线程管理。可迁移的是请求或父对象分区、局部 scratch、同 NUMA 首触与固定工作线程。该 DDR 试验不含 DS 提交、GPU 事件或 PCIe，不能作为本地 DS 端到端上限。

## 开发机验证

|回放|B089|主线适配版|
|---|---|---|
|[批写](bw23-tail.csv)，B256，128 步，含 drain 平均 µs/步|2812→1423|2913→1636|
|同一批写，B64|897→456|765→602|
|[父索引](bw23-parent.csv)，8×128、32K，lookup p50 µs|6.83→4.14|5.39→3.42|
|[SHM](bw23-shm.csv)，4096 行分两窗，窄快照、融合关闭，串行→两读者，p50 µs|1447→1125|1462→1136|
|同样两读者，开启融合的 p50 / CPU µs|1107 / 1614|1121 / 1628|

批写使用真实 SourceLayer、SDK、CPU spans 和进程内 ConfirmedKVFixture。预热后 ABBA 各两次，B089 的两次封页步均值由 71.6/59.8 降至 3.28/4.86 ms，但末次排空由 4.27/3.21 升至 11.58/13.83 ms。B4 对照波动大。失响应、CoW、私有域、租约故障和配额另测。CPU 结果不含 Worker RPC。

SHM 用 `rows_memory.cpp.in` 的共享映射、实际 SDK 索引及 PageTransfer 路径，CPU 复制替代 UDMA。`roll` 四个独立进程按融合关/开/开/关，每个进程再按 0/2/2/0 个额外读者，128 步，取每组四次 run 中位。峰值重叠是调用时间区间。B089 未融合进程 CPU p50 从 1450 增至 1619 µs。`last` 的 512 行小窗反例为 873/876→888/894 µs。早期 `fused` 单组存在退化，故保留所有原始分组，融合开关独立评价。父身份查找变快但两版全程分别 685→661、640→671 µs。负结果禁止删去。

复现先在[光站 ARM 回放](bw23-optical.md)构建 binding，SHM 模块须匹配源码。`bw23_replay.py DS目录 binding目录 --batch 32 --miss 128 --chunk 2048 --steps 128 --trace-test`，设置 `DS_NATIVE_READ_PAIR_SNAPSHOT=1`，切换 `DS_NATIVE_READ_FUSED_ACQUIRE`。`onload_tests/measure_tail_batch.py --batches 4 64 256 --steps 128` 需真实 vLLM、匹配 SDK 和本版 spans 库。CPU 使用 4 核虚机中的两个核，测试与构建错开。跨编译与本地模拟不能判定 ARM 实机、网卡、UMMU 或 GPU 性能。

下一轮用 `bw23_attribution.py` 对原始配对 step 分别计算冷启动、新页、封页、紧随开页、普通追加和全程。四个主机阶段差之和必须等于 wall 差。GPU、线程 CPU、acquire、映射与提交属于重叠或嵌套钟，不能与主机阶段相加。含 drain 和再含 retire 分开报告。诊断分段见[现场说明](bw23-system.md)。

### 错峰写回的单独对照

`bw23_seals.py` 保持每请求 128 行和两次完整提交，改变私有页初始有效行数。开发机 B64 固定候选、CPU fixture 单轮，两版均核验 8192 行、128 个封页和最终引用释放。B089 对齐和错峰 write p99 约 2701 / 963 µs，含 drain 均值 442 / 674 µs。主线为 2275 / 1006 µs 和 427 / 736 µs。错峰时每步只有一页封满，跨请求提交组不再触发。单轮提示集中提交可能同时带来吞吐优势与尾部代价，不能预判生产最优。错峰起始附加的有效行同样留在末端，计时外准备，单列占用。现场需在真实 Worker 和 CUDA 上复验。

## 代码与验证边界

|仓库|新分支与提交|职责|
|---|---|---|
|yuanrong-datasystem B089|`codex/bw23-b089` · `e218488a11df5e2cb63a2d7bdcd9317695be4a4f`|现场唯一 DS。SDK、SessionAccess、父索引、提交线程组、pybind|
|yuanrong-datasystem 主线适配版|`codex/bw23-mainline` · `8c372d33ebd8bb65e5235b0834654103f3d1d266`|同改动，沿用项目已有主线适配基线 `92cc3bbf9`，不在现场部署|
|vLLM|`codex/bw23-vllm` · `4098aaf596ea75c4e3772731747a81d5ad5e6632`|Worker 的页更新、批量封页与可选原生缺行压缩|
|onload_tests|`codex/bw23-campaign` · 与本文同版|共享 PageTransfer、原生算子、SHM 工具、现场任务与验收|

本轮在两个 DS 版本各跑一遍 pd-snapshot 工具回归，各 445 项通过。随后增加中间工作集，重新跑两版各 35 项针对性检查和工作集向量/标量一致性检查。DS Python SDK B089 193 项、主线 192 项，开关两态通过。分别验证会话并发、发布互斥、规划与故障，ARM64 语法检查覆盖 ObjectClient、fast transport、pybind 和两个 perftest 探针适配。vLLM 的计划导出及 SourceLayer 46 项通过。另做异步写和尾页回归、CPU CTest、两版真实 SHM 轨迹录制复放及对齐/错峰写读回。SM89 CUDA 共享库编译并核验导出符号。本机无 GPU/UB，实机内核、驱动、真实 DS 集群、两端映射、BPF 挂载、ARM SPE 和 UMMU 效果留给两站。实际部署版本以现场可执行文件、实载库和源码差异摘要为准。
