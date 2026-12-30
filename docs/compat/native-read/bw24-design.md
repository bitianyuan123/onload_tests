# BW24　HiSparse 持续解码的物理索引、读租约和单边 READ

**建议先在光站验证 128K、B256、每请求 64 个真实缺行。** BW23 的读取提速有近一半被归还开销抵消。BW24 将归还计入主指标，单窗在调用线程完成，多窗试验 C++ 并行，按实际完成补投。既有部署的原生并行开关保持关闭。电站继续 BW23，返回后以它的真实缺行序列验证 Runtime。本文与[光站任务书](bw24-optical.md)、[自顶向下的分析步骤](bw24-topdown.md)配套。

## 1　要解决的成本

光站 BW23 归档中，单轨 584 B、8192 行、固定 large 的匹配裸读为 12.116 GB/s，SDK 调用为 5.305 GB/s。两者交付速率比为 43.8%。布局、行序或设备不同的峰值无法直接用作带宽分母。以下为另一个实验，656 B 线性布局、8192 行一窗、128 步、留出种子 3037。每个形状只有一次 ABBA，历史数据用于排序，不能代替 BW24 复测。

|形状|BW23 串行 → 并行组合|解释与本轮反证|
|---|---|---|
|128K / B256|读加释放 5.579 → 4.616 ms。读少 1.817 ms，释放多 0.854 ms|多窗可并行。分别测试调用线程归还、生产线程归还和波末批量等待，以归还完成为终点|
|128K / B64|plan 335 → 627 µs，native 660 → 617 µs，释放 45 → 275 µs|一个窗口仍跨线程。用相同并行配置对照单窗直调和单窗经 Future|
|16K / B16、64、128|读加释放分别增加 28.1%、17.2%、8.0%|小形状不应承担读线程唤醒及结果移交。驻留率改变时按实际缺行判断|
|16K / B256|读取 2.562 → 1.972 ms，进程 CPU 7.996 → 10.718 ms|时延和核消耗一起验收。不能直接推广为默认|
|deep64|首个异常出现在历史对象 Set 的普通 WRITE，2,392,064 B，CQ 状态 8，随后 TCP 超过 1 MiB 限额|先核对两端注册范围和对象偏移，再改变单次写入分片。尚无证据将原因归给 READ、MTU 或单个硬件端口|

## 2　部署、接口和调用路径

|仓库|BW24 分支与提交|职责|
|---|---|---|
|yuanrong-datasystem|`codex/bw24-b089` · `82139565d2ac4b06e315137ecc262c7bcb055512`|光站唯一部署版本。B089 与本站实装 B131 UMDK 配合|
|yuanrong-datasystem|`codex/bw24-mainline` · `298e828c309a2b982520f0ec8f18647a09bb4f01`|项目维护的主线移植版本，本地回归。沿用主线发送队列独占和信用管理|
|vllm|`codex/bw24-vllm` · `6fa7978eda2864b12695d85d6f7107bcad06dad7`|外部源关闭顺序和计数兼容。电站 BW23 封存前不切换|
|onload_tests|`codex/bw24-campaign`，使用本文所在提交|PageTransfer、SHM 回放、实机矩阵、归因与验收。任务书下载版固定 SHA|

A 为本机 DS Worker，B 为持有历史 KV 的远端 DS Worker。D 在 A 机的推理进程内持有 DS Client。光站只将 D 实例化为 SDK 驱动，无额外 owner 或 issuer 服务。预绑定仍经过 DS 原生协议。授权未失效的历史行命中物理索引后由 D 直读，Worker 代理保留，私有尾、CoW、跨请求撤销和异常恢复继续遵守原协议。索引表只是一份本地受授权视图。进程间不传递其指针。

```mermaid
sequenceDiagram
    participant V as HiSparseRuntime
    participant T as PageTransfer
    participant S as HiSparseStore
    participant C as C++ ReadLane
    participant U as DS Client / URMA
    V->>T: SourceLayer._try_native_rows(pairs, indexes)
    T->>T: _chunks(M, chunk, depth)
    alt 单窗或不具备原生异步条件
        T->>S: acquire_indexed_rows(...) 或原有 reader
        S-->>T: ReadLease
    else 多窗且满足原生条件
        loop 每个有窗口配额的分片
            T->>S: submit_indexed_rows(rows, indexes, source, target, bounds, capacity)
            S->>C: SubmitIndexedPairs(owned_pairs, revisions)
            S-->>T: ticket
            C->>C: SelectRows / Lookup / pin / Revision
            C->>U: ReadIndexedRows / ReadNativePlan
            U-->>C: completed WRs + spans
            T->>S: ticket.result()
            S-->>T: ReadLease(view, spans)
        end
    end
    T->>T: gather / Completion.wait()
    T->>S: lease.release()
    S->>C: retire / Indexed::Release / free
    T->>S: drain_indexed_rows()
    S-->>T: 归还完成，可重用窗口
```

图中仅画一层的消费关系。Runtime 在 `vllm/v1/hisparse/plan_export.py`、`external_source.py` 形成真实缺行。`hisparse_onload/row_batch.py::_pipeline` 先提交若干窗，按原顺序消费并在深度允许时补窗，CUDA 操作仍在调用线程。SDK `bw20_linear.py` 每波等齐、验值和归还，再开始下一波，用来隔离成本。它不执行模型、Attention、GPU 写回或下一步预测。设备还有未完成的读者时拒绝关闭，GPU 异常沿用原隔离路径。框架关闭先排空封页和读取，再释放 D。新代码没有改变调度器或注意力接口。

### 元数据与字节

```text
pair.src → page = src // 64, token = src % 64
page → chunk = page // 64, slot = page % 64
slot → present[slot] → second[slot] ? alternate : base
Entry(grant, bias, mask) → pageOffset = bias + slot * grant.pageBytes
mask & (1 << token) → grant + pageOffset + segmentOffset + token * stride
pair.dst → bounds, capacity → lease.spans → gather → 目标槽
```

`native_row_index.h` 中的 Table 原来一个 chunk 只有一个线性描述。第 0 块保留为空，每个请求再留两块私有尾页。即使每个物理 Extent 都恰好有 64 页，逻辑页 `1 + rank * (context/64 + 2)` 仍会使 64 个槽跨两个父对象。原实现展成 64 项，问题独立于 DRAM 分页或 UMMU。新实现用两个描述和两个位图，同一描述必须匹配 grant、归一偏移、有效行 mask。偏移基准采用无符号模运算，查找还须通过切片范围、有效行和授权状态检查。不能把基准当地址。第三种映射按需展开，删除空 chunk 释放目录项。变长、空洞、私有写与撤销仍能表达。没有更改 HSP4、页号、对象或持久化格式。

|接口或结构|输入|处理与输出|失败边界|
|---|---|---|---|
|`Table.Set / Erase / Find`|逻辑页、Grant、偏移、有效行|密集编号优先直接目录，上限从 4096 可选增至 65536 个指针。稀疏编号仍走哈希|目录按密度扩展。`storage_stats()` 是表结构估算，不含 KV、分配器或进程 RSS|
|`Lookup / Indexed::Snapshot`|选择的行、表、布局、授权|可选共享锁允许读者并发检索。写入先独占表锁再取 pin 锁。共享读侧不写 lastOrdinal。每个 grant 仍固定，同一个 scope 可按批固定一次|撤销后不得新 pin。已固定的物理引用在读及消费完成前不得复用|
|`HiSparseStore.submit_indexed_rows`|连续 int32[N,2] 的源行与目标槽，单层表字典列表，源/目标布局、各目标字节数和行容量|调用方校验并复制行对，预留窗口。C++ FIFO 处理行选择、索引查找、代际复查和原生 READ，返回一次性票据|可信 Client、单线性段、1≤N≤10000。未发 I/O 可返回 None 或拒绝过期任务。发出后异常传播，禁止重放已成功窗|
|`ticket.result / close`|一个尚未消费的 ticket|结果为受保护的缓冲和 spans，或关闭弃用。原生等待释放 GIL，Python 保留批级编排与输入快照|结果仅能领取一次。弃用不能计成功。新旧表替换时，尚未固定的操作不可误读新地址|
|`lease.release / drain_indexed_rows`|完成最后一次使用的 lease|默认在创建它的 C++ 线程归还，累计至读线程数或资源压力时收割；显式 drain 等待全部已交还任务，最后释放配额|没有 release 的活租约不能靠 drain 收回。`release_native_reads` 拒绝忙会话|

异步线程池按会话惰性创建，1–8 个常驻线程，每个最多排队 8 项。使用有界队列和条件变量，避免为每个请求新增 Python 线程。线程、会话、窗口字节和 SQ 信用是四个独立限制。若 `W=ceil(M/chunk)=1`，无需为该窗创建并行任务。多窗在 read depth、活跃读者和可用配额内推进。固定轨迹的重放不能据此推导所有模型的最优并发。

## 3　实际在途量

`native_read_plan.h` 在独立提交线程拥有固定 SQ 分片时，单游标推进链。到达容量或信用不足时完成一条，优先补回空位，最后排空。异常和部分提交仍走现有取消、完成与持有规则。B089 可按独立 JFC 分割信用锁，先查首选队列，逐个放锁检查其他分片，等待时定期复核。主线保持原独占 SQ 约束。本轮未根据最后一个 CQE 推断其他 WR 已完成，保序和失败范围不明确时继续逐项确认。参考 KVAF 的在途重叠和分组思想，CPU 端还受 SDK 授权、provider 构造和调度制约。

- `sq_ring_batches / sq_ring_posts / sq_ring_refills` 为累加统计，新增 protobuf 字段 106–108。两端与 Python 扩展都要重新生成并编译。不能只替换脚本。
- `peak_inflight` 是会话并发，`max_overlap` 为调用区间重叠。两者都不代表硬件队列占用。`URMA_NATIVE_READ_FLIGHT` 用 post 前后到软件观察 CQ 的区间，按活跃 SQ 积分估计平均、峰值与空闲时间上下界。硬件可能更早完成。批间、完全未用 SQ 及多个并发批的物理总占用需要独立观察。严禁逐批峰值求和。
- 对照 `ROUTES / QUEUE / FLIGHT`，按 batch、rail、jetty 去重，复核热身后所有 WR/post 与 SDK。开启诊断会产生开销。按批计数无法替代两个端点的物理计数。队列空且 CPU 规划高，优先查供给。队列持续忙且加入多轨无收益，再结合 CQ 处理、源工作集、端口计数和 UMMU 判别。

## 4　开关与回滚

表中缩写均省略 `DS_NATIVE_READ_`。每个方案用新进程。改变 Worker、设备、队列和内存注册时排空并重新启动相应角色。

|方案|开关与约束|
|---|---|
|compact、wide、scope、shared|`COMPACT_CHUNKS`、`WIDE_DIRECTORY`、`BATCH_SCOPE`、`SHARED_SNAPSHOT`。裸 SDK 的 wide 缺省跟随 compact，试验显式拆开|
|fused、parallel、native|依次叠加 BW23 父槽、行对快照、融合 acquire，跨窗执行器，`ASYNC_THREADS`。native 使用 C++ 取代符合条件的线程池调用。`ASYNC_CPUS` 为每线程一个不同 CPU，确保同 NUMA，和提交、轮询隔离|
|caller、legacy|`OWNER_RETIRE=0` 用调用线程归还，`BW24_SINGLE_DIRECT=0` 保留旧单窗经 Future 对照。生产路径还要满足 `HISPARSE_INDEX_READERS`、`HISPARSE_INDEX_STAGES` 与最少窗数|
|ring、credits|`SQ_RING=1` 依赖 `SQ_PIPELINE=1`。`CREDIT_SHARDS=1` 仅 B089，JFC_SHARDS>1。脚本不替用户强开硬件配置|
|异常写入|`DS_URMA_WRITE_CHECK_BOUNDS=1`、`DS_URMA_WRITE_AUDIT=1`、`DS_URMA_WRITE_CHUNK_KIB=0/2048/1024/512/256`。普通 WRITE 在首次提交前验证整段，非零上限每次最多 128 个分片，沿用设备更小的上限。审计只作诊断|

恢复同步模式时排空已提交的设备任务、租约和读会话，退出 D，恢复旧环境再启动。`bw24_profile base` 保留所选 `BW20_ARM`，默认 index。其含义与全关闭的 `bw20_sdk.ARMS["base"]` 不同。回退中途不得替换活动缓冲或越过 DS 授权。

## 5　开发机结果与边界

下列数据为 4 核虚拟机上的 CPU 微基准。不同核、不同时间运行的两个版本不能排序。详见[索引原始表](bw24-table.csv)、[SHM 回放](bw24-shm.csv)、[SQ 调度回放](bw24-ring.csv)。现场复现命令在任务书中。

|形状|原索引 → compact + wide + scope|B089 两窗 p50|主线两窗 p50|
|---|---|---|---|
|B256 / 128K|17,515,200 → 852,672 B，8184/8200 个稠密块 → 0|755.88 → 303.09 µs|674.58 → 291.51 µs|
|B256 / 16K|2,187,968 → 107,200 B，1016/1032 个稠密块 → 0|232.60 → 293.83 µs|221.62 → 190.49 µs|

每个格子取 4 次独立进程 p50 的中位数。每进程预热 8 步、计 128 步，每步 2 × 8192 行。只计 Snapshot 和 Release。128K 结构估算下降 95.13%，按目录上限估算的哈希访问从 1,049,592/2,097,152 降到 0。B089 释放均值的中位数从 20.38 降到 8.29 µs。16K 的负结果仍需 ARM 复测。

- 两版 × 两种归还策略的 SHM 校验合计 1,024 个异步任务、85,983,232 B。另测输入覆盖、窗口满、重复领取、弃用、关闭忙会话和排队时 CoW。`bw23_replay` 走实际 PageTransfer 及 C++ 表，MAP_SHARED 替代链路。B089 两次并行腿 p50 的均值，2048 行的 Python / 原生生产线程归还为 1266.0 / 1241.5 µs，4096 行为 1740.1 / 1643.8 µs。主线 2048 行为 1116.1 / 1443.6 µs。虚拟机存在抖动，不能据此启用默认并发。CSV 中 base、python、lane、caller 各按读者 0/2/2/0 排列，0 为同步对照，peak_call_overlap 来自回放前的独立波。
- 584 与 656 B、B16/64/256 的调度回放每版核对 5,505,024 行，两种策略各 64 步。B089 每种行宽 B64/B256 补投 2048/14336 次。SHM 回调模拟延后拷贝，验证调度与正确性，不测物理在途或网络吞吐。
- 本地覆盖两版行表、会话、URMA 调度、SDK 与 vLLM 兼容测试，真实 pybind 片段编译、ARMv9 相关源文件交叉语法检查、PT89/PT131 探针交叉构建。未完成整个 Worker 的本地构建或真实 UDMA、GPU、SPE、PMCG 验收。deep64 的根因、真实异步收益和链路上限保留为现场问题。

## 6　从主机耗时到访问足迹的本机验证

在 x86_64 虚拟机独立运行 [PMU 计数](bw24-pmu.csv)与[系统观测摘要](bw24-observed.json)。与上述无插桩的时延轮分开。编译 `bw24_table.sh` 时设置 `BW24_COUNT_HOT_PATH=1`，程序用 `perf_event_open` 创建当前线程用户态事件组，只在实测的 Snapshot + Release 区间启停，拒收空闲、未调度或复用计数。每次 2,097,152 行，计入区间内的计时指令。下列为每种方案四次进程的中位数，缓存事件是虚拟 PMU 通用事件，不能指定为某一级缓存。dTLB 只指 CPU 读。

|B089，B256，128K|cycles/行|指令/行|cache misses/行|dTLB load misses/行|IPC|
|---|---:|---:|---:|---:|---:|
|原表|107.59|148.14|2.967|0.658|1.38|
|两段压缩|55.41|155.13|1.727|0.065|2.80|
|再加宽目录|49.98|145.20|1.765|0.065|2.91|
|再按批固定 scope|46.41|144.81|1.507|0.063|3.12|

单独压缩后每行指令略增、周期与 dTLB miss 大幅下降，支持“缩小热索引访问足迹”这一解释。主线组合每行周期 122.45 → 58.26。16K B089 另一次的 PMU 轮每行周期 35.74 → 30.29，而原墙钟轮 p50 退化。两次测试时段和调度不同，不足以把退化归因于某条指令。用同一 ARM 核的配对试次复验。不能把这些 dTLB 值用于解释网卡 UMMU。

- 另用 `-O2 -g -fno-omit-frame-pointer` 编译 B089 `bw24_table.cpp`，全程分别按每 100003 个用户周期、5003 个 cache miss 采样。原表 `Indexed::Snapshot` 占 3141/5026 个 cycles 样本，组合占 1394/3016。原表本次构建的相对偏移 +0x381、+0x7f2 聚集在 `native_row_index.h` 549 行附近的 mask 校验和 470 行附近的 Live 判定。组合 +0xb11 靠近 308 行的偏移还原。cache miss 样本在两臂均指向 Pin 遍历 grant 的循环附近。IP 采样有偏移，不能据此删减权限和存活校验。优化后仍可研究 grant 与活跃计数的局部性。
- 在 B089 的 `MAP_SHARED` 热循环，B16、64 缺行/请求、两窗、两个 C++ 读者、生产线程归还。四个独立观察窗读取占墙钟 61.55%–74.00%，归还占 10.70%–28.00%。stat 轮 IPC 1.23，MPKI 21.12。cycles 轮读取 263 个样本中 117 个未解析，不能据此宣称某个锁是首因。syscalls 轮 80,207 次进入内核，其中 futex 57,122 次。BPF 轮单看 op=0 有 8,304 次返回 -11，另 16,417 次成功。两轮分母不同。perf sched 的调用线程可运行等待 p50 1.59 µs，p99 111.71 µs。ftrace 在另一轮缩窗并增大缓冲后记录 3,143 个事件，wake-to-run p99 4 µs。后者不包含可运行抢占，不能互换。保留调度扰动和资源归还两条假设。
- 本机实际跑通 CPU、cache、stat、syscalls、线程、perf sched、BPF 和 ftrace。此机没有 Arm SPE 和 UMMU PMCG。系统回放通过 `bw24_shm_profile.py` 与 `bw23_system.py capture` 配合，独立采样，读者固定核 1、2，调用进程允许核 1–3、工具核 0。没有完整 Arm slots 计数，暂不报告硬件 Top-down 四类百分比。
