# 一次 forward 如何并行读取多个请求

[最新双机 512 周期、紧凑提交与实测范围](pd-adaptive-results.md) · [B089 复测步骤](field.md)

## 1　先确定有几个提交线程

在本次检出的 vLLM MLA 和 SGLang DSA 适配器中，常规 decode 的一次层调用由当前 forward 线程处理整批 Top-K。一个执行进程可以只有一个 READ 调用者，同时维护很多请求、多个 URMA 端口和多条未收回的 WR 链。若当前层全命中，远端调用数为零。若都缺行并且同属一个可合并的读取范围，通常一次 SDK 调用就能处理整批。单批超限、作用域不兼容、私有尾页、缓存分流、不同远端实例和分层预取都会改变调用次数。

| 变量 | 在哪里产生 | 计数器或核对方法 | 影响 |
|---|---|---|---|
| 请求数 B、真实缺行数 M | 推理调度、驻留判定 | 框架批记录与 miss_count，排除 padding | 决定本步需要哪些数据 |
| 同时执行的 SDK 读数 | 调用方实际重叠的读任务 | 同一 D 会话的 peak_inflight、线程 ID、入口时间段 | 多个独立调用者才可能受益于放宽会话互斥 |
| 父对象数 K、区间数 R、字节数 S | PageSlice 授权、区间并集、布局与校验策略 | read_native_group_keys / ranges、intervals、bytes | 决定控制面和物理读量 |
| 进程内原生读压力 A | UrmaReadRanges 入口采样 | peak_active_reads | A Worker 可服务多个进程，Client 直读只看到本进程 |
| 每口链深度 D、实际未收回峰值 | 原生发送计划、Jetty 和完成队列 | auto_depth_1…4、peak_chains、credit_stalls | 单次调用也可让多条链在途 |

前版的会话并发、跨请求合批、跨层合批、封页线程和链式提交可分别生效。只将 DS_NATIVE_READ_CONCURRENCY 从 1 提到 4，不会让一个 forward 多出三个提交线程。调度器线程、TP 进程、CUDA copy stream、封页线程、CQ 轮询线程都不能直接计为当前会话的 READ 调用者。独立请求服务、显式读分片和同时发生的预取才可能形成多个入口。实际是否重叠需核对调用线程和时间段。

## 2　真实调用路径

### vLLM

`model_executor/layers/attention/sparse_mla_attention.py` 的索引生产层确定共享关系。`v1/attention/backends/mla/index_group.py` 的 `HiSparseMLAIndexGroup.convert_logical_to_physical_topk` 经 `HiSparseRuntime.resolve_residency` 进入 `_resolve_and_stage_group`。设备核输出 miss 计划，`_swap_rows` 将同一行区间的 MissRows 经 `SourceLayer.prepare_misses` 转为主机列表，并在 external_plans 内复用。普通 staged 读通常不要求 request affinity，列表可只有源行和目的行。缺少 request_slot 不代表只有一个请求。

`forward.prefetch_decode_group` 为真且已有 followers 时尝试 `SourceLayer.gather_layers`。先检查共享 guard、公共 PageTransfer、源布局、目标形状和设备。若未合并，runtime 仍按层调用 `_swap_rows`，先标记当前层就绪。独立 indexer 没有可复用的后继层。默认 host 路径和外部页源是 runtime 中的两个分支。仅使用 vLLM 原生 pinned 不经过下述 DataSystem 代码。

### SGLang

`HiSparseCoordinator.swap_in_selected_pages` 进入 `DataSystemCoordinator._run_swap_in_kernel`。先由父类生成整批源行、目标行和有效长度。mapped_reader 优先消费，启用 IndexerQueue 则由队列导出，其余走 `export_miss_plan`。共享组只能由原有 `_prefetch_groups` 产生，需核对 DSA 共享模式、PP、预取、KV 生产层和模型配置。当前 DataSystem 入口受 CUDA、HiSparseDSATokenToKVPool、index_kpool 与 draft 等约束。不要向所有 SGLang 模型外推。

`DataSystemPageSource.gather` 先轮询已完成的封页，按请求槽检查 state.length 和冲突目标，按 `(slot, page)` 分组。每个 layer 从 `state.pages[layer, page]` 取 transfer、ref。无缺行就返回，不会触发新 READ。失败仍经 coordinator 的身份失效或设备故障处理。

### 适配器、SDK 和两种传输

```mermaid
sequenceDiagram
    participant F as forward
    participant T as PageTransfer
    participant D as KVClient
    participant A as A Worker
    participant U as URMA
    F->>F: prepare_misses / export_miss_plan
    alt M = 0
        F->>F: reuse hot rows
    else M > 0
        F->>T: gather_scoped(reads)
        T->>D: acquire_scoped_sparse_reads(items)
        D->>D: _slice_reads / native_read_groups
        alt client
            D->>U: PullNativeRanges / UrmaReadRanges
        else worker
            D->>A: NativeReadRpc(READ)
            A->>U: ReadNativeWindow / UrmaReadRanges
        end
        U->>U: PostNativeReads(chain 0)
        U->>U: PostNativeReads(chain 1..D-1)
        U->>U: WaitNativeReads / refill
        alt client
            U-->>D: completed == wrs
        else worker
            U-->>A: completed == wrs
            A-->>D: GetRspPb.native_read + SHM
        end
        D-->>T: ReadLease.view / ranges
        T->>F: gather_rows / Completion.wait
    end
```

图中省略目的窗口预留、授权和失败清理。只展示一个 peer 的一批，D=1 或无剩余链时跳过额外 post。这里的 D 表示每口深度。

| 调用 | 输入 | 处理和输出 |
|---|---|---|
| SharedLayerBatch.allows | 已在主机的 M、共享层数 L、RowLayout | 决定共同读取或沿原路径分层，不推测尚未产生的 Top-K |
| gather_scoped → _read_chunks → _gather_scoped_chunk | transfer、request_id、ref、布局、pairs | 按共享锁和作用域合并，有私有尾页时保留独立路径。同一个 transfer 和 ID 可直接走 _gather_chunk |
| _gather_selected → acquire_staged → _fetch | 每页选中行和目标行 | compile_spans 按布局展开。精确模式合并重复区间。跨作用域用 acquire_scoped_sparse_reads，单域可走 acquire_sparse_reads |
| _slice_reads → _read_plan | 经过作用域和切片权限检查的页内区间 | 页内检查一次，转父对象半开区间，排序合并后复用，避免再做一次 Python Integral 校验。混合普通对象同样先验界 |
| _packed_batches → KVClient.native_read_groups | 唯一 key 和有序 (offset,length) 元组 | 传入原有计划。跳过旧 ABI 的逐段三元组、二次分组排序和每区间 _IntervalSlice。按对象保留一个只读 owner |
| NativeGroups → ReadNativeParams | key、声明长度、ranges | 绑定检查整数、边界、顺序和总量。释放 GIL 后装配已有 C++ ReadParam 并调用 ObjectClientImpl::ReadNativeIntervals。返回每键实际长度必须相符 |
| client / worker | 绑定表、Range、窗口 | 直读命中授权时进 PullNativeRanges，经 native_read::Execute 直接发起 READ。代理经 Get RPC 进入 A 的 HandleNativeRead / ReadNativeWindow。按 peer 分段，分别 Execute 并合并计数 |
| _compact_read → _ExtentLoan.page | 父对象 compact view、ranges、原请求顺序 | 校验长度与需要的 chunk 摘要。二分定位按页返回视图，共享原窗口，H2D 完成后释放最后一个引用 |

客户端接口仍为同步返回。完成前不得把下一步 attention 所需的缺行标为有效，也不得让目标 DRAM 提前复用。减少串行等待的关键是先发相互独立的链，回收一个位置就补一条，最后排空。该实现没有另建 Python 线程池，没有把同一层所有 CQE 等待移到将来。一个慢的队首完成仍可能阻塞补发。多个 B 实例的代理分段仍按序处理，直读同一计划要求同一 peer。

## 3　自适应选择

### 合批和计划导出

- 同层始终优先沿用已兼容的请求批。没有等待队列和额外的合批定时器。精确路径依据去重后的实际数据量预留窗口。一个物理键每批至多 256 段，整批至多 10,000 段、64 MiB。超限、重复键和预留失败仍按既有逻辑分批，已提交失败不拆分重试。
- `HISPARSE_BATCH_SHARED_LAYERS=0/1/auto` 分别表示关闭、兼容时合并、按预算合并。默认 0。要求 scoped staged 且没有额外 host_cache 和 staged_cache。auto 用 M × L × sum(segment.length) 估算有效字节，按 M × L × 段数估算区间。超过窗口、64 MiB、10,000 段或 `HISPARSE_LAYER_BATCH_BYTES` 预算则按层。默认 256 KiB 是试验起点。每层内部仍按请求合批。估算在去重和块校验前进行，不能代替 SDK 准入。
- vLLM 主机快照按本批最大 miss_count 限制筛选宽度。SGLang 预测快照为 B × (12 × 计划容量 + 4 + slot 字节数)。`HISPARSE_SGLANG_PLAN_BYTES` 默认 131072，0 关闭。预算内将 int64 源、请求槽、int32 目标和长度拼成一块，复用线程私有 pinned 缓冲，一次同步 D2H 后筛选有效行。超预算或不支持的布局保留原压缩路径。两者全热都可跳过主机行筛选，识别全热本身仍可能同步。没有新增 CUDA Graph 覆盖。
- `HISPARSE_NATIVE_READ_GROUPS=1` 在 ABI 支持时默认开启。0 强制旧稀疏接口。整对象、抽样回退和旧绑定仍可使用原接口。只在提交前协商能力。校验失败、超时和丢失完成不得静默回退。Python 仍需操作页表、创建租约、读取元组，未完全消除 GIL。

### 单次 READ 的分片和流水

`DS_NATIVE_READ_AUTO=1` 在真正执行 `UrmaReadRanges` 的进程启用。默认为 0。固定模式的每口深度默认 1，自动模式未配置时上限 4。显式 `DS_NATIVE_READ_PIPELINE=1` 会限制自动模式。每个进程首次读取环境，修改后需重启对应的隔离实例。

```text
P = 物理可用的逻辑 rail 数，最多 4
T = DS_NATIVE_READ_STRIPE_BYTES，默认 16384
S = 计划的实际字节
F = 1                             if S < T
    min(P, S // max(1,T//2))      if S >= T and T > 0
    P                             if T == 0
N = 分片合并后最长 rail 上的 piece 数
C = DS_NATIVE_READ_CHAIN，BW9 为 1..128，旧版 1..32
H = DS_NATIVE_READ_PIPELINE，1..64，自动模式未指定时为 4
A = 含当前调用的本进程自适应 READ 数
W = 首轮实际提交中单口最大 WR 数
Q = ceil(A × F / P)
D = max(1, min(H, ceil(N/C), floor(C × H / max(1,Q × W))))
```

常规计划使用上式，接近内部 piece 上限时保留原有分口策略。小批轮转起始口，尽量不在离行尾不足条带大小 1/8 时切断该行。只合并满足连续性和设备上限的传输，不扩大源区间。首轮提交已完成实际排序和 SGE 组装，复用结果估算 W，后续不重复预测。源已按段和地址排好时跳过复制排序。单口也能多链在途。小字节高离散批可能选单口深流水，大块连续数据可能选多口浅流水。

`ReadPressure` 用独立对齐的 relaxed 原子计数，作用域离开时归还。它只估计当前进程需求，无法感知其他进程对同端口的占用。实际准入、失败排空和隔离仍由各版本传输实现负责。B089 默认每 Jetty 最多 192 个原生 READ WR，显式扩容还受共享 JFC 配额限制，主线使用已有发送许可。设备未确定完成时保留窗口并阻止授权提前回收，跨请求控制操作仍受 SessionAccess 保护。

## 4　证据和取舍

一次调用的 depth 直方图反映选择，peak_chains 反映已发未收回的峰值，后者跨口取总数。Session::Record 对峰值取最大，对 auto_batches、auto_striped、auto_pipelined、各深度和 credit_stalls 累加。A 代理对 peer 各自汇总，随原 GetRspPb 返回，不增加 RPC。pipeline_cap 和 chain_limit 记录最近发起侧设置。统计不证明物理端口流量、DMA 同时执行或 GPU 计算重叠。

以 [开发验证和历史证据](pd-results.md) 为准。先跑 [现场指南](field.md) 的单线程变负载，再测跨层开关与真实框架。旧版 [同一会话多线程试验](pd-concurrency.md) 留作独立压力对照。若绝大部分调用只有一链，继续加深无效，应检查计划导出、受 GIL 约束的主机代码、窗口和 H2D。若多链后 wait_ns 和 p99 同时上升，先减少深度或调整每链 WR，再观察队列和调度。
