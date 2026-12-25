# 持续 decode 的批量行读取与客户端开销

[最新双机 512 周期、紧凑提交与实测范围](pd-adaptive-results.md) · [B089 复测步骤](field.md)

本章描述 `HISPARSE_NATIVE_INDEX=0` 的原生行计划和安全回退。启用常驻页表后的查表、引用和回收路径见 [P/D 常驻页表与切片授权](pd-index.md)。

## 1　优化对象和成本边界

用户关心的一步从驻留判定得到真实缺行开始，至目标 HBM 可被 attention 消费为止。P/D 授权、导入、封页和请求清理另行计时。D 的一次批读可能覆盖多个请求和共享索引的多个层。常规发起者是执行本层的 forward 线程。物理传输可有多条未完成的链。请求数、SDK 并发数和在途 WR 数是三个独立变量。

历史的 **867.15 µs** 来自开发机 `plan_cpu.jsonl`。两次 p50 分别为 862.9、871.4 µs，输入为 **两请求各 64 行**，计划已预先构造，端点为零等待的 Python 内存替身，未使用分组绑定。不是单个请求的延迟。B089 现场的 4×64 以 Worker 代理读为主，不能把这两个数字直接相减。现场在 deep 下仍有 2.443 ms 的 D 进程 CPU p50，已值得优化。CPU 时间与 RPC 等待、其他线程执行可能重叠，不能直接除以墙钟给出关键路径占比。[现场复核与开发机对照](pd-results.md) 列出了原始口径。

| 阶段 | 执行位置及数据结构 | 这次改变 | 保留的开销 |
|---|---|---|---|
| 准入 | P 发布请求票据和 HSP4，D claim、adopt、prepare、ack | 计量一次展开与按次查紧凑目录 | 逻辑页引用、BIND、释放和异常恢复仍由 DS 管理 |
| 缺行 | 设备驻留核，D 导出主机快照 | 导出连续 int64，一次传递整批 | 仍有 D2H 和依赖等待。不是纯 CUDA Graph |
| 查表 | C++ Select、框架页表、SDK 作用域 | 行除模、冲突、去重和掩码在 C++，每层每个选中页回调一次 | Python 查当前页、切片授权。离散极限下页数等于缺行数 |
| 租约与读取 | SDK 窗口、DS Client 原生 session，必要时 A Worker | 每作用域每父对象保活一次，每批一个接收租约。C++ 排序、去重、合并并提交 | 还需处理单批容量、权限与 CQE，代理模式仍有一次本地 RPC |
| 复制与消费 | D 的 CUDA 注册缓存、共享复制算子 | 复用紧凑偏移表。批量换算跨注册边界的地址 | 目标按层提交、等待，保持生命周期和同一步可见性 |

## 2　真实代码路径

vLLM 的 `vllm/v1/hisparse/source.py`、`external_source.py`、`plan_export.py` 和 SGLang 的 `python/sglang/srt/managers/hisparse_datasystem.py`、`hisparse_page_source.py` 改在外部页源与导出器。调度器、模型、Top-K 算法和 attention ABI 均未改。Lab 的 `scripts/native_read.py` 回放这两套页源，未引入新的数据服务或独立线程。

```mermaid
sequenceDiagram
    participant F as vLLM / SGLang
    participant T as PageTransfer
    participant D as HiSparseStore
    participant C as DS Client
    participant A as A Worker
    participant B as B Worker pool
    F->>D: claim_request + adopt + prepare_native_reads
    D->>C: PREPARE(keys)
    C->>A: PREPARE / BIND
    A->>B: hold immutable parents
    D-->>F: claim.shards / adopted scope
    F->>D: ack
    loop step 1..128 × index group
        F->>F: prepare_misses / export_miss_plan
        opt actual misses
            F->>T: try_native_rows(rows,targets,lookup)
            T->>D: select_native_rows(rows,R,capacity)
            D->>C: SelectNativeRows
            C-->>T: selection.pages via SDK
            T->>F: lookup(layer,slot,page,mask,highest)
            F-->>T: transfer, ref
            T->>D: acquire_native_rows(selection,pages,layouts,bounds)
            D->>D: check scope, pin parent, check slice
            D->>C: PlanNativeRows + ReadNativeRows
            alt worker
                C->>A: NativeReadRpc(READ)
                A->>B: URMA READ
                A-->>C: SHM window
            else client with live bindings
                C->>B: PullNativeRanges / URMA READ
            end
            C-->>D: Window after completion
            D-->>T: ReadLease(view,spans,copied)
            T->>T: gather_registered or gather_rows + wait
            T->>D: release
            T->>T: PrivateTail.gather_batch if needed
        end
        F->>F: attention and mirror new rows
    end
```

图中 PREPARE 仅表示选择了预绑定且需要新授权。按需绑定、失效、工作进程重启、键预算不足、提交新对象及回收仍可能产生控制 RPC。B 侧在稳定直读中提供已固定的物理内存，不逐次执行应用层 Get。A Worker 代理在自身会话中复用绑定。两个入口均未跳过原生完成校验。内存区注册不意味着授权整个池给任意用户。

### 入口、查表与授权

1. vLLM 的 `SourceLayer.prepare_misses → HostPlanExporter.decode` 输出 `[src,dst]`。src 是池内全局行号。使用全局块表时补 slot=0，`block=src//R`，`row=src%R`。由 `SourceLayer._gather → _try_native_rows` 查 `pages[block]`，在回收、封页和 CoW 更新之后校验 `Page.valid & mask == mask`。超过 64 行的部分有效页走原检查。需要请求亲和路由的入口保留原语义。
2. SGLang 的 `DataSystemCoordinator._run_swap_in_kernel → export_miss_plan → DataSystemPageSource.gather` 传 `[request_slot,src,dst]`。src 是请求内逻辑行。先看 `requests[slot].length`，再按 `state.pages[layer,src//R]` 取引用。容量按目标槽数检查。两端只在驻留未命中时进入，热命中无 DS READ。可选 IndexerQueue 仍可能先产生列表。
3. 页表是框架可变状态。P/D 导入从票据取得的 HSP4 是不可变快照。确认交接后，覆盖写、尾页、提交替换、失效及退役的所有者仍是框架。未另建一个需要同步更新的 C++ 可变页表。SDK 逐页执行 `scope._check_ref`，按批缓存已解析的作用域和父键，分别按 `(scope,op_id)` 保活、按物理 key 合并。即使请求共享相同父对象，权限互不继承。C++ 原生 session 负责物理绑定、在途准入、并发控制和回收。

## 3　接口和字段如何连接

| 输入 | 调用与处理 | 输出及下游 |
|---|---|---|
| 连续、主机字节序、有符号 int64[N,3]，每页行数 R，目标行容量 | `SelectNativeRows → native_rows::Select`。在释放 GIL 之前复制 24N 字节，随后 C++ 逐行判负值、重复和冲突 | `Selection.pages[i]=(slot,page,mask,highest)`，items 保存页序号、页内行和 dst。相同目的的同一源只保留一次 |
| pages、层号、活动页表 | `lookup` 返回当前 transfer 与 PageSlice 或 ObjectRef。各层尾页集合一致时 `Selection.split` 单独列出尾页及其行对，提交前核对 mask | 按层排列的 `(owner.store,ref)`。尾页不进入远端计划。层间尾页位置不同或只有本地尾页时走原路径 |
| selection、上述页引用、源和目的布局、逐层字节上界 | `HiSparseStore.acquire_native_rows` 在私有和移交作用域进入 op，验证每一页。父对象按初见顺序编号 | `keys[k]`、`lengths[k]`、`slices[layer*P+i]=(k,base)`，整对象 base=0。P 为分出尾页后的选中页数 |
| lengths、slices、`(page_rows,page_bytes,[(offset,stride,length)])`、bounds | `PlanNativeRows → Build → Compact` 先生成字节段，再按父键号和源偏移排序。合并重叠和相邻区间，不连读空洞 | 绑定原键序的 plan，`ranges`、每键 sizes、窗口 size、逻辑复制量 copied、逐层 spans |
| plan.size、keys、mode 和会话 | `_reads.reserve → acquire_one → ReadNativeRows → ObjectClientImpl::ReadNativeIntervals`。再次核对键序与返回 sizes | 只读 `ReadLease.view`、`spans` 原生 int64 三元组及 `copied`。一个父对象可被多层或多行共用 |
| view、每层 spans、目标张量 | `CompactSource._native` 绑定本次目标和尺寸。复用 `gather_registered` 或 `gather_rows`，完成后释放 | HBM 热槽可消费。任一传输、授权或完成错误向上抛出，调用方不得消费半批 |

C4 示例取同一页第 0、2 行。base 为该页在父对象内的字节偏移。相对 base 的源区间为 `[0,576)、[1152,1728)、[36864,36872)、[36880,36888)`，共 1,168 B。紧凑窗口内两个 value 在 0、576，两个 scale 在 1152、1160。目标为每行 584 B 的线性槽时，槽 0 的 value、scale 分别在 0、576，槽 1 分别在 584、1160。页尾 64 B 填充和未选行均未读取。C4 的双段测试不能代表按 584 B 连续行组织的框架回放，两者的区间和 WR 数须分别报告。

## 4　性能边界和失败动作

- `HISPARSE_NATIVE_ROWS=0` 默认关闭，`1` 按能力协商，`required` 在初始化检查能力。默认 `HISPARSE_NATIVE_ROWS_MIN=8` 按整批缺行数判断，未按请求拆分。仅用于 staged 的原生 Client 或 Worker、standard、exact、scoped 且无二级缓存、无 Python 分片。严格校验、分块摘要或不兼容布局沿用原读法。现场再检查真实批计数，不能仅凭环境变量宣称启用。
- 最多 10,000 条输入、10,000 个展开段、每个父对象最多 256 个合并区间、单批最多 64 MiB。计划超限、层布局不同或窗口不足可在提交前回退。越界、冲突、权限错误和提交后失败禁止重试为普通 Get。未知 DMA 完成隔离租约和映射。接收窗口只在所有使用它的层完成后释放。单个请求尾页未封存时仅由本机读取。
- 同一接收窗口有至少 32 个段时，注册缓存按向量计算跨注册边界的分割与别名，每个注册块只加一次引用。保留原配额、目标冲突检查、失败隔离和小批路径。多层共用一次网络读取，设备提交仍逐层等待。不要把主机租约就绪时间当成 GPU 就绪时间。
- `DS_NATIVE_READ_PROFILE=1` 在 D 首次调用前设置。只累计成功调用，九项之和等于 `client_total_ns`，不包含 pybind 转换、退出 guard 和 Python 返回。原生构造借用输入键作临时去重并复用已计算的总量，返回结果仍自持有。未修改 DS 线协议。Python 快照和 profile 开关、C++ 计时、系统采样应分开复核开销。

| 观测层 | 取数 | 判断方法 |
|---|---|---|
| 框架及适配 | plan_export、read_row_select、lookup、acquire、gather、release、fence | lookup 高先查重复解码和分散页数，gather 高看映射命中、描述符和设备等待 |
| SDK | `read_row_{scope,plan,reserve,native,result}_ns` | scope 高看每页回调与授权，plan 高看段数和排序，reserve 高看并发、锁及窗口压力 |
| Client | `client_{build,admit,capacity,proxy_rpc,proxy_map,direct_lookup,direct_alloc,direct_execute,finish}_ns` | proxy_rpc 包含 A 服务时间。client_direct_execute 包含真实传输。不同层勿重复相加 |
| URMA | read_ns、post_ns、wait_ns、posts、wrs、completed、credit_stalls | 分开分析每字节、每链、每 WR 固定开销和队列等待。连续源与离散源分测 |

后续按同一步原始数据判断。若 SDK 的 scope 仍占主要时间，优先给 HSP4 不可变快照引入经授权的段目录和批量切片检查，按请求代次撤销。若代理 RPC 占主导，在获准信任域比较预绑定直读。若 wait 占主导，再调 WR 链深和端口。若 gather 主导，再验证多层复制异步提交、最终一次 fence 及超时后隔离。每一项都要同时测不同批大小和退化边界。当前无证据支持关闭全局 GC、盲目增加线程或取消权限检查。
