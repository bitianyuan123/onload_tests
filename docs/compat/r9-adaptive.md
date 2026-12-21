# R9 持续 decode 的读调度、原生计划与异步封页

[旧版现场证据](r9-a529585-evidence.md) · [补丁及部署边界](r9-field-fixes.md) · [开发机配对数据](r9-adaptive-results.md) · [现场执行手册](r9-pull-field.md)

## 1. 需求和依据

每步先由框架解析 HBM 驻留，只有实际缺行进入本文路径。目标是在本地 DRAM 和链路流量有上限时，降低 attention 等待时间和整批 token 间隔。全热批减少控制工作，混合批避免额外提交，扫描时保护会再次使用的行，整页写满时避免同一批 4 个请求、4 层共 16 次同步提交阻塞下一步。

| 版本与证据 | 已有能力或观测 | 本轮处理 |
|---|---|---|
| 现场 `a529585` 和私有 provider | 旧 staged 与 B WRITE。在五路三组 DS 回放中，各轮最慢 80 个批间隔共 720 个，全在封页步。保留集 P2 staged 比 P0 减少约 89% 的物化字节，但 native 调用数为 2.42 倍。P0 读后采样全部有 A 端副本 | 先固定读策略比较封页，再固定写策略测持租、聚合与规划。保留 A 副本、B 源读、实际链路三本账 |
| 现场 C4 | 跨请求 scoped 聚合把每步 28 次 native 合为 1 次。缓存全中仍有约 7 ms 主机提交。该轮没有确认 GPU packed kernel | 在真实 GPU 控制相同目的地址和同步点，比较框架 pinned、持租、UVA 及批量计划。CPU 模拟无法证实这 7 ms 的根因已消失 |
| Lab [V3 审计](https://github.com/bitianyuan123/onload_tests/blob/a2d881a/docs/compat/lab-v3-next.md) 与 [Worker 改造](https://github.com/bitianyuan123/onload_tests/commit/d39c99e) | 持租后直接 READ、物理槽直达、合并新旧缺行、借用尾页。组合臂含写 p99 明显下降，READ 单独的 p99 反而升高 | 保留输入数组、复用页绑定、消除重复 span 构造，独立测试读和写。Lab 的复制 arena、单层注意力和本次 DS 共享段不可换算 |
| R9 `a529585..75872e3` | 已增加批量换入、持租 A READ、B WRITE 加后台 READ、行池、第一版 C++、分平面槽和可选冷热并行。旧现场归档未测试这些组合 | 本轮继续下沉计划，新增受限准入、整批旁路和并行选择。硬件验证以新手册重做 |

## 2. 调用路径与数据所有权

```mermaid
flowchart LR
  H[HBM miss] --> A[AdmittedPrefix]
  A --> P[plan + partition]
  P --> C{RowPolicy}
  C -->|hot| G[CUDA gather]
  C -->|staged| S[packed / A READ]
  S --> D[resident / scratch]
  D --> G
  C -->|hybrid| B[B WRITE / A GPU READ]
  C -->|admit| F[background A READ]
  F --> R[future hits]
  G --> J[join]
  B --> J
  J --> T[attention]
  T --> W[private tail]
  W --> E[seal + receipt]
```

| 输入 | 调用与处理 | 输出和生效边界 |
|---|---|---|
| `MissingRows(page,role,pairs)`、目的 tensor | [AdmittedPrefix](../../hisparse_onload/session.py) 从准入时的页表取 ref、源与目标布局。同角色同页可合并。原生行引擎直接把连续整数数组或行对交给 [plan](../../hisparse_onload/row_io.py)，省去上游重复的 NumPy 展开和排序 | 先验证页、类型、行界、设备和全部目标的物理不重叠。非法输入在提交前拒绝，传输失败和撤权阻止后续消费 |
| `store, ref, cached_read_version, layout` | 128 项有界页绑定，以对象身份加版本复核。每批仍读本地版本，进入和退出均检查 guard 与连接。discard、close 清除绑定 | `(Page,src_row) → [(group,dst_row)]`，重复源只查一次。绑定不保存可脱离租约使用的指针。每个版本仍是不可变页对象 |
| 命中槽、准入候选、消费者 | [原生行引擎](../../hisparse_onload/native/row_engine.cpp) 处理去重、分段 LRU、重复访问历史、形态估算、牺牲页选择、预留、发布和冲突检查 | `hits,admit,misses,totals`。逻辑页表、页索引、淘汰队列只有一份。槽位预留时旧行不可见，完成后才发布，新版本不复用旧行授权 |
| 冷行、物理槽 | 按 value、scale 分段生成 `(ref,src_offset,dst_offset,n)`。仅当同一对象的两端都相邻才做无空洞合并。packed 经 SDK 紧凑视图再复制，A 主存 READ 直接落已注册槽 | 同一槽覆盖完整行。暂存走同一预注册区的保留槽，不创建第二个池。混合直通的冷行直接进 HBM，若准入需要另一次限速主存 READ |
| 导入窗口与区间 | [READ 计划](../../hisparse_onload/native/read_plan.cpp) 校验区域、局部偏移、目的互斥和 WR 上限，按地址排序，合并双端连续区间，再按连续远端源、最大 WR 字节、目的 SGE 数拆分 | `WriteRequest(rail,dst_offset,src_sges,nbytes)` 沿用对偶命名，READ 时 dst_offset 指远端连续源，src_sges 指 A 端目的。跨注册段插入虚拟间隙防止错误合并。GPU fanout 可重复读同源，主存 READ 必须先去重 |
| READ 队列与 CUDA event | Python 保留多口均衡、请求亲和、提交、CQE 核对、可见性和排空。热行另流时检查真实地址的硬件粒度，两个方向均须完成 | 可以消费或失败。发生短读、未知完成、超时与撤权时不能依靠重试使在途槽重新可用。先隔离，确认排空和撤权后再释放 |

`HISPARSE_READ_PLANNER=native` 在创建 READ session 时读取，独立于 `row_cache.engine`。用 `HISPARSE_WITH_ROW_ENGINE=ON` 同时编译两个模块。原生 READ 处理普通整数 tuple/list 输入，NumPy 等容器保留原计划兼容性。通过 `pull_{staged,gpu,fill}_native_plans` 与对应 batches、wr_plan_ns 检查实际命中。旧扩展不能用于验收本次新增函数。WR list 和 CQE 的数量不会因为把计划放到 C++ 而自动减少。

## 3. 动态调度

[RowPolicy](../../hisparse_onload/row_policy.py) 只在 `row_cache.adaptive` 给出字典时开启。默认保持原固定策略。固定的 no-pool、行池串行、强制尝试并行、动态调度必须独立测量。自适应按本批实际形态执行，系数为可校准的实验输入。没有训练在线预测器。

```json
{
  "adaptive": {
    "cold_fixed_ns": 12000, "run_ns": 320, "cold_bytes_per_us": 10000,
    "hot_fixed_ns": 4000, "hot_bytes_per_us": 12000,
    "overlap_ns": 3500, "admission_ns": 550, "margin_ns": 1000,
    "scratch_slots": 32, "sample_every": 16, "max_reread_bytes": 0
  }
}
```

以上是 staged 试验示例。hybrid 将 scratch_slots 设为 0。各物理路径要用自己的无重型采样短测估计固定成本、每个连续区间的边际成本、有效带宽和新增流开销。staged 使用唯一源字节，直通按实际目标字节计 fanout。R 表示按页、分段、物理步长估算的连续源区间数，行输入顺序不改变结果。分段间的端点、目的布局、SGE 上限和跨口再拆分会改变最终 WR 数。

```text
C = cold_fixed_ns + Rcold * run_ns + 1000 * cold_bytes / cold_bytes_per_us
H = hot_fixed_ns + 1000 * hot_target_bytes / hot_bytes_per_us
hidden = min(C, H)                         # hybrid
hidden = min(C, H - hot_fixed_ns)          # staged
gain = hidden - overlap_ns
full = cold_fixed_ns + Rall * run_ns + 1000 * all_target_bytes / cold_bytes_per_us
```

| 选择 | 条件 | 约束与证据 |
|---|---|---|
| 全热 | 冷行数为零 | 只从当前槽 gather，不取数、不排回填。固定成本只在有该路径时计入 |
| 串行或并行 | 混合批、允许并行且 gain 大于 margin 才尝试并行 | staged 的热搬移需要与主存写入在注册区粒度上互斥，直通验证 HBM 粒度。冲突、无合适 stream、先消费热槽才能腾空间等情况按真实执行计数。不得把 `row_parallel_candidates` 当作 `row_overlap_batches` |
| 跳过冷行准入 stream | 准入行数乘 admission_ns 大于本批命中节省的传输与区间成本再加 margin。优先保护已有热集 | staged 仅在暂存槽容得下时启用。使用热行并把冷行直接写入暂存槽，避免淘汰和发布。直通不追加后台回填。可与热行并行独立生效 |
| 整批旁路 bypass | 仅 hybrid，只有显式给出正的 max_reread_bytes，且本批已有热行的目标字节不超上限，full 加 margin 优于冷热最短估算时启用 | 按原始 HBM miss 从远端完整读取，禁止读取未选字节。重取热行不计命中，分别记 `row_reread_bytes` 与 `row_reread_unique_bytes`。默认不允许额外重读 |
| 重新准入 | 首个有候选的批及其后每 sample_every 个候选批，或相邻批中被跳过的候选完全相同 | 最多记上一批 256 个逻辑行键，遇到释放清除。避免切换热点后始终无法再升温。此规则服从后台预算和页版本校验 |

判断旁路仍需要先做页绑定和命中探测。真正跳过整个目录用无池配置单独测试。估计值不参与完成判定，也不能加到实测耗时中。每批决策计数满足 `hot + serial + parallel + stream + bypass = row_batches`。stream 允许另流。所有数字均以已成功的调用为统计单位。

## 4. 同步封页的长尾

```mermaid
sequenceDiagram
  participant D as Decode
  participant T as PrivateTail
  participant Q as DeferredSeals
  participant W as Worker
  D->>T: append(row, mask)
  T-->>D: immutable full tail
  D->>Q: submit(tail, op_id)
  Q->>W: commit(lease)
  D->>T: read while pending
  W-->>Q: ObjectRef
  D->>Q: poll()
  Q-->>D: validate + install
  D->>Q: drain(request writer)
```

原有 [DeferredSeals](../../hisparse_onload/async_seal.py) 支持完整私有尾页、幂等确认、借用只读视图。新增队列满时等待任意任务完成，再由提交线程安装回执。多 worker 时，最早提交的慢任务不会阻止已经完成的后续任务归还配额。没有忙轮询，使用 Future 唤醒。计 `seal_backpressure_ns/events`，它们已含在 enqueue 时间中。释放单个请求时仅阻塞等待其 writer 的任务，也顺便安装其他已就绪回执。失败、整体关闭时仍排空全队列。持续回放使用每请求独立 writer。共享 writer 的调用方仍按共享粒度排空。

尾页池、窗口额度、worker 核时和排空都必须入账。队列持有的字节受窗口四分之一和深度约束。页大于额度时同步提交。后台成功之前远端对新页没有可复用保证，只有确认回执后才能替换页表。该实现仍为易失私有页；不能据此推断跨进程崩溃恢复已成立。生产框架需要在对应释放点接入同一排空契约。

## 5. 仍需验证的边界

原生 C++ 仍访问 CPython 容器并持有 GIL。每批仍经过 Python 框架入口、授权 guard、部分元数据和策略、READ 多口均衡、provider、完成与错误控制。下一步若 profile 仍以 Python 为主，将准入后的不可变段索引和版本令牌绑定至原生 session，输入固定宽度缺行数组，返回紧凑完成表。必须同步验证撤权、超时、队列可见性、地址复用和框架 stream 生命周期。没有真实 provider 的状态机和 GPU 依赖证据时，不能把现有 native 开关称为全原生 decode 或 CUDA Graph 支持。

`row_e2e_ns` 从进入行池到退出 guard，含队列、计划和冷路径。hybrid 的 `row_nested_read_ns` 是内部冷调用的 wall 区间，避免在 read_ns 重复累计。探针外层 wall 还包含准入对象组装及 GPU fence。不能把嵌套、并行或不同步的分位数相加。
