# B089 双机 512 周期复核、C4 布局和 READ 完成路径

后续实测见[交错页与完成事件配对](pd-c0ae-results.md)。本章保留当时的判断。

现场归档 `delivery-b089-512.log` 对应 B089 `527f0c5f3c04`。**保留常驻索引。允许整段导入的可信部署先比较 Client 直读，要求 Worker 隔离的部署保留代理，重点压低代理 p99。** 本轮新增交错存储、代理区间构造和事件表改造，硬件收益待验。现场仍仅测 B089，主线在开发机做兼容验证。

## 1　同一批缺行的四条曲线

计时从 D 进程已有 `int64[N,3]` 缺行矩阵开始，到取得可读的 DRAM 租约。每臂、每种形状 512 步，AB 和 BA 各一组。轨迹、写入和 P/D 交接在计时前完成，释放、参考字节校验、H2D 和 attention 不计入 wall。以下单位为每批 µs。D CPU 是整个进程的 CPU 时间，直读还含 CQ 线程，多线程之和可以超过 wall。

| 4 请求 × 各 64 行 | wall p50 | p95 | p99 | D CPU p50 |
|---|---:|---:|---:|---:|
| A 代理，native_rows | 1427.8 / 1402.2 | 1545.9 / 1522.1 | 1608.3 / 1665.0 | 475.9 / 465.5 |
| A 代理，indexed | 1177.8 / 1177.8 | 1468.9 / 1327.8 | 2231.5 / 2195.9 | 226.4 / 211.4 |
| D 直读，native_rows | 1214.0 / 1134.2 | 1301.5 / 1814.6 | 1558.3 / 1873.7 | 1619.5 / 1501.3 |
| D 直读，indexed | 930.2 / 942.9 | 991.6 / 1003.0 | 1067.9 / 1107.7 | 1304.4 / 1299.5 |

- 代理开启常驻索引，p50 降低 17.5% / 16.0%，p99 **升高 38.7% / 31.9%**。p95 仍在改善，优先检查少数慢步。直读开启索引后 p50 降低 23.4% / 16.9%，p99 降低 31.5% / 40.9%。
- 两条 indexed 路径相比，直读 p50 比代理低 21.0% / 19.9%，p99 低 52.1% / 49.6%。代理节省推理进程 CPU，成本转到 A Worker。两组独立进程的分位比较不足以证明整个节点 CPU 降低。
- 旧 grouped 的 2870 / 2937 和 1913 µs D CPU 来自另一个 128 周期实验。跨组约 59% 仅供估算。更早的 `adaptive_decode` 在计时前已建好区间，不能连成同口径的加速曲线。
- 512 页一次展开约 0.83–1.01 ms，首轮索引创建 1.532 ms、清理 11 µs。按每次代理节省约 224–250 µs，约 7 次大批读收回建表成本。448 B 仅为表块净值，不含父对象、授权、Python 页表和分配器。按需解码 HSP4 的 native_rows 计划约 458–465 µs，本地展开仅 68–69 µs。保留紧凑交接，在 D 一次建表。
- 上一版真实页源回放的 `gather_host`，每序 3 对、360 样本。frozen 为 2.429→1.677 / 2.413→1.654 ms，append 为 2.741→1.668 / 2.716→1.670 ms。两种写回均受益。该回放的 `hisparse-lab/scripts/native_read.py` 使用线性行，不能用它推算 C4 双平面重排收益。

## 2　归档能证明到哪一步

| 能力 | 已有现场证据 | 不能外推的范围 |
|---|---|---|
| 预绑定与热读 | P/D 两路各 128 批、1024 区间、299008 B，完成数等于 WR。两路均无新绑定。代理 128 次 READ RPC，直读无逐批本地 READ RPC | 预授权、写回、重连、退役仍有控制操作 |
| 首触冷页和封页 | 9 条记录，各 516 区间、150672 B。直读 lazy 有 128 次 BIND，prefetch 有 97 次，all 有 2 次，all 加 commit_and_bind 安装 2 个新授权，读侧降为 0 次 | 只统计对应轨迹的读侧控制量，不能声称整个请求零 RPC |
| Extent 与确认 | 每请求 1793 页、并发 2。单页方案 1793 个对象，64 页 Extent 为 29 个。索引 HSP2/3/4 分别为 153879 / 60583 / 3239 B。创建 2 个，重复项复核 37440 B，冲突被拒绝 | 小规模、少轮次，尚无 10 GiB 容量或吞吐结论 |
| 框架入口 | vLLM 计划导出 8 例，Worker 快照冷读和封页三种配置通过。SGLang CPU 回归且真实 Worker 冷读封页通过 | 缺完整 vLLM 调度环境。未跑整模型、真实共享层调用者、动态合批、异常恢复矩阵、同会话并发和多物理口。不报告 TTFT/TPOT |

### 原始记录的四处口径

1. `rows-index-timing-*` 是上面的正式结果。`rows-index-profile-*` 每形状 128 个样本，4×64 为代理 1186、直读 736 µs。38% 是该诊断组直读相对代理的降幅。
2. `_run.compact_plan=true`。现场 `aggregate.py` 错从 `sdk.total` 提取 `compact_plan_batches/ranges`，取不到时填零，还在 `sdk.native` 查找原生计时。源码 `row_decode.compare` 把 `native` 和 `sdk` 并列保存。[复算程序](audit_512.py) 从六类 JSONL 提取并检查计数，保留请求配置，舍弃这两个错误的零值。独立 compact 单变量组可用，正式组缺失的原生计数不能事后补造。
3. 若每步 512 WR、单口、链长 16 且无部分提交，32 post/步 × 512 步应为 16384 post。4096 与 128 步诊断相符。报告中将 4096 与 262144 WR 同列为 512 步，不满足每链上限。现场需按每步实际值重新归档。
4. `_run.with_setup_sum_ns` 为 1822422798 / 1628004605 ns，即 1.822 / 1.628 秒，覆盖六形状全程。现场表内 1822423 / 1628005 的单位应为 µs。分位数之差和配对差值的分位数分别列出。

复核命令为 `python3 audit_512.py /现场脱敏归档路径 > rows-512.csv`。只解析 JSON，不执行归档内脚本。[192 条结果](rows-512.csv) 保留时间原始单位及组名，无法从这些分位数恢复慢步的因果关系。

## 3　一次 READ 的调用和成本

```mermaid
sequenceDiagram
    participant D as D / PageTransfer
    participant C as KVClient
    participant A as A Worker
    participant U as URMA Jetty / CQ
    D->>C: acquire_indexed_rows(rows, tables, src, dst)
    C->>C: Lookup → Build → Compact
    alt worker
      C->>A: Get(READ, keys, counts, offsets, sizes, c4_planes)
      A->>A: ReadNativeWindow → GrantedSpans.Append
      A->>U: UrmaReadRanges → PostNativeReads
      U-->>A: CQE(user_ctx) → WaitNativeReads
      A-->>C: GetRsp(SHM, completed, dst_sges, c4_planes)
    else client
      C->>C: PullNativeRanges → Execute → GrantedSpans.Read
      C->>U: UrmaReadRanges → PostNativeReads
      U-->>C: CQE(user_ctx) → WaitNativeReads
    end
    C-->>D: lease.view + spans(src, dst, bytes)
    D->>D: gather_rows → wait → release
```

B Worker 在 BIND 时提供经过验证的物理绑定并保活对象。稳定期由 A 或 D 的 Jetty 单边 READ，B CPU 无需处理逐行 RPC。`Session.bindings[key]` 提供版本、长度、实例和已注册段。`GrantedSpans` 仅在读保护期内借用同一份 grant。A 原来先生成每区间一个 `Range{key,index}` 再按名字遍历，现按父键检查一次 grant，在相同远端实例的循环内直接追加 `NativeReadSpan`，复用向量。每段仍验越界，按 peer 校验总长，未排空的 DMA 保留目的地与授权。该优化发生在传输前，不能解释原有 post 内部差距。

| 诊断组，µs/批 | A 代理 | D 直读 | 证据及下一步 |
|---|---:|---:|---|
| SDK 计划 | 64 | 64 | 已包含授权索引、排序。约 5% 的代理 wall |
| post | 438 | 202 | 差 236 µs，约为代理 1186 的 20%。同一提交代码，需区分线程实际 CPU、锁和失调度 |
| wait | 395 | 402 | 两侧接近。按事件回收、完成可见和重新调度拆分 |
| 代理 RPC 减 A read | 224 | 无 | 包含本地分发、分配、序列化和返回。旧观测无法拆开 |
| 直读分配查找 | 无 | 4 | 直读承担本地段、可信授权和异常回收成本 |

另一次 TRACE 组 post 431 µs，其中 provider 调用 54 µs，只占约 12.5%。等待 402 µs，按批累计 pending 约 43 µs，notify_to_return 约 351 µs。各列独立取中位数。`BatchTrace::Observe` 计算 `returned − max(waitBegin, notify)`，提前完成到进入本链等待之间另计 ready_backlog。这里含回收和线程调度，不能解释成纯唤醒延迟。`post_to_poll` 允许重叠。

现场 4.32 秒内 OcGetThread 合计 1.08 CPU 秒、UrmaPollJfc 1.00 秒。全进程 15 秒 perf 的 IPC 1.62、cache miss 比例 8.8%、327572 次上下文切换、5480 次迁移含空闲期，无法归因给某一形状。GC 在 3072 步仅有一次约 35 µs 且与计时区间无交集。关闭 GROUP_WAIT 增加等待。提高 GC 阈值、调整条带、仅开启两目的 SGE 和固定 NUMA 均无稳定胜出证据。

## 4　C4 的源布局、接收窗口和目标布局

```mermaid
flowchart LR
  F["GPU C4 page · 64 × 576 + 64 × 8 + 64"] -->|"write_blocks(device, storage)"| P["Extent · 64 × 584 B/page"]
  P -->|"PageSlice.offset + 584 × i"| V["READ src[0] · 584 B"]
  V -->|"dst[0] 584"| R["row r · 584r"]
  V -->|"dst[0] 576 + dst[1] 8"| T["value 576r · scale 576N + 8r"]
  R -->|"spans[2j], spans[2j+1]"| G["gather_rows"]
  T -->|"spans[2j], spans[2j+1]"| G
  G -->|"dst.Offset(j, segment)"| H["HBM C4 hot page"]
```

`C4Storage.create(device, mode)` 明确区分原生 C4 和交错存储。令 `g` 为逻辑压缩行，`page,i = divmod(g,64)`。页表给出父对象及 `PageSlice.offset`。原生页 37440 B，源位置为页基址加 `576i` 和 `36864+8i`，尾部保留 64 B。交错页 37376 B，两段改为 `584i` 和 `584i+576`。对象起始地址按授权内的 `seg_va + seg_data_offset` 计算，先在对象及切片内校验。页号、有效位、引用和提交语义不变。写入使用已有 `write_blocks` 的分段计划，完成后才能提交，旧对象不原地转码。非映射 CUDA 分支仍可能经 pinned 缓冲与主机复制，需计入 prefill 和新增行写回。

| 接口 | 输入与处理 | 输出、不变量 |
|---|---|---|
| `PlanIndexedRows / Lookup` | 作用域、层表、`[slot,g,j]` 与两种 RowLayout，检查切片和有效行 | 每个目标两个 span，GPU 物理步长不随存储切换 |
| `Build / Compact` | 每批验证一次静态布局，逐行校验页号、块和边界。仅识别精确 64 行交错格式。每行一个排序项 | 同一父对象相邻区间合并，重复源读一次，所有目标仍可回放。不吞间隙 |
| `ScatterC4 / BuildC4Planes` | 可选。在每个父对象的窗口内，N 为实际去重行数，r 为按源排序的序号 | 一个连续源对应两个本地 SGE。多口按整行分配。任一范围已合并多行则整批保持连续接收 |
| `ReadWork::Prepare` | 校验导入实例、源段、两目的范围和 Jetty 能力。`c4_planes` 请求字段 5，响应字段 80 | 应答与计划一致、完成数匹配且双目的 `dst_sges=2×wrs` 才暴露视图。旧 Worker 忽略新字段时拒收。故障后不得用另一布局解释旧字节 |

对 4×64 固定离散轨迹、单口、16 WR/链，每次 256 个唯一源行，载荷恒为 149504 B。原生 512 区间、约 32 post。交错单目的和交错双目的都为 256 区间、约 16 post，分别 256 和 512 个目的 SGE。后一种仅恢复**按父对象压紧的两个平面**，不会把 URMA 直接写进 GPU 或补出完整稀疏页。到原生热槽由 spans 按 j 定位。连续行可进一步合并，双目的不应为了重排拆散连续 READ。默认保留原格式，首选对照是交错存储与单目的接收。

SGLang 私有 DeepSeek V4 的调用点为 `model_runner → DataSystemCoordinator → DataSystemPageSource → try_native_rows`，索引器调用 `swap_in_selected_pages`。原生 token 每四个形成一行，64 行对应 256 token。仅显式 `datasystem.c4_storage=native|interleaved`、单步 CUDA、独立 C4 池、无 P/D、无公共前缀、无映射历史。原生 `vllm/v1/hisparse/layout.py` 拒绝 V4，DSA 的线性行和 SGLang 常规 DSA 保持原样。SDK 的合成 P/D C4 试验不能替代框架的 V4 P/D 接入。

## 5　事件管理与长尾归因

| 提交者环境 | 实现 | 约束和实测判据 |
|---|---|---|
| `DS_NATIVE_READ_EVENTS=0` | 原有逐 WR 事件和 TBB 表 | 默认，作为回退和对照 |
| `=1` | 按链共享一块事件存储，表内别名持有，逐 WR 注册 | 仅多 WR 组等待，`trace_event_blocks` 与组数核对 |
| `=2` | 在 4096 槽直接索引中按完整 user_ctx 匹配并整链登记。每 64 个槽共用一把对齐锁，冲突整链回退 TBB | 约 68 KiB/rail，记录实际 TBB 表项。保留每个 WR 的完成和状态 |
| `DS_NATIVE_READ_WR_METRICS=0` | 略过原生 READ 逐 WR 直方图 | 单独消融，默认 1。业务错误计数和完成检查保留 |

部分 post、乱序、单 WR 失败、超时和迟到 CQE 仍走逐项检查。只有整组成功才批量删除，未证明完成时隔离目的地、保留连接和信用。无须牺牲单项错误检测来减少正常路径的事件分配。

开启 `DS_NATIVE_READ_TRACE=1` 后，同一步按以下顺序解释。用 CPU 计时对照墙钟，不能用单点时间推断锁持有者。

- `client_proxy_rpc_ns − trace_proxy_window_ns` 覆盖进入 ReadNativeWindow 前及返回后的 RPC 路径。窗口内分 `trace_proxy_alloc_ns`、`trace_proxy_assemble_ns`、`read_ns`、`trace_proxy_publish_ns` 和其他控制。窗口外残差需结合 RPC 队列及调度记录。
- `post_ns` 对照 `trace_post_cpu_ns`，再看 `trace_prepare_ns`、`trace_event_build_ns`、`trace_post_call_ns`、信用等待。批量链的 `trace_event_alloc_ns` 和 `trace_event_index_ns` 属于 event_build。逐项模式无这两个子计时。
- `wait_ns` 对照 `trace_wait_cpu_ns`、`trace_group_wait_ns`、`trace_event_reap_ns`，以及 poll/notify 时刻。组等待与 pending 分解相交。组回收计时只覆盖整组成功。
- p99 慢步在同形状内取，比较各阶段相对其余样本的均值变化和同输入的另一臂，保留时间相邻样本。512 个样本的尾部约六个，必须换顺序复测。先查 A 执行线程和 CQ 线程，再查 D、ZMQ、软中断、迁核和 NUMA。现有数据不足以断言 A 慢在锁、分配或驱动。

## 6　开发机实证与投产条件

开发机 x86 CPU，`plan_c4.cpp` 使用与现场相同的 4×64 轨迹。每序预热 32，采 512，固定一个 CPU。只计 `native_rows::Build`，不含 Select、页表查询、RPC、真实 DMA 或 GPU。B089 正反序原生 20.71 / 20.51 µs，交错单目的 11.25 / 11.13 µs。独立双目的进程为 12.36 / 12.29 µs。主线原生 27.82 / 27.74、交错 15.38 / 15.31 µs。[全部原始分位](plan-512.csv) 仅作同进程内对照。虚拟机时钟及调度波动明显，不宜按这组绝对值比较版本。

```bash
g++ -std=c++17 -O3 -g -fno-omit-frame-pointer -I"$DS_B089/src" "$PD/plan_c4.cpp" -o "$RUN/plan-c4"
for p in 0 1; do DS_NATIVE_READ_C4_PLANES="$p" "$RUN/plan-c4"; done
```

### CPU 和指令采样

`perf stat -r 7` 对单独的 `plan-c4 c4` 和 `plan-c4 interleaved` 进程计数，均含轨迹生成、Select、Build、断言和启动。B089 每次执行 1088 批。以下是开发机计数均值，硬件事件在虚拟机内只作相对参考。

| 项目 | C4 原生 | 交错单目的 |
|---|---:|---:|
| task-clock，ms | 51.27 | 39.96 |
| cycles / instructions | 150433174 / 322083135 | 116080046 / 267913151 |
| cache references / misses | 5058888 / 161598 | 4262014 / 131921 |
| 上下文切换 / 迁核 / 缺页 | 21 / 0 / 256 | 21 / 0 / 252 |
| cycles 采样中 Build / introsort / Select | 32.03% / 29.43% / 12.09% | 29.01% / 16.16% / 15.14% |

单独 `perf record -F 599 -e cycles:u` 各 40 次，1025 / 726 个样本、报告无丢样。开发机 `perf annotate` 曾崩溃，改用 `perf script -F comm,ip,sym,symoff,dso` 对照同版 objdump。Build 内相对偏移 +0x867 的存储指令及 +0x899 附近的插入排序移动分别命中 41 / 24 和 27 / 13 个样本。采样有滑移，不能据此断定单条指令停顿。验证前移后同一微基准的 instructions 相比改动前约 370.0M / 316.3M 下降至 322.1M / 267.9M。布局的主要实证是减少排序项及指令，cache miss 比率约 3.19% / 3.10%，没有充分证据把收益归于访存。未用开发机猜测 A Worker 或 Arm SPE 热点。

### 本地验证边界

两版均通过 C++ 行计划、会话与传输测试、源 SDK 和适配器回归。C++ 绑定配内存传输替身验证两种提交者、两种存储格式、两种窗口、重复行、连续行与跨父对象。SGLang C4 夹具覆盖 767 token prefill、跨页、追加与封页、乱序和重复，三批共需五个不同远端行 2920 B，原生 10 个区间，交错合并为 4 个。vLLM 保持原版本。两版 AArch64 USE_URMA 为选定编译单元语法检查，未做集群实机部署。

现场按[复测任务](field.md)处理。优化的成立条件是等字节、等可见性、等故障隔离，且在正式配对中 p50、p99、节点 CPU 和写入成本有可解释的取舍。若额外一次性成本为 ΔP、每步额外写入为 ΔW、每步节省的读时延为 ΔR，只有 ΔR > ΔW 时才存在按步数摊销的阈值 ΔP/(ΔR−ΔW)。异步流水用关键路径增量代替后台任务耗时。
