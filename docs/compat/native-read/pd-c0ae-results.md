# B089 双机实测与下一轮 READ 优化

**结论适用于 B089 `c0ae69522cac` 的单口 staged 路径。** D 是推理进程，A 是同机 DataSystem Worker，B 持有 KV 对象。交错存储与事件模式 2 是当前优先复测的读侧组合。保留原生布局、事件模式 0、每链 16 个 WR、每口深度 4 的对照。新加入的模式 3 只在受控实验中显式开启。真实模型的 TTFT、TPOT、吞吐和全生命周期净收益均待测。

## 1　同一批缺行的实测结果

以下均为 4 个请求、每请求 64 个缺行、每行 584 B。每形状每臂 512 个样本，AB 和 BA 分开。表内为各臂的分位数，单位 µs。机器有其他负载，同一配置跨时段偏差明显。只在同行相同顺序内比较，不能把各行收益相加。

| 实验 | p50 基线 → 候选，AB / BA | p99 基线 → 候选，AB / BA |
|---|---|---|
| A，原生页，native_rows → indexed | 1411→1157 / 1426→1149 | 1674→1304 / 1582→1370 |
| D，原生页，native_rows → indexed | 1200→920 / 1215→947 | 1954→1015 / 1339→1012 |
| A，indexed，原生页 → 交错页 | 1136→721 / 1157→723 | 1290→870 / 2158→890 |
| D，indexed，原生页 → 交错页 | 756→529 / 965→524 | 982→631 / 1064→611 |
| A，交错页，事件 0 → 2 | 730→637 / 732→643 | 859→1021 / 1305→799 |
| D，交错页，事件 0 → 2 | 436→442 / 556→427 | 618→528 / 667→509 |
| **A，indexed，原生页+0 → 交错页+2** | **1140→653 / 1155→640** | **1314→1003 / 1337→995** |

组合直接配对中，代理 p50 降 42.7% / 44.6%，p99 降 23.6% / 25.6%。4×16 p50 为 484→346 / 490→342，1×1 为 266→276 / 281→250。小批收益不稳定。直读 427–442 µs 是另一个事件配对的候选臂，不能据此推断相同环境下切换代理的精确收益。上轮代理 indexed 的 p99 退化未复现。本轮没有单独回退代理构造改动，无法确定因果。

- `wall_ns` 从主机缺行矩阵到可用读租约，含计划、准入、传输和本地结果装配。单独统计 `release_ns`。排除轨迹生成、正确性比对、GPU 缺行发现、H2D、attention、P/D 和最终回收。`cpu_ns` 是 D 进程 CPU，直读时包含完成线程，可能超过同期墙钟。
- C4 原生页 37,440 B，value 平面 36,864 B、scale 平面 512 B、尾填充 64 B。交错页 37,376 B，行内 value 576 B 紧接 scale 8 B。两臂每批均只传 149,504 B。每臂 512 批合计 76,546,048 B，WR 和实际完成从 262,144 降到 131,072，post 从 16,384 降到 8,192。对应每步 512→256 WR、32→16 次提交。**收益来自减少请求与完成工作量，未进一步减少有效字节。**
- 双目的 SGE 只改变本地接收排布，交错页 256 WR 不变。A 两轮 p50 均慢约 6%，D 两轮反向。深度 1/2、链长 8 更慢。链长 32 下 128 步合计 2,048→1,024 次提交，即每步 16→8，速度方向不一致。保留指标和现有流水。优先降低每条链的固定 CPU 开销，再看信用等待与带宽。
- 线性真实页源回放 `gather_host` 由 frozen 2.33→1.58 ms，append 2.40→1.62 / 1.65 ms。各顺序 3 对、360 个样本。vLLM 仅低依赖计划导出和快照入口，SGLang 仅 CPU 与 Worker 冷读封页入口。线性行结果不能代替真实 C4 算子或整模型。

## 2　从 P/D 到连续 decode

```mermaid
sequenceDiagram
    participant P as Prefill
    participant D as Decode SDK
    participant A as A Worker
    participant B as B Worker
    P->>B: put_extent + publish
    D->>B: claim + adopt + prepare
    D->>P: ACK 后允许释放 P 的持有
    loop 每步每层的真实缺行
        D->>D: PlanIndexedRows + Lookup + Build
        alt 代理
            D->>A: NativeReadRpc，按父键提交区间
            A->>B: PostNativeReads，单边 READ
            A-->>D: 完成后返回共享窗口
        else 受信直读
            D->>B: PostNativeReads，单边 READ
            D->>D: WaitNativeReads
        end
        D->>D: gather_rows 完成后 release
    end
    D->>B: 封页时 commit_and_bind
```

图中 B 表示被访问的数据与授权归属。P/D 的控制调用经过各自 SDK 和 Worker，图中合并显示。READ 指本端发起的单边传输，B 的 CPU 不处理逐个区间的读 RPC。P/D 控制面、对象提交与删除仍然需要协调。SDK 计时止于读租约返回，图中的 gather 与封页另测。

| 现场功能组 | 证据 | 对设计的含义 |
|---|---|---|
| 安装授权后读取 | 热 128 批、1024 区间、299008 B，无新增绑定。代理 128 次读 RPC，直读探针未给出非零读 RPC，冷读明细含显式 0 | 可在可信域绕开本地 Worker 的逐批 READ RPC，不能去掉租约 |
| 连续首次触页 | 128 批、258 行、150672 B。直读 lazy / 预取 32 / 全预绑 / 全预绑并封页回授，新增绑定键 131 / 99 / 2 / 0，BIND RPC 128 / 97 / 2 / 0 | 批量绑定的键数与调用次数不同。预绑定将开销移到首轮之前，回授覆盖两个新封页 |
| 直读三轮中位，紧凑请求索引 | 上述四组准入 11.72 / 13.13 / 13.91 / 13.82 ms，累计读 54.24 / 47.08 / 20.91 / 20.17 ms，D 已计阶段合计 109.86 / 107.51 / 81.13 / 77.40 ms | 准入增加可由多轮冷读摊销。合计含释放、写入与关闭，不含 P 写全量历史或模型计算 |
| HSP3 → HSP4 | 每请求 1,793 页、29 父对象，2 并发。索引 60,583→3,239 B，恰少 1,792×32 B。发布批 384→347 / 381→367 ms，交接批 12.86→12.17 / 16.16→13.10 ms | 此处每请求约 64 MiB。两臂均关闭首次创建确认与终态私有写，仍各有 29 次普通提交复核。不能外推 10 GiB 下净收益 |
| 写入确认 | 独立探针确认新建 2 项，重复复核 37,440 B，冲突拒绝。连续冷读回授仍复核 74,880 B，created 为 0 | 探针通过未证明封页已省去读回。小样本 HSP3 封页 p50 4.84 / 5.45 ms，HSP4 4.47 / 4.64 ms，优先补测写回与首个依赖读 |

**并发。** 同会话代理实验使用深度 2、并发上限 4。4×16 顺序 1875/1849 µs，合批 1100/1308，分片 1013/1209。4×64 顺序 4109/4205，合批 3460/3458，分片 2772/2774。大形状分片两轮均有 384/512 个批次完成窗口相交。该实验有独立线程和不同深度。正常推理循环可能只提交一次 batch。时间窗口重叠既不能证明 DMA 并行，也不足以替代单线程深度 4 的结果。

## 3　瓶颈在哪个线程

4×64 原生双平面、512 WR 的带时间戳轮，每步 p50，单位 µs。带时间戳的 post 本身有约 40 µs 扰动。不能用下表推算交错页上限。

| 嵌套计时 | A 模式 0 | A 模式 2 | D 模式 0 |
|---|---:|---:|---:|
| client_total / proxy_rpc | 1128.5 / 1117.2 | 937.0 / 924.1 | 687.3 / 不经过代理 |
| proxy_window / read | 929.1 / 904.7 | 735.4 / 711.4 | — / 665.8 |
| post 墙钟 / 线程 CPU | 479.5 / 466.6 | 279.4 / 267.1 | 241.1 / 229.2 |
| 其中事件构造 / provider 调用 | 367.7 / 49.7 | 178.2 / 43.1 | 161.5 / 30.9 |
| wait 墙钟 / 线程 CPU | 384.0 / 355.5 | 385.8 / 251.4 | 384.3 / 228.6 |
| 其中回收 / 组等待 | 333.8 / 42.2 | 213.8 / 165.6 | 201.1 / 173.5 |
| 进入等待后至通知 | 27.6 | 108.4 | 141.1 |

1. **提交线程。** A 的 post 墙钟和 CPU 接近，主要消耗在软件事件管理。模式 2 后登记中分配约 120 µs、索引约 56 µs。A 与 D 的分配器、NUMA、线程、缓存行为未采全，不能确定进程间差异的微观原因。逆序原生页臂 p99 慢步相对其余样本的均值差在 post 和 wait 分别约 +488 和 +337 µs，交错页臂降至 +49 和 +89 µs。
2. **完成线程。** A 模式 2 缩短登记后更早进入等待，wait 墙钟几乎不变。D 的 wait 中约 201 µs 用于事件回收。141 µs 的 pending 同时包含设备、轮询、通知及调度影响。不能据此认定设备带宽是首因。时间戳累计值可跨链重叠。`trace_notify_to_return_ns` 也不能用作单次线程唤醒时延。
3. **代理。** proxy_rpc 与窗口中位数相差约 188–189 µs，包含序列化、服务排队、线程交接、回包和观测边界差异。分位数相减只用于判断量级。用同一批的时间戳和系统采样测队列，不能把残差全部记为 RPC 网络或调度。真实直读的准入、地址查找和分配分别约 0.1、0.9、3.6 µs，当前优先优化提交与回收。

## 4　两版 DataSystem 的实现

```mermaid
flowchart TD
    A["int64 rows N×3"] -->|"Select(slot, source, target)"| B["Selection.pages / items"]
    B -->|"FindLocked + live.test"| C["Scope / Grant / offset"]
    C -->|"BuildSorted + Compact"| D["keys / ranges / spans"]
    D -->|"Execute + PostNativeReads"| E["base ID + WR index"]
    E -->|"poll CQE"| F{"链号匹配且成功"}
    F -->|"Complete"| G["完成位图"]
    F -->|"MaterializeRead"| H["单项事件与错误"]
    G -->|"WaitNativeReads"| I["回收路由槽"]
    H -->|"drain 或隔离"| J["保留未确认的目标窗口"]
```

| 调用与位置 | 输入和处理 | 输出和边界 |
|---|---|---|
| `pybind_register_kv.cpp::PlanIndexedRows` | 对连续 int64 三列矩阵做受控快照，释放 GIL。`native_row_plan.h::Select` 将页与稀疏目标映射到本批的 16 位序号 | 最多 10,000 项。哈希相撞时比较完整 slot、page 或 target。同一目标的不同来源仍报错。序号不能持久化 |
| `native_row_index.h::Snapshot` | 在同一 domain 锁内借用页条目，连续 slot 复用表指针，验证位图、live、布局和关闭状态。新 Grant 首次命中时保留强引用 | 每个独立授权计一次 active。相同父键只在授权之后合并。解锁后构造计划、执行 I/O。旧页被替换或并发回收不得撤销在途读 |
| `BuildSorted / Compact` | 对父对象序号、源偏移、目标 span 编号按 14/36/14 位排序。双段连续且每块一行的目标一次检查整行上界 | 64 GiB 以上的父对象保留全宽字段。仅消除重复并合并相接或重叠区间，目标 value 和 scale 仍由两个 span 表示。无持久格式变更 |
| `UrmaManager::PostNativeReads` | `DS_NATIVE_READ_EVENTS=3` 配合 GROUP_WAIT。按链分配对齐 ID，低 5 位定位 WR，按完整 base 验证归属。按签发端分配 512 个有界槽 | 每链最多 32 WR，成功链共享完成状态。保留每 WR 的完成与错误归属。冲突走常规登记，单项及异常仍可独立等待 |
| `ReadRoutes / WaitNativeReads` | 处理乱序、短提交、失败、重复完成与晚到。位图只处理有效的已发项，失败保留单项状态。确认排空后才能复用槽 | 每 WR 仍有 CQE。减少的是软件事件、哈希操作与唤醒次数。没有依赖末条 CQE 隐含确认前序 WR |
| `RecordSchedule / MergeSchedule / Record` | `NativeReadReplyPb.event_mode_mask` 按实际签发端模式置位，分片用 OR 汇总，TRACE 才采 `trace_event_routes` | 正式轮要求每批只有对应的 `event_mode_N_batches` 加一。混合或旧版本缺字段不能认定为有效配对。trace 分开核对 routes、blocks、TBB entries |

保留原模式 0/1/2，模式 3 需重启实际发起 READ 的 A 或 D。对象授权、页内容、目的区间、每 WR 指标和失败屏蔽保持原契约。若漏完成、反复回退、p99 或 CPU 退化，排空专用会话后回退到已验证模式，保留失败证据。

## 5　框架、写入和全程收益

SGLang 的 C4 私有末页允许用 `HISPARSE_SGLANG_C4_TAIL=1` 在已有尾页预算内延续 prefill，补到整页再按原语义封存。`HISPARSE_SGLANG_C4_SLOTS=1` 使用调度侧已有的 CPU 长度信息，长序列重复使用固定保留槽。请求释放、重新分配或替换表后重新取槽。两项默认关闭。有共享发布、P/D 或不稳定槽映射的路径不能套用该实验。vLLM 的本轮变化来自共享 SDK 和测试驱动，未修改调度器。

新回放中 P 和 D 是同一个测试进程下的两个 SDK 会话，连接远端服务。两臂使用相同的原生 C4 输入。单独计量重排、写 Extent、发布、claim、adopt、预绑、ACK、物化、建表、读、释放、清理。原始字节生成与实验摘要验证在计时外。实际读取次数上，比较以下成本。

```text
setup = write + handoff + materialize + index_build
observed = setup + sum(wall + release)
with_cleanup = observed + index_clear + retire
saving = observed_baseline - observed_candidate
break_even = ceil(max(0, setup_candidate - setup_baseline) / mean_read_saving)
```

读节省为零或负时不报告回本步数。单独 4×64 的估计使用同一轨迹实测均值，不能用两组中位数的差替代。完整生命周期还应包括生产端 GPU 写入、首个依赖读、回压和最终排空。对 append 与冻结历史分别采集。请求结束前必须确认所有在途写入和可见性，不能通过把工作推迟到计时外改善数值。

## 6　开发机验证与性能边界

开发机为 4 vCPU 的 x86 虚拟机。重任务串行、单编译任务并限内存。以下结果来自当前代码。没有设备的结果均不能代替 ARMv9、URMA、GPU 或模型实测。

### 常驻索引到区间计划

在旧版和候选版分别编译 `docs/compat/pd-snapshot/plan_indexed.cpp`。同一逻辑核，AB、BA 各两轮，每臂独立运行 7 组，每组预热 32 步、计时 512 步。表为各轮组内中位数再跨轮取中位，单位 µs。覆盖 Select、Lookup、校验和释放。源页预先安装，不含 Python、RPC 和 DMA。详见[逐轮结果](plan-c0ae.csv)。

| 轨迹 | 旧 p50 → 新 p50 | 旧 p99 → 新 p99 |
|---|---|---|
| 4×64 散布，原生 | 39.40 → 15.36 | 48.15 → 21.15 |
| 4×64 散布，交错 | 29.13 → 10.46 | 34.22 → 14.16 |
| 4×64 热点重复，交错 | 13.25 → 7.10 | 15.83 → 8.23 |
| 4×64 连续，交错 | 8.91 → 4.95 | 9.75 → 5.45 |
| 1×1 散布，交错 | 0.57 → 0.53 | 0.65 → 0.61 |

交错散布的 Select 9.72→2.17 µs，Lookup 19.03→7.97 µs。第二次分析采样热点后，将每块一行且两段恰好覆盖整行的目标改为一次上界检查和固定两段组装，非匹配布局继续通用循环。独立的 3 轮 ABBA 中，相比只改索引和排序的中间版本，18 种形状及布局的同批线程时间从约 390 ms 降到约 352 ms。

```bash
g++ -std=c++17 -O3 -g -pthread -fno-omit-frame-pointer -I"$DS_B089/src" "$PD/plan_indexed.cpp" -o "$RUN/plan"
taskset -c "$CPU" "$RUN/plan" 7 > "$RUN/plan.csv"
perf stat -x, -e cycles,instructions,context-switches,cpu-migrations,page-faults,cache-references,cache-misses,task-clock -- taskset -c "$CPU" "$RUN/plan" 12 >/dev/null
perf record -F 719 -e cycles:u -o "$RUN/plan.data" -- taskset -c "$CPU" "$RUN/plan" 30 >/dev/null
perf script -G -i "$RUN/plan.data" -F event,ip,sym,symoff,dso | python -B "$PD/profile_samples.py"
```

- `perf stat` 四轮同工作量中位，task-clock 1047→544 ms、cycles 32.13→16.67 亿、instructions 108.07→61.09 亿、cache-references 8160→5983 万、cache-misses 34.4→24.7 万。缺失率约 0.42%→0.41%，不支持“缓存命中率明显提高”的解释。上下文切换 15→9.5，迁核均约 1 次。样本量不足以归因调度改善。
- `perf record` 旧版 1909 个 cycles 样本，新版 969 个，未解析分别 269、52。新版本 BuildSorted 约占 35.7%，Select 15.3%，排序循环 12.1%，Snapshot 10.4%。相对指令偏移 `+0x8f7` 与 `+0x8f1` 在本次二进制中指向内联排序。需按各次 build-id 重新映射。百分比变大不能证明该函数绝对变慢。
- 另做 10,000 组随机计划，含多层、重复行、稀疏位置、64 GiB 以上偏移及双段目标。双目的开关各一遍，两版均与旧版的页表、区间、span 和字节数摘要一致。两版 GTest 各 19 项，含目标冲突、最大批次和大偏移回退。

### 完成事件与异常

B089 `bench_routes_b089.cpp` 使用实际 UrmaEvent 和完成组类型，链内模拟成功 CQE。按 B089 的 URMA 构建环境编译，使用 Worker 的 include 和编译定义，链接 status、trace 与该版本的依赖。只模拟一个 CPU 线程上的登记、成功分派和回收，不含 provider、真实锁竞争、设备、网络、睡眠和跨核唤醒。每种模式 9 轮，每轮 5,000 条链，交替顺序，单位 ns/链。

| WR/链 | 模式 2 | 模式 3 |
|---:|---:|---:|
| 2 | 264 | 101 |
| 8 | 954 | 108 |
| 16 | 2027 | 122 |
| 32 | 4127 | 153 |

单臂参数 `2` 或 `3` 各执行 200,000 条 16 WR 链。独立 perf stat ABBA 结果为 task-clock 413.86 / 414.57 ms 对 26.19 / 26.59 ms，指令约 39.11 亿对 2.75 亿。模式 3 用约 256 KiB/rail 的固定表替换模式 2 的约 68 KiB/rail 表，发生冲突和异常时还可能额外分配。整批 CQE 成功时合并同链相邻记录，一次位图发布。poll 含错误时保留逐项处理。主线仍逐 WR 记录端口和发送通道占用。**该结果只回答软件处理是否可以做得更少。**

- B089 / 主线传输用例 35 / 34 项通过，新增用例各重复 100 次，B089 另过 ASan/UBSan。两版协议生成、会话单测各 31 项通过。两版使用配套头文件，AArch64 Neoverse N2、USE_URMA 下检查客户端、Worker、pybind、UrmaManager、传输包装层。完成语法检查，未链接部署完整硬件服务。
- Python SDK 分别通过 208 / 207 项，适配层各 76 项含 2 项跳过，回放和诊断各 46 项。vLLM 与 SGLang 以 CPU 内存替身走实际 C++ 索引接口，验证 worker / client、合批、混合尾页和封页。SGLang 单轮 86 项含 1 项现场跳过。两版各 8 组 C4 对照，3 周期合计 12 个请求的私有预填充尾页读回，原生 449,280 B 和交错 448,512 B 均归零。启用槽复用后记录 12 次命中。CUDA 开销和真实模型仍需实测。
- 本机已执行线程、perf stat、CPU/缓存事件采样、调度 tracepoint 和 BPF 等待脚本冒烟。另以单独的定时等待进程校验 futex 操作码、超时返回和慢等待用户栈。无 Arm SPE。它们验证采样工具能运行，无法说明 A 或 D 在现场的系统调用、调度和访存热点。两端本机端口预检工具以匹配的 UMDK 头和替身验证，真实多口暂未通过。

## 7　复核入口与下一步

[审计程序](audit_c0ae.py) 只解析返回的 JSONL，不执行日志内代码。对 13 组文件核对行数，从 19 项对照提取 [456 行计时](rows-c0ae.csv)，其中 264 行为 512 步。正式表检查样本、WR/完成、传输字节、目的 SGE 和链长上限。组合组的字段较少，未提供的计数留空。`traced-phases` 中 A 的 counts 记录单批，D 为 512 批，按各自 batches 归一。旧 `delivery-b089-512.log` 的 4,096 post 属于 128 步，时间单位参见[上轮复核](pd-512-results.md)。现场未交付逐步完整原始样本或系统采样，不能重建所有尾部事件、排除外部干扰或对硬件带宽作归因。

```bash
python -B audit_c0ae.py /path/to/delivery-b089-c0ae.log > /tmp/review-c0ae.csv
cmp rows-c0ae.csv /tmp/review-c0ae.csv
```

[现场执行任务](field.md) 先验故障和模式归属，再对比按链完成、写入与交接、真实访问局部性、GPU 写回及并发。多口上次受阻在初始化，先核对本机 EID 索引和独立 context，再做同序握手与端口计数。还缺 10 GiB 高并发、异常会话、故障矩阵、完整模型、跨机 P/D 的真实生产测量。现场只测 B089。
