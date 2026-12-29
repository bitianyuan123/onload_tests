# BW12　让一个推理 Worker 的一批缺行使用多个 UDMA 上下文

**结论**　已有代码能让同一 DS Client 的同一会话向同一个 B Worker 建立多条路径，也能批量读。原先跨路径的并行提交受轮次同步限制，单 SQ 独立补发模式只能用于一个上下文。BW12 将独立补发扩展到多个上下文，每次调用最多使用 4 个设备与 EID 组合、每组合最多 8 条发送队列、全调用最多 8 个提交线程。控制线程数、发送队列数和实际发到各物理口的负载要分别验证。**没有单 Client 110 GB/s 的实测结果。**

[950DT 原始记录与源码复核](bw12-kvaf.md) · [148 条换算结果](bw12-kvaf.csv) · [BW9 试次及证据强度](bw11-results.md) · [双机执行](bw12-common.md) · [会话与验收](bw12-session.md) · [部署及编译](bw12-build.md)

## 1　先确定要复现的工作量

BW10 正在现场执行。本次据 BW9 的两份日志、950DT 归档、开发者提交记录和下列源码判断。BW9 两端没有运行这一版 DataSystem，950DT 日志未附源码提交号。以下速率均为十进制有效 GB/s。单边 READ 的源在 B，签发和目的在 A。H2H 终于 A DRAM，H2D 终于设备内存。

| 工作量及计时 | 实测 | 解释和反例 |
|---|---:|---|
| 950DT，4096×656，Direct | 算子 45.19–53.72，eager 约 20 | 归档中 85 个算子墙钟沿用旧时钟。按 1000 MHz 校准，不能照抄 1650 MHz 的换算 |
| 开发者，8192×656，双 FE、2 AIV、每核 2 SQ | 算子均值 119.164 µs 即 45.10，图均值 139.717 µs 即 38.46 | 支持“两个 AIV 可达到 40 GB/s 量级”。主机、图与算子有不同同步边界 |
| 950DT，4096×26624，1 AIV | 441.678 µs 即 246.90，eager 208.35 | 有效 104 MiB，每秒约 927 万行。不能据此预期 584 B 同样快。没有同形状、多路共同窗口证明 300 GB/s |
| O t22915，8192×656，双进程、四 SQ、逐批排空 | 99.46 µs 即 54.03，报告 p99 106.69 µs | 说明 H2H 能到同量级。负载、内存介质、工作集、CPU 和协议不同。缺从框架选行到 GPU 就绪的比较 |
| O t22911，584 B，跨设备两流，逐 WR CQE | 78,383,153,152 B / 1.408768 s = 55.64 | 95.27 M WR/s、128 WR/post。高吞吐并不要求先消除逐 WR CQE |
| O t22907/13/14，584 B，四个逻辑流 | 110.65 / 110.59 / 110.62 | 仅 88.5 / 177.2 / 177.2 ms。每流 2048 行、burst 4，单份行数据约 1.14 MiB。重复同一地址可提高速率。扩大到 8192 行四流已有 73.10、82.85、95.95 等较低结果 |
| E t22005，584 B，双设备 | 26.85，约 45.98 M 行/s | 与 O 四流短测相差约 4.12 倍。需要分别测设备数、同设备 EID 数、每 EID 的 SQ、线程、窗口及内存局部性 |

### 电侧与光侧的差异

1. 同为 584 B 单流，E/O 11.72/13.56。同别名两进程 11.22/13.44。两别名 26.85/27.07，E 使用两设备，O 使用同设备两 EID。差距主要从 O 进一步增加独立上下文、队列和有效并发后出现。追加进程但仍用同一别名没有取得对应收益。
2. E 现场发现两个控制器各 Port 1 up，O 各 Port 4/5 up。若每口 400 Gb/s 且可独立承载，E 26.85 和 O 55.64 分别约为名义总带宽的 26.9% 和 27.8%。链路分布、协商速率和协议开销仍需校准。四个 EID 不能代替逐口证据。E 文件标题与环境名冲突，以拓扑和软件指纹复核。E 为 UMDK B089、6.6.0-145、libummu 1.0.3-2、priority 6，O 为 B131、6.6.0-200、libummu 1.0.4、priority 0。DS 的版本号另计。B089 的 `urma_resource.cpp::GetJfsPriorityInfoForCTP` 根据 CTP 能力选优先级，含回退值 6。记录最终配置，禁止跨机直接照搬数值。
3. O 将 A 签发核和目的内存一起移回 node0，约 55.7 降至 39.7。E 的 656 B 扩大地址跨度后由 28.98 降至 19.80，1968 B 则是 30.45 到 29.01。要拆开 A CPU、A DRAM、B DRAM 三个变量。用相同地址表工作量的重复与轮换对照，核对实际页型、源覆盖、跨页行和双端 UMMU 事件。CPU dTLB 和 UDMA 地址翻译分开记。
4. O 的 4 SQ 每队列 256→384 时 24.81→13.85，8 SQ 192→256 时 24.67→13.50，但 2 SQ 每队列 512 仍有 24.67。单一全局深度上限解释不了。需要观察首发偏差、在途面积、断供、共享 CQ、额度等待、收尾最慢队列以及设备重传。电侧缺同样参数的交叉实验，目前无法把差距归因于电缆、光模块或某代芯片。

## 2　哪些 KVAF 设计适用于推理主机

详细的字段、计量修正、UMDK 资源、调度模拟和行号见[参数表](bw12-kvaf.md)。Direct 请求 RM、priority 15，主机 JFS 8192、JFR 256、JFC 16384、max_sge 1。设备 SQ 请求 8192，内核按 64 B 单元编址，不能把 32768 个单元当作主机可发的 WR 数。每个远端 FE 与实体 SQ 有独立的连接和映射，单核一个组中的短尾可能只用到第一条路径。单边 READ 有一个远端起点，目的可按能力拆为本地多个 SGE。离散源不因共用一次 post 就变成一条 WR。

| 机制 | KVAF | DS 的落点与取舍 |
|---|---|---|
| 提交 | AIV 的 SIMT 工作项并行构造 64 B WQE，每次至多 128 项，更新 SQ 门铃。CPU Pull 以 32 项为链、四 SQ 循环 | 预绑定和复用导入段、批量计划、SDK 内多核构链与 post。动态 TopK、共享队列和 provider ABI 限制了直接写门铃的适用范围 |
| 深度 | 缺省 2048 为总预算。各核轮流提交两组，回收老组再复用。CPU Pull 分波排空 | 独立调度任务各管一组 SQ，完成后按额度补发。给慢队列留独立回收机会。小批可按 Piece 数选串行，不为凑队列增加数据 |
| 通知 | 每组每条实际使用的 SQ 留一个完成点。4096 行、预算 2048，每核 2 SQ，1、2、8、48 核时 post/CQE 依次为 32/8、32/16、32/32、208/208 | DS 正常生产路径逐 WR 获取状态，批量 poll、成组唤醒。组尾只在独占且经过保序与错误检查的裸探针比较。多核会改变组宽和成功通知数 |
| 工作集 | 950DT 的小表、开发者近 100 GiB 表、U12 的 656 MiB 表差异很大 | 分开测试同地址、同输入轮换与真实持续 decode。源 stride640 多约 9.6% 存储，stride1024 多约 75.3%，每条仍只取 584 B。容量和 P/D 开销都需入账 |

## 3　单 Worker、单会话的调用和数据流

配套 vLLM `0cff5c44`、SGLang `1d941164` 和 hisparse-lab `c305714a` 未改动。两套框架共用 onload_tests 的 `hisparse_onload`，lab 只发起测试。B089 [72fb0d03d](https://github.com/bitianyuan123/yuanrong-datasystem/commit/72fb0d03d2b52c0dcb0f9a096eee37de3088ae9e) 与主线兼容 [99702c2cd](https://github.com/bitianyuan123/yuanrong-datasystem/commit/99702c2cdfc733a26e5fccc8f7dc7b2b2454bbeb) 改动限于既有 HiSparse native READ 和绑定。现场只部署 B089。

```mermaid
sequenceDiagram
    participant F as vLLM / SGLang Worker
    participant G as PageTransfer
    participant D as DS Client in Worker
    participant A as A DS Worker
    participant B as B DS Worker
    F->>G: try_native_rows(rows, indexes, targets)
    G->>D: acquire_indexed_rows(rows, indexes, layouts, bounds)
    D->>D: PlanIndexedPairs / PlanIndexedRows + ReadIndexedRows
    alt client 预绑定
        D->>D: ReadNativePlan / UrmaReadRanges
        par context 0
            D->>B: post READ(segment, offset, bytes, dst)
        and context 1..R-1
            D->>B: post READ(segment, offset, bytes, dst)
        end
        D->>D: reap all, check completed and status
    else worker 代理
        D->>A: ReadNativePlan via local RPC
        A->>B: UrmaReadRanges / post READ
        A-->>D: completion + shared window
    end
    D-->>G: lease.view + spans
    G-->>F: gather_rows + device completion
```

B 处的 READ 箭头表示其已注册段被设备读取。正常路径不在 B 执行逐行软件处理。每层可以有多个批次，分同一存储实例、授权域、兼容布局与窗口。私有尾页、容量超限、分阶段预取、不同会话或按配置主动拆组都会改变调用数。一个模型 decode 步通常有多个层，不能把一次 SDK 调用推到整步。

| 层及调用点 | 输入和处理 | 输出和代价 |
|---|---|---|
| `vllm/v1/hisparse/runtime.py`、`external_source.py` 的 `SourceLayer.gather_mask → _gather → _try_native_rows` | 批内只取真实缺行，源是共享块空间的逻辑行，目的为该层热区槽。单个索引覆盖多个请求 | 有索引时可给 `[source,dst]`，隐含 slot 0。不是各请求都必须有一个读线程 |
| SGLang `managers/hisparse_datasystem.py`、`hisparse_page_source.py` 的 `gather → _try_native_rows` | 逐请求索引和目标以 slot 对应，合成 `[slot,logical,dst]` | 保持 N×3，多请求下不可省略 slot |
| `bridge.py::PageTransfer.try_native_rows → row_batch.py::gather/_indexed` | 要求索引与目标数量一致，原生接口按能力协商，`HISPARSE_INDEXED_PAIRS=0` 可关闭双列路径 | 连续对齐的有符号 int32/64 双列数组直传。旧 SDK、非连续数组或兼容回退会组装 N×3 |
| `python/yr/datasystem/hisparse.py`、`pybind_register_kv.cpp` | `supports_indexed_pairs` 检查扩展方法。`PlanIndexedPairs[Exact]` 在 GIL 内取自有快照并检查边界，随后以同一套 C++ 索引生成范围 | 8192 行省掉 Python 端 192 KiB 的 int64 三列临时表及填列。仍有 C++ 快照和地址计划。节省 CPU 时间须配对测量 |
| `ReadIndexedRows → ObjectClientImpl::ReadNativePlan → UrmaReadRanges` | 查本地页索引和切片边界、去重与合法连续合并，锁定已有租约及目的窗口。B 端连续的 C4 value+scale 可读 584 B，按能力恢复两个目的平面 | 位置、授权、实读字节和 row spans 一致才交给设备。多目标 SGE 不会合并离散远端源。预绑定 Client 稳态零读 RPC，代理每批一次本地 RPC，建立、续约与恢复另计 |

### 连接和回收边界

DS 的显式多路径来自先前的 HiSparse 分支，不是 stock set/get 的默认能力。`UrmaManager::InitPackedRails` 从 `DS_HISPARSE_UDMA_RAILS` 及 D 的 `DS_HISPARSE_CLIENT_UDMA_RAILS` 读取有序的 `设备:EID索引`。同设备多个索引需要 `DS_URMA_PORT_EIDS=1`。还要检查解析后的实际 EID 唯一。两端按序配对，不能单侧多开设备。每个上下文各自注册同一池区间、导入远端描述符并完成握手。内存页可共用，注册、导入表、SQ、CQ、转换缓存与轮询成本仍会增加。

```text
ClientWorkerRemoteCommonApi::TryUrmaHandshake
  ExecOnceParrallelExchange
    ConstructHandshakePb → AddPackedHandshakes
    ExchangePackedHandshakes → FinalizePackedHandshakes
WarmNativeGrants → CheckNativeReadImports
  session + epoch + grants + segment imports[rail]
```

显式握手依赖非空 clientEntityId。主线兼容分支覆盖与 B089 对应的经典路径。主线另有 `client/object_cache/transport/rpc/worker_rpc_client.cpp` 的空身份入口和 `data_plane/ub_connection.cpp`，不能据此宣称所有新数据面都支持多设备。一次会话的多路径面向同一对象提供者。不同提供者需按域分别处理。整池注册只消除重复注册，不会赋予整个池的对象读取权限。直读限受信域，未授权必须拒绝。

部分 post、CQE 异常、租约失效、超时都要阻止上层消费本批。停止发新链，已发链分别排空。只有仍是同一实例、未发任何 WR 且已确认排空的重连条件才可安全刷新重试。未确认完成的地址、导入、租约与额度保持隔离，按会话恢复规则处置。GPU 完成前不得覆写 A 侧窗口；私有封页、CoW、发布、撤销与回收继续遵循[原有语义](pd-grants.md)。

## 4　这次改动如何并发

原先 `SubmitParallel` 可跨路径并发 post，但多轮共用调度和等待。旧 `SQ_PIPELINE` 限单上下文，现允许与 `RAIL_PARALLEL` 同开。`native_read_pipeline.h` 中 `PipelineConfig::Select` 检查有效扇出和预算，`RunPipelines` 分割每条路径的连续 Piece 区间、可用 SQ 与深度。每个任务独立执行提交、等待、回收和补发。`PipelineProgress` 负责取消和全批在途峰值。各自统计汇总后再决定成功。无多设备或某条路径没分到工作时，使用可行的普通调度。既有场景默认不强制启用新线程池。

```text
R=4 contexts, J=2 queues/context, T=8 posters
rank     0    1    2    3    4    5    6    7
rail     0    1    2    3    0    1    2    3
local    0    0    0    0    1    1    1    1
```

- 每条路径按字节分配，受 stripe 阈值、行宽、实际 Piece 数、Jetty 数、共享 JFC 与 SQ 额度限制。独立模式需要 `max(2,R) ≤ T ≤ min(8,R×J)`。每条路径的链深上界还受 `floor(WR_BUDGET/(R×chain))` 制约。对每 SQ 单独限制 WR 时，保留各自的链额度。设置为 4096 个 WR 不代表实际有 4096 个在途。
- B089 一个上下文的发送队列共用完成资源和轮询线程，按队列、JFC 及配置中的额度取小。主线兼容路径有发送池借用，实际队列使用需核对。两版同测异常与信用归还，不能直接套一个版本的硬件曲线。
- TBB 继续负责通用调度。对于固定繁忙的大批，`native_read_executor.h` 提供可选进程内常驻线程，按 rank 指定 CPU，使用短时自旋后休眠。要求显式区分签发核和轮询核。池被占用、参与路径或任务数变化等不能满足固定映射时走通用路径。固定核上线前需看到 `dedicated=1`，并扣除空转 CPU。短批先测 `SERIAL_MAX_PIECES`，避免为几个 WR 唤醒全部线程。
- 诊断记录每批实际路径、软件并发 post 峰值、已占用 WR 及各 SQ 首发、断供、收尾。`bw12_routes.py` 将日志逐批关联 SDK 的 WR、post、完成、每路字节及 RPC 数。所有 SQ 活跃包络取交集，再减各 SQ 的空档总和得到保守软件下界。它不能测出硬件队列实时水位或物理线速。最终成绩关闭 trace。

## 5　优化目标和验证

4×64 个独立 C4 缺行共 149,504 B。仅按 55.64 与 110.65 GB/s 换算，数据传输项约 2.69 和 1.35 µs。8192 行 4,784,128 B 则为 85.98 和 43.24 µs。两者均忽略固定开销和队列建立时间。小批优先验少分配、单次调用、串行阈值和 GPU 就绪 p99，大批再追求多路径吞吐。若 GPU 接口仍为 PCIe 4.0 ×8，单向编码后理论约 15.75 GB/s，另有协议和算子开销。加速 H2H 可为并发腾出时间，不能据此承诺同倍数的设备端收益。

分别记录框架缺行计划、SDK 索引与租约、排队、首发、并发投递、最后 CQE、CPU 唤醒、H2D、attention 及封页。重叠区间取并集，保留关键路径的 p50/p99。用固定总 SQ、CPU、在途额的 1/2/4 上下文比较，再固定每路配置扩展总额。配套 [裸 READ](bw12-raw.md)、[电侧](bw12-electric.md)和[光侧](bw12-optical.md)覆盖了吞吐、总 CPU、真实框架以及故障验收。

### 开发机自检记录

- 两版在有限 CPU 上分别执行 `python3 -B -m unittest discover -p 'test_*.py'`（目录 `docs/compat/pd-snapshot`，配置相应 SDK、lab 脚本路径和 mock 裸探针），各 228 通过。`python3 -B -m unittest onload_tests.test_c4_storage onload_tests.test_native_reads` 各 22 项，含 CUDA 跳过项。
- 真实 C++ 行计划和 Python 接口用 `DS_NATIVE_READ_C4_PLANES=0或1 python3 -B verify_c4_layout.py <DS目录> --binding-dir <配套rows_memory目录>` 执行，核实两版扩展均实际导出 Pair 入口。两版 × 两种平面设置 × Client/Worker × 四布局共 32 组。额外用正式 plan 命令复核 4 种 R/J/T 组合的 20 个 1024 窗计划，capacity 预览为 10,737,418,240 B 源数据，每批一次调用。行计划测试覆盖双列 int32/int64、三列一致性、拒绝无效数组、重复行、内容与窗口回收。
- C++17 定向编译执行 `native_read_plan_test` 相关组 B089 88、主线 81，`native_read_session_test` 等每版 42 项（真实 TBB、模拟传输），`native_read_executor_test` 每版 3 项重复 20 轮。单核、双核调度及失败路径另重复 100 轮。`fast_transport_manager_wrapper.cpp` 两版分别启用和关闭 URMA 作 `-fsyntax-only` 编译。未全量构建 DS、未在开发机运行真实网卡、NPU、GPU 或 384 核并行构建。
- `python3 -B audit_kvaf_950dt.py "$KVAF_950DT_LOG" --out "$NEW_CSV"` 后与归档 CSV 逐字节一致。现场结果另行验收，保留不生效和退化配置。
