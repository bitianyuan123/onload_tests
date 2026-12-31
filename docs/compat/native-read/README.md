# NR 基线的版本、证据与复现方法

**BW31**　[BW26 两站复算、历史对照及本地验证](bw31-analysis.md) · [四驻留与混合曲线](bw31-results.svg) · [逐例 CSV](bw31-results.csv) · [现场任务](bw31-field.md) · [多窗口提交](../pd-snapshot/bw31-issue.md) · [Runtime](../pd-snapshot/bw31-runtime.md) · [系统观测](../pd-snapshot/bw31-observe.md)

**BW30**　[请求交接、读取、写入和释放的 CPU 分析](bw30-analysis.md) · [配对图](bw30-local.svg) · [双站现场任务](bw30-field.md) · [P/D](../pd-snapshot/bw30-life.md) · [Runtime](../pd-snapshot/bw30-runtime.md) · [新行写入](../pd-snapshot/bw30-write.md)

**BW29**　[SHM 上的 futex、调度与 CPU 成本](bw29-analysis.md) · [逐轮图](bw29-local.svg) · [复测步骤](bw29-field.md) · [BPF](../pd-snapshot/bw29-bpf.md) · [ftrace](../pd-snapshot/bw29-sched.md)

**BW28**　[两站证据、瓶颈与优化](bw28-analysis.md) · [光站配对图](bw28-optical.svg) · [本地验证](bw28-local.json) · [双站接续任务](bw28-field.md) · [通知控制](../pd-snapshot/bw28-notify.md) · [同步栈采集](../pd-snapshot/bw28-sync.md)

**BW27**　[批量读取的耗时和 CPU 分析](bw27-diagnosis.md) · [双站采样、反证实验与复验](bw27-field.md) · [本地验证数据](bw27-local.json)

**BW26**　[设计与开发机验证](bw26-design.md) · [光站 indexed READ](bw26-optical.md) · [电站 Runtime](bw26-electric.md) · [共同准备](bw26-field.md) · [缺行回放](bw26-shape.md) · [真实容量限制](bw26-capacity.md) · [系统诊断](bw26-topdown.md)

**BW25 电站和光站**　[融合设计与本地验证](bw25-design.md) · [本机 SHM 数据](bw25-shm.json) · [电站 Runtime 与容量](bw25-electric.md) · [光站 SDK 与 URMA](bw25-optical.md) · [系统分析](bw25-topdown.md)

**BW24 光站**　[设计与本地回放](bw24-design.md) · [光组网完整任务](bw24-optical.md) · [自顶向下的性能分析](bw24-topdown.md)

**BW23 历史基线**　[设计、BW22 证据与本机结果](bw23-design.md) · [共同准备与迭代](bw23-field.md) · [电站](bw23-electric.md) · [光站](bw23-optical.md) · [裸读与系统观测](bw23-system.md)

**BW22 历史基线**　[停止 BW18.1 与 SDK 验收](bw22-field.md) · [迭代与归档](bw22-iteration.md) · [电站 Runtime 和最终对比](bw22-electric.md) · [光站多设备和大工作集](bw22-optical.md)

以下版本保留用于追溯。现场按 BW23 给出的章节复用工具，无需顺序重跑旧任务。

**BW21 CPU 优化**　[源码对照与分段结果](bw21-software.md) · [版本和复验](bw21-verification.md) · [电站和光站接续任务](bw21-field.md)

**BW20 接续 BW18.1**　[阶段结论与设计](bw20-design.md) · [物理索引](bw20-index.md) · [版本与本地验证](bw20-verification.md) · [电站 SDK 与真实 Runtime](bw20-electric.md) · [光站裸读](bw20-optical.md)

**BW19 接续 BW18.1**　[两站性能和源码分析](bw19-design.md) · [光侧试次](bw19-optical-audit.md) · [CPU 回放](bw19-cpu.csv) · [双端规程](bw19-field.md) · [电站 B089](bw19-electric.md) · [光站裸读](bw19-optical.md)

**BW18.1 电组网**　[构建缓存和并发](bw18-build.md) · [应用清单与验收](bw18-app-check.md) · [D/A/B CPU](bw18-cpu.md) · [持续 decode 与故障](bw18-flow.md)

**BW18 接续 BW17**　[下一轮计划](bw18-next.md) · [结论判据与研发设计](bw18-design.md) · [现场证据复核](bw18-audit.md) · [UMMU 映射](bw18-mapping.md) · [整池与 NUMA](bw18-pool.md) · [共同验收](bw18-field.md) · [光站](bw18-optical.md) · [电站](bw18-electric.md) · [应用分段](bw18-application.md)

**BW17 接续 BW15**　[带宽、页表与 SDK 设计](bw17-design.md) · [CPU 计划实测](bw17-rows.md) · [双端规程](bw17-field.md) · [TLB 与大页采集](bw17-observe.md) · [电侧 B089](bw17-electric.md) · [光侧多设备](bw17-optical.md)

**BW16 复核 BW12 与分阶段复测**　[数据、源码和本地实验](bw16-design.md) · [逐项复算](bw16-audit.csv) · [行排序](bw16-host-rows.csv) · [双端操作](bw16-field.md) · [电侧 B089 单批诊断](bw16-electric.md) · [光侧单进程长测](bw16-optical.md)

光侧 BW15 的 `stage=arguments` 先用 [82501c0](bw15-field.md) 双端重建，从 166001 开始。电侧已经过 checked 且实参正确的旧版继续执行。本轮完成 BW15 后直接使用 BW17，BW16 作为复核资料。

**BW15 先确认小包持续带宽**　[结论与实验设计](bw15-design.md) · [独占 SQ 全环预填和 WRID 复用](bw15-sq.md) · [KVAF 源码与实测](bw15-kvaf.md) · [队列、CTP、SGE 和完成顺序](bw15-umdk.md) · [双端执行](bw15-field.md) · [电组网](bw15-electric.md) · [光组网](bw15-optical.md)

**BW14 裸 URMA 与 SDK 逐层对照**　[设计与计时](bw14-design.md) · [执行与验收](bw14-common.md) · [电组网 DS 定位](bw14-electric.md) · [光组网单进程多设备](bw14-optical.md) · [双端 NUMA 与 UMMU](bw14-memory.md)

**BW13 发送完成队列与通知**　[双环境复核](bw13-results.md) · [设计与验证](bw13-design.md) · [保序与故障](bw13-ordering.md) · [执行协议](bw13-common.md) · [电组网](bw13-electric.md) · [光组网](bw13-optical.md) · [裸传输](bw13-raw.md) · [单会话](bw13-session.md)

**BW12 单 Worker 多设备 READ**　[架构与结果](bw12-design.md) · [950DT 参数复核](bw12-kvaf.md) · [编译复用](bw12-build.md) · [执行协议](bw12-common.md) · [电侧](bw12-electric.md) · [光侧](bw12-optical.md) · [裸传输](bw12-raw.md) · [单会话验收](bw12-session.md)

**BW11 单边 READ**　[BW9 双环境复核](bw11-results.md) · [设计与验证](bw11-design.md) · [执行协议](bw11-common.md) · [电侧 DS](bw11-electric.md) · [光侧并发](bw11-optical.md) · [UMMU 与逐口计数](bw11-counters.md)

**BW10 预绑定单边 READ**　[KVAF 调度与队列设计](bw10-design.md) · [共同执行协议](bw10-common.md) · [电组网任务](bw10-electric.md) · [光组网任务](bw10-optical.md)

[电组网 BW8 复核](bw9-results.md) · [BW9 实现](bw9-design.md) · [两套环境共同协议](bw9-common.md) · [电组网任务](bw9-electric.md) · [光组网任务](bw9-optical.md)

[BW8 四口与 WQE 对照](bw8-design.md) · [端口校准](bw8-ports.md) · [隔离 provider](bw8-provider.md) · [现场任务 2I](field.md)

[BW7 设计与本地验证](bw7-design.md) · [KVAF 对照及原始记录](bw7-kvaf.md) · [前轮任务 2H](field.md)

[BW5 归档及口径复核](bw5-results.md) · [BW6 持续发流和 READ 争用](bw6-design.md) · [前轮现场指南 2G](field.md) · [数据复算](audit_bw5.py) · [原生](bw5-raw.csv) · [DS](bw5-summary.csv)

[BW4 归档与复算](bw4-results.md) · [BW5 测量和队列设计](bw5-design.md) · [UMDK 与硬件归因](bw5-provider.md) · [历史配置 2F](field.md)

[BW2 结果复核](bw2-results.md) · [BW4 计划优化与验证](bw4-plan.md) · [现场执行第 2E 节](field.md)

[BW3 设计和开发机结果](bw-streams.md) · [KVAF 实测](bw-kvaf-evidence.md) · [hisparse-host 证据复核](bw-host-evidence.md) · [四口复验](bw-four-ports.md) · [现场执行第 2D 节](field.md)

[双机实测复算](bw-review.md) · [多口 READ 设计](bw-control.md) · [硬件拓扑和物理口采样](bw-topology.md) · [链尾通知源码与隔离实验](bw-order-audit.md) · [对照实验 2C](field.md)

[单批多 Jetty 调度与并发提交](pd-jetty.md) · [KVAF 源码、远端 FE 与 1 GiB 大页](kvaf-jetty.md) · [多队列对照 2J](field.md)

[高并发读取与带宽](pd-bandwidth.md) · [原生 WRITE 与 UMDK 实现对照](native-write-reference.md) · [B089 单口、bonding、多口和远端 WRITE 验证](field.md)

[双机实测、C4 写读成本和完成事件](pd-c0ae-results.md) · [上轮常驻索引、长尾与 C4 设计](pd-512-results.md) · [早期流水实测](pd-adaptive-results.md) · [B089 复测步骤](field.md)

[常驻页表与切片授权](pd-index.md) · [原生行计划与批量读取](pd-rows.md) · [单线程 decode 与自适应 READ](pd-adaptive.md) · [源码逐行对照](source-walk.html) · [源码 Markdown](source-walk.md) · [架构离线版](index.html) · [版本检出](checkout.sh) · [配对矩阵](run_matrix.py) · [现场执行指南](field.md)

**结论**　新请求用 prompt 查连续前缀，活动请求由框架页表管理。普通路径不能按 `rid` 从 DS 恢复全部私有历史。每步都要判断 HBM 驻留，只有真实缺行才需要查源页。页表和读授权在本地命中时，代理模式每个实际读取批仍要请求 A Worker。直读模式可在推理进程内发起 READ。写入、前缀保留、轮换和回收各有自己的控制操作。

**证据范围**　NR 已返回 B089 现场结果，详见[现场复核](pd-results.md)。本页下表版本仅用于解读原始实验。当前分支请从[多请求读取与封页并发](pd-concurrency.md)、[私有创建确认与写回](pd-write.md)、[HSP4、请求租约与 Extent](pd-extents.md)、[物理授权与封页](pd-grants.md)、[页表交接](pd-runtime.md)和[B089 并发测试与现场指令](field.md)开始。`checkout.sh` 仅检出本轮 B089 配套代码。复现旧版请使用表中的精确提交。

## 正文阅读顺序

| 顺序 | 章节 | 追踪的内容 |
|---|---|---|
| 1 | [4+1 架构视图](design.md) | 类与职责、进程边界、开发依赖、部署、请求场景 |
| 2 | [vLLM 请求与 128 步 decode](request-128.md) | 从请求必须具备的状态开始，按同一个例子对齐配置、数据结构、字段、调用链、RPC 和真实 CPU 观测 |
| 3 | [P/D 分离](pd-handoff.md) | 原生组件边界、公开前缀与私有后缀交付的差别、拟议接口和验收 |
| 4 | [元数据、索引与副本](catalog.md) | 从新请求、已算长度和连续前缀开始，区分本地请求页表、共享清单与交接快照，再查对象位置和物理授权 |
| 5 | [一批 top-k 的数据寻址](topk.md) | 从 GPU 驻留索引、缺行对到紧凑字节区间、A 端窗口、目标槽与 attention 的输入 |
| 6 | [一次请求的多轮 decode](decode.md) | 连续前缀、首次与后续 READ、RPC 接收栈、写回换代与释放。逐分支列出访问的表和实际调用条件 |

## 实测记录与源码附录

- [八步 CPU 回放](walkthrough.md)逐行核对两个请求、两个框架的页号、位移、目标摘要和字节。查看[逐行记录](row-evidence.csv)、[逐次合批](scope-evidence.csv)、[逐步汇总](decode-evidence.csv)及[重叠请求的元数据观测](prefix-evidence.csv)。
- [历史现场性能](performance.md)分开比较稳态、全生命周期和分段时延。[现场验证指南](field.md)仅用于本轮 B089。
- [推理框架](framework.md) · [对象键、快照与租约](metadata.md) · [准入与普通 Get](prefix-rpc.md) · [Master 与 Worker](directory.md) · [内存布局与传输](transport.md) · [写入、引用与回收](write-rpc.md) · [架构改动与配置](implementation.md)

### 当前需要优先验证的三个边界

1. **提交成功与读位置**　跨 Worker 的 NX 冲突行为在 B089 与主线不同。用目录、目标 Worker 本地持有情况和实际读回内容共同判断。
2. **目录缺失与路由失败**　准入检查在 B089 使用 `QuerySize`，主线内存对象使用 `Exist`。两版不能只对比 `QuerySize` 的计数。路由失败与缺页需分开验证。
3. **释放与在途访问**　逻辑引用、物理授权、接收窗口及 CUDA 映射分别释放。失败后仅有超时不能证明 DMA 已经结束。整池导入只适用于获准的专用信任域。


## 版本和依赖

下表固定 NR 旧版运行代码。主线仅用于开发机复核。当前 P/D 提交、验证范围和验收指标见[本轮结果](pd-results.md)。

| 仓库 | 分支 | 固定提交 | 运行职责 |
|---|---|---|---|
| [DataSystem B089](https://github.com/bitianyuan123/yuanrong-datasystem/commit/2833f598de7e4de6fceca2dea36b7fc487af9259) | `codex/hisparse-native-read-b089` | `2833f598de7e4de6fceca2dea36b7fc487af9259` | 从已验收 B089 派生，SDK/Worker 和 URMA |
| [DataSystem 主线](https://github.com/bitianyuan123/yuanrong-datasystem/commit/27b504399e37dd788a9b580ed12797e9794f0af2) | `codex/hisparse-native-read-mainline` | `27b504399e37dd788a9b580ed12797e9794f0af2` | 合入上游 `d880fd19a`，保留主线拓扑和传输准入 |
| [vLLM](https://github.com/bitianyuan123/vllm/commit/2aa0802ddf40ea3012a9863095dcdfa3c8cea907) | `codex/hisparse-native-read` | `2aa0802ddf40ea3012a9863095dcdfa3c8cea907` | 引擎级 source provider、映射、镜像和排空 |
| [SGLang](https://github.com/bitianyuan123/sglang/commit/d520d156edc6d172aed9dba8a5d356c459d8d811) | `codex/hisparse-native-read` | `d520d156edc6d172aed9dba8a5d356c459d8d811` | 协调器工厂与请求级页源 |
| [hisparse-lab](https://gitcode.com/m0_55516326/hisparse-lab) | `codex/hisparse-native-read` | `73a1a4836210e265cac4cacbdb3c1d0c14d2c05a` | 轨迹、协议探针、页适配器回放、校验和比较 |
| [onload_tests](https://github.com/bitianyuan123/onload_tests/tree/codex/hisparse-native-read) | `codex/hisparse-native-read` | [93a38cbe3195f072225a81dc834e054d490c72aa](https://github.com/bitianyuan123/onload_tests/tree/93a38cbe3195f072225a81dc834e054d490c72aa) | `hisparse_onload` 运行库、共享 CUDA 算子、验证指南 |

依赖顺序为配套 DS → 运行库 → 任一框架。Lab 是最外层测试依赖。普通部署不需要安装 Lab，也不需要启动独立的授权或投递进程。原始工作树与验收分支保持不动。现场按[操作步骤](field.md)开始。

### 源码入口

- 框架的实际读写入口为 [vLLM SourceLayer](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_source.py) 和 [SGLang DataSystemPageSource](https://github.com/bitianyuan123/sglang/blob/d520d156edc6d172aed9dba8a5d356c459d8d811/python/sglang/srt/managers/hisparse_page_source.py)。共享实现从 [PageTransfer](https://github.com/bitianyuan123/onload_tests/blob/93a38cbe3195f072225a81dc834e054d490c72aa/hisparse_onload/bridge.py#L276) 进入。
- B089 从 [HiSparseStore](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1946) 进入 [ObjectClientImpl](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3109)。对照 [B089 代理](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L286) 与 [主线代理](https://github.com/bitianyuan123/yuanrong-datasystem/blob/27b504399e37dd788a9b580ed12797e9794f0af2/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L492)。
- 各章提供文件、方法、关键调用顺序和行号。时序图是源码控制流，省去与该分支无关的日志和重试分支。实测表另列执行条件、采样边界和分母。无需联网即可阅读。

## 已完成的验证

各组测试覆盖存在交集，不相加为一个总数。

| 范围 | 结果 | 能证明的内容 |
|---|---|---|
| 两版 DS 生成代码与编译 | 每版重新生成 protobuf 和 RPC 接口。使用 ARM64 交叉工具链、URMA 头文件，分别生成 8 个关键翻译单元的目标文件 | `client_worker_base_api`、`client_worker_common_api`、`object_client_impl`、`worker_oc_service_get_impl`、`worker_worker_oc_service_impl`、`fast_transport_manager_wrapper`、`urma_manager`、`pybind_register_kv`。另检查禁用 URMA 的关键路径。未链接整套 Worker 和 wheel |
| C++ 会话测试 | 每版 8 项通过 | 1 B 共享内存边界、授权窗口、身份隔离、精确读取和复用、越界、未知完成隔离、短结果、proto 往返 |
| C++ READ 计划 | 每版 6 项通过，另做 ASan/UBSan | 合并、分片、单路错误、完成顺序、预算和边界。硬件行为以现场为准 |
| 两进程 URMA mock | 两版代理与直读均通过，多次复跑通过 | 128 个离散区间、16,384 B、4 次链式提交、128 次完成。另验首次缺连接和第 33 个 WR 缺段时零投递，刷新后读取 576+8 B。进程间控制用测试 socket，未启动真实 DS RPC 服务。主线包含回环测试，B089 借用开发机临时 mock 适配层 |
| Python SDK | B089 133 项、主线 132 项通过。KVClient 各 14 项通过 | 数据格式与配置边界、读会话、视图释放和模拟绑定。主线源码测试使用构建生成模块的临时占位 |
| 共享运行库 | 两版各 136 项，126 通过、10 跳过。提取区间缓存并调整写基页依赖后，各重跑 86 项，81 通过、5 跳过 | 端点选择、映射生命周期、跨请求合批、区间差集、CPU 读写与历史测试兼容 |
| 算子 | CPU CTest 1/1，索引扩展 CPU 2 项通过，2 项 CUDA 跳过 | CUDA 12.8 sm_89 离线编译链接，开发机用临时兼容头解决宿主 glibc 声明冲突。未运行 GPU |
| vLLM | 110 通过、2 个预期失败 | 以 CPU 平台分组执行外部源、图策略、索引、连接器单测。ruff、格式与拼写检查通过，ty 全量检查限时未完成 |
| SGLang | 54 通过、1 跳过 | 页源、协调、发布和失败清理 CPU 测试 |
| Lab | 每版 DS 各 8 项通过 | 含真实页适配器、模拟存储端点、异常拒绝、1 B 探针和 260 步双框架逐步摘要一致。没有真实注意力计算 |
| [八步逐项复核](walkthrough.md) | 每版 8 组 × 8 步，CSV 逐字节相同 | 真实页适配器与 SDK，最后一跳为模拟端点。见[观测记录](decode-evidence.csv)与[复现脚本](capture_cpu.py) |
| [P/D 请求逻辑页表](pd-handoff.md) | 两版 SDK 各 10 项交接测试和 128 次区间读 | [脚本](capture_pd_snapshot.py)和[记录](pd-snapshot-evidence.json)检查公共与私有引用、领取竞争、ACK 和回收。内存替身，无跨机 RPC |
| [公共前缀到私有追加](import-128.csv) | 两版 SDK 和两种模式，128 步结果完全一致 | [脚本](capture_import.py)检查公共导入、私有隔离、无效行、地址、字节、换页与清理。无真实 P/D |
| [单请求 top-k 回放](decode-128.csv) | 4 组各 128 步 | [脚本](capture_128.py)交替两组 HS-023 选择，核对补行和写旧页的不同读开销 |
| [请求准入](admission-evidence.csv) | 两版各 10 个用例 | [复现脚本](capture_admission.py)调用 vLLM 的请求、联合前缀匹配和导入计划逻辑，固定本地已算长度和块号，存储端为模拟实现 |
| [重叠请求计数](prefix-evidence.csv) | 两版各 2 个清单预算，每组跟踪 8 个阶段 | [复现脚本](capture_prefix.py)核对共享角色、活跃清单、逻辑持有与在途读复用 |
| 控制脚本 | 3 项通过，检出脚本在五个配套仓库核验通过 | 临时配置隔离、顺序轮换、准入限制和停止条件 |

## NR 基线开发机复测入口

在分别准备好依赖的隔离环境运行。固定 CPU 线程数，C++ 单任务编译。生产部署使用构建出的 SDK，源码测试才替换设备端点。两版 DS 的仓库上下文元数据校验分别通过 19 和 16 个文件。

```bash
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
cd "$ONLOAD"
python docs/compat/native-read/test_matrix.py
cmake -S hisparse_onload/native -B "$BUILD" -DCMAKE_BUILD_TYPE=Release -DHISPARSE_WITH_INDEXER=ON
cmake --build "$BUILD" --parallel 1
ctest --test-dir "$BUILD" --output-on-failure
export PYTHONPATH="$BUILD:$VLLM:$SGLANG/python:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
python -m unittest onload_tests.test_native_reads onload_tests.test_indexer_queue \
  onload_tests.test_lab_rpc onload_tests.test_lab_leases onload_tests.test_scoped_reads
export LAB DS_B089 DS_MAIN
python docs/compat/native-read/capture_admission.py > /tmp/hisparse-admission.csv
diff -u docs/compat/native-read/admission-evidence.csv /tmp/hisparse-admission.csv
cd "$LAB"
for sdk in "$DS_B089" "$DS_MAIN"; do
  HS_NATIVE_SDK="$sdk" python -m unittest discover -s tests -p 'test_native_read*.py'
done
cd "$SGLANG"
python test/manual/mem_cache/test_hisparse_datasystem_cpu.py
cd "$VLLM"
python -m pytest -q --noconftest tests/v1/kv_connector/unit/test_hisparse_{external_source,graph_policy,indexer,connector}.py \
  -k 'not test_residency_updates_persist_by_state_row and not test_external_prefix_rejects_lazy_mirror_on_startup'
VLLM_TARGET_DEVICE=cpu python -m pytest -q --noconftest tests/v1/kv_connector/unit/test_hisparse_connector.py \
  -k 'test_residency_updates_persist_by_state_row or test_external_prefix_rejects_lazy_mirror_on_startup'
```

DS 端在对应版本构建环境执行 `tests/python/test_hisparse.py`、`tests/python/test_kv_cache_client.py` 的适用测试，编译 `tests/ut/worker/object_cache/native_read_session_test.cpp` 和 `tests/ut/common/rdma/native_read_plan_test.cpp`。主线另有 `tests/ut/common/rdma/urma_packed_loopback_test.cpp`。测试名称中的 mock 只说明软件行为。SDK 的 `supports_native_reads()` 仅证明本地接口存在，必须通过现场探针证明远端执行。

## 更新离线文档

以本目录各章 Markdown 和逐步 CSV 为源。安装 Python 的 `markdown-it-py`、`lxml`，以及 Node.js 的 `playwright` 和 Chromium。在本目录执行 `python3 build_book.py`，脚本使用仓库内的 `docs/_shared/js/mermaid.min.js`，生成不依赖外部资源的 `index.html` 以及可独立阅读的 `pd-runtime.html`、`pd-results.html`、`field.html`、`request-128.html` 和 `pd-handoff.html`。可通过 `NODE`、`PLAYWRIGHT_MODULE` 和 `CHROME` 指定已有工具路径。阅读 HTML 无需安装上述工具。

## 源码与运行时对象逐项复核

[源码阅读器](source-walk.html) 内嵌按固定提交抽取的源文件、分段代码和 128 步 CSV。可以按函数查询，在片段处打开完整源码。纯文本见 [Markdown](source-walk.md)。关注真实调用顺序时，先查 `source-instance.json` 中的 `scheduler_match`、`worker_load` 和 `first_gather`。这三项分别记录调度侧匹配、执行侧导入和首批真实缺行的函数进入次序。示例只对 CPU 回放采集了调用轨迹。客户端 RPC、Worker 与 CUDA 的执行情况通过对应版本源码分析。

在 `capture_import.py` 所用环境中运行 `python capture_chain.py > /tmp/source-instance.json`。采集脚本检查清单、绑定、紧凑偏移和目标字节。`source-slices.csv` 记录各段的位置和 SHA-256，摘要输入为原始行按换行符连接后编码为 UTF-8，不额外追加文件末尾换行。

重建阅读器需安装 `markdown-it-py`、`lxml`、`Pygments`，沿用架构文档的 Playwright 与 Chromium 配置。`source-parts/` 为构建输入。令 `HISPARSE_SOURCE_WORKSPACE` 指向同时含 `vllm`、`onload_tests`、`ds-b089`、`ds-mainline` 四个目录的工作区，在本目录运行 `python build_source.py`。脚本会比较 Git 固定版本与工作树目标源码，校验各段的行号和字节，再生成 HTML 和 Markdown。
