# HiSparse on DataSystem 设计文档

**R9 P/D 分离**　[v15 现场复核](compat/r9-v15-review.md) · [请求页表](compat/r9-pd-design.md) · [大请求准入](compat/r9-pd-scale.md) · [同层私有分区](compat/r9-pd-extent.md) · [接续现场任务，仅 B089](compat/r9-pd-field.md)

**R9 v15 B 端原池零拷贝**　[设计和 API](compat/r9-v15-design.md) · [现场任务](compat/r9-v15-field.md) · [CPU 计数](compat/r9-v15-cpu.jsonl)

**R9 v14 Worker 授权与 Client READ**　[设计和 API](compat/r9-v14-design.md) · [现场任务](compat/r9-v14-field.md) · [CPU 计数](compat/r9-v14-cpu.jsonl)

**R9 v13 DataSystem 原生读租约**　[设计与边界](compat/r9-v13-design.md) · [上游侵入面和演进](compat/r9-upstream-boundaries.md) · [现场任务](compat/r9-v13-field.md)

**R9 v12 私有追加与异步封存**　[历史现场任务](compat/r9-v12-field.md) · [架构与本地回归](compat/r9-v12-design.md) · [v11 现场复核](compat/r9-v11-return.md) · [URMA 接口](compat/r9-append-urma.md) · [双版 SDK](compat/r9-append-sdk.md)

**R9 v11 写回与框架接入**　[v11 历史任务](compat/r9-v11-field.md) · [v10 归档复核](compat/r9-v10-return.md) · [实现与设计边界](compat/r9-v11-design.md) · [CPU 逐组记录](compat/r9-v11-cpu.jsonl)

**R9 v10 多请求 READ**　[v10 历史任务](compat/r9-v10-field.md) · [两条 Lab 路线的融合设计、接口和验证](compat/r9-read-fusion.md) · [CPU 逐组记录](compat/r9-read-fusion-cpu.jsonl)

**R9 v9 写回**　[上一轮现场任务](compat/r9-v9-field.md) · [逐步写入和退役](compat/r9-step-write.md) · [直通实测与长尾分析](compat/r9-v8-return.md) · [Lab V9 数据复核](compat/r9-lab-v9-evidence.md)

**R9 持续 decode**　[A 主动 READ 接入](compat/r9-private-decode-read.md) · [V8 与系统观测](compat/r9-v8-observe.md) · [实测结果和优化取舍](compat/r9-postseal.md) · [现场穿刺结论、注册和性能对照](compat/r9-bar1-read.md) · [接续 r9-seal 的现场任务](compat/r9-bar1-field.md)

**R9 写回专项**　[现场约 295 ms 的来源](compat/r9-seal-evidence.md) · [批量封页、尾页池和开发机实测](compat/r9-private-seals.md) · [现场 Agent 完整任务](compat/r9-pull-field.md)

**R9 早期现场复核**　[现场归档 a529585](compat/r9-a529585-evidence.md) · [现场补丁](compat/r9-field-fixes.md) · [动态行调度、READ 计划和封页](compat/r9-adaptive.md) · [本地复验](compat/r9-adaptive-results.md) · [现场 Agent 任务](compat/r9-pull-field.md)

[行缓存 p99 与 C++ 优化](compat/r9-row-engine.md) · [CPU 配对数据](compat/r9-row-cost.md) · [现场测试与优化](compat/r9-pull-field.md)

**R9 融合研究主线**　[分支关系、READ 与 RH2D 方案](compat/r9-pull-design.md) · [本机页与行缓存设计](compat/r9-row-design.md) · [等容量回放](compat/r9-row-history.md) · [现场 Agent 完整任务](compat/r9-pull-field.md) · [物理注册](compat/r9-pull-native.md) · [授权与退役](compat/r9-pull-control.md) · [后台缓存](compat/r9-pull-cache.md) · [开发机记录](compat/r9-pull-shm.md)

**R9 持续 decode**　[元数据、传输和 HBM 换入](compat/r9-decode-read.md) · [128 步计数](compat/r9-decode-128.jsonl) · [原有 WRITE 与 packed 手册](compat/r9-lease-field.md)

**R9 多口联调**　[原生多设备 staged 与 RH2D](compat/r9-native-rails.md) · [R5 进度和 R9 快速筛选](compat/r9-fast-field.md) · [B089 bonding 移植和多独立 UDMA](compat/r9-b089-bond.md) · [WR list、SGE 与零拷贝](compat/r9-urma-aggregation.md) · [18 组计数](compat/r9-aggregation-counts.jsonl) · [B WRITE 与 A READ 的实现和边界](compat/r9-direct-read-design.md) · [目录与取数对照](compat/r9-metadata-events.jsonl) · [历史专项任务](compat/r9-lease-field.md) · [A/B 读租约与冷读合批](compat/r9-leases.md) · [48 组实测](compat/r9-lease-results.jsonl) · [等待归因](compat/r9-lease-waits.json)

**R9 URMA 主存中转**　[外部源码与提交对照](compat/r9-lab-review.md) · [合批、缓存和本地验证](compat/r9-staged-design.md) · [92 组记录](compat/r9-staged-cpu.csv) · [历史专项任务](compat/r9-staged-field.md)

**R9 精准读取**　[根因、元数据和接口](compat/r9-exact-reads.md) · [版本与验证](compat/r9-exact-results.md) · [历史专项任务](compat/r9-exact-field.md)

**R9 独立兼容分支**　[vLLM 详细设计与接口](compat/residency-r9-design.md) · [历史专项任务](compat/residency-r9-field.md) · [开发机验证记录](compat/r9-local-results.jsonl)

**跨框架与稀疏读**　[社区接口、读放大和元数据预算](compat/hisparse-ecosystem-read-design.md) · [CPU 回放脚本](compat/read_cost_probe.py) · [134 项结果](compat/read_cost.csv)

**R8 设计正文与图册**　将 [架构与详细设计](hisparse-r8-design.html) 和 [页块与内存布局图册](hisparse-r8-layout-atlas.html) 放在同一目录，用浏览器离线阅读。两份文档可互相跳转，源码链接按提交固定。

| 阅读目的 | 入口 |
|---|---|
| 跟随一次请求 | [多步 decode 时序](hisparse-r8-design.html#walk) → [写回、提交和发布](hisparse-r8-design.html#write) → [框架实际调用点](hisparse-r8-design.html#frameworks) |
| 核对 API 和实际数据 | [字段级 IPO](hisparse-r8-design.html#fields) → [配置](hisparse-r8-design.html#config) → [算子](hisparse-r8-design.html#operators) → [地址演算](hisparse-r8-layout-atlas.html#calc) |
| 确认读放大与传输边界 | [读取粒度](hisparse-r8-design.html#policy) → [DataSystem](hisparse-r8-design.html#datasystem) → [staged 与 RH2D](hisparse-r8-design.html#transport) → [完成与失败](hisparse-r8-design.html#safety) |
| 核对验收证据 | [实现边界](hisparse-r8-design.html#evidence) · [可运行的 CPU 示例](hisparse-r8-design.html#example) · [现场验收手册](compat/residency-r8-field.md) |

**R8 现场基线**　[上游可行性、架构与开发机实测](compat/residency-r8-design.md) · [现场 agent 任务与版本](compat/residency-r8-field.md) · [框架插件配置](compat/r8-framework-upstream.md) · [vLLM 移植](compat/r8-vllm-port.md) · [DataSystem 多节点读取](compat/r8-datasystem-native.md) · [Mooncake 快照](compat/r8-mooncake.md) · [逐轮记录](compat/r8-local-results.jsonl)

整页前缀缓存优先使用框架原版工厂。逐层稀疏换入使用对应的 worker 分支。R8 的时延来自 CPU 回环及合成缺行，GPU、NPU、双机 URMA 和模型性能按现场手册单独验收。

**R7 基线**　[多区间读、公共接口与验证](compat/residency-r7-design.md) · [现场 agent 完整任务](compat/residency-r7-field.md) · [逐轮记录](compat/r7-local-results.jsonl) · [Mooncake 双模式与注册池](compat/mooncake-transports.md) · [vLLM-Ascend 与 LMCache 页交换](compat/r7-ascend-bridge.md)

**R6 基线**　[实测结论、位置提示与区间合并](compat/residency-r6-design.md) · [现场 agent 完整任务](compat/residency-r6-field.md) · [双 worker 诊断与恢复](compat/r6-worker-probe.md) · [逐轮结果](compat/r6-local-results.jsonl)

**跨后端与设备**　[Mooncake 实现和运行方法](compat/mooncake-store.md) · [vLLM、SGLang、昇腾、MemCache 与 LMCache 源码复核](compat/hisparse-ascend-survey.md) · [可执行的 KV 页契约](compat/portable-page-schema.md)

**R5 基线**　[元数据分层、只读复用与实测](compat/residency-r5-metadata.md) · [精准读取与分块校验设计、接口和验证](compat/residency-r5-sparse-design.md) · [现场 agent 完整任务](compat/residency-r5-field.md) · [R4 复核与 R5 前缀、池端合批设计](compat/residency-r4-review-and-r5.md)

**R4 基线**　[新会话先读，RH2D 环境重建与 UB 软件栈](compat/rh2d-environment.md) · [R4 现场任务](compat/residency-r4-field.md) · [优化设计、接口与验证证据](compat/residency-r4-design.md) · [现场数据留存](compat/field-archive.md)

**2026-12-16 持续 decode 与增量写回**　[R2 现场复核](compat/residency-r2-evidence.md) · [R3 设计与 CPU 验证](compat/residency-r3-incremental.md) · [R3 现场 agent 任务](compat/residency-r3-field.md)

**四种驻留场景的复测入口**　[五条路径的流程、时延与优化](hisparse-rh2d-residency.html) · [部署与物理准入](compat/rh2d-residency-field.md) · [本机文本留档](compat/field-archive.md)

同一负载覆盖全量 HBM、vLLM pinned、本机 DataSystem、远端 staged 和纯 required。混合缓存另测。现场只在本机留存脱敏文本，两端合计最多 50 个文件、每个最多 5000 行，不允许传出文件、日志或补丁。以下旧任务只作技术参考。

**2026-12-15 双机复核与工程更新**　[工程设计与性能边界](hisparse-rh2d-design.html) · [16 幅页块与地址图](hisparse-rh2d-layout-atlas.html) · [现场数据复算与瓶颈](compat/rh2d-field-analysis-20261215.md) · [补采与复测任务](compat/rh2d-next-field-20261215.md)

容量不足时先以 staged 批量读为对照。现场双注册写的是 A 端主存，required 的 GPU 直写仍需按集成路径验收。新版本加入分组写入与回收、有界并发填槽、可选池端合并调用和缓存准入对照。

staged 缓存填充可选择 SDK 整页复制或 B 直接写入 A 的双注册槽。[实现和配套版本](compat/staged-dualreg-design.md) · [持续 decode 的 p99、CPU 对照及现场 agent prompt](compat/staged-dualreg-field.md)

针对连续 decode 的本地缓存，请读[冷热判定、三级读路径、实测和现场矩阵](compat/hisparse-host-cache.md)。

[历史专项参考，准入命令、参数矩阵、容量曲线与流式请求](compat/rh2d-campaign.md)。现场验收先完成 B089 主存池，再在同一 RH2D 发布物比较 staged 与 required。按[现场性能定位与改动验收](compat/hisparse-performance-optimization.md)选择负载、诊断慢 token、复验证据。跨版本迁移和测量命令见[两种读路径的配对验收](compat/hisparse-route-comparison.md)。

长上下文、多个 decode 步及 A 主存受限时，使用[业务负载回放](compat/hisparse-workload-replay.md)和[同轨迹的本地、staged 与 required 容量对照](compat/hisparse-capacity-field.md)。

使用固定的 openEuler SP3、UMDK B089、4090 D / 570.144 环境时，实测人员可直接使用[双机测试 agent 任务](compat/field-agent-prompt.md)和[配套提交](compat/dual-sdk-tests.md#field-release)。开发者可查阅[稳定版移植设计与 API](compat/datasystem-b089.md)、[CUDA 12.8 算子验证](compat/cuda-570.md)和[双版本 SDK 回归](compat/dual-sdk-tests.md)。

## 阶段一设计与历史依据

[早期全景视图](hisparse-onload-on-datasystem-架构与场景图册.html)和[目标架构与模块协作](hisparse-onload-on-datasystem-设计总览.md)保留原始设计取舍。当前接口与分支状态以 R8 正文和配套版本说明为准。

已实现的框架入口、SDK 与算子构建方式，以及两台 URMA 主机加一张 4090D 的合成 KV 功能和性能测试，见[阶段一实现与双机验收](hisparse-阶段一开发与双机测试.md)。

准备向 DataSystem、vLLM 或 SGLang 提交改动时，可从[三方必须满足的发布条件](hisparse-onload-on-datasystem-详细设计.md#upstream-publication)开始。该节说明谁决定公共页的胜者、请求何时必须保留自己的 KV，以及两个实例如何在没有 GPU 的机器上验证并发行为。[竞争与分块 prefill 验收](hisparse-阶段一开发与双机测试.md#framework-publish-review)

## 沿一次请求阅读

1. **第一个请求产生了哪些可共享数据？** 读 prefill 时序，找到设备写完、池内提交、共享清单发布三个时刻。第二个请求能跳过多少 token，还取决于连续页及模型所需的 indexer 等状态能否恢复。[写回与复用](hisparse-onload-on-datasystem-详细设计.md#publish-reuse)
2. **第二个请求怎样取回本层选中的一行？** 从请求位置跟到对象版本、本地窗口、GPU 热槽，最后看 attention 实际使用的下标。用“两页、一个窗口”的样例核对重复选择和等待时机。[一行 KV 的坐标](hisparse-onload-on-datasystem-设计总览.md#coordinates) · [decode 时序](hisparse-onload-on-datasystem-详细设计.md#sparse-onload) · [CPU 演示及命令](hisparse-onload-on-datasystem-阶段一并行任务清单.md#cpu-example)
3. **谁保存新生成的 KV，取消或重启后还能找回什么？** decode 尾页属于当前请求。交接要确认写权和有效长度，故障恢复要核对每个必需分片和清单的收据。[尾页与实例交接](hisparse-onload-on-datasystem-详细设计.md#private-handoff) · [故障与恢复](hisparse-onload-on-datasystem-详细设计.md#faults)

## 按开发职责阅读

三方以[跨模块 API、版本与完成条件](hisparse-onload-on-datasystem-详细设计.md#contracts)对接。下表从实际改动进入各模块。

| 我负责的改动 | 实现细节 | 可以先独立交付什么 |
|---|---|---|
| 推理框架 | [vLLM 后端、host 源池和 connector](hisparse-onload-on-datasystem-推理框架改造.md#framework-vllm) · [SGLang coordinator、HiCache 和 PD](hisparse-onload-on-datasystem-推理框架改造.md#framework-sglang) | [用模拟目录和延迟事件验证准入、驻留与写回](hisparse-onload-on-datasystem-阶段一并行任务清单.md#framework-tasks) |
| DataSystem | [worker 与客户端的改动](hisparse-onload-on-datasystem-DataSystem改造.md#ds-changes) · [各 API 的输入、处理与输出](hisparse-onload-on-datasystem-DataSystem改造.md#ds-api) | [用合成分片验证发布、放置、租约和恢复](hisparse-onload-on-datasystem-阶段一并行任务清单.md#pool-tasks) |
| 搬运算子 | [两种搬运、两种压缩、兼容回滚和两个框架钩子](hisparse-onload-on-datasystem-算子设计.md#op-catalog) · [源码修改点](hisparse-onload-on-datasystem-算子设计.md#op-changes) | [用静态计划逐字节核对布局、目的槽与异步完成](hisparse-onload-on-datasystem-阶段一并行任务清单.md#operator-tasks) |

2026-12 的双机 URMA 主存池已完成合成 KV 验收。RH2D 的双物理成员向同一 GPU 分配写入，以及框架消费流可见性与故障恢复，仍待现场验证。[集成验收的配置与判据](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)

对接现场 RH2D provider 先读[交付物对照、两端 API 与可执行测试 prompt](compat/rh2d-provider-field.md)。控制开关与多口诊断见 [RH2D 现场接续任务](compat/rh2d-field-20261213.md)。

## 设计依据

- **实现及验证多 UDMA 换入。** [多连接 RH2D 后端](hisparse-rh2d-multirail.md)给出分片与 SGE 合并、乱序 CQE、各分支及设备接入条件。[双机现场任务和测试脚本](compat/rh2d-multirail-field.md)依次对照写主存、写 GPU 与稀疏 attention。
- **评估远端 DRAM 直达 GPU 热槽。** [RH2D 设计、分支清单与验收](hisparse-rh2d.md)记录现场证据、两版 SDK 的能力边界、共享读路径的选路和双机通过条件。
- **比较已提交的实现。** [两套阶段一实现的源码对照](hisparse-onload-on-datasystem-实现对照.md)核对 vLLM 连续前缀导入、SGLang 精确换入、现场版对象键，以及上游提交前需要修复和实测的项目。
- **审查本次取舍。** [源码基线与决策](hisparse-onload-on-datasystem-现状盘点与决策记录.md) · [第二版独立设计的采纳与修正](hisparse-onload-on-datasystem-独立方案交叉审视.md)
- **追索原生实现。** [KV cache 六层模型](llm-kvcache-architecture.html#s14) · [vLLM 源码分析](vllm-hisparse-深度代码分析报告.md) · [SGLang 源码分析](sglang-hisparse-深度代码分析报告.md) · [算子差异](hisparse-算子差异分析.md) · [算子解耦](hisparse-算子归一与解耦设计.md)
- **评估后续硬件。** [四阶段适用范围](hisparse-onload-on-datasystem-设计总览.md#phases) · [GPU/UB 直通验证设计](gpu_ub_puncture_design.md) · [BoostKit](../kvaf_boostkit/README.md) · [SAC 的 CXL 实验](../paper_research/papers/arxiv/2026/sac-cxl-sparse-attention-kv/paper.pdf)
