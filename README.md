# HiSparse on DataSystem

**BW13 发送完成队列与通知**　[双环境复核](docs/compat/native-read/bw13-results.md) · [设计与验证](docs/compat/native-read/bw13-design.md) · [保序与故障](docs/compat/native-read/bw13-ordering.md) · [执行协议](docs/compat/native-read/bw13-common.md) · [电组网](docs/compat/native-read/bw13-electric.md) · [光组网](docs/compat/native-read/bw13-optical.md) · [裸传输](docs/compat/native-read/bw13-raw.md) · [单会话](docs/compat/native-read/bw13-session.md)

**BW12 单 Worker 多设备 READ**　[架构与结果](docs/compat/native-read/bw12-design.md) · [950DT 参数复核](docs/compat/native-read/bw12-kvaf.md) · [编译复用](docs/compat/native-read/bw12-build.md) · [执行协议](docs/compat/native-read/bw12-common.md) · [电侧](docs/compat/native-read/bw12-electric.md) · [光侧](docs/compat/native-read/bw12-optical.md) · [裸传输](docs/compat/native-read/bw12-raw.md) · [单会话验收](docs/compat/native-read/bw12-session.md)

**BW11 单边 READ**　[BW9 双环境复核](docs/compat/native-read/bw11-results.md) · [设计与验证](docs/compat/native-read/bw11-design.md) · [执行协议](docs/compat/native-read/bw11-common.md) · [电侧 DS](docs/compat/native-read/bw11-electric.md) · [光侧并发](docs/compat/native-read/bw11-optical.md) · [UMMU 与逐口计数](docs/compat/native-read/bw11-counters.md)

**BW10 预绑定单边 READ**　[KVAF 调度与队列设计](docs/compat/native-read/bw10-design.md) · [共同执行协议](docs/compat/native-read/bw10-common.md) · [电组网任务](docs/compat/native-read/bw10-electric.md) · [光组网任务](docs/compat/native-read/bw10-optical.md)

**持续 decode**　[常驻页表与切片授权](docs/compat/native-read/pd-index.md) · [独立设计文档](docs/compat/native-read/pd-index.html) · [主机分段与回归数据](docs/compat/native-read/pd-results.md) · [原生行计划配对实验](docs/compat/pd-snapshot/ROWS.md) · [B089 现场任务](docs/compat/native-read/field.md)

**P/D 分离与原生 READ**　[HSP4、请求租约与 Extent](docs/compat/native-read/pd-extents.md) · [独立设计文档](docs/compat/native-read/pd-extents.html) · [预绑定和封页设计](docs/compat/native-read/pd-grants.md) · [独立阅读版](docs/compat/native-read/pd-grants.html) ·　[请求页表与引用移交](docs/compat/native-read/pd-runtime.md) · [独立设计文档](docs/compat/native-read/pd-runtime.html) · [NR 现场结果与瓶颈](docs/compat/native-read/pd-results.md) · [B089 并发测试与现场指令](docs/compat/native-read/field.md) · [探针与配套版本](docs/compat/native-read/../pd-snapshot/README.md)

**NR 基线与源码索引**　[源码逐行对照](docs/compat/native-read/source-walk.html) · [源码 Markdown](docs/compat/native-read/source-walk.md) · [离线全文](docs/compat/native-read/index.html) · [4+1 架构](docs/compat/native-read/design.md) · [vLLM 128 步](docs/compat/native-read/request-128.md) · [P/D 交接](docs/compat/native-read/pd-handoff.md) · [元数据与索引](docs/compat/native-read/catalog.md) · [批量 top-k 寻址](docs/compat/native-read/topk.md) · [多轮 decode 调用栈](docs/compat/native-read/decode.md) · [逐行回放](docs/compat/native-read/walkthrough.md) · [性能报告](docs/compat/native-read/performance.md) · [配套版本](docs/compat/native-read/README.md) · [现场指南](docs/compat/native-read/field.md)

当前分支通过 DS Worker 代理或进程内 SDK 直读。独立 owner 的启动入口已移除。下列历史任务仅用于查阅原分支。

**历史方案 · hisparse-lab V8 复核**　[现场 Agent 完整任务](docs/compat/lab-v8-next-field.md) · [V8 证据与瓶颈](docs/compat/lab-v8-review.md) · [提前 READ、C++ 线程和私有写回](docs/compat/lab-v8-next.md) · [本地验证](docs/compat/lab-v8-next-validation.json)

**历史方案 · 缺行通知与 CUDA Graph**　[设计及限制](docs/compat/lab-miss-queue.md) · [本地验证](docs/compat/lab-miss-queue-validation.json) · [现场 Agent 任务](docs/compat/lab-miss-queue-field.md)

**历史方案 · GPU 目录**　[阶段总结与 GPU 驻留设计](docs/compat/lab-v71-review.md) · [V7.1 复核数据](docs/compat/lab-archive-v71-stats.json) · [同轮计时与汇总](docs/compat/lab-fair-timing.md) · [原池跨段读取](docs/compat/lab-pool-v71.md) · [开发机验证](docs/compat/lab-v71-validation.json) · [现场 Agent 完整任务](docs/compat/lab-v71-field.md)

**历史任务 · V8 冻结测试**　[现场 Agent 提示与 HTTPS 固定版本](docs/compat/lab-v3-next-field.md) · [V3 瓶颈与优化设计](docs/compat/lab-v3-next.md) · [Lab 与 R9 源码对照](docs/compat/lab-r9-read-parity.md) · [双 Worker 与 CPU 验证](docs/compat/lab-after-v3-validation.json)

V8 保持 `d39c99e` 和原工作目录。新候选 `52b0d26` 另建工作树，默认关闭 GPU 驻留路径。

**hisparse-lab 行缓存 v8**　[慢步归因、合并换入与冷热重叠](docs/compat/lab-row-tail-v8.md) · [配对回放与慢步证据](docs/compat/lab-row-v8-validation.json)

**hisparse-lab 动态行缓存 v7**　[本机成本与动态选择](docs/compat/lab-row-auto-v7.md) · [配对与双 Worker 验证](docs/compat/lab-row-v7-validation.json) · [现场任务与多轮优化，HTTPS](docs/compat/lab-row-cache-field-v7.md)

**hisparse-lab 行缓存 v6**　[设计与性能边界](docs/compat/lab-row-cache-v6.md) · [CPU 和双 Worker 验证](docs/compat/lab-row-v6-validation.json) · [现场验收与多轮优化](docs/compat/lab-row-cache-field-v6.md)

**hisparse-lab 本地 DRAM 行缓存**　[设计、代码及实测边界](docs/compat/lab-row-cache.md) · [7 组同轨迹 CPU 结果](docs/compat/lab-row-cache-cpu.jsonl)

**hisparse-lab 单边 READ**　[原池注册与内存预算](docs/compat/lab-pool-read.md) · [本机验证](docs/compat/lab-pool-validation.json) · [现场 Agent 任务 v4](docs/compat/lab-pool-field-v4.md)

**hisparse-lab 归档 02**　[版本与分支](docs/compat/lab-archive02-versions.md) · [性能与证据](docs/compat/lab-archive02.md) · [页块和流程](docs/compat/lab-archive02-atlas.md) · [归档 02 现场任务 v3](docs/compat/lab-direct-field.md)

**hisparse-lab Worker 验收**　[现场结果复核](docs/compat/lab-archive-01.md) · [多步回载与异步封页](docs/compat/lab-worker-pipeline.md) · [开发机数据](docs/compat/lab-worker-validation.json) · [现场执行与迭代任务](docs/compat/lab-direct-field.md)

**hisparse-lab 初版协议**　[读放大与直接传输](docs/compat/lab-metadata-registered-reads.md) · [12 组 B089 回放](docs/compat/lab-direct-loopback.jsonl)

**hisparse-lab 独立分支**　[本机 Get 与读租约](docs/compat/lab-lease.md) · [等待栈](docs/compat/lab-wait-tool.md) · [RH2D 对照](docs/compat/lab-rh2d-cache.md) · [审阅与实测](docs/compat/lab-staged.md) · [原始基线和系统剖析](docs/compat/lab-staged-field.md) · [复用 Lab 环境](docs/compat/lab-environment.md) · [SDK 与 URMA](docs/compat/lab-rpc.md) · [GPU 搬运](docs/compat/lab-h2d.md) · [系统剖析](docs/compat/lab-profile.md)

**R9 URMA 主存中转**　[外部源码与提交对照](docs/compat/r9-lab-review.md) · [合批、缓存和本地验证](docs/compat/r9-staged-design.md) · [92 组记录](docs/compat/r9-staged-cpu.csv) · [现场 agent 完整任务](docs/compat/r9-staged-field.md)

**R9 精准读取**　[根因、元数据和接口](docs/compat/r9-exact-reads.md) · [版本与验证](docs/compat/r9-exact-results.md) · [现场 agent 完整任务](docs/compat/r9-exact-field.md)

**R9 独立兼容分支**　[vLLM 详细设计与接口](docs/compat/residency-r9-design.md) · [现场 agent 完整任务](docs/compat/residency-r9-field.md) · [开发机验证记录](docs/compat/r9-local-results.jsonl)

**跨框架与稀疏读**　[社区接口、读放大和元数据预算](docs/compat/hisparse-ecosystem-read-design.md) · [CPU 回放脚本](docs/compat/read_cost_probe.py) · [134 项结果](docs/compat/read_cost.csv)

**R8 设计与实现**　[需求、架构与接口](docs/hisparse-r8-design.html) · [多步 decode](docs/hisparse-r8-design.html#walk) · [增量写回与发布](docs/hisparse-r8-design.html#write) · [页块、布局与地址演算](docs/hisparse-r8-layout-atlas.html) · [CPU 读写示例](docs/hisparse-r8-design.html#example)

**R8 现场基线**　[上游可行性、架构与开发机实测](docs/compat/residency-r8-design.md) · [现场 agent 任务与版本](docs/compat/residency-r8-field.md) · [框架插件配置](docs/compat/r8-framework-upstream.md) · [vLLM 移植](docs/compat/r8-vllm-port.md) · [DataSystem 多节点读取](docs/compat/r8-datasystem-native.md) · [Mooncake 快照](docs/compat/r8-mooncake.md) · [逐轮记录](docs/compat/r8-local-results.jsonl)

整页前缀缓存优先使用框架原版工厂。逐层稀疏换入使用对应的 worker 分支。R8 的时延来自 CPU 回环及合成缺行，GPU、NPU、双机 URMA 和模型性能按现场手册单独验收。

**R7 基线**　[多区间读、公共接口与验证](docs/compat/residency-r7-design.md) · [现场 agent 完整任务](docs/compat/residency-r7-field.md) · [逐轮记录](docs/compat/r7-local-results.jsonl) · [Mooncake 双模式与注册池](docs/compat/mooncake-transports.md) · [vLLM-Ascend 与 LMCache 页交换](docs/compat/r7-ascend-bridge.md)

**R6 基线**　[实测结论、位置提示与区间合并](docs/compat/residency-r6-design.md) · [现场 agent 完整任务](docs/compat/residency-r6-field.md) · [双 worker 诊断与恢复](docs/compat/r6-worker-probe.md) · [逐轮结果](docs/compat/r6-local-results.jsonl)

**跨后端与设备**　[Mooncake 实现和运行方法](docs/compat/mooncake-store.md) · [vLLM、SGLang、昇腾、MemCache 与 LMCache 源码复核](docs/compat/hisparse-ascend-survey.md) · [可执行的 KV 页契约](docs/compat/portable-page-schema.md)

**R5 基线**　[元数据分层、只读复用与实测](docs/compat/residency-r5-metadata.md) · [精准读取与分块校验设计、接口和验证](docs/compat/residency-r5-sparse-design.md) · [现场 agent 完整任务](docs/compat/residency-r5-field.md) · [R4 复核与 R5 前缀、池端合批设计](docs/compat/residency-r4-review-and-r5.md)

**R4 基线**　[RH2D 环境重建与 UB 软件栈](docs/compat/rh2d-environment.md) · [R4 历史任务](docs/compat/residency-r4-field.md) · [优化设计、接口与验证证据](docs/compat/residency-r4-design.md) · [现场数据留存](docs/compat/field-archive.md)

**2026-12-16 持续 decode 与增量写回**　[R2 现场复核](docs/compat/residency-r2-evidence.md) · [R3 设计与 CPU 验证](docs/compat/residency-r3-incremental.md) · [R3 现场 agent 任务](docs/compat/residency-r3-field.md)

**四种驻留场景的复测入口**　[五条路径的流程、时延与优化](docs/hisparse-rh2d-residency.html) · [部署与物理准入](docs/compat/rh2d-residency-field.md) · [本机文本留档](docs/compat/field-archive.md)

同一负载覆盖全量 HBM、vLLM pinned、本机 DataSystem、远端 staged 和纯 required。混合缓存另测。现场只在本机留存脱敏文本，两端合计最多 50 个文件、每个最多 5000 行，不允许传出文件、日志或补丁。以下旧任务只作技术参考。

**2026-12-15 双机复核与工程更新**　[工程设计与性能边界](docs/hisparse-rh2d-design.html) · [16 幅页块与地址图](docs/hisparse-rh2d-layout-atlas.html) · [现场数据复算与瓶颈](docs/compat/rh2d-field-analysis-20261215.md) · [补采与复测任务](docs/compat/rh2d-next-field-20261215.md)

容量不足时先以 staged 批量读为对照。现场双注册写的是 A 端主存，required 的 GPU 直写仍需按集成路径验收。新版本加入分组写入与回收、有界并发填槽、可选池端合并调用和缓存准入对照。

staged 缓存填充可选择 SDK 整页复制或 B 直接写入 A 的双注册槽。[实现和配套版本](docs/compat/staged-dualreg-design.md) · [持续 decode 的 p99、CPU 对照及现场 agent prompt](docs/compat/staged-dualreg-field.md)

持续 decode 的本地 pinned 缓存已接入两个读模式。缓存和 worker 的命中分别计量，现场可直接使用[三级读路径、对照矩阵和 agent prompt](docs/compat/hisparse-host-cache.md)。

本分支可在同一发布物中选择 `staged` 或 `required`。旧版[RH2D 准入和六组容量实验](docs/compat/rh2d-campaign.md)用于专项复现。[双模式接口与计量口径](docs/compat/hisparse-route-comparison.md)说明配对条件。使用 `python -S -m onload_tests.route_matrix plan` 可在无 GPU 的开发机上列出全部现场用例。

这个仓库提供共享行搬运算子 `hisparse_onload`、阶段一 CPU mock、双机功能与性能测试，以及三个模块的设计文档。框架和存储适配分别在 vLLM、SGLang 和 Yuanrong DataSystem 的配套分支开发。[设计文档阅读指南](docs/README.md) · [本机回归与双机验收](docs/hisparse-阶段一开发与双机测试.md)

本分支提供单连接和多 UDMA 连接的 RH2D 调度、池端 WRITE 和双机对照工具。现场基线为 openEuler SP3、UMDK B089 和驱动 570.144。GPU 直写使用共享 registered 工厂和现场分配注册、认证及消费流可见性绑定。[交付包逐项对照与现场双模式测试 prompt](docs/compat/rh2d-provider-field.md)。[后端实现与部署边界](docs/hisparse-rh2d-multirail.md) · [双机测试 prompt](docs/compat/rh2d-multirail-field.md) · [稳定环境的版本、设计与 API](docs/compat/datasystem-b089.md)

```bash
branch=codex/rh2d-multirail
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --branch "$branch" https://github.com/bitianyuan123/vllm.git vllm
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --branch "$branch" https://github.com/bitianyuan123/sglang.git sglang
GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git clone --branch codex/rh2d-multirail-b089 https://github.com/bitianyuan123/yuanrong-datasystem.git yuanrong-datasystem
```

## 在开发机上验证改动

检查 prefill 写回、跨请求前缀复用和 decode 稀疏取回时，先运行纯 Python CPU mock。它只用 Python 标准库，无需编译或启动服务。

```bash
python3 -m unittest discover -s phase1_mock -t .
```

日常修改从下表选择受影响模块的一行，在本仓根目录执行。算子和框架用例使用装有 NumPy、CPU 版 PyTorch 的开发环境；框架用例使用内存 KV fixture，运行时清除 `HISPARSE_DS_CONFIG` 即可。

| 改动模块 | 定向回归命令 |
|---|---|
| 共享行搬运和布局 | `python3 -m unittest -v onload_tests.test_operators` |
| 稳定版 DataSystem Python 页、清单、租约 | `PYTHONPATH=./yuanrong-datasystem/python python3 -m unittest discover -s yuanrong-datasystem/tests/python -p test_hisparse.py -v` |
| vLLM 前缀导入和外部页源 | `env -u HISPARSE_DS_CONFIG HISPARSE_TEST_DEVICE=cpu PYTHONPATH=.:vllm python3 vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py` |
| SGLang HiSparse 协调器和存储适配 | `env -u HISPARSE_DS_CONFIG PYTHONPATH=. python3 sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py` |

修改 DataSystem 原生协议、worker 或 Python 原生绑定，或准备发布候选时，再运行双 worker 集成回归。四核 8 GB 开发机复用同一源码版本的 CMake 构建目录，以 `--parallel 1` 增量编译；构建退出后再启动测试。真实 URMA 流量、PCIe 搬运和 GPU 延迟在目标双机测量。[稳定版构建预算](docs/compat/datasystem-b089.md#4-核8-gb-开发机的构建预算) · [双 worker 与目标硬件验收](docs/hisparse-阶段一开发与双机测试.md)
