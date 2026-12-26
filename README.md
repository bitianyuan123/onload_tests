# HiSparse on DataSystem

**R9 P/D 分离**　[v15 现场复核](docs/compat/r9-v15-review.md) · [私有分区与偏移精读](docs/compat/r9-pd-extent.md) · [10 GiB 准入预算、批量交接与流水](docs/compat/r9-pd-scale.md) · [请求级页表和引用转移](docs/compat/r9-pd-design.md) · [现场任务，仅限 B089](docs/compat/r9-pd-field.md) · [双版 CPU 计数](docs/compat/r9-pd-cpu.jsonl)

本分支从 v15 分出。请等正在运行的 B089 任务归档后，再用新的工作树验收 P/D。下列版本记录用于追溯，旧任务书的版本选择不适用于本轮。

**R9 v15 B 端原池零拷贝**　[设计和 API](docs/compat/r9-v15-design.md) · [从 v11 接续到 v15 的累计验收任务](docs/compat/r9-v15-field.md) · [CPU 计数](docs/compat/r9-v15-cpu.jsonl)

**R9 v14 Worker 授权与 Client READ**　[设计和 API](docs/compat/r9-v14-design.md) · [现场任务](docs/compat/r9-v14-field.md) · [CPU 计数](docs/compat/r9-v14-cpu.jsonl)

**R9 v13 DataSystem 原生读租约**　[设计与边界](docs/compat/r9-v13-design.md) · [上游侵入面和演进](docs/compat/r9-upstream-boundaries.md) · [现场任务](docs/compat/r9-v13-field.md)

**R9 v12 私有追加与异步封存**　[历史现场任务](docs/compat/r9-v12-field.md) · [架构与本地回归](docs/compat/r9-v12-design.md) · [v11 现场复核](docs/compat/r9-v11-return.md) · [URMA 接口](docs/compat/r9-append-urma.md) · [双版 SDK](docs/compat/r9-append-sdk.md)

**R9 v11 写回与框架接入**　[v11 历史任务](docs/compat/r9-v11-field.md) · [v10 归档复核](docs/compat/r9-v10-return.md) · [实现与设计边界](docs/compat/r9-v11-design.md) · [CPU 逐组记录](docs/compat/r9-v11-cpu.jsonl)

**R9 v10 多请求 READ**　[v10 历史任务](docs/compat/r9-v10-field.md) · [两条 Lab 路线的融合设计、接口和验证](docs/compat/r9-read-fusion.md) · [CPU 逐组记录](docs/compat/r9-read-fusion-cpu.jsonl)

**R9 v9 写回**　[上一轮现场任务](docs/compat/r9-v9-field.md) · [逐步写入和退役](docs/compat/r9-step-write.md) · [直通实测与长尾分析](docs/compat/r9-v8-return.md) · [Lab V9 数据复核](docs/compat/r9-lab-v9-evidence.md)

**R9 持续 decode**　[A 主动 READ 接入](docs/compat/r9-private-decode-read.md) · [V8 与系统观测](docs/compat/r9-v8-observe.md) · [实测结果和优化取舍](docs/compat/r9-postseal.md) · [现场穿刺结论、注册和性能对照](docs/compat/r9-bar1-read.md) · [接续 r9-seal 的现场任务](docs/compat/r9-bar1-field.md)

**R9 写回专项**　[现场约 295 ms 的来源](docs/compat/r9-seal-evidence.md) · [批量封页、尾页池和开发机实测](docs/compat/r9-private-seals.md) · [现场 Agent 完整任务](docs/compat/r9-pull-field.md)

[行缓存 p99 与 C++ 优化](docs/compat/r9-row-engine.md) · [CPU 配对数据](docs/compat/r9-row-cost.md) · [现场测试与优化](docs/compat/r9-pull-field.md)

**R9 融合研究主线**　[分支关系、READ 与 RH2D 方案](docs/compat/r9-pull-design.md) · [本机页与行缓存设计](docs/compat/r9-row-design.md) · [等容量回放](docs/compat/r9-row-history.md) · [现场 Agent 完整任务](docs/compat/r9-pull-field.md) · [物理注册](docs/compat/r9-pull-native.md) · [授权与退役](docs/compat/r9-pull-control.md) · [后台缓存](docs/compat/r9-pull-cache.md) · [开发机记录](docs/compat/r9-pull-shm.md)

**R9 持续 decode**　[元数据、传输和 HBM 换入](docs/compat/r9-decode-read.md) · [128 步计数](docs/compat/r9-decode-128.jsonl) · [原有 WRITE 与 packed 手册](docs/compat/r9-lease-field.md)

**R9 多口联调**　[原生多设备 staged 与 RH2D](docs/compat/r9-native-rails.md) · [R5 进度和 R9 快速筛选](docs/compat/r9-fast-field.md) · [B089 bonding 移植和多独立 UDMA](docs/compat/r9-b089-bond.md) · [WR list、SGE 与零拷贝](docs/compat/r9-urma-aggregation.md) · [18 组计数](docs/compat/r9-aggregation-counts.jsonl) · [B WRITE 与 A READ 的实现和边界](docs/compat/r9-direct-read-design.md) · [目录与取数对照](docs/compat/r9-metadata-events.jsonl) · [历史专项任务](docs/compat/r9-lease-field.md) · [A/B 读租约与冷读合批](docs/compat/r9-leases.md) · [48 组实测](docs/compat/r9-lease-results.jsonl) · [等待归因](docs/compat/r9-lease-waits.json)

**R9 URMA 主存中转**　[外部源码与提交对照](docs/compat/r9-lab-review.md) · [合批、缓存和本地验证](docs/compat/r9-staged-design.md) · [92 组记录](docs/compat/r9-staged-cpu.csv) · [历史专项任务](docs/compat/r9-staged-field.md)

**R9 精准读取**　[根因、元数据和接口](docs/compat/r9-exact-reads.md) · [版本与验证](docs/compat/r9-exact-results.md) · [历史专项任务](docs/compat/r9-exact-field.md)

**R9 独立兼容分支**　[vLLM 详细设计与接口](docs/compat/residency-r9-design.md) · [历史专项任务](docs/compat/residency-r9-field.md) · [开发机验证记录](docs/compat/r9-local-results.jsonl)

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
git clone --branch "$branch" git@github.com:bitianyuan123/vllm.git vllm
git clone --branch "$branch" git@github.com:bitianyuan123/sglang.git sglang
git clone --branch codex/rh2d-multirail-b089 git@github.com:bitianyuan123/yuanrong-datasystem.git yuanrong-datasystem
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
