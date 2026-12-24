# 原生 READ 联调版本

[单文件离线阅读](index.html) · [需求、架构与详细设计](design.md) · [现场 Agent 完整任务](field.md) · [固定版本检出](checkout.sh) · [配对矩阵](run_matrix.py)

**当前状态**　具备进入隔离现场做双机原型验证的条件。尚未完成真实 DS 服务间 RPC、物理 URMA、GPU 数据正确性或整网推理验收。没有新的实机 p99 或收益结论。不要用旧 owner 试验的成绩替代本分支的数据。

## 版本和依赖

同一轮只选一版 DS，A/B Worker、头文件、协议和 SDK 来自同一提交。B089 是原测试环境的首选，主线用于独立复核。其余仓库各一个版本。当前 onload_tests 文档、运行库和脚本必须来自同一个检出，用 `git rev-parse HEAD` 记录完整 SHA。

| 仓库 | 分支 | 固定提交 | 运行职责 |
|---|---|---|---|
| [DataSystem B089](https://github.com/bitianyuan123/yuanrong-datasystem/commit/2833f598de7e4de6fceca2dea36b7fc487af9259) | `codex/hisparse-native-read-b089` | `2833f598de7e4de6fceca2dea36b7fc487af9259` | 从已验收 B089 派生，SDK/Worker 和 URMA |
| [DataSystem 主线](https://github.com/bitianyuan123/yuanrong-datasystem/commit/27b504399e37dd788a9b580ed12797e9794f0af2) | `codex/hisparse-native-read-mainline` | `27b504399e37dd788a9b580ed12797e9794f0af2` | 合入上游 `d880fd19a`，保留主线拓扑和传输准入 |
| [vLLM](https://github.com/bitianyuan123/vllm/commit/2aa0802ddf40ea3012a9863095dcdfa3c8cea907) | `codex/hisparse-native-read` | `2aa0802ddf40ea3012a9863095dcdfa3c8cea907` | 引擎级 source provider、映射、镜像和排空 |
| [SGLang](https://github.com/bitianyuan123/sglang/commit/d520d156edc6d172aed9dba8a5d356c459d8d811) | `codex/hisparse-native-read` | `d520d156edc6d172aed9dba8a5d356c459d8d811` | 协调器工厂与请求级页源 |
| [hisparse-lab](https://gitcode.com/m0_55516326/hisparse-lab) | `codex/hisparse-native-read` | `73a1a4836210e265cac4cacbdb3c1d0c14d2c05a` | 轨迹、协议探针、页适配器回放、校验和比较 |
| [onload_tests](https://github.com/bitianyuan123/onload_tests/tree/codex/hisparse-native-read) | `codex/hisparse-native-read` | 本文所在提交 | `hisparse_onload` 运行库、共享 CUDA 算子、验证指南 |

依赖顺序为配套 DS → 运行库 → 任一框架。Lab 是最外层测试依赖。普通部署不需要安装 Lab，也不需要启动独立的授权或投递进程。原始工作树与验收分支保持不动。现场按[操作步骤](field.md)开始。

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
| 控制脚本 | 3 项通过，检出脚本在五个配套仓库核验通过 | 临时配置隔离、顺序轮换、准入限制和停止条件 |

## 开发机复测入口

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
