# BW20 版本、复验命令与边界

## 只使用这一组源

| 代码 | 分支 | commit | 使用环境 |
|---|---|---|---|
| yuanrong-datasystem | `codex/bw20-batch-b089` | `da786555d8f03b4201005b580ad35873c945cffb` | 本地与电侧 B089 |
| yuanrong-datasystem | `codex/bw20-batch-mainline` | `f5f185f5cead3ec2ac85a5260f8eadf934758403` | 仅开发机验证主线兼容 |
| vllm | `codex/bw20-batch-vllm` | `f936d37dd4d069dd480934ce00a31710eb15d0f2` | 真实 HiSparseRuntime、SourceLayer 和导出 |
| onload_tests | `codex/bw20-batch-read` | 本文件所在版本，外发任务头锁定完整 SHA | SDK、运行时适配、测试与验收 |

BW20 从原有开发基线分出，保留 BW18.1 运行树。只读测试以 `onload_tests` 的 `docs/compat/pd-snapshot` 为 PD。独立 checkout 用 [bw20-checkout.sh](../pd-snapshot/bw20-checkout.sh)。无需额外传输进程或 lab 仓库。基准实例将已有逻辑 top-k 交给真实 Runtime，每例一个 Client 进程。开发机模拟见下文，不能作为现场 GPU 路径证据。

## 开发机结果

4 核、8 GiB 的 x86 开发环境，无真实 UB、NPU 或 CUDA 设备。使用单一编译任务、已有头文件、ARM64 交叉语法检查和原生 CPU 单测。未执行整套 DS 服务部署和 CUDA 性能验收。

| 项目 | B089 | 主线 | 说明 |
|---|---:|---:|---|
| NativeRows / NativeRowIndex | 39 × 7 | 39 × 7 | 同一批用例的 7 组配置，非 273 个不同用例 |
| NativeReadPlan | 112 | 106 | 授权、分片、路由、乱序、跨线程和异常回收 |
| Python SDK | 199 | 198 | 检查 scope、extent、读写和失效 |
| pd-snapshot 测试发现 | 408 | 408 | 含 CPU 探针、配对、早退及反例 |
| onload_tests.test_native_reads | 19 通过，1 跳过 | 19 通过，1 跳过 | CUDA 双映射需要硬件 |
| vLLM CPU 可运行子集 | 289 通过、2 xfail | 289 通过、2 xfail | 另有 11 subtests 通过。见下方环境限制 |
| DS 模块元数据校验 | 19 | 16 | 已更新两分支模块上下文 |

两树均对 `object_client_impl`、`urma_manager`、`fast_transport_manager_wrapper`、`urma_resource` 的生产翻译单元做 ARM64 语法检查，使用开发机现有交叉工具链、生成头和对应版本的依赖。vLLM 的 pre-commit 已通过。`bw20-campaign.sh plan all` 实际生成 SDK 双段 132 试次、单段 24 点、Runtime 186 例。脚本预检不接触硬件。实际现场运行仍须重新核对配置和模块加载。

### DataSystem

在各自检出根目录运行。DS_PY 指向该版本的 Python 包路径，本地只加载 SDK 及已编译的测试绑定。在本机每次只跑一个编译任务。

```bash
python3 scripts/ai_context/validate_module_metadata.py
git diff HEAD^ HEAD --check
(cd tests/python && PYTHONPATH="$DS_PY:$PWD" python3 -B -m unittest test_hisparse_row_scope test_hisparse_extents test_hisparse)
g++ -Isrc -std=c++17 -O1 -g0 -pthread -Wall -Wextra -Werror \
  tests/ut/worker/object_cache/native_row_plan_test.cpp -lgtest_main -lgtest -o "$TMP/rows"
export DS_NATIVE_READ_PHYSICAL_INDEX=1 DS_NATIVE_READ_LINEAR_PLAN=1 DS_NATIVE_READ_PLAN_THREADS=4
for flags in '0 0 0 0 0 0' '1 1 1 0 1 0' '1 1 1 0 1 1' '1 1 1 1 1 1' '0 1 1 0 1 1' '1 0 0 0 1 1' '1 1 0 0 0 1'; do
  read -r dense radix sort planes fast mask <<< "$flags"
  DS_NATIVE_READ_DENSE_PLAN=$dense DS_NATIVE_READ_RADIX_SORT=$radix DS_NATIVE_READ_ROW_SORT=$sort \
    DS_NATIVE_READ_C4_PLANES=$planes DS_NATIVE_READ_FAST_ROWS=$fast DS_NATIVE_READ_ROW_MASK=$mask \
    "$TMP/rows" --gtest_brief=1
done
g++ -Isrc -std=c++17 -O0 -g0 -pthread -Wall -Wextra -Werror -Wno-missing-field-initializers \
  tests/ut/common/rdma/native_read_plan_test.cpp -lgtest_main -lgtest -o "$TMP/transport"
"$TMP/transport" --gtest_brief=1
```

ARM64 的实跑入口为开发树旁的 `verify/check.py` 与 `verify/jetty-mainline-production.py`。参数分别为 `b089|modern object_client_impl` 和 `b089|modern urma_manager fast_transport_manager_wrapper urma_resource`。两者依赖本机已生成的编译命令和 sysroot，现场使用真实 B089 构建。不能从语法检查推断链接或硬件可用。

### vLLM 和适配器

使用编有 `_hisparse_indexer` 的本地 CPU 虚拟环境、对应源码 SDK、torch include 和 NumPy。vLLM 针对改动的第一组回归每棵 SDK 树 185 passed，包含于后续扩展检查范围，不与之相加。扩展命令如下。

```bash
cd "$VLLM"
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -m pytest --noconftest -q \
  tests/v1/kv_connector/unit/test_hisparse_*.py tests/v1/core/test_prefix_caching.py -k hisparse
```

默认开发机扩展运行中有 11 个失败，全因无法推断设备、空 device 字符串或无法分配 pinned memory。包含启动期 lazy mirror 校验、跨批状态行和 9 条 async import / admission 调度用例。另试显式 CpuPlatform，环境缺少 triton-cpu，不能替代设备测试。对默认运行的失败节点逐个用 `--deselect` 隔离后，两版各 289 passed、2 xfailed。现场需要在真实设备上复测原命令中 11 个节点，不能把隔离后通过当作全套通过。

```bash
export PYTHONPATH="$PD:$ONLOAD:$VLLM:$DS_PY:$PYTHONPATH"
cd "$PD"
# 本机预先设置 HS_BW10_TEST_BIN、HS_BW11_TEST_BIN、HS_BW13_TEST_BIN、
# HS_BW13_PEER_BIN、HS_BW14_MOCK，均指向已有 CPU 工具，HS_BW10_SWEEP=1
python3 -B -m unittest discover -p 'test_*.py'
(cd "$ONLOAD" && python3 -B -m unittest onload_tests.test_native_reads)
for stripe in 0 32; do
  HISPARSE_INDEX_STRIPE=$stripe python3 -B bw20_wiring_cpu.py "$DS" --includes "$TORCH_INCLUDE"
done
# ROWS_BINDING 指向 measure_rows_cpu.py 构建的对应版本 rows_memory.so 的目录
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_FAST_ROWS=1
export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_ROW_MASK=1 DS_NATIVE_READ_PLAN_THREADS=4
for fast in 0 1; do
  PYTHONPATH="$ROWS_BINDING:$PYTHONPATH" DS_NATIVE_READ_PHYSICAL_INDEX=$fast DS_NATIVE_READ_LINEAR_PLAN=$fast \
    BW20_LINEAR_MEMORY_DS="$DS" python3 -B test_bw20_linear.py
done
```

`bw20_wiring_cpu.py` 只允许在单独进程启动。它替换 CUDA、GPU 驻留解析、部分搬移和物理链路，保留 Runtime 控制逻辑、Python SDK 和原生行规划。两版各 2 组、每组五种驻留，128 步字节一致，结束对象计数为零。`test_bw20_linear.py` 用同一 CPU 绑定校验四请求、每请求 64 行、每窗 128 行、两窗、4 次预热和 128 步计分循环。四次基线/优化运行均通过。无实际 URMA 完成速率结论。

### CPU 对照

```bash
BW20_CPU="$CORE" bash "$PD/bw20_cpu.sh" "$DS" "$TMP/index656" 656
g++ -I"$DS/src" -std=c++17 -O3 -g0 -pthread -Wall -Wextra -Werror \
  -Wno-missing-field-initializers "$PD/bw20_cq_bench.cpp" -o "$TMP/cq"
taskset -c "$CORE" "$TMP/cq" --runs
git -C "$VLLM" show 0cff5c44bcd8bae16f980dd56fb548a81230d3fe:vllm/v1/hisparse/plan_export.py >"$TMP/before.py"
python3 -B "$PD/bw20_runtime_cpu.py" "$TMP/before.py" --repeats 32
```

旧版模块仅用于本地可复查的微基准，浅克隆未必有该父提交。原始采样见[设计与结果](bw20-design.md)。完整验收以同一工作树、正式 provider、真实硬件上独立配对的结果为准。
