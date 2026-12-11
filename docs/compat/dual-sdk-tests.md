# 稳定版与主线的 SDK 兼容性验证

<a id="field-release"></a>

## 双机实测配套版本与本轮回归

从 onload_tests 的 `compat/hisparse-abbfde3-b089` 分支取得[现场 agent 任务](field-agent-prompt.md)。以下提交组成同一次交付，旧运行数据在本节之后按其原始版本列出。

| 组件 | bty 分支 | 此轮提交 |
|---|---|---|
| DataSystem 现场版 0.8.2 / UMDK B089 | `compat/hisparse-abbfde3-b089` | [4526e749d](https://github.com/bitianyuan123/yuanrong-datasystem/commit/4526e749d2b7d9cab66a7a7ad1bc3e7c765fa27e) |
| DataSystem 较新版 SDK | `feat/hisparse-datasystem-phase1-20261211` | [2b739c65b](https://github.com/bitianyuan123/yuanrong-datasystem/commit/2b739c65b805406f61bb6aefcbb4f793c73cb4e8) |
| vLLM | `feat/hisparse-datasystem-phase1-20261211` | [8354ee9f7e](https://github.com/bitianyuan123/vllm/commit/8354ee9f7e53865c8241611d6d9cb2aab6b99035) |
| SGLang | `feat/hisparse-datasystem-phase1-20261211` | [d233a576b2](https://github.com/bitianyuan123/sglang/commit/d233a576b2223b69922fc7c9a9f1d5dcc3c0cdec) |

`HiSparseStore.retain` 新增 `PrefixUnavailableError(KeyError)`。目录确认缺页，或者部分加引用失败而已取得的引用全部成功归还时，框架可以放弃该段共享前缀。全部加引用失败、目录响应不完整及释放失败仍分别报告错误。vLLM 消费者按本请求的 `kv_load_failure_policy` 重算或报错，SGLang 消费者在首个不可保活页截断，两者的写者都保留自己的 KV。设备无法确认排空仍进入隔离。此轮 DataSystem 改动仅涉及 Python SDK、测试及说明。

| 本地检查 | B089 SDK | 较新版 SDK |
|---|---:|---:|
| SDK 对象和引用测试 | 23 项通过 | 22 项通过 |
| vLLM 外部源整套，含同批失败/成功及写者私有回退 | 10 项通过 | 10 项通过 |
| SGLang 协调器与存储整套，含请求级截断、私有回退和未排空隔离 | 25 项通过 | 25 项通过 |
| vLLM 调度与首个稀疏读，含已有本地重叠用例 | 2 项通过 | 2 项通过 |

以上各组按版本隔离导入，在 4 核 8 GB 开发机上以 CPU 和内存 fixture 运行。新增 vLLM 用例从五个清单中导入前三页，在第四页缺 indexer 时截断，核对设备容量受限时的恢复指令，按已导入的 indexer 选择两页各一行。传入现场 CUDA 时它改用原生 residency 核，可将实际读页和行数写进 JUnit XML。

另在 x86_64 开发机上复用 `43297f2c4` 的 B089 worker、客户端和 pybind，加载 `4526e749d` 的 Python SDK，在两个独立 worker 间完成双向冷读。owner 写回 4 页（8192 B），独立 consumer 命中 32 个 token，4 个选中行对应 3 个唯一行，8 个分片、合成 attention 和归还后的窗口检查全部通过，SDK 窗口峰值 1024 B。本机这套原生 pybind 面向 CPython 3.11，能运行新 vLLM 多页 pytest 的依赖面向 CPython 3.13。该 pytest 与真实 SDK 的组合待现场在同一 Python ABI 下执行；本轮没有为此重新编译。

SGLang 的现场用例已扩展到真实 DSA `forward_decode`，用可复建的 BF16 源行做精确比较，并用独立的 CPU FP32 attention 计算结果作数值对照。此轮只做了该设备用例的静态检查。物理 URMA、4090 D 上的映射与 Triton JIT、两框架 CUDA 调用和 p99 仍需现场执行。

## 前一轮双版本 SDK 记录

两次回归使用同一份共享 bridge、vLLM `4a96fd5304` 和 SGLang `39b824e6de`。每组使用独立 Python 进程，将 `yr.datasystem.hisparse` 绑定至指定工作树的源码，检查 `__file__` 和测试辅助函数返回的模块身份后再启动测试。稳定版 `hisparse.py` 的 SHA-256 为 `f4694ae41a3823d5d247f0806bafddc05e6ff6b84a8c4cf66ef283cf53b0d6e1`，开发版为 `c71889a76f27225d4e4f3e71a15b36e5fc923a3d59e314cadba1f13dd56cc9f9`。稳定版额外验证普通内存模式遇到未决目录查询时保留候选日志，路由恢复后能完成清理。测试在 x86_64、CPython 3.11、torch 2.14.0+cpu 上执行。

| DataSystem 源码 | SDK 对象、候选发布与恢复 | vLLM 外部源 | SGLang 协调器及存储适配 | 共享 bridge 与验收驱动 |
|---|---:|---:|---:|---:|
| 部署基线 `abbfde3b6` 的移植提交 `43297f2c4` | 22 通过 | 9 通过 | 23 通过 | 11 通过 |
| 主线 `e04d54956` 的功能提交 `372256457` | 21 通过 | 9 通过 | 23 通过 | 11 通过 |

源码用例使用内存 KV fixture。bridge 用例还覆盖有放置策略枚举的客户端和只有固定 worker 端点的客户端。独立加载两版 SDK 后，前缀清单和私有尾页交接的双向互读均通过。阶段一 CPU mock 16 项通过，共享测试另运行 25 项，其中 23 项通过，2 项 GPU 测试因无设备跳过。原生测试另外覆盖 pybind、进程间传输和 worker 恢复。


在工作区根目录设置 `DS_TREE` 为其中一个 DataSystem 工作树，按以下步骤复现；换另一版后重新创建临时目录。命令使用测试 Python 环境，要求可导入 torch 和 NumPy。

```bash
pkg=$(mktemp -d)
mkdir -p "$pkg/yr/datasystem"
touch "$pkg/yr/__init__.py" "$pkg/yr/datasystem/__init__.py"
ln -s "$(realpath "$DS_TREE/python/yr/datasystem/hisparse.py")" "$pkg/yr/datasystem/hisparse.py"
export DS_TREE PYTHONPATH="$pkg:$PWD:$PWD/vllm" PYTHONDONTWRITEBYTECODE=1
for suite in "$DS_TREE/tests/python/test_hisparse.py" \
             vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py \
             sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py; do
  python - "$suite" <<'PY'
import os, runpy, sys
from pathlib import Path
from yr.datasystem import hisparse
from hisparse_onload.testing import load_test_sdk
expected = Path(os.environ["DS_TREE"]) / "python/yr/datasystem/hisparse.py"
assert Path(hisparse.__file__).resolve() == expected.resolve()
assert load_test_sdk() is hisparse
sys.argv = [sys.argv[1], "-v"]
runpy.run_path(sys.argv[0], run_name="__main__")
PY
done
python -m unittest -v onload_tests.test_acceptance
```

## 历史版的原生 worker、持久恢复及测试口径

在 x86_64、4 核 8 GB、无 swap 的开发机，原生编译选择了两个目标 `ds_client_py` 和 `datasystem_worker_bin`。构建使用 CPython 3.11，关闭硬件 URMA、GPU 和 pipeline，第三方依赖采用该版本的缓存。CMake 缓存是 Release 配置，开发用编译器启动器给 C++ 翻译单元追加 `-O0 -g0 -U_FORTIFY_SOURCE`，以减少功能验证的编译开销。现场制品应使用正常发行版优化和加固配置。CPU 单测、交叉编译与原生进程运行串行进行，CPU 工作集限制在一核，编译组上限为一核的 90%、3500 MiB 内存。首次增量构建峰值约 2.7 GiB。最后更新 CMake 的 Git 版本标识时，复用已构建的同版对象和第三方库，重新生成版本对象，用 CMake 生成的链接命令更新客户端、绑定、worker 库和可执行文件。此处的耗时不作为目标硬件性能指标。

| 验收 | 观测 |
|---|---|
| 非持久双 worker | 新建本地 etcd，两个独立 worker 各在自己的端点写入小对象，得到互异的目录 ID。随后两个方向分别验证新对象仅在远端，才执行冷读。真实 SDK 的不可变写、引用、点分键及无效依赖用例均通过。prefill 写入 4 页、8 个分片，另一个请求命中 32 个 token。decode 选择 4 行，去重为 3 行，8 个完整分片及合成 attention 均通过。 |
| WriteThroughL2 + SFS | 写完后同时强制终止两个 worker，保留 etcd、RocksDB 及 SFS。重启后再次发现目录 ID、执行双向冷读，再校验恢复的 8 个分片、32 token 前缀和稀疏行。随后检验竞争发布、写者中断的日志清理、私有尾页交接以及 consumer 发起的远端写回。SGLang 和 vLLM 各有两项真实客户端集成用例通过。这一轮允许已落盘页在首次读取前没有 DRAM 副本。 |
| 目录与 SFS 专项 | 目录查询的 C++ 用例核对路由失败时有正面 etcd 证据、已确认缺失和结果未决三种情况。SFS 的两个 C++ 用例通过公开的 `Init()` 验证并发及重复创建目录成功、同名普通文件被拒绝。开发机构建将三个用例单独链接到原生 worker 库并执行。 |

非持久完整回归运行在修复共享 SFS 建目录前的 `c1cc1ae78`。持久完整回归使用已编入 SFS 修复的原生库（worker 库 SHA-256 为 `6e2e89f984351fbb5159d3c20ece478f3ffbd3f5fcc16f99219f779c4e6bf8aa`），当时 CMake 缓存仍带上一轮配置的 Git 标识。下表这组重新链接的制品已在真实 worker 启动日志核对版本，并通过原生 SDK 键与引用测试、三个 C++ 专项及非持久前缀和 decode 校验。重复的整套验收在这些检查之后停止，持久恢复和双框架结果归属前述完整运行。

本次历史版开发制品的源码提交为 `43297f2c437ba0762d7db58a4492c26f9f5f0337`，`libdatasystem.so` 和 `libdatasystem_worker.so` 内均核对了完整提交号。校验和标识本机 ELF 样本，现场发行版应记录自己的构建结果。

| 本机 x86_64 产物 | SHA-256 |
|---|---|
| `libdatasystem.so` | `75af93d66515ee3362e32302e83f1eff9a031ae5f6f099a604a036643d503cc0` |
| `libdatasystem_worker.so` | `ce787e6d8b4bec52e20b2f5c8511a9545637ca6f40ac03a2866b736926781f04` |
| `libds_client_py.so` | `7bb1ef93fb05b61d0129e05302700099c366b627e9bd6fb2fb16962d7818cd01` |
| `libhisparse_copy.so`（CPU） | `9a046ecc04966dc81a8bc84fe1e60b178c44b7eaf887915f6a1bc0e651f73019` |

复现时先按[开发机构建说明](datasystem-b089.md#4-核8-gb-开发机的构建预算)准备匹配的 worker 与 SDK。新建 Python 环境或显式设置生成包路径，避免导入系统内另一套同名包。以独立的日志目录分别运行下面两条命令。

```bash
case_id=test_kv_cache_client.TestKVClientMethods.test_immutable_dotted_key_and_dependency_validation
python -m onload_tests.local_cluster --worker "$WORKER" --etcd "$ETCD" \
  --datasystem-source "$DS_TREE" --readiness peer-readback --sdk-test "$case_id" --log-dir "$LOG_DIR"
python -m onload_tests.local_cluster --worker "$WORKER" --etcd "$ETCD" \
  --datasystem-source "$DS_TREE" --readiness peer-readback --sdk-test "$case_id" --log-dir "$LOG_DIR" \
  --durable --framework-checks
```

## 较新版本原生制品的恢复对照

另用现存的 URMA mock 原生制品和新 bridge 启动本机两个 worker。其日志嵌入的源码基线为 `5b4a04f83eda7b7397ff7bb11d4feafb967db6e7`，构建包含当时尚未提交的 HiSparse 修改。制品中的 `hisparse.py` 和 `kv_client.py` 与 `372256457` 中的文件逐字节相同，`libdatasystem_worker.so` SHA-256 为 `1e821078d17ace0b0321d19bb4ea541bbe440dad45343b4bf47086a71f16ab45`。这一组结果记录在旧制品名下。`372256457` 的精确版本覆盖见上表。

新建 etcd、两个地址端口、两个 worker 数据目录和 UDS 目录，启用 WriteThroughL2。在同一轮中强制停止两个 worker 并保留 SFS 和元数据后重启。恢复后跨请求命中 32 token，解码请求选中 4 行（3 行去重），逐字节通过 8 个完整分片及合成 attention 校验。并发候选淘汰、中断写者清理、私有尾页交接、清理请求均成功。随后 SGLang 与 vLLM 在各自命名空间中各运行 2 项真实客户端用例并通过。CPU 端口流量及逻辑字节计数用于核对流程；现场 URMA 物理流量需在目标双机验证。

复现原生测试时启动新的 shell，将 `PYTHONPATH` 指向完整构建生成的 Python 包，`WORKER` 指向同一制品的 worker，按 [原生 worker 回归说明](../hisparse-阶段一开发与双机测试.md#在-cpu-开发机启动两个原生-worker) 准备运行库。

```bash
export PYTHONPATH="$PWD:$DS_BUILD/generated"
python -m onload_tests.local_cluster --worker "$WORKER" --etcd "$ETCD" \
  --datasystem-source "$DS_TREE" --readiness peer-readback --durable \
  --framework-checks --log-dir "$LOG_DIR"
```
