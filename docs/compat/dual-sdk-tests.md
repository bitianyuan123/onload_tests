# 稳定版与主线的 SDK 兼容性验证

两次回归使用同一份共享 bridge、vLLM `4a96fd5304` 和 SGLang `39b824e6de`。每组使用独立 Python 进程，将 `yr.datasystem.hisparse` 绑定至指定工作树的源码，检查 `__file__` 和测试辅助函数返回的模块身份后再启动测试。稳定版 `hisparse.py` 的 SHA-256 为 `f4694ae41a3823d5d247f0806bafddc05e6ff6b84a8c4cf66ef283cf53b0d6e1`，开发版为 `c71889a76f27225d4e4f3e71a15b36e5fc923a3d59e314cadba1f13dd56cc9f9`。稳定版额外验证普通内存模式遇到未决目录查询时保留候选日志，路由恢复后能完成清理。测试在 x86_64、CPython 3.11、torch 2.14.0+cpu 上执行。

| DataSystem 源码 | SDK 对象、候选发布与恢复 | vLLM 外部源 | SGLang 协调器及存储适配 | 共享 bridge 与验收驱动 |
|---|---:|---:|---:|---:|
| 部署基线 `abbfde3b6` 的移植提交 `45eeb3802` | 22 通过 | 9 通过 | 23 通过 | 6 通过 |
| 主线 `e04d54956` 的功能提交 `372256457` | 21 通过 | 9 通过 | 23 通过 | 6 通过 |

源码用例使用内存 KV fixture。bridge 用例还覆盖有放置策略枚举的客户端和只有固定 worker 端点的客户端。独立加载两版 SDK 后，前缀清单和私有尾页交接的双向互读均通过。阶段一 CPU mock 16 项通过，共享测试另运行 20 项，其中 18 项通过，2 项 GPU 测试因无设备跳过。原生测试另外覆盖 pybind、进程间传输和 worker 恢复。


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
