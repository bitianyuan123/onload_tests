# HiSparse on DataSystem

这个仓库提供共享行搬运算子 `hisparse_onload`、阶段一 CPU mock、双机功能与性能测试，以及三个模块的设计文档。框架和存储适配分别在 vLLM、SGLang 和 Yuanrong DataSystem 的配套分支开发。[设计文档阅读指南](docs/README.md) · [本机回归与双机验收](docs/hisparse-阶段一开发与双机测试.md)

本分支适配 openEuler SP3、UMDK B089 和驱动 570.144。在本仓根目录检出配套分支后，可以按文档中的相对路径运行测试和查看对应源码。[稳定环境的版本、设计与 API](docs/compat/datasystem-b089.md)

```bash
branch=feat/hisparse-datasystem-phase1-20261211
git clone --branch "$branch" git@github.com:bitianyuan123/vllm.git vllm
git clone --branch "$branch" git@github.com:bitianyuan123/sglang.git sglang
git clone --branch compat/hisparse-abbfde3-b089 git@github.com:bitianyuan123/yuanrong-datasystem.git yuanrong-datasystem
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
