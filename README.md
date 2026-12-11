# HiSparse on DataSystem

这个仓库提供共享行搬运算子 `hisparse_onload`、阶段一 CPU mock、双机功能与性能测试，以及三个模块的设计文档。框架和存储适配分别在 vLLM、SGLang 和 Yuanrong DataSystem 的配套分支开发。[设计文档阅读指南](docs/README.md) · [本机回归与双机验收](docs/hisparse-阶段一开发与双机测试.md)

本分支适配 openEuler SP3、UMDK B089 和驱动 570.144。在本仓根目录检出配套分支后，可以按文档中的相对路径运行测试和查看对应源码。[稳定环境的版本、设计与 API](docs/compat/datasystem-b089.md)

```bash
branch=feat/hisparse-datasystem-phase1-20261211
git clone --branch "$branch" git@github.com:bitianyuan123/vllm.git vllm
git clone --branch "$branch" git@github.com:bitianyuan123/sglang.git sglang
git clone --branch compat/hisparse-abbfde3-b089 git@github.com:bitianyuan123/yuanrong-datasystem.git yuanrong-datasystem
```

只验证 prefill 写回、跨请求前缀复用和 decode 稀疏取回的协议时，可以在本仓直接运行 CPU mock。

```bash
python3 -m unittest discover -s phase1_mock -t .
```
