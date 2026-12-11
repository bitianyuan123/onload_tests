# 4090 D、驱动 570.144 和 CUDA 12.8 的阶段一适配

阶段一可以沿用“远端页 → GPU 节点的普通主机内存 → PCIe → 热槽”。4090 D 使用 SM89。NVIDIA 的 CUDA 12.8 GA 对应 Linux 驱动 570.117，12.8 Update 1 对应 570.124.06；现场的 570.144 覆盖两者。已从本地源码库解析内核对象 `1c4ae507d1ee` 和 NVIDIA 内核模块 tag `570.144`（`8ec351aeb96a`）。运行内核 `6.6.0-145.3.13.143.oe2403sp3.aarch64`、驱动和 DMA 地址上限来自现场记录。[部署版本](datasystem-b089.md#版本和部署范围) · [NVIDIA 12.8.1 Release Notes，表 2、3](https://docs.nvidia.com/cuda/archive/12.8.1/cuda-toolkit-release-notes/index.html)

**映射的边界在 GPU 节点的本地页。** 搬运库接受进程内有效的源和目的缓冲，映射路径在持有 DataSystem 租约期间对本地页执行 `cudaHostRegister`、`cudaHostGetDevicePointer`，在用户 CUDA stream 上提交行计划，完成后释放映射和租约。注册条件不满足时，算子可通过有界 pinned staging 执行相同计划。两种路径均可验证逐行结果。现场的 SMMU 关闭与 47 位 DMA mask 约束后续访问远端 UB.MEM import 物理窗口的方案；阶段一不用把这个窗口交给 GPU。URMA 的页传输和本机 PCIe 行搬运分别计量。[映射实现](../../hisparse_onload/native/spans.cu) · [完成与 staging](../../hisparse_onload/ops.py) · [双机数据路径](datasystem-b089.md#两段数据路径及其边界)

## 三个编译目标与验证范围

用官方 **CUDA 12.8 Update 1**（NVCC 12.8.93、cudart 12.8.90）、SBSA 目标库、GCC 12.2 AArch64 交叉工具链，在 x86_64 开发机上编译。CPU 目标为 Neoverse N2，CUDA 代码显式生成 SM89 SASS。使用 Debian 12 / glibc 2.36 交叉 sysroot。Debian 13 的较新 glibc 头在 `cospi` 等声明上与这版 CUDA 头冲突，切换测试 sysroot 即可复现构建，无需修改 CUDA 头或现场内核。[NVIDIA Ubuntu 22.04 构建机包](https://developer.download.nvidia.com/compute/cuda/repos/ubuntu2204/x86_64/) · [SBSA 交叉目标包](https://developer.download.nvidia.com/compute/cuda/repos/ubuntu2204/cross-linux-sbsa/)

| 产物 | 编译输入 | 本次验证 |
|---|---|---|
| `libhisparse_copy.so` | `spans.cpp`、`spans.cu`、共享 cudart | AArch64 ELF，依赖 `libcudart.so.12`，导出 host/device copy、map、unmap。SM89 行拷贝核有机器码。用 QEMU AArch64 加载该库并运行 `test_host_copy`，CPU 字节校验通过。 |
| `vllm_hisparse.o` | vLLM `4a96fd5304` 的实际 `hisparse_kernels.cu`、torch 2.14.0 头、cuBLAS 12.8.4.1 头。stable ABI 宏与 vLLM CMake 一致。 | AArch64 ELF 和 SM89 内核机器码。验证了该翻译单元，完整 `_C_stable_libtorch` 扩展的链接、注册与运行留在框架验收。 |
| `sglang_plan.o` | SGLang `39b824e6de` 的 HiSparse 模板、TVM FFI 0.1.11，以记录缺行计划并跳过内置搬运的配置实例化。 | AArch64 ELF 和 SM89 内核机器码。目标机需用相同模板参数、可见 SM89 和目标环境中的 NVCC 做实际 JIT 加载与执行。 |

三套产物均用 `cuobjdump --list-elf` 和 `--dump-sass` 核对。目标机用自身的 CUDA 12.8 编译时，可直接复用以下入口。分别在对应的 Python 环境执行 vLLM、SGLang 两行，或用 `TORCH_INCLUDE`、`CUBLAS_INCLUDE`、`TVM_FFI_ROOT` 指定配套头文件。[编译脚本](../../onload_tests/compile_cuda.sh)

```bash
export NVCC=/usr/local/cuda/bin/nvcc
"$NVCC" --version
out=/tmp/hisparse-sm89
onload_tests/compile_cuda.sh shared "$out"
onload_tests/compile_cuda.sh vllm "$out"
onload_tests/compile_cuda.sh sglang "$out"
for name in libhisparse_copy.so vllm_hisparse.o sglang_plan.o; do
  file "$out/$name"
  /usr/local/cuda/bin/cuobjdump --list-elf "$out/$name"
done
readelf -d "$out/libhisparse_copy.so"
```

在 x86_64 上复现本次交叉编译，`NVCC` 应指向构建机 Toolkit 的 NVCC。同一 Toolkit 下须有 `targets/sbsa-linux`。以下变量分别指向交叉 GCC sysroot 和独立解包的 NVIDIA cuBLAS SBSA 头。交叉 binutils 如有宿主共享库，再将其 x86_64 库目录加入构建进程的 `LD_LIBRARY_PATH`。

```bash
export NVCC_PREPEND_FLAGS="-target-dir sbsa-linux -ccbin $ARM_SYSROOT/usr/bin/aarch64-linux-gnu-g++-12 -Xcompiler=--sysroot=$ARM_SYSROOT -Xcompiler=-B$ARM_SYSROOT/usr/bin -Xcompiler=-mcpu=neoverse-n2"
export CUBLAS_INCLUDE="$CUBLAS_SBSA/targets/sbsa-linux/include"
```

## PyTorch 与真实执行的验收

共享库使用 C ABI 和 CUDA Runtime。对共享算子的合成测试，可在独立 CPython 3.11 环境选取官方 Linux aarch64 的 cu128 PyTorch（索引中有 `2.11.0+cu128`），以实际分配和 CUDA kernel 运行结果确认该构建覆盖 4090 D。vLLM 该检出要求 torch 2.14.0，默认 CUDA 13.2；SGLang 要求 torch 2.15.0，默认 Linux uv 源为 cu134。CUDA 13.x 的最低驱动系列为 580。整套框架要另行选择与 570 兼容的 CUDA 12.x PyTorch、配套的框架扩展和 attention backend，并验证其 SM89 支持。PyTorch 的 cu126 官方索引有 CPython 3.11 aarch64 的 torch 2.14.0，可作为独立框架构建的候选。算子单测环境与两套框架环境各自记录版本；本次交叉编译不代表全框架 wheel 已跑通。[PyTorch cu128 索引](https://download.pytorch.org/whl/cu128/torch/) · [cu126 索引](https://download.pytorch.org/whl/cu126/torch/) · [vLLM CUDA 依赖](https://github.com/bitianyuan123/vllm/blob/4a96fd530455dfd5cfd743eead7aa0fe08790b76/requirements/cuda.txt) · [SGLang 构建与包索引](https://github.com/bitianyuan123/sglang/blob/39b824e6de1ed4dd03719a5ad09ef32580584318/python/pyproject.toml) · [NVIDIA 驱动兼容表](https://docs.nvidia.com/deploy/cuda-compatibility/minor-version-compatibility.html)

4090 D 上可以单测搬运、前缀导入、驻留计划和合成 attention。当前 vLLM 的 `FlashMLASparseBackend` 将设备代数限制为 9 或 10，稀疏 FlashAttention 后端要求代数 9；4090 D 的代数为 8。整模型运行还涉及 attention backend 的硬件准入和显存容量。双机测试直接比较相同 top-k 的行值与合成 attention 输出，能独立覆盖本项目的关键路径。[FlashMLA 准入](https://github.com/bitianyuan123/vllm/blob/4a96fd530455dfd5cfd743eead7aa0fe08790b76/vllm/v1/attention/backends/mla/flashmla_sparse.py) · [稀疏 FlashAttention 准入](https://github.com/bitianyuan123/vllm/blob/4a96fd530455dfd5cfd743eead7aa0fe08790b76/vllm/v1/attention/backends/mla/flashattn_mla_sparse.py)

在 GPU 节点先明确设备和 wheel，再运行真实 GPU 校验。前置探针要成功，这样无设备时的 unittest skip 不会被计作通过。以下命令在工作区根目录执行。

```bash
nvidia-smi --query-gpu=name,driver_version --format=csv,noheader
export HISPARSE_OPS_LIBRARY=/tmp/hisparse-sm89/libhisparse_copy.so
python - <<'PY'
import torch
assert torch.cuda.is_available()
assert torch.cuda.get_device_capability() == (8, 9)
assert torch.version.cuda and torch.version.cuda.split('.')[0] == '12'
print(torch.__version__, torch.version.cuda, torch.cuda.get_arch_list())
assert (torch.arange(16, device="cuda") + 1).sum().item() == 136
PY
python -m unittest -v onload_tests.test_cuda
HISPARSE_TEST_REQUIRE_MAPPED=1 python -m unittest -v onload_tests.test_cuda
```

第一轮检查跨页行、分段布局、尾部哨兵和 stream 依赖。第二轮要求本机映射实际生效；若平台仅通过 staging，在记录中保留实际路径和失败原因。随后在同一 4090 D 上用普通 KVClient 和两个独立 worker 运行 prefill、跨请求导入、decode，记录冷页位置、URMA 端口计数、页字节、PCIe 有效行字节、结果校验和各段延迟。已有现场记录覆盖 GPU 节点同机的 RH2D 流水线往返。本次在开发机完成交叉编译和 QEMU 宿主入口验证，GPU 执行及物理 URMA 带宽等待目标双机测量。[目标双机测试步骤](../hisparse-阶段一开发与双机测试.md#双机功能测试) · [稳定版的数据路径](datasystem-b089.md#两段数据路径及其边界)
