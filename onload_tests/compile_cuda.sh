#!/usr/bin/env bash
set -euo pipefail

target=${1:?usage: compile_cuda.sh shared|vllm|sglang OUTPUT_DIRECTORY}
output=${2:?supply the build output directory}
mkdir -p "$output"
root=$(cd "$(dirname "$0")/.." && pwd)
compiler=${NVCC:-nvcc}
python_bin=${PYTHON:-python3}
flags=(-gencode=arch=compute_89,code=sm_89 -Xcompiler=-fPIC)
if [[ -n "${CCCL_INCLUDE:-}" ]]; then flags+=(-I"$CCCL_INCLUDE"); fi

case "$target" in
    shared)
        native="$root/hisparse_onload/native"
        "$compiler" "${flags[@]}" -std=c++17 -O3 --cudart=shared --shared \
            "$native/spans.cpp" "$native/spans.cu" -o "$output/libhisparse_copy.so"
        ;;
    vllm)
        torch_include=${TORCH_INCLUDE:-$("$python_bin" -c 'import torch; from pathlib import Path; print(Path(torch.__file__).parent / "include")')}
        if [[ -n "${CUBLAS_INCLUDE:-}" ]]; then flags+=(-I"$CUBLAS_INCLUDE"); fi
        "$compiler" "${flags[@]}" -std=c++17 -DUSE_CUDA -DTORCH_TARGET_VERSION=0x020B000000000000ULL \
            -I"$torch_include" -I"$root/vllm/csrc" -c "$root/vllm/csrc/hisparse_kernels.cu" \
            -o "$output/vllm_hisparse.o"
        ;;
    sglang)
        tvm_root=${TVM_FFI_ROOT:-$("$python_bin" -c 'from importlib.util import find_spec; from pathlib import Path; print(Path(find_spec("tvm_ffi").origin).parent)')}
        jit_dir="$root/sglang/python/sglang/kernels/jit"
        cat > "$output/sglang_plan.cu" <<'CPP'
#include <tvm/ffi/function.h>
#include "kvcacheio/hisparse.cuh"

namespace sglang {
TVM_FFI_DLL_EXPORT_TYPED_FUNC(load_cache_to_device_buffer,
    (load_cache_to_device_buffer<960,256,512,true,false,1,false,true,true,false,false>));
}
CPP
        "$compiler" "${flags[@]}" -std=c++20 -DSGL_CUDA_ARCH=890 --expt-relaxed-constexpr \
            --extended-lambda -I"$tvm_root/include" -I"$jit_dir/include" -I"$jit_dir/csrc" \
            -c "$output/sglang_plan.cu" -o "$output/sglang_plan.o"
        ;;
    *) echo "unknown target: $target" >&2; exit 2 ;;
esac
