"""Compile representative resident plans without loading a driver or launching kernels."""

import argparse
import json


def compile_all(sm=89):
    import triton
    from triton.backends.compiler import GPUTarget
    from triton.compiler import ASTSource

    from hisparse_onload import _device_plan_kernels as kernels

    target = GPUTarget("cuda", sm, 32)
    compiled = []

    def build(fn, types, constants):
        names = fn.arg_names
        signature = dict(
            zip(names, types + ["constexpr"] * len(constants), strict=True)
        )
        kwargs = dict(zip(names[len(types) :], constants, strict=True))
        result = triton.compile(
            ASTSource(fn, signature=signature, constexprs=kwargs), target=target
        )
        if not result.asm["cubin"]:
            raise RuntimeError(f"{fn.__name__} did not produce a CUDA binary")
        compiled.append(fn.__name__)

    for index in ("*i32", "*i64"):
        build(kernels._clear, ["*i32", "*i32", "*i32", "i32", "i32"], [32, 128])
        build(kernels._mask, ["*i32", index, "i32"], [256])
        metadata = ["*i32", "*i32", index, "*i32", "*i32", "*i32"]
        for mapped in (False, True):
            block = 32 if mapped else 1
            build(
                kernels._validate,
                metadata + ["i32", "i64", "i64", "i32", "i32"],
                [32, mapped, block, 128],
            )
            for width, group in ((584, 1), (1152, 8)):
                build(
                    kernels._copy,
                    ["*u8", "*u8"] + metadata + ["i64"] * 5,
                    [
                        32,
                        mapped,
                        block,
                        32,
                        32,
                        width,
                        triton.next_power_of_2(width),
                        group,
                    ],
                )
    return {
        "sm": sm,
        "triton": triton.__version__,
        "builds": len(compiled),
        "kernels": sorted(set(compiled)),
        "executed_on_gpu": False,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sm", type=int, default=89)
    print(json.dumps(compile_all(**vars(parser.parse_args()))))
