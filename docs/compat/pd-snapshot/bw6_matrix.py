"""One named case on one endpoint. Print plans with --plan-only before starting a paired run."""
import argparse
import json
import os
from pathlib import Path
import time

import bw5_native as native


def matrix():
    cases = {}
    for size in (584, 1168, 2320, 4640, 9280, 18560, 2097152):
        for chain in (1, 8, 32):
            n = max(4096, min(1048576, (1 << 30)//size//32*32))
            cases[f"pt-{size}-{chain}"] = f"--tool perftest --chain {chain} --bytes {size} --iterations {n}"
    cases["pt-write"] = "--tool perftest --op write"
    cases["pt-q32"] = "--tool perftest --cq-mod 32"
    cases.update({
        "small": "--requests 4 --pages 128 --rows 256",
        "large": "",
        "input": "--pattern input",
        "gap": "--gap 584",
        "split": "--split",
        "fixed": "--reuse",
        "sat": "--replay",
        "sat-small": "--replay --requests 4 --pages 128 --rows 256",
        "sat-long": "--replay --burst 8",
        "sat-gap": "--replay --gap 584",
        "sat-split": "--replay --split",
        "sat-input": "--replay --pattern input",
        "sat-packed": "--replay --pattern packed",
        "big": "--replay --pattern packed --rows 16 --bytes 1048576 --chain 16 --depth 16",
    })
    for k in (1, 2, 4, 8, 13):
        cases[f"write{k}"] = f"--op write --group {k}"
        cases[f"sat-write{k}"] = f"--op write --group {k} --replay"
    for j in (1, 2, 4, 8):
        cases[f"fixed-j{j}"] = f"--replay --depth 512 --jettys {j}"
        cases[f"scale-j{j}"] = f"--replay --depth {j*512} --jettys {j}"
    for key, rows, size, chain, depth, pattern in (
        ("block",16,262144,16,16,"packed"), ("short",24,584,32,32,"strided"),
        ("one",1,434496,1,1,"packed"), ("parts",24,18104,32,32,"strided"),
        ("rows",744,584,32,512,"strided"), ("lines",744,584,32,512,"packed"),
        ("c4",8192,584,32,2048,"strided"), ("c656",8192,656,32,2048,"strided"),
        ("c1968",8192,1968,32,2048,"strided")):
        cases[key] = f"--pattern {pattern} --rows {rows} --bytes {size} --chain {chain} --depth {depth} --jfs {max(1024,depth)}"
    flow = ("--memory --pattern strided --rows 8192 --source-slots 131072 --source-stride 584 "
            "--jettys 4 --depth 2048 --jfs 4096 --jfc 8192 --chain 128 --poll 64 --burst 4 --steps 512")
    cases["roll-control"] = flow + " --replay"
    cases["roll"] = flow + " --stream"
    cases["roll-index"] = "--stream --burst 4 --chain 128 --depth 2048 --jfs 4096 --jfc 8192 --jettys 4 --steps 512 --poll 64"
    cases["roll-small"] = "--stream --burst 16 --chain 32 --requests 4 --pages 128 --rows 256 --steps 2048 --poll 32"
    for size in (584, 656, 1968):
        cases[f"roll-{size}"] = (flow + f" --stream --bytes {size} --source-stride {size} "
                                "--pool 268435456 --issuers 2")
    cases["sq"] = cases["roll-584"] + " --exclusive --source-seed 1337 --steps 2048"
    for pitch in (584, 640, 4096, 65536, 65600, 262144):
        cases[f"pitch-{pitch}"] = (flow + f" --stream --pool 268435456 --source-reg-mib 2048 --source-slots 8192 --source-stride {pitch}")
    cases["span-10g"] = (flow + " --stream --source-seed 1337 --pool 268435456 "
                          "--source-reg-mib 10240 --source-slots 262144 --source-stride 40960")
    for j in (1,2,4,8):
        cases[f"deep-j{j}"] = (flow + f" --stream --jettys {j} --depth {j*4096}")
    for group in (1,2,4,8,13):
        cases[f"roll-write{group}"] = flow + f" --stream --op write --group {group}"
    return cases


def command(opts, extra):
    parameters = matrix()[opts.case].split()
    pt = "perftest" in parameters
    path = opts.pt if pt else opts.probe
    native.check(path and opts.trial > 0, "missing binary or nonpositive trial")
    protected = {"--config","--trial","--side","--binary","--out","--tool","--plan-only"}
    native.check(not any(x.partition("=")[0] in protected for x in extra), "reserved matrix option")
    args = native.arguments(["--trial",str(opts.trial),"--config",str(opts.config),"--side",opts.side,
                             "--binary",str(path),"--paths",opts.paths,"--port",str(opts.port),
                             "--out",str(opts.root / f"t{opts.trial}-{opts.side}"), *parameters, *extra])
    args.plan_only = opts.plan_only
    if "," in args.paths and not args.start and not pt and (args.side == "A") == (args.op == "read"):
        args.start = int(time.time()) + 12
    return args


def main():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--case", choices=matrix(), required=True)
    p.add_argument("--side", choices=["A","B"], required=True)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--trial", type=int, required=True)
    p.add_argument("--paths", required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--probe", type=Path)
    p.add_argument("--pt", type=Path)
    p.add_argument("--plan-only", action="store_true")
    opts, extra = p.parse_known_args()
    args = command(opts,extra)
    print(json.dumps(native.run(args), separators=(",",":")))


if __name__ == "__main__":
    os.umask(0o077)
    main()
