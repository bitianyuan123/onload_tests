"""Paired CPU-only index and SHM replay. No Worker, URMA, GPU or timing claims about them."""

import argparse
import csv
import io
import json
import os
from pathlib import Path
from statistics import median
from subprocess import check_output, run
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
ARMS = (0, 1, 1, 0)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def environment(library):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1",
               HISPARSE_CPU_PLANS="1", HISPARSE_OPS_LIBRARY=str(library), PYTHONPATH=f"{REPO}:{HERE}")
    for k in ("FAST_ROWS", "DENSE_PLAN", "RADIX_SORT", "ROW_SORT", "ROW_MASK", "LINEAR_PLAN",
              "PHYSICAL_INDEX", "BOUND_PLAN", "COMPACT_PLAN", "FUSED_PLAN", "PLAN_THREADS", "PLAN_TRACE"):
        env["DS_NATIVE_READ_" + k] = "1"
    env.update(DS_NATIVE_READ_C4_PLANES="0", DS_NATIVE_READ_CONCURRENCY="2")
    return env


def replay(args, tmp):
    env = environment(tmp / "libplan.so")
    pin = ["taskset", "-c", str(args.cpu)]
    compiler = [env.get("CXX", "g++"), "-std=c++17", "-O3", "-g0"]
    run(compiler + ["-fPIC", "-shared", REPO / "hisparse_onload/native/spans.cpp", "-o",
                    env["HISPARSE_OPS_LIBRARY"]], check=True)
    run(compiler + ["-pthread", "-I", args.ds / "src", "-DBW20_LINEAR_BYTES=656", "-DBW21_PROFILE",
                    HERE / "bw19_cpu_bench.cpp", "-o", tmp / "probe"], check=True)
    binding = args.binding or tmp
    if not args.binding:
        run([sys.executable, "-c", "from measure_rows_cpu import build; from pathlib import Path; import sys; "
             "build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)",
             args.ds, tmp, args.includes], env=env, check=True)
    refs = {}
    for leg, arm in enumerate(ARMS, 1):
        env["DS_NATIVE_READ_PARENT_SLOTS"] = str(arm)
        data = check_output(pin + [tmp / "probe"], env=env, text=True)
        shapes = set()
        for row in csv.DictReader(io.StringIO(data)):
            key = tuple(row[k] for k in ("batch", "miss", "pages", "working_pages"))
            proof = (row["checksum"], row["total_keys"], row["fused_hits"], row["mask_hits"])
            require(key not in shapes and refs.setdefault(key, proof) == proof, "unpaired CPU plan")
            shapes.add(key)
            yield ("plan", leg, arm, *key, 128, int(row["bind_ns"]), int(row["total_ns"]), "", "", row["checksum"])
        require(len(shapes) == len(refs) == 9, "missing plan shape")
    for batch, misses, context, chunk in ((4, 64, 4096, 128), (8, 128, 32768, 512)):
        for leg, arm in enumerate(ARMS, 1):
            env["DS_NATIVE_READ_PARENT_SLOTS"] = str(arm)
            path = tmp / f"b{batch}-{leg}.json"
            run(pin + [sys.executable, HERE / "bw21_shm.py", args.ds, "--binding", binding, "--batch", str(batch),
                       "--miss", str(misses), "--context", str(context), "--chunk", str(chunk),
                       "--steps", str(args.steps), "--output", path], check=True, env=env, stdout=sys.stderr)
            doc = json.loads(path.read_text())
            proof = (doc["trace"], doc["binding_sha256"], doc["shape"])
            samples = doc["samples"]
            require(refs.setdefault(batch, proof) == proof and len(samples) == args.steps and doc["helper"]
                    and doc["plan_helper"] and int(doc["policy"]["PARENT_SLOTS"]) == arm, "unpaired SHM replay")
            for s in samples:
                require(s["calls"] == 2 and s["payload"] == batch * misses * 656
                        and s["shm_physical_keys"] == s["keys"]
                        and 0 <= s["shm_identity_hits"] <= s["shm_physical_hits"] <= s["keys"]
                        and s["shm_physical_hits"] and bool(s["shm_identity_hits"]) == bool(arm),
                        "missing indexed SHM lookup or inactive arm")
            yield ("shm", leg, arm, batch, misses, context // 64, context // 64, args.steps,
                   median(s["shm_lookup_ns"] for s in samples), median(s["active_ns"] for s in samples),
                   sum(s["shm_physical_hits"] for s in samples), sum(s["shm_identity_hits"] for s in samples),
                   doc["trace"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--steps", type=int, default=64)
    parser.add_argument("--cpu", type=int, required=True)
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--includes", type=Path)
    src.add_argument("--binding", type=Path)
    args = parser.parse_args()
    require(1 <= args.steps <= 1024 and args.cpu in os.sched_getaffinity(0), "invalid steps or CPU")
    args.ds = args.ds.resolve()
    with TemporaryDirectory() as tmp:
        results = list(replay(args, Path(tmp)))
    with args.output.open("x", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(("workload", "leg", "parent_slots", "batch", "miss", "pages", "working_pages", "steps",
                         "lookup_p50_ns", "active_p50_ns", "binding_hits", "identity_hits", "trace_or_checksum"))
        writer.writerows(results)


if __name__ == "__main__":
    main()
