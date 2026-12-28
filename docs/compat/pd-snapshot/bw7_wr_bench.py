"""Build a CPU-only comparison of two DS ReadWork implementations with mock segment lookup and no DMA."""
import argparse
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory


B089 = "72f00193a6cf54e31d1abb920f025ab10d8c7d0e"
MAINLINE = "294187354e3b5195c24174bf816a06ab0745aae4"


def select_baseline(repo):
    candidates = [ref for ref in (B089, MAINLINE)
                  if subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", ref, "HEAD"],
                                    stderr=subprocess.DEVNULL).returncode == 0]
    if len(candidates) != 1:
        raise SystemExit("Cannot identify one BW6 baseline. Fetch its history or specify --baseline.")
    return candidates[0]


def extract(source):
    start = source.index("struct ReadWork")
    return source[start:source.index("\n};", start)+3]


def run(repo, include, compiler, baseline):
    unit = Path("src/datasystem/common/rdma/urma_manager.cpp")
    ref = subprocess.check_output(["git", "-C", repo, "show", f"{baseline}:{unit}"], text=True)
    old = extract(ref).replace("struct ReadWork", "struct OldReadWork", 1)
    new = extract((repo/unit).read_text())
    template = Path(__file__).with_suffix(".cpp.in").read_text()
    header = (repo/unit.parent/"native_read_plan.h").read_text()
    ids = "uint64_t firstId" in header and "uint64_t Key(" in header
    print(f"baseline={baseline}", flush=True)
    with TemporaryDirectory() as tmp:
        src = Path(tmp)/"bench.cpp"
        exe = Path(tmp)/"bench"
        src.write_text(template.replace("// INSERT_READ_WORK", old+"\n"+new))
        subprocess.run([compiler, "-O2", f"-DDS_CHAIN_IDS={int(ids)}", "-std=gnu++17", "-pthread", "-UNDEBUG", "-I", repo/"src", "-I", include,
                        src, "-o", exe], check=True)
        subprocess.run([exe], check=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ds", type=Path, required=True)
    p.add_argument("--include", type=Path, required=True, help="directory containing ub/umdk/urma/urma_types.h")
    p.add_argument("--compiler", default="g++")
    p.add_argument("--baseline", help="BW6 source commit, detected from the DS checkout by default")
    args = p.parse_args()
    run(args.ds, args.include, args.compiler, args.baseline or select_baseline(args.ds))
