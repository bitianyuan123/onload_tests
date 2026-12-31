"""Attribute futex calls with bounded, process-specific uprobes on the SHM binding."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

from probe_pd import require
from bw29_bpf_report import SITES, report

PROBE = Path(__file__).resolve()


def symbols(library, ticket):
    lines = subprocess.check_output(["nm", "-C", "-n", "--defined-only", library], text=True)
    ns = "datasystem::native_rows::ReadLane::"
    names = {1: ns + "Submit(", 3: "RowTicket::Wait()", 4: "RowTicket::Retire(bool)", 5: "RowTicket::Drain()"}
    if ticket:
        names.update({6: ns + "DirectJob<SubmitIndexedPairs(", 7: ns + "DirectJob<RowTicket::Retire("})
    else:
        names.update({6: ns + "Job<RowReadResult>", 7: ns + "Job<std::pair<unsigned long, unsigned long>"})
    found = {k: set() for k in names}
    for line in lines.splitlines():
        fields = line.split(None, 2)
        if len(fields) != 3 or fields[1] not in ("t", "T", "W"):
            continue
        addr, _, name = fields
        for k, pattern in names.items():
            if name.startswith(pattern) and (
                name.endswith(">::Run()")
                if k in (6, 7)
                else name.endswith("bool, bool)")
                if k == 1
                else name == pattern
            ):
                found[k].add(int(addr, 16))
    for k, v in found.items():
        require(len(v) == 1, f"missing or ambiguous uprobe {SITES[k]}")
    return {k: hex(v.pop()) for k, v in found.items()}


def program(library, ticket, mutex):
    probes = []
    require(re.fullmatch(r"[/a-zA-Z0-9_.+-]+", str(library)), "use a simple path")
    for site, offset in symbols(library, ticket).items():
        expr = "(@scope[tid] == 4 ? 2 : 1)" if site == 1 else str(site)
        state = "@submit[tid]" if site == 1 else "@scope[tid]"
        probes.append(f"""uprobe:{library}:{offset} /pid == cpid && @phase == 1/
{{ {state} = {expr}; @calls[tid, {state}] = count(); }}
uretprobe:{library}:{offset} /pid == cpid && @phase == 1/
{{ @returns[tid, {state}] = count(); delete({state}); }}""")
    probes.append("""uprobe:libc:pthread_once /pid == cpid && @phase == 1 && @scope[tid] >= 6/
{ @once[tid] = (uint64)arg0; }
uretprobe:libc:pthread_once /pid == cpid && @once[tid]/ { delete(@once[tid]); }""")
    probes.append("""uprobe:libc:pthread_cond_wait /pid == cpid && comm == "ds-row-reader"/
{ @lane_mutex[tid] = (uint64)arg1; }""")
    if mutex:
        probes.append("""uprobe:libc:pthread_mutex_lock,uprobe:libc:pthread_mutex_unlock /pid == cpid && @phase == 1/
{ @mutex[tid] = (uint64)arg0; }
uretprobe:libc:pthread_mutex_lock,uretprobe:libc:pthread_mutex_unlock /pid == cpid && @mutex[tid]/
{ delete(@mutex[tid]); }""")
    else:
        probes.append("BEGIN { @mutex[tid] = (uint64)0; }")
    return PROBE.with_suffix(".bt").read_text().replace("__PROBES__", "\n".join(probes))


def sample(a):
    import bw20_linear as sdk
    import bw21_shm as shm

    sys.path.insert(0, str(a.binding.resolve()))
    import rows_memory

    for flag in (
        "COMPACT_CHUNKS",
        "BATCH_SCOPE",
        "SHARED_SNAPSHOT",
        "DENSE_PLAN",
        "COMPACT_PLAN",
        "PHYSICAL_INDEX",
        "LINEAR_PLAN",
        "FAST_ROWS",
        "SPARSE_TAIL",
        "OWNER_RETIRE",
        "PAIR_SNAPSHOT",
        "FUSED_ACQUIRE",
    ):
        os.environ["DS_NATIVE_READ_" + flag] = "1"
    os.environ.update(
        DS_NATIVE_READ_LANE_NOTIFY=a.code[0],
        DS_NATIVE_READ_LANE_TICKET=a.code[1],
        DS_NATIVE_READ_CONCURRENCY="2",
        DS_NATIVE_READ_ASYNC_THREADS="2",
        DS_NATIVE_READ_LANE_STATS="0",
        BW25_REFILL="0",
    )
    require(len(os.getenv("DS_NATIVE_READ_ASYNC_CPUS", "").split(",")) == 2, "specify two reader cores")
    shape = sdk.Shape(16, 16384, 2027, a.waves, 512)
    geometry = shm.Shape(16, 64, 16384, 512, 2027, "linear")
    inputs = [sdk.window(shape, i) for i in range(a.waves)]
    with shm.admitted(a.ds.resolve(), rows_memory, geometry) as (store, table, _):
        elapsed = cpu = 0
        for i in range(-16, a.waves):
            if i == 0:
                if a.caller is not None:
                    require(a.caller in os.sched_getaffinity(0), "caller CPU not allowed")
                    os.sched_setaffinity(0, {a.caller})
                os.write(1, b"[" * 20 + b"\n")
            data = sdk.sample(store, table, shape, *inputs[i], None, 2, True)
            counters = data["sdk"]
            require(
                counters["read_index_async_retired"]
                == counters["read_index_async_owner"]
                == counters["read_index_async_calls"]
                == 2
                and not store.window_used,
                "incomplete read",
            )
            if i >= 0:
                (wave,) = data["waves"]
                elapsed += wave["ns"] + wave["release_ns"]
                cpu += wave["cpu_ns"] + wave["release_cpu_ns"]
        os.write(1, b"]" * 21 + b"\n")
        print(f"LEDGER {a.waves} {elapsed} {cpu}", flush=True)


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("code", choices=("00", "01", "10", "11"))
    p.add_argument("--waves", type=int, choices=(16, 128, 256, 512, 1024), default=256)
    p.add_argument("--out", type=Path)
    p.add_argument("--mutex", action="store_true")
    p.add_argument("--child", action="store_true")
    p.add_argument("--cpus")
    p.add_argument("--caller", type=int)
    a = p.parse_args()
    if a.child:
        sample(a)
        return
    require(a.out and a.cpus and re.fullmatch(r"[0-9,-]+", a.cpus), "need --out and --cpus")
    a.out.mkdir(mode=0o700)
    script = a.out / "diag.bt"
    library = a.binding.resolve() / "rows_memory.so"
    script.write_text(program(library, a.code[1] == "1", a.mutex))
    args = [
        "taskset",
        "-c",
        a.cpus,
        sys.executable,
        "-B",
        str(PROBE),
        str(a.ds.resolve()),
        str(a.binding.resolve()),
        a.code,
        "--child",
        "--waves",
        str(a.waves),
    ]
    if a.caller is not None:
        args.extend(["--caller", str(a.caller)])
    require(all(re.fullmatch(r"[/a-zA-Z0-9_.,+-]+", arg) for arg in args), "use simple paths")
    with (a.out / "raw.private").open("x") as f, (a.out / "err.private").open("x") as err:
        subprocess.run(
            ["bpftrace", "-q", "-c", " ".join(args), script], stdout=f, stderr=err, check=True, timeout=60
        )
    report(a.out, a.waves, a.code, a.mutex)


if __name__ == "__main__":
    main()
