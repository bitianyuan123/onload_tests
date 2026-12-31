"""Attribute a single SDK leg and one observer at a time. Never add concurrent CPU times to wall time."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from math import ceil
import json
from pathlib import Path
import re
from statistics import mean

from bw23_review import inspect_sdk
from bw23_system import clean_label, verify_detail
from probe_pd import require
import profile_samples


def work(path):
    row, detail = inspect_sdk(json.loads(path.read_bytes()), True)
    ordered = sorted(detail["windows"], key=lambda x: x["read_ns"] + x["release_ns"])
    n = len(ordered)
    require(n >= 128, "short SDK series")

    def subset(values):
        read = mean(x["read_ns"] for x in values)
        release = mean(x["release_ns"] for x in values)
        cpu = mean(x["process_cpu_ns"] + x["release_cpu_ns"] for x in values)
        return dict(n=len(values), read_us=read/1000, release_us=release/1000, total_us=(read+release)/1000,
                    process_cpu_us=cpu/1000, mean_busy_cores=cpu/(read+release),
                    cpu_ns_per_row=cpu/(64*row["batch"]))

    middle = subset(ordered[n//4:3*n//4])
    tail = ordered[ceil(.99*n)-1:]
    slow = subset(tail)
    fields = ("context", "batch", "chunk", "seed", "read_release_GBps", "read_release_p99_us",
              "series_GBps", "outside_read_cpu_us", "admit_ns", "build_ns", "retire_ns", "plan_us", "native_us",
              "peak_inflight", "max_overlap", "index_bytes", "wr", "posts", "sq_ring_refills")
    return dict(workload={k: row[k] for k in fields}, profile=detail["profile_label"],
                all=subset(ordered), middle=middle, at_or_above_p99=slow,
                excess_us={k: slow[k]-middle[k] for k in ("read_us", "release_us", "total_us")},
                tail_steps=[x["step"] for x in tail])


class Phases:
    def __init__(self, doc, ledger, window):
        require(doc["clock"] == "CLOCK_MONOTONIC" and doc["pid"] == ledger["pid"]
                and doc["shape"] == ledger["shape"] and doc["io_only"] == ledger["diag_io_only"]
                and doc["turns"] > 0 and len(doc["spans"]) == doc["turns"] *
                len(ledger["samples"][0].get("waves") or ledger["samples"][0]["calls"]), "wrong phase trace")
        self.spans = doc["spans"]
        self.starts = []
        prev = window["start_ns"]
        for a, b, c, d in self.spans:
            require(prev <= a < b <= c < d <= window["end_ns"], "overlapping or out-of-window trace")
            self.starts.append(a)
            prev = d

    def at(self, stamp):
        i = bisect_right(self.starts, stamp) - 1
        if i < 0:
            return "outside"
        _, done, releasing, retired = self.spans[i]
        if stamp < done:
            return "read"
        if stamp < releasing:
            return "verify_and_bookkeeping"
        return "release" if stamp < retired else "outside"

    def duration(self, begin, end):
        result = Counter(outside=end-begin)
        for a, b, c, d in self.spans:
            for name, left, right in (("read", a, b), ("verify_and_bookkeeping", b, c), ("release", c, d)):
                ns = max(0, min(end, right)-max(begin, left))
                result[name] += ns
                result["outside"] -= ns
        return dict(result)


def by_phase(lines, phases, begin, end):
    counts, unknown, events = Counter(), Counter(), Counter()
    funcs, offsets, unresolved_dso = defaultdict(Counter), defaultdict(Counter), defaultdict(Counter)
    for line in lines:
        m = re.match(r"^\s*(\d+)\.(\d{9}):\s+(.*)$", line)
        if not m:
            continue
        t = int(m[1])*10**9 + int(m[2])
        if not begin <= t < end:
            continue
        phase = phases.at(t)
        sample = profile_samples.SAMPLE.fullmatch(m[3].strip())
        require(sample, "malformed instruction record")
        loc = profile_samples.LOCATION.fullmatch(sample[2])
        counts[phase] += 1
        events[clean_label(sample[1])] += 1
        if not loc or loc[1].startswith(("[unknown]", "0x")):
            unknown[phase] += 1
            unresolved_dso[phase][clean_label(Path(sample[3]).name)] += 1
            continue
        f = clean_label(Path(sample[3]).name), clean_label(loc[1])
        funcs[phase][f] += 1
        offsets[phase][(*f, "0x"+loc[2])] += 1
    require(counts, "no samples in application interval")
    return dict(events=dict(events), phases={
        k: dict(samples=n, unresolved=unknown[k], unresolved_modules=unresolved_dso[k].most_common(8),
                functions=funcs[k].most_common(10),
                instructions=offsets[k].most_common(10)) for k, n in counts.items()})


def footprint(lines, phases, begin, end, line_bytes, page_bytes):
    require(line_bytes > 0 and page_bytes >= line_bytes, "invalid geometry")
    data = defaultdict(lambda: (Counter(), Counter()))
    invalid = 0
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = re.fullmatch(r"\s*(\d+)\.(\d{9}):\s+(?:0x)?([0-9a-fA-F]{1,16})\s*", line)
        require(m, "unsupported SPE time,addr format")
        t = int(m[1])*10**9 + int(m[2])
        if not begin <= t < end:
            continue
        addr = int(m[3], 16)
        if not addr:
            invalid += 1
            continue
        cache, page = data[phases.at(t)]
        cache[addr//line_bytes] += 1
        page[addr//page_bytes] += 1
    require(data, "no usable sampled addresses")
    result = {}
    for phase, (cache, page) in data.items():
        n = sum(page.values())
        result[phase] = dict(samples=n, distinct_lines=len(cache), distinct_pages=len(page),
                             top16_page_share=sum(v for _, v in page.most_common(16))/n)
    return dict(line_bytes=line_bytes, page_bytes=page_bytes, zero_addresses=invalid, phases=result)


def system(path, line_bytes=None, page_bytes=None):
    obs = json.loads(path.read_bytes())
    root = path.parent.parent
    require(obs["status"] == "pass" and (root/"app.exit").read_text().strip() == "0", "incomplete observation")
    kind, detail = obs["kind"], obs["detail"]
    verify_detail(kind, detail)
    candidates = list((root/"linear").glob("b*.json"))
    if (root/"shm.private").is_file():
        candidates.append(root/"shm.private")
    require(len(candidates) == 1, "one workload per observer required")
    ledger = json.loads(candidates[0].read_bytes())
    phases = Phases(json.loads((root/"window/phases.private").read_bytes()), ledger, obs["window"])
    a, b = obs["begin_ns"], obs["end_ns"]
    require(obs["window"]["start_ns"] <= a < b <= obs["window"]["end_ns"], "unmatched system clock")
    private = path.parent / "private"
    totals = obs["threads"]["totals"]
    result = dict(schema=ledger["schema"], kind=kind, case=obs["case"], trial=obs["trial"], interval_ns=b-a,
                  phase_ns=phases.duration(a, b), threads=totals, schedstats=obs["schedstats"],
                  mean_busy_cores=totals["runtime_ns"]/(b-a))
    if kind == "stat":
        c = {k: v["value"] for k, v in detail["counters"].items()}
        result.update(ipc=c["instructions"]/c["cycles"], cache_mpki=1000*c["cache-misses"]/c["instructions"],
                      cache_miss_fraction=c["cache-misses"]/c["cache-references"] if c["cache-references"] else None)
    elif kind in ("cpu", "cache", "spe"):
        with (private/"script").open(errors="replace") as source:
            result["hotspots"] = by_phase(source, phases, detail["begin_ns"], detail["end_ns"])
        if kind == "spe":
            result["source"] = detail["memory"]
            if (private/"addresses.private").exists():
                require(line_bytes and page_bytes, "supply CPU cache line size and OS page size")
                try:
                    with (private/"addresses.private").open() as source:
                        result["sampled_virtual_footprint"] = footprint(source, phases, a, b, line_bytes, page_bytes)
                except RuntimeError as exc:
                    result["footprint_gap"] = str(exc)
            else:
                result["footprint_gap"] = "no decoded SPE addresses"
    elif kind in ("bpf", "syscalls", "sched", "ftrace", "ummu"):
        result["observation"] = detail
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sdk", type=Path, nargs="+", default=[])
    p.add_argument("--system", type=Path, nargs="+", default=[])
    p.add_argument("--line-bytes", type=int)
    p.add_argument("--page-bytes", type=int)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    require(a.sdk or a.system, "no input")
    with a.out.open("x") as output:
        for kind, paths in (("sdk", a.sdk), ("system", a.system)):
            for path in paths:
                item = work(path) if kind == "sdk" else system(path, a.line_bytes, a.page_bytes)
                print(json.dumps(dict(scope=kind, **item), allow_nan=False, separators=(",", ":")), file=output)


if __name__ == "__main__":
    main()
