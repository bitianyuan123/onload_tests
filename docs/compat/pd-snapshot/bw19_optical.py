"""Recheck the expanded BW17 optical delivery offline. Export only measured quantities and trial IDs."""
import argparse
import json
import re
from pathlib import Path
from statistics import mean, median

from bw5_native import check
from bw16_archive import sections
from bw18_recheck import optical17


def measurements(lines):
    results = {}
    for _, text in lines:
        item = re.fullmatch(r"T(\d+) A (?:RUN rc 0 GB/s ([\d.]+)|rc [1-9]\d* RAW:.*)", text)
        if item:
            trial = int(item[1])
            check(trial not in results, "duplicate trial within measurement section")
            results[trial] = None if item[2] is None else float(item[2])
    return results


def abba(rates, first):
    ids = list(range(first, first+8))
    missing = [i for i in ids if rates[i] is None]
    complete = [block for block in (ids[:4], ids[4:]) if not set(block).intersection(missing)]
    a = [rates[block[j]] for block in complete for j in (0, 3)]
    b = [rates[block[j]] for block in complete for j in (1, 2)]
    delta = [round(100*((rates[j]+rates[k])/(rates[i]+rates[l])-1), 2) for i, j, k, l in complete]
    return dict(first=first, failed=missing, complete=len(complete), delta_pct=delta,
                A=round(mean(a), 3) if a else None, B=round(mean(b), 3) if b else None)


def stage_656(rows, outcomes):
    groups = {}
    rates = dict(outcomes)
    for r in rows:
        i = r["trial"]
        if i < 201701:
            continue
        if 202201 <= i <= 202208:
            rates[i] = r["GBps"]
        check(i not in groups and i in rates and rates[i] is not None and abs(r["GBps"]-rates[i]) <= .0051,
              "656 rate disagrees with trial outcome")
        check((int(r["steps"]), int(r["rows_per_ctx"]), int(r["issuers_per_ctx"])) == (65536, 4096, 4),
              "unexpected 656 shape")
        q, depth = int(r["sq_per_ctx"]), int(r["W_per_ctx"])
        check(depth % q == 0, "bad depth partition")
        groups[i] = (q, depth, r["notify"])
    report = []
    for start in range(201701, 202202, 100):
        result = abba(rates, start)
        result["rate_source"] = "summary" if start == 202201 else "run"
        for arm, positions in (("A", (0, 3, 4, 7)), ("B", (1, 2, 5, 6))):
            configs = {groups[start+p] for p in positions if rates[start+p] is not None}
            check(len(configs) == 1, "missing or nonuniform 656 arm")
            q, depth, notify = configs.pop()
            result[arm+"_config"] = dict(q=q, W=depth, credit_per_sq=depth//q, notify=notify)
        report.append(result)
    return report


def four_flow_summaries(lines):
    runs = {}
    for _, line in lines:
        if "u0,u1,u2,u3 size=584" not in line:
            continue
        m = re.fullmatch(r"T(\d+) u0,u1,u2,u3 size=584 rows=(\d+) q=(\d+) t=(\d+) W=(\d+) steps=(\d+) "
                         r"notify=plain \| GB/s=([.\d]+) wall_ms=(\d+) all_active=([.\d]+) per_flow=\[[.\d, ]+\]", line)
        check(m, "unknown four-flow summary")
        i, rows, q, t, w, steps = map(int, m.groups()[:6])
        gbps, ms, active = float(m[7]), int(m[8]), float(m[9])
        check(ms > 0 and i not in runs and abs(584*4*rows*4*steps/(ms*1e6)-gbps) <= .0051+.51*gbps/ms,
              "four-flow payload/clock mismatch for burst 4")
        runs[i] = dict(rows_per_ctx=rows, q=q, t=t, W=w, steps=steps, GBps=gbps, wall_ms=ms, active=active)
    expected = set(range(201400, 201408)) | set(range(201601, 201609)) | {202304, 202305, 202306}
    check(set(runs) == expected, "missing four-flow series")
    return runs


def pages(parts):
    recorded = measurements(parts["pages2.log"])
    seen = set()
    for _, line in parts["page-arms.txt"]:
        m = re.fullmatch(r"T(\d+) pages=(\d+) src_thp=(\w+) dst_thp=(\w+) src_huge=(\d+) dst_huge=(\d+) "
                         r"\| GB/s=([.\d]+) \| A thp=(\w+) hugetlb=(\d+) \| B thp=(\w+) hugetlb=(\d+)", line)
        check(m, "unexpected page summary")
        i = int(m[1])
        check(i not in seen and recorded[i] is not None and abs(recorded[i]-float(m[7])) <= .0051,
              "duplicate page trial or rate mismatch")
        seen.add(i)
        for requested, huge, observed, explicit in ((m[3], m[5], m[10], m[11]), (m[4], m[6], m[8], m[9])):
            target = "hugetlb" if int(huge) else "full" if requested == "on" else "none"
            check(observed == target and int(explicit) == bool(int(huge)), "CPU backing disagrees with request")
        treatment = i % 100 in (2, 3, 6, 7)
        check(int(m[2]) == (2048 if i < 204800 else 256 if i < 204900 and not treatment else 4096)
              and (m[3] == "on") == (i//100 == 2049 and treatment)
              and (m[4] == "on") == (i//100 == 2050 and treatment)
              and (int(m[5]), int(m[6])) == (0, 512 if i//100 == 2047 and treatment else 0),
              "unexpected page ABBA order")
    check(seen == {i+j for i in range(204701, 205002, 100) for j in range(8)}, "missing page evidence")
    extra = measurements(parts["pages3.log"])
    return dict(with_cpu_backing=[abba(recorded, i) for i in range(204701, 205002, 100)],
                planned_only=[abba(extra, i) for i in range(206001, 206802, 100)])


def locality(parts):
    runs = measurements(parts["pages6.log"])
    knees, nodes = {}, {}
    b_run = {}
    for name in ("pages7.log", "pages9.log"):
        for _, line in parts[name]:
            match = re.fullmatch(r"T(\d+)-B-r(\d) t(\d+) A RUN rc 0 GB/s ([\d.]+)", line)
            if match:
                b_run[int(match[3])] = int(match[1]), int(match[2]), float(match[4])
    for _, line in parts["knee-pages.txt"]:
        if line.startswith("knee "):
            _, idx, t, q, w, chain, rate = line.split()
            i, t, q, w, chain = map(int, (idx, t, q, w, chain))
            check(i not in knees and w % (q*chain) == 0 and q % t == 0, "bad knee geometry")
            check(rate == "FAILED(collision)" if runs[i] is None else abs(float(rate)-runs[i]) <= .0051,
                  "knee rate or status mismatch")
            knees[i] = dict(T=t, J=q, W=w, credit_per_sq=w//q, chain=chain, GBps=runs[i])
        if line.startswith("bnode "):
            _, ref, trial, node, rate = line.split()
            i = int(trial.removeprefix("t"))
            source, rank, value = b_run.get(i, (int(ref), int(node.removeprefix("node")), float(rate)))
            check(i not in nodes and source == int(ref) and node == f"node{rank}" and abs(float(rate)-value) <= .0051,
                  "node trial mismatch")
            nodes[i] = dict(source_trial=source, node=rank, GBps=value, corroborated=i in b_run)
    expected = {(s, n) for s in (204801, 204802) for n in range(4)}
    check(set(knees) == set(range(201500, 201534)), "missing knee series")
    check(len(nodes) == len(expected) and {(r["source_trial"], r["node"]) for r in nodes.values()} == expected,
          "missing or duplicate NUMA cases")
    return dict(knee=knees, source_numa=nodes)


def hits(doc, index):
    name = f"ummu_pmcg_{index}/tbu_tlb_cache_hit_rate/"
    windows = doc["workload"].get("windows", [])
    nonzero, within = [], []
    samples = doc["pmu"]["samples"]
    for s in samples:
        v = s["values"][name]
        check(s["begin"][0] < s["end"][0] and v["run_ns"] > 0 and v["running_pct"] == 100
              and 0 <= v["raw"] <= 100 and v["zero_ambiguous"] == (v["raw"] == 0)
              and v["hit_pct"] == (v["raw"] or None), "ambiguous PMCG format or incomplete sample")
        if v["zero_ambiguous"]:
            continue
        nonzero.append(v["raw"])
        if any(w["begin"][0] <= s["begin"][0] and s["end"][0] <= w["end"][0] for w in windows):
            within.append(v["raw"])
    return dict(total=len(samples), nonzero=len(nonzero), median_nonzero=median(nonzero) if nonzero else None,
                local_window_nonzero_pct=within if windows else None)


def pmcg(parts):
    results = {}
    for _, line in parts["ummu-runs.txt"]:
        m = re.fullmatch(r"T(20512[123]) GB/s ([.\d]+)", line)
        if not m:
            continue
        i = int(m[1])
        check(i not in results, "duplicate PMCG trial")
        pair = [parts[f"{i}-{side}.counters"] for side in "AB"]
        check(all(len(data) == 1 for data in pair), "multiple PMCG records per side")
        a, b = [json.loads(data[0][1]) for data in pair]
        for side, doc in zip("AB", (a, b)):
            work = doc["workload"]
            check(doc["trial"] == i and doc["side"] == side and doc["status"] == "complete" and doc["returncode"] == 0
                  and work["issuer"] == (side == "A") and work["flows"] == 1 and work["op"] == "read"
                  and work["row_bytes"] == 584 and work["shape_sha256"] == a["workload"]["shape_sha256"],
                  "unpaired PMCG trial")
        win, = a["workload"]["windows"]
        gbps = a["workload"]["posted_wrs"]["timed"] * 584 / (win["end"][0]-win["begin"][0])
        check(abs(gbps-float(m[2])) <= .0051, "PMCG payload/clock mismatch")
        results[i] = dict(GBps=gbps, A=[hits(a, j) for j in (0, 1)], B=[hits(b, j) for j in (0, 1)])
    check(len(results) == 3, "missing PMCG trials")
    return results


def ports(lines, both):
    names = ("c0/p4", "c0/p5", "c1/p4", "c1/p5") if both else ("p4", "p5")
    result = {}
    for _, line in lines:
        match = re.fullmatch(r"T(\d+) (u2|u3|u0,u1,u2,u3|single rc 0|split rc 0) GB/s ([.\d]+) A\[(.+)\] B\[(.+)\]", line)
        check(match and int(match[1]) not in result, "invalid NL sample")
        sample = dict(GBps=float(match[3]), case=match[2].split()[0])
        for side, counts in zip("AB", match.groups()[3:]):
            pairs = [token.split("=") for token in counts.split()]
            check(tuple(p[0] for p in pairs) == names, "incomplete NL port vector")
            sample[side] = [int(v, 16) for _, v in pairs]
        result[int(match[1])] = sample
    return result


def report(parts):
    raw = list(optical17(parts))
    paired = [r for r in raw if r["evidence"] == "paired"]
    shortened = four_flow_summaries(parts["key-numbers.txt"])
    for r in paired:
        if r["trial"] in shortened:
            short = shortened[r["trial"]]
            check(abs(r["GBps"]-short["GBps"]) <= .0051 and abs(r["wall_ms"]-short["wall_ms"]) <= .51,
                  "four-flow summary disagrees with paired clocks")
    stages = measurements(parts["stages656.log"])
    four, all_ports = ports(parts["nl-four.log"], False), ports(parts["nl-both.log"], True)
    check(set(four) == set(range(201601, 201609)) and set(all_ports) == {203001, 203002, 203003},
          "missing port samples")
    return dict(paired=paired, four_flow_summary=shortened,
                sustained=[r["trial"] for r in paired if r["failed_checks"] == "pass"],
                stage_656=stage_656([r for r in raw if r["evidence"] == "summary"], stages),
                pages=pages(parts), pmcg=pmcg(parts), nl_chip0=four, nl_both_chips=all_ports,
                reused_trial_ids=sorted(set(four).intersection(stages)), **locality(parts))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    print(json.dumps(report(sections(parser.parse_args().archive)), indent=2, allow_nan=False))
