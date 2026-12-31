"""Recompute the optical BW25 SDK results from the text archive, without exporting identifiers."""

import argparse
import csv
import json
import math
import re
from pathlib import Path
from statistics import median
from xml.etree import ElementTree as ET

ROUNDS = ("r1", "r2", "r3", "hold")
LIMITS = {"read_release_us": 0.95, "read_release_p99_us": 1.05, "cpu_ns_per_row": 1.10}
EXTRA = (
    "mean_us",
    "p99_us",
    "plan_us",
    "native_us",
    "release_us",
    "release_cpu_us",
    "read_release_cpu_us",
    "read_release_GBps",
    "call_GBps",
    "series_GBps",
    "admit_ns",
    "retire_ns",
)


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def sections(text):
    pieces = re.split(r"^=== \./([^\n]+) ===\n", text.replace("\r\n", "\n"), flags=re.MULTILINE)
    labels = pieces[1::2]
    check(len(labels) == len(set(labels)), "duplicate archive section")
    return dict(zip(labels, pieces[2::2]))


def pairs(rows, keys, order):
    check(len(rows) == 4 and order in ("ABBA", "BAAB"), "incomplete pair")
    a, b, c, d = rows if order == "ABBA" else (rows[1], rows[0], rows[3], rows[2])
    return {k: [b[k] / a[k], c[k] / d[k]] for k in keys}


def medians(rows, keys):
    return {k: median(r[k] for r in rows) for k in keys}


def formal(files):
    rounds = {}
    arms = {"A": [], "B": []}
    metrics = (*LIMITS, *EXTRA)
    for name in ROUNDS:
        order = "BAAB" if name == "r2" else "ABBA"
        legs = []
        for i, row in enumerate(csv.DictReader(files[f"results/sdk-{name}-trials.csv"].strip().splitlines())):
            check(i < 4 and int(row["leg"]) == i, "leg order")
            candidate = order[i] == "B"
            check(row["executor"] == ("native" if candidate else "direct"), "wrong executor")
            expected = {
                "batch": 256,
                "context": 131072,
                "seed": 3037 if name == "hold" else 2027,
                "windows": 128,
                "chunk": 4096,
                "width": 656,
                "calls_per_batch": 4,
                "useful_B": 128 * 16384 * 656,
                "wr": 128 * 16384,
                "posts": 32768,
                "async_calls": 512 * candidate,
                "async_retired": 512 * candidate,
                "max_overlap": 4 if candidate else 1,
            }
            check(all(int(row[k]) == v for k, v in expected.items()), "shape or completion mismatch")
            leg = {k: float(row[k]) for k in metrics}
            check(all(math.isfinite(v) and v > 0 for v in leg.values()), "invalid sample")
            check(
                math.isclose(leg["cpu_ns_per_row"], leg["read_release_cpu_us"] * 1000 / 16384)
                and math.isclose(leg["read_release_us"], leg["mean_us"] + leg["release_us"])
                and math.isclose(leg["read_release_GBps"], 16384 * 656 / (1000 * leg["read_release_us"])),
                "inconsistent timing or denominator",
            )
            legs.append(leg)
            arms[order[i]].append(leg)
        ratios = pairs(legs, LIMITS, order)
        rounds[name] = {
            "order": order,
            "legs": legs,
            "pairs": ratios,
            "median": {k: median(v) for k, v in ratios.items()},
        }
    training = medians([rounds[n]["median"] for n in ROUNDS[:-1]], LIMITS)
    holdout = rounds["hold"]["median"]
    all_pairs = {k: [v for r in rounds.values() for v in r["pairs"][k]] for k in LIMITS}
    retain = all(block[k] <= limit for block in (training, holdout) for k, limit in LIMITS.items())
    saved = json.loads(files["results/sdk-decision.json"])
    for label, block in (("training", training), ("holdout", holdout)):
        official = saved["batches"]["256"][label]["ratios"]
        check(all(math.isclose(official[k]["median"], v) for k, v in block.items()), "decision mismatch")
    check(saved["limits"] == LIMITS and saved["retain_all"] is retain, "gate mismatch")
    return {
        "rounds": rounds,
        "training": training,
        "holdout": holdout,
        "limits": LIMITS,
        "retain": retain,
        "arm_medians": {k: medians(v, metrics) for k, v in arms.items()},
        "pair_medians": {k: median(v) for k, v in all_pairs.items()},
        "pairs_over_limit": {k: sum(x > LIMITS[k] for x in v) for k, v in all_pairs.items()},
    }


def shape16(text):
    rows = {}
    for line in text.strip().splitlines():
        label, stage, *fields = line.split()
        key = (label, stage)
        check(key not in rows and len(fields) == 12, "invalid shape record")
        rows[key] = dict(zip(fields[::2], fields[1::2]))
    check(len(rows) == 16, "incomplete shape series")
    result = {}
    for pattern, windows in (("reuse90", 254), ("scatter", 2032)):
        for stage in ("cold", "steady"):
            legs = []
            metrics = ["mean_us", "cpu_ns_per_row", "GBps"]
            if stage == "steady":
                metrics.append("p99_us")
            expected = 16 if stage == "cold" else windows
            for i, arm in enumerate(("bw23", "read", "read", "bw23"), 1):
                row = rows[(f"{pattern}-{i}-{arm}", stage)]
                check(int(row["windows"]) == expected, "unexpected window count")
                leg = {k: float(row[k]) for k in metrics}
                check(all(math.isfinite(v) and v > 0 for v in leg.values()), "invalid shape metric")
                legs.append(dict(**leg, peak_jobs=int(row["peak_jobs"])))
            ratios = pairs(legs, metrics, "ABBA")
            result[f"{pattern}_{stage}"] = {
                "windows": expected,
                "legs": legs,
                "pairs": ratios,
                "median": {k: median(v) for k, v in ratios.items()},
            }
    return result


def occupancy(record, ring):
    queues = record["per_sq"]
    check(len(queues) == 4 and record["batches"] == 512, "incomplete SQ trace")
    for sq in queues:
        check(
            sq["sampled"] == 512
            and sq["wrs"] == 524288
            and sq["posts"] == 8192
            and sq["ring_posts"] == ring * 8192
            and sq["window_ns"] > 0
            and 0 <= sq["empty_lo_ns"] <= sq["empty_hi_ns"] <= sq["window_ns"]
            and 0 <= sq["cqe_lo_wr_ns"] <= sq["cqe_hi_wr_ns"] <= sq["peak_hi_wr"] * sq["window_ns"],
            "invalid SQ counters",
        )
    duration = sum(s["window_ns"] for s in queues)

    def bounds(field):
        return [sum(s[field.format(side)] for s in queues) / duration for side in ("lo", "hi")]

    return {
        "mean_wr": bounds("cqe_{}_wr_ns"),
        "empty_fraction": bounds("empty_{}_ns"),
        "peak": max(s["peak_hi_wr"] for s in queues),
        "active_sq_ns": duration,
    }


def futex(evidence):
    rows = evidence["completed"]

    def count(op, code=None):
        return sum(r["calls"] for r in rows if r["op"] == op and (code is None or r["result"] == code))

    wait, wake = count(128), count(129)
    check(wait > 0 and wake > 0 and wake == evidence["totals"]["wake_calls"], "futex denominator")
    return {
        "span_ns": evidence["span_ns"],
        "censored": evidence["censored"],
        "wait128": wait,
        "eagain128": count(128, -11),
        "eagain_fraction": count(128, -11) / wait,
        "timeout128": count(128, -110),
        "wake129": wake,
        "wake_zero": count(129, 0),
        "wake_zero_fraction": count(129, 0) / wake,
        "wait_bitset": count(137) + count(393),
    }


def threads(record):
    elapsed = record["end_ns"] - record["begin_ns"]
    focus = record["focus_and_top"][0]
    check(elapsed > 0 and 0 < focus["runtime_ns"] <= elapsed, "thread duration")
    return {
        "elapsed_ns": elapsed,
        "focus_cpu_ns": focus["runtime_ns"],
        "focus_cores": focus["runtime_ns"] / elapsed,
        "process_cores": record["cpu"]["runtime_ns"] / elapsed,
        "listed": len(record["focus_and_top"]),
        "matched": record["matched"],
        "read_fraction": record["phase_ns"]["read"] / elapsed,
        "verify_fraction": record["phase_ns"]["verify_and_bookkeeping"] / elapsed,
    }


def system(doc):
    records = {
        row["kind"]: row for block in doc["observed"] for row in block["records"] if row["status"] == "pass"
    }
    counters = records["stat"]["evidence"]["counters"]
    stat = {
        k: counters[k]["value"]
        for k in (
            "cycles",
            "instructions",
            "cache-references",
            "cache-misses",
            "cpu-migrations",
            "context-switches",
        )
    }
    stat["ipc"] = stat["instructions"] / stat["cycles"]
    stat["miss_fraction"] = stat["cache-misses"] / stat["cache-references"]
    sched = records["sched"]["evidence"]["threads"][0]
    delays = {
        k: {f: sched[k][f] for f in ("n", "p50_ns", "p99_ns")}
        for k in ("offcpu", "wake_to_run", "runnable_to_run")
    }
    cpu = records["cpu"]["evidence"]
    samples = sum(cpu["events"].values())
    spe = None
    if "spe" in records:
        read = records["spe"]["evidence"]["memory"]["read"]
        spe = {k: read[k] for k in ("tlb_miss", "tlb_hit", "tlb_unknown", "cpu_remote", "loads", "stores")}
    return {
        "threads": threads(records["threads"]),
        "futex": futex(records["bpf"]["evidence"]),
        "sched": delays,
        "stat": stat,
        "cpu_samples": samples,
        "symbols_resolved": 1 - cpu["unresolved"] / samples,
        "spe_read": spe,
        "ummu_valid": "ummu" in records,
    }


def compute(text):
    files = sections(text)
    flight = json.loads(files["results/flight.summary.json"])
    return {
        "schema": "bw28-optical-v1",
        "sdk": formal(files),
        "shape16": shape16(files["results/shape16k-b64.txt"]),
        "baseline_flight": {
            k: occupancy(flight[k], int(k[-1]))
            for k in ("flight/0", "flight/1", "flight-trace/0", "flight-trace/1")
        },
        "baseline_system": {
            label: system(json.loads(files[f"results/system-{n}.json"]))
            for label, n in (("full", 2501), ("io", 2502))
        },
    }


def chart(report):
    sdk = report["sdk"]
    root = ET.Element(
        "svg",
        xmlns="http://www.w3.org/2000/svg",
        viewBox="0 0 1200 830",
        width="1200",
        height="830",
        role="img",
    )
    ET.SubElement(root, "title").text = "BW25 光组网 · SDK indexed READ 逐对复算"
    ET.SubElement(
        root, "desc"
    ).text = "128K B256 的八对读加释放时延、p99 与 CPU 比值及 16K B64 的两种访存对照"
    ink, muted, grid = "#142b42", "#485f72", "#d5dfe6"
    colors = ("#006b67", "#3562aa", "#a84716")
    ET.SubElement(root, "rect", width="1200", height="830", fill="#f7fafc")

    def label(x, y, text, size=16, color=ink, anchor="start", weight="400"):
        ET.SubElement(
            root,
            "text",
            x=str(x),
            y=str(y),
            fill=color,
            **{
                "font-family": "Arial, Noto Sans CJK SC, sans-serif",
                "font-size": str(size),
                "text-anchor": anchor,
                "font-weight": weight,
            },
        ).text = text

    def line(x1, y1, x2, y2, color=grid, width=1):
        ET.SubElement(
            root,
            "line",
            x1=str(x1),
            x2=str(x2),
            y1=str(y1),
            y2=str(y2),
            stroke=color,
            **{"stroke-width": str(width)},
        )

    label(40, 45, "BW25 光组网  /  DS SDK indexed READ", 28, weight="700")
    label(
        40,
        79,
        "128K · B256 · 16,384 行/步 · 656 B/行 · A 逐窗执行，B 原生四窗并发（含其他配置变化）",
        18,
        muted,
    )
    titles = ("读加释放均值", "读加释放 p99", "进程 CPU")
    for i, (key, title) in enumerate(zip(LIMITS, titles)):
        x = 40 + i * 383
        med = sdk["arm_medians"]
        scale = 1 if i == 2 else 1000
        unit = "ns/行" if i == 2 else "ms"
        label(x, 130, f"{title} · 每组八次的中位数", 17, muted)
        label(
            x,
            170,
            f"{med['A'][key] / scale:,.2f} → {med['B'][key] / scale:,.2f} {unit}",
            28,
            colors[i],
            weight="700",
        )
    line(40, 195, 1160, 195)
    label(40, 231, "相邻两次执行配对  /  B ÷ A", 21, weight="700")
    label(1160, 231, "小于 1 表示改善。末两对更换随机种子。", 16, muted, "end")

    def y_at(v):
        return 530 - (v - 0.4) * 195

    for value in (0.4, 0.6, 0.8, 1.0, 1.2, 1.4, 1.6):
        y = y_at(value)
        line(89, y, 1160, y, muted if value == 1 else grid, 2 if value == 1 else 1)
        label(75, y + 5, f"{value:.1f}", 15, muted, "end")
    line(897, 257, 897, 530)
    for r, name in enumerate(ROUNDS):
        for p in range(2):
            x = 150 + 136 * (2 * r + p)
            label(x, 558, f"{'留出' if name == 'hold' else name.upper()} · {p + 1}", 16, muted, "middle")
            for i, key in enumerate(LIMITS):
                v = sdk["rounds"][name]["pairs"][key][p]
                xx = x + (i - 1) * 39
                yy = y_at(v)
                line(xx, y_at(1.0), xx, yy, colors[i], 2)
                ET.SubElement(root, "circle", cx=str(xx), cy=str(yy), r="5", fill=colors[i])
                label(xx, yy + (22 if v < 1 else -12), f"{v:.2f}", 14, colors[i], "middle")
    label(40, 601, "16K · B64  /  稳态每步耗时", 21, weight="700")
    label(1160, 601, "各一轮 ABBA。仅比较 read 与 bw23，不能据此确定并发阈值。", 16, muted, "end")
    for x, pattern, caption in (
        (40, "reuse90", "reuse90 · 每步 2 窗"),
        (620, "scatter", "scatter · 每步 16 窗"),
    ):
        shape = report["shape16"][pattern + "_steady"]
        label(x, 644, caption, 18, weight="700")
        for i, (left, right) in enumerate(((0, 1), (3, 2))):
            a, b = (shape["legs"][j]["mean_us"] for j in (left, right))
            delta = b / a - 1
            y = 678 + 35 * i
            label(x, y, f"第 {i + 1} 对   {a:,.0f} → {b:,.0f} µs", 17)
            label(x + 285, y, f"{delta:+.2%}", 17, colors[0 if delta < 0 else 2], weight="700")
    line(40, 746, 1160, 746)
    label(
        40,
        778,
        "门槛按轮内两对取中位，再按三轮取中位。p99 来自每次执行的 128 步，未合并步骤重算。",
        16,
        muted,
    )
    label(
        40, 806, "数据来源  BW25 SDK 四组 trials.csv 与 shape16k-b64.txt。计时范围仅为 SDK 回放。", 16, muted
    )
    ET.indent(root)
    return ET.tostring(root, encoding="unicode") + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = compute(args.archive.read_text(encoding="utf-8"))
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "bw28-optical.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    (args.out / "bw28-optical.svg").write_text(chart(report), encoding="utf-8")


if __name__ == "__main__":
    main()
