"""Recompute BW26 from trial tables and serialized Runtime summaries."""
import argparse
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import re
from statistics import median


def require(ok, message):
    if not ok:
        raise ValueError(message)


def archive(path):
    parts = re.split(r"(?m)^=== \./([^\n]+) ===\s*\n", path.read_text())
    files = {}
    for key, raw in zip(parts[1::2], parts[2::2]):
        if key.endswith(".json"):
            value, _ = json.JSONDecoder().raw_decode(raw.lstrip())
        elif key.endswith(".csv"):
            value = list(csv.DictReader(io.StringIO(raw.strip())))
        else:
            continue
        require(key not in files or files[key] == value, f"conflicting {key}")
        files[key] = value
    return files


def ratios(rows, order, metrics):
    require(len(rows) == 4 and order in ("ABBA", "BAAB"), "incomplete round")
    a, b, c, d = rows if order == "ABBA" else [rows[i] for i in (1, 0, 3, 2)]
    return {k: median((float(b[k]) / float(a[k]), float(c[k]) / float(d[k]))) for k in metrics}


def sdk(d):
    keys = ("read_release_us", "read_release_p99_us", "cpu_ns_per_row")
    more = ("call_GBps", "read_release_GBps", "series_GBps", "plan_us", "native_us", "read_release_cpu_us",
            "release_cpu_us", "peak_inflight", "team_busy", "team_dedicated", "admit_ns", "retire_ns", "admit_cpu_ns")
    arms = {"direct": [], "native": []}
    pairs = {}
    seen = set()
    for trial in ("r1", "r2", "r3", "hold"):
        rows = d[f"results/sdk-{trial}-trials.csv"]
        order = "BAAB" if trial == "r2" else "ABBA"
        require(len({r["trace"] for r in rows}) == 1, "trace mismatch")
        pairs[trial] = ratios(rows, order, keys)
        for i, (r, arm) in enumerate(zip(rows, order, strict=True)):
            require(r["executor"] == ("direct" if arm == "A" else "native") and int(r["leg"]) == i
                    and int(r["seed"]) == (3037 if trial == "hold" else 2027), "arm/order mismatch")
            require(int(r["wr"]) == 128 * 256 * 64 and int(r["posts"]) * 64 == int(r["wr"])
                    and int(r["useful_B"]) == int(r["wr"]) * 656, "wrong SDK traffic")
            require(r["evidence_sha256"] not in seen, "duplicate SDK evidence")
            seen.add(r["evidence_sha256"])
            arms[r["executor"]].append(r)
    train = {k: median(pairs[r][k] for r in ("r1", "r2", "r3")) for k in keys}
    decision = d["results/sdk-decision.json"]["batches"]["256"]
    for k in keys:
        require(math.isclose(train[k], decision["training"]["ratios"][k]["median"]), "SDK train mismatch")
    extra = d["results/sdk-absolute.json"]["extra-4109"]
    pairs["extra"] = ratios([extra[f"{i}-256"] for i in range(4)], "ABBA", keys)
    extra_csv = {r["metric"]: r for r in d["results/extra-4109-abba.csv"]}
    for k, v in pairs["extra"].items():
        metric = "read_release_cpu_us" if k == "cpu_ns_per_row" else k
        require(math.isclose(v, float(extra_csv[metric]["median_B_over_A"])), "extra pair mismatch")
    absolute = {arm: {key: median(float(r[key]) for r in rows) for key in keys + more}
                for arm, rows in arms.items()}
    return dict(medians=absolute, paired=pairs, train=train)


def electric(d):
    results = {}
    for variant in ("stream", "receipt"):
        decision = d[f"pair-{variant}-result.json"]
        keys = ("mean_us", "wall_p99_us", "cpu_total_ns")
        pairs = []
        slow = {k: [] for k in "AB"}
        for t, trial in enumerate(decision["rounds"]):
            require(trial["order"] == ("BAAB" if t == 1 else "ABBA"), "bad Runtime order")
            rows = trial["runs"]
            require(len({r["trace"] for r in rows}) == 1, "Runtime trace mismatch")
            pair = ratios(rows, trial["order"], keys)
            require(all(math.isclose(pair[k], trial["ratios"][k]) for k in keys), "Runtime pair mismatch")
            for arm, run in zip(trial["order"], rows, strict=True):
                slow[arm].extend(p["step"] for p in run["outliers"] if p["step"] > 0)
            pairs.append(pair)
        require(len(pairs) == 4, "missing Runtime round")
        results[variant] = dict(train={k: median(x[k] for x in pairs[:3]) for k in keys}, hold=pairs[3],
                                slow64_79={k: [sum(64 <= i < 80 for i in v), len(v)] for k, v in slow.items()})
    return results


def matrix(d):
    mat = d["matrix.json"]
    require(mat["status"] == "verified" and not mat["missing_core"] and not mat["inactive"]
            and mat["groups"] == ["smoke", "batch", "mixed", "pressure", "boundary"]
            and len({r["sha"] for r in mat["rows"]}) == len(mat["rows"]) == mat["count"] == 54,
            "incomplete or duplicated Runtime matrix")
    rows = []
    for x in mat["rows"]:
        p = x["phases"]["all"]
        n = p["n"]
        require(n == 128 and p["wall_ns"] == x["wall_ns"] == sum(p[k + "_ns"] for k in
                ("prepare", "onload", "write", "finish")), "step time mismatch")
        require(math.isclose((x["wall_ns"] + x["drain_ns"]) / n / 1000, x["mean_us"]), "mean mismatch")
        require(x["read_rpc_calls"] == 0 and x["wrs"] == x["completed"], "unmatched READ")
        item = {k: x[k] for k in ("mode", "batch", "context", "topk", "local_pct", "pattern", "misses",
                                    "read_bytes", "wrs", "posts", "throughput")}
        for key in ("wall", "cpu", "process_cpu", "prepare", "onload", "write", "finish", "gpu_onload",
                    "read_row_gather", "read_ds_map_prepare", "read_ds_map_submit", "read_ds_map_register",
                    "read_row_window_wait_release", "acquire", "route", "plan", "verify"):
            item[key + "_ms"] = p[key + "_ns"] / n / 1e6 if key + "_ns" in p else None
        rows.append(dict(**item, mean_ms=x["mean_us"]/1000, p99_ms=x["wall_p99_us"]/1000,
                         append_ms=x["phases"]["append"]["wall_p50_us"]/1000, final_ms=x["drain_ns"]/1e6,
                         seal_ms=x["drain"]["seal_ns"]/1e6, amortized_ms=x["drain_ns"]/n/1e6,
                         useful_GBps=x["read_bytes"]/p["onload_ns"] if x["wrs"] else None, cores=p["process_cpu_ns"]/p["wall_ns"],
                         verified_replay_ms=x["replay_ns"]/1e6, gap_ms=x["gap_ns"]/n/1e6))
    return rows


def chart(rows):
    out = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1180 826" width="1180" height="826">',
           '<rect width="1180" height="826" fill="#f7fafc"/>',
           '<g font-family="Noto Sans CJK SC,Microsoft YaHei,sans-serif" fill="#183146">']
    def text(x, y, label, size=15, anchor="start", color="#183146"):
        out.append(f'<text x="{x}" y="{y}" font-size="{size}" text-anchor="{anchor}" fill="{color}">{label}</text>')

    text(40, 48, "BW26  ·  电组网    真实 HiSparseRuntime 的 128 步回放", 25)
    text(40, 79, "16K 上下文，top-k 1024，reuse90。每点单轮。横轴为批大小，右下图为本地请求比例。", 16)
    colors = ("#6053a0", "#128362", "#0a66a6", "#c54c22")
    modes = ("hbm", "pinned", "local", "remote")
    for j, label in enumerate(("HBM", "框架 pinned", "本地 DS", "远端 DS")):
        text(50 + 161*j, 110, "●  " + label, 16, color=colors[j])
    for i, (field, title, top) in enumerate((("mean_ms", "每步均值，含最终确认摊销 · ms", 30),
                                              ("p99_ms", "活跃步骤 p99 · ms", 140),
                                              ("throughput", "计分吞吐 · 千请求步/s", 900),
                                              ("mean_ms", "B256 混合驻留 · ms", 30))):
        x, y = 91 + (i % 2) * 570, 175 + (i // 2) * 316
        text(x-41, y-20, title, 18)
        for t in range(5):
            yy = y+200-50*t
            out.append(f'<path d="M{x} {yy}h437" stroke="#d4dfe6"/>')
            text(x-9, yy+5, f"{top*t/4:g}", 14, "end")
        labels = ("0%", "25%", "50%", "75%", "100%") if i == 3 else (1, 4, 16, 64, 256)
        for t, label in enumerate(labels):
            text(x+107*t, y+227, label, 14, "middle")
        for mode, color in ([("mix", "#046b70")] if i == 3 else zip(modes, colors)):
            group = rows[25:30] if i == 3 else [r for r in rows[5:25] if r["mode"] == mode]
            require([r["local_pct"] if i == 3 else r["batch"] for r in group]
                    == ([0, 25, 50, 75, 100] if i == 3 else list(labels)), "invalid chart ordering")
            values = [r[field] / (1000 if i == 2 else 1) for r in group]
            pts = [(x+107*j, y+200-200*v/top) for j, v in enumerate(values)]
            seq = " ".join(f"{a},{b:.2f}" for a, b in pts)
            out.append(f'<polyline points="{seq}" stroke="{color}" fill="none" stroke-width="2.6"/>')
            for j, ((a, b), v) in enumerate(zip(pts, values)):
                out.append(f'<circle cx="{a}" cy="{b:.2f}" r="4" fill="{color}"><title>{mode} {v:.3f}</title></circle>')
                if i == 3 or (j == 4 and mode in ("remote", "local") and i != 2):
                    text(a, b-10, f"{v:.2f}", 14, "middle", color)
    text(41, 781, "p99 不含第 128 步后等待。吞吐按 batch / 计分步时计算，不含生成输入与校验。混合组两端为独立复跑。", 15)
    text(41, 807, "来源  electric-bw26.log  ·  matrix.json   /   batch、mixed     未运行模型前向或服务调度。", 14, color="#4b646f")
    return "\n".join(out + ["</g></svg>"])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--electric", type=Path, required=True)
    cli.add_argument("--electric25", type=Path)
    cli.add_argument("--optical", type=Path, required=True)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    e, o = archive(args.electric), archive(args.optical)
    rows = matrix(e)
    results = dict(sdk=sdk(o), runtime=electric(e),
                   sources={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (args.electric, args.optical)},
                   capacity={k: {n: v for n, v in values.items() if isinstance(v, (int, float))}
                             for k, values in e["capacity/capacity-result.json"]["modes"].items()},
                   shapes={k: v["ratios"] for records in (o, e) for k, v in records.items()
                           if k.endswith("-summary.json") and "ratios" in v})
    if args.electric25:
        prev = archive(args.electric25)["matrix-bw23.json"]["rows"]
        results["sources"][args.electric25.name] = hashlib.sha256(args.electric25.read_bytes()).hexdigest()
        trends = []
        for pos in (20, 24, 35, 41):
            before, after = prev[pos], e["matrix.json"]["rows"][pos]
            require(before["mode"] == after["mode"] == "remote" and before["trace"] == after["trace"]
                    and before["misses"] == after["misses"], "different history or demand")
            for version, x in ((25, before), (26, after)):
                r = x["phases"]["append"]
                require(r["n"] == 122, "unexpected ordinary step count")
                trends.append(dict(version=version, batch=x["batch"], pattern=x["pattern"],
                                   rows=r["misses"] / 122, **{k + "_ms": r[k + "_ns"] / 122e6 for k in
                                   ("wall", "cpu", "process_cpu", "onload", "read_ds_map_prepare",
                                    "read_ds_map_submit", "read_row_window_wait_release", "acquire")}))
        results["ordinary"] = trends
    args.out.mkdir(exist_ok=True, parents=True)
    (args.out / "bw31-results.json").write_text(json.dumps(results, indent=2, allow_nan=False) + "\n")
    (args.out / "bw31-results.svg").write_text(chart(rows) + "\n")
    with (args.out / "bw31-results.csv").open("w") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
