"""Recompute the 950DT field tables from the plain-text export. No embedded script is run."""
import argparse
from collections import defaultdict
import csv
from pathlib import Path
import re
from statistics import median


def require(ok, label):
    if not ok:
        raise ValueError(label)


def sections(path):
    sections = {}
    section = None
    for ln, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        if line.startswith("=== ./"):
            section = None
            if line.endswith(".csv ==="):
                name = line[6:-4]
                require(name not in sections, f"duplicate section at {ln}")
                section = sections[name] = []
        elif section is not None and line:
            section.append((ln, next(csv.reader([line]))))
    return sections


def records(rows):
    _, header = rows[0]
    for ln, fields in rows[1:]:
        require(len(fields) == len(header), f"malformed row {ln}")
        yield ln, dict(zip(header, fields))


def rate(payload, us):
    return payload / us / 1000


def profile(rows, suite):
    """Preserve repeated runs. Never combine a second kernel profile with the previous host timing."""
    host = {}
    kernel = {}
    pending = {}
    out = []
    for ln, row in records(rows):
        name = row["case"]
        require(re.fullmatch(r"[A-Za-z0-9_-]+", name), f"invalid name at {ln}")
        op = row["operation"]
        ms = float(row["mean_ms"])
        if op in ("batch_get_submit", "batch_get_synchronize"):
            pending[op.removeprefix("batch_get_") + "_us"] = 1000 * ms
            pending["case"] = name
        elif op in ("batch_get", "batch_put"):
            data = int(row["payload_bytes_per_call"])
            n = int(row["miss_count"] or row["rows"])
            require(n > 0 and not data % n, f"payload mismatch at {ln}")
            host = dict(suite=suite, case=name, line=ln, kind=op, samples=int(row["samples"]),
                        count=n, bytes_per_item=data // n, payload_B=data,
                        host_mean_us=ms*1000, host_p99_us=float(row["p99_ms"])*1000)
            if op == "batch_get":
                speed = float(row["useful_GiBps"]) * 2**30 / 1e9
                require(abs(data / speed / 1000 - ms*1000) < .51, f"GiB/s mismatch at {ln}")
                require(not pending or pending["case"] == name, f"stage mismatch at {ln}")
                host.update(pending)
                pending = {}
            else:
                require(int(row["block_bytes"])*n == data, f"PUT block mismatch at {ln}")
                speed = rate(data, ms*1000)
            host["host_GBps"] = speed
            out.append(host)
        elif op.startswith("batch_get_kernel_"):
            field = op.removeprefix("batch_get_kernel_")
            cycles = float(row["mean_cycles"])
            require(abs(cycles/1650 - ms*1000) < .51, f"legacy clock mismatch at {ln}")
            if field == "wall":
                require(host["case"] == name, f"profile mismatch at {ln}")
                if "wall_us" in host:
                    kernel = dict(suite=suite, case=name, line=ln, kind="extra_kernel",
                                  samples=int(row["samples"]), count=host["count"],
                                  bytes_per_item=host["bytes_per_item"], payload_B=host["payload_B"])
                    out.append(kernel)
                else:
                    kernel = host
                kernel.update(profile_line=ln, wall_p99_us=float(row["p99_cycles"])/1000,
                              wall_GBps=rate(kernel["payload_B"], cycles/1000),
                              wall_Mrows_s=kernel["count"]*1000/cycles)
            require(kernel["case"] == name and kernel["samples"] == int(row["samples"])
                    and field+"_us" not in kernel, f"invalid profile at {ln}")
            kernel[field+"_us"] = cycles/1000
        else:
            raise ValueError(f"unexpected operation at {ln}")
    for k in out:
        if "wall_us" in k:
            require("finalize_us" in k and k["wall_us"]+.001 >= k["total_us"], k["case"])
    return out


def ubmem(rows):
    for ln, r in records(rows):
        if r["case"].startswith("m1_tok"):
            width = int(r["case"][6:])
            payload = width*4096
            us = float(r["kernel_mean_us"])*1.65
            host_us = float(r["e2e_mean_us"])
            require(abs(rate(payload,host_us)-float(r["e2e_mean_GiBps"])*2**30/1e9)<.001, ln)
            yield dict(suite="ubmem", case=r["case"], line=ln, kind="summary", count=4096,
                       bytes_per_item=width, payload_B=payload, host_mean_us=host_us,
                       host_p99_us=float(r["e2e_p99_us"]), host_GBps=rate(payload, host_us),
                       kernel_approx_us=us, kernel_approx_GBps=rate(payload, us))


def counters(name, rows):
    """Per-label TX rates, with a conservative phase split. No attribution to actual wire packets."""
    events = defaultdict(dict)
    for ln, fields in rows:
        if len(fields) == 3:
            ts, tx, rx = fields
            key = "p"
        else:
            ts, key, tx, rx = fields
        t = float(ts)
        require(key not in events[t] and min(int(tx,16),int(rx,16)) >= 0, f"bad counter at {ln}")
        events[t][key] = int(tx,16)
    times = list(events)
    keys = sorted(events[times[0]])
    require(all(len(events[t]) == len(keys) and events[t].keys() == events[times[0]].keys()
                for t in times), name)
    deltas = [b-a for a,b in zip(times, times[1:])]
    require(min(deltas)>0, name)
    data = dict(suite=name[:3], case=name.split("/")[-1].split("_part")[0].split(".csv")[0],
                line=rows[0][0], kind="tx_counter", sample_period_ms=median(deltas)*1000)
    if keys == ["p"]:
        rates = [events[t]["p"]/dt/1e6 for t,dt in zip(times[1:],deltas)]
        yield data | dict(samples=len(rates), window_s=times[-1]-times[0],
                          tx_M_s=sum(events[t]["p"] for t in times[1:])/(times[-1]-times[0])/1e6,
                          peak_tx_M_s=max(rates), share_over_1M=sum(dt for x,dt in zip(rates,deltas)
                                                                  if x > 1)/sum(deltas))
        return
    labels = ["0/1/4","0/1/5","1/1/4","1/1/5"]
    require(keys == labels or keys == labels[::2], name)
    totals = defaultdict(float)
    for t in times[1:]:
        totals[int((t-times[0])*2)] += sum(events[t].values())
    active = [i for i, count in totals.items() if count > .5e6*.5]
    spans = []
    for i in active:
        if not spans or i-spans[-1][1] > 4:
            spans.append([i,i])
        spans[-1][1] = i
    require(len(spans) == (3 if name.startswith("u12") else 2), name)
    for phase,(i,j) in enumerate(spans, 1):
        selected = [t for t in times[1:] if i <= int((t-times[0])*2) <= j]
        window = (j-i+1)*.5
        rates = {f"tx_label{k}_M_s":sum(events[t][key] for t in selected)/window/1e6
                 for k,key in enumerate(labels) if key in keys}
        yield data | dict(cluster=phase, start_s=i*.5, window_s=window, samples=len(selected)) | rates


def audit(path):
    files = sections(path)
    output = []
    for name,rows in files.items():
        field = name.split("/",1)[1]
        if "consolidated" in field:
            if field.startswith("ubmem"):
                output.extend(ubmem(rows))
            else:
                output.extend(profile(rows, "U10" if field.startswith("u10_") else "matrix"))
        elif "/ts_" in field and not field.endswith("_part2.csv"):
            if field.endswith("_part1.csv"):
                more = files[name.replace("_part1", "_part2")]
                require(rows[0][1] == more[0][1], name)
                rows = rows + more[1:]
            output.extend(counters(field, rows))
    require(sum("wall_us" in r for r in output) == 85, "missing URMA profiles")
    require(sum(r["kind"] == "tx_counter" for r in output) == 18, "missing counter series")
    return sorted(output,key=lambda r:r["line"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = audit(args.archive)
    fields = dict.fromkeys(k for r in result for k in r)
    with args.out.open("x",encoding="utf-8",newline="") as f:
        writer = csv.DictWriter(f,fieldnames=fields,lineterminator="\n")
        writer.writeheader()
        for r in result:
            writer.writerow({k:round(v,6) if isinstance(v,float) else v for k,v in r.items()})
    print(f"{len(result)} observations, timestamp labels omitted")


if __name__ == "__main__":
    main()
