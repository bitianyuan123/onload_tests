"""Read-only UB endpoint inventory and paired DL byte attribution. No traffic generator."""
import argparse
from collections import Counter
import ctypes
import fcntl
import hashlib
from itertools import combinations, permutations
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import sys
from types import SimpleNamespace

import urma_topology as ut
from urma_topology import check


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


def load(path):
    return json.loads(Path(path).read_text())


def parse_ubctl(text):
    controllers, ports = {}, {}
    ctl = item = None
    total = None
    for line in text.splitlines():
        k, _, v = line.strip().lower().partition(":")
        v = v.strip()
        if k == "total ubctl count":
            check(total is None and v.isdecimal(), "invalid controller total")
            total = int(v)
        elif k in ("ubctl_id", "chip_id", "die_id", "port_count", "port_id", "port_type", "link_status"):
            check(total is None, "multiple ubctl snapshots")
            if k not in ("port_type", "link_status"):
                check(re.fullmatch(r"(0x[\da-f]+|\d+)", v), "invalid physical index")
                v = int(v, 16 if v.startswith("0x") else 10)
            if k == "ubctl_id":
                check(v not in controllers, "duplicate controller")
                ctl = controllers[v] = {"ports": {}}
                item = None
            elif k == "port_id":
                check(ctl is not None and v not in ctl["ports"], "missing controller or duplicate port")
                item = ctl["ports"][v] = {}
            else:
                obj = item if k in ("port_type", "link_status") else ctl
                check(obj is not None and k not in obj and re.fullmatch(r"\w+", str(v)), "invalid ubctl field")
                obj[k] = v
    check(controllers and len(controllers) == total, "missing controllers or truncated ubctl ls")
    for idx, ctl in controllers.items():
        check("chip_id" in ctl and "die_id" in ctl and len(ctl["ports"]) == ctl.get("port_count"),
              "missing controller fields or ports")
        for p, row in ctl["ports"].items():
            key = f'{ctl["chip_id"]}/{ctl["die_id"]}/{p}'
            check(key not in ports and row.keys() == {"link_status", "port_type"}, "ambiguous or partial port")
            ports[key] = dict(ubctl_id=idx, **row)
    return dict(sorted(ports.items()))


def active(ports):
    return sorted(k for k, v in ports.items() if v["port_type"] == "ub" and v["link_status"] == "up")


def fwctl_chip(device):
    """b348f069274e QUERY_DEV_INFO returns actual chip and die even when the hint differs."""
    check(re.fullmatch(r"fwctl\d+", device), "bad fwctl device")
    info = bytearray(struct.pack("=IIIIQ", 24, 0, 0, 0, 0))
    req = ctypes.create_string_buffer(struct.pack("=IIIIHHB3x", 0xAAAA, 8, 0, 0, 0, 0, 0), 24)
    reply = ctypes.create_string_buffer(20)
    rpc = bytearray(struct.pack("=IIIIQQ", 32, ut._FWCTL_RPC_DEBUG_READ_ONLY, len(req), len(reply),
                                ctypes.addressof(req), ctypes.addressof(reply)))
    with open("/dev/fwctl/" + device, "rb", buffering=0) as fd:
        check(stat.S_ISCHR(os.fstat(fd.fileno()).st_mode), "not a fwctl char device")
        fcntl.ioctl(fd, ut._FWCTL_INFO, info, True)
        check(struct.unpack_from("=I", info, 8)[0] == ut._FWCTL_DEVICE_TYPE_UB, "unexpected fwctl type")
        fcntl.ioctl(fd, ut._FWCTL_RPC, rpc, True)
    status, env, size, chip, die, match = struct.unpack("=iIIHHB3x", reply.raw)
    check(status == 0 and size == 8 and match == int(chip == die == 0), "invalid chip/die reply")
    return f"{chip}/{die}", env


def discover(ports, devices):
    hits, errors, mapped = {}, {}, {}
    for name in devices:
        try:
            key, env = fwctl_chip(name)
            hits.setdefault(key, []).append((name, env))
        except (OSError, ValueError, struct.error) as exc:
            errors[name] = getattr(exc, "errno", None) or "unavailable"
    for group in sorted({k.rsplit("/", 1)[0] for k in active(ports)}):
        choices = hits.get(group, [])
        if len(choices) != 1:
            errors[group] = "missing_or_ambiguous_controller"
            continue
        name, env = choices[0]
        members = {int(k.split("/")[2]) for k in active(ports) if k.startswith(group + "/")}
        try:
            ut.dl_counters(name, members)
            mapped[group] = dict(device=name, env=env)
        except (ValueError, OSError, struct.error) as exc:
            errors[name] = getattr(exc, "errno", None) or "dl_query_failed"
    return mapped, errors


def matrix_summary(topo, up):
    edges = {(tuple(x["local"]), tuple(x["peer"])) for x in topo["links"]}
    sources = sorted({x for x, _ in edges})
    labels = Counter(port for _, port in sources)
    physical = Counter(int(k.rsplit("/", 1)[1]) for k in up)
    return dict(source_ports=len(sources), relation_count=len(edges),
                port_labels_agree=bool(sources) and labels == physical,
                targets=[dict(local=x, peers=sorted(y for src, y in edges if src == x)) for x in sources])


def four_way_assignments(edges):
    left = sorted({a for a, _ in edges})
    right = sorted({b for _, b in edges})
    if len(left) != 4 or len(right) != 4:
        return []
    choices = set(edges)
    return [list(zip(left, order)) for order in permutations(right)
            if all(pair in choices for pair in zip(left, order))]


def scan(args):
    check(re.fullmatch("[A-Za-z0-9_-]{1,60}", args.session), "use a non-sensitive session alias")
    offline = bool(args.ubctl_log)
    check(not offline or not args.probe_fwctl, "do not combine saved topology and live counters")
    check(not args.topo_log or offline, "provide the associated ubctl log")
    ports = parse_ubctl(args.ubctl_log.read_text() if offline else ut.command("ubctl", "ls"))
    root = args.sysroot or Path("/")
    check(not args.sysroot or offline, "use saved sysfs only in offline mode")
    try:
        topo = (args.topo_log.read_text() if args.topo_log else "") if offline else ut.command("urma_admin", "show", "topo")
    except (OSError, subprocess.SubprocessError):
        topo = ""
    if offline and not args.sysroot:
        logical_map = dict(devices={}, topology=ut.parse_topo(topo, {}))
    else:
        logical_map = ut.inventory(root, topology_text=topo)
        logical_map.pop("fwctl", None)
        logical_map.setdefault("topology", dict(node=None, links=[], bonds=[]))
    mapped, errors = {}, {}
    if args.probe_fwctl:
        devices = sorted(p.name for p in Path("/dev/fwctl").glob("fwctl*") if re.fullmatch(r"fwctl\d+", p.name))
        mapped, errors = discover(ports, devices)
    up = active(ports)
    ready = bool(up) and all(k.rsplit("/", 1)[0] in mapped for k in up)
    return dict(side=args.side, session=args.session, offline=offline, ports=ports, up=up,
                matrix=matrix_summary(logical_map["topology"], up),
                topology_available=bool(logical_map["topology"]["links"]), **logical_map,
                fwctl=mapped, counter_errors=errors, ready=ready, evidence="local_link_state")


def candidates(a, b):
    check((a["side"], b["side"]) == ("A", "B") and a["session"] == b["session"], "wrong inventory pair")
    result = {}
    for row in (a, b):
        devs = row["devices"]
        result[row["side"]] = dict(up=row["up"], ready=row["ready"],
            endpoints=[[name, idx] for name in sorted(devs) for idx in devs[name]["eid_indexes"]])
    try:
        result["admin"] = ut.pair(a, b)
        admin = result["admin"]
        admin["evidence"] = "admin_topology_only"
        for row in (a, b):
            result[row["side"]]["matrix"] = matrix_summary(row["topology"], row["up"])
        if all(result[x]["matrix"]["port_labels_agree"] for x in ("A", "B")):
            admin["four_way_candidates"] = four_way_assignments(
                admin["peerless_candidates"] or admin["reciprocal_candidates"])
    except ValueError:
        result["admin"] = {"evidence": "unresolved"}
    return dict(**result, session=a["session"], evidence="candidates_only")


def sample(args):
    inv = load(args.inventory)
    check(all(v["link_status"] in ("up", "down") for v in inv["ports"].values() if v["port_type"] == "ub"),
          "unknown state of one or more UB ports")
    check(not inv["offline"] and inv["up"] and inv["up"] == active(inv["ports"]), "need a live inventory")
    keys = inv["up"]
    ids = {f"p{i}": k for i, k in enumerate(keys)}
    files, fw = None, None
    if args.byte_file:
        files = {}
        for opt in args.byte_file:
            k, sep, path = opt.partition("=")
            check(sep and path and k not in files, "use unique chip/die/port=path")
            files[k] = path
        check(sorted(files) == keys, "need exactly one physical direction counter per up port")
        files = [f"{label}={files[k]}" for label, k in ids.items()]
    else:
        check(inv["ready"], "no verified DL mapping for all up ports")
        fw = []
        for label, k in ids.items():
            chip, port = k.rsplit("/", 1)
            fw.append(f"{label}={inv['fwctl'][chip]['device']}/{port}")

    def verify():
        check(parse_ubctl(ut.command("ubctl", "ls")) == inv["ports"], "ubctl topology changed")
        if fw:
            for chip, source in inv["fwctl"].items():
                check(fwctl_chip(source["device"]) == (chip, source["env"]), "fwctl identity changed")

        return [(s.st_dev, s.st_ino) for s in (Path(x.partition("=")[2]).stat() for x in files or [])]

    identities = verify()
    check(args.trial > 0, "use a positive trial id")
    data = ut.sample(SimpleNamespace(trial=str(args.trial), side=inv["side"], session=inv["session"],
                                    flow="B-A", bins=args.bins, bin_seconds=args.bin_seconds, at=args.at,
                                    bytes=files, fwctl=fw))
    check(verify() == identities, "counter files changed")
    data["endpoints"] = ids
    data["counter_id"] = digest([data["counter_id"], ids, inv["ports"], inv["fwctl"], identities,
                                  Path("/proc/sys/kernel/random/boot_id").read_text().strip()])
    return data


def timeline(events, folder, raw):
    for i, result in enumerate(raw["results"]):
        elapsed = 0
        with (folder / f"local-{i}.log").open(errors="replace") as stream:
            for line in stream:
                if line.startswith(("SPARSE_WINDOW ", "SPARSE_STREAM ")):
                    w = json.loads(line.partition(" ")[2])
                    begin, dt = w["start_ns"], w["elapsed_ns"]
                    events[begin] += 1
                    events[begin+dt] -= 1
                    elapsed += dt
        check(elapsed == result["active_ns"], "incomplete activity timeline")


def intersect(events, participants):
    previous = active = common = 0
    for tick, delta in sorted(events.items()):
        if active == participants:
            common += tick - previous
        active += delta
        check(0 <= active <= participants, "invalid active timeline")
        previous = tick
    check(active == 0, "incomplete active timeline")
    return common


def bindings(configs, aliases):
    selected = {}
    for side, cfg in zip(("A", "B"), configs):
        local = {}
        for alias in aliases.split(","):
            dev, idx = cfg[alias]
            check(re.fullmatch(rf"{ut.UDMA_NAME}|bonding_dev_\d+", dev) and type(idx) is int and 0 <= idx < 65536,
                  "expected an inventoried device and numeric EID index")
            local[alias] = [dev, idx]
        selected[side] = local
    return selected


def source_evidence(args, first, low, high):
    if not args.native:
        check(args.payload > 0, "need measured transferred bytes")
        return dict(scope="external_byte_count", trials=[first], bytes=args.payload)
    from bw5_ladder import load_pair
    events = Counter()
    configs = [load(f)["paths"] for f in args.configs] if getattr(args, "configs", None) else []
    pieces, trials, byte_count, useful, extra = [], [], 0, 0, 0
    start, stop, routes = [], [], []
    for left, right in args.native:
        raw = load_pair(left, right)
        cfg = raw["config"]
        check(cfg["tool"] == "sparse" and cfg["op"] in ("read", "write"), "use verified sparse probe pairs")
        trial = cfg["trial"]
        check(trial > 0 and trial not in trials and (trials or first == trial), "trial mismatch or duplicate")
        check(not routes or routes[0]["op"] == cfg["op"], "do not mix issuer hosts in monotonic timelines")
        timeline(events, left if cfg["op"] == "read" else right, raw)
        trials.append(trial)
        agg = raw["aggregate"]
        count = agg["totals"]["bytes"]
        byte_count += count
        useful += agg["totals"]["useful_bytes"]
        if cfg["replay"]:
            check(count % cfg["steps"] == 0, "inconsistent postflight size")
            extra += count // cfg["steps"]
        for r in raw["results"]:
            begin, end = r["begin_wall_ns"], r["end_wall_ns"]
            check(low <= begin < end <= high and abs(end-begin-r["series_ns"]) < 5_000_000,
                  "native traffic outside counter window or wall clock jump")
            start.append(begin)
            stop.append(end)
        routes.append(dict(trial=trial, op=cfg["op"], paths=cfg["paths"], route=cfg["route"],
                           streams=raw["flows"], series_all_active=agg["all_active_series_fraction"]))
        if configs:
            routes[-1]["configured_endpoints"] = bindings(configs, cfg["paths"])
        pieces.append(raw["shape_sha256"])
    check(0 < useful <= byte_count and 20 * extra <= byte_count, "postflight exceeds 5% of measured payload")
    elapsed = max(stop)-min(start)
    common = intersect(events, len(start))
    overlap = max(0, min(stop)-max(start))
    return dict(scope="paired_sparse", trials=trials, routes=routes, shapes=pieces, bytes=byte_count,
                useful_bytes=useful, postflight_bytes=extra, series_ns=elapsed, series_GBps=useful/elapsed,
                common_series_fraction=overlap/elapsed, common_series_ns=overlap,
                common_active_fraction=common/elapsed, common_active_ns=common)


def summarize_side(row, payload):
    check(row["source"] in ("fwctl", "bytes") and row["flow"] == "B-A", "require A RX and B TX bytes")
    duration, by_id = ut.net_rates(ut.intervals(row))
    names = row["endpoints"]
    check(by_id.keys() == names.keys() and len(set(names.values())) == len(names)
          and all(re.fullmatch(r"\d+/\d+/\d+", k) for k in names.values()), "bad physical endpoint map")
    ports = {names[k]: v for k, v in by_id.items()}
    total = sum(r["net"] for r in ports.values())
    reasons = []
    if not .90 <= total/payload <= 1.75:
        reasons.append("byte_coverage")
    idle = 0
    for p, v in ports.items():
        v["share"] = v["net"]/total if total else 0
        v["GBps"] = v["net"]/duration
        baseline = max(v["idle_per_s"]) * duration / 1e9
        idle += baseline
        if baseline > .05 * total:
            reasons.append(p + "_background")
    if idle > .10 * total:
        reasons.append("aggregate_background")
    bins = []
    for i in range(len(row["snapshots"])-3):
        rate = {k: r["net_per_s"][i] for k, r in ports.items()}
        here = sum(rate.values())
        threshold = max(.10 * here, .02 * total * 1e9/duration)
        bins.append(sorted(k for k, v in rate.items() if here and v >= threshold))
    return dict(duration_ns=duration, ports=ports, active=bins, net_bytes=total, DL_GBps=total/duration,
                coverage=total/payload), reasons


def observed(a, b, args):
    check((a["side"], b["side"]) == ("A", "B")
          and all(a[k] == b[k] for k in ("at", "trial", "session", "bin_seconds", "flow"))
          and len(a["snapshots"]) == len(b["snapshots"]), "mismatched trial, session, direction or windows")
    check(0 <= args.skew_ms <= a["bin_seconds"] * 25, "supply measured clock skew bound, max 2.5% of a bin")
    counters = ut.counter_set(a, b)
    lo, hi = ut.capture_span(a)
    guard = args.skew_ms * 1e6
    low = max(r["snapshots"][1]["wall_ns"] + r["snapshots"][1]["read_ns"] for r in (a, b)) + guard
    high = min(r["snapshots"][-2]["wall_ns"] - r["snapshots"][-2]["read_ns"] for r in (a, b)) - guard
    source = source_evidence(args, int(a["trial"]), low, high)
    sides, reasons = {}, []
    for side, row in (("A", a), ("B", b)):
        sides[side], errors = summarize_side(row, source["bytes"])
        reasons.extend(side + "_" + x for x in errors)
    x, y = sides["A"], sides["B"]
    if abs(x["net_bytes"] - y["net_bytes"]) > .15 * max(x["net_bytes"], y["net_bytes"]):
        reasons.append("peer_total_mismatch")
    duration = max(x["duration_ns"], y["duration_ns"])
    if args.native and source["common_active_ns"] < 1.5e9 * a["bin_seconds"]:
        reasons.append("short_common_activity")
    return dict(session=a["session"], counters=counters, skew_bound_ms=args.skew_ms, span=[lo, hi],
                trial=int(a["trial"]), bin_seconds=a["bin_seconds"], source=source, sides=sides,
                transfer_window_GBps=source["bytes"]/duration, reasons=reasons, evidence="unknown")


def aligned(out, left, right, isolated):
    a, b = out["sides"]["A"], out["sides"]["B"]
    x, y = a["ports"][left], b["ports"][right]
    if min(x["share"], y["share"]) < (.90 if isolated else .10):
        return []
    if abs(x["net"] - y["net"]) > .15 * max(x["net"], y["net"]):
        return []
    result = []
    for i, (p, q) in enumerate(zip(a["active"], b["active"])):
        if left not in p or right not in q or (isolated and (len(p) != 1 or len(q) != 1)):
            continue
        u, v = x["net_per_s"][i], y["net_per_s"][i]
        if abs(u-v) <= .15 * max(u, v):
            result.append(i)
    return result


def solo(out):
    left, right = (max(v["ports"], key=lambda k: v["ports"][k]["net"]) for v in out["sides"].values())
    joint = aligned(out, left, right, True)
    if len(joint) < 2:
        out["reasons"].append("no_isolated_endpoint_pair")
    if not out["reasons"]:
        out.update(evidence="observed_endpoint_pair", pair=[left, right], bins=joint)
    return out


def calibrated(out, solos):
    spans, trials = [], set(out["source"]["trials"])
    edges = {}
    for s in solos:
        check(s["evidence"] == "observed_endpoint_pair" and s["counters"] == out["counters"]
              and not s["reasons"] and s["session"] == out["session"]
              and s["source"]["scope"] == out["source"]["scope"], "incompatible solo calibration")
        left, right = s["pair"]
        check(len(aligned(s, left, right, True)) >= 2, "invalid solo observation")
        lo, hi = s["span"]
        check(lo < hi < out["span"][0] and all(hi < x or lo > y for x, y in spans)
              and trials.isdisjoint(s["source"]["trials"]), "overlapping or recycled solo")
        spans.append((lo, hi))
        trials.update(s["source"]["trials"])
        check(all((left == p) == (right == q) for p, q in edges), "nonunique physical association")
        edges.setdefault((left, right), []).append(s["trial"])
    return edges


def joint(out, solos, require, rates):
    sides = out["sides"]
    combos = []
    for row in sides.values():
        eligible = sorted(k for k, v in row["ports"].items() if v["share"] >= .10)
        combos.append({c: {i for i, active_set in enumerate(row["active"]) if set(c).issubset(active_set)}
                       for c in combinations(eligible, require)})
    best = max(((x, y, sorted(ix & iy)) for x, ix in combos[0].items() for y, iy in combos[1].items()),
               key=lambda v: len(v[2]), default=([], [], []))
    out.update(required=require, independent={"A": best[0], "B": best[1], "bins": best[2]})
    if len(best[2]) < 2:
        out["reasons"].append("insufficient_joint_activity")
    if not solos:
        check(not rates, "line rates require paired solos")
        if not out["reasons"]:
            out["evidence"] = "joint_endpoint_windows_only"
        return out
    edges = calibrated(out, solos)
    events = {k: set(aligned(out, *k, False)) for k in edges}
    chosen, joint_bins = max(((pairs, sorted(set.intersection(*(events[p] for p in pairs))))
                              for pairs in combinations(edges, require)),
                             key=lambda x: len(x[1]), default=([], []))
    out.update(pairs=[dict(A=p, B=q, trials=edges[p, q], bins=sorted(events[p, q])) for p, q in edges],
               selected=chosen, bins=joint_bins)
    if len(joint_bins) < 2:
        out["reasons"].append("insufficient_paired_overlap")
    if rates and not out["reasons"]:
        cap = {}
        for p, q in chosen:
            speeds = rates["A"][p], rates["B"][q]
            check(all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in speeds), "invalid Gbit/s")
            cap[p] = min(speeds)/8
            for side, key in (("A", p), ("B", q)):
                if max(sides[side]["ports"][key]["net_per_s"]) > cap[p]*1.10e9:
                    out["reasons"].append("above_nominal")
        for i, row in enumerate(sides.values()):
            if sum(r["share"] for k, r in row["ports"].items() if k not in {e[i] for e in chosen}) > .02:
                out["reasons"].append("traffic_on_unselected_ports")
        if not out["reasons"]:
            nominal = sum(cap.values())
            out.update(nominal_GBps=nominal, transfer_fraction=out["transfer_window_GBps"]/nominal)
    if not out["reasons"]:
        out["evidence"] = "joint_paired_DL_windows"
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest="op", required=True)
    scan_cli = sub.add_parser("scan")
    scan_cli.add_argument("--side", choices="AB", required=True)
    scan_cli.add_argument("--session", required=True)
    scan_cli.add_argument("--ubctl-log", type=Path)
    scan_cli.add_argument("--topo-log", type=Path)
    scan_cli.add_argument("--sysroot", type=Path)
    scan_cli.add_argument("--probe-fwctl", action="store_true")
    sample_cli = sub.add_parser("sample")
    sample_cli.add_argument("inventory", type=Path)
    sample_cli.add_argument("--trial", required=True, type=int)
    sample_cli.add_argument("--at", required=True, type=int)
    sample_cli.add_argument("--bins", type=int, default=8)
    sample_cli.add_argument("--bin-seconds", type=int, default=1)
    sample_cli.add_argument("--byte-file", action="append", help="verified chip/die/port=path, A RX or B TX")
    for name in ("candidates", "solo", "joint"):
        p = sub.add_parser(name)
        p.add_argument("A", type=Path)
        p.add_argument("B", type=Path)
        if name == "candidates":
            continue
        p.add_argument("--skew-ms", required=True, type=float)
        p.add_argument("--configs", nargs=2, type=Path, metavar=("A_CFG", "B_CFG"),
                       help="record device and EID indices from both original bw5_native configs")
        how = p.add_mutually_exclusive_group(required=True)
        how.add_argument("--native", action="append", nargs=2, type=Path, metavar=("A_DIR", "B_DIR"))
        how.add_argument("--payload", type=int, help="independently verified one-way transferred bytes")
        if name == "joint":
            p.add_argument("--solos", nargs="+", type=Path)
            p.add_argument("--require", type=int, choices=(2, 3, 4), required=True)
            p.add_argument("--rates", type=Path, help="verified Gbit/s by side and chip/die/port")
    args = parser.parse_args(argv)
    try:
        if args.op == "scan":
            out = scan(args)
        elif args.op == "candidates":
            out = candidates(load(args.A), load(args.B))
        elif args.op == "sample":
            out = sample(args)
        else:
            check(args.native or not args.configs, "configs require native traffic logs")
            out = observed(load(args.A), load(args.B), args)
            if args.op == "solo":
                solo(out)
            else:
                joint(out, [load(p) for p in args.solos or []], args.require, load(args.rates) if args.rates else None)
        print(json.dumps(out, separators=(",", ":"), allow_nan=False))
        return int(out.get("evidence") == "unknown")
    except (ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError, IndexError, struct.error) as exc:
        info = dict(evidence="unknown", error=type(exc).__name__)
        if type(exc) is ValueError:
            info["reason"] = str(exc)
        if isinstance(exc, OSError):
            info["errno"] = exc.errno
        print(json.dumps(info))
        return 2


if __name__ == "__main__":
    sys.exit(main())
