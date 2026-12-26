"""Read-only UB inventory, two-host traffic attribution and perftest unit checks."""

import argparse
import ctypes
import fcntl
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import sys
import time


def check(ok, message):
    if not ok:
        raise ValueError(message)


def command(*args):
    return subprocess.run(args, text=True, capture_output=True, timeout=5, check=True).stdout


def number(path):
    try:
        s = path.read_text().strip()
        return int(s, 0) if re.fullmatch(r"-?\d+|0x[\da-fA-F]+", s) else None
    except (ValueError, OSError):
        return None


def address(text):
    try:
        return int(ipaddress.IPv6Address(text.strip()))
    except ValueError:
        return None


def parse_topo(text, eids):
    nodes = re.findall(r"show node (\d+) topo info", text, flags=re.I)
    check(len(nodes) <= 1, "expected one local topology map")
    result = dict(node=int(nodes[0]) if nodes else None, links=[], bonds=[])
    die = port = ue = bond = None
    for line in map(str.strip, text.splitlines()):
        if m := re.fullmatch(r"IODie (\d+):", line):
            die = int(m[1])
            port = None
        elif m := re.fullmatch(r"(?:Port (\d+): )?Connected to (?:Node (\d+), )?IODie (\d+), Port (\d+)", line):
            if m[1]:
                port = int(m[1])
            if die is not None and port is not None:
                result["links"].append(dict(local=[die, port], peer_node=int(m[2]) if m[2] else None,
                                            peer=[int(m[3]), int(m[4])]))
        elif m := re.match(r"Dev (\d+)(?: \((bonding_dev_\d+)\))?:", line):
            bond = dict(index=int(m[1]), name=m[2], members=[])
            result["bonds"].append(bond)
            die = port = ue = None
        elif bond is not None and (m := re.fullmatch(r"UE (\d+)(?: \((udma\d+)\))?:", line)):
            ue = dict(index=int(m[1]), device=m[2], ports={})
            bond["members"].append(ue)
        elif ue is not None:
            if m := re.fullmatch(r"(Chip|Die) id: (\d+)", line):
                ue[m[1].lower()] = int(m[2])
            elif m := re.fullmatch(r"Port (\d+): ([\da-fA-F:.]+)", line):
                key = address(m[2])
                if key:
                    ue["ports"][m[1]] = eids.get(key, [])
            elif line == "Cna:":
                ue = None
    return result


def locality(d):
    real = (d / "device").resolve()
    for ancestor in (real, *real.parents):
        if ancestor.name in ("devices", "sys", ""):
            break
        nid = number(ancestor / "numa_node")
        if nid is not None and nid >= 0:
            return nid
    return None


def inventory(root, admin=None):
    sysfs = root / "sys/class"
    entries = {}
    eids = {}
    for name in ("ubcore", "uburma"):
        for d in sorted((sysfs / name).glob("*")):
            if d.name in entries or not re.fullmatch(r"udma\d+|bonding_dev_\d+", d.name):
                continue
            fields = ("max_jfs_depth", "max_jfc_depth", "max_jfs_sge", "max_jfs_rsge", "max_jfr_sge",
                      "max_jetty", "max_read_size", "max_write_size", "port_count", "transport_type")
            caps = {k: number(d / k) for k in fields}
            ports = {}
            for p in sorted(d.glob("port[0-9]*")):
                ports[p.name] = {k: number(p / k) for k in ("state", "active_width", "active_speed", "active_mtu")}
            valid = []
            for eid in [*d.glob("eids/eid[0-9]*"), *d.glob("eid[0-9]*/eid")]:
                try:
                    key = address(eid.read_text())
                except OSError:
                    continue
                if key:
                    idx = int(re.search(r"eid(\d+)", str(eid.relative_to(d)))[1])
                    valid.append(idx)
                    eids.setdefault(key, []).append([d.name, idx])
            entries[d.name] = dict(kind="logical" if d.name.startswith("bond") else "candidate",
                                   numa=locality(d), access_node=(root / "dev/uburma" / d.name).exists(),
                                   eid_indexes=sorted(set(valid)), ports=ports, capabilities=caps)
    fwctl = sorted(d.name for d in (root / "dev/fwctl").glob("fwctl*") if re.fullmatch(r"fwctl\d+", d.name))
    result = dict(devices=entries, fwctl=fwctl)
    if admin:
        try:
            result["topology"] = parse_topo(command(admin, "show", "topo"), eids)
        except (OSError, subprocess.SubprocessError, ValueError):
            result["topology_error"] = "unavailable_or_unsupported"
    return result


def pair(a, b):
    left, right = a["topology"], b["topology"]
    check(left["node"] is not None and right["node"] is not None and left["node"] != right["node"],
          "need distinct nodes from two local B089 topology maps")

    def links(topo, peer):
        found = [(tuple(x["local"]), tuple(x["peer"])) for x in topo["links"] if x["peer_node"] == peer["node"]]
        check(len(set(x for x, _ in found)) == len(set(y for _, y in found)) == len(found),
              "ambiguous or duplicated physical endpoints")
        return set(found)

    forward = links(left, right)
    reverse = {(y, x) for x, y in links(right, left)}
    return dict(reciprocal_candidates=sorted(forward & reverse), asymmetric=sorted(forward ^ reverse),
                evidence="physical_map_only" if forward & reverse else "unknown")


def admin_packets(device, direction):
    check(re.fullmatch(r"udma\d+", device), "use a physical udma device for packet evidence")
    report = command("urma_admin", "show_stats", "--dev", device, "--resource_type", "8", "--key", "0")
    matches = re.findall(r"^\s*" + direction + r"_pkt\s*:\s*(\d+)\s*$", report, flags=re.M)
    check(len(matches) == 1, "missing or ambiguous device packet counter")
    return int(matches[0])


# openEuler b348f069274e, include/uapi/fwctl/{fwctl,ub_fwctl}.h and drivers/fwctl/ub/ub_common.h
_FWCTL_INFO = 0x9A00
_FWCTL_RPC = 0x9A01
_FWCTL_DEVICE_TYPE_UB = 5
_FWCTL_RPC_DEBUG_READ_ONLY = 1
_QUERY_DL_RT_BANDWIDTH = 0x1C
_PORT = struct.Struct("=IIQQ")
_NPORT = 64


def dl_counters(device, ports):
    check(re.fullmatch(r"fwctl\d+", device) and ports and all(0 <= p < 32 for p in ports),
          "expected fwctlN and a port in the 32-bit request bitmap")
    info = bytearray(struct.pack("=IIIIQ", 24, 0, 0, 0, 0))
    query = ctypes.create_string_buffer(struct.pack("=IIIII", _QUERY_DL_RT_BANDWIDTH, 4, 0, 0,
                                                   sum(1 << p for p in set(ports))), 20)
    data = ctypes.create_string_buffer(12 + _NPORT * _PORT.size)
    rpc = bytearray(struct.pack("=IIIIQQ", 32, _FWCTL_RPC_DEBUG_READ_ONLY, len(query), len(data),
                                ctypes.addressof(query), ctypes.addressof(data)))
    with open("/dev/fwctl/" + device, "rb", buffering=0) as fd:
        check(stat.S_ISCHR(os.fstat(fd.fileno()).st_mode), "expected a fwctl character device")
        fcntl.ioctl(fd, _FWCTL_INFO, info, True)
        check(struct.unpack_from("=I", info, 8)[0] == _FWCTL_DEVICE_TYPE_UB, "unexpected fwctl device type")
        fcntl.ioctl(fd, _FWCTL_RPC, rpc, True)
    status, _, size = struct.unpack_from("=iII", data)
    check(status == 0 and size == _NPORT * _PORT.size, f"invalid DL reply, status={status}")
    result = {}
    for port, valid, tx, rx in _PORT.iter_unpack(data.raw[12:]):
        if valid == 1:
            check(port in ports and port not in result, "unexpected or duplicate DL port")
            result[port] = dict(tx=tx, rx=rx)
    check(set(ports) == result.keys(), "incomplete DL result")
    return result


def build_reader(args):
    kind = next(k for k in ("bytes", "admin", "fwctl") if getattr(args, k, None))
    ids = {}
    groups = {}
    seen = set()
    for item in getattr(args, kind):
        label, _, spec = item.partition("=")
        check(re.fullmatch(r"p\d+", label) and label not in ids and spec, "use unique pN=source aliases")
        key = spec
        if kind == "fwctl":
            name, _, value = spec.partition("/")
            check(re.fullmatch(r"fwctl\d+", name) and value.isdecimal(), "expected pN=fwctlN/port")
            key = (name, int(value))
            groups.setdefault(name, {})[int(value)] = label
        elif kind == "bytes":
            path = Path(spec).resolve(strict=True)
            check(not any(s.startswith(("bond", "ipourma")) for s in (*Path(spec).parts, *path.parts)),
                  "logical aggregate or IP counters cannot represent a physical UB port")
            s = path.stat()
            key = (s.st_dev, s.st_ino)
        check(key not in seen, "aliased physical sources")
        ids[label] = spec
        seen.add(key)
    direction = "rx" if args.side == args.flow[-1] else "tx"

    def read():
        if kind == "admin":
            return {p: admin_packets(v, direction) for p, v in ids.items()}
        if kind == "fwctl":
            result = {}
            for name, labels in groups.items():
                values = dl_counters(name, labels)
                result.update({label: values[port][direction] for port, label in labels.items()})
            return result
        return {p: number(Path(v)) for p, v in ids.items()}

    return kind, read


def sample(args):
    check(1 <= args.bin_seconds <= 60 and 3 <= args.bins <= 120, "use 3..120 bins of 1..60 seconds")
    check(re.fullmatch("[A-Za-z0-9_-]{1,60}", args.trial), "invalid trial alias")
    source, read = build_reader(args)
    first = args.at - args.bin_seconds
    check(first > time.time(), "choose an epoch leaving time for a complete idle bin")
    samples = []
    for i in range(args.bins + 3):
        time.sleep(max(0, first + i * args.bin_seconds - time.time()))
        t, wall = time.monotonic_ns(), time.time_ns()
        values = read()
        elapsed = time.monotonic_ns() - t
        check(values and all(type(x) is int and x >= 0 for x in values.values()), "counter unavailable")
        samples.append(dict(wall_ns=wall + elapsed // 2, steady_ns=t + elapsed // 2,
                            read_ns=elapsed, values=values))
    return dict(side=args.side, source=source, flow=args.flow, trial=args.trial, at=args.at,
                bin_seconds=args.bin_seconds, snapshots=samples)


def intervals(r):
    rows = []
    expect = r["bin_seconds"] * 10**9
    check(len(r["snapshots"]) >= 6 and expect > 0, "need at least 3 active bins and idle bins on both sides")
    for i, point in enumerate(r["snapshots"]):
        values = point["values"]
        check(values and all(re.fullmatch(r"p\d+", k) and type(v) is int and v >= 0 for k, v in values.items()),
              "invalid counter")
        expected = r["at"] * 10**9 + (i - 1) * expect
        check(0 <= point["read_ns"] <= expect * .025 - abs(point["wall_ns"] - expected),
              "late sample or excessive counter sweep")
        if i:
            prev = r["snapshots"][i - 1]
            span = point["steady_ns"] - prev["steady_ns"]
            check(abs(span - expect) < expect * .05 and values.keys() == prev["values"].keys(),
                  "invalid sample spacing or changed physical ports")
            delta = {k: values[k] - prev["values"][k] for k in values}
            check(min(delta.values()) >= 0, "counter reset or wrap")
            rows.append(dict(span=span, delta=delta))
    return rows


def net_rates(rows):
    duration = sum(r["span"] for r in rows[1:-1])
    result = {}
    for port in rows[0]["delta"]:
        rates = [r["delta"][port] * 1e9 / r["span"] for r in rows]
        idle = max(rates[0], rates[-1])
        raw = sum(r["delta"][port] for r in rows[1:-1])
        net = max(0, raw - idle * duration / 1e9)
        result[port] = dict(delta=raw, idle_per_s=[rates[0], rates[-1]], net=net,
                            net_per_s=[max(0, x - idle) for x in rates[1:-1]])
    return duration, result


def compare(a, b, mapped, payload=None):
    check(a["side"] == "A" and b["side"] == "B" and a["flow"] in ("B-A", "A-B"), "expected side A then B")
    check(all(a[k] == b[k] for k in ("at", "bin_seconds", "flow", "trial")) and
          len(a["snapshots"]) == len(b["snapshots"]), "mismatched trial, window or direction")
    check({a["source"], b["source"]} <= {"fwctl", "bytes", "admin"}, "unknown counter source")
    packets = a["source"] == "admin"
    check((b["source"] == "admin") == packets, "packet and byte evidence cannot be mixed")
    check(payload is None or payload > 0, "payload must be positive")
    ad, aa = net_rates(intervals(a))
    bd, bb = net_rates(intervals(b))
    check(aa.keys() == bb.keys(), "unmatched physical links")
    units = "packets" if packets else "bytes"
    reasons = []
    if not mapped:
        reasons.append("physical_links_not_verified")
    if payload is None and not packets:
        reasons.append("missing_measured_payload")
    sides = {}
    for name, d, ports in (("A", ad, aa), ("B", bd, bb)):
        total = sum(x["net"] for x in ports.values())
        if not total:
            reasons.append(f"{name}_no_signal")
        elif not packets and payload and not .90 <= total / payload <= 1.75:
            reasons.append(f"{name}_coverage_or_unrelated_traffic")
        for k, rec in ports.items():
            rec["share"] = rec["net"] / total if total else None
            if max(rec["idle_per_s"]) * d / 1e9 > total * .05:
                reasons.append(f"{name}_{k}_background")
        sides[name] = dict(ports=ports, duration_ns=d, net_total=total, net_per_s=total * 1e9 / d)
        idle = sum(max(v["idle_per_s"]) for v in ports.values())
        if idle * d / 1e9 > total * .10:
            reasons.append(f"{name}_aggregate_background")
    matched = {}
    for k in aa:
        x, y = aa[k], bb[k]
        if (abs(x["net"] - y["net"]) > max(.15 * max(x["net"], y["net"]),
                                            .01 * max(sides["A"]["net_total"], sides["B"]["net_total"]))):
            reasons.append(f"{k}_unmatched_peer")
        matched[k] = min(x["net"], y["net"])
    denom = sum(matched.values())
    shares = {k: v / denom for k, v in matched.items()} if denom else {}
    concurrent = 0
    for i in range(len(a["snapshots"]) - 3):
        rates = {k: min(aa[k]["net_per_s"][i], bb[k]["net_per_s"][i]) for k in matched}
        total = sum(rates.values())
        threshold = max(.10 * total, .02 * denom * 1e9 / max(ad, bd))
        if total > 0 and sum(rate >= threshold for rate in rates.values()) >= 2:
            concurrent += 1
    result = dict(trial=a["trial"], unit=units, flow=a["flow"], sides=sides, matched_shares=shares,
                  simultaneous_bins=concurrent, reasons=reasons, evidence="unknown")
    if not reasons:
        result["evidence"] = ("multi_link" if concurrent >= 2 and sum(v >= .10 for v in shares.values()) >= 2
                              else "split_unconfirmed") + "_" + units
        result["jain_fairness"] = 1 / (len(shares) * sum(x*x for x in shares.values()))
    return result


def perftest(text):
    """Parse a one-way B089 BW report. MsgRate is an independent unit consistency check."""
    check("BW average[MB/sec]" in text and "MsgRate[Mpps]" in text, "unsupported benchmark header")
    report = {}
    for field, key in (("Number of jettys", "jettys"), ("JFS depth", "depth"), ("JFS post list", "chain"),
                       ("CQ Moderation", "cq_mod")):
        hits = re.findall(r"^\s*" + field + r"\s*:\s*(\d+)", text, flags=re.M)
        check(len(hits) <= 1, "one perftest run per input")
        if hits:
            report[key] = int(hits[0])
    report.setdefault("chain", 1)
    rows = re.findall(r"^[ \t]*(\d+)[ \t]+(\d+)[ \t]+[\d.]+[ \t]+([\d.]+)[ \t]+([\d.]+)[ \t\r]*$", text, flags=re.M)
    check(len(rows) == 1, "need exactly one completed one-way BW row")
    size, n, raw, mpps = rows[0]
    mib = float(raw)
    gbps = mib * (1 << 20) / 1e9
    via_rate = float(mpps) * int(size) / 1000
    check(int(n) > 0 and min(gbps, via_rate) > 0 and math.isclose(gbps, via_rate, rel_tol=.004,
          abs_tol=0.000006 + .00000051 * int(size) / 1000), "Mpps disagrees with B089 MiB/s arithmetic")
    report.update(row_bytes=int(size), reported_iterations=int(n), raw_MB_label=mib, GBps=gbps,
                  Mpps=float(mpps), checked_GBps=via_rate)
    return report


def poll_deltas(lines):
    """Use one issuer's diagnostic excerpt. Do not copy hostnames or log prefixes."""
    fields = {"rail", "thread_cpu_ns", "calls", "cqes", "full", "empty", "spins", "rests",
              "posted", "rest_ns", "poll_errors"}
    first, last, seen = {}, {}, {}
    for number, line in enumerate(lines, 1):
        if "[URMA_POLL_TOTAL]" not in line:
            continue
        tail = line.split("[URMA_POLL_TOTAL]", 1)[1]
        items = re.findall(r"\b([a-z_]+)=(\d+)\b", tail)
        check(len(items) == len(fields) and {k for k, _ in items} == fields, "incomplete poll counters")
        row = {k: int(v) for k, v in items}
        rail = row.pop("rail")
        check(rail < 4 and row["empty"] + row["full"] + row["poll_errors"] <= row["calls"],
              "invalid rail or poll counts")
        if rail in last:
            check(all(v >= last[rail][1][k] for k, v in row.items()), "different process epochs or counter reset")
        first.setdefault(rail, (number, row))
        last[rail] = number, row
        seen[rail] = seen.get(rail, 0) + 1
    check(first, "no URMA_POLL_TOTAL records")
    result = {}
    for rail, (begin, before) in first.items():
        end, after = last[rail]
        change = {k: after[k] - v for k, v in before.items()}
        calls, events = change["calls"], change["cqes"]
        active = calls - change["empty"] - change["poll_errors"]
        check(calls > 0 and change["full"] <= active <= events and (active or not events),
              "need two consistent poll snapshots per rail")
        result[rail] = dict(lines=[begin, end], snapshots=seen[rail], delta=change,
                            cpu_ns_per_cr=change["thread_cpu_ns"] / events
                            if events and change["thread_cpu_ns"] else None,
                            empty_fraction=change["empty"] / calls,
                            full_fraction_of_nonempty=change["full"] / active if active else None,
                            cr_per_nonempty=events / active if active else None,
                            ns_per_rest=change["rest_ns"] / change["rests"] if change["rests"] else None)
    return dict(rails=result, evidence="unknown" if any(r["delta"]["poll_errors"] for r in result.values())
                else "poll_deltas")


def arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest="op", required=True)
    scan = sub.add_parser("inventory")
    scan.add_argument("--admin", action="store_true", help="also parse local urma_admin show topo")
    sub.add_parser("poll").add_argument("log", type=Path)
    test = sub.add_parser("perftest")
    test.add_argument("log", type=Path)
    for k in ("pair", "compare"):
        run = sub.add_parser(k)
        run.add_argument("A", type=Path)
        run.add_argument("B", type=Path)
        if k == "compare":
            run.add_argument("--physical-map-verified", action="store_true",
                             help="both aliases physically matched by topology and solo-link calibration")
            run.add_argument("--payload", type=int, help="verified one-way bytes within measurement bins")
    measure = sub.add_parser("sample")
    measure.add_argument("--trial", required=True)
    measure.add_argument("--side", choices=("A", "B"), required=True)
    measure.add_argument("--flow", choices=("A-B", "B-A"), default="B-A")
    measure.add_argument("--at", required=True, type=int, help="epoch second of first active bin")
    measure.add_argument("--bins", type=int, default=8)
    measure.add_argument("--bin-seconds", type=int, default=1)
    sources = measure.add_mutually_exclusive_group(required=True)
    sources.add_argument("--fwctl", action="append", metavar="pN=fwctlN/port", help="UB b348f069 DL byte query")
    sources.add_argument("--bytes", action="append", metavar="pN=path", help="verified physical direction byte file")
    sources.add_argument("--admin", action="append", metavar="pN=udmaN", help="device packets, not bytes")
    return parser.parse_args(argv)


def main(argv=None):
    args = arguments(argv)
    try:
        if args.op == "inventory":
            out = inventory(Path("/"), "urma_admin" if args.admin else None)
        elif args.op == "perftest":
            out = perftest(args.log.read_text())
        elif args.op == "poll":
            with args.log.open(errors="replace") as lines:
                out = poll_deltas(lines)
        elif args.op == "sample":
            out = sample(args)
        else:
            a, b = (json.loads(p.read_text()) for p in (args.A, args.B))
            out = pair(a, b) if args.op == "pair" else compare(a, b, args.physical_map_verified, args.payload)
        print(json.dumps(out, separators=(",", ":"), allow_nan=False))
        return int(out.get("evidence") == "unknown" or (args.op == "inventory" and
                   (not out["devices"] or (args.admin and not out.get("topology", {}).get("links")))))
    except (ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError, struct.error) as exc:
        # No paths, addresses, command output or device credentials in the evidence directory.
        info = dict(evidence="unknown", failure=type(exc).__name__)
        if type(exc) is ValueError:
            info["hint"] = str(exc)
        if isinstance(exc, OSError):
            info["errno"] = exc.errno
        print(json.dumps(info))
        return 2


if __name__ == "__main__":
    sys.exit(main())
