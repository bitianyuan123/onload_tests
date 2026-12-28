import contextlib
import ctypes
from io import StringIO
import json
from pathlib import Path
import stat
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bw8_ports as p


def controller(idx, chip):
    text = f"ubctl_id: {idx}\nchip_id: {chip}\ndie_id: 1\nport_count: 4\n"
    for k in range(4, 8):
        text += f"port_id: {k:#x}\nport_type: ub\nlink_status: {'up' if k < 6 else 'down'}\n"
    return text


UB = controller(0, 1) + "\n" + controller(1, 0) + "\ntotal ubctl count: 2\n"
KEYS = ["0/1/4", "0/1/5", "1/1/4", "1/1/5"]
ALL = (1000,) * 4


def capture(side, trial, bins, at, source="fwctl"):
    ids = {f"p{i}": key for i, key in enumerate(KEYS if side == "A" else KEYS[::-1])}
    row = dict(side=side, snapshots=[], trial=str(trial), session="s", flow="B-A", at=at,
               source=source, counter_id=("a" if side == "A" else "b") * 64, endpoints=ids, bin_seconds=1)
    ns = (at-1)*10**9
    counter = {k: 0 for k in ids}
    for values in [[0]*4, [10]*4, *[[v+10 for v in b] for b in bins], [10]*4]:
        counter = {k: v + counter[k] for k, v in zip(ids, values)}
        row["snapshots"].append(dict(steady_ns=ns, wall_ns=ns, read_ns=1000, values=counter))
        ns += 10**9
    return row


def observed(bins=(ALL,)*4, at=200, trial=10, other=None):
    a, b = capture("A", trial, bins, at), capture("B", trial, other or bins, at)
    args = SimpleNamespace(skew_ms=1, payload=sum(map(sum, bins)), native=None)
    return p.observed(a, b, args)


def solos():
    return [p.solo(observed([tuple(4000*int(j == i) for j in range(4))]*4, 10*i+10, i+1)) for i in range(4)]


class Scan(unittest.TestCase):
    def test_real_shape_and_reversed_controller_order(self):
        ports = p.parse_ubctl("prompt# ubctl ls\n" + UB + "prompt#\n")
        self.assertEqual(8, len(ports))
        self.assertEqual(KEYS, p.active(ports))
        self.assertEqual(0, ports["1/1/5"]["ubctl_id"])
        self.assertEqual(1, ports["0/1/4"]["ubctl_id"])
        self.assertEqual(ports, p.parse_ubctl(UB.replace("0x4", "4")))

    def test_incomplete_duplicate_or_non_ub(self):
        for text in ("", UB[:-2], UB.replace("port_count: 4", "port_count: 3"),
                     UB.replace("0x5", "0x4"), UB.replace("chip_id: 1", "chip_id: 0"),
                     UB.replace("link_status: up", ""), UB+UB):
            with self.assertRaises(ValueError):
                p.parse_ubctl(text)
        self.assertFalse(p.active(p.parse_ubctl(UB.replace("type: ub", "type: eth"))))

    def test_offline_scan_preserves_device_names_and_removes_eids(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base/"ub").write_text(UB)
            (base/"admin").write_text("""=== show node 3 topo info ===
IODie 0:
Port 0: Connected to Node 2, IODie 1, Port 1
Dev 1 (bonding_dev_1): 2001:db8::1
 UE 0 (udmac0d1e3):
 Chip id: 0
 Die id: 1
 Port eid:
 Port 0: 2001:db8::2
""")
            eid = base/"sys/class/ubcore/udmac0d1e3/eids"
            eid.mkdir(parents=True)
            (eid/"eid17").write_text("2001:db8::2")
            (eid/"eid4").write_text("::")
            with patch.object(p.ut, "command", side_effect=AssertionError), contextlib.redirect_stdout(StringIO()) as io:
                self.assertEqual(0, p.main(["scan", "--side", "A", "--session", "s", "--ubctl-log",
                    str(base/"ub"), "--topo-log", str(base/"admin"), "--sysroot", str(base)]))
            self.assertNotIn("2001:", io.getvalue())
            row = json.loads(io.getvalue())
            self.assertEqual(row["up"], KEYS)
            self.assertFalse(row["ready"])
            self.assertEqual(row["devices"]["udmac0d1e3"]["eid_indexes"], [17])
            member = row["topology"]["bonds"][0]["members"][0]
            self.assertEqual(member["ports"], {"0": [["udmac0d1e3", 17]]})
            self.assertEqual(member["device"], "udmac0d1e3")
            self.assertFalse(p.candidates(row, dict(row, side="B"))["admin"].get("reciprocal_candidates"))

    def test_four_sources_eight_relations_and_distinct_port_assignments(self):
        def host(side, node):
            lines = [f"=== show node {node} topo info ==="]
            for die in range(2):
                lines.append(f"IODie {die}:")
                for port in range(9):
                    if port in (4, 5):
                        lines.extend([f"Port {port}: Connected to IODie 0, Port {port}",
                                      f"        Connected to IODie 1, Port {port}"])
                    else:
                        lines.append(f"Port {port}: Not connected")
            topo = p.ut.parse_topo("\n".join(lines), {})
            self.assertEqual(topo, p.ut.parse_topo(" ".join(lines), {}))
            return dict(topology=topo, up=KEYS, side=side, session="s", devices={}, ready=False)

        a, b = host("A", 7), host("B", 9)
        duo = p.candidates(a, b)
        summary = duo["A"]["matrix"]
        self.assertEqual((4, 8, True), (summary["source_ports"], summary["relation_count"],
                                       summary["port_labels_agree"]))
        self.assertEqual(duo["evidence"], "candidates_only")
        self.assertEqual(duo["admin"]["reciprocal_candidates"], [])
        self.assertEqual(len(duo["admin"]["peerless_candidates"]), 8)
        self.assertEqual(len(duo["admin"]["four_way_candidates"]), 4)
        for group in duo["admin"]["four_way_candidates"]:
            self.assertEqual(len({dst for _, dst in group}), 4)
            self.assertTrue(all(src[1] == dst[1] for src, dst in group))
        b["topology"]["links"].pop()
        self.assertEqual(len(p.candidates(a, b)["admin"]["four_way_candidates"]), 2)
        b["up"] = KEYS[:-1]
        self.assertNotIn("four_way_candidates", p.candidates(a, b)["admin"])

    def test_down_port_does_not_inherit_previous_target(self):
        topo = p.ut.parse_topo("IODie 0: Port 4: Connected to IODie 1, Port 4 "
                              "Port 5: Not connected Connected to IODie 1, Port 5", {})
        self.assertEqual(len(topo["links"]), 1)
        self.assertFalse(p.matrix_summary(topo, KEYS)["port_labels_agree"])

    def test_readonly_fwctl_match(self):
        def ioctl(fd, code, data, mutable):
            self.assertTrue(mutable)
            if code == p.ut._FWCTL_INFO:
                struct.pack_into("=I", data, 8, p.ut._FWCTL_DEVICE_TYPE_UB)
                return
            self.assertEqual(code, p.ut._FWCTL_RPC)
            size, scope, n, m, src, dst = struct.unpack("=IIIIQQ", data)
            self.assertEqual((size, scope, n, m), (32, 1, 24, 20))
            self.assertEqual(ctypes.string_at(src, n), struct.pack("=II16x", 0xAAAA, 8))
            ctypes.memmove(dst, struct.pack("=iIIHHB3x", 0, 3, 1*8, 1, 1, 0), m)
        with patch("builtins.open") as f, patch.object(p.os, "fstat", return_value=SimpleNamespace(st_mode=stat.S_IFCHR)), \
                patch.object(p.fcntl, "ioctl", ioctl):
            self.assertEqual(p.fwctl_chip("fwctl8"), ("1/1", 3))
            f.assert_called_once_with("/dev/fwctl/fwctl8", "rb", buffering=0)

    def test_discovery_never_guesses_device_indexes(self):
        ports = p.parse_ubctl(UB)
        mapping = {"fwctl8": ("0/1", 4), "fwctl1": ("1/1", 4), "fwctl2": ("1/1", 4)}
        with patch.object(p, "fwctl_chip", side_effect=mapping.get), patch.object(p.ut, "dl_counters") as dl:
            result, errors = p.discover(ports, ["fwctl8", "fwctl1"])
            self.assertEqual(errors, {})
            self.assertEqual(result["0/1"]["device"], "fwctl8")
            self.assertEqual(dl.call_count, 2)
            dl.assert_any_call("fwctl8", {4, 5})
            result, errors = p.discover(ports, mapping)
            self.assertNotIn("1/1", result)
            self.assertIn("1/1", errors)
            dl.side_effect = OSError(25, "unsupported")
            self.assertFalse(p.discover(ports, mapping)[0])

    def test_sampler_validates_map_before_and_after(self):
        inv = dict(ports=p.parse_ubctl(UB), session="s", side="A", offline=False, ready=True, up=KEYS,
                   fwctl={"0/1": dict(device="fwctl8", env=2), "1/1": dict(device="fwctl9", env=2)})
        args = SimpleNamespace(inventory=None, byte_file=None, trial=99, bins=3, bin_seconds=1, at=150)
        with patch.object(p, "load", return_value=inv), patch.object(p.ut, "command", return_value=UB) as cmd, \
                patch.object(p, "fwctl_chip", side_effect=lambda n: ("0/1" if n == "fwctl8" else "1/1", 2)), \
                patch.object(p.ut, "sample", return_value={"counter_id": "s"}) as take:
            result = p.sample(args)
            self.assertEqual(result["endpoints"]["p2"], "1/1/4")
            self.assertEqual(take.call_args.args[0].fwctl, ["p0=fwctl8/4", "p1=fwctl8/5", "p2=fwctl9/4", "p3=fwctl9/5"])
            cmd.side_effect = [UB, UB.replace("up", "down")]
            with self.assertRaises(ValueError):
                p.sample(args)


class Evidence(unittest.TestCase):
    def test_solo_and_joint_calibrate_without_matching_port_numbers(self):
        links = solos()
        self.assertEqual(links[0]["pair"], ["0/1/4", "1/1/5"])
        self.assertEqual(links[0]["evidence"], "observed_endpoint_pair")
        self.assertEqual(p.solo(observed())["evidence"], "unknown")
        rates = {s: dict.fromkeys(KEYS, 400) for s in ("A", "B")}
        row = p.joint(observed(), links, 4, rates)
        self.assertEqual(row["evidence"], "joint_paired_DL_windows")
        self.assertEqual(row["nominal_GBps"], 200)
        self.assertEqual(row["bins"], list(range(4)))
        self.assertEqual(row["sides"]["A"]["ports"]["0/1/4"]["share"], .25)
        self.assertEqual(p.joint(observed(), [], 4, None)["evidence"], "joint_endpoint_windows_only")

    def test_overlapping_unknown_or_stale_mapping(self):
        for change in ("session", "source", "span", "counters", "pair"):
            links = solos()
            if change == "source":
                links[0][change]["scope"] = "paired_sparse"
            elif change == "counters":
                links[0][change]["B"] = "e"*64
            elif change == "span":
                links[0][change] = links[1][change]
            elif change == "pair":
                links[0][change][0] = KEYS[1]
            else:
                links[0][change] = "new"
            with self.assertRaises(ValueError):
                p.joint(observed(), links, 4, None)

    def test_alternation_and_asymmetry(self):
        first, second = (2000, 2000, 0, 0), (0, 0, 2000, 2000)
        cycles = [first, second, first, second]
        self.assertEqual(p.joint(observed(cycles), solos(), 4, None)["evidence"], "unknown")
        self.assertEqual(p.joint(observed(cycles), solos(), 2, None)["bins"], [0, 2])
        self.assertEqual(p.joint(observed(cycles, other=cycles[::-1]), solos(), 2, None)["evidence"], "unknown")
        self.assertEqual(p.joint(observed(other=[(1,)*4]*4), solos(), 4, None)["evidence"], "unknown")

    def test_packets_unverified_clocks_wrap_or_missing(self):
        a = capture("A", 10, [ALL]*4, 30)
        args = SimpleNamespace(skew_ms=0, payload=16000, native=None)
        for error in ("session", "trial", "source", "wrap", "endpoint", "skew", "spacing"):
            b = capture("B", 10, [ALL]*4, 30)
            args.skew_ms = 0
            if error == "wrap":
                b["snapshots"][4]["values"]["p0"] = 0
            elif error == "endpoint":
                b["endpoints"]["p1"] = b["endpoints"]["p0"]
            elif error == "skew":
                args.skew_ms = 50
            elif error == "spacing":
                b["snapshots"][1]["wall_ns"] += 90_000_000
            else:
                b[error] = "admin"
            with self.assertRaises(ValueError):
                p.observed(a, b, args)

    def test_holes_in_independent_timing_and_address_filter(self):
        self.assertEqual(p.intersect({0:1, 10:1, 11:-1, 20:1, 22:-2}, 2), 3)
        cfg = {"a": ["udmac0d1e2", 7], "unused": ["sensitive", 1]}
        self.assertEqual(p.bindings([cfg, cfg], "a")["A"], {"a": ["udmac0d1e2", 7]})
        with self.assertRaises(ValueError):
            p.bindings([cfg, cfg], "unused")
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "local-0.log"
            log.write_text('prefix\nSPARSE_STREAM {"start_ns": 4, "elapsed_ns": 9}\n')
            events = p.Counter()
            p.timeline(events, log.parent, {"results": [{"active_ns": 9}]})
            self.assertEqual(events, {4:1, 13:-1})
            with self.assertRaises(ValueError):
                p.timeline(events, log.parent, {"results": [{"active_ns": 8}]})

    def test_independent_native_pairs(self):
        def native(path, other):
            trial = int(path)
            return dict(config=dict(tool="sparse", op="read", trial=trial, replay=True, steps=1024,
                                    route="raw", paths="p0"), flows=1, shape_sha256="a"*64,
                        results=[dict(begin_wall_ns=201*10**9, end_wall_ns=203*10**9, series_ns=2*10**9)],
                        aggregate=dict(totals=dict(useful_bytes=4096, bytes=4096), all_active_series_fraction=.97))
        args = SimpleNamespace(skew_ms=2, native=[(i, i) for i in range(10, 14)])
        a, b = (capture(side, 10, [(1024,)*4]*4, 200) for side in ("A", "B"))
        def timeline(events, folder, raw):
            events[1] += 1
            events[2_000_000_001] -= 1

        with patch("bw5_ladder.load_pair", side_effect=native), patch.object(p, "timeline", side_effect=timeline):
            src = p.observed(a, b, args)["source"]
            self.assertEqual(src["bytes"], 16384)
            self.assertEqual(src["postflight_bytes"], 16)
            self.assertEqual(src["common_series_fraction"], 1)
            self.assertEqual(src["common_active_fraction"], 1)
            self.assertEqual(src["trials"], [10, 11, 12, 13])
            with self.assertRaises(ValueError):
                p.source_evidence(args, 10, 0, 150*10**9)
            args.native.append(args.native[0])
            with self.assertRaises(ValueError):
                p.observed(a, b, args)


if __name__ == "__main__":
    unittest.main()
