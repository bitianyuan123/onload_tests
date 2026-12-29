import ctypes
import json
from pathlib import Path
import stat
import struct
import tempfile
import unittest
from unittest.mock import patch

import urma_topology as ut


TOPO = """==== show node 7 topo info ===
IODie 0:
Port 0: Not connected
Port 1: Connected to Node 9, IODie 1, Port 1
IODie 1:
Port 0: Connected to Node 9, IODie 0, Port 1
Dev 0 (bonding_dev_0): 2001:db8::1
 UE 0 (udma2):
     Chip id: 10
     Die id: 1
     Entity id: 9827
     Primary eid:
         2001:db8::2
     Port eid:
         Port 0: Invalid EID
         Port 1: 2001:db8::3
     Cna:
         Port 1: 2001:db8::4
"""

OTHER = """==== show node 9 topo info ===
IODie 1:
Port 1: Connected to Node 7, IODie 0, Port 1
IODie 0:
Port 1: Connected to Node 7, IODie 1, Port 0
"""

BW = """ Number of jettys    : 4   Transport mode   : UB
 JFS depth           : 128
 JFS post list       : 16
 CQ Moderation       : 1
 bytes   iterations  BW peak[MB/sec]  BW average[MB/sec]  MsgRate[Mpps]
   584     400000       0.0         9343.89      16.777021
"""


def data(side, increments=((10, 10), (1010, 510), (1010, 510), (1010, 510), (10, 10))):
    ns = 1000000000
    stream = [dict(wall_ns=ns, steady_ns=ns, read_ns=1000, values=dict(p0=0, p1=0))]
    for i, (p0, p1) in enumerate(increments, 2):
        last = stream[-1]["values"]
        stream.append(dict(wall_ns=i*ns, steady_ns=i*ns, read_ns=1000, values=dict(p0=last["p0"] + p0,
                                                                                p1=last["p1"] + p1)))
    return dict(side=side, flow="B-A", source="fwctl", snapshots=stream, trial="case", at=2, bin_seconds=1)


class Inventory(unittest.TestCase):
    def test_entity_name_is_not_a_port_number(self):
        device = "udmac0d1e2"
        with tempfile.TemporaryDirectory() as folder, patch.object(ut,"command",return_value="rx_pkt : 67"):
            root = Path(folder)
            ub = root / "sys/class/ubcore" / device
            (ub / "eids").mkdir(parents=True)
            (ub / "eids/eid7").write_text("2001:db8::3")
            (ub / "eids/eid5").write_text("2001:db8::2")
            (ub / "max_jfs_depth").write_text("1024")
            other = root / "sys/class/uburma" / device / "eid7"
            other.mkdir(parents=True)
            (other / "eid").write_text("2001:db8::3")
            info = ut.inventory(root, topology_text=TOPO.replace("udma2",device))
            self.assertEqual(info["devices"][device]["capabilities"]["max_jfs_depth"],1024)
            self.assertEqual(info["topology"]["bonds"][0]["members"][0]["ports"],{"1":[[device,7]]})
            self.assertEqual(info["topology"]["bonds"][0]["members"][0]["primary_candidates"],[[device,5]])
            self.assertEqual(ut.admin_packets(device,"rx"),67)
            with self.assertRaises(ValueError):
                ut.admin_packets("udmac0d1e2/other","rx")

    def test_inventory_redacts_addresses_and_reports_valid_ports(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "sys/class/ubcore/udma2"
            (path / "eids").mkdir(parents=True)
            (path / "port0").mkdir()
            (path / "eids/eid0").write_text("::")
            (path / "eids/eid1").write_text("2001:db8::3")
            (path / "max_jfs_depth").write_text("65536")
            (path / "port0/active_width").write_text("4")
            with patch.object(ut, "command", return_value=TOPO):
                details = ut.inventory(Path(d), "urma_admin")
        self.assertNotIn("2001:", json.dumps(details))
        self.assertNotIn("9827", json.dumps(details))
        self.assertEqual(details["devices"]["udma2"]["eid_indexes"], [1])
        self.assertEqual(details["devices"]["udma2"]["ports"]["port0"]["active_width"], 4)
        self.assertEqual(details["devices"]["udma2"]["capabilities"]["max_jfs_depth"], 65536)
        ue = details["topology"]["bonds"][0]["members"][0]
        self.assertEqual(ue["ports"], {"1": [["udma2", 1]]})

    def test_reciprocal_pair_and_partial(self):
        a, b = (dict(topology=ut.parse_topo(t, {})) for t in (TOPO, OTHER))
        self.assertEqual(len(ut.pair(a, b)["reciprocal_candidates"]), 2)
        b["topology"]["links"].pop()
        self.assertEqual(len(ut.pair(a, b)["asymmetric"]), 1)
        a["topology"]["links"] *= 2
        with self.assertRaises(ValueError):
            ut.pair(a, b)

    def test_peerless_maps_are_not_paired(self):
        a, b = (dict(topology=ut.parse_topo(t, {})) for t in (TOPO.replace("Node 9, ", ""), OTHER))
        self.assertEqual(ut.pair(a, b)["evidence"], "unknown")

    def test_unsupported_admin(self):
        with tempfile.TemporaryDirectory() as d, patch.object(ut, "command", side_effect=FileNotFoundError()):
            inv = ut.inventory(Path(d), "urma_admin")
            self.assertEqual(inv["topology_error"], "unavailable_or_unsupported")

    def test_perftest(self):
        r = ut.perftest(BW)
        self.assertEqual((r["jettys"], r["depth"], r["chain"], r["cq_mod"]), (4, 128, 16, 1))
        self.assertAlmostEqual(r["GBps"], 9.797776384, places=4)
        for text in (BW + BW, BW.replace("9343.89", "9797.78"), "584 400000 0 9343.89 16.777021"):
            with self.assertRaises(ValueError):
                ut.perftest(text)

    def test_fwctl_query(self):
        def fake(fd, op, req, mutate):
            self.assertTrue(mutate)
            if op == 0x9A00:
                struct.pack_into("=I", req, 8, 5)
                return
            self.assertEqual(op, 0x9A01)
            size, scope, lin, lout, addr, out = struct.unpack("=IIIIQQ", req)
            self.assertEqual((size, scope, lin, lout), (32, 1, 20, 1548))
            self.assertEqual(struct.unpack("=IIIII", ctypes.string_at(addr, lin)), (28, 4, 0, 0, 10))
            blob = struct.pack("=iII", 0, 0, 1536) + struct.pack("=IIQQIIQQ", 1, 1, 12, 13, 3, 1, 14, 15)
            ctypes.memmove(out, blob, len(blob))

        with patch("builtins.open"), patch("os.fstat") as st, patch("fcntl.ioctl", side_effect=fake):
            st.return_value.st_mode = stat.S_IFCHR
            self.assertEqual(ut.dl_counters("fwctl0", [1, 3]), {1: dict(tx=12, rx=13), 3: dict(tx=14, rx=15)})

    def test_fwctl_refuse_wrong_type_or_unsupported_port(self):
        with patch("builtins.open"), patch("os.fstat") as st, patch("fcntl.ioctl") as call:
            st.return_value.st_mode = stat.S_IFCHR
            for port in (1, 32):
                with self.assertRaises(ValueError):
                    ut.dl_counters("fwctl0", [port])
            self.assertEqual(call.call_count, 1)

    def test_admin_packets_do_not_use_zero_bytes(self):
        report = "rx_bytes  : 0\ntx_bytes : 0\nrx_pkt  : 44\ntx_pkt : 22\n"
        with patch.object(ut, "command", return_value=report):
            self.assertEqual(ut.admin_packets("udma2", "rx"), 44)
            with self.assertRaises(ValueError):
                ut.admin_packets("bonding_dev_0", "tx")

    def test_duplicates_and_logical(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "rx"
            g = Path(d) / "bonding_dev_0"
            f.write_text("8")
            g.write_text("0")
            for args in (["--bytes", f"p0={f}", "--bytes", f"p1={f}"], ["--bytes", f"p0={g}"],
                         ["--fwctl", "p0=fwctl0/2", "--fwctl", "p1=fwctl0/02"]):
                with self.assertRaises(ValueError):
                    ut.build_reader(ut.arguments(["sample", "--at", "10", "--side", "A", "--trial", "x", *args]))


class Attribution(unittest.TestCase):
    def test_evidence_and_background(self):
        result = ut.compare(data("A"), data("B"), True, 4500)
        self.assertEqual(result["evidence"], "multi_link_bytes")
        self.assertAlmostEqual(result["jain_fairness"], .9)
        self.assertAlmostEqual(result["matched_shares"]["p0"], 2/3)
        self.assertEqual(result["sides"]["A"]["net_total"], 4500)
        self.assertEqual(result["simultaneous_bins"], 3)

    def test_unverified_and_missing_coverage(self):
        for mapped, n in ((False, 4500), (True, 300), (True, 9000), (True, None)):
            result = ut.compare(data("A"), data("B"), mapped, n)
            self.assertEqual(result["evidence"], "unknown")

    def test_packets_only(self):
        a, b = data("A"), data("B")
        a["source"] = b["source"] = "admin"
        self.assertEqual(ut.compare(a, b, True)["evidence"], "multi_link_packets")
        b["source"] = "bytes"
        with self.assertRaises(ValueError):
            ut.compare(a, b, True)

    def test_fail_closed(self):
        a = data("A")
        for key, value in (("trial", "other"), ("at", 10), ("flow", "A-B")):
            with self.assertRaises(ValueError):
                ut.compare(a, dict(data("B"), **{key: value}), True, 4500)
        for key, value in (("wall_ns", 10), ("read_ns", 40000000), ("steady_ns", 5),
                           ("values", dict(p0=0)), ("values", dict(p0=0, p1=4))):
            b = data("B")
            b["snapshots"][2][key] = value
            with self.assertRaises(ValueError):
                ut.compare(a, b, True, 4500)

    def test_disjoint_port_windows(self):
        activity = ((0, 0), (1000, 0), (0, 1000), (1000, 0), (0, 0))
        report = ut.compare(data("A", activity), data("B", activity), True, 3000)
        self.assertEqual(report["evidence"], "split_unconfirmed_bytes")

    def test_mismatched_ports_and_noisy_background(self):
        for increments in (((10, 10), (10, 1010), (1010, 510), (1010, 510), (10, 10)),
                           ((500, 50), (1010, 510), (1010, 510), (1010, 510), (10, 10)), ((0, 0),)*5):
            peers = data("B", increments)
            self.assertEqual(ut.compare(data("A"), peers, True, 4500)["evidence"], "unknown")

    def test_clock_and_direction(self):
        args = ut.arguments(["sample", "--at", "9", "--side", "B", "--trial", "x", "--bins", "3",
                             "--admin", "p0=udma3"])
        start = 8_000_000_000
        ticks = iter(start + i * 10**9 for i in range(6) for _ in range(2))
        with patch.object(ut.time, "time", return_value=1), patch.object(ut.time, "sleep"), \
                patch.object(ut.time, "time_ns", side_effect=range(start, start+6_000_000_000, 10**9)), \
                patch.object(ut.time, "monotonic_ns", side_effect=ticks), \
                patch.object(ut, "admin_packets", side_effect=range(6)) as packets:
            sample = ut.sample(args)
            packets.assert_called_with("udma3", "tx")
            self.assertEqual(len(ut.intervals(sample)), 5)
            self.assertNotIn("udma3", json.dumps(sample))

    def test_counter_diff_without_activity(self):
        empty = ((9, 9),) * 5
        report = ut.compare(data("A", empty), data("B", empty), True, 90)
        self.assertEqual(report["evidence"], "unknown")
        self.assertEqual(report["simultaneous_bins"], 0)


class PollEvidence(unittest.TestCase):
    @staticmethod
    def snapshot(rail=0, n=1, faults=0):
        return (f"private_prefix [URMA_POLL_TOTAL] rail={rail} thread_cpu_ns={1200*n} calls={100*n} "
                f"cqes={60*n} full={5*n} empty={80*n} spins={60*n} rests={20*n} posted={n} "
                f"rest_ns={200*n} poll_errors={faults}")

    def test_separate_rail_deltas(self):
        s = self.snapshot
        data = ut.poll_deltas([s(0), s(1), s(1, 2), "other", s(0, 3)])
        self.assertNotIn("private_prefix", json.dumps(data))
        self.assertEqual(data["rails"][0]["delta"]["calls"], 200)
        self.assertEqual(data["rails"][1]["cpu_ns_per_cr"], 20)
        self.assertEqual(data["rails"][0]["cr_per_nonempty"], 3)
        self.assertEqual(data["rails"][0]["full_fraction_of_nonempty"], .25)
        self.assertEqual(data["rails"][1]["ns_per_rest"], 10)

    def test_missing_mixed_and_failed_windows(self):
        s = self.snapshot
        for seq in ([], [s()], [s(), s(1)], [s(n=2), s()], [s(), s(n=2)[:-1]]):
            with self.assertRaises(ValueError):
                ut.poll_deltas(seq)
        self.assertEqual(ut.poll_deltas([s(), s(n=2, faults=1)])["evidence"], "unknown")
        idle = [s(n=i).replace(f"empty={80*i}", f"empty={100*i}").replace(
            f"cqes={60*i}", "cqes=0").replace(f"full={5*i}", "full=0") for i in (1, 2)]
        self.assertIsNone(ut.poll_deltas(idle)["rails"][0]["cpu_ns_per_cr"])

    def test_folded_counters_per_shard(self):
        def snapshot(shard, n, enabled):
            k = n if enabled else 0
            return (self.snapshot(n=n) + f" shard={shard} run_cqes={10*n} active_poll_ns={100*n}"
                    f" fold_cqes={40*k} fold_locks={5*k} fold_publishes={3*k} dispatch_ns={60*n}")

        rows = [snapshot(shard, n, shard == 0) for n in (1, 3) for shard in (0, 1)]
        rails = ut.poll_deltas(rows)["rails"]
        delta = rails["0/0"]["delta"]
        self.assertEqual((delta["fold_cqes"], delta["fold_locks"], delta["fold_publishes"]), (80, 10, 6))
        self.assertEqual(rails["0/1"]["delta"]["fold_cqes"], 0)

    def test_reject_malformed_fold_and_mixed_epochs(self):
        def old(n):
            return self.snapshot(n=n) + f" shard=1 run_cqes={10*n} active_poll_ns={100*n} dispatch_ns={60*n}"

        first = old(1) + " fold_cqes=24 fold_locks=4 fold_publishes=2"
        for tail in ("", " fold_cqes=48", " fold_cqes=48 fold_locks=8 fold_publishes=8",
                     " fold_cqes=32 fold_locks=16 fold_publishes=4",
                     " fold_cqes=80 fold_locks=6 fold_publishes=3",
                     " fold_cqes=48 fold_locks=4 fold_publishes=2"):
            second = old(2) + tail
            with self.subTest(tail=tail), self.assertRaises(ValueError):
                ut.poll_deltas([first, second])
        with self.assertRaises(ValueError):
            ut.poll_deltas([old(1), old(2) + " fold_cqes=0 fold_locks=0 fold_publishes=0"])


class FourPorts(unittest.TestCase):
    @staticmethod
    def hosts(matrix=False):
        left, right = [], []
        for i in range(4):
            x, y = list(divmod(i, 2)), list(divmod(3 - i, 2))
            left.append(dict(local=x, peer_node=None if matrix else 9, peer=y))
            right.append(dict(local=y, peer_node=None if matrix else 7, peer=x))
        a = dict(topology=dict(node=7, links=left))
        b = dict(topology=dict(node=9, links=right))
        return a, b

    @staticmethod
    def record(side, at=110, samples=None):
        ns = 1000000000
        point = [0] * 4
        trace = []
        if samples is None:
            samples = [[8 * ns] * 4] * 3
        for idx, amounts in enumerate([[0] * 4, [0] * 4, *samples, [0] * 4]):
            point = [v + delta for v, delta in zip(point, amounts)]
            trace.append(dict(wall_ns=(at-1+idx)*ns, steady_ns=(at-1+idx)*ns, read_ns=1000,
                              values={f"p{i}": v for i, v in enumerate(point)}))
        return dict(side=side, session="newlab", counter_id=side.lower()*64, flow="B-A", source="fwctl",
                    snapshots=trace, trial=f"trial{at}", at=at, bin_seconds=1)

    def trials(self):
        rows = []
        for i in range(4):
            rates = [0] * 4
            rates[i] = 8 * 10**9
            a, b = [self.record(side, 10*(i+1), [rates] * 3) for side in "AB"]
            rows.append([f"p{i}", divmod(i, 2), divmod(3-i, 2), 400, 400, a, b, 24 * 10**9])
        return rows

    def test_topology_reports_alias_candidates_and_ignores_cna(self):
        left = dict(topology=ut.parse_topo(TOPO, {ut.address("2001:db8::3"): [["udma2", 5]]}))
        right = dict(topology=ut.parse_topo(OTHER, {}))
        r = ut.pair(left, right)
        self.assertEqual(r["endpoints"][0]["A_members"],
                         [dict(device="udma2", bond="bonding_dev_0", eid_candidates=[["udma2", 5]])])

    def test_matrix_is_uncertain_without_independent_peer_confirmation(self):
        a, b = self.hosts(True)
        self.assertEqual(len(ut.pair(a, b)["peerless_candidates"]), 4)
        self.assertEqual(ut.pair(a, b)["evidence"], "unknown")
        with self.assertRaises(ValueError):
            ut.calibrate(a, b, self.trials())
        self.assertEqual(len(ut.calibrate(a, b, self.trials(), peer_scope=True)["ports"]), 4)

    def test_four_links_matched_measurement(self):
        cert = ut.calibrate(*self.hosts(), self.trials())
        r = ut.assess_links(self.record("A"), self.record("B"), False, 96*10**9, 4, cert)
        self.assertEqual(r["evidence"], "joint_bytes")
        self.assertEqual(r["joint_bins"], [0, 1, 2])
        self.assertEqual(r["capacity"]["nominal_GBps"], 200)
        self.assertEqual(r["capacity"]["payload_GBps"], 32)
        self.assertAlmostEqual(r["capacity"]["payload_fraction"], .16)
        self.assertEqual(r["capacity"]["ports"]["p0"]["matched_GBps"], 8)
        self.assertEqual(r["capacity"]["ports"]["p0"]["relative_deviation"], 0)

    def test_speed_mismatch_uses_slower_end_and_reports_weakest(self):
        trials = self.trials()
        trials[0][4] = 200
        cert = ut.calibrate(*self.hosts(), trials)
        rates = [[i * 10**9 for i in (4, 10, 8, 6)]] * 3
        a, b = [self.record(side, samples=rates) for side in "AB"]
        r = ut.assess_links(a, b, False, 84*10**9, calibration=cert)
        self.assertEqual(r["capacity"]["nominal_GBps"], 175)
        self.assertEqual(r["capacity"]["weakest"], "p3")
        self.assertEqual(r["capacity"]["ports"]["p3"]["relative_deviation"], -.25)

    def test_alternating_pairs_are_not_four_ports(self):
        rates = [[25, 25, 0, 0], [0, 0, 25, 25]] * 2
        a, b = [self.record(side, samples=rates) for side in "AB"]
        self.assertEqual(ut.compare(a, b, True, 200)["evidence"], "multi_link_bytes")
        r = ut.assess_links(a, b, True, 200, 4)
        self.assertEqual(r["evidence"], "unknown")
        self.assertEqual(r["joint_bins"], [])
        self.assertNotIn("capacity", r)
        self.assertEqual(ut.assess_links(a, b, True, 200, 2)["evidence"], "joint_bytes")

    def test_insufficient_overlap_and_one_idle_port(self):
        for rates in ([[25]*4, [50, 50, 0, 0], [0, 0, 50, 50]], [[35, 30, 35, 0]] * 3):
            a, b = [self.record(side, samples=rates) for side in "AB"]
            self.assertEqual(ut.assess_links(a, b, True, 300, 4)["evidence"], "unknown")

    def test_calibration_rejects_reuse_wrong_link_and_shared_counters(self):
        for index, value in ((0, "p0"), (1, (0, 0)), (2, (0, 0)), (3, 0), (3, 5), (7, 1)):
            trials = self.trials()
            trials[1][index] = value
            with self.assertRaises(ValueError):
                ut.calibrate(*self.hosts(), trials)
        for replace in ("different", "both", "overlap", "wrong"):
            trials = self.trials()
            if replace == "different":
                trials[1][5]["counter_id"] = "e" * 64
            elif replace == "both":
                trials[1][5:7] = [self.record(s, 20, [[4*10**9, 4*10**9, 0, 0]]*3) for s in "AB"]
            elif replace == "overlap":
                trials[1][5:7] = [self.record(s, 13, [[0, 8*10**9, 0, 0]]*3) for s in "AB"]
            else:
                trials[1][5:7] = [self.record(s, 20, [[0, 0, 8*10**9, 0]]*3) for s in "AB"]
            with self.assertRaises(ValueError):
                ut.calibrate(*self.hosts(), trials)

    def test_no_false_capacity_after_mapping_or_epoch_change(self):
        cert = ut.calibrate(*self.hosts(), self.trials())
        for attr, value in (("session", "new"), ("counter_id", "c"*64), ("flow", "A-B")):
            with self.assertRaises(ValueError):
                ut.assess_links(*[dict(self.record(s), **{attr: value}) for s in "AB"], False, 96*10**9, 4, cert)
        with self.assertRaises(ValueError):
            ut.assess_links(*[self.record(s, 30) for s in "AB"], False, 96*10**9, 4, cert)
        with self.assertRaises(ValueError):
            ut.assess_links(*[dict(self.record(s), source="admin") for s in "AB"], True, 96*10**9, 4, cert)
        a, b = [dict(self.record(side), source="admin") for side in "AB"]
        r = ut.assess_links(a, b, True, None, 4)
        self.assertEqual(r["evidence"], "joint_packets")
        self.assertNotIn("capacity", r)

    def test_above_nominal_rate_rejected(self):
        cert = ut.calibrate(*self.hosts(), self.trials())
        a, b = [self.record(side, samples=[[60*10**9]*4]*3) for side in "AB"]
        r = ut.assess_links(a, b, False, 720*10**9, 4, cert)
        self.assertEqual(r["evidence"], "unknown")
        self.assertNotIn("capacity", r)

    def test_sample_session_uses_opaque_binding(self):
        args = ut.arguments(["sample", "--session", "lab", "--at", "9", "--side", "A", "--trial", "x",
                             "--bins", "3", "--admin", "p0=udma5"])
        def signature():
            ticks = iter(8*10**9 + i*10**9 for i in range(6) for _ in range(2))
            with patch.object(ut.time, "time", return_value=1), patch.object(ut.time, "sleep"), \
                    patch.object(ut.time, "time_ns", side_effect=range(8*10**9, 14*10**9, 10**9)), \
                    patch.object(ut.time, "monotonic_ns", side_effect=ticks), \
                    patch.object(ut, "admin_packets", side_effect=range(6)):
                record = ut.sample(args)
                self.assertNotIn("udma", json.dumps(record))
                return record["counter_id"]
        before = signature()
        self.assertEqual(signature(), before)
        args.admin = ["p0=udma4"]
        self.assertNotEqual(signature(), before)

    def test_cli_replays_solo_then_parallel(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as tmp:
            def save(name, record):
                path = Path(tmp) / name
                path.write_text(json.dumps(record))
                return str(path)

            def run(command):
                result = io.StringIO()
                with contextlib.redirect_stdout(result):
                    self.assertEqual(ut.main(command), 0, result)
                return json.loads(result.getvalue())

            a, b = self.hosts()
            args = ["calibrate", save("topo-a", a), save("topo-b", b)]
            for k, x, y, ag, bg, sa, sb, count in self.trials():
                args.extend(["--link", k, "%d/%d" % x, "%d/%d" % y, str(ag), str(bg),
                             save(k+"a", sa), save(k+"b", sb), str(count)])
            cert = save("calibration", run(args))
            report = run(["compare", save("new-a", self.record("A")), save("new-b", self.record("B")),
                          "--calibration", cert, "--require-links", "4", "--payload", str(96*10**9)])
            self.assertEqual(report["evidence"], "joint_bytes")
            self.assertEqual(report["capacity"]["nominal_GBps"], 200)
