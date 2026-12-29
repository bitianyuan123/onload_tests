"""Pair uninstrumented B089 runs with the actual issuer process and verified planner."""
from copy import deepcopy
from pathlib import Path
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from bw12_ds import config
from bw13_completion import BW16_FACTORS, issuer_policy
from bw6_abba import active, analyze, timing_issuer
from indexed_bandwidth import totals
from test_bw5_native import ds_fixture
from test_bw12_ds import DEV, parameters


def trial(base, i, factor, value):
    r = deepcopy(base)
    pid = 8100 + i
    r["clock"]["client_pid"] = pid
    for key in ("begin_monotonic_ns", "end_monotonic_ns"):
        r["clock"][key] += 10000 * i
    r["config"].update(exact_rails=1, inline=True, require_issuer_config=True, chain=128, events=3, depth=16)
    s = r["client_settings"]
    s.update(JETTIES=2, JFC_SHARDS=2, QUEUE_STATS=0, GROUP_WAIT=1, COMPACT_PLAN=1, RADIX_SORT=1,
             URMA_POLL_BATCH="64", URMA_POLL_STATS="0", URMA_POLL_SPIN="2", CQE_RUNS=1,
             CHAIN_ROUTES=0, WAIT_SPIN_US=0, ROW_SORT=0)
    s[factor] = value
    r["lifetime_peaks"].update(issuer_wr_budget=0, issuer_submitters=1, issuer_rail_parallel=0,
                               chain_limit=128, pipeline_cap=16)
    for w in r["samples"]:
        w["start_ns"] += 10000*i
        w["native"].update(posts=64, event_mode_3_batches=1)
    r.update(totals(r["samples"]))
    logs = [f"[URMA_POLL_CONFIG] rail=0 shard={q} shards=2 cpu={q} pin_ok=1 spin=2 spin_us=32 "
            f"batch_override=64 ordered=0 stats=0 cqe_runs=1 chain_routes={s['CHAIN_ROUTES']} "
            f"wait_spin_us={s['WAIT_SPIN_US']} pid={pid}" for q in range(2)]
    if s["ROW_SORT"]:
        logs.append(f"[URMA_NATIVE_ROW_SORT] stride=584 pieces=8192 keys=32 pid={pid}")
    return r, logs


class Pairs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = ds_fixture()

    def test_abba_all_switches(self):
        for f in BW16_FACTORS:
            value = 12 if f == "WAIT_SPIN_US" else 1
            samples, logs = zip(*(trial(self.base, i, f, value if arm == "B" else 0)
                                  for i, arm in enumerate("ABBAABBA")))
            report = analyze(samples, f, 1000, logs)
            self.assertEqual(report["settings"], {"A": 0, "B": value})
            self.assertEqual(report["issuers"][1]["issuer_pid"], 8101)
            self.assertEqual(report["median_block_ratios"]["timed_ratio"], 1)
            with self.assertRaises(RuntimeError):
                analyze(samples, f, 1000)
            with self.assertRaises(ValueError):
                analyze(samples, f, 1000, logs[::-1])

    def test_cli(self):
        with tempfile.TemporaryDirectory() as out:
            argv = [sys.executable, "-B", str(Path(__file__).with_name("bw6_abba.py")), "--factor", "ROW_SORT"]
            logs = []
            for i, arm in enumerate("ABBAABBA"):
                data, lines = trial(self.base, i, "ROW_SORT", int(arm == "B"))
                r, f = (Path(out)/f"{i}.{suffix}" for suffix in ("json", "log"))
                r.write_text(json.dumps(data))
                f.write_text("\n".join(lines))
                argv.append(str(r))
                logs.append(str(f))
            report = json.loads(subprocess.check_output(argv + ["--issuer-logs"] + logs))
            self.assertEqual(len(set(report["issuer_log_sha256"])), 8)

    def test_wrong_issuer_or_unsupported_switch(self):
        r, lines = trial(self.base, 0, "ROW_SORT", 1)
        for old, new in (("pid=8100", "pid=123"), ("wait_spin_us=0", "wait_spin_us=1"),
                         ("chain_routes=0", ""), ("cpu=1", "cpu=0"), ("stride=584", "stride=1024"),
                         ("pieces=8192", "pieces=8191"), ("keys=32", "keys=4097"), ("spin_us=32", "spin_us=1")):
            with self.subTest(field=old), self.assertRaises((ValueError, RuntimeError)):
                timing_issuer(r, [line.replace(old, new) for line in lines])
        for bad in (lines[:-1], lines[1:], lines * 2, lines + ["[URMA_POLL_TOTAL]"]):
            with self.assertRaises((ValueError, RuntimeError)):
                timing_issuer(r, bad)
        for group, key, val in (("config", "prepared", True), ("config", "layout", "c4"),
                                ("config", "rows", 64), ("config", "events", 2), ("config", "mode", "worker"),
                                ("client_settings", "GROUP_WAIT", 0), ("client_settings", "SCOPE", 1),
                                ("client_settings", "RADIX_SORT", 0), ("client_settings", "COMPACT_PLAN", 0)):
            bad = deepcopy(r)
            bad[group][key] = val
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                active(bad, "ROW_SORT", 1)
        r["config"]["chain"] = 32
        with self.assertRaises(RuntimeError):
            active(r, "CHAIN_ROUTES", 0)

    @patch("os.sched_getaffinity", return_value=set(range(16)))
    def test_role_specific_environment(self, _):
        for mode, actual in (("client", "D"), ("worker", "A")):
            for role in ("A", "B", "D"):
                params = parameters(mode=mode, role=role, policy="serial", threads=1, issue_cpus=None,
                                    chain_routes=True, wait_spin_us=8, row_sort=True)
                env = config(params, DEV)
                self.assertEqual(env["DS_NATIVE_READ_CHAIN_ROUTES"], int(role == actual))
                self.assertEqual(env["DS_NATIVE_READ_WAIT_SPIN_US"], 8 if role == actual else 0)
                self.assertEqual(env["DS_NATIVE_READ_ROW_SORT"], int(role == "D"))
        for value in (-1, 1001):
            with self.assertRaises(ValueError):
                config(parameters(wait_spin_us=value), DEV)

    def test_worker_policy_belongs_to_a(self):
        r, _ = trial(self.base, 0, "ROW_SORT", 0)
        r["config"]["mode"] = "worker"
        policy = dict(pid=999, chain_routes=1, wait_spin_us=3)
        self.assertEqual(issuer_policy(r, [policy], chain_routes=1, wait_spin_us=3)["issuer_pid"], 999)
        with self.assertRaises(ValueError):
            issuer_policy(r, [policy], wait_spin_us=0)
        with self.assertRaises(ValueError):
            issuer_policy(r, [policy, policy | dict(pid=998)])
        r["client_settings"]["CHAIN_ROUTES"] = 1
        with self.assertRaises(ValueError):
            issuer_policy(r, [policy])
