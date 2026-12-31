import os
import subprocess
import unittest
from pathlib import Path

from bw28_pair import compare, verify_activity
from test_bw23_pair import runtime


class Pairs(unittest.TestCase):
    def docs(self):
        rows = [runtime(0) for _ in range(4)]
        for i, doc in enumerate(rows):
            active = int(i in (1, 2))
            doc.update(start=2 * i + 1, stop=2 * i + 2, source_sha="b" * 64, cpu_placement={})
            doc["settings"].update(HISPARSE_INDEX_BATCH_APPEND=str(active))
            doc["info"].update(
                replay_cpu_ns=1024, drain_cpu_ns=36, plan=dict(mirror_index_append_pages=128 * active)
            )
        return rows

    def test_reject_second_factor_and_missing_activity(self):
        rows = self.docs()
        self.assertEqual(len(compare(rows, "index", "ABBA")["paired_B_A"]), 2)
        for setting in ("DS_NATIVE_READ_LANE_TICKET", "HISPARSE_READ_PROFILE"):
            rows = self.docs()
            rows[1]["settings"][setting] = "1"
            with self.assertRaises((RuntimeError, ValueError)):
                compare(rows, "index", "ABBA")
        rows = self.docs()
        rows[2]["info"]["plan"].clear()
        with self.assertRaises((RuntimeError, ValueError)):
            compare(rows, "index", "ABBA")
        with self.assertRaises((RuntimeError, ValueError)):
            compare(self.docs(), "index", "BAAB")

    def test_counts(self):
        cfg = dict(
            read_row_gpu_events=8, read_row_gpu_groups=3, read_row_gpu_waits_saved=5, seal_pinned_workers=2
        )
        info = dict(remote_tx=cfg, seal_notifications=dict(seal_notify_groups=2))
        for arm in ("pin", "gpu2", "writer"):
            verify_activity(info, arm, True)
        cfg["read_row_gpu_events"] += 1
        with self.assertRaises((RuntimeError, ValueError)):
            verify_activity(info, "gpu4", True)

    def test_sdk_resets_across_profiles(self):
        pd = str(Path(__file__).parent.resolve())
        cmd = """set -eu
source "$1/bw23-env.sh"
source "$1/bw24-env.sh"
export DS_URMA_POLL_SPIN=2 BW23_WIDTH=4
bw24_profile "$1" compact+wide+scope+native+notify+ticket+join+idle
echo "$DS_NATIVE_READ_LANE_NOTIFY:$DS_NATIVE_READ_LANE_TICKET:$DS_NATIVE_READ_TEAM_JOIN:$DS_URMA_POLL_IDLE_US"
bw24_profile "$1" compact+wide+scope
echo "$DS_NATIVE_READ_LANE_NOTIFY:$DS_NATIVE_READ_LANE_TICKET:$DS_NATIVE_READ_TEAM_JOIN:$DS_URMA_POLL_IDLE_US"
if bw24_profile "$1" compact+notify 2>/dev/null; then exit 1; fi
"""
        out = subprocess.check_output(
            ["bash", "-c", cmd, "bash", pd], text=True, env=dict(os.environ, BW28_IDLE_US="64")
        )
        self.assertEqual(out.splitlines(), ["1:1:1:64", "0:0:0:0"])


class FlightTests(unittest.TestCase):
    def test_both_executors_same_shape_and_sq(self):
        import json
        import tempfile
        from unittest.mock import patch
        from test_bw24_flight import batch
        from bw28_flight import analyze

        cfg = dict.fromkeys(
            "route_sha256 CHAIN JFS_DEPTH JETTIES WR_BUDGET PIPELINE JFC_SHARDS SUBMITTERS PIPELINE_CPUS "
            "POLL_CPUS affinity rails SQ_RING".split(),
            1,
        )
        cfg["OWNER_RETIRE"] = 0
        with (
            tempfile.TemporaryDirectory() as path,
            patch("bw24_flight.from_sdk", return_value=dict(warmup=0, batches=1)),
        ):
            root = Path(path)
            for i, mode in enumerate(("direct", "native")):
                d = root / str(i)
                d.mkdir()
                (d / "profile.txt").write_text(mode)
                (d / "issuer.log").write_text("\n".join(batch(0)))
                info = dict(trace="X", shape={}, builds={}, settings=cfg, executor=mode, profile_label=mode)
                (d / "trial.json").write_text(json.dumps(info))
                if i == 0:
                    with self.assertRaises(RuntimeError):
                        analyze(root)
            self.assertEqual(analyze(root)["records"][1]["mean_wr"], [4, 8])
            info["trace"] = "Y"
            (d / "trial.json").write_text(json.dumps(info))
            with self.assertRaises(RuntimeError):
                analyze(root)
