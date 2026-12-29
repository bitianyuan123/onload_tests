"""Failure and wrap tests for resident READ schedules. Does not require an URMA device."""
import json
import os
import subprocess
import unittest


class ResidentTest(unittest.TestCase):
    def probe(self, mode, fault="ok", stage=None, peer=False, **updates):
        binary = os.environ.get("HS_BW13_PEER_BIN" if peer else "HS_BW10_TEST_BIN")
        if not binary:
            self.skipTest("compile the host C probes first")
        cfg = dict(SQ_REUSE=mode, BW8_EXCLUSIVE=1, WQE_REPLAY=1, CQE_GROUP=2, CHAIN=8,
                   JETTYS=2, ISSUERS=1, REUSE=1, REPLAY=1, STREAM=1, BURST=4,
                   DEPTH=128, ROWS=512, FAKE_JFS=256 if peer else 1024, STEPS=7)
        cfg.update(updates)
        env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
        env.update({"HS_"+k:str(v) for k,v in cfg.items()})
        proc = subprocess.run([binary,"read",fault], env=env, capture_output=True, text=True, timeout=12)
        if stage:
            self.assertNotEqual(proc.returncode,0)
            self.assertIn("stage="+stage+" ",proc.stderr)
            self.assertNotIn("SPARSE_RESULT ",proc.stdout)
            return
        self.assertEqual(proc.returncode,0,proc.stderr)
        result, = [json.loads(l.partition(" ")[2]) for l in proc.stdout.splitlines() if l.startswith("SPARSE_RESULT ")]
        stats = result["wqe_stats"]
        self.assertEqual(stats["reuse"],mode)
        self.assertEqual(stats["prefilled"],stats["ring_slots"])
        self.assertEqual(stats["owner_stores"],stats["wrs"])
        self.assertEqual(stats["wrid_stores"],0 if mode==2 else stats["wrs"]//16)
        self.assertEqual(stats["wraps"],14)
        self.assertEqual(result["postflight_steps"],4)
        self.assertEqual(result["cqes"]*16,result["completed"])
        self.assertTrue(result["final_verified"])

    def test_peer(self):
        for mode in (1,2):
            self.probe(mode,peer=True)
            self.probe(mode,"reuse_mismatch","sync",peer=True)

    def test_reuse_and_errors(self):
        for mode in (1,2):
            self.probe(mode,"rolling",DB_GROUP=4)
            for fault,stage in (("prefill_fail","sq_prefill"),("wrong_slot","group_completion"),
                                ("non_tail","group_completion"),("prefix_error","status"),
                                ("cross","group_completion"),("late_error","late_completion"),("residual_error","residual"),
                                ("tail_duplicate","group_completion"),("out_of_order","group_completion"),
                                ("foreign","completion"),("release_fail","wqe_release"),
                                ("bad_owner","sq_reuse_stats"),("bad_wrid","sq_reuse_stats"),
                                ("no_replay","content"),("no_postflight","content"),("second_lap","content")):
                with self.subTest(mode=mode,fault=fault):
                    self.probe(mode,fault,stage)
            self.probe(mode,"wrong_slot","schedule_completion",SCHEDULE=2,CHAIN=32)
            self.probe(mode,"wrong_slot","schedule_completion",SCHEDULE=1,CHAIN=128,DEPTH=1024)
            self.probe(mode,stage="resident_mode",CQE_GROUP=0)
            self.probe(mode,stage="resident_mode",WQE_REPLAY=0)
            self.probe(mode,stage="resident_shape",BURST=3)
            self.probe(mode,stage="sq_prefill",FAKE_JFS=256)


if __name__ == "__main__":
    unittest.main()
