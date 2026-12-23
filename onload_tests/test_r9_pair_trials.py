import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from . import r9_pair_trials as pairs


class PairTests(TestCase):
    def test_matching_and_drift(self):
        with TemporaryDirectory() as tmp:
            folders = [Path(tmp) / str(i) for i in range(10)]
            plan = dict(workload={"seed": 7}, arms=["pull-host"], jobs=[["r1", "pull-host"]])
            for i, folder in enumerate(folders):
                folder.mkdir()
                (folder / "plan.json").write_text(json.dumps(plan))
                (folder / "r1-pull-host.json").write_text(json.dumps(dict(replay=dict(wall_s=i, trace_id="fixture", batch_schedule_id="schedule"))))

            def sample(path, *_):
                i = int(path.name)
                m = dict.fromkeys(pairs.METRICS, 1)
                m.update(samples=4800, steady_batch_samples=1190, steady_itl_samples=4760,
                         selected_bytes=1024, tokens_per_s_with_teardown=10, tokens_per_s=1+i//5)
                yield dict(metrics=m, arm="pull-host", phase="r1", plan_id=i//5, case="origin",
                           diagnostic=False, exclusions=["insufficient_repeats"])

            with patch.object(pairs, "trial_rows", sample):
                before, after = folders[:5], folders[5:]
                r = pairs.compare(before, after)
                self.assertEqual(r["original_exclusions"]["insufficient_repeats"], 10)
                self.assertEqual(r["arms"]["pull-host"]["tokens_per_s"]["bootstrap_pct"], [100, 100])
                with self.assertRaises(ValueError):
                    pairs.compare(before, before)
                (folders[-1] / "plan.json").write_text(json.dumps(dict(plan, workload={"seed": 1})))
                with self.assertRaisesRegex(ValueError, "workload"):
                    pairs.compare(before, after)
