"""Run the BW26 SHM scheduler with real DS bindings and audit reuse on its 64 KiB receive mappings."""

from contextlib import redirect_stdout
import io
import json
import os
from unittest.mock import patch

import bw26_replay as replay
from probe_pd import require


def main():
    observed = []
    enabled = os.environ.setdefault("HISPARSE_DS_MAP_RUNS", "1") == "1"

    class Transfer(replay.PageTransfer):
        def stats(self):
            counts = super().stats()
            observed.append({k: v for k, v in counts.items() if k.startswith("read_ds_map_")})
            return counts

    output = io.StringIO()
    with patch.object(replay, "PageTransfer", Transfer), redirect_stdout(output):
        replay.main()
    result = json.loads(output.getvalue())
    for case, counters in zip(result["cases"], observed, strict=True):
        hits = counters.get("read_ds_map_run_hits", 0)
        require(hits == counters.get("read_ds_map_run_batches", 0), "partially executed mapping fast path")
        if not enabled:
            require(not hits, "mapping cache active while disabled")
        if enabled and case["rows"] == 32768 and not case["lookahead"] and case["steps"] >= 2:
            require(hits > 0, "mapping cache not used on repeated multi-block windows")
        case["mappings"] = counters
    result["map_runs"] = enabled
    print(json.dumps(result))


if __name__ == "__main__":
    main()
