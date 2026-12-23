"""Count SDK operations on a fixed split-KV decode trace. No DMA or hardware time."""
import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import read_replay, step_policy
from .r9_fusion_grid import grid
from .r9_private_loopback import run
from .replay_workload import ReplaySpec
from .test_bound_history import GroupStore


def measure():
    sdk = load_test_sdk()
    if sdk.__name__ != "yr.datasystem.hisparse":
        raise RuntimeError("install the selected DataSystem SDK first")
    identity = hashlib.sha256(Path(sdk.__file__).read_bytes()).hexdigest()
    shape = dict(requests=4, steps=128, context_rows=8, layers=4, topk=4, hot_rows=4,
                 pattern="window", locality_rows=4)
    spec = ReplaySpec(**shape)
    work = dict(shape, page_rows=4, layout="split-kv", heads=1, head_dim=2,
                max_active=2, batch_size=2, cache_warmup_steps=1)
    for strategy in ("group", "both-bound", "both-batch", "both-concurrent"):
        policies = grid("screen", work, write=strategy)["joined"]
        for mode, arm in zip(("staged", "required"), read_replay.PULL, strict=True):
            env = policies[arm]["env"]
            with (patch.dict(os.environ, {k: str(v) for k, v in env.items()}, HISPARSE_READ_PLANNER="native"),
                  patch("onload_tests.r9_private_loopback.PoolKV", GroupStore)):
                data, replay, link = run(mode, pooled=True, join=True, queue=True, spec=spec,
                                         delta=env["HISPARSE_DELTA_LAYERS"], bound=bool(env.get("HISPARSE_DELTA_BOUND")))
                step_policy.audit(data, env, work, replay)
                read_replay.pull_metrics(data, arm, env)
                owner = link.server.stats()
                if (link.kv.objects or owner["live_scopes"] or data["verified_attention_outputs"] != 2048
                        or data["verified_decode_rows"] != 2048 or data["miss_queue"]["native_batches"] != 1024):
                    raise RuntimeError("incorrect outputs, missing native batches or pending resources")
                yield dict(arm=arm, write=strategy, sdk_sha256=identity, physical_transport_verified=False,
                           attention=data["verified_attention_outputs"], rows=data["verified_decode_rows"],
                           native_batches=data["miss_queue"]["native_batches"], trace=replay["trace_id"],
                           intent=data.get("decode_write_intent_set_calls", 0),
                           data=data.get("decode_write_data_set_calls", 0),
                           multi=data.get("decode_write_multi_publish_calls", 0),
                           prepare=data["transfer"]["pull_write_prepare_calls"],
                           owner_get=owner.get("record_get_calls", 0), live=len(link.kv.objects))


if __name__ == "__main__":
    for row in measure():
        print(json.dumps(row, sort_keys=True), flush=True)
