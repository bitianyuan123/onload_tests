"""Exercise vLLM joint prefix admission against both source SDKs on a mock KV store."""

import csv
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from vllm.sampling_params import SamplingParams
from vllm.v1.hisparse.external_prefix import PrefixLayout, PrefixScheduler
from vllm.v1.request import Request

from capture_prefix import Endpoint, load


def exercise(version, sdk, writer):
    endpoint = Endpoint()
    store = sdk.HiSparseStore(endpoint, 8 << 20)
    layout = PrefixLayout((0, 64, ("L",)), (1, 64, ("I",)), "admission-test")
    scheduler = PrefixScheduler(store, layout)
    tokens = list(range(214))
    keys = layout.keys(tokens, "domain")
    assert len(keys) == 3
    blocks = SimpleNamespace(get_block_ids=lambda: ([11, 12, 13], [41, 42, 43]))

    def publish(i):
        roles = {
            role: store.put(f"{i}-{role}", f"{i}-{role}".encode())
            for role in sorted(layout.shards)
        }
        store.publish_manifest(keys[i], roles, op_id=f"save-{i}", required_roles=roles)
        raw = endpoint.objects[store._key("manifest", keys[i])]
        assert json.loads(raw) == {
            "type": "manifest",
            "page": keys[i],
            "shards": {role: ref.to_dict() for role, ref in roles.items()},
        }

    def check(label, rid, ids, expected, local=0, salt="domain"):
        req = Request(rid, ids, SamplingParams(max_tokens=1), None, cache_salt=salt)
        with patch.object(store, "resolve", wraps=store.resolve) as lookup:
            added, importing = scheduler.match(req, local)
        assert (added, importing) == (expected, expected > 0)
        assert lookup.call_count <= 1
        candidates = lookup.call_args.args[0] if lookup.called else ()
        names = [str(keys.index(key)) if key in keys else "other" for key in candidates]
        scheduler.allocate(req, blocks, added)
        loads, saves = scheduler.commands({rid: req}, [])
        assert not saves
        pages = loads.get(rid, ())
        verify = sum(page.verify_only for page in pages)
        assert len(pages) - verify == expected // layout.rows
        assert verify == (local // layout.rows if importing else 0)
        assert all(p.key == keys[i] for i, p in enumerate(pages))
        writer.writerow(
            (
                version,
                label,
                rid,
                len(ids),
                local,
                "+".join(names) or "-",
                lookup.call_count,
                added,
                verify,
                len(pages) - verify,
            )
        )
        scheduler.finish(rid)
        assert rid not in scheduler.keys and rid not in scheduler.loads

    check("empty", "A", tokens, 0)
    publish(2)
    check("last-only", "A", tokens, 0)
    publish(0)
    check("gap", "A", tokens, 64)
    publish(1)
    check("complete", "A", tokens, 192)
    check("new-rid", "B", tokens, 192)
    check("local-first", "B", tokens, 128, local=64)
    check("local-full-units", "B", tokens, 0, local=192)
    changed = tokens.copy()
    changed[70] += 1
    check("same-rid-changed-prompt", "A", changed, 64)
    check("other-salt", "A", tokens, 0, salt="another")
    check("aligned-logits", "C", tokens[:192], 128)
    assert not endpoint.stats["wrs"]


if __name__ == "__main__":
    csvout = csv.writer(sys.stdout, lineterminator="\n")
    csvout.writerow(
        (
            "sdk",
            "case",
            "rid",
            "prompt",
            "local_tokens",
            "candidate_units",
            "resolve_calls",
            "external_tokens",
            "verify_units",
            "import_units",
        )
    )
    for version, env in (("B089", "DS_B089"), ("mainline", "DS_MAIN")):
        path = Path(os.environ[env]) / "python/yr/datasystem/hisparse.py"
        exercise(version, load("admission_" + version, path), csvout)
