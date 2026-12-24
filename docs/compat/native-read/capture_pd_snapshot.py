"""Check SDK handoff and local logical indexing with the DS IntervalKV CPU fixture."""

import importlib.util
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def replay(sdk, tests):
    kv = tests.IntervalKV()
    check = unittest.TestCase()

    def connection():
        return sdk.HiSparseStore(kv, 1 << 20, integrity_mode="standard")

    sender, receiver = connection(), connection()
    source = sender.private_request()
    width, block_rows, length = 584, 64, 214
    data = [bytes([i % 251]) * width for i in range(256)]
    data_keys = set()
    shared, private = [], {}
    for q in range(4):
        writer = sender if q < 2 else source
        rows = b"".join(data[q * block_rows : (q + 1) * block_rows])
        refs = {
            "source/L/0": writer.put(f"src{q}", rows),
            "index/I/0": writer.put(f"idx{q}", bytes([q]) * 512),
        }
        data_keys.update(r.key for r in refs.values())
        if q < 2:
            key = f"public-{q}"
            sender.publish_manifest(
                key, refs, op_id=f"offer-{q}", required_roles=refs.keys()
            )
            shared.append(key)
        else:
            private.update({f"{q}/{role}": ref for role, ref in refs.items()})

    source.seal_handoff("pd-1", private, {"public": shared, "length": length})
    fetched = []
    original_get = kv.get

    def observe(keys):
        fetched.extend(keys)
        return original_get(keys)

    with (
        patch.object(kv, "get", observe),
        patch.object(
            kv, "query_object_sizes", wraps=kv.query_object_sizes
        ) as query_size,
        patch.object(kv, "exist", wraps=kv.exist) as exist,
        patch.object(kv, "increase_refs", wraps=kv.increase_refs) as retain,
    ):
        claim = receiver.claim_handoff("pd-1", "decoder-A")
        prefix_keys = claim.metadata["public"]
        snapshot = receiver.resolve_snapshot(prefix_keys)
        holds = [snapshot.retain(key) for key in prefix_keys]
        check.assertFalse(data_keys.intersection(fetched))
        check.assertFalse(kv.requests)
        length_d = claim.metadata["length"]
        starts = range(0, length_d, block_rows)
        lengths = [min(block_rows, length_d - start) for start in starts]
        local = []
        for q in range(len(starts)):
            if q < len(holds):
                reader, refs, prefix = receiver, holds[q], ""
            else:
                reader, refs, prefix = claim.store, claim.shards, f"{q}/"
            check.assertEqual(refs[prefix + "index/I/0"].size, 512)
            ref = refs[prefix + "source/L/0"]
            check.assertEqual(ref.size, width * block_rows)
            local.append((reader, ref))
        check.assertEqual(len(local), 4)
        admission_has_payload = bool(data_keys.intersection(fetched))
        fetched.clear()
        for probe in (query_size, exist, retain):
            probe.reset_mock()

        def read(p):
            q, i = divmod(p, block_rows)
            if not 0 <= q < len(local) or i >= lengths[q]:
                raise IndexError(p)
            reader, ref = local[q]
            leases, _ = reader.acquire_sparse_reads([(ref, [(i * width, width)])])
            with leases[0] as lease:
                check.assertEqual(bytes(lease.view), data[p])
                if p == 213:
                    with check.assertRaises(BufferError):
                        claim.ack()

        for _ in range(32):
            for p in (5, 80, 174, 213):
                read(p)
        with check.assertRaises(IndexError):
            read(214)
        check.assertEqual(len(kv.requests), 128)
        check.assertEqual(fetched, [])
        for probe in (query_size, exist, retain):
            probe.assert_not_called()
        size = sum(n for req in kv.requests for _, _, n in req)
        check.assertEqual(size, 128 * width)

    with check.assertRaises(BufferError):
        source.finish_handoff("pd-1")
    claim.ack()
    with check.assertRaises((ValueError, RuntimeError)):
        read(213)
    source.finish_handoff("pd-1")
    check.assertTrue(all(ref.key not in kv.values for ref in private.values()))
    for hold in holds:
        hold.release()
    check.assertFalse(any(kv.references.values()))
    check.assertEqual(receiver.window_used, 0)
    return {
        "claim_and_public_retain_read_payload": admission_has_payload,
        "defined_rows": lengths,
        "sparse_reads": len(kv.requests),
        "interval_bytes": size,
        "get_during_sparse_reads": len(fetched),
        "size_exist_increase_refs_during_sparse_reads": 0,
        "active_lease_blocks_ack": True,
        "finish_before_ack_blocked": True,
        "read_after_ack_blocked": True,
        "private_objects_after_finish": 0,
    }


def main(base):
    sdk = load("yr.datasystem.hisparse", base / "python/yr/datasystem/hisparse.py")
    tests = load("test_hisparse", base / "tests/python/test_hisparse.py")
    suite = unittest.TestSuite()
    prefixes = (
        "test_pd_",
        "test_handoff_across",
        "test_claim_rejects_changed",
        "test_claimed_scope",
        "test_scoped_batch_rejects_handoff",
        "test_snapshot_batch_checks",
    )
    for case in (
        tests.ImmutablePublicationTest,
        tests.SparseReadTest,
        tests.HiSparseTest,
    ):
        for name in unittest.defaultTestLoader.getTestCaseNames(case):
            if name.startswith(prefixes):
                suite.addTest(case(name))
    names = [test.id() for test in suite]
    outcome = unittest.TextTestRunner(verbosity=1).run(suite)
    if not outcome.wasSuccessful() or len(names) != 10 or outcome.skipped:
        raise RuntimeError("expected all ten targeted SDK tests to pass")
    print(
        json.dumps(
            {"checkout": base.name, "tests": names, "probe": replay(sdk, tests)},
            indent=2,
        )
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
