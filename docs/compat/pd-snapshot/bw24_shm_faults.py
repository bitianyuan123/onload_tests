"""Deterministic async queue, lifetime and CoW failures on a two-slot shared arena."""
import argparse
import os
import sys
from contextlib import contextmanager
from pathlib import Path

from bw20_linear import LAYOUT, verify
from bw21_shm import Shape, WIDTH, admitted
from probe_pd import require


@contextmanager
def raises(kind, message):
    try:
        yield
    except kind as error:
        require(message in str(error), str(error))
    else:
        raise AssertionError("expected failure " + message)


def test(ds, backend):
    shape = Shape(2, 64, 16384, 128, 2027, "random")
    with admitted(ds, backend, shape) as (store, index, raw):
        source, tags = shape.trace(3)
        cap = shape.rows + 64

        def post(rows=source):
            return store.submit_indexed_rows(rows, [{0: index}], LAYOUT, LAYOUT, [cap * WIDTH], cap)

        def empty():
            store.drain_indexed_rows()
            require(store.window_used == 0, "leaked quota")

        require(post(source.astype("float64")) is None, "wrong dtype accepted")
        empty()
        raw.PauseReads(True)
        try:
            first = post()
            require(raw.WaitForRead(), "worker stalled")
            with raises(BufferError, "busy"):
                store.release_native_reads()
            scratch = source.copy()
            second = post(scratch)
            scratch.fill(-1)
        finally:
            raw.PauseReads(False)
        with second.result() as b, first.result() as a:
            verify(a, source, tags)
            verify(b, source, tags)
            require(a.shm_region()[2] != b.shm_region()[2], "aliased live buffers")
            with raises(RuntimeError, "all shared windows in use"):
                post().result()
            with raises(RuntimeError, "already consumed"):
                first.result()
            first.close()
            verify(a, source, tags)
        empty()
        post().close()
        empty()
        with post().result() as held:
            verify(held, source, tags)
        empty()
        raw.PauseReads(True)
        try:
            reading = post()
            require(raw.WaitForRead(), "missing transport")
            stale = post()
            index.erase(int(source[0, 0]) // 64)
        finally:
            raw.PauseReads(False)
        with reading.result() as held:
            verify(held, source, tags)
        with raises(RuntimeError, "table changed"):
            stale.result()
        require(post().result() is None, "revoked mapping issued")
        empty()
        profile = store.profile_snapshot()
        require(profile["read_index_async_calls"] == profile["read_index_async_retired"] == 4,
                "unbalanced retirement")
        print("PASS owner_retire", os.environ["DS_NATIVE_READ_OWNER_RETIRE"])


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    args = p.parse_args()
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    for name in ("COMPACT_PLAN", "FAST_ROWS", "DENSE_PLAN", "LINEAR_PLAN", "PHYSICAL_INDEX",
                 "COMPACT_CHUNKS", "SHARED_SNAPSHOT", "BATCH_SCOPE", "ASYNC_THREADS", "SPAN_VIEW"):
        os.environ["DS_NATIVE_READ_" + name] = "1"
    os.environ["DS_NATIVE_READ_CONCURRENCY"] = "2"
    for owner in ("0", "1"):
        os.environ["DS_NATIVE_READ_OWNER_RETIRE"] = owner
        test(args.ds.resolve(), rows_memory)
