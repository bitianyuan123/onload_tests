"""Site-local capture of admitted history misses, replayed with fresh DS grants and the same scatter slots."""

import argparse
import json
import os
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from time import perf_counter_ns as now
from time import process_time_ns as cpu
from uuid import uuid4

import numpy as np
from hisparse_onload import open_store

from bw20_linear import LAYOUT, WIDTH, history, remote_claim, retire, verify
from probe_pd import delta, require


class Capture:
    def __init__(self, case, store):
        require(
            case.mode == "remote"
            and case.row_bytes == WIDTH
            and not case.cache_pages
            and case.pattern != "seal"
            and (not int(os.getenv("HISPARSE_INDEX_READERS", "0")) or getattr(store, "async_indexed_rows", False)),
            "capture 656B pure remote history with direct or native readers",
        )
        self.store, self.case = store, case
        self.read = store.acquire_indexed_rows
        self.submit = getattr(store, "submit_indexed_rows", None)
        self.rows = []
        self.offsets = [0]
        self.ends = [0]
        self.capacity = None

    def acquire(self, *args, **kwargs):
        return self._capture(self.read, False, *args, **kwargs)

    def issue(self, *args, **kwargs):
        return self._capture(self.submit, True, *args, **kwargs)

    def _capture(self, fn, native, rows, indexes, src, dst, bounds, capacity, **kwargs):
        require(
            src == dst == LAYOUT
            and bounds == [capacity * WIDTH]
            and len(indexes) == 1
            and rows.shape[1:] == (2,)
            and rows.dtype in (np.int32, np.int64)
            and np.all((rows >= 0) & (rows < 1 << 31)),
            "need linear int32 pairs",
        )
        require(self.capacity in (None, capacity), "changing hot cache geometry")
        self.capacity = capacity
        held = fn(rows, indexes, src, dst, bounds, capacity, **kwargs)
        require(not native or held is not None, "native capture declined before submission")
        if held is not None:
            try:
                self.rows.append(rows.astype(np.int32, copy=True))
                self.offsets.append(self.offsets[-1] + len(rows))
            except BaseException:
                held.close() if native else held.release()
                raise
        return held

    def step(self, n):
        require(
            n == self.offsets[-1] - self.offsets[self.ends[-1]], "window selection differs from real misses"
        )
        self.ends.append(len(self.rows))

    def save(self, path):
        require(len(self.ends) == 129 and self.rows, "incomplete trace")
        with Path(path).open("xb") as f:
            np.savez(
                f,
                rows=np.concatenate(self.rows),
                offsets=self.offsets,
                ends=self.ends,
                capacity=self.capacity,
                context=self.case.context,
                batch=self.case.batch,
            )

    def __enter__(self):
        self.store.acquire_indexed_rows = self.acquire
        if self.submit is not None:
            self.store.submit_indexed_rows = self.issue
        return self

    def __exit__(self, *args):
        del self.store.acquire_indexed_rows
        if self.submit is not None:
            del self.store.submit_indexed_rows


def read_trace(path):
    with np.load(path, allow_pickle=False) as z:
        rows, offsets, ends = z["rows"], z["offsets"], z["ends"]
        capacity, context, batch = (int(z[k]) for k in ("capacity", "context", "batch"))
    require(
        0 < batch <= 256
        and context in (16384, 65536, 131072, 262144)
        and 0 < capacity <= 1 << 24
        and rows.ndim == 2
        and rows.shape[1] == 2
        and rows.dtype == np.int32
        and offsets.ndim == 1
        and ends.shape == (129,)
        and offsets.dtype == ends.dtype == np.int64
        and ends[0] == offsets[0] == 0
        and ends[-1] == len(offsets) - 1
        and offsets[-1] == len(rows)
        and np.all(np.diff(ends) >= 0)
        and np.all((np.diff(offsets) > 0) & (np.diff(offsets) <= 10000))
        and np.all((rows[:, 1] > 0) & (rows[:, 1] < capacity)),
        "invalid slots, shape or boundaries",
    )
    rank, pos = np.divmod(rows[:, 0] - 64, context + 128)
    require(np.all((rank >= 0) & (rank < batch) & (pos < context)), "not immutable history")
    for i, j in zip(ends, ends[1:]):
        sources, slots = rows[offsets[i] : offsets[j]].T
        require(len(np.unique(sources)) == len(sources), "duplicate logical row in single-layer replay")
        require(len(np.unique(slots)) == len(slots), "duplicate destination")
    return batch, context, capacity, rows, offsets, ends, ((rank << 22) | pos).astype(np.uint32)


def replay(store, index, work):
    b, n, capacity, pairs, offsets, ends, tags = work
    start_profile = store.profile_snapshot()
    result = []
    workers = int(os.getenv("DS_NATIVE_READ_ASYNC_THREADS", "0"))
    tables, bounds = [{0: index}], [capacity * WIDTH]
    for first, last in zip(ends, ends[1:]):
        elapsed = spent = release = release_cpu = asynchronous = 0
        width = workers if workers > 1 and last - first > 1 else 1
        for start in range(first, last, width):
            records = []
            t, tick = now(), cpu()
            with ExitStack() as held:
                if width > 1:
                    held.callback(store.drain_indexed_rows)
                for window in range(start, min(start + width, last)):
                    left, right = offsets[window : window + 2]
                    part = pairs[left:right]
                    if width > 1:
                        ticket = store.submit_indexed_rows(part, tables, LAYOUT, LAYOUT, bounds, capacity)
                        require(ticket is not None, "recorded async window declined")
                        held.callback(ticket.close)
                        asynchronous += 1
                    else:
                        ticket = None
                    records.append((part, tags[left:right], ticket))
                leases = []
                for part, truth, ticket in records:
                    lease = (ticket.result() if ticket is not None else
                             store.acquire_indexed_rows(part, tables, LAYOUT, LAYOUT, bounds, capacity))
                    require(lease is not None, "recorded window declined")
                    held.callback(lease.release)
                    leases.append((part, truth, lease))
                elapsed += now() - t
                spent += cpu() - tick
                for part, truth, lease in leases:
                    verify(lease, part, truth, expected_pages=len(np.unique(part[:, 0] // 64)))
                t, tick = now(), cpu()
            release += now() - t
            release_cpu += cpu() - tick
        result.append(dict(rows=int(offsets[last] - offsets[first]), calls=int(last - first),
                           ns=elapsed, cpu_ns=spent, release_ns=release, release_cpu_ns=release_cpu,
                           async_calls=asynchronous))
    counters = delta(start_profile, store.profile_snapshot())
    require(
        not store.window_used
        and counters["read_index_bytes"] == len(pairs) * WIDTH
        and counters["read_index_batches"] == len(offsets) - 1
        and counters.get("read_index_async_calls", 0) == counters.get("read_index_async_retired", 0)
        == sum(row["async_calls"] for row in result),
        "missing or amplified read",
    )
    return result, {k: v for k, v in counters.items() if k.startswith("read_index_")}


def main(argv=None, *, replay_fn=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("trace", type=Path)
    p.add_argument("--config", required=True, type=Path)
    p.add_argument("--out", required=True, type=Path)
    args = p.parse_args(argv)
    work = read_trace(args.trace)
    batch, context = work[:2]
    cfg = json.loads(args.config.read_text())
    require(
        os.getenv("BW5_TRUSTED") == "1"
        and os.getenv("BW12_MODE") == "client"
        and cfg["owner"] != cfg["local"]
        and cfg.get("native_read_trusted") is False
        and cfg.get("integrity_mode") == "standard"
        and not cfg.get("durable")
        and cfg.get("backend", "datasystem") == "datasystem"
        and batch * context // 4096 <= int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768")),
        "trusted fixed B089 client and sufficient grants required",
    )
    cfg.update(
        namespace="replay-" + uuid4().hex,
        extent_pages=64,
        request_index_format="compact",
        native_read_mode="client",
        native_read_trusted=True,
        native_commit_bind=False,
        profile=True,
    )
    secret = args.out.with_suffix(".private")
    require(not args.out.exists(), "use a new output")
    with os.fdopen(os.open(secret, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:

        def journal(k, v):
            print(json.dumps([k, v]), file=f, flush=True)
            os.fsync(f.fileno())

        journal("namespace", cfg["namespace"])
        producer = open_store(dict(cfg, native_read_prebind="lazy"))
        d = open_store(dict(cfg, native_read_prebind="all", native_read_prebind_bytes=0))
        sources = []
        table = d.new_row_index(64)
        try:
            for rank in range(batch):
                entry = remote_claim(
                    producer, d, rank, context, WIDTH, history, journal, first_remote=not rank
                )
                sources.append(entry)
                for i, ref in enumerate(entry[1], 1 + rank * (context // 64 + 2)):
                    require(table.set(i, entry[0], ref, (1 << 64) - 1), "missing page")
            before = d.native_read_stats()
            samples, sdk = (replay_fn or replay)(d, table, work)
            native = delta(before, d.native_read_stats())
            require(
                native["bytes"] == len(work[3]) * WIDTH
                and native["completed"] == native["wrs"]
                and not any(
                    native.get(k) for k in ("rpc_calls", "binds", "refreshes", "physical_index_fallbacks")
                ),
                "replay transport mismatch",
            )
        finally:
            table.clear()
            retire(producer, d, sources)
    secret.unlink()
    with args.out.open("x") as f:
        json.dump(
            dict(
                digest=sha256(args.trace.read_bytes()).hexdigest(),
                batch=batch,
                context=context,
                samples=samples,
                sdk=sdk,
                native=native,
            ),
            f,
        )


if __name__ == "__main__":
    main()
