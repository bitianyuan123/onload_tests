"""Diagnostic timestamps and measured parallel waves of real DS indexed READs."""

import json
import os
from contextlib import ExitStack
from pathlib import Path
from time import monotonic_ns, perf_counter_ns, process_time_ns, sleep, thread_time_ns


def mark(start=None):
    directory = os.getenv("BW23_WINDOW_DIR")
    if not directory:
        return None
    pid = os.getpid()
    out = Path(directory) / f"{pid}.json"
    temp = out.with_suffix(".tmp")

    def save(a, b):
        temp.write_text(json.dumps(dict(pid=pid, start_ns=a, end_ns=b)))
        temp.replace(out)

    if start is None:
        save(0, 0)
        sleep(float(os.getenv("BW23_PAUSE_SECONDS", "0")))
        start = monotonic_ns()
        save(start, 0)
    else:
        save(start, monotonic_ns())
    return start


def waves(store, tables, layout, bounds, capacity, pairs, tags, chunk, pool, workers, verify, *, native=False, timeline=None):
    parts = range(0, len(pairs), chunk)
    results = []
    timing = []

    def read(offset):
        rows = pairs[offset : offset + chunk]
        begin = monotonic_ns()
        cpu = thread_time_ns()
        lease = store.acquire_indexed_rows(rows, tables, layout, layout, bounds, capacity)
        if lease is None:
            raise RuntimeError("concurrent linear READ declined")
        return lease, rows, begin, monotonic_ns(), thread_time_ns() - cpu

    for i in range(0, len(parts), workers):
        batch = []
        cpu = process_time_ns()
        begin = monotonic_ns()
        with ExitStack() as held:

            def retire(f):
                if not f.cancel():
                    f.result()[0].release()

            if native:
                held.callback(store.drain_indexed_rows)
            for offset in parts[i : i + workers]:
                if native:
                    rows = pairs[offset : offset + chunk]
                    work = store.submit_indexed_rows(rows, tables, layout, layout, bounds, capacity)
                    if work is None:
                        raise RuntimeError("asynchronous READ submission declined")
                    held.callback(work.close)
                else:
                    work = pool.submit(read, offset)
                    held.callback(retire, work)
                batch.append((offset, work))
            done = []
            for offset, work in batch:
                if not native:
                    done.append((offset, *work.result()))
                    continue
                lease = work.result()
                if lease is None:
                    raise RuntimeError("asynchronous READ declined")
                held.callback(lease.release)
                done.append((offset, lease, pairs[offset : offset + chunk], *lease.async_times_ns,
                             lease.async_cpu_ns))
            end = monotonic_ns()
            spent = process_time_ns() - cpu
            boundaries = sorted((t, diff) for _, _, _, a, b, _ in done for t, diff in ((a, 1), (b, -1)))
            peak = active = 0
            for _, diff in boundaries:
                active += diff
                peak = max(active, peak)
            for offset, lease, part, a, b, used in done:
                check = perf_counter_ns()
                verify(lease, part, tags[offset : offset + len(part)])
                results.append(
                    dict(
                        rows=len(part),
                        ns=b - a,
                        cpu_ns=used,
                        verify_ns=perf_counter_ns() - check,
                        release_ns=0,
                    )
                )
            release_cpu = process_time_ns()
            releasing = perf_counter_ns()
        timing.append(
            dict(
                ns=end - begin,
                cpu_ns=spent,
                release_ns=perf_counter_ns() - releasing,
                release_cpu_ns=process_time_ns() - release_cpu,
                executor="native" if native else "python",
                count=len(batch),
                peak=peak,
                jobs=[[a - begin, b - begin] for _, _, _, a, b, _ in done],
            )
        )
        if timeline is not None:
            timeline.append((begin, end, releasing, releasing + timing[-1]["release_ns"]))
    return results, timing
