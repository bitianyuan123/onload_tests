"""Relate long attention layers to dispatch, stream events and local scheduling intervals."""

from collections import Counter
from .replay_workload import _quantiles


def _distribution(rows, fields):
    result = {}
    for key in fields:
        values = [row[key] for row in rows if row.get(key) is not None]
        if values:
            result[key] = dict(observed=len(values), maximum=max(values), **_quantiles(values))
    return result


class AttentionTails:
    def __init__(self):
        self.by_slow = ([], [])
        self.starts = []
        self.previous = False

    def add(self, row):
        slow = row.get("attention_ns", 0) > 10_000_000
        if slow and not self.previous:
            self.starts.append(row["end_ns"])
        self.previous = slow
        self.by_slow[slow].append({k: v for k, v in row.items()
                                   if k == "layer" or k.startswith(("attention_", "observe_"))})

    def summary(self):
        gaps = [(b - a) / 1e6 for a, b in zip(self.starts, self.starts[1:])]
        fields = ("attention_ns", "attention_index_ns", "attention_compute_submit_ns", "attention_wait_ns",
                  "observe_cuda_index_ns", "observe_cuda_compute_ns", "observe_cuda_attention_ns",
                  "observe_main_cpu_ns", "observe_process_cpu_ns", "observe_read_wait_ns", "observe_gc_ns",
                  "observe_read_queue_ns", "observe_voluntary_switches", "observe_involuntary_switches")
        def cohort(rows):
            return dict(count=len(rows), deferred=sum(r.get("attention_deferred", 0) for r in rows),
                        by_layer=dict(Counter(row["layer"] for row in rows)), metrics=_distribution(rows, fields))

        return dict(threshold_ns=10_000_000, clusters=len(self.starts), intervals=len(gaps),
                    gaps_ms=_quantiles(gaps) if gaps else None, within_270ms_plus_minus_15=sum(255 <= g <= 285 for g in gaps),
                    slow=cohort(self.by_slow[True]), regular=cohort(self.by_slow[False]))


def scheduler_summary(path, run):
    from .field_archive import system_rows

    job = dict(layers=sum(run["replay"]["batches_by_size"].values()) * run["workload"]["layers"])
    rows = []
    system_rows(path, job, run, lambda score, row: rows.append(row))

    def group(slow):
        subset = [row for row in rows if row.get("layers_ended") and bool(row.get("slow_attention_ends")) == slow]
        for row in subset:
            row["duration_ns"] = row["end_ns"] - row["time_ns"]
        fields = ("main_runtime_ns", "main_runqueue_ns", "worker_max_runqueue_ns", "worker_runqueue_ns",
                  "group_throttled_usec", "group_nr_throttled", "group_cpu_some_usec", "host_cpu_some_usec",
                  "group_memory_some_usec", "host_memory_some_usec", "group_io_some_usec", "host_io_some_usec",
                  "duration_ns", "late_ns", "read_ns")
        return dict(windows=len(subset), layers_ended=sum(row["layers_ended"] for row in subset),
                    slow_ends=sum(row.get("slow_attention_ends", 0) for row in subset),
                    metrics=_distribution(subset, fields))

    return dict(source=job, with_slow_ends=group(True), other_active=group(False))
