"""Reconcile serial page commits with observed batch intervals in the a529585 archive."""

import argparse
import json
from pathlib import Path
from statistics import mean

if __package__:
    from . import r9_batch_tail as batches
else:
    import r9_batch_tail as batches


OPS = ("intent_set", "intent_verify", "data_set", "receipt_set", "receipt_verify")
REST = ("metadata", "owner", "checksum", "metadata_prepare")


def _check(condition, reason):
    if not condition:
        raise ValueError(reason)


def _serial_breakdown(data, pages):
    tx = data["transfer"]
    _check(not any(tx.get(k, 0) for k in ("seal_submitted", "seal_confirmed", "seal_inline",
                                          "write_pipeline_pages", "write_base_read_bytes")),
           "only synchronous private-tail commits without base reads are supported")
    _check(data.get("decode_commits", 0) == pages == tx.get("write_staging_pages", 0)
           and data["sdk"]["commits"] == pages + data["created_objects"]
           and data["decode_written_rows"] == pages + data["decode_tail_updates"],
           "unexpected history or decode commit count")
    _check(all(data[f"decode_write_{op}_calls"] == pages for op in OPS), "expected one five-operation chain per page")
    elapsed = {k: data[f"decode_write_{k}_ns"] for k in OPS + REST}
    commit = tx.get("commit_ns", 0)
    _check(0 <= commit <= tx["write_ns"] <= data["decode_write_receipts_ns"] <= data["decode_writeback_ns"],
           "invalid nesting of write clocks")
    _check(data["decode_write_task_ns"] == sum(elapsed[k] for k in OPS if k.endswith("_set")),
           "set tasks overlapped or counters changed")
    elapsed["other_metadata"] = elapsed["metadata"] - sum(elapsed[k] for k in (*OPS, "metadata_prepare") if k != "data_set")
    elapsed["other_owner"] = elapsed["owner"] - elapsed["data_set"]
    elapsed["other_commit"] = commit - sum(elapsed[k] for k in ("metadata", "owner", "checksum"))
    _check(min(elapsed.values()) >= 0, "negative exclusive component")
    _check(pages or (commit == 0 and not any(elapsed.values())), "no boundary but observed a commit")
    return commit, elapsed


def _intervals(run):
    batches.analyze(run)
    warm = run["replay"]["steady_decode"]["warmup_steps"]
    page, context = run["shape"]["page_rows"], run["workload"]["context_rows"]
    gaps = set()
    for row in run["replay"]["per_request"]:
        ticks = [round(t * 1e6) for t in row["token_ms"]]
        gaps.update((ticks[i - 1], ticks[i], i + 1) for i in range(warm + 1, len(ticks)))
    return [(end - start, (context + step) % page == 0) for start, end, step in gaps]


def _tail_bounds(gaps, commit):
    count = (len(gaps) + 99) // 100
    ordered = sorted(gaps, reverse=True)
    cutoff = ordered[count - 1][0]
    take = count - sum(t > cutoff for t, _ in ordered)
    certain = sum(t for t, boundary in ordered if boundary and t > cutoff)
    maximum = certain + cutoff * min(take, ordered.count((cutoff, True)))
    minimum = certain + cutoff * max(0, take - ordered.count((cutoff, False)))
    total = sum(t for t, boundary in gaps if boundary)
    return dict(samples=count, lower_mean_ms=max(0, commit - (total - minimum)) / count / 1e6,
                upper_mean_ms=min(commit, maximum) / count / 1e6)


def analyze(run):
    gaps = _intervals(run)
    work, replay, data = run["workload"], run["replay"], run["data"]
    page = run["shape"]["page_rows"]
    _check(run["shape"]["layout"] == "linear" and work["context_rows"] % page == 0,
           "expected aligned linear history")
    boundary = [t for t, b in gaps if b]
    ordinary = [t for t, b in gaps if not b]
    _check(ordinary and len(boundary) * run["batch_size"] == work["requests"] * (work["steps"] // page),
           "missing ordinary intervals or a page boundary outside the observation window")
    _check(data["residency_timings"]["writeback_boundary_samples"] == len(boundary) * work["layers"],
           "wrong number of boundary layers")
    counts = dict(boundary_batches=len(boundary), ordinary_batches=len(ordinary),
                  generated_tokens=replay["generated_tokens"], decode_rows=data["decode_written_rows"])
    _check(counts["decode_rows"] == counts["generated_tokens"] * work["layers"], "wrong number of written rows")
    out = dict(arm=run["residency_arm"], seed=work["seed"], counts=counts,
               ordinary_mean_ms=mean(ordinary) / 1e6,
               onload_s=data["onload_ns"] / 1e9, writeback_s=data["decode_writeback_ns"] / 1e9,
               writeback_ms_per_generated_token=data["decode_writeback_ns"] / replay["generated_tokens"] / 1e6)
    if boundary:
        delta = mean(boundary) - mean(ordinary)
        out.update(boundary_mean_ms=mean(boundary) / 1e6, delta_mean_ms=delta / 1e6)
    if run["residency_arm"] in ("hbm", "pinned"):
        return dict(out, protocol="local_control")
    pages = len(boundary) * run["batch_size"] * work["layers"]
    commit, elapsed = _serial_breakdown(data, pages)
    counts.update(decode_pages=pages, history_pages=data["created_objects"],
                  unsealed_shards=data.get("decode_unsealed_shards", 0))
    if not pages:
        return dict(out, protocol="no_page_completed")
    _check(commit <= sum(boundary), "serial commits exceed boundary elapsed time")
    elapsed["commit"] = commit
    projection = commit / len(boundary)
    return dict(out, protocol="serial_five_ops", commit_s=commit / 1e9,
                page_mean_ms={k: v / pages / 1e6 for k, v in elapsed.items()},
                batch_commit_mean_ms=projection / 1e6, remaining_delta_ms=(delta - projection) / 1e6,
                fraction_boundary_time=commit / sum(boundary),
                slowest_one_percent_commit_bounds=_tail_bounds(gaps, commit))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    for i, path in enumerate(parser.parse_args().inputs, 1):
        found = False
        for j, run in enumerate(batches._runs(path), 1):
            print(json.dumps(dict(input_index=i, run_index=j, **analyze(run)), allow_nan=False))
            found = True
        if not found:
            raise ValueError(f"no timed replays in input {i}")


if __name__ == "__main__":
    main()
