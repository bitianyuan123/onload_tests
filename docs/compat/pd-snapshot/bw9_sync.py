"""Local coordination between independent, already authorized URMA contexts."""
import json
import os
import re
from statistics import mean


def configure(args, streams, enabled):
    if enabled is not True or not 2 <= len(streams) <= 16:
        raise ValueError("alignment requires 2..16 sparse issuers on the same host")
    if args.tool != "sparse" or args.op != "read" or not args.out.is_dir():
        raise ValueError("align sparse READs in a private output directory")
    path = args.out.resolve() / ".bw9-sync"
    with path.open("xb") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.truncate(128 * len(streams))
    for rank, (_, env) in enumerate(streams):
        env.update(HS_BW9_FILE=str(path), HS_BW9_COUNT=str(len(streams)), HS_BW9_RANK=str(rank))


def quantiles(values):
    seq = sorted(values)
    return dict(mean=mean(seq), p50=seq[(len(seq)-1)//2], p95=seq[(95*len(seq)-1)//100], p99=seq[(99*len(seq)-1)//100], maximum=seq[-1])


def aligned_windows(folder, cfg, flows, required=False):
    records, spins = [], []
    frames = 1 if cfg.get("stream") else cfg["steps"]
    if not required:
        return None
    for i in range(flows):
        log = (folder / f"local-{i}.log").read_text(errors="replace")
        markers = re.findall(r"^SPARSE_ALIGN rank=(\d+) count=(\d+) rounds=(\d+) spins=(\d+)$", log, re.M)
        if len(markers) != 1 or tuple(map(int, markers[0][:3])) != (i, flows, frames):
            raise ValueError("unconfirmed local alignment or mixed epochs")
        spins.append(int(markers[0][3]))
        chunks = [json.loads(line.partition(" ")[2]) for line in log.splitlines()
                  if line.startswith(("SPARSE_WINDOW ", "SPARSE_STREAM "))]
        if len(chunks) != frames or any(w["index"] != j for j, w in enumerate(chunks)):
            raise ValueError("missing aligned epoch")
        records.append(chunks)
    spans, skews, overlap, payload = [], [], [], 0
    last = 0
    for batch in zip(*records):
        starts = [w["start_ns"] for w in batch]
        ends = [w["start_ns"] + w["elapsed_ns"] for w in batch]
        if min(starts) < last or any(w["elapsed_ns"] <= 0 for w in batch):
            raise ValueError("aligned batches overlap or contain an invalid span")
        last = max(ends)
        spans.append(last - min(starts))
        skews.append(max(starts) - min(starts))
        overlap.append(max(0, min(ends) - max(starts)))
        payload += sum(w["useful_bytes"] for w in batch)
    expected = cfg["rows"] * cfg["bytes"] * cfg["burst"] * cfg["steps"] * flows
    if payload != expected:
        raise ValueError("aligned payload differs from scheduled bytes")
    return dict(epochs=frames, useful_bytes=payload, spins=spins, span_ns=sum(spans),
                joint_active_GBps=payload/sum(spans), overlap=sum(overlap)/sum(spans),
                start_skew_ns=quantiles(skews), batch_ns=None if cfg.get("stream") else quantiles(spans),
                zero_overlap=sum(not v for v in overlap))
