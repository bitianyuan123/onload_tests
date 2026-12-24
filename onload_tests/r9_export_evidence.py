"""Audit a flushed, exclusive B Worker INFO interval without exporting identifiers or log text."""

import argparse
from collections import Counter
import hashlib
import json
import math
from mmap import PAGESIZE
import os
from pathlib import Path
import re
import stat
import sys


_MARKER = b"HiSparse direct_export "
_WARM = b"HiSparse direct_preregister "
_COUNTS = ("mode", "keys", "changed", "rails", "copied", "charged")
_TIMES = ("lock_us", "copy_us", "register_us", "revoke_us", "total_us")
_EXTRA = ("prepared", "registered", "revoked", "logical")
_LIMIT = 1 << 20


class EvidenceError(ValueError):
    pass


def _check(ok, reason):
    if not ok:
        raise EvidenceError(reason)


def _mark(stream, offset):
    info = os.fstat(stream.fileno())
    _check(stat.S_ISREG(info.st_mode) and type(offset) is int and 0 <= offset <= info.st_size,
           "invalid Worker INFO offset or truncated file")
    size = min(offset, 4096)
    tail = os.pread(stream.fileno(), size, offset - size)
    _check(len(tail) == size and (not size or tail.endswith(b"\n")), "unfinished Worker INFO line")
    identity = f"{info.st_dev}:{info.st_ino}:{offset}:".encode()
    return dict(schema=1, offset=offset, anchor=hashlib.sha256(identity + tail).hexdigest())


def mark(log):
    with log.open("rb") as stream:
        return _mark(stream, os.fstat(stream.fileno()).st_size)


def _parse(line):
    _check(line.count(_MARKER) == 1, "multiple operations on one Worker INFO line")
    tokens = line.partition(_MARKER)[2].partition(b" | ")[0].split()
    fields = {}
    for token in tokens:
        name, _, value = token.partition(b"=")
        name = name.decode("ascii")
        _check(name not in fields and value, "duplicate or empty direct_export field")
        fields[name] = value
    legacy = set(fields) == set(_COUNTS + _TIMES)
    _check(legacy or set(fields) == set(_COUNTS + _TIMES + _EXTRA + ("source",)),
           "unknown or incomplete direct_export schema")
    counts = {}
    for k in _COUNTS if legacy else _COUNTS + _EXTRA:
        _check(re.fullmatch(rb"\d{1,20}", fields[k]) and int(fields[k]) < 1 << 64, "invalid direct_export count")
        counts[k] = int(fields[k])
    _check(all(re.fullmatch(rb"\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", fields[k]) for k in _TIMES),
           "malformed direct_export timings")
    times = {k: float(fields[k]) for k in _TIMES}
    _check(all(math.isfinite(t) and 0 <= t < 1 << 63 for t in times.values())
           and sum(times[k] for k in _TIMES[:-1]) <= times["total_us"] * 1.00002,
           "invalid direct_export timings")
    source = "snapshot" if legacy else fields["source"].decode("ascii")
    return source, legacy, counts, times


def _latency(samples):
    ordered = sorted(samples)
    n = len(samples)
    return dict(samples=n, mean=math.fsum(ordered) / n, max=ordered[-1],
                **{f"p{q}": ordered[(n * q - 1) // 100] for q in (50, 95, 99)})


def summarize(log, start, end, *, expect, rails, grants, logical_bytes=None, charged_bytes=None,
              require_reuse=False, require_full_reuse=False, preregistered=None, fresh=False):
    _check(expect in ("snapshot", "partition") and rails in range(1, 5) and grants > 0,
           "expected a read source, 1..4 rails and a positive grant count")
    counts = {4: Counter(), 5: Counter()}
    timings = {op: {k: [] for k in _TIMES} for op in counts}
    warm = Counter()
    setup = []
    legacy = None
    with log.open("rb") as stream:
        def validate():
            for marker in (start, end):
                _check(_mark(stream, marker["offset"]) == marker, "Worker INFO changed or rotated")
            _check(os.path.samestat(os.fstat(stream.fileno()), log.stat()), "Worker INFO rotated")

        validate()
        _check(start["offset"] < end["offset"], "empty or reversed Worker INFO window")
        stream.seek(start["offset"])
        while stream.tell() < end["offset"]:
            line = stream.readline(_LIMIT)
            _check(line.endswith(b"\n") and stream.tell() <= end["offset"], "invalid or oversized INFO line")
            if _WARM in line:
                raw = line.partition(_WARM)[2].partition(b" | ")[0].strip()
                m = re.fullmatch(rb"ready=(0|1|true|false) rails=(\d+) logical=(\d+) charged=(\d+) total_us=([0-9.eE+-]+)", raw)
                _check(m and _MARKER not in line and line.count(_WARM) == 1 and expect == "partition",
                       "invalid or unexpected preregistration")
                ready = m[1] in (b"1", b"true")
                ports, size, used = map(int, m.groups()[1:4])
                elapsed = float(m[5])
                _check(ports == rails and 0 < size < 1 << 64 and used == ((size + PAGESIZE - 1) // PAGESIZE)
                       * PAGESIZE * ports and 0 <= elapsed < 1 << 63 and len(setup) < 2000000,
                       "invalid preregistration geometry or timing")
                warm.update(attempts=1, ready=int(ready), failed=int(not ready), logical_bytes=size,
                            charged_bytes=used, registered=ports if ready else 0)
                setup.append(elapsed)
                continue
            if _MARKER not in line:
                continue
            source, old, c, times = _parse(line)
            _check(expect == source and (legacy is None or old == legacy), "wrong source or mixed schemas")
            legacy = old
            op, n = c["mode"], c["changed"]
            _check(op in counts and 0 < c["keys"] <= 1024 and n <= c["keys"] and c["rails"] == rails,
                   "invalid mode, batch or rail count")
            _check(counts[op]["calls"] < 250000, "reduce this diagnostic run")
            counts[op].update(calls=1, keys=c["keys"], changed=n)
            for k, t in times.items():
                timings[op][k].append(t)
            if op == 4:
                logical = c["copied"] if old else c["logical"]
                extent, remainder = divmod(c["charged"], rails)
                _check(not remainder and not extent % PAGESIZE and logical >= n and bool(logical) == bool(n)
                       and max(n * PAGESIZE, logical) <= extent <= logical + n * (PAGESIZE - 1),
                       "missing or inconsistent grant charge")
                _check(c["copied"] == (logical if source == "snapshot" else 0), "unexpected export copy")
                counts[4].update(logical_bytes=logical, copied_bytes=c["copied"], charged_bytes=c["charged"])
                if not old:
                    _check(not c["revoked"] and c["prepared"] <= n and (source == "partition" or not c["prepared"])
                           and c["registered"] == (n - c["prepared"]) * rails, "inconsistent registration count")
                    counts[4].update(prepared=c["prepared"], registered=c["registered"])
            else:
                _check(not (c["copied"] or c["charged"]) and
                       (old or not (c["logical"] or c["registered"] or c["prepared"]) and c["revoked"] == n),
                       "inconsistent revocation count")
                if not old:
                    counts[5].update(revoked=c["revoked"])
        validate()
    admitted, released = counts[4], counts[5]
    _check(admitted["changed"] == released["changed"] == grants, "expected grants or releases missing")
    _check(logical_bytes is None or admitted["logical_bytes"] == logical_bytes, "logical bytes differ from client")
    _check(charged_bytes is None or admitted["charged_bytes"] == charged_bytes, "charged bytes differ from client")
    _check(not require_reuse or admitted["prepared"] > 0, "no preregistration reuse")
    _check(not require_full_reuse or admitted["prepared"] == grants, "partial or missing preregistration reuse")
    _check(preregistered is None or not legacy and admitted["prepared"] == preregistered,
           "preregistration count differs from client")
    if fresh:
        _check(not legacy and expect == "partition" and warm["ready"] == grants == admitted["prepared"]
               and not warm["failed"] and warm["logical_bytes"] == admitted["logical_bytes"]
               and warm["charged_bytes"] == admitted["charged_bytes"], "unmatched fresh preregistrations")
    if setup:
        warm["per_object_us"] = _latency(setup)
    admitted["charged_to_logical_ratio"] = admitted["charged_bytes"] / admitted["logical_bytes"]
    if not legacy:
        admitted["prepared_fraction"] = admitted["prepared"] / grants
        admitted["registered_mr_per_grant"] = admitted["registered"] / grants
    for op, row in counts.items():
        row["per_rpc"] = {k: _latency(samples) for k, samples in timings[op].items()}
    return dict(status="VERIFIED", schema="v14" if legacy else "v15", source=expect, rails=rails, page_bytes=PAGESIZE,
                evidence="exclusive_worker_success_counters", prepare=dict(admitted), release=dict(released),
                preregistration=dict(warm))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    begin = commands.add_parser("mark", help="Record the current EOF after Worker INFO has flushed")
    scan = commands.add_parser("summarize", help="Compare an exclusive B log window with A's grant inventory")
    for command in (begin, scan):
        command.add_argument("--log", type=Path, required=True)
        command.add_argument("--out", type=Path, required=True)
    scan.add_argument("--start", type=Path, required=True)
    scan.add_argument("--end", type=Path, required=True)
    scan.add_argument("--expect", choices=("snapshot", "partition"), required=True)
    scan.add_argument("--rails", type=int, choices=range(1, 5), required=True)
    scan.add_argument("--grants", type=int, required=True, help="new grants in the trial, excluding retries")
    scan.add_argument("--logical-bytes", type=int)
    scan.add_argument("--charged-bytes", type=int)
    scan.add_argument("--preregistered", type=int, help="claimed reservations reported by A")
    scan.add_argument("--fresh", action="store_true", help="require one fresh registration per grant before issue")
    scan.add_argument("--require-reuse", action="store_true")
    scan.add_argument("--require-full-reuse", action="store_true")
    options = vars(parser.parse_args(argv))
    target = options.pop("out")
    try:
        if options.pop("action") == "mark":
            result = mark(**options)
        else:
            for name in ("start", "end"):
                options[name] = json.loads(options[name].read_bytes())
            result = summarize(**options)
        with target.open("x", encoding="utf-8") as stream:
            print(json.dumps(result, allow_nan=False, sort_keys=True), file=stream)
        return 0
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(str(exc) if isinstance(exc, EvidenceError) else type(exc).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
