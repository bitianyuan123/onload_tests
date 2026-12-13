"""Measure client-visible streaming intervals and compare a matched sparse replay."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
import math
import os
from pathlib import Path
import sys
from time import monotonic_ns, sleep
from urllib.parse import urlsplit
from uuid import uuid4

from .replay_workload import _quantiles, request_latency_samples


def load_requests(path):
    rows = []
    digest = sha256()
    with Path(path).open(encoding='utf-8') as source:
        for line in source:
            if not line.strip():
                continue
            row = json.loads(line)
            arrival = row["arrival_ms"]
            if (type(row["request_id"]) is not int or row["request_id"] != len(rows)
                    or type(arrival) not in (int, float) or not math.isfinite(arrival)
                    or arrival < (rows[-1]["arrival_ms"] if rows else 0)
                    or type(row["max_tokens"]) is not int or row["max_tokens"] < 1
                    or not isinstance(row["prompt_token_ids"], list) or not row["prompt_token_ids"]
                    or any(type(t) is not int or t < 0 for t in row["prompt_token_ids"])):
                raise ValueError("expected ordered requests with increasing IDs, scheduled arrivals and token IDs")
            fields = {k: row[k] for k in ("request_id", "arrival_ms", "prompt_token_ids", "max_tokens")}
            digest.update(json.dumps(fields, sort_keys=True, separators=(",", ":")).encode() + b"\n")
            rows.append(fields)
    if not rows:
        raise ValueError("empty request schedule")
    return rows, digest.hexdigest()


class StreamProtocolError(ValueError):
    """Response cannot support a verified client timing sample."""


def read_stream(response, start_ns):
    chunks, data = [], []
    finished = False
    server_counts = {}
    for raw in response:
        line = raw.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            data.append(line[5:].lstrip(b" "))
        if line or not data:
            continue
        stamp = monotonic_ns() - start_ns
        payload = b"\n".join(data)
        data.clear()
        if payload == b"[DONE]":
            if not chunks or not finished:
                raise StreamProtocolError("stream closed without tokens or normal finish")
            return chunks, stamp, server_counts
        item = json.loads(payload)
        if "error" in item:
            raise StreamProtocolError("stream reported an error")
        usage = item.get("usage") or {}
        for field in ("prompt_tokens", "completion_tokens"):
            if field in usage:
                count = usage[field]
                if type(count) is not int or count < 0:
                    raise StreamProtocolError("invalid server token accounting")
                if field == "prompt_tokens" and count != server_counts.get(field, count):
                    raise StreamProtocolError("server prompt accounting changed")
                server_counts[field] = count
        choices = item["choices"]
        if not choices:  # Optional usage-only chunk.
            continue
        if len(choices) != 1 or choices[0]["index"] != 0:
            raise StreamProtocolError("expected a single completion choice")
        choice = choices[0]
        prompt = choice.get("prompt_token_ids")
        if prompt is not None:
            if not isinstance(prompt, list) or len(prompt) != server_counts.get("prompt_tokens", len(prompt)):
                raise StreamProtocolError("inconsistent server prompt accounting")
            server_counts["prompt_tokens"] = len(prompt)
        ids = choice.get("token_ids")
        if ids is None:
            if choice.get("text"):
                raise StreamProtocolError("stream does not provide incremental token_ids")
        elif not isinstance(ids, list) or any(type(v) is not int or v < 0 for v in ids):
            raise StreamProtocolError("invalid incremental token_ids")
        elif ids:
            if finished:
                raise StreamProtocolError("tokens after finish")
            chunks.append([stamp, len(ids)])
        reason = choice.get("finish_reason")
        if reason is not None:
            if reason not in ("length", "stop"):
                raise StreamProtocolError("stream did not finish normally")
            finished = True
    raise StreamProtocolError("stream ended before DONE")


def send_request(endpoint, model, headers, timeout, row, start_ns):
    body = json.dumps(dict(model=model, prompt=row["prompt_token_ids"], max_tokens=row["max_tokens"],
                           stream=True, stream_options={"include_usage": True}, return_token_ids=True,
                           ignore_eos=True, temperature=0, n=1)).encode()
    conn_type = HTTPSConnection if endpoint.scheme == "https" else HTTPConnection
    conn = conn_type(endpoint.hostname, endpoint.port, timeout=timeout)
    record = dict(request_id=row["request_id"], arrival_ns=round(row["arrival_ms"] * 1e6),
                  prompt_tokens=len(row["prompt_token_ids"]), requested_tokens=row["max_tokens"])
    record["send_ns"] = monotonic_ns() - start_ns
    try:
        conn.request("POST", endpoint.path, body=body, headers=headers)
        with conn.getresponse() as response:
            if response.status != 200:
                return dict(record, status="ERROR", error=f"http_{response.status}")
            if response.headers.get_content_type() != "text/event-stream":
                raise ValueError("stream content type")
            chunks, done, counts = read_stream(response, start_ns)
        delivered = sum(n for _, n in chunks)
        if delivered != counts.get("completion_tokens", delivered):
            return dict(record, status="ERROR", error="server_completion_count_mismatch")
        if delivered > row["max_tokens"]:
            return dict(record, status="ERROR", error="token_count_exceeds_limit")
        return dict(record, status="OK", chunks=chunks, done_ns=done, server_prompt_tokens=counts.get("prompt_tokens"))
    except StreamProtocolError as exc:
        return dict(record, status="ERROR", error=str(exc))
    except (KeyError, TypeError, ValueError, HTTPException, OSError) as exc:
        return dict(record, status="ERROR", error=type(exc).__name__)
    finally:
        conn.close()


def measure(args):
    endpoint = urlsplit(args.endpoint)
    if (endpoint.scheme not in ("http", "https") or not endpoint.hostname
            or endpoint.username is not None or endpoint.password is not None or endpoint.query or endpoint.fragment
            or not endpoint.path.endswith("/v1/completions")):
        raise ValueError("specify an HTTP(S) /v1/completions endpoint")
    if args.max_inflight < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        raise ValueError("positive concurrency and timeout required")
    headers = {"Content-Type": "application/json", "Accept": "text/event-stream"}
    if args.api_key_env:
        headers["Authorization"] = "Bearer " + os.environ[args.api_key_env]
    rows, digest = load_requests(args.requests)
    futures = []
    with ThreadPoolExecutor(max_workers=args.max_inflight) as pool:
        start = monotonic_ns()
        for row in rows:
            wait = start + round(row["arrival_ms"] * 1e6) - monotonic_ns()
            if wait > 0:
                sleep(wait / 1e9)
            futures.append(pool.submit(send_request, endpoint, args.model, headers, args.timeout, row, start))
    requests = [f.result() for f in futures]
    return dict(schema=1, source="streaming_client", run_id=uuid4().hex, declared_mode=args.mode, model=args.model,
                workload_id=digest, max_inflight=args.max_inflight, requests=requests, summary=summarize(requests))


def durations(row):
    arrival, sent, done = (row[k] for k in ("arrival_ns", "send_ns", "done_ns"))
    chunks = row["chunks"]
    if (not all(type(t) is int for t in (arrival, sent, done)) or not 0 <= arrival <= sent <= done
            or not chunks):
        raise ValueError("invalid client chronology")
    prev = sent
    for stamp, n in chunks:
        if type(stamp) is not int or not prev <= stamp <= done or type(n) is not int or n <= 0:
            raise ValueError("invalid token chunk")
        prev = stamp
    stamps = [stamp for stamp, _ in chunks]
    tokens = sum(n for _, n in chunks)
    if tokens > row["requested_tokens"]:
        raise ValueError("more tokens delivered than requested")
    return dict(dispatch_lag_ms=(sent-arrival)/1e6, ttft_ms=(stamps[0]-sent)/1e6,
                scheduled_ttft_ms=(stamps[0]-arrival)/1e6, last_token_ms=(stamps[-1]-sent)/1e6,
                scheduled_last_token_ms=(stamps[-1]-arrival)/1e6, e2e_done_ms=(done-sent)/1e6,
                tpot_ms=(stamps[-1]-stamps[0])/(tokens-1)/1e6 if tokens > 1 else None,
                itl_ms=[(b-a)/1e6 for a, b in zip(stamps, stamps[1:])] if tokens == len(chunks) else None,
                tokens=tokens)


def distribution(samples):
    return dict(samples=len(samples), quantiles_ms=_quantiles(samples))


def summarize(rows):
    ok = [durations(r) for r in rows if r["status"] == "OK"]
    keys = ("dispatch_lag_ms", "ttft_ms", "scheduled_ttft_ms", "last_token_ms", "scheduled_last_token_ms",
            "e2e_done_ms", "tpot_ms")
    latency = {k: distribution([r[k] for r in ok if r[k] is not None]) for k in keys}
    latency["single_token_chunk_itl_ms"] = distribution([gap for r in ok for gap in (r["itl_ms"] or [])])
    return dict(attempted=len(rows), completed=len(ok), errors=len(rows)-len(ok),
                coalesced_requests=sum(r["itl_ms"] is None for r in ok), latency=latency)


def matched_requests(client, replay):
    if "run" in replay:
        if replay["returncode"] != 0:
            raise ValueError("failed replay capture")
        replay = replay["run"]
    if client["schema"] != 1 or client["source"] != "streaming_client" or replay["status"] != "OK":
        raise ValueError("expected a completed client trace and replay")
    if client["declared_mode"] != replay["mode"]:
        raise ValueError("service mode label and executed replay mode differ")
    rows = client["requests"]
    spec = replay["workload"]
    per_request = replay["replay"]["per_request"]
    proxy = request_latency_samples(per_request, spec)
    by_id = {r["request_id"]: r for r in per_request}
    if len(rows) != spec["requests"] or {r["request_id"] for r in rows} != set(by_id):
        raise ValueError("request IDs or counts differ")
    pairs = {}
    for r in rows:
        if r["status"] != "OK":
            raise ValueError("service request failed")
        real = durations(r)
        sim = by_id[r["request_id"]]
        if (r["arrival_ns"] != round(sim["arrival_ms"] * 1e6)
                or r["prompt_tokens"] != spec["context_rows"] or r.get("server_prompt_tokens") != spec["context_rows"]
                or r["requested_tokens"] != spec["steps"] or real["tokens"] != spec["steps"]):
            raise ValueError("scheduled arrivals or prompt/output token counts differ")
        times = sim["token_ms"]
        simulated = dict(scheduled_ttft_ms=times[0]-sim["arrival_ms"], scheduled_last_token_ms=times[-1]-sim["arrival_ms"])
        if len(times) > 1:
            simulated["tpot_ms"] = (times[-1]-times[0])/(len(times)-1)
        pairs[r["request_id"]] = {k: (real[k], value) for k, value in simulated.items()}
    return pairs, replay, proxy


def compare(client, replay):
    pairs, replay, proxy = matched_requests(client, replay)
    differences = {k: distribution([p[k][0]-p[k][1] for p in pairs.values()]) for k in pairs[0]}
    return dict(status="MATCHED_REQUEST_SHAPES", service=summarize(client["requests"]),
                replay={k: distribution(v) for k, v in proxy.items()}, service_minus_replay_by_request=differences,
                replay_trace_id=replay["replay"]["trace_id"], client_workload_id=client["workload_id"])


def validate_calibration(baseline_client, baseline_replay, target_client, target_replay):
    baseline, ref, _ = matched_requests(baseline_client, baseline_replay)
    target, run, _ = matched_requests(target_client, target_replay)
    if baseline_client["run_id"] == target_client["run_id"] or ref["run_id"] == run["run_id"]:
        raise ValueError("use independent baseline and holdout runs")
    if (any(baseline_client[k] != target_client[k] for k in ("model", "workload_id", "max_inflight"))
            or any(ref[k] != run[k] for k in ("device", "shape", "workload", "max_active", "batch_size", "io_workers"))
            or ref["replay"]["trace_id"] != run["replay"]["trace_id"] or baseline.keys() != target.keys()):
        raise ValueError("calibration requires the same model, requests, replay trace, shape and concurrency")
    metrics = {}
    for metric in baseline[0]:
        predicted, measured, errors = [], [], []
        for rid, holdout in target.items():
            actual, replayed = baseline[rid][metric]
            estimate = holdout[metric][1] + (actual - replayed)
            predicted.append(estimate)
            measured.append(holdout[metric][0])
            errors.append(estimate - holdout[metric][0])
        metrics[metric] = dict(predicted=distribution(predicted), measured=distribution(measured),
                               predicted_minus_measured=distribution(errors), absolute_error=distribution(list(map(abs, errors))),
                               negative_estimates=sum(x < 0 for x in predicted))
    return dict(status="HOLDOUT_DIAGNOSTIC", baseline_mode=ref["mode"], holdout_mode=run["mode"], metrics=metrics)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="action", required=True)
    run = subs.add_parser("measure", help="send a fixed schedule to an existing streaming model service")
    run.add_argument("--endpoint", required=True)
    run.add_argument("--model", required=True)
    run.add_argument("--requests", required=True, type=Path)
    run.add_argument("--mode", choices=("local", "staged", "required"), required=True)
    run.add_argument("--max-inflight", required=True, type=int)
    run.add_argument("--api-key-env")
    run.add_argument("--timeout", type=float, default=120)
    run.add_argument("--output", required=True, type=Path)
    match = subs.add_parser("compare", help="compute per-request service minus replay differences")
    match.add_argument("--client", required=True, type=Path)
    match.add_argument("--replay", required=True, type=Path)
    validation = subs.add_parser("validate-calibration", help="test baseline residuals against an independent service capture")
    for name in ("baseline-client", "baseline-replay", "target-client", "target-replay"):
        validation.add_argument("--"+name, required=True, type=Path)
    args = p.parse_args(argv)
    try:
        if args.action == "measure":
            with args.output.open("x") as out:
                try:
                    result = measure(args)
                except (KeyError, OSError, ValueError, TypeError) as exc:
                    json.dump(dict(status="FAILED", error=str(exc)), out)
                    raise
                json.dump(result, out, allow_nan=False)
                out.write("\n")
            print(json.dumps(result["summary"], allow_nan=False))
            return int(result["summary"]["errors"] > 0)
        if args.action == "compare":
            result = compare(json.loads(args.client.read_text()), json.loads(args.replay.read_text()))
        else:
            result = validate_calibration(*(json.loads(path.read_text()) for path in
                                           (args.baseline_client, args.baseline_replay, args.target_client, args.target_replay)))
        print(json.dumps(result, allow_nan=False))
        return 0
    except (KeyError, OSError, ValueError, TypeError) as exc:
        print(json.dumps(dict(status="FAILED", error=str(exc))), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
