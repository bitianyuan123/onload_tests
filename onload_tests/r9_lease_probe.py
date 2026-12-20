"""CPU-only C4 reads across private scopes, with optional real DataSystem clients."""

import argparse
from collections import Counter
from contextlib import ExitStack
from hashlib import sha256
from inspect import signature
import json
from pathlib import Path
from random import Random
from time import perf_counter_ns, thread_time_ns
from types import SimpleNamespace
from uuid import uuid4

from hisparse_onload import PageTransfer, ReadPolicy, open_store
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.registered_transport import DataSystemPoolEndpoint
from hisparse_onload.testing import load_test_sdk
from .owner_hint_bench import _latency
from .sparse_probe import ProbeError, Unsupported, _verify_mode
from .staged_c4_probe import _C4, _PackedKV
from .staged_c4_sweep import Case, settings


_PAGE = _C4.page_bytes
_GUARD = bytes([0xA5]) * _PAGE
_SIDES = ("staged", "owner")
_POLICIES = ("page", "exact")
_PATTERNS = ("mixed", "repeat", "shift")
_IPC = ("configured", "shared", "exclusive")


def _ipc_reader(node, ipc):
    if ipc == "configured":
        return node
    try:
        from yr.datasystem.kv_client import KVClient
        supported = "enable_exclusive_connection" in signature(KVClient.__init__).parameters
    except (ImportError, TypeError, ValueError) as exc:
        raise Unsupported("IPC option unavailable") from exc
    if not supported:
        raise Unsupported("no exclusive IPC option in this client")
    return dict(node, enable_exclusive_connection=ipc == "exclusive")


def _open(config, side, window, integrity, exact, ipc):
    options = dict(namespace="lease-probe-" + uuid4().hex, window_bytes=window, profile=True,
                   durable=False, packed_intervals=exact, integrity_mode=integrity)
    if config is None:
        if ipc != "configured":
            raise Unsupported("explicit IPC requires a real client")
        return load_test_sdk().HiSparseStore(_PackedKV(), **options)
    if config.get("backend", "datasystem") != "datasystem":
        raise ProbeError("expected a DataSystem configuration")
    for key in ("client_options", "client_options_file", "expected_owner_id"):
        if key in config:
            options[key] = config[key]
    owner = config.get("owner", config["local"])
    local = _ipc_reader(owner if side == "owner" else config["local"], ipc)
    return open_store(dict(options, owner=owner, local=local), host_only=True)


def _plan(pattern, width, step, rows):
    for slot in range(width):
        tail = slot >= width // 2
        swap = pattern == "mixed" and tail and step % 4 >= 2
        index = slot + (width // 2 if swap else 0)
        shift = step if pattern == "shift" else int(swap and step % 4 == 3)
        yield index, (index * 13 + shift) % (65 - rows)


def _expected(pages, plan, rows):
    result = bytearray(_GUARD)
    for slot, (index, row) in enumerate(plan):
        for start, n in ((0, 576), (36864, 8)):
            lo = start + n * row
            n *= rows
            target = start + n * slot
            result[target:target+n] = pages[index][lo:lo+n]
    return result


class _Staged:
    def __init__(self, stack, store, scopes, refs, policy, coalesce_scopes):
        self.tx = PageTransfer(store, read_policy=ReadPolicy(policy), mapped=False, profile=True)
        if self.tx.scoped_reads != coalesce_scopes:
            raise Unsupported("scoped staged reads unavailable")
        stack.callback(self.tx.clear_staged_cache)
        self.transfers = [self.tx.for_store(scope.store) for scope in scopes]
        self.refs = refs

    def gather(self, plan, dst, rows):
        gather_scoped((self.transfers[i], str(i), (self.refs[i], dst, _C4, _C4, [(row + j, slot * rows + j) for j in range(rows)]))
                      for slot, (i, row) in enumerate(plan))

    def stats(self):
        return {k.removeprefix("read_staged_cache_"): v for k, v in self.tx.stats().items()
                if k.startswith("read_staged_cache_")}

    def retire(self):
        for transfer in self.transfers:
            transfer.discard_host_cache()


class _Owner:
    def __init__(self, stack, scopes, refs, policy, integrity, budget, admission_hits, coalesce_scopes):
        self.table = OwnerMetadata()
        stack.callback(self.table.close)
        self.tokens = [self.table.install(str(i), 1, req.store, [ref], is_live={ref}.__contains__)
                       for i, (req, ref) in enumerate(zip(scopes, refs, strict=True))]
        self.endpoint = DataSystemPoolEndpoint({}, resolve_object=self.table, bind_registered_group=None)
        self.identities = [(ref.key, ref.size, ref.digest) for ref in refs]
        self.policy, self.integrity = ReadPolicy(policy), [integrity]
        self.coalesce_scopes = coalesce_scopes
        self.cache = None
        if budget:
            from hisparse_onload.owner_leases import OwnerLeaseCache

            self.cache = OwnerLeaseCache(self.table, budget, reserve_bytes=_PAGE, admission_hits=admission_hits)
            stack.callback(self.cache.close)
        self.counts = Counter()

    def gather(self, plan, dst, rows):
        identities = [self.identities[i] for i, _ in plan]
        ranges = [((576 * row, 576 * rows), (36864 + 8 * row, 8 * rows)) for _, row in plan]
        grant = SimpleNamespace(owner_scopes=[self.tokens[i] for i, _ in plan])
        sources, stats = self.endpoint.acquire_verified_sources(
            identities, owner_grant=grant, source_ranges=ranges, read_policy=self.policy,
            max_source_bytes=len(plan) * _PAGE, integrity=self.integrity, lease_cache=self.cache,
            coalesce_scopes=self.coalesce_scopes)
        with ExitStack() as stack:
            for source in sources:
                stack.callback(source.release)
            if stats["owner_local_metadata_hits"] != len(plan) or stats["owner_resolve_calls"]:
                raise ProbeError("incomplete local authorization")
            self.counts.update(stats)
            for slot, (source, spans) in enumerate(zip(sources, ranges, strict=True)):
                source.check_permit()
                for (start, n), base in zip(spans, (0, 36864)):
                    offset = source.mapping.offset(start, n) if source.mapping is not None else start
                    target = base + n * slot
                    dst[target:target+n] = source._read.view[offset:offset+n]

    def stats(self):
        return self.cache.stats() if self.cache else {}

    def retire(self):
        for token in self.tokens:
            self.table.revoke(token)


def _audit(store, keys, *, live):
    for client in (store._reader, store._writer):
        query = getattr(client, "query_object_sizes", None)
        if not callable(query):
            raise Unsupported("private retirement audit requires size queries")
        for i in range(0, len(keys), 63):
            batch = keys[i:i+63]
            sizes = query(batch)
            ok = min(sizes, default=0) > 0 and all(n == _PAGE for n in sizes[::3]) if live else not any(sizes)
            if len(sizes) != len(batch) or not ok:
                raise ProbeError("unexpected private object visibility")


def _save_trace(folder, trace, report):
    samples = trace.snapshot()
    path = folder / "client.jsonl"
    with path.open("x", encoding="utf-8") as out:
        for sample in samples:
            print(json.dumps(sample, allow_nan=False), file=out)
    report.update(sdk_samples=len(samples), trace_dropped=trace.dropped,
                  sdk_over_3ms=sum(s["wall_ns"] > 3_000_000 for s in samples),
                  client_sha256=sha256(path.read_bytes()).hexdigest())
    if (trace.dropped or not samples or not all(s["ok"] for s in samples)
            or sum(s["keys"] for s in samples) != report["read_native_keys"]
            or sum(s["native_calls"] or 1 for s in samples) != report["read_native_calls"]):
        report.update(status="INCOMPLETE")
    (folder / "summary.json").write_text(json.dumps(report, sort_keys=True, allow_nan=False) + "\n")
    if report["status"] != "VERIFIED":
        raise Unsupported("trace loss or incomplete SDK coverage")


def probe(config=None, *, side="staged", policy="page", cache_pages=0, width=4, steps=12,
          seed=917, pattern="mixed", admission_hits=1, coalesce_scopes=True, ipc="configured",
          diagnose_dir=None, rows=1, range_union=False, trace_step=None):
    if side not in _SIDES or policy not in _POLICIES or pattern not in _PATTERNS or ipc not in _IPC:
        raise ProbeError("unknown side, policy or pattern")
    for value, lo, hi in ((width, 2, 64), (steps, 1, 10000), (seed, 0, 2**63 - 1),
                          (cache_pages, 0, 128), (admission_hits, 1, 2)):
        if type(value) is not int or not lo <= value <= hi:
            raise ProbeError("invalid width, steps, seed, cache budget or admission setting")
    if type(rows) is not int or not 1 <= rows <= 64 // width:
        raise ProbeError("destination rows exceed one C4 page")
    if type(range_union) is not bool or (range_union and
            (side != "staged" or policy != "exact" or admission_hits != 1)):
        raise ProbeError("range union requires first-touch staged exact reads")
    if type(coalesce_scopes) is not bool:
        raise ProbeError("coalesce_scopes must be boolean")
    if width % 2 or cache_pages > 2 * width:
        raise ProbeError("use an even width and at most twice that many cached pages")

    if diagnose_dir is not None:
        if config is None:
            raise Unsupported("per-call tracing requires a DataSystem deployment")
        diagnose_dir = Path(diagnose_dir)
        diagnose_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    budget, window = cache_pages * _PAGE, (2 * width + 1) * _PAGE
    exact = policy == "exact"
    integrity = "standard" if exact else "strict"
    flags = Case(policy, acquire=width, submit=width, integrity=integrity,
                 threshold=admission_hits if budget else 1, budget=budget if exact and not range_union else 0,
                 scoped=coalesce_scopes).settings("cpu")
    flags.update(HISPARSE_PACKED_INTERVALS=str(int(exact)), HISPARSE_STAGED_RANGE_CACHE_BYTES=str(budget if range_union else 0),
                 HISPARSE_STAGED_LEASE_BYTES=str(0 if exact else budget),
                 HISPARSE_STAGED_LEASE_RESERVE_BYTES=str(_PAGE if budget and not exact else 0),
                 HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_CHUNK_INDEX_MAX_BPS="0",
                 HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0",
                 HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_PRIVATE_TAIL_BYTES="0")
    rng = Random(seed)
    pages = [rng.randbytes(_PAGE) for _ in range(width + (width // 2 if pattern == "mixed" else 0))]
    elapsed, cpu, workload, output = [], [], sha256(b"".join(pages)), sha256()
    single, multi, joined = 0, 0, 0
    native, phases = Counter(), {"cold": [], "full_hit": []}
    with settings(flags), ExitStack() as stack:
        store = _open(config, side, window, integrity, exact, ipc)
        _verify_mode(store, exact)
        if store.integrity_mode != integrity or store.window_bytes != window:
            raise ProbeError("unexpected verification policy or SDK window")
        scopes, refs, keys = [], [], []
        for page in pages:
            request = store.private_request()
            stack.callback(request.close)
            scopes.append(request)
            ref = request.put("page", page)
            refs.append(ref)
            keys.extend((ref.key, request.store._key("intent", ref.op_id), request.store._key("receipt", ref.op_id)))
        if len(set(keys)) != len(keys) or not all(store.shares_read_session(req.store) for req in scopes):
            raise ProbeError("expected distinct private objects in one shared window")
        _audit(store, keys, live=True)
        route = (_Owner(stack, scopes, refs, policy, integrity, budget, admission_hits, coalesce_scopes)
                 if side == "owner" else _Staged(stack, store, scopes, refs, policy, coalesce_scopes))
        if rows > 1:
            workload.update(bytes([rows]))
        before = store.profile_snapshot()
        trace = None
        if diagnose_dir is not None:
            from .r9_wait import ClientTrace

            trace = stack.enter_context(ClientTrace(store))
            (diagnose_dir / "ready").touch(exist_ok=False)
        for step in range(steps):
            if trace_step is not None:
                trace_step(step)
            if trace is not None:
                trace.ordinal = step
            plan = tuple(_plan(pattern, width, step, rows))
            dst = bytearray(_GUARD)
            start_cpu = thread_time_ns()
            start = perf_counter_ns()
            route.gather(plan, dst, rows)
            elapsed.append(perf_counter_ns() - start)
            cpu.append(thread_time_ns() - start_cpu)
            if dst != _expected(pages, plan, rows):
                raise ProbeError("C4 value, scale or guard mismatch")
            for pair in plan:
                workload.update(bytes(pair))
            output.update(dst)
            after = store.profile_snapshot()
            delta = {k: after.get(k, 0) - before.get(k, 0)
                     for k in ("read_native_calls", "read_native_keys", "materialized_bytes",
                               "read_native_ns", "read_checksum_ns")}
            before = after
            native.update(delta)
            calls, count = delta["read_native_calls"], delta["read_native_keys"]
            materialized = delta["materialized_bytes"]
            expected = count * (584 * rows if exact else _PAGE)
            if (not 0 <= calls <= count <= width or bool(calls) != bool(count)
                    or (range_union and not (584 * count <= materialized <= expected and materialized % 584 == 0))
                    or (not range_union and materialized != expected)):
                raise ProbeError("inconsistent materialization or unexpected page fallback")
            phases["cold" if count else "full_hit"].append(elapsed[-1])
            single += count == 1
            multi += count > 1
            joined += count > 1 and calls == 1
        if trace_step is not None:
            trace_step(steps)
        stats = route.stats()
        if range_union and budget and (native["materialized_bytes"] != stats.get("cold_bytes", 0)
                or stats.get("hit_bytes", 0) + native["materialized_bytes"] != steps * width * rows * 584):
            raise ProbeError("missing interval coverage or unaccounted cold bytes")
        hits = stats.get("hits", 0)
        cold = single + multi
        split = side == "staged" and not coalesce_scopes
        if (hits + native["read_native_keys"] != width * steps or (budget and (
                stats["batches"] != steps * (width if split else 1)
                or stats["full_hit_batches"] != (hits if split else steps - cold)
                or stats["peak_bytes"] > budget or stats["misses"] != native["read_native_keys"]))):
            raise ProbeError("inconsistent cache, batch or budget accounting")
        if side == "owner":
            for name in ("read_native_calls", "read_native_keys", "materialized_bytes"):
                if route.counts["owner_" + name.removeprefix("read_")] != native[name]:
                    raise ProbeError("owner and SDK counters disagree")
        before_retire = store.window_used
        start = perf_counter_ns()
        route.retire()
        retire_ns = perf_counter_ns() - start
        if store.window_used or route.stats().get("used_bytes", 0):
            raise ProbeError("scope retirement left borrowed bytes")
    _audit(store, keys, live=False)
    if store.window_used or store.peak_window_bytes > window:
        raise ProbeError("undrained or overcommitted SDK window")
    report = dict(status="VERIFIED", side=side, policy=policy, integrity=integrity, pattern=pattern,
                  ipc_requested=ipc, diagnostic=trace is not None,
                  backend="sdk_fixture" if config is None else "datasystem", seed=seed, width=width, steps=steps,
                  coalesce_scopes=coalesce_scopes, cache_lookup_batches=stats.get("batches"),
                  cache_lookup_full_hits=stats.get("full_hit_batches"),
                  evidence="cpu_owner_source_only" if side == "owner" else "cpu_staged_gather_only",
                  workload_sha256=workload.hexdigest(), output_sha256=output.hexdigest(),
                  rows=rows, selected_bytes=steps * width * rows * 584, cache_pages=cache_pages, cache_bytes=budget,
                  page_bytes=_PAGE, packed_intervals=exact, private_scopes=len(scopes),
                  phase_wall_ns={name: _latency(times) for name, times in phases.items() if times},
                  first_batch_ns=elapsed[0], retire_ns=retire_ns,
                  owner_read_groups=route.counts["owner_read_groups"] if side == "owner" else None,
                  owner_local_metadata_hits=route.counts["owner_local_metadata_hits"] if side == "owner" else None,
                  cache_kind=("off" if not budget else "range_union" if range_union else
                              "selection_copy" if side == "staged" and exact else "lease"),
                  partial_hits=stats.get("partial_hits", 0), fill_bytes=stats.get("fill_bytes", 0),
                  assemble_ns=stats.get("assemble_ns", 0),
                  admission_hits=admission_hits if budget else None, cache_peak_bytes=stats.get("peak_bytes", 0),
                  cache_hits=hits, cache_misses=width * steps - hits, cache_evictions=stats.get("evictions", 0),
                  batches=steps, full_hit_batches=steps - cold, cold_batches=cold, multi_scope_cold_batches=multi,
                  single_call_multi_scope_batches=joined, window_bytes=window, peak_window_bytes=store.peak_window_bytes,
                  before_retire_bytes=before_retire, window_used=store.window_used, reclaimed_keys=len(keys),
                  wall_ns=_latency(elapsed), thread_cpu_ns=_latency(cpu), p99_exploratory=steps < 1000, **native)
    if trace is not None:
        _save_trace(diagnose_dir, trace, report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--ipc", choices=_IPC, default="configured", help="override only the active SDK reader")
    parser.add_argument("--diagnose-dir", type=Path,
                        help="record a single real deployment run in a fresh private folder")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--side", choices=_SIDES + ("both",), default="both")
    parser.add_argument("--policy", choices=_POLICIES + ("both",), default="both")
    parser.add_argument("--pattern", choices=_PATTERNS, default="mixed")
    parser.add_argument("--cache-pages", type=int, nargs="+",
                        help="retained byte budget in 37440-byte units, 0 disables retention")
    parser.add_argument("--rows", type=int, default=1, help="consecutive selected rows per private object")
    parser.add_argument("--range-union", action="store_true", help="staged exact only, reuse overlapping selections")
    parser.add_argument("--separate-scopes", dest="coalesce_scopes", action="store_false",
                        help="disable aggregation across private requests sharing a reader")
    for key, default in (("steps", 12), ("seed", 917), ("width", 4), ("admission-hits", 1)):
        parser.add_argument("--" + key, type=int, default=default)
    args = vars(parser.parse_args(argv))
    config, output = args.pop("config"), args.pop("output")
    sides, policies, budgets = args.pop("side"), args.pop("policy"), args.pop("cache_pages")
    if output is not None and output.exists():
        parser.error("choose a new output file")
    sides = _SIDES if sides == "both" else (sides,)
    policies = _POLICIES if policies == "both" else (policies,)
    if args["diagnose_dir"] is not None and (len(sides) != 1 or len(policies) != 1 or len(budgets or ()) != 1):
        parser.error("--diagnose-dir requires one --side, --policy and --cache-pages")
    rows = []
    try:
        config = json.loads(config.read_bytes()) if config else None
        for side in sides:
            for policy in policies:
                for pages in budgets or (0, args["width"]):
                    rows.append(probe(config, side=side, policy=policy, cache_pages=pages, **args))
        if len({(r["workload_sha256"], r["output_sha256"]) for r in rows}) != 1:
            raise ProbeError("input or output mismatch across trials")
        status = 0
    except (NotImplementedError, Unsupported) as exc:
        rows, status = [dict(status="BLOCKED", reason=type(exc).__name__, ipc_requested=args["ipc"])], 77
    except Exception as exc:
        rows, status = [dict(status="FAILED", reason=type(exc).__name__, ipc_requested=args["ipc"])], 1
    text = "".join(json.dumps(row, sort_keys=True, allow_nan=False) + "\n" for row in rows)
    if output:
        with output.open("x", encoding="utf-8") as f:
            f.write(text)
    else:
        print(text, end="")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
