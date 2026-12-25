"""Persistent receiver-initiated READ over immutable DataSystem grants."""

from collections import Counter, OrderedDict
from contextlib import ExitStack, contextmanager, nullcontext
from threading import Lock, RLock
from time import perf_counter_ns

from . import ops
from .append_log import AppendRange
from .joined_staging import StagedScatter
from .layout import CompactSource, compile_spans
from .routing import request_scope
from .sparse_reads import RangeMap, cold_union


def _identity(ref):
    return ref.key, ref.size, ref.digest


def _target_key(target, stream):
    if ops._tensor(target) and target.is_cuda and target.is_contiguous():
        return target.device, target.data_ptr(), target.nbytes, stream.cuda_stream
    flat = ops._bytes(target, True)
    if ops._tensor(flat):
        return flat.device, flat.data_ptr(), len(flat), stream.cuda_stream
    return "host", flat.ctypes.data, len(flat), None


def _location(target):
    if ops._tensor(target) and target.is_cuda and target.is_contiguous() and not (
            target.is_conj() or target.is_neg() or target.is_quantized):
        return str(target.device), target.data_ptr(), target.nbytes
    buf = ops._bytes(target, True)
    return ((str(buf.device), buf.data_ptr(), len(buf)) if ops._tensor(buf)
            else ("cpu", buf.ctypes.data, len(buf)))


def _compile(items, *, direct, slab=None):
    if slab is not None:
        slab_device, base, size = _location(slab)
    segments, regions, sources, targets = [], [], {}, {}
    selected = 0
    for ref, dst, source, target, pairs in items:
        info = targets.get(id(dst))
        if info is None:
            device, origin, length = _location(dst)
            if slab is not None and (device != slab_device or origin < base or origin + length > base + size):
                raise ValueError("READ destination outside the target slab")
            info = targets[id(dst)] = dst, device, origin, length
        _, device, origin, limit = info
        spans = compile_spans(source, target, pairs, ref.size, limit)
        if not len(spans):
            continue
        runs = spans.tolist()
        parts = sources.setdefault(ref, [])
        for start, to, n in runs:
            regions.append((device, origin + to, origin + to + n))
            parts.append((start, n))
            selected += n
        if slab is not None:
            offset = origin - base
            for run in runs:
                run[1] += offset
            dst = slab
        segments.append((ref, dst, source, target, pairs, runs if direct else spans))
    regions.sort()
    if any(a == b and end > start for (a, _, end), (b, start, _) in zip(regions, regions[1:])):
        raise ValueError("overlapping pull targets")
    return segments, {ref: cold_union(parts) for ref, parts in sources.items()}, selected


class _Lane:
    def __init__(self, name, transport):
        self.name = name
        self.transport = transport
        self.sessions = OrderedDict()
        self.lock = RLock()

    def close(self):
        while self.sessions:
            self._drop(next(iter(self.sessions)))

    def retire(self, refs, region_ids):
        for key, (_, _, _, _, bound) in tuple(self.sessions.items()):
            if region_ids is None or not refs.isdisjoint(bound) or not region_ids.isdisjoint(key[1]):
                self._drop(key)

    def _covering(self, target_key, regions):
        for key in reversed(self.sessions):
            target, bound = key
            if target != target_key or len(bound) < len(regions):
                continue
            slots = {r: i for i, r in enumerate(bound)}
            if all(r in slots for r in regions):
                return key, tuple(slots[r] for r in regions)
        return (target_key, regions), None

    def _drop(self, key):
        session = self.sessions[key][0]
        try:
            session.close()
        except BaseException as exc:
            self.transport._poison()
            raise ops.DrainError("READ binding drain not confirmed") from exc
        del self.sessions[key]

    def read(self, rows, target, stream=None):
        tx = self.transport
        indexed = {}
        for row in rows:
            indexed.setdefault(row[0], []).append(row)
        if getattr(tx, "append_provider", None) is not None:
            for ref in tuple(indexed):
                if not isinstance(ref, AppendRange):
                    continue
                ranges = indexed.pop(ref)
                for i in range(0, len(ranges), 4096):
                    spans = [(0, src, dst, n) for _, src, dst, n in ranges[i:i+4096]]
                    start = perf_counter_ns()
                    result, rails = ref.read(spans, target, kind=self.name, stream=stream)
                    tx._record(self.name, result, perf_counter_ns()-start, rails)
                    tx._add(append_read_calls=1, append_read_bytes=result.nbytes)
                    yield result.nbytes
            if not indexed:
                return
        keys = tuple(indexed)
        target_key = _target_key(target, stream)
        for context in tx.imports.windows(keys):
            with context as view:
                regions = tuple(view.regions)
                key = target_key, tuple(map(id, regions))
                remap = None
                if self.sessions and key not in self.sessions:
                    key, remap = self._covering(*key)
                pair = self.sessions.get(key)
                if pair is None:
                    if len(self.sessions) >= tx.capacity:
                        self._drop(next(iter(self.sessions)))
                    start = perf_counter_ns()
                    session, generation = tx.bind(view, target, kind=self.name, stream=stream)
                    pair = self.sessions[key] = session, generation, target, regions, frozenset(view.refs)
                    tx._add(binds=1, bind_ns=perf_counter_ns() - start)
                else:
                    self.sessions.move_to_end(key)
                    tx._add(bind_hits=1, bind_remaps=int(remap is not None))
                session, generation = pair[:2]
                selected = [row for ref in view.refs for row in indexed[ref]]
                if not selected:
                    raise ValueError("empty imported READ window")
                for i in range(0, len(selected), 4096):
                    block = selected[i:i + 4096]
                    plan = view.spans(block)
                    if remap is not None:
                        # The live window authorizes offsets. Only translate to the bound vector's region order.
                        plan = [(remap[index], src, dst, n) for index, src, dst, n in plan]
                    start = perf_counter_ns()
                    result = session.read(plan, generation=generation, fanout=self.name == "gpu")
                    if (result.nbytes != sum(row[3] for row in block) or not result.wrs
                            or result.wrs != result.completions or sum(result.by_rail.values()) != result.nbytes):
                        raise ops.DrainError("inconsistent READ completion")
                    tx._record(self.name, result, perf_counter_ns() - start, session.rails)
                    yield result.nbytes


class _FillHandle:
    def __init__(self, tx, slab):
        self.tx = tx
        self.slab = slab
        self.used = self.fills = 0

    def fill(self, key, size, digest, offset):
        lane = self.tx.background
        with lane.lock, self.tx._safe():
            ref = self.tx.by_id.get((key, size, digest))
            if ref is None or self.slab is None:
                raise PermissionError("no active background READ grant")
            self.tx._check_versions((ref,))
            if type(offset) is not int or not 0 <= offset <= len(ops._bytes(self.slab, True)) - size:
                raise ValueError("background READ outside host slab")
            count = sum(lane.read([(ref, 0, offset, size)], self.slab))
            self.fills += 1
            self.used += count
            return count

    def stats(self):
        return dict(confirmed_fills=self.fills, confirmed_bytes=self.used, quarantined=self.tx.poisoned)

    def close(self):
        with self.tx.background.lock, self.tx._safe():
            self.tx.background.close()
            self.slab = None


class PullTransport:
    """One trusted owner connection per store. Site callbacks own URMA contexts and GPU mappings."""

    def __init__(self, control, imports, bind, *, staging=None, session_capacity=4, demand_prepare=False):
        if (not callable(bind) or type(session_capacity) is not int or not 1 <= session_capacity <= 64
                or type(demand_prepare) is not bool):
            raise ValueError("invalid READ settings")
        if staging is not None:
            if ops._tensor(staging):
                import torch
                if (staging.device.type != "cpu" or staging.dtype != torch.uint8 or staging.ndim != 1
                        or not staging.is_contiguous() or not staging.is_pinned()):
                    raise ValueError("expected a contiguous pinned CPU byte vector")
            else:
                staging = ops._bytes(staging, True)
            if not len(staging):
                raise ValueError("empty staging slab")
        self.control, self.imports, self.bind = control, imports, bind
        self.staging = staging
        self._scatter = StagedScatter() if staging is not None else None
        self._row_slab = None
        self.capacity = session_capacity
        self.demand_prepare = demand_prepare
        self.foreground = _Lane("staged" if staging is not None else "gpu", self)
        self.background = _Lane("fill", self)
        self.by_id, self._versions, self._auto = {}, {}, set()
        self._scope_refs = {}
        from .ds_direct import DirectControl
        self._scoped_admission = isinstance(control, DirectControl)
        self._pins = {} if self._scoped_admission or callable(getattr(type(control), "prepare_private", None)) else None
        self._users, self._counts = Counter(), Counter()
        self._lock, self._control = Lock(), Lock()
        self._admission_executor = self._admission_job = None
        self.poisoned = self.closed = False

    def _add(self, **values):
        with self._lock:
            self._counts.update(values)

    def _record(self, name, result, ns, rails):
        fields = dict(bytes=result.nbytes, wrs=result.wrs, sges=result.sges, posts=result.posts,
                      completions=result.completions, transfer_ns=ns, batches=1,
                      wr_plan_ns=getattr(result, "plan_ns", 0),
                      native_plans=int(getattr(result, "native_plan", False)),
                      thread_issues=int(getattr(result, "thread_issue", False)),
                      native_issues=int(getattr(result, "native_issue", False)))
        if getattr(result, "inferred_cqes", 0):
            fields.update(inferred_cqes=result.inferred_cqes, inferred_bytes=result.inferred_bytes)
        if getattr(result, "timing", None):
            fields.update(result.timing)
        fields.update({f"rail_{i}_bytes": result.by_rail.get(rail, 0) for i, rail in enumerate(rails)})
        self._add(**{name + "_" + k: v for k, v in fields.items()})

    def stats(self):
        with self._lock:
            snapshot = {"pull_" + k: v for k, v in self._counts.items()}
        bar1_stats = getattr(self.bind, "bar1_stats", None)
        if callable(bar1_stats):
            snapshot.update(bar1_stats())
        if callable(getattr(type(self.control), "direct_stats", None)):
            snapshot.update(self.control.direct_stats())
        return snapshot

    def _poison(self):
        if not self.poisoned:
            self.poisoned = True
            ops._quarantined.append(self)

    @contextmanager
    def _safe(self):
        if self.poisoned:
            raise ops.DrainError("READ transport quarantined")
        if self.closed:
            raise RuntimeError("closed READ transport")
        try:
            yield
            if self.poisoned:
                raise ops.DrainError("concurrent READ quarantine")
        except ops.DrainError:
            self._poison()
            raise

    def register_host_cache(self, slab):
        return _FillHandle(self, slab)

    def _check_versions(self, refs, scope=None):
        for ref in refs:
            try:
                owner, version = self._versions[ref]
            except KeyError:
                raise PermissionError("READ source was not prepared at admission") from None
            if (scope is not None and scope is not owner) or version != owner.cached_read_version(ref):
                raise PermissionError("stale or foreign READ grant")

    @contextmanager
    def _guards(self, store, refs):
        if self._pins is not None:
            # Private grants protect the A-side object through B's retirement acknowledgement.
            yield
            return
        held = ExitStack()
        try:
            for ref in refs:
                held.callback(store.acquire_cached_read_guard(ref).release)
            yield
        except ops.DrainError:
            ops._quarantined.append((self, held.pop_all()))
            raise
        finally:
            held.close()

    def bind_row_slab(self, slab):
        with self.foreground.lock, self.background.lock, self._safe():
            if self._row_slab is not None:
                raise BufferError("only one row directory may own a READ slab")
            if self.staging is not None and self.staging is not slab:
                raise PermissionError("unexpected READ slab")
            self._row_check = getattr(self.bind, "check_live", None) or getattr(self.control, "check_live", None)
            if not callable(self._row_check):
                raise ValueError("row READ requires a local connection check on every hit")
            self._row_check()
            self._row_slab = slab

    def validate_rows(self, pages):
        with self._safe():
            self._row_check()
            for page in pages:
                scope, version = self._versions.get(page.ref, (None, None))
                if scope is not page.scope or version != page.version:
                    raise PermissionError("inactive or stale row grant")

    def read_rows(self, slab, parts, *, background=False, request_id=None):
        lane = self.background if background else self.foreground
        if slab is not self._row_slab or background != (self.staging is None):
            raise PermissionError("row READ requires its own registered slab and lane")
        refs = tuple(dict.fromkeys(r[0] for r in parts))
        with lane.lock, self._safe(), (request_scope(request_id) if request_id is not None else nullcontext()):
            self._check_versions(refs)
            count = sum(lane.read(parts, slab))
            if count != sum(r[3] for r in parts):
                raise ops.DrainError("short row READ")
            self._check_versions(refs)

    def _install(self, store, fresh, *, owners=None, origin=None, batch_size=None):
        if not fresh:
            return
        if origin not in (None, "history", "write"):
            raise ValueError("unknown READ preparation phase")
        identities = {_identity(r): r for r in fresh}
        if any(ref.durable or key in self.by_id for key, ref in identities.items()):
            raise PermissionError("invalid or conflicting READ identity")
        if len(identities) != len(fresh):
            raise PermissionError("ambiguous READ identity")
        started = perf_counter_ns()
        versions, pins = {}, {}
        try:
            for ref in fresh:
                scope = store if owners is None else owners[ref]
                if self._pins is not None:
                    if not self._scoped_admission and not hasattr(scope, "_source_scope"):
                        raise PermissionError("private READ needs a request scope")
                    pins[ref] = scope.acquire_cached_read_guard(ref)
                versions[ref] = scope, scope.cached_read_version(ref)
        except BaseException:
            for guard in pins.values():
                guard.release()
            raise
        if pins:
            self._pins.update(pins)
        manifest, imported = None, False
        try:
            posted = perf_counter_ns()
            if self._scoped_admission:
                manifest = self.control.prepare_scoped(((versions[r][0], r) for r in fresh), batch_size=batch_size)
            elif self._pins is not None:
                manifest = self.control.prepare_private([(versions[r][0], r) for r in fresh])
            else:
                manifest = self.control.prepare(fresh)
            received = perf_counter_ns()
            self.imports.install(manifest, fresh)
            imported = True
            installed = perf_counter_ns()
            with self.foreground.lock, self.background.lock:
                self._versions.update(versions)
                self.by_id.update(identities)
                for ref, (scope, _) in versions.items():
                    self._scope_refs.setdefault(id(scope), {})[ref] = None
        except BaseException as error:
            if self._scoped_admission and not imported and not isinstance(error, ops.DrainError):
                try:
                    self.control.cancel_prepare(manifest)
                    for ref in pins:
                        self._pins.pop(ref).release()
                except BaseException as exc:
                    self._poison()
                    raise ops.DrainError("READ admission rollback unconfirmed") from exc
                raise
            self._poison()
            raise ops.DrainError("READ prepare failed, reconcile remote tickets before reuse") from error
        now = perf_counter_ns()
        elapsed = now - started
        with self._lock:
            counts = self._counts
            counts.update(prepare_calls=1, prepared_objects=len(fresh), prepare_ns=elapsed,
                          prepare_rpc_ns=received - posted, import_ns=installed - received,
                          prepare_publish_ns=now - installed)
            counts["live_objects"] = len(self._versions)
            counts["peak_objects"] = max(counts["peak_objects"], len(self._versions))
            if origin:
                counts[origin + "_prepare_calls"] += 1
                counts[origin + "_prepared_objects"] += len(fresh)
                counts[origin + "_prepare_ns"] += elapsed

    def prepare(self, store, refs, *, origin=None):
        refs = tuple(dict.fromkeys(refs))
        with self._control, self._safe(), self._guards(store, refs):
            self._check_versions((r for r in refs if r in self._versions), store)
            fresh = [r for r in refs if r not in self._versions]
            if fresh:
                self._install(store, fresh, origin=origin)
                self._auto.update(fresh)

    def prepare_scoped(self, items, *, origin=None):
        """Admit newly committed pages together, retaining each private scope's own read guard."""
        self._admit_scoped(items, origin, retained=False)

    def retain_scoped(self, items):
        """One admission for the local request table with independently held scopes."""
        return self._admit_scoped(items, "history", retained=True)

    def _admit_scoped(self, items, origin, retained):
        owners, groups = {}, {}
        for store, ref in items:
            if ref in owners:
                raise ValueError("duplicate READ admission")
            groups.setdefault(id(store), (store, []))[1].append(ref)
            owners[ref] = store
        with self._control, self._safe(), ExitStack() as guards:
            for store, refs in groups.values():
                guards.enter_context(self._guards(store, refs))
            fresh = []
            for ref, scope in owners.items():
                if ref in self._versions:
                    self._check_versions((ref,), scope)
                else:
                    fresh.append(ref)
            if fresh:
                self._install(None, fresh, owners=owners, origin=origin)
            if retained:
                return self._retain_live(tuple(owners))
            self._auto.update(fresh)

    def submit_admission(self, callback):
        from concurrent.futures import ThreadPoolExecutor
        with self._control, self._safe():
            if self._admission_job is not None and not self._admission_job.done():
                return None
            if self._admission_executor is None:
                self._admission_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="pd-read")
            self._admission_job = self._admission_executor.submit(callback)
            return self._admission_job

    def hold_admission(self, owners, refs, batch_size, *, preflight=False):
        with self._control, self._safe():
            if preflight:
                new = tuple(r for r in owners if r not in self._versions)
                if new:
                    self.imports.preflight(new)
            fresh = []
            for ref in refs:
                if ref in self._versions:
                    self._check_versions((ref,), owners[ref])
                else:
                    fresh.append(ref)
            if fresh:
                self._install(None, fresh, owners=owners, origin="history", batch_size=batch_size)
            self._users.update(refs)
            self._add(pd_chunks=1, pd_reused_refs=len(refs) - len(fresh))

    def split_admission(self, groups, extra):
        with self._control, self._safe():
            drops = [self._release_callback(group) for group in groups]
            self._users.update(extra)
            return drops

    def drop_admission(self, refs):
        self._release_callback(refs)()

    def discard_scoped(self, owners):
        with self._control, self._safe():
            refs = []
            for ref, scope in owners.items():
                if ref in self._versions:
                    if ref not in self._auto or self._users[ref]:
                        raise BufferError("cannot retire a shared READ grant")
                    self._check_versions((ref,), scope)
                    refs.append(ref)
            self._retire(refs)

    def retain(self, store, refs):
        refs = tuple(dict.fromkeys(refs))
        with self._control, self._safe(), self._guards(store, refs):
            self._check_versions((r for r in refs if r in self._versions), store)
            fresh = [r for r in refs if r not in self._versions]
            if fresh:
                self._install(store, fresh)
            return self._retain_live(refs)

    def _retain_live(self, refs):
        self._users.update(refs)
        return self._release_callback(refs)

    def _release_callback(self, refs):
        def release():
            nonlocal refs
            with self._control, self._safe():
                last = [r for r in refs if self._users[r] == 1 and r not in self._auto]
                self._retire(last)
                self._users.subtract(refs)
                for r in refs:
                    if not self._users[r]:
                        del self._users[r]
                refs = ()
        return release

    def _retire(self, refs):
        if not refs:
            return
        started = perf_counter_ns()
        try:
            with self.foreground.lock, self.background.lock:
                retiring = set(refs)
                if self.background.sessions or self.foreground.sessions:
                    bindings = getattr(self.imports, "bindings", None)
                    region_ids = {id(b.region) for b in bindings(refs)} if callable(bindings) else None
                    self.background.retire(retiring, region_ids)
                    self.foreground.retire(retiring, region_ids)
                tickets = self.imports.retire(refs)
                for ref in refs:
                    self._auto.discard(ref)
                    scope_key = id(self._versions[ref][0])
                    selected = self._scope_refs[scope_key]
                    del selected[ref], self.by_id[_identity(ref)], self._versions[ref]
                    if not selected:
                        del self._scope_refs[scope_key]
            posted = perf_counter_ns()
            self.control.retire(tickets)
            if self._pins is not None:
                for ref in refs:
                    self._pins.pop(ref).release()
        except BaseException as exc:
            self._poison()
            raise ops.DrainError("READ retirement unconfirmed") from exc
        now = perf_counter_ns()
        with self._lock:
            self._counts.update(retire_calls=1, retired_objects=len(refs), retire_ns=now - started,
                                retire_rpc_ns=now - posted)
            self._counts["live_objects"] = len(self._versions)

    def discard(self, scope, ref=None):
        with self._control, self._safe():
            refs = self._scope_refs.get(id(scope), ())
            matching = list(refs) if ref is None else ([ref] if ref in refs else [])
            if any(self._users[r] for r in matching):
                raise BufferError("cannot retire a shared READ grant")
            self._retire(matching)

    def close(self):
        if self.closed:
            return
        with self._control, self._safe():
            if self._users:
                raise BufferError("READ admissions still live")
            if self._admission_executor is not None:
                self._admission_executor.shutdown(wait=True)
                self._admission_executor = self._admission_job = None
            self._retire(list(self._auto))
            with self.foreground.lock, self.background.lock:
                self.foreground.close()
                self.background.close()
                try:
                    if callable(getattr(self.bind, "close", None)):
                        self.bind.close()
                    self.imports.close()
                    self.control.close()
                    self._row_slab = self.staging = self._scatter = None
                except BaseException as exc:
                    self._poison()
                    raise ops.DrainError("READ teardown unconfirmed") from exc
                self.closed = True

    def gather(self, transfer, items, stream, request_id):
        started = perf_counter_ns()
        segments, union, selected = _compile(items, direct=self.staging is None)
        if not segments:
            return
        unique = sum(n for ranges in union.values() for _, n in ranges)
        prepared = perf_counter_ns()
        control = self._control if self.demand_prepare else nullcontext()
        with control, self.foreground.lock, self._safe(), self._guards(transfer.store, union), (
                request_scope(request_id) if request_id is not None else nullcontext()):
            missing = [r for r in union if r not in self._versions] if self.demand_prepare else None
            if missing:
                self._install(transfer.store, missing)
                self._auto.update(missing)
                self._add(demand_prepare_calls=1)
            self._check_versions(union, transfer.store)
            checked = perf_counter_ns()
            if self.staging is None:
                count, extra = self._direct(segments, stream)
                expected, path = selected, "rh2d"
            else:
                count, extra = self._staged(segments, union, unique, stream)
                expected, path = unique, "pull_staged"
            if count != expected:
                raise ops.DrainError("incomplete imported READ windows")
            self._check_versions(union, transfer.store)
            self._add(selected_bytes=selected, unique_bytes=unique, plan_ns=prepared - started,
                      lookup_and_queue_ns=checked - prepared, calls=1)
            if transfer.profile:
                extra[f"read_{path}_selected_bytes"] = selected
                transfer._record("read", started, sum(row[0].size for row in segments), selected,
                                 path, extra, pages=len(segments))

    def gather_scoped(self, transfer, reads, slab, stream):
        """Join one layer while retaining separate per-scope grants and completion checks."""
        direct = self.staging is None
        mode = "required" if direct else "staged"
        if (self.demand_prepare or (direct and slab is None) or transfer.pull is not self
                or not transfer.pull_foreground or transfer.rh2d_mode != mode):
            raise ValueError("batched READ requires prepared sources and a matching target")
        started = perf_counter_ns()
        items, owners = [], {}
        for scoped, _, item in reads:
            if (scoped.pull is not self or scoped._lock is not transfer._lock or not scoped.pull_foreground
                    or scoped.rh2d_mode != mode or owners.setdefault(item[0], scoped.store) is not scoped.store):
                raise PermissionError("mixed READ session or foreign scope")
            items.append(item)
        native = self._scatter.prepare(items, slab, len(self.staging), _location) if not direct else None
        if native is None:
            segments, union, selected = _compile(items, direct=True, slab=slab)
            if not segments:
                return
            unique = sum(n for ranges in union.values() for _, n in ranges)
            packed = None
        else:
            segments, union, selected, unique, packed = native
        planned = perf_counter_ns()
        with self.foreground.lock, self._safe(), ExitStack() as guards:
            scopes = {}
            private = []
            for ref in union:
                refs = scopes.setdefault(owners[ref], [])
                if isinstance(ref, AppendRange):
                    ref.check_owner(owners[ref], self)
                    private.append(ref)
                else:
                    refs.append(ref)
            for scope, refs in scopes.items():
                if not refs:
                    continue
                guards.enter_context(self._guards(scope, refs))
                if any(r not in self._versions for r in refs):
                    raise PermissionError("READ source was not prepared at admission")
                self._check_versions(refs, scope)
            checked = perf_counter_ns()
            if direct:
                count, extra = self._direct(segments, stream)
                if count != selected:
                    raise ops.DrainError("short batched GPU READ")
                path = "rh2d"
            else:
                if self._row_slab is not None:
                    raise BufferError("row slots cannot also be used as transient staging")
                stats = self._scatter.run(self.foreground, self.staging, segments, union, stream, packed)
                if stats["joined_staged_bytes"] != unique:
                    raise ops.DrainError("incomplete staged batch")
                self._add(**stats)
                path, extra = "pull_staged", dict(pull_copy_ns=stats["joined_copy_ns"])
            for ref in private:
                ref.check_owner(owners[ref], self)
            for scope, refs in scopes.items():
                self._check_versions(refs, scope)
            self._add(selected_bytes=selected, unique_bytes=unique, plan_ns=planned - started,
                      lookup_and_queue_ns=checked - planned, calls=1, joined_calls=1, joined_scopes=len(scopes))
            if transfer.profile:
                extra[f"read_{path}_selected_bytes"] = selected
                if private:
                    bound = sum(row[0].size for row in segments if not isinstance(row[0], AppendRange))
                    if packed is None:
                        bound += sum(n for ref in private for _, n in union[ref])
                    else:
                        bound += sum(n for ref, _, _, n in packed[1] if isinstance(ref, AppendRange))
                else:
                    bound = sum(row[0].size for row in segments)
                transfer._record("read", started, bound, selected, path, extra, pages=len(segments))

    def _direct(self, segments, stream):
        from .bridge import _rh2d_destination

        groups = {}
        for ref, dst, _, _, _, spans in segments:
            if id(dst) not in groups:
                target, device_stream = _rh2d_destination(dst, stream)
                groups[id(dst)] = target, device_stream, []
            groups[id(dst)][2].extend((ref, src, to, n) for src, to, n in spans)
        return sum(n for target, cuda, rows in groups.values()
                   for n in self.foreground.read(rows, target, cuda)), {}

    def _staged(self, segments, union, unique, stream):
        if self._row_slab is not None:
            raise BufferError("row slots cannot also be used as transient staging")
        slab = self.staging
        if unique > len(ops._bytes(slab, True)):
            raise BufferError("exact READ batch exceeds staging slab")
        cuda = ops._tensor(segments[0][1]) and segments[0][1].is_cuda
        if any(bool(ops._tensor(dst) and dst.is_cuda) != cuda for _, dst, *_ in segments):
            raise ValueError("mixed READ destinations")
        if cuda and (not ops._tensor(slab) or not slab.is_pinned() or slab.is_cuda):
            raise ValueError("GPU staging needs a pinned CPU slab")
        base, mapped, requests = 0, {}, []
        for ref, ranges in union.items():
            size = sum(n for _, n in ranges)
            mapped[ref] = slab[base:base + size], RangeMap(ranges, size, ref.size)
            for start, n in ranges:
                requests.append((ref, start, base, n))
                base += n
        copies = []
        for ref, dst, src, target, pairs, spans in segments:
            view, mapping = mapped[ref]
            compact = CompactSource(src, mapping)
            compact._bind(target, pairs, len(ops._bytes(dst, True)), spans)
            copies.append((view, dst, compact, target, pairs))
        count = sum(self.foreground.read(requests, slab))
        if count != unique:
            raise ops.DrainError("short staging READ")
        before = perf_counter_ns()
        if cuda:
            done = ops.gather_cached_batch(copies, stream=stream)
            done.wait()
            extra = getattr(done, "mapped_stats", {})
        else:
            for item in copies:
                ops.gather_rows(*item, stream=stream).wait()
            extra = {}
        return count, dict(extra, pull_copy_ns=perf_counter_ns() - before)
