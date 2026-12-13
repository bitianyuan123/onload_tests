import hashlib
import json
import os
from collections import Counter
from contextlib import ExitStack, nullcontext
from copy import copy
from importlib import import_module
from numbers import Integral
from pathlib import Path
from threading import Lock
from time import perf_counter_ns

from .layout import compile_spans, merge_adjacent_spans
from .ops import DrainedWriteError, DrainError, _quarantined, _tensor, gather_rows, write_blocks
from .providers import open_multirail_provider, resolve_device_read_provider
from .routing import request_scope


class _RH2DUnavailable(NotImplementedError):
    """No device transfer has been submitted."""


def _read_mode(mode):
    if mode not in ("staged", "auto", "required"):
        raise ValueError("rh2d_mode must be staged, auto or required")
    return mode


def _rh2d_destination(tensor, stream):
    if not _tensor(tensor) or not tensor.is_cuda:
        raise _RH2DUnavailable("RH2D requires a CUDA destination")
    import torch

    if (
        tensor.layout != torch.strided
        or not tensor.is_contiguous()
        or tensor.is_conj()
        or tensor.is_neg()
        or tensor.is_quantized
    ):
        raise _RH2DUnavailable("RH2D requires a contiguous physical tensor view")
    if stream is None:
        stream = torch.cuda.current_stream(tensor.device)
    if stream.device != tensor.device:
        raise ValueError("stream belongs to a different device")
    with torch.cuda.stream(stream):
        if torch.cuda.is_current_stream_capturing():
            raise RuntimeError("RH2D requires eager CUDA execution")
    return tensor.detach().view(-1).view(torch.uint8), stream


def _release_device_read(lease, destination, stream):
    try:
        lease.release()
    except BaseException as exc:
        _quarantined.append((lease, destination, stream))
        raise RuntimeError("RH2D lease release was not confirmed") from exc


def open_store(config, *, require_prefix_candidate=False, host_only=False):
    """Open a session; host-only metadata and whole-page clients need no device provider."""
    from yr.datasystem.hisparse import HiSparseStore

    if require_prefix_candidate and not callable(
        getattr(HiSparseStore, "prefix_candidate", None)
    ):
        raise RuntimeError(
            "External prefix caching requires a DataSystem SDK with "
            "HiSparseStore.prefix_candidate. Upgrade the SDK to use prefix sharing."
        )
    options = {}
    mode = _read_mode(config.get("rh2d_mode", "staged"))
    provider = config.get("rh2d_provider")
    if "rh2d_multirail" in config and provider != "multirail":
        raise ValueError("rh2d_multirail settings require rh2d_provider=multirail")
    if host_only:
        mode = "staged"
    if mode != "staged":
        if provider == "multirail" and not callable(getattr(HiSparseStore, "device_read_stats", None)):
            raise RuntimeError("multirail requires a DataSystem SDK with device read plan preflight")
        if callable(getattr(HiSparseStore, "acquire_device_read", None)):
            options["rh2d_mode"] = mode
        elif mode == "required" or provider is not None:
            raise RuntimeError("this DataSystem SDK lacks RH2D read support")
    if "candidate_journal_dir" in config:
        if not callable(getattr(HiSparseStore, "reconcile_journal_offline", None)):
            raise RuntimeError(
                "Upgrade the DataSystem SDK to use candidate_journal_dir."
            )
        options["candidate_journal_dir"] = config["candidate_journal_dir"]
    local = dict(config["local"])
    owner = dict(config.get("owner", local))
    if "client_options_file" in config:
        if "client_options" in config:
            raise ValueError("configure only one client options source")
        common = json.loads(
            Path(config["client_options_file"]).read_text(encoding="utf-8")
        )
    else:
        common = config.get("client_options", {})
    if not isinstance(common, dict):
        raise TypeError("client options must be a JSON object")

    kv = import_module("yr.datasystem.kv_client")
    reader_options = {**common, **local}
    writer_options = {**common, **owner}
    placement = getattr(kv, "DataPlacementPolicy", None)
    if placement is None:
        for params in (reader_options, writer_options):
            if (
                not params.get("host")
                or not params.get("port")
                or params.get("service_discovery") is not None
            ):
                raise ValueError(
                    "This DataSystem SDK requires explicit local and owner worker endpoints"
                )
            params["enable_cross_node_connection"] = False
    else:
        reader_options["enable_local_cache"] = True
        writer_options.update(
            enable_local_cache=False, data_placement_policy=placement.REQUIRED_SAME_NODE
        )

    def connect(params):
        client = kv.KVClient(**params)
        client.init()
        return client

    reader = connect(reader_options)
    if mode == "required" and provider is None and not callable(
        getattr(reader, "acquire_verified_device_read", None)
    ):
        raise RuntimeError("RH2D required: configure rh2d_provider or use a reader with verified device reads")
    writer = connect(writer_options)
    profile = config.get("profile", os.getenv("HISPARSE_PROFILE") == "1")
    if mode != "staged" and provider == "multirail":
        options["device_read_provider"] = open_multirail_provider(
            config.get("rh2d_multirail"), reader, writer, profile=profile
        )
    elif mode != "staged" and provider is not None:
        options["device_read_provider"] = resolve_device_read_provider(
            provider, reader, writer
        )
    store = HiSparseStore(
        reader,
        config["window_bytes"],
        owner_client=writer,
        namespace=config["namespace"],
        durable=config.get("durable", False),
        profile=profile,
        **options,
    )
    if mode == "required" and getattr(store, "rh2d_mode", None) != mode:
        raise RuntimeError("DataSystem SDK did not enable required RH2D reads")
    return store


class PageTransfer:
    def __init__(self, store, *, mapped=None, profile=None):
        self.store = store
        self.rh2d_mode = _read_mode(getattr(store, "rh2d_mode", "staged"))
        self.request_affinity = getattr(store, "supports_request_affinity", False) is True
        self.mapped = (
            os.getenv("HISPARSE_MAP_HOST") == "1" if mapped is None else mapped
        )
        self.profile = (
            os.getenv("HISPARSE_PROFILE") == "1" if profile is None else profile
        )
        self.batch_acquire = os.getenv("HISPARSE_BATCH_ACQUIRE", "1") != "0"
        self._counts = Counter()
        self._lock = Lock()

    def for_store(self, store):
        mode = _read_mode(getattr(store, "rh2d_mode", self.rh2d_mode))
        if self.rh2d_mode != "auto" and mode != self.rh2d_mode:
            raise ValueError(f"{self.rh2d_mode} transfer cannot bind a {mode} store")
        transfer = copy(self)
        transfer.store = store
        transfer.rh2d_mode = mode
        return transfer

    def stats(self):
        with self._lock:
            return dict(self._counts)

    def _record(self, direction, started, bound, copied, path, times):
        with self._lock:
            self._counts[direction + "_pages"] += 1
            self._counts[direction + "_" + path + "_pages"] += 1
            self._counts.update(times)
            self._counts[direction + "_object_bytes"] += bound
            self._counts[direction + "_selected_bytes"] += copied
            self._counts[direction + "_ns"] += perf_counter_ns() - started

    def gather(self, ref, dst_tensor, src_layout, dst_layout, pairs, *, stream=None, request_id=None):
        started = perf_counter_ns() if self.profile else 0
        if self.rh2d_mode != "staged":
            if len(pairs) == 0:
                compile_spans(src_layout, dst_layout, pairs, ref.size, 0)
                return
            try:
                with request_scope(request_id) if request_id is not None and self.request_affinity else nullcontext():
                    self._gather_rh2d(ref, dst_tensor, src_layout, dst_layout, pairs, stream, started)
                return
            except _RH2DUnavailable:
                if self.rh2d_mode == "required":
                    raise
                if self.profile:
                    with self._lock:
                        self._counts["read_rh2d_fallback_pages"] += 1
        lease = self.store.acquire_read(ref)
        acquired = perf_counter_ns() if self.profile else 0
        self._copy_read(lease, (ref, dst_tensor, src_layout, dst_layout, pairs), stream, started, acquired)

    def _copy_read(self, lease, item, stream, started, acquired):
        ref, dst, src_layout, dst_layout, pairs = item
        try:
            done = gather_rows(
                lease.view, dst, src_layout, dst_layout, pairs, stream=stream, mapped=self.mapped
            )
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
        except DrainError:
            _quarantined.append(lease)
            raise
        except BaseException:
            self._release_read(lease)
            raise
        self._release_read(lease)
        if self.profile:
            self._record("read", started, ref.size, done.copied_bytes, done.path, {
                "acquire_ns": acquired - started,
                "gather_submit_ns": submitted - acquired,
                "gather_drain_release_ns": perf_counter_ns() - submitted,
            })

    @staticmethod
    def _release_read(lease):
        try:
            lease.release()
        except BaseException as exc:
            _quarantined.append(lease)
            raise DrainError("source read lease release was not confirmed") from exc

    def gather_batch(self, items, *, stream=None, request_id=None):
        """Copy ordered (reference, destination, source layout, destination layout, pairs) entries."""
        if (
            self.rh2d_mode != "staged"
            or not self.batch_acquire
            or not callable(getattr(self.store, "acquire_reads", None))
        ):
            for item in items:
                self.gather(*item, stream=stream, request_id=request_id)
            return

        for chunk in self._window_chunks(items, self.store.window_bytes):
            self._gather_chunk(chunk, stream, request_id)

    def _gather_chunk(self, items, stream, request_id):
        if len(items) == 1:
            return self.gather(*items[0], stream=stream, request_id=request_id)
        started = perf_counter_ns() if self.profile else 0
        try:
            leases = self.store.acquire_reads([item[0] for item in items])
        except BufferError as exc:
            if getattr(exc, "window_reservation_failed", False) is not True:
                raise
        else:
            acquired = perf_counter_ns() if self.profile else 0
            remaining = iter(leases)
            try:
                if len(leases) != len(items):
                    raise RuntimeError("SDK returned an incomplete batch of read leases")
                for item in items:
                    self._copy_read(next(remaining), item, stream, started, acquired)
                    if self.profile:
                        # Charge the shared acquire once, to the first copy.
                        started = acquired = perf_counter_ns()
            except BaseException:
                with ExitStack() as cleanup:
                    for lease in remaining:
                        cleanup.callback(self._release_read, lease)
                raise
            return

        if self.profile:
            with self._lock:
                self._counts["read_window_splits"] += 1
        mid = len(items) // 2
        self._gather_chunk(items[:mid], stream, request_id)
        self._gather_chunk(items[mid:], stream, request_id)

    @staticmethod
    def _window_chunks(items, window):
        budget = max(1, window // 2)
        chunk, seen, used = [], set(), 0
        for item in items:
            ref = item[0]
            if chunk and ref not in seen and used + ref.size > budget:
                yield chunk
                chunk, seen, used = [], set(), 0
            if ref not in seen:
                used += ref.size
                seen.add(ref)
            chunk.append(item)
        if chunk:
            yield chunk

    def _gather_rh2d(self, ref, tensor, src_layout, dst_layout, pairs, stream, started):
        destination, stream = _rh2d_destination(tensor, stream)
        spans = compile_spans(src_layout, dst_layout, pairs, ref.size, len(destination))
        spans = merge_adjacent_spans(spans)
        spans.setflags(write=False)
        expected = int(spans[:, 2].sum())
        acquire = getattr(self.store, "acquire_device_read", None)
        if not callable(acquire):
            raise _RH2DUnavailable("this store does not support RH2D reads")
        try:
            lease = acquire(ref)
        except NotImplementedError as exc:
            raise _RH2DUnavailable(str(exc)) from exc
        try:
            if callable(getattr(type(lease), "prepare_plan", None)):
                lease.prepare_plan(destination, spans, stream=stream)
            else:
                prepare = getattr(lease, "prepare_destination", None)
                if prepare is not None:
                    prepare(destination, stream=stream)
        except NotImplementedError as exc:
            _release_device_read(lease, destination, stream)
            raise _RH2DUnavailable(str(exc)) from exc
        except BaseException:
            _release_device_read(lease, destination, stream)
            raise
        acquired = perf_counter_ns() if self.profile else 0
        try:
            done = lease.submit_gather(destination, spans, stream=stream)
        except BaseException as exc:
            _quarantined.append((lease, destination, spans, stream))
            raise DrainError("RH2D submission was not confirmed") from exc
        try:
            submitted = perf_counter_ns() if self.profile else 0
            visible = done.wait_visible()
            if (
                not isinstance(visible, Integral)
                or isinstance(visible, bool)
                or not 0 <= visible <= expected
            ):
                raise ValueError("invalid RH2D completion byte count")
        except DrainedWriteError:
            _release_device_read(lease, destination, stream)
            raise
        except BaseException as exc:
            _quarantined.append((lease, destination, spans, stream, done))
            raise DrainError("RH2D transfer did not confirm device visibility") from exc
        _release_device_read(lease, destination, stream)
        if visible != expected:
            raise RuntimeError(
                f"short RH2D transfer: {visible} of {expected} bytes visible"
            )
        if self.profile:
            self._record(
                "read",
                started,
                ref.size,
                expected,
                "rh2d",
                {
                    "read_rh2d_spans": len(spans),
                    "acquire_ns": acquired - started,
                    "gather_submit_ns": submitted - acquired,
                    "gather_drain_release_ns": perf_counter_ns() - submitted,
                },
            )

    def write(
        self,
        op_id,
        src_tensor,
        src_layout,
        dst_layout,
        pairs,
        size,
        *,
        stream=None,
        base_ref=None,
        base_store=None,
    ):
        started = perf_counter_ns() if self.profile else 0
        original = None
        base_read_ns = 0
        if base_store is not None and base_ref is None:
            raise ValueError("base_store requires base_ref")
        if base_ref is not None:
            if base_ref.size != size:
                raise ValueError("copy-on-write page size changed")
            reader = self.store if base_store is None else base_store
            with reader.acquire_read(base_ref) as base:
                original = bytes(base.view)
            if self.profile:
                base_read_ns = perf_counter_ns() - started
        write = self.store.begin_write(op_id, size)
        try:
            if original is not None:
                write.view[:] = original
                del original
            bound = perf_counter_ns() if self.profile else 0
            done = write_blocks(
                src_tensor,
                write.view,
                src_layout,
                dst_layout,
                pairs,
                stream=stream,
                mapped=self.mapped,
            )
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
            drained = perf_counter_ns() if self.profile else 0
            try:
                ref = self.store.commit(write)
            except (RuntimeError, OSError) as commit_error:
                try:
                    receipt = self.store.query_commit(op_id)
                except (RuntimeError, OSError):
                    raise commit_error from None
                if (
                    getattr(receipt, "op_id", None) != op_id
                    or receipt.size != size
                    or receipt.digest != hashlib.sha256(write.view).hexdigest()
                ):
                    raise
                self.store.abort(write)
                ref = receipt
        except DrainError:
            _quarantined.append(write)
            raise
        except BaseException:
            self.store.abort(write)
            raise
        if self.profile:
            times = {
                "write_base_read_bytes": base_ref.size if base_ref is not None else 0,
                "write_base_read_ns": base_read_ns,
                "write_bind_ns": bound - started - base_read_ns,
                "write_submit_ns": submitted - bound,
                "write_drain_ns": drained - submitted,
                "commit_ns": perf_counter_ns() - drained,
            }
            self._record(
                "write",
                started,
                size,
                done.copied_bytes,
                done.path,
                times,
            )
        return ref
