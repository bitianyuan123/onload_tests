import hashlib
import json
import os
from collections import Counter
from contextlib import ExitStack
from copy import copy
from importlib import import_module
from pathlib import Path
from threading import Lock
from time import perf_counter_ns

from .ops import DrainError, _quarantined, gather_rows, write_blocks


def open_store(config, *, require_prefix_candidate=False):
    if config.get("rh2d_mode", "staged") != "staged" or any(k in config for k in ("rh2d_provider", "rh2d_multirail")):
        raise ValueError("This B089 staged bridge supports host onload only; use the RH2D branch for device routes")
    from yr.datasystem.hisparse import HiSparseStore

    if require_prefix_candidate and not callable(
        getattr(HiSparseStore, "prefix_candidate", None)
    ):
        raise RuntimeError(
            "External prefix caching requires a DataSystem SDK with "
            "HiSparseStore.prefix_candidate. Upgrade the SDK to use prefix sharing."
        )
    options = {}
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
    writer = connect(writer_options)
    return HiSparseStore(
        reader,
        config["window_bytes"],
        owner_client=writer,
        namespace=config["namespace"],
        durable=config.get("durable", False),
        profile=config.get("profile", os.getenv("HISPARSE_PROFILE") == "1"),
        **options,
    )


class PageTransfer:
    def __init__(self, store, *, mapped=None, profile=None):
        self.store = store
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
        transfer = copy(self)
        transfer.store = store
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
        if not self.batch_acquire or not callable(getattr(self.store, "acquire_reads", None)):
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
