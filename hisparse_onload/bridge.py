import hashlib
import json
import os
from collections import Counter
from copy import copy
from importlib import import_module
from pathlib import Path
from threading import Lock
from time import perf_counter_ns

from .ops import DrainError, _quarantined, gather_rows, write_blocks


def open_store(config, *, require_prefix_candidate=False):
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

    def gather(self, ref, dst_tensor, src_layout, dst_layout, pairs, *, stream=None):
        started = perf_counter_ns() if self.profile else 0
        lease = self.store.acquire_read(ref)
        try:
            acquired = perf_counter_ns() if self.profile else 0
            done = gather_rows(
                lease.view,
                dst_tensor,
                src_layout,
                dst_layout,
                pairs,
                stream=stream,
                mapped=self.mapped,
            )
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
        except DrainError:
            _quarantined.append(lease)
            raise
        except BaseException:
            lease.release()
            raise
        lease.release()
        if self.profile:
            times = {
                "acquire_ns": acquired - started,
                "gather_submit_ns": submitted - acquired,
                "gather_drain_release_ns": perf_counter_ns() - submitted,
            }
            self._record(
                "read",
                started,
                ref.size,
                done.copied_bytes,
                done.path,
                times,
            )

    def gather_batch(self, items, *, stream=None):
        """Gather several refs whose read leases come from one native batch read.

        items: sequence of (ref, dst_tensor, src_layout, dst_layout, pairs).
        Refs are acquired in window-sized chunks so the batched path stays
        within the same read-window budget as the per-object path.
        """
        items = list(items)
        if not items:
            return
        # Use half the window per batch so two concurrent readers can never
        # exhaust it between them; contention beyond that falls back below.
        window = getattr(self.store, "window_bytes", None)
        if window:
            window = window // 2
        for chunk in self._window_chunks(items, window):
            try:
                self._gather_one_batch(chunk, stream=stream)
            except BufferError:
                # Read window is contended; fall back to the per-object path,
                # which acquires leases one page at a time.
                for item in chunk:
                    self.gather(*item, stream=stream)

    @staticmethod
    def _window_chunks(items, window):
        if not window:
            yield items
            return
        chunk = []
        budget = window
        for item in items:
            size = item[0].size
            if chunk and size > budget:
                yield chunk
                chunk = []
                budget = window
            chunk.append(item)
            budget -= size
        if chunk:
            yield chunk

    def _gather_one_batch(self, items, *, stream=None):
        started = perf_counter_ns() if self.profile else 0
        leases = self.store.acquire_reads([item[0] for item in items])
        try:
            acquired = perf_counter_ns() if self.profile else 0
            amortized_acquire = (acquired - started) // len(items)
            for item, lease in zip(items, leases):
                ref, dst, src_layout, dst_layout, pairs = item
                item_started = perf_counter_ns() if self.profile else 0
                done = gather_rows(
                    lease.view,
                    dst,
                    src_layout,
                    dst_layout,
                    pairs,
                    stream=stream,
                    mapped=self.mapped,
                )
                submitted = perf_counter_ns() if self.profile else 0
                done.wait()
                lease.release()
                if self.profile:
                    self._record(
                        "read",
                        item_started,
                        ref.size,
                        done.copied_bytes,
                        done.path,
                        {
                            "acquire_ns": amortized_acquire,
                            "gather_submit_ns": submitted - item_started,
                            "gather_drain_release_ns": perf_counter_ns() - submitted,
                        },
                    )
        except DrainError:
            _quarantined.extend(leases)
            raise
        except BaseException:
            for lease in leases:
                lease.release()
            raise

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
