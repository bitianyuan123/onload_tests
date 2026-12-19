"""Bounded native Mooncake metadata handles. The native Store owns lease renewal."""

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
from itertools import islice
from time import perf_counter_ns


@dataclass(slots=True, eq=False)
class _Entry:
    keys: tuple
    handle: object


class SnapshotCache:
    def __init__(self, budget, factor, lock, profile):
        if type(factor) is not int or not 1 <= factor <= 256 or (factor > 1 and not budget):
            raise ValueError("Mooncake snapshot_cover_factor needs 1..256 and a positive budget for subset reuse")
        self.budget = budget
        self.used = self.pending = 0
        self._factor = factor
        self._lock = lock
        self._profile = profile
        self._groups = OrderedDict()
        self._members = {}
        self._preparing = {}

    def _cover(self, keys):
        if self._factor == 1:
            return None
        index = self._members
        anchor = min((index.get(key, ()) for key in keys), key=len)
        limit = len(keys) * self._factor
        for entry in islice(reversed(anchor), 8):
            if len(keys) < len(entry.keys) <= limit and all(entry in index[k] for k in keys):
                return entry
        return None

    def _drop(self, entry):
        del self._groups[entry.keys]
        self.used -= len(entry.keys)
        for key in entry.keys:
            members = self._members[key]
            del members[entry]
            if not members:
                del self._members[key]

    def invalidate(self, keys):
        for key in keys:
            for entry in tuple(self._members.get(key, ())):
                self._drop(entry)
                if self._profile is not None:
                    self._profile["mooncake_snapshot_invalidations"] += 1

    def clear(self):
        self._groups.clear()
        self._members.clear()
        self.used = 0

    def get(self, store, keys):
        if not keys or len(keys) > self.budget:
            return None
        stats = self._profile
        with self._lock:
            entry = self._groups.get(keys) or self._cover(keys)
            if entry is not None:
                self._groups.move_to_end(entry.keys)
                if stats is not None:
                    stats["mooncake_snapshot_reuses"] += 1
                    if len(keys) != len(entry.keys):
                        stats["mooncake_snapshot_subset_hits"] += 1
                        stats["mooncake_snapshot_extra_keys"] += len(entry.keys) - len(keys)
                return entry.handle

            flight = self._preparing.get(keys)
            prepare = flight is None
            if prepare:
                if len(keys) + self.pending > self.budget:
                    if stats is not None:
                        stats["mooncake_snapshot_busy_bypass"] += 1
                    return None
                while self.used + self.pending + len(keys) > self.budget:
                    self._drop(next(iter(self._groups.values())))
                    if stats is not None:
                        stats["mooncake_snapshot_evictions"] += 1
                self.pending += len(keys)
                self._preparing[keys] = flight = Future()
            elif stats is not None:
                stats["mooncake_snapshot_joins"] += 1
        if not prepare:
            return flight.result()

        start = perf_counter_ns() if stats is not None else 0
        try:
            handle = store.prepare_get_into_ranges_snapshot(list(keys))
            if handle is None:
                raise RuntimeError("Mooncake returned an empty snapshot handle")
            entry = _Entry(keys, handle)
            with self._lock:
                self.pending -= len(keys)
                del self._preparing[keys]
                self._groups[keys] = entry
                for key in keys:
                    self._members.setdefault(key, {})[entry] = None
                self.used += len(keys)
                if stats is not None:
                    stats["mooncake_snapshot_prepares"] += 1
                    stats["mooncake_snapshot_prepared_keys"] += len(keys)
                    stats["mooncake_snapshot_prepare_ns"] += perf_counter_ns() - start
            flight.set_result(handle)
            return handle
        except BaseException as exc:
            with self._lock:
                if self._preparing.get(keys) is flight:
                    self.pending -= len(keys)
                    del self._preparing[keys]
            flight.set_exception(exc)
            raise
