"""SGLang's dynamic HiCache plugin. No built-in registry entry is required."""

import json

import torch
from sglang.srt.mem_cache.hicache_storage import (
    HiCacheStorage,
    PoolHitPolicy,
    PoolName,
    PoolTransferResult,
    l3_page_span,
)

from .framework_pages import HostPages


def _bytes(tensor):
    if tensor.device.type != "cpu" or not tensor.is_contiguous():
        raise ValueError("expected a contiguous CPU page")
    return memoryview(tensor.detach().view(torch.uint8).numpy()).cast("B")


def _copy(target, view):
    data = _bytes(target)
    if data.nbytes != view.nbytes:
        return False
    data[:] = view
    return True


def _page_offsets(pool, indices, count):
    span = l3_page_span(pool)
    if (indices is None or span <= 0 or indices.ndim != 1 or indices.numel() != count * span
            or indices.dtype not in (torch.int32, torch.int64)):
        return None
    limit = getattr(pool, "logical_size", None)
    rows = indices.tolist()
    offsets = rows[::span]
    for i, base in enumerate(offsets):
        if (base < 0 or base % span or (limit is not None and base + span > limit)
                or rows[i * span:(i + 1) * span] != list(range(base, base + span))):
            return None
    return offsets


def _prefixes(present, transfers):
    main = present[PoolName.KV]
    count = main.index(False) if False in main else len(main)
    hits = {PoolName.KV: count} if count else {}
    valid = list(range(1, count + 1))
    for transfer in transfers:
        if not valid:
            break
        available = present[transfer.name]
        if transfer.hit_policy == PoolHitPolicy.ALL_PAGES:
            valid_until = available.index(False, 0, count) if False in available[:count] else count
            valid = [n for n in valid if n <= valid_until]
        else:
            window = max(1, len(transfer.keys or []))
            last_gap = valid_until = 0
            ends = set()
            for n in range(1, count + 1):
                if not available[n - 1]:
                    last_gap = n
                if last_gap <= max(0, n - window):
                    valid_until = n
                    ends.add(n)
            valid = [n for n in valid if n in ends]
        if valid_until:
            hits[transfer.name] = valid_until
    return PoolTransferResult(valid[-1] if valid else 0, hits, valid)


class HiSparseStorage(HiCacheStorage):
    requires_rank_local_backup = True

    def __init__(self, storage_config, kwargs=None):
        c = storage_config
        extra = c.extra_config or {}
        if (c.should_split_heads or c.unified_suffixes is not None or c.unified_pool_plans is not None
                or c.kv_sharded_store or c.unified_chunk_spans is not None):
            raise ValueError("only rank-local whole-page HiCache is supported")
        domain = ("sglang-hicache-v2", c.model_name, c.tp_rank, c.tp_size, c.pp_rank, c.pp_size,
                  c.attn_cp_rank, c.attn_cp_size, c.dcp_rank, c.dcp_size, c.dp_rank,
                  c.logical_page_size, c.is_mla_model, c.is_page_first_layout)
        self.pages = HostPages(extra["store"], extra.get("compatibility_id"), domain)

    def _addresses(self, keys, pool=PoolName.KV):
        return [self.pages.address(json.dumps([pool, key], separators=(",", ":")).encode()) for key in keys]

    def batch_exists(self, keys, extra_info=None):
        refs = self.pages.resolve(self._addresses(keys))
        return refs.index(None) if None in refs else len(refs)

    def exists(self, key):
        return self.batch_exists([key]) == 1

    def batch_exists_v2(self, keys, pool_transfers=None, extra_info=None):
        transfers = pool_transfers or []
        if any(t.hit_policy not in (PoolHitPolicy.ALL_PAGES, PoolHitPolicy.TRAILING_PAGES) for t in transfers):
            raise ValueError("unsupported HiCache pool hit policy")
        pools = dict.fromkeys([PoolName.KV, *(t.name for t in transfers)])
        addresses = [addr for pool in pools for addr in self._addresses(keys, pool)]
        refs = iter(self.pages.resolve(addresses))
        return _prefixes({pool: [next(refs) is not None for _ in keys] for pool in pools}, transfers)

    def get(self, key, target_location=None, target_sizes=None):
        return self.batch_get([key], [target_location])[0]

    def batch_get(self, keys, target_locations=None, target_sizes=None):
        targets = list(target_locations) if target_locations is not None else [None] * len(keys)
        if len(targets) != len(keys):
            raise ValueError("one target per page required")

        def deliver(i, view):
            if targets[i] is None:
                targets[i] = torch.empty(view.nbytes, dtype=torch.uint8, device="cpu")
            return _copy(targets[i], view)

        success = self.pages.read(self._addresses(keys), deliver)
        return [target if ok else None for target, ok in zip(targets, success)]

    def set(self, key, value=None, target_location=None, target_sizes=None):
        return self.batch_set([key], [value])

    def batch_set(self, keys, values=None, target_locations=None, target_sizes=None):
        if values is None or len(values) != len(keys):
            raise ValueError("one source per page required")
        return all(self.pages.write(self._addresses(keys), lambda i: _bytes(values[i].contiguous())))

    def _pool_io(self, name, pool, keys, indices, write):
        offsets = _page_offsets(pool, indices, len(keys))
        if offsets is None or (not write and len(set(offsets)) != len(offsets)):
            return [False] * len(keys)
        addresses = self._addresses(keys, name)
        if write:
            return self.pages.write(addresses, lambda i: _bytes(pool.get_data_page(offsets[i], flat=True).contiguous()))
        scratch = None

        def deliver(i, view):
            nonlocal scratch
            if scratch is None:
                scratch = pool.get_dummy_flat_data_page()
            if not _copy(scratch, view):
                return False
            pool.set_from_flat_data_page(offsets[i], scratch)
            return True

        return self.pages.read(addresses, deliver)

    def batch_get_v1(self, keys, host_indices, extra_info=None):
        return self._pool_io(PoolName.KV, self.mem_pool_host, keys, host_indices, False)

    def batch_set_v1(self, keys, host_indices, extra_info=None):
        return self._pool_io(PoolName.KV, self.mem_pool_host, keys, host_indices, True)

    def _v2(self, transfers, write):
        groups = {}
        for t in transfers:
            if t.hit_policy not in (PoolHitPolicy.ALL_PAGES, PoolHitPolicy.TRAILING_PAGES):
                raise ValueError("unsupported HiCache pool hit policy")
            groups.setdefault(t.name, []).append(t)
        result = {}
        for name, group in groups.items():
            keys = [key for t in group for key in (t.keys or [])]
            indices = [t.host_indices for t in group]
            pool = self.registered_pools[name]
            span = l3_page_span(pool)
            if any(x is None or x.ndim != 1 or x.numel() != len(t.keys or []) * span
                   or x.dtype not in (torch.int32, torch.int64) for t, x in zip(group, indices)):
                result[name] = [False] * len(keys)
                continue
            rows = indices[0] if len(group) == 1 else torch.cat(indices)
            result[name] = self._pool_io(name, pool, keys, rows, write)
        return result

    def batch_get_v2(self, transfers, extra_info=None):
        return self._v2(transfers, False)

    def batch_set_v2(self, transfers, extra_info=None):
        return self._v2(transfers, True)

    def clear(self):
        return False

    def close(self):
        self.pages.close()
