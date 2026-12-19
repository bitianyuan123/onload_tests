"""Shared host-page I/O for the optional upstream framework plugins."""

from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
from threading import Lock

from .bridge import open_store


class HostPages:
    def __init__(self, config, compatibility_id, domain):
        if not isinstance(compatibility_id, str) or not compatibility_id.strip():
            raise ValueError("provide an explicit model and layout compatibility_id")
        if isinstance(config, str):
            config = json.loads(Path(config).read_bytes())
        if not isinstance(config, dict) or config.get("rh2d_mode", "staged") != "staged":
            raise ValueError("host page plugins only implement staged storage")
        if any(name in config for name in ("host_cache", "rh2d_provider", "rh2d_multirail")):
            raise ValueError("host page plugins do not accept device or hot-cache configuration")
        self._domain = sha256(json.dumps([compatibility_id, domain], separators=(",", ":")).encode())
        self._io = Lock()
        self.store = open_store(config, require_prefix_candidate=True, host_only=True)

    def address(self, key):
        digest = self._domain.copy()
        digest.update(key)
        return digest.hexdigest()

    def resolve(self, addresses):
        if not addresses:
            return []
        manifests = self.store.resolve(addresses)
        if len(manifests) != len(addresses):
            raise RuntimeError("incomplete prefix metadata response")
        return [m["data"] if m is not None and m.keys() == {"data"} else None for m in manifests]

    def _load(self, batch, consume, results):
        try:
            leases = self.store.acquire_reads([ref for ref, _ in batch])
        except KeyError:
            if len(batch) > 1:
                middle = len(batch) // 2
                self._load(batch[:middle], consume, results)
                self._load(batch[middle:], consume, results)
            return
        with ExitStack() as stack:
            for lease in leases:
                stack.callback(lease.release)
            if len(batch) != len(leases):
                raise RuntimeError("incomplete host page batch")
            for (ref, positions), lease in zip(batch, leases):
                if lease.view.nbytes != ref.size:
                    raise ValueError("short host page")
                for i in positions:
                    results[i] = consume(i, lease.view)

    def read(self, addresses, consume):
        results = [False] * len(addresses)
        groups = {}
        for i, address in enumerate(addresses):
            groups.setdefault(address, []).append(i)
        refs = self.resolve(list(groups))
        limit = self.store.window_bytes
        if any(ref is not None and ref.size > limit for ref in refs):
            raise BufferError("host page exceeds the configured store window")
        with self._io:
            pending, size = [], 0
            for positions, ref in zip(groups.values(), refs):
                if ref is None:
                    continue
                if pending and (size + ref.size > limit or len(pending) >= 128):
                    self._load(pending, consume, results)
                    pending, size = [], 0
                pending.append((ref, positions))
                size += ref.size
            if pending:
                self._load(pending, consume, results)
        return results

    def write(self, addresses, produce):
        results = [False] * len(addresses)
        with self._io:
            for start in range(0, len(addresses), 128):
                group = addresses[start:start + 128]
                known = self.resolve(group)
                with ExitStack() as stack:
                    pending = []

                    def items():
                        for i, (addr, ref) in enumerate(zip(group, known), start):
                            page = produce(i)
                            if ref is not None:
                                results[i] = ref.size == page.nbytes and sha256(page).hexdigest() == ref.digest
                                continue
                            candidate = stack.enter_context(self.store.prefix_candidate(addr, roles=("data",)))
                            pending.append((i, candidate))
                            yield candidate.shard_id("data"), page

                    refs = self.store.put_batch(items())
                    for (i, candidate), ref in zip(pending, refs, strict=True):
                        candidate.publish({"data": ref}, required_roles=("data",))
                        results[i] = candidate.matches
        return results

    def close(self):
        with self._io:
            if self.store is not None:
                close = getattr(self.store, "close", None)
                if callable(close):
                    close()
                self.store = None
