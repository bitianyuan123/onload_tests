"""Framework-side prefix admission and exact sparse onload for the CPU mock."""

from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from hashlib import sha256
import json
from typing import TypeVar

from .ops import Completion, gather_rows, write_blocks
from .pool import ObjectRef, Pool


SHARDS = ("kv", "indexer")
PADDING = -1


@dataclass(frozen=True)
class CacheFormat:
    tenant: str
    model_revision: str
    mask: str = "causal"
    page_tokens: int = 2
    row_bytes: int = 2

    def page_keys(self, tokens: Sequence[int]) -> list[str]:
        if self.page_tokens <= 0 or self.row_bytes <= 0:
            raise ValueError("invalid page layout")
        # Domain-separate by all semantic/physical choices supported by this mock.
        domain = ["linear-v1", self.tenant, self.model_revision, self.mask,
                  self.page_tokens, self.row_bytes, SHARDS]
        parent = sha256(json.dumps(domain).encode()).digest()
        keys = []
        for start in range(0, len(tokens) - self.page_tokens + 1, self.page_tokens):
            block = tuple(tokens[start:start + self.page_tokens])
            parent = sha256(parent + json.dumps(block).encode()).digest()
            keys.append("p." + parent.hex())
        return keys


@dataclass(frozen=True)
class PageData:
    kv: bytes
    indexer: bytes


def store_shard(pool: Pool, key: str, payload: bytes) -> ObjectRef:
    lease = pool.begin_write(key, len(payload))
    try:
        fence = write_blocks(pool.bind(lease), payload)
        fence.complete()
        return pool.commit(lease, fence)
    except Exception:
        pool.abort(lease)
        raise


T = TypeVar("T")


def _read_page(pool: Pool, ref: ObjectRef, submit: Callable[[memoryview], Completion[T]],
               on_submit: Callable[[], None] | None = None) -> T:
    """Hold one window until the submitted read drains, even on cancellation."""
    pool.prefetch(ref).complete()
    lease = pool.acquire_read(ref)
    fence = None
    try:
        fence = submit(pool.bind(lease))
        if on_submit:
            on_submit()
        return fence.complete()
    finally:
        if fence is None:
            # Bind or submit failed before a reader could access the extent.
            fence = Completion(lambda: None)
        try:
            if not fence.done:
                fence.complete()
        finally:
            pool.release(lease, fence)


@dataclass(frozen=True)
class AdmittedPage:
    kv: ObjectRef
    indexer: bytes


class Request:
    """One request's retained immutable full pages and recovered indexer state."""

    def __init__(self, pool: Pool, request_id: str, tokens: Sequence[int],
                 layout: CacheFormat):
        self.pool = pool
        self.request_id = request_id
        self.tokens = tuple(tokens)
        self.layout = layout
        self.page_keys = layout.page_keys(self.tokens)
        self.pages: list[AdmittedPage] = []
        self.closed = False

    def match_prefix(self) -> int:
        """Return the admitted prefix length in tokens, in strict page order."""
        if self.closed:
            raise RuntimeError("request is closed")
        for key in self.page_keys[len(self.pages):]:
            refs = self.pool.retain(key, SHARDS)
            if refs is None:
                break
            try:
                indexer = _read_page(self.pool, refs["indexer"],
                                     lambda view: Completion(lambda: bytes(view)))
                self.pages.append(AdmittedPage(refs["kv"], indexer))
            except Exception:
                self.pool.drop(key)
                raise
        return len(self.pages) * self.layout.page_tokens

    def prefill_remaining(self, produce: Callable[[int, tuple[int, ...]], PageData]) -> int:
        """Compute and offload each remaining full page, then publish its manifest."""
        if self.closed:
            raise RuntimeError("request is closed")
        start = len(self.pages)
        width = self.layout.page_tokens
        for page in range(start, len(self.page_keys)):
            key = self.page_keys[page]
            data = produce(page, self.tokens[page * width:(page + 1) * width])
            if len(data.kv) != width * self.layout.row_bytes or not data.indexer:
                raise ValueError("incomplete prefill page")
            refs = {}
            for shard, payload in (("kv", data.kv), ("indexer", data.indexer)):
                object_key = f"{key}.{shard}.{sha256(payload).hexdigest()}"
                refs[shard] = store_shard(self.pool, object_key, payload)
            self.pool.publish_manifest(key, refs, SHARDS)
            admitted = self.pool.retain(key, SHARDS)
            if admitted is None:
                raise RuntimeError("published page unavailable")
            self.pages.append(AdmittedPage(admitted["kv"], data.indexer))
        return len(self.pages) - start

    def close(self) -> None:
        for key in self.page_keys[:len(self.pages)]:
            self.pool.drop(key)
        self.pages.clear()
        self.closed = True


class DecodeStep:
    """One cold layer with caller-reserved HBM slots and a readiness barrier."""

    def __init__(self, request: Request, topk: Sequence[int], slots: dict[int, int],
                 hot_slots: int):
        self.request = request
        self.topk = tuple(topk)
        self.slots = dict(slots)
        self.state = "pending"
        self.gathered_bytes = 0
        if request.closed or hot_slots < 0:
            raise ValueError("invalid request or hot buffer")
        valid = {row for row in self.topk if row != PADDING}
        available = len(request.pages) * request.layout.page_tokens
        if any(row < 0 or row >= available for row in valid) or valid != self.slots.keys():
            raise ValueError("every selected row needs one reservation and a backing page")
        if (len(set(self.slots.values())) != len(valid)
                or any(slot < 0 or slot >= hot_slots for slot in self.slots.values())):
            raise ValueError("invalid or conflicting destination slot")
        self.hot = bytearray([0xCC]) * (hot_slots * request.layout.row_bytes)

    def attention_indices(self) -> tuple[int, ...]:
        if self.state != "ready" or self.request.closed:
            raise RuntimeError("selected KV rows are not ready")
        return tuple(self.slots[row] if row != PADDING else PADDING for row in self.topk)

    def attention_rows(self) -> tuple[bytes | None, ...]:
        width = self.request.layout.row_bytes
        return tuple(
            None if slot == PADDING else bytes(self.hot[slot * width:(slot + 1) * width])
            for slot in self.attention_indices()
        )

    def run(self, observe: Callable[[str, int], None] | None = None) -> None:
        """Materialize one source page per wave; observers see actual stage boundaries."""
        if self.request.closed or self.state != "pending":
            raise RuntimeError("step cannot start")
        pool = self.request.pool
        width = self.request.layout.row_bytes
        plan = defaultdict(list)
        for row, slot in self.slots.items():
            page, offset = divmod(row, self.request.layout.page_tokens)
            plan[page].append((offset, slot))
        self.state = "loading"
        try:
            for page in sorted(plan):
                ref = self.request.pages[page].kv
                def submit(view):
                    return gather_rows(view, self.hot, plan[page], width)

                on_submit = (lambda: observe("source_ready", page)) if observe else None
                _read_page(pool, ref, submit, on_submit)
                self.gathered_bytes += len(plan[page]) * width
                if observe:
                    observe("wave_done", page)
            self.state = "ready"
        except Exception:
            self.state = "failed"
            raise
