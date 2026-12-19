"""Request-scoped portable manifests and physical miss plans."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from threading import Lock

from .layout import compile_spans, row_pairs
from .ops import _bytes, _tensor
from .portable import PageSchema


@dataclass(frozen=True, slots=True)
class ReadCapabilities:
    backend: str
    device: str
    route: str
    placement: str
    durable: bool
    intervals: str
    owner_batch_limit: int
    host_fill: str
    window_bytes: int
    version: int = 1


def negotiate(transfer, device, *, require_packed=False, require_direct=False, require_durable=False):
    """Report software capabilities. Device visibility is checked on each actual transfer."""
    store = transfer.store
    if device not in ("cpu", "cuda", "npu"):
        raise ValueError("unknown execution device")
    if any(type(v) is not bool for v in (require_packed, require_direct, require_durable)):
        raise TypeError("requirements must be booleans")
    if not callable(getattr(store, "resolve_snapshot", None)):
        raise NotImplementedError("missing scoped prefix snapshots")
    mode = transfer.rh2d_mode
    if device != "cuda" and mode != "staged":
        raise NotImplementedError("direct destination export is CUDA only")
    if require_direct and (mode != "required" or transfer.allow_required_hits):
        raise NotImplementedError("strict direct mode excludes host fallback and hybrid hits")
    durable = getattr(store, "durable", False) is True
    if require_durable and not durable:
        raise NotImplementedError("volatile store cannot provide persistent pages")
    intervals = "page"
    if mode == "required" and transfer.device_gather_limit:
        intervals = "owner"
    elif transfer.sparse_staged:
        supports = getattr(getattr(store, "_reader", None), "supports_read_intervals", None)
        if callable(supports) and supports() is True and callable(getattr(store, "acquire_sparse_reads", None)):
            intervals = "packed" if getattr(store, "packed_intervals", False) is True else "rounds"
    if require_packed and intervals != "packed":
        raise NotImplementedError("packed reads not negotiated locally")
    backend = getattr(store, "_hisparse_backend", "custom")
    placement = {"datasystem": "fixed-writer", "mooncake": "directory-replica"}.get(backend, "external")
    fill = getattr(store, "_hisparse_host_fill", getattr(transfer.host_cache, "fill_path", "none"))
    return ReadCapabilities(backend, device, mode, placement, durable, intervals, transfer.device_gather_limit,
                            fill, store.window_bytes)


@dataclass(frozen=True, slots=True)
class MissingRows:
    page: int
    role: str
    pairs: object


class AdmittedPrefix:
    def __init__(self, transfer, pages, capabilities):
        self._transfer, self._pages = transfer, pages
        self.capabilities = capabilities
        self._lock = Lock()
        self._active = True

    def __len__(self):
        return len(self._pages)

    def reference(self, page, role):
        with self._lock:
            if not self._active or type(page) is not int or not 0 <= page < len(self):
                raise ValueError("page is not held by this admission")
            return self._pages[page][0][role]

    def _close(self):
        with self._lock:
            self._active = False

    def _prepare(self, misses, destinations):
        items, regions, buffers, groups = [], [], {}, {}
        for entry in misses:
            if (not isinstance(entry, MissingRows) or type(entry.page) is not int
                    or not 0 <= entry.page < len(self) or entry.role not in self._pages[entry.page][0]):
                raise ValueError("miss outside the admitted page or role")
            groups.setdefault((entry.page, entry.role), []).extend(row_pairs(entry.pairs).tolist())
        for (page, role), pairs in groups.items():
            if not pairs:
                continue
            refs, layouts = self._pages[page]
            src, dst = layouts[role]
            pairs = row_pairs(pairs)
            if int(pairs[:, 0].max()) >= src.page_rows:
                raise ValueError("source row crosses an admitted page")
            if role not in buffers:
                target = destinations[role]
                flat = _bytes(target, True)
                device = str(flat.device) if _tensor(flat) else "cpu"
                if device.split(":")[0] != self.capabilities.device:
                    raise ValueError("miss plan destination device changed")
                base = flat.data_ptr() if _tensor(flat) else flat.ctypes.data
                buffers[role] = target, device, base, len(flat)
            target, device, base, size = buffers[role]
            spans = compile_spans(src, dst, pairs, refs[role].size, size)
            regions.extend((device, base + off, base + off + n) for _, off, n in spans.tolist())
            items.append((refs[role], target, src, dst, pairs))
        regions.sort()
        if any(a == b and end > start for (a, _, end), (b, start, _) in zip(regions, regions[1:])):
            raise ValueError("overlapping physical destination slots")
        return items

    def gather(self, misses, destinations, *, stream=None, request_id=None):
        """Only a successful return permits attention to consume this step."""
        with self._lock:
            if not self._active:
                raise RuntimeError("closed or failed admission")
            items = self._prepare(misses, destinations)
            if items:
                try:
                    self._transfer.gather_batch(items, stream=stream, request_id=request_id)
                except BaseException:
                    self._active = False
                    raise


@contextmanager
def admit_prefix(transfer, storage: PageSchema, destination: PageSchema, prefixes, *, device, **requirements):
    """Retain the longest complete prefix for this layer and TP rank once per request."""
    if device not in ("cpu", "cuda"):
        raise NotImplementedError("use AscendPageSource for NPU mapped staging")
    capabilities = negotiate(transfer, device, **requirements)
    if isinstance(prefixes, (str, bytes)):
        raise TypeError("expected cumulative prefix identities in logical page order")
    keys = [storage.page_key(prefix) for prefix in prefixes]
    pages = []
    with ExitStack() as refs:
        if keys:
            snapshot = transfer.store.resolve_snapshot(keys)
            for key in keys:
                if snapshot[key] is None:
                    break
                held = refs.enter_context(snapshot.retain(key))
                pages.append((held, storage.bind_manifest(destination, held)))
        bound = AdmittedPrefix(transfer, pages, capabilities)
        try:
            yield bound
        finally:
            bound._close()
