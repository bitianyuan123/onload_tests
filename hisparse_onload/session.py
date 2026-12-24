"""Request-scoped portable manifests and physical miss plans."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from threading import Lock
from types import MappingProxyType

from .layout import _small_pairs, compile_spans, row_pairs
from .prefix_snapshot import retain_resolved
from .ops import DrainError, _bytes, _tensor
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
    read_authority: str = "backend"
    preauthorize: bool = False


def negotiate(transfer, device, *, require_packed=False, require_direct=False, require_durable=False,
              require_worker_read=False, require_client_read=False):
    """Report software capabilities. Device visibility is checked on each actual transfer."""
    store = transfer.store
    if device not in ("cpu", "cuda", "npu"):
        raise ValueError("unknown execution device")
    if any(type(v) is not bool for v in (require_packed, require_direct, require_durable, require_worker_read, require_client_read)):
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
    if getattr(transfer, "pull_foreground", False) is True:
        intervals = "pull"
    elif mode == "required" and transfer.device_gather_limit:
        intervals = "owner"
    elif transfer.sparse_staged:
        supports = getattr(store, "supports_read_intervals", None)
        if supports is None:
            supports = getattr(getattr(store, "_reader", None), "supports_read_intervals", None)
        if (callable(supports) and supports() is True and callable(getattr(store, "acquire_sparse_reads", None))
                and callable(getattr(store, "sparse_read_granularity", None))):
            intervals = "packed" if getattr(store, "packed_intervals", False) is True else "rounds"
    if require_packed and intervals != "packed":
        raise NotImplementedError("packed reads not negotiated locally")
    backend = getattr(store, "_hisparse_backend", "custom")
    authority = "backend"
    if getattr(transfer, "worker_read", False) is True:
        if backend != "datasystem" or mode != "staged" or durable or getattr(transfer, "pull", None) is not None:
            raise ValueError("Worker READ cannot share an external read authority")
        authority = "datasystem-worker"
    elif mode != "staged" or getattr(transfer, "pull", None) is not None:
        from .ds_direct import DirectControl

        control = getattr(getattr(transfer, "pull", None), "control", None)
        authority = "datasystem-client" if isinstance(control, DirectControl) else "provider"
        if authority == "datasystem-client" and (backend != "datasystem" or durable or intervals != "pull"):
            raise ValueError("invalid DataSystem client READ route")
    if require_client_read and authority != "datasystem-client":
        raise NotImplementedError("native client READ not selected")
    if require_worker_read and authority != "datasystem-worker":
        raise NotImplementedError("native Worker READ not selected")
    placement = {"datasystem": "fixed-writer", "mooncake": "directory-replica"}.get(backend, "external")
    fill = getattr(store, "_hisparse_host_fill", getattr(transfer.host_cache, "fill_path", "none"))
    if getattr(transfer, "row_cache", None) is not None:
        fill = "rows"
    return ReadCapabilities(backend, device, mode, placement, durable, intervals, transfer.device_gather_limit,
                            fill, store.window_bytes, read_authority=authority,
                            preauthorize=authority == "datasystem-client" or
                            (authority == "datasystem-worker" and store.worker_preauthorize))


@dataclass(frozen=True, slots=True)
class MissingRows:
    page: int
    role: str
    pairs: object


class AdmittedPrefix:
    def __init__(self, transfer, pages, capabilities, prepared_keys):
        self.prepared_keys = prepared_keys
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
            small = _small_pairs(entry.pairs)
            groups.setdefault((entry.page, entry.role), []).extend(
                map(tuple, small) if small is not None else row_pairs(entry.pairs).tolist()
            )
        for (page, role), pairs in groups.items():
            if not pairs:
                continue
            refs, layouts = self._pages[page]
            src, dst = layouts[role]
            if len(pairs) > 4:
                pairs = row_pairs(pairs)
                last = int(pairs[:, 0].max())
            else:
                last = max(s for s, _ in pairs)
            if last >= src.page_rows:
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

    def _row_items(self, misses, destinations):
        groups, targets = {}, {}
        for entry in misses:
            if (not isinstance(entry, MissingRows) or type(entry.page) is not int
                    or not 0 <= entry.page < len(self) or entry.role not in self._pages[entry.page][0]):
                raise ValueError("miss outside the admitted page or role")
            key = entry.page, entry.role
            pairs = entry.pairs
            if key in groups:
                pairs = row_pairs(groups[key]).tolist() + row_pairs(pairs).tolist()
            groups[key] = pairs
        for (page, role), pairs in groups.items():
            if not len(pairs):
                row_pairs(pairs)
                continue
            if role not in targets:
                target = destinations[role]
                device = target.device.type if _tensor(target) else "cpu"
                if device != self.capabilities.device:
                    raise ValueError("miss plan destination device changed")
                targets[role] = target
            refs, layouts = self._pages[page]
            src, dst = layouts[role]
            yield refs[role], targets[role], src, dst, pairs

    def gather(self, misses, destinations, *, stream=None, request_id=None):
        """Only a successful return permits attention to consume this step."""
        with self._lock:
            if not self._active:
                raise RuntimeError("closed or failed admission")
            cache = getattr(self._transfer, "row_cache", None)
            if cache is not None and cache.engine is not None:
                items = self._row_items(misses, destinations)
                dispatched = False
                try:
                    with cache._prepared(self._transfer, items, stream, request_id) as dispatch:
                        dispatched = True
                        return dispatch()
                except BaseException as exc:
                    if dispatched or isinstance(exc, (DrainError, PermissionError, RuntimeError)):
                        self._active = False
                    raise
            items = self._prepare(misses, destinations)
            if items:
                try:
                    self._transfer.gather_batch(items, stream=stream, request_id=request_id)
                except BaseException:
                    self._active = False
                    raise


@contextmanager
def admit_prefix(transfer, storage: PageSchema, destination: PageSchema, prefixes, *, device,
                 group_refs=True, warm_ranges=False, **requirements):
    """Retain the longest complete prefix for this layer and TP rank once per request."""
    with admit_layers(transfer, [(storage, destination)], prefixes, device=device, group_refs=group_refs,
                      warm_ranges=warm_ranges, **requirements) as layers:
        yield layers[storage.layer]


def _retain_layers(holds, store, schemas, prefixes, *, grouped, require_all=False):
    if isinstance(prefixes, (str, bytes)):
        raise TypeError("expected cumulative prefix identities in logical page order")
    prefixes = tuple(prefixes)
    if not schemas or len({s.layer for s in schemas}) != len(schemas):
        raise ValueError("expected distinct layers")
    if len({(s.model_digest, s.tp_rank, s.tp_size, s.page_tokens) for s in schemas}) != 1:
        raise ValueError("all layers must share one model, TP shard and logical page size")
    keys = {s.layer: [s.page_key(prefix) for prefix in prefixes] for s in schemas}
    if not prefixes:
        return keys, {}
    snapshot = store.resolve_snapshot([k for group in keys.values() for k in group])
    if not require_all:
        stop = next((i for i, group in enumerate(zip(*keys.values())) if any(snapshot[k] is None for k in group)),
                    len(prefixes))
        keys = {layer: group[:stop] for layer, group in keys.items()}
    held = retain_resolved(holds, snapshot, (k for group in keys.values() for k in group), grouped=grouped)
    return keys, held


@contextmanager
def admit_layers(transfer, layers, prefixes, *, device, group_refs=True, warm_ranges=False, **requirements):
    """Return the intersection of the continuous prefixes for all required local layers."""
    if device not in ("cpu", "cuda"):
        raise NotImplementedError("use AscendPageSource for NPU mapped staging")
    if type(group_refs) is not bool or type(warm_ranges) is not bool:
        raise TypeError("admission switches must be booleans")
    capabilities = negotiate(transfer, device, **requirements)
    warm = getattr(transfer.store, "prepare_read_ranges", None)
    if warm_ranges and (not callable(warm) or capabilities.route != "staged"):
        raise NotImplementedError("reader cannot prepare staged range metadata")
    layers = tuple(layers)
    with ExitStack() as refs:
        keys, held = _retain_layers(refs, transfer.store, [src for src, _ in layers], prefixes, grouped=group_refs)
        if held and (capabilities.read_authority == "datasystem-worker" or getattr(transfer, "pull", None) is not None
                     or getattr(transfer, "row_cache", None) is not None):
            release = transfer.retain_read_cache(ref for page in held.values() for ref in page.values())
            refs.callback(release)
        bound = {}
        for storage, destination in layers:
            selected = keys[storage.layer]
            pages = list(storage.bind_manifests(destination, (held[k] for k in selected)))
            prepared = 0
            if warm_ranges and pages:
                objects = {ref.key: ref for page, _ in pages for ref in page.values()}
                prepared = warm(list(objects.values()))
                if type(prepared) is not int or not 0 <= prepared <= len(objects):
                    raise RuntimeError("invalid prepared range count")
            scope = AdmittedPrefix(transfer, pages, capabilities, prepared)
            refs.callback(scope._close)
            bound[storage.layer] = scope
        yield MappingProxyType(bound)
