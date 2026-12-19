"""One prefix lookup per admission, with a fallback for pre-snapshot SDKs."""


def retain_resolved(holds, snapshot, keys, *, grouped=True):
    """Use only for pages released together. Page-level eviction keeps snapshot.retain."""
    unique = tuple(dict.fromkeys(keys))
    if not unique:
        return {}
    if grouped and callable(getattr(type(snapshot), "retain_group", None)):
        return holds.enter_context(snapshot.retain_group(unique))
    return {key: holds.enter_context(snapshot.retain(key)) for key in unique}


class PrefixLookup:
    def __init__(self, store, keys):
        self._store = store
        self._keys = tuple(dict.fromkeys(keys))
        self._snapshot = None
        if self._keys and callable(getattr(type(store), "resolve_snapshot", None)):
            self._snapshot = store.resolve_snapshot(self._keys)

    def manifests(self):
        if self._snapshot is not None:
            return dict(self._snapshot)
        return dict(zip(self._keys, self._store.resolve(self._keys), strict=True))

    def retain(self, key):
        if self._snapshot is not None and self._snapshot[key] is not None:
            return self._snapshot.retain(key)
        return self._store.retain(key)
