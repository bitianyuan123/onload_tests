"""Admit immutable private history with the same content-bound protocol as step deltas."""
from contextlib import ExitStack


def publish(store, items, executor=None):
    with ExitStack() as pending:
        writes = []
        for logical_id, data in items:
            view = memoryview(data).cast("B").toreadonly()
            lease = store.begin_bound_write(logical_id, view)
            pending.callback(store.abort, lease)
            writes.append(lease)
        identities = tuple(lease.op_id for lease in writes)
        try:
            refs = store.commit_sealed_batch(writes, executor=executor)
        except (OSError, RuntimeError):
            refs = store.query_commits(identities)
            if any(ref is None for ref in refs):
                raise
        if len(refs) != len(writes) or any(ref != store.bound_ref(op)
                                          for ref, op in zip(refs, identities)):
            raise RuntimeError("invalid private history receipt")
        return refs, identities
