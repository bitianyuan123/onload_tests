from itertools import chain, groupby
from operator import itemgetter


def _hinted_groups(first, rest):
    current = first
    while current is not None:
        transfer, request_id = current[:2]

        def items():
            nonlocal current
            while current is not None and current[0] is transfer and current[1] == request_id:
                previous = current
                current = next(rest, None)
                if (current is not None and (current[0] is not transfer or current[1] != request_id)
                        and getattr(current[0], "group_lookahead", False) is True):
                    current[0].prefetch_next_group(current[2][0])
                yield previous[2]

        group = items()
        yield (transfer, request_id), group
        for _ in group:
            pass


def _domain(entry):
    transfer = entry[0]
    return transfer._lock if getattr(transfer, "scoped_reads", False) is True else None


def _direct_group(entry):
    tx = entry[0]
    if getattr(tx, "join_client_reads", False) is True:
        return tx._lock, id(entry[2][1])
    return None


def gather_scoped(reads, *, stream=None):
    """A framework layer writes one destination. Private tails keep their original ordering."""
    if isinstance(reads, (list, tuple)) and len(reads) > 1 and any(_direct_group(r) for r in reads):
        for identity, group in groupby(reads, key=_direct_group):
            if identity is None:
                _ordered(group, stream)
            else:
                first = next(group)
                tx = first[0]
                target = first[2][1]
                engine = tx.row_cache if tx.row_cache is not None else tx.pull
                engine.gather_scoped(tx, chain((first,), group), target, stream)
        return
    _ordered(reads, stream)


def _ordered(reads, stream):
    """Keep submission order and only merge staged scopes belonging to the same transfer."""
    reads = iter(reads)
    first = next(reads, None)
    if first is None:
        return
    if _domain(first) is None and getattr(getattr(first[0], "transfer", None), "scoped_reads", False) is not True:
        return _gather_separate(first, reads, stream)
    for domain, group in groupby(chain((first,), reads), key=_domain):
        first = next(group)
        if domain is None:
            _gather_separate(first, group, stream)
            continue
        transfer = first[0]
        chunks = transfer._read_chunks(chain((first,), group), scoped=True)
        if transfer.staged_pipeline is not None:
            transfer.staged_pipeline.gather(transfer, chunks, stream, scoped=True)
            continue
        for chunk in chunks:
            if transfer.cache_overlap:
                from .cache_overlap import gather_mixed
                gather_mixed(transfer, chunk, stream)
            else:
                transfer._gather_scoped_chunk(chunk, stream)


def _gather_separate(first, reads, stream):
    if getattr(first[0], "group_lookahead", False) is True:
        groups = _hinted_groups(first, reads)
    else:
        grouped = groupby(chain((first,), reads), key=itemgetter(0, 1))
        groups = ((key, (entry[2] for entry in group)) for key, group in grouped)
    for (transfer, request_id), items in groups:
        options = {} if request_id is None else {"request_id": request_id}
        if stream is not None:
            options["stream"] = stream
        batch = getattr(transfer, "gather_batch", None)
        if callable(batch):
            batch(items, **options)
        else:
            for item in items:
                transfer.gather(*item, **options)
