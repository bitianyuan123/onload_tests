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


def _partition_tail(reads):
    from .private_tail import PrivateTail

    first = reads[0][0]
    transfer = first.transfer if isinstance(first, PrivateTail) else first
    if not getattr(transfer, "merge_tails", False):
        return reads
    start = next((i for i, item in enumerate(reads) if isinstance(item[0], PrivateTail)), None)
    if start is None or start == len(reads) - 1:
        return reads
    domain = _domain((transfer,))
    remote, local = [], []
    for item in reads:
        source = item[0]
        tail = isinstance(source, PrivateTail)
        if _domain((source.transfer if tail else source,)) is not domain:
            return reads
        (local if tail else remote).append(item)
    if remote and transfer.profile:
        with transfer._lock:
            transfer._counts["read_tail_partitions"] += 1
    return remote + local


def gather_scoped(reads, *, stream=None, disjoint=False):
    """Only callers that checked all destination slots may reorder private tails."""
    if disjoint and isinstance(reads, (list, tuple)) and len(reads) > 2:
        reads = _partition_tail(reads)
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
        for chunk in transfer._read_chunks(chain((first,), group), scoped=True):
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
