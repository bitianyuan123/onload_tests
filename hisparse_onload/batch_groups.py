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


def gather_scoped(reads, *, stream=None):
    """Coalesce consecutive reads sharing one transfer, request identity and stream."""
    reads = iter(reads)
    first = next(reads, None)
    if first is None:
        return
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
