from itertools import groupby
from operator import itemgetter


def gather_scoped(reads, *, stream=None):
    """Coalesce consecutive reads sharing one transfer, request identity and stream."""
    for (transfer, request_id), group in groupby(reads, key=itemgetter(0, 1)):
        items = (item for _, _, item in group)
        options = {} if request_id is None else {"request_id": request_id}
        if stream is not None:
            options["stream"] = stream
        batch = getattr(transfer, "gather_batch", None)
        if callable(batch):
            batch(items, **options)
        else:
            for item in items:
                transfer.gather(*item, **options)
