"""Count Python calls inside SourceLayer.mirror on one SHM replay."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from bw30_write import SourceLayer, sample


def measured(client, batch, enabled, slab):
    mirror = SourceLayer.mirror
    counts = Counter()
    if sys.getprofile() is not None:
        raise RuntimeError(
            "use a dedicated diagnostic run with no other Python profiler"
        )

    def count(frame, event, arg):
        if event == "call":
            counts[frame.f_code] += 1

    def wrapped(*args, **kwargs):
        sys.setprofile(count)
        try:
            return mirror(*args, **kwargs)
        finally:
            sys.setprofile(None)

    with patch.object(SourceLayer, "mirror", wrapped):
        sample(client, batch, enabled, slab=slab)
    if counts[mirror.__code__] != 128:
        raise RuntimeError("missing mirror call samples")
    rows = []
    for code, calls in counts.most_common():
        name = code.co_filename
        if (
            "/hisparse/" in name
            or "/hisparse_onload/" in name
            or name.endswith("/hisparse.py")
        ):
            rows.append(
                dict(
                    file=Path(name).name,
                    line=code.co_firstlineno,
                    function=code.co_qualname,
                    calls=calls,
                )
            )
    return rows


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("binding", type=Path)
    args.add_argument("--batch", type=int, choices=(4, 16, 64, 256), default=64)
    args.add_argument("--slab", action="store_true")
    a = args.parse_args()
    sys.path.insert(0, str(a.binding.resolve()))
    import rows_memory

    client = rows_memory.KVClient()
    client.ConfigureShm(4 << 20, 4 << 20, 2)
    sample(client, 4, False)
    sample(client, 4, True)
    print(
        json.dumps(
            dict(
                batch=a.batch,
                slab=a.slab,
                A=measured(client, a.batch, False, a.slab),
                B=measured(client, a.batch, True, a.slab),
            )
        )
    )


if __name__ == "__main__":
    main()
