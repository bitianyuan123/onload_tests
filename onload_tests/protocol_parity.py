"""Release check for the portable page protocol and the two standalone DataSystem SDKs."""

import argparse
import hashlib
from pathlib import Path

_MAINLINE = b"""    def _present(self, client, keys):
        if self.durable:
            return [size > 0 for size in client.query_object_sizes(keys)]
        return client.exist(keys)
"""
_B089 = b"""    def _present(self, client, keys):
        if not keys:
            return []
        return [size > 0 for size in client.query_object_sizes(keys)]
"""


def verify(portable, mainline, b089):
    if portable != mainline:
        raise ValueError("bundled page protocol differs from the mainline SDK")
    if mainline.count(_MAINLINE) != 1 or mainline.replace(_MAINLINE, _B089) != b089:
        raise ValueError("B089 differs outside its approved existence check")
    return hashlib.sha256(portable).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mainline", type=Path, required=True)
    parser.add_argument("--b089", type=Path, required=True)
    args = parser.parse_args()
    rel = "python/yr/datasystem/hisparse.py"
    bundled = Path(__file__).resolve().parents[1] / "hisparse_onload/page_store.py"
    print(verify(bundled.read_bytes(), (args.mainline / rel).read_bytes(), (args.b089 / rel).read_bytes()))


if __name__ == "__main__":
    main()
