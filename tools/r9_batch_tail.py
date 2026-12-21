"""Reconstruct distinct full-batch token intervals by KV page boundary, without exporting the trace."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from onload_tests.r9_batch_tail import analyze


def _runs(path):
    if path.suffix == ".json":
        yield json.loads(path.read_bytes())
        return
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            item = json.loads(line)
            row = item.get("result", item)
            if "replay" in row and not row["verify"]:
                yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    for i, path in enumerate(parser.parse_args().inputs, 1):
        found = False
        for j, run in enumerate(_runs(path), 1):
            print(json.dumps(dict(input_index=i, run_index=j, **analyze(run)), allow_nan=False))
            found = True
        if not found:
            raise ValueError(f"no timed replays in input {i}")


if __name__ == "__main__":
    main()
