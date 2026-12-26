"""Count perf sample IPs by module, symbol and relative offset. Discard absolute IPs."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
import sys

SAMPLE = re.compile(r"^\s*(\S+):\s+[0-9a-fA-F]+\s+(.+) \((.*)\)\s*$")
LOCATION = re.compile(r"(.+)\+0x([0-9a-fA-F]+)$")


def summarize(lines, top=20):
    symbols, offsets, events = Counter(), Counter(), Counter()
    missing = malformed = 0
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        sample = SAMPLE.match(line)
        if not sample:
            malformed += 1
            continue
        event, symbol, dso = sample.groups()
        events[event] += 1
        loc = LOCATION.fullmatch(symbol)
        if not loc or loc[1].startswith(("[unknown]", "0x")):
            missing += 1
            continue
        key = event, Path(dso).name, loc[1]
        symbols[key] += 1
        offsets[key + (int(loc[2], 16),)] += 1
    if not events:
        raise ValueError("no instruction samples, check perf fields and PMU support")

    def rank(counts):
        return [dict(event=e, module=d, symbol=s, offset=hex(o[0]) if o else None, samples=n,
                     fraction=n / events[e]) for (e, d, s, *o), n in counts.most_common(top)]

    return dict(events=dict(events), unresolved=missing, malformed=malformed,
                functions=rank(symbols), instructions=rank(offsets))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--top", type=int, default=20, choices=range(1, 101), metavar="1..100")
    print(json.dumps(summarize(sys.stdin, parser.parse_args().top)))
