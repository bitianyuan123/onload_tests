"""CPU-only incremental grant bookkeeping. No RPC, registration or device operation."""
from collections import namedtuple
import gc
import json
from statistics import median
from time import perf_counter_ns
from types import SimpleNamespace

from hisparse_onload.read_segments import ReadPoolImports


def measure(history, *, append=4, iterations=100, warmup=10):
    size = (history + append) * 4096

    def importer(descriptor, length):
        return SimpleNamespace(read_only=True, isolated=True, registered_bytes=length, revoke_and_drain=lambda: None)

    pool = ReadPoolImports(importer, max_bytes=size, max_registered_bytes=size, max_entries=history + append,
                           max_segments=1, isolated=True)
    ref = namedtuple("Ref", "key size digest durable")
    refs = [ref(str(j), 4096, "digest", False) for j in range(history + append)]
    links = [[j+1, 0, j*4096, r.key, r.size, r.digest] for j, r in enumerate(refs)]
    pool.install(dict(version=1, segments=[[0, size, "fixture", False]], bindings=links[:history]), refs[:history])
    manifest = dict(version=1, segments=[], bindings=links[history:])
    added, samples = refs[history:], []
    enabled = gc.isenabled()
    try:
        gc.disable()
        for _ in range(iterations):
            for row in manifest["bindings"]:
                row[0] += append
            start = perf_counter_ns()
            pool.install(manifest, added)
            pool.retire(added)
            samples.append(perf_counter_ns() - start)
    finally:
        if enabled:
            gc.enable()
        pool.close()
    return dict(history=history, append=append, warmup=warmup, samples=iterations-warmup,
                fixture_only=True, install_retire_median_ns=median(samples[warmup:]))


if __name__ == "__main__":
    for n in (128, 1024, 4096):
        print(json.dumps(measure(n)))
