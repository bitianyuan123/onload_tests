"""Public prefix import, private-tail isolation and 128 deterministic CPU row plans."""

import csv
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import torch
from hisparse_onload import PageTransfer
from vllm.sampling_params import SamplingParams
from vllm.v1.hisparse.external_prefix import PrefixLayout, PrefixScheduler, PrefixWorker
from vllm.v1.hisparse.external_source import SourceLayer
from vllm.v1.hisparse.plan_export import MissRows
from vllm.v1.request import Request

from capture_prefix import Endpoint, load

U, WIDTH, LENGTH, STEPS = 64, 584, 214, 128
SRC, IDX = (11, 4, 17, 9, 22, 5), (41, 42, 43)
HEADER = (
    "step",
    "length_before",
    "selected",
    "miss",
    "destination",
    "spans",
    "calls",
    "read_bytes",
    "appended",
    "tail_block",
    "valid_after",
    "write_read_bytes",
    "manifest_lookups",
)


class Trace(Endpoint):
    def __init__(self):
        super().__init__()
        self.intervals = []
        self.manifests = 0

    def get(self, keys):
        self.manifests += sum(".manifest." in k for k in keys)
        return super().get(keys)

    def query_object_sizes(self, keys):
        self.manifests += sum(".manifest." in k for k in keys)
        return super().query_object_sizes(keys)

    def exist(self, keys):
        self.manifests += sum(".manifest." in k for k in keys)
        return super().exist(keys)

    def native_read_intervals(self, mode, intervals, *, trusted):
        batch = list(intervals)
        self.intervals.append(batch)
        return super().native_read_intervals(mode, batch, trusted=trusted)


def exercise(sdk, mode):
    a, b = Trace(), Trace()
    a.objects = b.objects
    a.refcounts = b.refcounts
    endpoint = a if mode == "worker" else b
    layout = PrefixLayout((0, U, ("L",)), (1, U, ("I",)), "import-example")
    prompt = list(range(LENGTH))
    data = torch.arange(6 * U * WIDTH, dtype=torch.int32).reshape(6, U, WIDTH)
    data = ((data * 13 + data // WIDTH * 7) % 251).to(torch.uint8)
    expected = data.view(-1, WIDTH)

    def store(kind):
        return sdk.HiSparseStore(
            a,
            8 << 20,
            owner_client=b,
            native_read_mode=kind,
            native_read_trusted=kind == "client",
            integrity_mode="standard",
        )

    def make_worker():
        tx = PageTransfer(store(mode))
        layer = SourceLayer(tx, U, WIDTH, 32)
        index = torch.zeros((48, U, 8), dtype=torch.uint8)
        return PrefixWorker(layout, tx, {"L": layer}, {"I": index}, 48), layer, index

    prod, p, src_idx = make_worker()
    dest, d, dst_idx = make_worker()
    control = PrefixScheduler(store("off"), layout)
    try:
        # Construct a completed prefill at the producer with independent block IDs.
        ids = ((2, 4, 6, 8), (1, 2, 3, 4))
        for q, block in enumerate(ids[0]):
            p.mirror(data, [(q * U, block * U, min(U, LENGTH - q * U))])
            src_idx[ids[1][q]].fill_(q + 11)
        control.manager = SimpleNamespace(get_block_ids=lambda _: ids)
        request = Request("P", prompt, SamplingParams(max_tokens=1), None)
        _, prod.pending = control.commands({"P": request}, [("P", 0, LENGTH)])
        assert len(prod.pending) == 3
        prod.flush()
        assert prod.verified_pages == {"P": 3} and p.pages[8].valid == (1 << 22) - 1
        private_key = p.pages[8].ref.key
        control.finish("P")

        request = Request("D", prompt, SamplingParams(max_tokens=STEPS), None)
        assert control.match(request, 0) == (192, True)
        control.allocate(
            request, SimpleNamespace(get_block_ids=lambda: (SRC, IDX)), 192
        )
        loads, _ = control.commands({"D": request}, [])
        dest.load(loads)
        assert dest.drain() == ({"D"}, set()) and dest.verified_pages == {"D": 3}
        assert set(d.pages) == set(SRC[:3])
        for q in range(3):
            assert d.pages[SRC[q]].ref == p.pages[ids[0][q]].ref
            assert torch.equal(dst_idx[IDX[q]], src_idx[ids[1][q]])
        assert private_key in a.objects and all(
            x.ref.key != private_key for x in d.pages.values()
        )
        hot = torch.zeros((3, U, WIDTH), dtype=torch.uint8)
        try:
            d.gather(hot, [(9 * U, 64)])
        except KeyError as exc:
            assert exc.args == (9,)
        else:
            raise AssertionError("An unpublished tail was imported")
        # Only the source rows used by this example are replayed, no PD handoff.
        d.mirror(data, [(192, 9 * U, 22)])
        assert d.pages[9].ref.key != private_key
        try:
            d.gather(hot, [(9 * U + 22, 64)])
        except ValueError as exc:
            assert "unwritten" in str(exc)
        else:
            raise AssertionError("Unwritten row was readable")
        p.close()
        assert private_key not in a.objects
        a.manifests = b.manifests = 0
        return simulate(d, hot, data, expected, endpoint, a, b)
    finally:
        for worker, layer in ((dest, d), (prod, p)):
            layer.close()
            worker.transfer.store.release_native_reads()
            assert worker.transfer.store.window_used == 0
        assert not any(a.refcounts.values())


def simulate(layer, hot, data, expected, endpoint, a, b):
    result, tags, previous = [], {}, []
    for step in range(1, STEPS + 1):
        length = LENGTH + step - 1
        selected = (
            [171, 174, 182, 183, 5, 192, 213]
            if step == 1
            else [174, 183, 5, 192, length - 1, (step + 4) % 64, 193]
        )
        if step == 3:
            selected = previous
        previous = selected
        tags = {x: slot for x, slot in tags.items() if x in selected}
        free = iter(sorted(set(range(64, 72)) - set(tags.values())))
        missing = []
        for x in selected:
            if x not in tags:
                tags[x] = next(free)
                missing.append(x)
        plan = MissRows.bind(torch.zeros((1, 2 * len(selected) + 1), dtype=torch.int32))
        plan.counts[0] = len(missing)
        for j, x in enumerate(missing):
            plan.source[0, j] = SRC[x // U] * U + x % U
            plan.destination[0, j] = tags[x]
        pairs = layer.prepare_misses(
            plan, req_id_per_token=torch.tensor([0]), state_indices=torch.tensor([0])
        )
        endpoint.intervals.clear()
        layer.gather(hot, pairs)
        for x in selected:
            assert torch.equal(hot.view(-1, WIDTH)[tags[x]], expected[x])
        page_for = {page.ref.key: block for block, page in layer.pages.items()}
        spans = [
            (page_for[key], start, size)
            for batch in endpoint.intervals
            for key, start, size in batch
        ]
        assert sum(n for _, _, n in spans) == len(missing) * WIDTH
        for x in missing:
            assert any(
                block == SRC[x // U]
                and start <= (x % U) * WIDTH
                and (x % U + 1) * WIDTH <= start + n
                for block, start, n in spans
            )
        calls = len(endpoint.intervals)
        endpoint.intervals.clear()
        block = SRC[length // U]
        layer.mirror(data, [(length, block * U + length % U, 1)])
        assert layer.pages[block].valid == (1 << (length % U + 1)) - 1
        assert not a.manifests and not b.manifests
        result.append(
            (
                step,
                length,
                " ".join(map(str, selected)),
                " ".join(map(str, missing)),
                " ".join(str(tags[x]) for x in missing),
                " ".join(f"{bl}:{off}+{n}" for bl, off, n in spans),
                calls,
                len(missing) * WIDTH,
                length,
                block,
                length % U + 1,
                sum(n for batch in endpoint.intervals for _, _, n in batch),
                a.manifests + b.manifests,
            )
        )
    return result


if __name__ == "__main__":
    if not __debug__ or any(
        k.startswith("HISPARSE_") and v for k, v in os.environ.items()
    ):
        raise SystemExit("Use normal Python without -O or HISPARSE_* overrides")
    if Path(os.environ["DS_B089"]).resolve() == Path(os.environ["DS_MAIN"]).resolve():
        raise SystemExit("Supply two independent SDK checkouts")
    baseline = None
    for name in ("DS_B089", "DS_MAIN"):
        sdk = load(
            "import_" + name,
            Path(os.environ[name]) / "python/yr/datasystem/hisparse.py",
        )
        for mode in ("worker", "client"):
            out = exercise(sdk, mode)
            if baseline is None:
                baseline = out
            assert baseline == out
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(HEADER)
    writer.writerows(baseline)
