"""Check GPU subview bounds and consumer-stream visibility through a two-worker DataSystem session."""

import argparse
import json
from pathlib import Path

from hisparse_onload import PageTransfer, RowLayout, open_store
from hisparse_onload.providers import MissingProviderEntry

PAGE_ROWS, HOT_ROWS, WIDTH = 16, 8, 16
LEFT_ROWS, RIGHT_ROWS = 3, 2
ROW_BYTES = WIDTH * 4
SENTINEL, XOR_MASK = 0xA5, 0x3C
ROW_PAIRS = ((14, 0), (3, 5), (14, 2), (7, 7))


class ProbeFailure(Exception):
    pass


def _gather(transfer, ref, slab, stream, run_id):
    view = slab.narrow(0, LEFT_ROWS, HOT_ROWS)
    if not view.is_contiguous() or view.storage_offset() * view.element_size() != LEFT_ROWS * ROW_BYTES:
        raise ProbeFailure("unexpected torch subview")
    transfer.gather(ref, view, RowLayout.linear(PAGE_ROWS, ROW_BYTES), RowLayout.linear(HOT_ROWS, ROW_BYTES),
                    ROW_PAIRS, stream=stream, request_id=run_id)


def _gpu_snapshot(transfer, ref, run_id):
    import torch

    producer, consumer = torch.cuda.Stream(), torch.cuda.Stream()
    total_rows = LEFT_ROWS + HOT_ROWS + RIGHT_ROWS
    readback = torch.empty((total_rows, ROW_BYTES), dtype=torch.uint8, pin_memory=True)
    ready, consumed = torch.cuda.Event(), torch.cuda.Event(blocking=True)
    with torch.cuda.stream(consumer):
        transformed = torch.empty((total_rows, ROW_BYTES), dtype=torch.uint8, device=consumer.device)
    with torch.cuda.stream(producer):
        slab = torch.empty((total_rows, WIDTH), dtype=torch.float32, device=producer.device)
        slab.view(torch.uint8).fill_(SENTINEL ^ 0xFF)
        ready.record(producer)
    with torch.cuda.stream(consumer):
        consumer.wait_event(ready)
        slab.record_stream(consumer)
        slab.view(torch.uint8).bitwise_not_()
        _gather(transfer, ref, slab, consumer, run_id)
        torch.bitwise_xor(slab.view(torch.uint8), XOR_MASK, out=transformed)
        readback.copy_(transformed, non_blocking=True)
        consumed.record(consumer)
    consumed.synchronize()
    return readback


def _check_snapshot(observed, page):
    import torch

    expected = torch.full((LEFT_ROWS + HOT_ROWS + RIGHT_ROWS, ROW_BYTES), SENTINEL, dtype=torch.uint8)
    source = page.view(torch.uint8)
    for row, slot in ROW_PAIRS:
        expected[LEFT_ROWS + slot].copy_(source[row])
    expected.bitwise_xor_(XOR_MASK)
    if not torch.equal(observed[:LEFT_ROWS], expected[:LEFT_ROWS]):
        raise ProbeFailure("leading guard changed")
    if not torch.equal(observed[-RIGHT_ROWS:], expected[-RIGHT_ROWS:]):
        raise ProbeFailure("trailing guard changed")
    if not torch.equal(observed[LEFT_ROWS:-RIGHT_ROWS], expected[LEFT_ROWS:-RIGHT_ROWS]):
        raise ProbeFailure("consumer observed incorrect selected bytes or untouched slots")


def _holders(store, ref):
    locations = store.locations([ref])
    if len(locations) != 1 or locations[0][0] != ref.size:
        raise ProbeFailure("missing or wrong-sized probe page in placement sample")
    return set(locations[0][1])


def check(store, args):
    from .two_host import closing_request, kv_page, verify_read_route

    if store.rh2d_mode != args.mode:
        raise ProbeFailure("SDK opened a different read route")
    page = kv_page(1, PAGE_ROWS, WIDTH, 0)
    request = store.private_request()
    with closing_request(request):
        ref = request.put("subview-probe", page.numpy())
        if _holders(request.store, ref) != {args.owner_id}:
            raise ProbeFailure("page must be exclusively on B and absent from A before gather")
        transfer = PageTransfer(request.store, profile=True)
        before = store.profile_snapshot()
        observed = _gpu_snapshot(transfer, ref, args.run_id)
        _check_snapshot(observed, page)
        after = store.profile_snapshot()
        count = after.get("materializations", 0) - before.get("materializations", 0)
        nbytes = after.get("materialized_bytes", 0) - before.get("materialized_bytes", 0)
        stats = transfer.stats()
        try:
            verify_read_route(args.mode, "cuda", (stats,), pages=1, selected_bytes=len(ROW_PAIRS) * ROW_BYTES,
                              materializations=count)
        except AssertionError as exc:
            raise ProbeFailure(str(exc)) from exc
        if (count, nbytes) != ((1, ref.size) if args.mode == "staged" else (0, 0)):
            raise ProbeFailure("unexpected reader materialization count or bytes")
        holders = _holders(request.store, ref)
        if args.owner_id not in holders or (args.mode == "required" and holders != {args.owner_id}):
            raise ProbeFailure("unexpected replica placement after gather")
    if store.window_used:
        raise ProbeFailure("reader window did not drain after private request close")
    return dict(status="OK", mode=args.mode, initial_placement_checked=True, private_request_closed=True,
                sampled_consumer_replica_after_read=args.consumer_id in holders,
                subview_offset_bytes=LEFT_ROWS * ROW_BYTES, subview_bytes=HOT_ROWS * ROW_BYTES,
                checked_guard_bytes=(LEFT_ROWS + RIGHT_ROWS) * ROW_BYTES,
                distinct_source_rows=len({r for r, _ in ROW_PAIRS}),
                selected_bytes=stats["read_selected_bytes"], read_pages=stats["read_pages"],
                route_pages={key: stats.get("read_" + key + "_pages", 0)
                             for key in ("mapped", "staging", "mixed", "host", "rh2d", "rh2d_fallback")},
                materialized_bytes=nbytes, window_bytes=store.window_used)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--mode", choices=("staged", "required"), required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    identifiers = (args.owner_id, args.consumer_id, args.run_id)
    if not all(value.strip() for value in identifiers) or args.owner_id == args.consumer_id:
        parser.error("specify distinct owner and consumer IDs and a nonempty run ID")
    try:
        import torch
    except ImportError:
        print(json.dumps(dict(status="BLOCKED", mode=args.mode, reason="torch_unavailable")))
        return 77
    stage = "cuda_availability"
    try:
        if not torch.cuda.is_available():
            print(json.dumps(dict(status="BLOCKED", mode=args.mode, reason="cuda_unavailable")))
            return 77
        stage = "open_session"
        config = json.loads(args.config.read_text(encoding="utf-8"))
        store = open_store(dict(config, rh2d_mode=args.mode, profile=True))
        stage = "subview_gather"
        result = check(store, args)
    except MissingProviderEntry:
        print(json.dumps(dict(status="BLOCKED", mode=args.mode, stage=stage, reason="provider_entry_missing")))
        return 77
    except Exception as exc:
        print(json.dumps(dict(status="FAILED", mode=args.mode, stage=stage,
                              reason=str(exc) if isinstance(exc, ProbeFailure) else type(exc).__name__)))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
