"""Two-session P/D acceptance with a short private KV page and its indexer."""

import argparse
import hashlib
import json
from pathlib import Path
from uuid import uuid4

import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, open_store

from .fixture import NativeKVFixture, fixture_store


def sessions(args, run):
    if args.backend == "fixture":
        client = NativeKVFixture()
        return tuple(fixture_store(1 << 16, run, client) for _ in range(2))
    decode_config = json.loads(args.config.read_text())
    prefill_config = (
        json.loads(args.producer_config.read_text())
        if args.producer_config
        else decode_config
    )
    if (prefill_config["namespace"], prefill_config.get("durable", False)) != (
        decode_config["namespace"],
        decode_config.get("durable", False),
    ):
        raise ValueError(
            "Both P/D clients must select the same namespace and durability"
        )
    namespace = f"{decode_config['namespace']}/handoff-test/{run}"
    return tuple(
        open_store(dict(c, namespace=namespace))
        for c in (prefill_config, decode_config)
    )


def check_placement(store, refs, expected):
    if not expected:
        return
    for ref, (size, workers) in zip(refs, store.locations(refs), strict=True):
        if size != ref.size or expected not in workers:
            raise AssertionError(
                f"expected {expected} to own {ref.size} bytes; found {size}, {workers}"
            )


def check_state(store, ticket, expected):
    state = store.handoff_status(ticket)
    if state != expected:
        raise AssertionError(f"expected handoff state {expected}, observed {state}")


def check_page(bridge, ref, layout, expected, device):
    result = torch.empty(expected.shape, dtype=torch.uint8, device=device)
    pairs = [(i, i) for i in range(expected.shape[0])]
    bridge.gather(ref, result, layout, layout, pairs)
    torch.testing.assert_close(result.cpu(), expected)
    return hashlib.sha256(result.cpu().numpy().tobytes()).hexdigest()


def run(args):
    run_id = uuid4().hex
    producer, consumer = sessions(args, run_id)
    ticket = uuid4().hex
    generation = uuid4().hex
    rows, accepted = 8, 6
    device = torch.device(args.device)
    source = producer.private_request()
    target = consumer.private_request()
    write = PageTransfer(source.store)
    target_io = PageTransfer(target.store)
    claim = None
    sealed = False
    widths = {"kv": 32, "indexer": 8}
    expected, refs, layouts = {}, {}, {}
    active = [(i, i) for i in range(accepted)]

    try:
        for role, width in widths.items():
            cpu = (
                (torch.arange(rows * width).reshape(rows, width) * 13 + width) % 251
            ).to(torch.uint8)
            expected[role] = cpu.clone()
            expected[role][accepted:] = 0
            layout = layouts[role] = RowLayout.linear(rows, width)
            refs[role] = write.write(
                f"prefill-{role}", cpu.to(device), layout, layout, active, rows * width
            )
            if source.store.query_commit(f"prefill-{role}") != refs[role]:
                raise AssertionError("prefill receipt does not match committed shard")
        check_placement(source.store, list(refs.values()), args.owner_id)
        metadata = {"rows": rows, "accepted_rows": accepted, "widths": widths}
        source.seal_handoff(ticket, refs, metadata)
        sealed = True
        check_state(consumer, ticket, "offered")
        claim = consumer.claim_handoff(ticket, generation)
        check_state(producer, ticket, "claimed")
        if claim.metadata != metadata or dict(claim.shards) != refs:
            raise AssertionError("decoder received a different snapshot")
        try:
            source.finish_handoff(ticket)
        except BufferError:
            pass
        else:
            raise AssertionError("source retired a claimed snapshot before ACK")

        read = PageTransfer(claim.store)
        selected = [5, 0, 3]
        for role, width in widths.items():
            layout = layouts[role]
            result = torch.empty(
                (len(selected), width), dtype=torch.uint8, device=device
            )
            read.gather(
                claim.shards[role],
                result,
                layout,
                layout,
                list(zip(selected, range(len(selected)))),
            )
            torch.testing.assert_close(result.cpu(), expected[role][selected])

        new_refs = {}
        for role, width in widths.items():
            layout = layouts[role]
            token = torch.full((1, width), width + 91, dtype=torch.uint8, device=device)
            new_refs[role] = target_io.write(
                f"decode-{role}",
                token,
                layout,
                layout,
                [(0, accepted)],
                rows * width,
                base_ref=claim.shards[role],
                base_store=claim.store,
            )
            check_page(read, claim.shards[role], layout, expected[role], device)
            expected[role][accepted].fill_(width + 91)
        check_placement(target.store, list(new_refs.values()), args.owner_id)
        claim.ack()
        check_state(producer, ticket, "acked")
        source.finish_handoff(ticket)
        if any(
            source.store.query_commit(f"prefill-{role}") is not None for role in widths
        ):
            raise AssertionError("retired producer still has a payload receipt")

        digests = {
            role: check_page(
                target_io, new_refs[role], layouts[role], expected[role], device
            )
            for role in widths
        }
        target.close()
        producer.purge_handoffs_offline([ticket])
        check_state(consumer, ticket, "missing")
        if producer.window_used or consumer.window_used:
            raise AssertionError("host window remains reserved after P/D completion")
        return {
            "backend": args.backend,
            "device": args.device,
            "run_id": run_id,
            "sessions": 2,
            "source_rows": accepted,
            "decode_rows": accepted + 1,
            "selected_rows": selected,
            "sha256": digests,
            "expected_owner": args.owner_id,
            "verified_placement_objects": 4 if args.owner_id else 0,
            "acknowledged": True,
            "retired": True,
            "ticket_purged": True,
        }
    except DrainError:
        raise
    except Exception as error:
        try:
            state = producer.handoff_status(ticket)
            if state == "claimed" and claim is not None:
                claim.abort()
            elif state == "offered":
                source.cancel_handoff(ticket)
            if producer.handoff_status(ticket) in ("acked", "aborted", "cancelled"):
                source.finish_handoff(ticket)
                producer.purge_handoffs_offline([ticket])
            elif not sealed:
                source.close()
            target.close()
        except (
            RuntimeError,
            BufferError,
            LookupError,
            ValueError,
            OSError,
        ) as cleanup_error:
            raise RuntimeError(
                f"P/D cleanup for run {run_id} requires inspection: {cleanup_error!r}"
            ) from error
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="decode DataSystem client JSON")
    parser.add_argument(
        "--producer-config", type=Path, help="prefill client JSON; defaults to --config"
    )
    parser.add_argument("--backend", choices=("fixture", "datasystem"), required=True)
    parser.add_argument("--device", choices=("cpu", "cuda"), required=True)
    parser.add_argument("--owner-id", help="expected DataSystem write worker ID")
    args = parser.parse_args()
    if args.backend == "datasystem" and args.config is None:
        parser.error("--config is required for DataSystem")
    if args.backend == "fixture" and (
        args.config or args.producer_config or args.owner_id
    ):
        parser.error(
            "client configuration and placement checks require --backend datasystem"
        )
    if args.device == "cuda" and not torch.cuda.is_available():
        parser.error("CUDA requested but unavailable")
    print(json.dumps(run(args), sort_keys=True))


if __name__ == "__main__":
    main()
