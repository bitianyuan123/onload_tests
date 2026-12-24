"""Race two independent decoder processes for a single snapshot, then read after P finishes."""

import argparse
import json
from multiprocessing import get_context
from multiprocessing.managers import BaseManager
from pathlib import Path
from uuid import uuid4

from hisparse_onload import open_store
from hisparse_onload.pd import claim_request, publish_request
from hisparse_onload.testing import NativeKVFixture, fixture_store, load_test_sdk


class _KV(NativeKVFixture):
    def empty(self):
        return not self.objects and not any(self.refcounts.values())


class _Client:
    def __init__(self, proxy):
        self.proxy = proxy

    def set_immutable(self, key, value, **options):
        self.proxy.set_immutable(key, bytes(value), **options)

    def __getattr__(self, name):
        return getattr(self.proxy, name)


class _Service(BaseManager):
    pass


_Service.register("kv", _KV)


def _check(condition, message):
    if not condition:
        raise RuntimeError(message)


def _store(base, client, suffix):
    if base is None:
        return fixture_store(65536, suffix, _Client(client))
    cfg = json.loads(base.read_bytes())
    _check(cfg.get("backend", "datasystem") == "datasystem" and not cfg.get("durable"), "use volatile DS")
    cfg.update(namespace=cfg["namespace"] + "/pd-" + suffix, rh2d_mode="staged")
    return open_store(cfg, host_only=True)


def _recv(pipe):
    _check(pipe.poll(120), "decoder timeout, preserve namespace for reconciliation")
    return pipe.recv()


def _decoder(pipe, base, client, suffix, ticket):
    with pipe:
        store = _store(base, client, suffix)
        pipe.send("ready")
        _check(_recv(pipe) == "start", "bad contest phase")
        try:
            claim = claim_request(store, ticket, uuid4().hex)
        except load_test_sdk().CommitConflict:
            pipe.send("conflict")
            return
        _check(claim.metadata == {"length": 86} and claim.public_keys == ("shared",), "bad manifest")
        _check(set(claim.shards) == {"kv"}, "wrong role")
        pipe.send("claimed")
        _check(_recv(pipe) == "ack", "missing permission to confirm")
        claim.ack()
        pipe.send("adopted")
        _check(_recv(pipe) == "read", "producer still active")
        with store.acquire_read(claim.public["shared"]["kv"]) as shared:
            _check(bytes(shared.view) == b"P" * 4096, "bad public page")
        with claim.store_for("kv").acquire_read(claim.shards["kv"]) as private:
            _check(bytes(private.view) == b"D" * 4096, "bad adopted page")
        claim.release()
        pipe.send("released")


def _contest(ctx, base, client):
    suffix, ticket = uuid4().hex, uuid4().hex
    store = _store(base, client, suffix)
    public = store.put("p", b"P" * 4096)
    store.publish_manifest("shared", {"kv": public}, op_id="pub")
    source = store.private_request()
    sender = publish_request(store, ticket, metadata={"length": 86}, public_keys=["shared"],
                             private={"kv": (source, source.put("row", b"D" * 4096))})
    pipes, processes = [], []
    try:
        for _ in range(2):
            parent, child = ctx.Pipe()
            process = ctx.Process(target=_decoder, args=(child, base, client, suffix, ticket))
            process.start()
            child.close()
            pipes.append(parent)
            processes.append(process)
        for p in pipes:
            _check(_recv(p) == "ready", "failed to start D")
        for p in pipes:
            p.send("start")
        results = [_recv(p) for p in pipes]
        _check(sorted(results) == ["claimed", "conflict"], "wrong number of winners")
        _check(not sender.cancel(), "P cancelled a claimed snapshot")
        winner = pipes[results.index("claimed")]
        winner.send("ack")
        _check(_recv(winner) == "adopted" and sender.poll(), "ownership transfer failed")
        winner.send("read")
        _check(_recv(winner) == "released", "read or retirement failed")
        for process in processes:
            process.join(30)
            _check(process.exitcode == 0, "decoder did not exit normally")
    finally:
        for pipe in pipes:
            pipe.close()
        for process in processes:
            process.join(2)
            if process.is_alive():
                process.terminate()
                process.join(5)
    sender.purge_offline()
    store.purge_offline(["pub", "p"])
    _check(client is None or client.empty(), "fixture object or hold leak")
    return dict(simulated=base is None, decoders=2, winners=1, conflicts=1, after_finish_bytes=8192,
                status="verified")


def run(base=None):
    ctx = get_context("spawn")
    if base is not None:
        return _contest(ctx, base, None)
    with _Service(ctx=ctx) as service:
        return _contest(ctx, None, service.kv())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path)
    print(json.dumps(run(parser.parse_args().base), sort_keys=True))
