"""CPU mock of the append link, with two SDK roots and real decode replay."""

import argparse
from collections import Counter
import json
from mmap import PAGESIZE
import os
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from hisparse_onload.append_control import AppendOwner, AppendProvider, Binding
from hisparse_onload.append_urma import WriteResult
from hisparse_onload.ops import _bytes
from hisparse_onload.testing import load_test_sdk
from .r9_private_loopback import run


class Window:
    def __init__(self, view, *, generation, logical_bytes):
        self.data = view
        self.ticket = SimpleNamespace(to_dict=lambda: dict(generation=generation, logical_bytes=logical_bytes,
                                                          capacity=len(view)))
        self.closed = False

    def acquire_visible(self, offset, size):
        if self.closed or offset < 0 or not 0 < size <= len(self.data)-offset:
            raise ValueError("invalid frozen range")

    def close(self):
        self.closed = True


class Writer:
    rails = ("a",)

    def __init__(self, view, source, generation):
        self.view, self.source, self.generation = view, _bytes(source, False), generation
        self.written_bytes = 0

    def write(self, spans, *, generation):
        (src, dst, length), = spans
        if (self.source is None or generation != self.generation or dst != self.written_bytes
                or length <= 0 or dst+length > self.view.source_bytes[0]):
            raise ValueError("invalid loopback WRITE")
        self.view.regions[0].array[dst:dst+length] = self.source[src:src+length]
        self.written_bytes += length
        return WriteResult(length, 1, 1, 1, 1, {"a": length}, 0, 0, {})

    def close(self):
        self.source = None


class LoopbackProvider(AppendProvider):
    hardware = False

    def __init__(self, channel):
        self.channel = channel
        self.operations = Counter()
        super().__init__(self.exchange, session="local-only", queues=None, importer=None,
                         binder=channel.bind, write_library=None, is_live=lambda *_: True, step_rpc_count=lambda: 0)
        self.arena = load_test_sdk().PrivateAppendArena(bytearray(2*PAGESIZE), slot_bytes=PAGESIZE)
        self.server = AppendOwner(self.arena, session=self.session, open_window=Window,
                                  authorize_scope=channel.peers.__contains__, store=channel.store)

    def exchange(self, message):
        self.operations[message["op"]] += 1
        return json.loads(json.dumps(self.server(json.loads(json.dumps(message)))))

    def bind(self, ticket, source, generation, scope):
        window = self.server._live[scope].window
        region = SimpleNamespace(array=np.frombuffer(window.data, dtype=np.uint8))
        view = SimpleNamespace(regions=(region,), source_bytes=(ticket["logical_bytes"],),
                               pin=lambda: (lambda: None), close=lambda: None)
        return Binding(Writer(view, source, generation), view, self.channel.bind)


def replay(route, policy, *, steps=12, chunk=5, depth=2, events=None, provider=LoopbackProvider, queue=True, **kwargs):
    with patch.dict(os.environ, HISPARSE_APPEND_MODE=policy, HISPARSE_APPEND_CHUNK_STEPS=str(chunk),
                    HISPARSE_APPEND_DEPTH=str(depth)):
        return run(route, steps=steps, pooled=True, join=True, queue=queue, delta=2, bound=True,
                   append_provider=provider, events=events, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=128, choices=range(8, 257), metavar="8..256")
    parser.add_argument("--chunk", type=int, default=33)
    args = parser.parse_args()
    for route in ("staged", "required"):
        for policy in ("private", "owner"):
            data, _, link = replay(route, policy, steps=args.steps, chunk=args.chunk)
            append = data["append"]
            if (append["written_bytes"] != append["verified_bytes"] or not data.get("append_read_rows")
                    or link.tx.append_provider.arena.stats()["live_leases"]):
                raise AssertionError("missing append evidence")
            print(json.dumps(dict(route=route, policy=policy, read_rows=data["append_read_rows"],
                                  control=link.tx.append_provider.operations, verified_bytes=append["verified_bytes"],
                                  attention=data["verified_attention_outputs"], hardware=append["hardware"])))


if __name__ == "__main__":
    main()
