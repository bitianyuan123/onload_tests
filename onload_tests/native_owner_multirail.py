"""Test real DataSystem pin/placement with two CPU-simulated WRITE queues on loopback."""

import argparse
import json
import mmap
import multiprocessing
import os
import tempfile
from ipaddress import ip_address
from multiprocessing.managers import BaseManager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import numpy as np

from hisparse_onload import open_store
from hisparse_onload.multirail import MultiRailProvider, RailLimits
from hisparse_onload.registered_transport import DataSystemPoolEndpoint, RegisteredRailTransport
from onload_tests.local_cluster import probe_store
from onload_tests.test_multirail import MemoryTransport, MemoryWrites

RAILS = ("cpu0", "cpu1")
PAGE_SIZE = 1 << 20
DEST_SIZE = 32
SPANS = ((7, 1, 3), (24, 4, 2), (7, 10, 3), (54, 13, 2))


class OwnerSession(DataSystemPoolEndpoint):
    def __init__(self, config, target_file, grant):
        self.store = open_store(config)
        page = bytes(range(256)) * (PAGE_SIZE // 256)
        self.ref = self.store.put(uuid4().hex, page)
        self.target_file = target_file
        self.grant = grant
        self.group = None
        super().__init__({r: RailLimits(32, 4, 2, True) for r in RAILS},
                         resolve_object=self.resolve, bind_registered_group=self.bind_target)

    def resolve(self, key):
        if key != self.ref.key:
            raise PermissionError("source outside this test allocation")
        return self.store, self.ref

    def bind_target(self, source, descriptor, *, rails):
        if descriptor != self.grant or tuple(rails) != RAILS:
            raise PermissionError("ungranted destination or connection")
        assert source.nbytes == PAGE_SIZE and source.readonly and source.c_contiguous
        transport = MemoryTransport()
        transport.data = source
        with self.target_file.open("r+b") as file:
            mapping = mmap.mmap(file.fileno(), DEST_SIZE, access=mmap.ACCESS_WRITE)
        self.group = MemoryWrites(transport, mapping, rails)
        return self.group

    def info(self):
        return self.ref.to_dict(), self.store.window_used, self.store.profile_snapshot()

    def finish(self):
        assert self.group.released and self.group.fenced and self.store.window_used == 0
        self.group.destination.close()
        try:
            self.group.transport.data[0]
        except ValueError:
            pass
        else:
            raise AssertionError("released native view still accessible")
        posted = [wr_id for _, wr_id, _, _ in self.group.posted]
        completed = self.group.delivered
        assert len(posted) == 2 and completed == posted[::-1]
        out = dict(owner_materialized_bytes=self.store.profile_snapshot()["materialized_bytes"],
                   owner_bytes_after_release=self.store.window_used, posted=posted, completed=completed)
        self.store.purge_offline([self.ref.op_id])
        return out


class OwnerManager(BaseManager):
    pass


OwnerManager.register("group", callable=None, exposed=("post", "post_batch", "wait_completions", "finish_completions", "wait_visible", "release"),
                      create_method=False)
OwnerManager.register("source", callable=None, exposed=("bind", "release"),
                      method_to_typeid={"bind": "group"}, create_method=False)
OwnerManager.register("session", OwnerSession, exposed=("limits", "acquire_verified_source", "info", "finish"),
                      method_to_typeid={"acquire_verified_source": "source"})


def verify(owner_config, consumer_config, owner_id, consumer_id):
    from yr.datasystem.hisparse import ObjectRef

    if not __debug__:
        raise RuntimeError("run the assertion-based integration test with Python assertions enabled")
    if not all(ip_address(c["local"]["host"]).is_loopback for c in (owner_config, consumer_config)):
        raise ValueError("this CPU integration test expects two loopback worker addresses")
    assert owner_id != consumer_id and owner_config["local"] != consumer_config["local"]
    assert owner_config["local"] == owner_config["owner"] == consumer_config["owner"]
    for role, cfg, expected in (("owner", owner_config, owner_id), ("consumer", consumer_config, consumer_id)):
        assert probe_store(cfg, role, cfg["local"], expected_id=expected) == expected
    namespace = "rh2d-native-" + uuid4().hex
    settings = dict(namespace=namespace, window_bytes=2 * PAGE_SIZE, durable=False, profile=True)
    with tempfile.TemporaryDirectory() as tmp:
        dest_file = Path(tmp, "destination")
        dest_file.write_bytes(bytes([255]) * DEST_SIZE)
        grant = uuid4().hex
        with (OwnerManager(address=str(Path(tmp, "control.sock")), ctx=multiprocessing.get_context("spawn")) as mgr,
              dest_file.open("r+b") as file,
              mmap.mmap(file.fileno(), DEST_SIZE, access=mmap.ACCESS_WRITE) as dst):
            owner = mgr.session(dict(owner_config, **settings), dest_file, grant)
            raw_ref, held, _ = owner.info()
            assert held == 0
            ref = ObjectRef.from_dict(raw_ref)
            visibility = []

            def export(destination, *, stream, rails):
                assert destination is dst and stream is None and tuple(rails) == RAILS
                return SimpleNamespace(descriptor=grant, wait_visible=lambda **_: visibility.append("visible"),
                                       release=lambda: visibility.append("released"))

            provider = MultiRailProvider(RegisteredRailTransport(owner, export), RAILS, stripe_threshold_bytes=8,
                                         max_wr_bytes=32, max_src_sge=4, queue_depth=2, profile=True)
            with patch("hisparse_onload.bridge.resolve_device_read_provider", return_value=provider):
                store = open_store(dict(consumer_config, **settings, rh2d_mode="required", rh2d_provider="cpu-test"))

            def placement():
                (size, locations), = store.locations([ref])
                assert size == PAGE_SIZE and set(locations) == {owner_id}, locations
                assert store.window_used == store.peak_window_bytes == 0
                assert store.profile_snapshot().get("materializations", 0) == 0

            placement()
            spans = np.array(SPANS, dtype=np.int64)
            spans.setflags(write=False)
            lease = store.acquire_device_read(ref)
            lease.prepare_plan(dst, spans)
            assert owner.info()[1] == PAGE_SIZE
            done = lease.submit_gather(dst, spans)
            placement()
            assert done.wait_visible() == 10
            expected = bytearray([255]) * DEST_SIZE
            for start, offset, length in SPANS:
                expected[offset:offset + length] = bytes(range(start, start + length))
            assert dst[:] == expected
            lease.release()
            placement()
            assert visibility == ["visible", "released"]
            counters = store.device_read_stats()
            assert sum(s.get("post_batch_calls", 0) for s in counters.values()) == 1
            assert sum(s.get("finish_cq_calls", 0) for s in counters.values()) == 1
            for rail in RAILS:
                assert counters[rail]["completed_bytes"] == 5 and counters[rail]["completed_wrs"] == 1
                assert counters[rail]["posted_sges"] == 2
            result = owner.finish()
            assert result["owner_materialized_bytes"] == PAGE_SIZE
            return dict(result, workers=2, transport="CPU mock", consumer_observations=3,
                        consumer_materialized_bytes=store.profile_snapshot().get("materialized_bytes", 0),
                        consumer_peak_window=store.peak_window_bytes, owner_only_replica=True,
                        consumer_affinity_count=len(os.sched_getaffinity(0)), rails=counters)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--owner-config", required=True, type=Path)
    parser.add_argument("--consumer-config", required=True, type=Path)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    args = parser.parse_args()
    record = verify(json.loads(args.owner_config.read_text()), json.loads(args.consumer_config.read_text()),
                    args.owner_id, args.consumer_id)
    print(json.dumps(record, sort_keys=True))


if __name__ == "__main__":
    main()
