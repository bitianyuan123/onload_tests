"""Run the actual C posting engine and SDK leases with a process-local mock of liburma."""

import concurrent.futures
from contextlib import contextmanager
from hashlib import sha256
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import tempfile
import unittest
from uuid import uuid4

import numpy as np

from hisparse_onload import DrainError
from hisparse_onload import lab_control as ctl
from hisparse_onload.lab_direct import DirectSession, Owner, PITCH, _write_request, serve_session, settings
from hisparse_onload.lab_fabric import Endpoint
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from .lab_direct_probe import probe


class KV(NativeKVFixture):
    def get_object_locations(self, keys):
        return [(len(self.objects[key]), ["B"]) for key in keys]


def store(client, ns):
    return load_test_sdk().HiSparseStore(client, PITCH * 4, namespace=ns, integrity_mode="standard",
                                         packed_intervals=False, profile=True)


def mock_endpoint(cfg):
    return Endpoint(cfg, _test_provider=True)


def setup_mock(root, include, *, bonding=False):
    repo = Path(__file__).resolve().parents[1]
    native = repo / "hisparse_onload/native"
    tests = repo / "onload_tests"
    lib = root / "mock.so"
    providers = ["-DHISPARSE_WITH_LAB_BONDING=1", tests / "lab_bonding_provider.c"] if bonding else []
    subprocess.run(["cc", "-std=gnu11", "-O1", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
                    "-pthread", "-Wl,-Bsymbolic", "-DLAB_MOCK_PROVIDER", "-I" + str(include), "-I" + str(native),
                    native / "lab_endpoint.c", native / "lab_batch.c", native / "urma_host_cache.c",
                    tests / "test_lab_endpoint.c", tests / "lab_mock_provider.c", *providers, "-o", lib], check=True)
    cert, key = root / "tls.pem", root / "tls.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                    "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                    "-keyout", key, "-out", cert], check=True, stderr=subprocess.PIPE)
    digest = sha256(ssl.PEM_cert_to_DER_cert(cert.read_text())).hexdigest()
    return dict(library=str(lib), coherent_host=True, device="mock", eid_index=0, owner_id="B", depth=8,
                chain=4, max_sge=6, cq_batch=3, slab_bytes=1 << 20, max_pages=4, control_timeout_s=15,
                ca=str(cert), certificate=str(cert), private_key=str(key), server_name="localhost",
                peer_certificate_sha256=digest)


@contextmanager
def connected(cfg, ns, make_store, mode):
    with socket.create_server(("127.0.0.1", 0)) as listener, concurrent.futures.ThreadPoolExecutor(1) as executor:
        def serve():
            raw, _ = listener.accept()
            with raw, ctl.secure(raw, cfg, server=True) as sock:
                serve_session(sock, dict(cfg, eid_index=1), make_store, mock_endpoint)

        task = executor.submit(serve)
        with socket.create_connection(listener.getsockname()) as raw, ctl.secure(raw, cfg, server=False) as sock:
            session = DirectSession(cfg, ns, mode, ctl.Channel(sock), mock_endpoint(cfg), bytearray(cfg["slab_bytes"]))
            try:
                yield session
            finally:
                session.close()
        task.result(timeout=10)


class ControlTest(unittest.TestCase):
    def test_frames(self):
        a, b = socket.socketpair()
        with a, b:
            ctl.send(a, 1, b"foo")
            self.assertEqual(ctl.receive(b, 1), b"foo")
            ctl.send(a, 2, b"foo")
            with self.assertRaises(ValueError):
                ctl.receive(b, 3)
        for message in (b"W\0\0\0\0", b"W\0\0\0\1" + bytes(23)):
            with self.assertRaises(ValueError):
                ctl.unpack_write(message)

    def test_credit_validation(self):
        for bad in ({"source": "auto"}, {"chain": 33}, {"chain": 4, "depth": 3},
                    {"max_sge": 14}, {"max_pages": -2}, {"slab_bytes": 1},
                    {"tp_type": "auto"}, {"compact_io": 1}, {"binding_cache_entries": -1},
                    {"binding_cache_entries": 17}, {"binding_cache_entries": True}):
            with self.assertRaises(ValueError):
                settings(bad)

    def test_cache_is_session_local(self):
        self.assertEqual(settings({"binding_cache_entries": 0}), settings({"binding_cache_entries": 16}))

    def test_key_and_scope(self):
        kv = KV()
        ns = "lab-" + uuid4().hex
        a = store(kv, ns)
        owner = Owner({"owner_id": "B"}, a, None, "read")
        req = a.private_request()
        ref = req.put("object", bytes(PITCH))
        record = ref.to_dict()
        scope = req.store._source_scope
        for item in (["foreign", record], [scope, dict(record, op_id="other")],
                     [scope, dict(record, digest="0"*64)]):
            with self.assertRaises(ValueError):
                owner.prepare([item])
        self.assertEqual(a.window_used, 0)
        self.assertFalse(owner.pages)
        req.close()


@unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
class NativeLab(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.cfg = setup_mock(Path(tmp.name), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])

    def test_probe(self):
        with self.assertRaises(RuntimeError):
            Endpoint(self.cfg)
        for source in ("borrow", "arena"):
            for mode in ("read", "write"):
                with self.subTest(source=source, mode=mode):
                    ns = "lab-" + uuid4().hex
                    kv = KV()
                    a, b = store(kv, ns), store(kv, ns)
                    with connected(dict(self.cfg, source=source), ns, lambda _: b, mode) as session:
                        result = probe(a, session, mode, 3)
                    self.assertEqual(result["direct_transfers"], 10)
                    self.assertEqual(result["direct_source_copy_bytes"], 4 * PITCH if source == "arena" else 0)
                    self.assertEqual(result["direct_registrations"], 1)
                    self.assertEqual(result["direct_closed"], 1)
                    self.assertLess(result["direct_post_calls"], result["direct_wr_count"])
                    self.assertEqual((b.window_used, kv.objects), (0, {}))


    def test_two_windows_and_compact_rows(self):
        for mode in ("read", "write"):
            for compact in (False, True):
                with self.subTest(mode=mode, compact=compact):
                    ns = "lab-" + uuid4().hex
                    kv = KV()
                    a, b = store(kv, ns), store(kv, ns)
                    req = a.private_request()
                    values = [bytes([n]) * PITCH for n in (3, 7)]
                    refs = [req.put(str(i), x) for i, x in enumerate(values)]
                    cfg = dict(self.cfg, source="arena", tp_type="ctp", compact_io=compact)
                    with connected(cfg, ns, lambda _: b, mode) as s:
                        s.prepare([(req.store._source_scope, x) for x in refs])
                        half = s.config["slab_bytes"] // 2
                        spans = np.array([[0, 0, 0, 8], [1, 2048, 8, 16]], dtype=np.uint32)
                        for offset, cap in ((-1, half), (2*half, 1), (half, half+1), (0, 0), (0, 23)):
                            self.assertRaises(ValueError, s.transfer, refs, spans, offset=offset, capacity=cap)
                        for broken in (spans.astype(np.int64), spans[:, ::-1], spans[:, :3].copy()):
                            self.assertRaises(ValueError, s.transfer, refs, broken)
                        first = s.transfer(refs, spans, capacity=half)
                        self.assertEqual(bytes(first), values[0][:8] + values[1][:16])
                        for operation, args in ((s.retire, [refs[0]]), (s.prepare, [[]]), (s.close, [])):
                            self.assertRaises(DrainError, operation, *args)
                        self.assertRaises(DrainError, s.transfer, refs, spans, offset=half-1, capacity=half)
                        second = s.transfer(refs[::-1], spans, offset=half, capacity=half)
                        self.assertEqual(bytes(second), values[1][:8] + values[0][:16])
                        self.assertEqual(s.slab[:24], first)
                        self.assertEqual(s.slab[half:half+24], second)
                        s.release_buffer(half)
                        self.assertRaises(RuntimeError, s.release_buffer, half)
                        self.assertRaises(DrainError, s.transfer, refs, spans)
                        s.release_buffer()
                        self.assertEqual(s.stats()["direct_peak_slots"], 2)
                        self.assertGreater(s.stats()["direct_marshal_ns"], 0)
                        self.assertGreater(s.stats()["direct_native_ns"], 0)
                        self.assertEqual(s.stats()["direct_write_requests"], 2 if mode == "write" else 0)
                        if mode == "write":
                            self.assertGreater(s.stats()["direct_write_unpack_ns"], 0)
                            self.assertGreater(s.stats()["direct_write_encode_ns"], 0)
                            self.assertGreater(s.stats()["direct_write_rpc_ns"], 0)
                    req.close()
                    self.assertEqual((b.window_used, kv.objects), (0, {}))

    def test_ordered_binding_reuse_and_retirement(self):
        for mode in ("read", "write"):
            for source in ("arena", "borrow"):
                with self.subTest(mode=mode, source=source):
                    ns = "lab-" + uuid4().hex
                    kv = KV()
                    a, b = store(kv, ns), store(kv, ns)
                    req = a.private_request()
                    p = bytes(range(256)) * (PITCH // 256 + 1)
                    x, y = (req.put(str(i), bytes([i]) + p[:PITCH-1]) for i in (1, 2))
                    scope = req.store._source_scope
                    cfg = dict(self.cfg, source=source, binding_cache_entries=2)
                    with connected(cfg, ns, lambda _: b, mode) as s:
                        s.prepare([(scope, x), (scope, y)])
                        spans = np.array([(0, 0, 0, 1), (1, 0, 1, 1)], dtype=np.uint32)
                        order = [x, y]
                        self.assertEqual(s.transfer(order, spans), b"\x01\x02")
                        s.release_buffer()
                        old = _write_request([s.table[x], s.table[y]], spans, 0, 2, True)
                        first = s.batches.entries[0][1]
                        field = "native" if mode == "read" else "ticket_bytes"
                        packed = getattr(first, field)
                        order.reverse()
                        self.assertEqual(s.transfer(order, spans), b"\x02\x01")
                        s.release_buffer()
                        spans[0, 1] = 9
                        self.assertEqual(s.transfer([x, y], spans), b"\x08\x02")
                        s.release_buffer()
                        self.assertIs(getattr(s.batches.entries[0][1], field), packed)
                        self.assertEqual(s.stats()["direct_binding_cache_hits"], 1)
                        self.assertEqual(s.transfer([y], [(0, 0, 0, 1)]), b"\x02")
                        s.release_buffer()
                        self.assertEqual(s.stats()["direct_binding_cache_evictions"], 1)
                        s.retire(x)
                        self.assertEqual(s.stats()["direct_binding_cache_invalidations"], 1)
                        self.assertRaises(KeyError, s.transfer, [x, y], spans)
                        self.assertEqual(s.transfer([y], [(0, 0, 0, 1)]), b"\x02")
                        s.release_buffer()
                        self.assertEqual(s.stats()["direct_binding_cache_hits"], 2)
                        s.prepare([(scope, x)])
                        if mode == "write":
                            self.assertRaises(ctl.Rejected, s._request, old)
                        self.assertEqual(s.transfer([x, y], spans), b"\x08\x02")
                        s.release_buffer()
                        self.assertIsNot(s.batches.entries[0][1], first)
                    stats = s.stats()
                    self.assertEqual(stats["direct_binding_cache_entries"], 0)
                    self.assertEqual(stats["direct_binding_cache_misses"], 4)
                    for k in ("lookup_ns", "validate_ns", "prepare_rpc_ns", "install_ns", "marshal_ns"):
                        self.assertGreater(stats["direct_" + k], 0)
                    if mode == "read":
                        self.assertLessEqual(stats["direct_native_validate_ns"], stats["direct_native_ns"])
                    else:
                        self.assertLessEqual(stats["direct_owner_native_validate_ns"], stats["direct_native_ns"])
                        for k in ("binding_cache_hits", "binding_cache_misses", "binding_cache_invalidations"):
                            self.assertEqual(stats["direct_owner_" + k], stats["direct_" + k])
                        self.assertGreater(stats["direct_owner_lookup_ns"], 0)
                    req.close()
                    self.assertEqual((b.window_used, kv.objects), (0, {}))

    def test_no_reuse(self):
        ns = "lab-" + uuid4().hex
        kv = KV()
        a, b = store(kv, ns), store(kv, ns)
        req = a.private_request()
        ref = req.put("x", bytes(PITCH))
        with connected(dict(self.cfg, binding_cache_entries=0), ns, lambda _: b, "write") as s:
            s.prepare([(req.store._source_scope, ref)])
            for _ in range(2):
                self.assertEqual(s.transfer([ref], [(0, 0, 0, 4)]), bytes(4))
                s.release_buffer()
            self.assertFalse(s.batches.entries)
        self.assertEqual(s.stats()["direct_binding_cache_hits"], 0)
        self.assertEqual(s.stats()["direct_owner_binding_cache_misses"], 2)
        req.close()

    def test_native_validation_precedes_first_post(self):
        for mode in ("read", "write"):
            ns = "lab-" + uuid4().hex
            kv = KV()
            a, b = store(kv, ns), store(kv, ns)
            req = a.private_request()
            ref = req.put("immutable", bytes([42]) * PITCH)
            with connected(self.cfg, ns, lambda _: b, mode) as s:
                s.prepare([(req.store._source_scope, ref)])
                for invalid in ((1, 0, 8, 8), (0, PITCH, 8, 8), (0, 64, 9, 8), (0, 64, 7, 8),
                                (0, 0, 8, 0)):
                    spans = np.array([(0, 0, 0, 8), invalid], dtype=np.uint32)
                    self.assertRaises(OSError if mode == "read" else ctl.Rejected, s.transfer, [ref], spans)
                    self.assertFalse(s.active)
                    self.assertEqual(bytes(s.slab[:32]), bytes(32))
                if mode == "write":
                    for bad in (b"W", b"W" + bytes(16), b"W" + bytes(20)):
                        self.assertRaises(ctl.Rejected, s._request, bad)
                self.assertEqual(s.transfer([ref], [(0, 0, 0, 4)]), bytes([42]) * 4)
                s.release_buffer()
            req.close()

    def test_single_issuer_limits_replacement_and_release(self):
        ns = "lab-" + uuid4().hex
        kv = KV()
        a, b = store(kv, ns), store(kv, ns)
        request = a.private_request()
        self.addCleanup(request.close)
        x, y = (request.put(str(i), bytes([i]) * PITCH) for i in (1, 2))
        scope = request.store._source_scope
        with connected(dict(self.cfg, max_pages=1), ns, lambda _: b, "read") as session:
            session.prepare([(scope, x), (scope, x)])
            session.prepare([(scope, x)])
            self.assertEqual(b.window_used, PITCH)
            self.assertEqual(session.stats()["direct_prepare_calls"], 1)
            self.assertRaises(BufferError, session.prepare, [(scope, y)])
            for bad in ((1, 0, 0, 1), (0, PITCH, 0, 1), (0, 0, 1, 1), (0, 0, 0, 0)):
                self.assertRaises(ValueError, session.transfer, [x], [bad])
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                future = pool.submit(session.transfer, [x], [(0, 0, 0, 4)])
                self.assertRaises(RuntimeError, future.result)
            self.assertEqual(session.transfer([x], [(0, 0, 0, 4)]), bytes([1]) * 4)
            self.assertRaises(DrainError, session.retire, x)
            self.assertRaises(DrainError, session.close)
            session.release_buffer()
            session.retire(x)
            self.assertEqual(b.window_used, 0)
            session.prepare([(scope, y)])
            self.assertRaises(KeyError, session.transfer, [x], [(0, 0, 0, 4)])
            self.assertEqual(session.transfer([y], [(0, 0, 0, 4)]), bytes([2]) * 4)
            session.release_buffer()
        self.assertEqual(b.window_used, 0)

    def test_rollback_and_stale_write(self):
        ns = "lab-" + uuid4().hex
        kv = KV()
        a, b = store(kv, ns), store(kv, ns)
        request = a.private_request()
        self.addCleanup(request.close)
        x, y = (request.put(str(i), bytes([i]) * PITCH) for i in (1, 2))
        scope = request.store._source_scope
        with connected(self.cfg, ns, lambda _: b, "write") as session:
            data = kv.objects[y.key]
            kv.objects[y.key] = bytes(PITCH)
            self.assertRaises(ctl.Rejected, session.prepare, [(scope, x), (scope, y)])
            self.assertEqual(b.window_used, 0)
            self.assertFalse(session.table)
            kv.objects[y.key] = data
            session.prepare([(scope, x)])
            old = session.table[x].ticket
            session.retire(x)
            session.prepare([(scope, y)])
            self.assertNotEqual(old, session.table[y].ticket)
            invalid = ctl.write_request([old], [(0, 0, 0, 4)])
            self.assertRaises(ctl.Rejected, session._request, invalid)
            self.assertEqual(session.transfer([y], [(0, 0, 0, 4)]), bytes([2]) * 4)
            session.release_buffer()
