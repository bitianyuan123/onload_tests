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

from hisparse_onload import DrainError
from hisparse_onload import lab_control as ctl
from hisparse_onload.lab_direct import DirectSession, Owner, PITCH, serve_session, settings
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


def setup_mock(root, include):
    repo = Path(__file__).resolve().parents[1]
    native = repo / "hisparse_onload/native"
    tests = repo / "onload_tests"
    lib = root / "mock.so"
    subprocess.run(["cc", "-std=gnu11", "-O1", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
                    "-pthread", "-Wl,-Bsymbolic", "-DLAB_MOCK_PROVIDER", "-I" + str(include), "-I" + str(native),
                    native / "lab_endpoint.c", native / "lab_batch.c", native / "urma_host_cache.c",
                    tests / "test_lab_endpoint.c", tests / "lab_mock_provider.c", "-o", lib], check=True)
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
                    {"max_sge": 14}, {"max_pages": -2}, {"slab_bytes": 1}):
            with self.assertRaises(ValueError):
                settings(bad)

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
