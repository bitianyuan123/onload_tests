from contextlib import nullcontext
import ctypes as C
from mmap import PAGESIZE
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import termios
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import client_gpu as gpu
from hisparse_onload.bar1_read import Bar1Window
from hisparse_onload.ops import DrainError
from hisparse_onload.registered_transport import BindRejected, BindUnsupported


class DriverTest(TestCase):
    def test_dma_buf_mmap_requires_driver_capability_and_pcie_flag(self):
        lib = Mock()
        with patch.object(C, "CDLL", return_value=lib):
            cuda = gpu._Cuda(True)
        target = SimpleNamespace(data_ptr=lambda: PAGESIZE, nbytes=PAGESIZE, device=SimpleNamespace(index=0))
        lib.cuDeviceGetAttribute.return_value = 0
        with self.assertRaises(BindUnsupported):
            cuda.export(target, False)
        lib.cuMemGetHandleForAddressRange.assert_not_called()

        def query(out, attribute, device):
            self.assertEqual((attribute, device), (152, 0))
            out._obj.value = 1
            return 0

        def export(out, address, size, handle, flags):
            self.assertEqual((address, size, handle, flags), (PAGESIZE, PAGESIZE, 1, 1))
            out._obj.value = 23
            return 0

        lib.cuDeviceGetAttribute.side_effect = query
        lib.cuMemGetHandleForAddressRange.side_effect = export
        self.assertEqual(cuda.export(target, False), 23)
        lib.cuFlushGPUDirectRDMAWrites.return_value = 801
        with self.assertRaises(DrainError):
            cuda.flush()
        lib.cuFlushGPUDirectRDMAWrites.assert_called_once_with(0, 100)

    def test_import_abi_layout_and_writable_ioctl_buffer(self):
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, read_fd)
        self.addCleanup(os.close, write_fd)
        os.write(write_fd, b"abi")
        for capacity, size in ((8, 152), (1022, 16376)):
            arg_type, command = gpu._IMPORT_ABIS[capacity]
            self.assertEqual(C.sizeof(arg_type), size)
            self.assertEqual((arg_type.addresses.offset, arg_type.lengths.offset), (24, 24 + capacity * 8))
            self.assertEqual(command, 0xc0004401 | (size << 16))
            arg = arg_type(fd=-1)
            self.assertEqual(gpu.fcntl.ioctl(read_fd, termios.FIONREAD, arg), 0)
            self.assertEqual(arg.fd, 3)
        with self.assertRaises(ValueError):
            gpu._import_abi(1023)

    def test_full_extent_required_on_extended_abi(self):
        arg_type, _ = gpu._IMPORT_ABIS[1022]
        size, start = 65536, 1 << 25
        arg = arg_type(nents=1022, reported=1022)
        for i in range(1022):
            arg.addresses[i], arg.lengths[i] = start + i * size, size
        total = size * 1022
        self.assertEqual(gpu._extent(arg, total, start, start + total - 1), 0)
        arg.addresses[-1] += 1
        with self.assertRaises(BindRejected):
            gpu._extent(arg, total, start, start + total - 1)
        arg.addresses[-1] -= 1
        for nents, reported in ((1022, 8), (1023, 1023), (0, 0)):
            arg.nents, arg.reported = nents, reported
            with self.assertRaises(BindRejected):
                gpu._extent(arg, total, start, start + total - 1)

    def test_non_linear_unreported_or_outside_pci_aperture_is_rejected(self):
        first, size = 1 << 25, 2 * PAGESIZE
        arg = gpu._Import(nents=2, reported=2)
        arg.addresses[0], arg.addresses[1] = first, first + PAGESIZE
        arg.lengths[0] = arg.lengths[1] = PAGESIZE
        self.assertEqual(gpu._extent(arg, size, first, first + size - 1), 0)
        for case in ("gap", "short", "truncated", "foreign", "error"):
            item = gpu._Import.from_buffer_copy(arg)
            if case == "gap":
                item.addresses[1] += PAGESIZE
            elif case == "short":
                item.lengths[1] -= 16
            elif case == "truncated":
                item.nents += 1
            elif case == "foreign":
                item.addresses[0] += 1 << 20
                item.addresses[1] += 1 << 20
            else:
                item.status = 5
            with self.subTest(case=case), self.assertRaises(BindRejected):
                gpu._extent(item, size, first, first + size - 1)


class ClientGpuTest(TestCase):
    def setUp(self):
        self.cuda = Mock()
        self.cuda.select.side_effect = lambda *args: nullcontext()
        self.fd = os.memfd_create("fixture")
        os.ftruncate(self.fd, PAGESIZE)
        self.addCleanup(os.close, self.fd)
        self.cuda.export.side_effect = lambda *_: os.dup(self.fd)
        self.target = SimpleNamespace(device="cuda:0", nbytes=PAGESIZE, data_ptr=lambda: 8 * PAGESIZE)
        self.stream = Mock()
        self.stream.query.return_value = True
        self.args = dict(kind="gpu", target=self.target, stream=self.stream, timeout_s=1)
        self.mapper = Mock()
        self.mapper.close.return_value = None
        self.release = Mock(return_value=None)
        self.mapper.map_bar1.return_value = Bar1Window("cuda:0", 7, 8 * PAGESIZE, 10 * PAGESIZE,
                                                       PAGESIZE, self.release)
        for change in (patch.object(gpu, "_Cuda", return_value=self.cuda),
                       patch.object(gpu, "_installed_factory", return_value=Mock(return_value=self.mapper)),
                       patch.object(gpu, "_quarantined", [])):
            change.start()
            self.addCleanup(change.stop)

    def bind(self, source):
        return source.map_bar1(self.target, stream=self.stream, rails=("r0",), generation=7)

    def test_direct_mmap_keeps_target_alive_until_registration_released(self):
        holder = gpu.open_gpu(dict(provider="dmabuf-mmap"))
        window = self.bind(holder)
        with self.assertRaises(BufferError):
            holder.close()
        C.memset(window.mapped_va, 0x5a, PAGESIZE)
        self.assertEqual(os.pread(self.fd, 1, 0), b"Z")
        holder.wait_reusable(**self.args)
        holder.confirm_drained(**self.args)
        self.assertEqual(self.cuda.flush.call_count, 2)
        self.stream.synchronize.assert_called_once()
        window.release()
        holder.close()
        holder.close()

    def test_single_window_exclusive_holder_and_explicit_kernel_release(self):
        calls = []

        def invoke(fd, op, arg=None):
            calls.append(op)
            if op == gpu._IMPORT:
                arg.nents = arg.reported = 1
                arg.addresses[0], arg.lengths[0] = 1 << 25, PAGESIZE
            return 0

        original = os.open

        def fake_open(path, flags):
            return os.dup(self.fd) if path == "/dev/dmabuf_import" else original(path, flags)

        with TemporaryDirectory() as temp:
            pci = Path(temp)
            self.cuda.pci_device.return_value = pci
            (pci / "resource").write_text("0 0 0\n02000000 020fffff 0\n")
            (pci / "resource1").write_bytes(bytes(PAGESIZE))
            with patch.object(gpu.os, "open", side_effect=fake_open), patch.object(gpu.fcntl, "ioctl", invoke):
                holder = gpu.open_gpu(dict(provider="dmabuf-single", options=dict(exclusive=True)))
                window = self.bind(holder)
                with self.assertRaises(BindRejected):
                    self.bind(holder)
                self.assertEqual(calls, [gpu._IMPORT])
                window.release()
                holder.close()
                self.assertEqual(calls, [gpu._IMPORT, gpu._RELEASE])

    def test_explicit_extended_abi_reconstructs_32_segments_and_never_probes(self):
        size, base, count = 65536, 1 << 25, 32
        self.target.nbytes = count * size
        settings = {"provider": "dmabuf-single", "options": {"exclusive": True, "import_sg_capacity": 1022}}
        arg_type, command = gpu._IMPORT_ABIS[1022]
        original = os.open
        calls = []

        def fake_open(path, flags):
            return os.dup(self.fd) if path == "/dev/dmabuf_import" else original(path, flags)

        def invoke(fd, operation, arg=None):
            calls.append(operation)
            if operation == gpu._RELEASE:
                return 0
            self.assertEqual(operation, command)
            self.assertIsInstance(arg, arg_type)
            if len(calls) > 1:
                raise OSError("incompatible ABI")
            arg.nents = arg.reported = count
            for i in range(count):
                arg.addresses[i], arg.lengths[i] = base + i * size, size
            return 0

        with TemporaryDirectory() as temp:
            pci = Path(temp)
            self.cuda.pci_device.return_value = pci
            (pci / "resource").write_text("0 0 0\n02000000 021fffff 0\n")
            (pci / "resource1").touch()
            os.truncate(pci / "resource1", count * size)
            with patch.object(gpu.os, "open", side_effect=fake_open), patch.object(gpu.fcntl, "ioctl", invoke):
                holder = gpu.open_gpu(settings)
                window = self.bind(holder)
                self.assertEqual(window.nbytes, count * size)
                window.release()
                with self.assertRaises(BindRejected):
                    self.bind(holder)
                holder.close()
        self.assertEqual(calls, [command, gpu._RELEASE, command, gpu._RELEASE])

    def test_reject_unrecognized_capacity_before_open(self):
        for capacity in (True, 0, 9, 1023, "1022", 1022.0):
            with self.subTest(capacity=capacity), self.assertRaises(ValueError):
                gpu.open_gpu({"provider": "dmabuf-single",
                              "options": {"exclusive": True, "import_sg_capacity": capacity}})
        self.cuda.export.assert_not_called()

    def test_stream_sync_requires_site_validation_and_post_cqe_synchronization(self):
        for opts in (dict(), dict(provider="dmabuf-single"), dict(provider="dmabuf-single", options={"exclusive": 1}),
                     dict(provider="dmabuf-mmap", options={"address": 32}), dict(provider="vendor", visibility="none"),
                     dict(provider="vendor", visibility="stream-sync"), dict(provider="vendor", validated_stream_sync=True)):
            with self.subTest(opts=opts), self.assertRaises(ValueError):
                gpu.open_gpu(opts)
        holder = gpu.open_gpu(dict(provider="vendor", visibility="stream-sync", validated_stream_sync=True))
        window = self.bind(holder)
        holder.wait_reusable(**self.args)
        holder.confirm_drained(**self.args)
        self.assertEqual(self.stream.synchronize.call_count, 2)
        self.cuda.flush.assert_not_called()
        window.release()
        self.release.assert_called_once()
        holder.close()
        self.mapper.close.assert_called_once()

    def test_failed_post_cqe_flush_quarantines_the_holder(self):
        holder = gpu.open_gpu(dict(provider="vendor"))
        window = self.bind(holder)
        self.cuda.flush.side_effect = RuntimeError("GPU detached")
        with self.assertRaises(DrainError):
            holder.confirm_drained(**self.args)
        with self.assertRaises(DrainError):
            window.release()
        with self.assertRaises(DrainError):
            holder.close()
        self.assertTrue(gpu._quarantined)
        self.release.assert_not_called()

    def test_timeout_or_destination_outside_window_cannot_become_visible(self):
        for case in ("timeout", "foreign"):
            with self.subTest(case=case):
                holder = gpu.open_gpu(dict(provider="vendor"))
                self.bind(holder)
                if case == "timeout":
                    self.stream.query.return_value = False
                    with self.assertRaises(DrainError):
                        holder.wait_reusable(**dict(self.args, timeout_s=0))
                else:
                    other = SimpleNamespace(device="cuda:0", nbytes=PAGESIZE, data_ptr=lambda: 9 * PAGESIZE)
                    with self.assertRaises(DrainError):
                        holder.confirm_drained(**dict(self.args, target=other))
                with self.assertRaises(DrainError):
                    holder.close()

    def test_unconfirmed_close_quarantines_window(self):
        holder = gpu.open_gpu(dict(provider="vendor"))
        window = self.bind(holder)
        self.release.return_value = False
        with self.assertRaises(DrainError):
            window.release()
        with self.assertRaises(DrainError):
            holder.close()
        self.mapper.close.assert_not_called()
