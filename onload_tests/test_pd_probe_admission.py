from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import DrainError
from hisparse_onload.ops import _quarantined

from . import r9_pd_probe as probe


class ProbeAdmissionTests(TestCase):
    def admission_error(self, error):
        producer, consumer, dma, fixture = probe._open("required", None, None)
        window = Mock()
        window.__getitem__ = Mock(return_value=Mock())
        stream = Mock()
        torch = SimpleNamespace(cuda=SimpleNamespace(current_stream=lambda device: stream))

        def prepare(target, *, stream):
            self.assertIs(target, window)
            self.assertEqual(len(fixture.regions), 4)
            self.assertEqual(len(fixture.imported), 4)
            raise error

        binder = Mock(wraps=consumer._hisparse_pull.bind, spec=["prepare_gpu"])
        binder.prepare_gpu = Mock(side_effect=prepare)
        consumer._hisparse_pull.bind = binder
        with patch.object(probe, "_open", return_value=(producer, consumer, dma, None)), \
                patch.object(probe, "aligned_gpu_storage", return_value=window), \
                patch.dict("sys.modules", torch=torch):
            with self.assertRaises(type(error)) as raised:
                probe.run("required", 1)
        self.assertIs(raised.exception, error)
        binder.prepare_gpu.assert_called_once_with(window, stream=stream)
        stream.synchronize.assert_called_once_with()
        return fixture

    def test_map_failure_releases_grants_and_aborts_before_ack(self):
        fixture = self.admission_error(PermissionError("unsupported BAR1 mapping"))
        self.assertFalse(fixture.regions or fixture.imported or fixture.objects)
        self.assertFalse(any(fixture.refcounts.values()))

    def test_undrained_gpu_mapping_preserves_leases(self):
        start = len(_quarantined)
        try:
            fixture = self.admission_error(DrainError("undrained"))
            self.assertEqual(len(_quarantined), start + 1)
            self.assertTrue(fixture.regions and fixture.imported and fixture.objects)
        finally:
            del _quarantined[start:]
