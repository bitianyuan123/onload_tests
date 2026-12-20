import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hisparse_onload import providers
from onload_tests import provider_preflight as preflight


class TestProviderPreflight(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.config = Path(temp.name) / 'config.json'
        self.spec = dict(local={'host': 'private-reader'}, owner={'host': 'private-owner'},
                         namespace='private-namespace', window_bytes=128, rh2d_provider='multirail',
                         client_options_file=str(Path(temp.name) / 'private-credentials'),
                         rh2d_multirail=dict(rails=['private-rail'], transport='registered', transport_options=dict(
                             owner_endpoint='private-owner-plugin', destination_exporter='private-gpu-plugin')))
        self.sdk = SimpleNamespace(private_request=Mock(), acquire_read=Mock(), acquire_device_read=Mock(),
                                   device_read_stats=Mock())
        self.cuda = Mock(return_value=True)
        self.modules = {'torch': SimpleNamespace(__version__='2.6', version=SimpleNamespace(cuda='12.4'),
                                                 cuda=SimpleNamespace(is_available=self.cuda)),
                        'yr.datasystem.hisparse': SimpleNamespace(HiSparseStore=self.sdk),
                        'yr.datasystem.kv_client': SimpleNamespace(KVClient=Mock()),
                        'hisparse_onload.bridge': SimpleNamespace(open_store=Mock(), PageTransfer=Mock()),
                        'hisparse_onload.providers': providers}
        self.entry = SimpleNamespace(dist=SimpleNamespace(version='1.2'), load=Mock())
        self.entry_points = self.enter_patch(patch.object(preflight.metadata, 'entry_points', return_value=[self.entry]))
        self.enter_patch(patch.object(preflight.metadata, 'version', return_value='0.1'))
        self.imports = self.enter_patch(patch.object(preflight, 'import_module', side_effect=self.modules.__getitem__))

    def enter_patch(self, patcher):
        self.addCleanup(patcher.stop)
        return patcher.start()

    def run_mode(self, mode):
        self.config.write_text(json.dumps(self.spec))
        output = StringIO()
        with redirect_stdout(output):
            rc = preflight.main(['--config', str(self.config), '--mode', mode])
        self.assertNotIn('private-', output.getvalue())
        self.assertNotIn(str(self.config.parent), output.getvalue())
        self.modules['hisparse_onload.bridge'].open_store.assert_not_called()
        self.modules['yr.datasystem.kv_client'].KVClient.assert_not_called()
        self.entry.load.assert_not_called()
        report = json.loads(output.getvalue())
        self.assertIs(report['live_transfer_verified'], False)
        return rc, report

    def test_same_config_independent_modes_no_plugin_load_or_credential_access(self):
        read_paths = []
        read_text = Path.read_text

        def only_config(path, **options):
            read_paths.append(path)
            return read_text(path, **options)

        with patch.object(Path, 'read_text', only_config):
            self.assertEqual(self.run_mode('staged')[0], 0)
            self.entry_points.assert_not_called()
            rc, result = self.run_mode('required')
        self.assertEqual(rc, 0)
        self.assertEqual(read_paths, [self.config, self.config])
        self.assertEqual([args.kwargs['group'] for args in self.entry_points.call_args_list], [
            'hisparse_onload.rail_transports', 'hisparse_onload.owner_endpoints', 'hisparse_onload.destination_exporters'])
        self.assertEqual([r['version'] for r in result['checks'] if r.get('detail') == 'entry_point_metadata'],
                         ['1.2'] * 3)

    def test_missing_site_endpoint_is_blocked(self):
        self.entry_points.side_effect = [[self.entry], [], [self.entry]]
        rc, report = self.run_mode('required')
        self.assertEqual((rc, report['status']), (77, 'BLOCKED'))
        self.assertIn({'check': 'hisparse_onload.owner_endpoints', 'status': 'BLOCKED',
                       'detail': 'entry_point_missing'}, report['checks'])

    def test_ambiguous_installation_takes_precedence_over_missing_cuda(self):
        self.cuda.return_value = False
        self.entry_points.side_effect = [[self.entry, self.entry], [], []]
        rc, report = self.run_mode('required')
        self.assertEqual((rc, report['status']), (1, 'FAILED'))
        self.assertEqual({r['detail'] for r in report['checks'] if r['status'] in ('BLOCKED', 'FAILED')},
                         {'ambiguous_entry_point', 'entry_point_missing', 'cuda_unavailable'})

    def test_old_sdk_and_source_checkouts(self):
        with patch.dict(self.spec["rh2d_multirail"], device_gather_limit=4):
            self.assertEqual(self.run_mode("staged")[0], 0)
            rc, report = self.run_mode("required")
            self.assertEqual(rc, 77)
            self.assertTrue(any(r.get("missing") == ["gather_device_batch"] for r in report["checks"]))
        del self.sdk.acquire_device_read
        preflight.metadata.version.side_effect = preflight.metadata.PackageNotFoundError
        self.assertEqual(self.run_mode('staged')[0], 0)
        rc, report = self.run_mode('required')
        self.assertEqual(rc, 77)
        self.assertTrue(any(r.get('missing') == ['acquire_device_read'] for r in report['checks']))

    def test_bad_registered_selectors(self):
        self.spec['rh2d_multirail']['transport_options']['extra-private-option'] = 'private-value'
        self.assertEqual(self.run_mode('staged')[0], 0)
        self.assertEqual(self.run_mode('required')[0], 1)

    def test_unknown_multirail_option_and_duplicate_rails(self):
        options = self.spec['rh2d_multirail']
        for changes in ({'private-typo': 2}, {'rails': ['private-rail', 'private-rail']},
                        {'device_gather_limit': 65}, {'device_gather_limit': True},
                        {'batch_routing': 'invalid'}, {'batch_routing': 'contiguous'}):
            with self.subTest(changes=changes):
                self.spec['rh2d_multirail'] = {**options, **changes}
                self.assertEqual(self.run_mode('required')[0], 1)
                self.entry_points.assert_not_called()

    def test_required_without_provider_or_declared_native_api_is_unconfirmed(self):
        self.spec.pop('rh2d_provider')
        self.spec.pop('rh2d_multirail')
        self.modules['yr.datasystem.kv_client'].KVClient = Mock(spec=[])
        rc, report = self.run_mode('required')
        self.assertEqual(rc, 77)
        self.assertIn({'check': 'native_device_reader', 'status': 'BLOCKED',
                       'detail': 'native_capability_unconfirmed_without_session'}, report['checks'])

    def test_legacy_provider_and_broken_import(self):
        self.spec.pop('rh2d_multirail')
        self.spec['rh2d_provider'] = 'private-existing-provider'
        self.assertEqual(self.run_mode('required')[0], 0)
        self.entry_points.assert_called_once_with(group='hisparse_onload.device_reads', name='private-existing-provider')
        self.imports.side_effect = OSError('private-module-path')
        self.assertEqual(self.run_mode('required')[0], 1)

    def test_staged_reports_absent_sdk_and_gpu_without_touching_rh2d_dependencies(self):
        self.imports.side_effect = ModuleNotFoundError('private-dependency')
        rc, report = self.run_mode('staged')
        self.assertEqual((rc, report['status']), (77, 'BLOCKED'))
        self.entry_points.assert_not_called()


if __name__ == '__main__':
    unittest.main()
