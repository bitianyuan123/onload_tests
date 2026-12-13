import contextlib
import io
import json
from pathlib import Path
import shlex
import tempfile
import unittest
from unittest.mock import patch

from . import capacity_sweep as sweep
from . import replay


GIB = 1 << 30
ARGS = ['--host-limit-bytes', str(26 * GIB), '--a-non-kv-reserve-bytes', str(5 * GIB),
        '--pool-window-bytes', str(64 << 20), '--pool-budget-bytes', str(48 * GIB),
        '--context-rows', '65536', '--active-high', '4']
RUN = ['--cgroup', '/sys/fs/cgroup/test', '--a-worker-pid', '10', '--owner-id', 'B', '--consumer-id', 'A',
       '--environment-id', 'env', '--config', '/unused', '--deployment-manifest', '/manifest',
       '--evidence-key-file', '/key']


def invoke(*args):
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = sweep.main(list(args))
    return code, stdout.getvalue().strip() or stderr.getvalue().strip()


class TestCapacitySweep(unittest.TestCase):
    def test_full_size_sweep_and_controls_need_no_allocation(self):
        code, stdout = invoke('plan', *ARGS, '--context-rows', '8192', '--active-high', '2')
        self.assertEqual(code, 0, stdout)
        plan = json.loads(stdout)
        self.assertEqual(len(plan['order']), len(sweep.PHASES) * len(sweep.VARIANTS))
        self.assertEqual(len(plan['points']), 4)
        p = plan['points'][0]
        self.assertEqual(p['request_kv_bytes'], 10 * GIB)
        self.assertEqual(p['object_bytes'], 1 << 20)
        self.assertEqual(p['local_admission_by_budget'], 2)
        self.assertEqual(p['planned_high_history_bytes'], 40 * GIB)
        self.assertTrue(p['planned_high_exceeds_hard_limit'])
        self.assertFalse(plan['points'][1]['planned_high_exceeds_hard_limit'])
        for name, v in p['variants'].items():
            self.assertEqual(v['max_active'], 1 if name == 'local-serial' else 2 if name.endswith('low') else 4)
            self.assertEqual(v['batch_size'], 1 if name == 'local-serial' else 4)
            self.assertEqual(v['blockers'], [])

    def test_budget_failures_are_explicit_per_arm(self):
        code, output = invoke('plan', *ARGS, '--pool-window-bytes', '1', '--active-low', '3')
        self.assertEqual(code, 0)
        p = json.loads(output)['points'][0]
        self.assertFalse(p['variants']['local-serial']['blockers'])
        self.assertTrue(p['variants']['local-low']['blockers'])
        for name in ('staged-low', 'required-low', 'staged-high', 'required-high'):
            self.assertTrue(p['variants'][name]['blockers'])
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp, p['cell'])
            sweep.freeze_point(directory, p)
            code, _ = invoke('run', '--point', str(directory / 'point.json'), '--phase', 'check', '--variant',
                             'staged-high', *RUN, '--print-command')
            self.assertEqual(code, 2)

    def test_printed_commands_parse_and_page_shapes_match_replay(self):
        with tempfile.TemporaryDirectory() as root:
            for layout in ('padded', 'split-kv', 'head-major', 'plane-major', 'linear'):
                root_dir = Path(root, layout)
                code, stdout = invoke('plan', *ARGS, '--layout', layout, '--out', str(root_dir))
                p = json.loads(stdout)['points'][0]
                point = root_dir / p['cell'] / 'point.json'
                for variant in sweep.VARIANTS:
                    with self.subTest(layout=layout, variant=variant):
                        code, command = invoke('run', '--point', str(point), '--phase', 'r2', '--variant', variant,
                                               *RUN, '--print-command')
                        self.assertEqual(code, 0, command)
                        cmd = shlex.split(command)
                        flags = cmd[cmd.index('onload_tests.replay') + 1:]
                        args = replay.parser(flags).parse_args(flags + ['--describe'])
                        spec = p['variants'][variant]
                        for key in ('batch_size', 'io_workers', 'max_active'):
                            self.assertEqual(getattr(args, key), spec[key])
                        self.assertEqual(cmd[cmd.index('--arm') + 1], spec['arm'])
                        self.assertFalse(args.verify)
                        if spec['mode'] == 'local':
                            self.assertEqual((args.local_copy, args.local_memory), ('packed', 'pinned'))
                        else:
                            self.assertEqual((args.mode, args.config), (spec['mode'], Path('/unused')))
                        # The replay's real KVShape is the source of truth for full allocations.
                        described = replay.execute(args)
                        self.assertEqual(described['request_kv_bytes'], p['request_kv_bytes'])
                        self.assertEqual(described['workload'], p['workload'])
                self.assertEqual(invoke('plan', *ARGS, '--layout', layout, '--out', str(root_dir))[0], 0)
                self.assertEqual(invoke('plan', *ARGS, '--layout', layout, '--steps', '2', '--out', str(root_dir))[0], 2)

    def test_small_histories_are_materialized_by_the_replay_on_cpu(self):
        plan_flags = ['--host-limit-bytes', '1600', '--a-non-kv-reserve-bytes', '256', '--pool-budget-bytes', '8192',
                      '--pool-window-bytes', '256', '--context-rows', '17', '--active-high', '4', '--requests', '4',
                      '--layers', '2', '--steps', '3', '--page-rows', '8', '--heads', '1', '--head-dim', '4',
                      '--hot-rows', '4', '--topk', '2', '--pattern', 'controlled', '--miss-count', '1']
        p = json.loads(invoke('plan', *plan_flags)[1])['points'][0]
        per = 3 * 8 * 16 * 2
        self.assertEqual(p['request_kv_bytes'], per)
        shared = [part for key, value in (p['shape'] | p['workload']).items() if value is not None
                  for part in ('--' + key.replace('_', '-'), str(value))]
        traces = set()
        for backend, arm in [('local', 'local-serial'), ('fixture', 'staged-low'), ('fixture', 'staged-high')]:
            v = p['variants'][arm]
            args = shared + ['--backend', backend, '--device', 'cpu', '--max-active', str(v['max_active']),
                             '--batch-size', str(v['batch_size']), '--io-workers', str(v['io_workers']), '--verify']
            run = replay.execute(replay.parser(args).parse_args(args))
            traces.add(run['capacity']['trace_id'])
            data = run['data']
            self.assertEqual(data['created_object_bytes'], 4 * per)
            self.assertEqual(data['verified_attention_outputs'], 24)
            self.assertEqual(data['peak_local_source_bytes'] + data['peak_pool_source_bytes'], v['max_active'] * per)
            self.assertEqual(data['selected_onload_bytes'], 4 * 2 * (2 + 1 + 1) * 16)
        self.assertEqual(len(traces), 1)

    def test_saved_point_cannot_override_the_calculated_limits(self):
        with tempfile.TemporaryDirectory() as root:
            invoke('plan', *ARGS, '--out', root)
            path = Path(root, 'ctx-65536-high-4', 'point.json')
            point = sweep.read_point(path)
            point['variants']['local-low']['max_active'] = 4
            path.write_text(json.dumps(point))
            code, why = invoke('run', '--point', str(path), '--phase', 'r1', '--variant', 'local-low',
                               *RUN, '--print-command')
            self.assertEqual(code, 2)
            self.assertIn('budgets', why)

    def test_resource_mismatch_prevents_replay(self):
        with tempfile.TemporaryDirectory() as root:
            invoke('plan', *ARGS, '--out', root)
            point = Path(root, 'ctx-65536-high-4', 'point.json')
            with (patch.object(sweep.replay_pressure, 'read_limit', return_value=1),
                  patch.object(sweep.replay_pressure, 'main') as capture):
                code, why = invoke('run', '--point', str(point), '--phase', 'check', '--variant', 'local-low', *RUN)
                self.assertEqual(code, 2)
                self.assertIn('memory.max', why)
                capture.assert_not_called()

    def test_relabelled_route_and_logical_only_history_rejected(self):
        with tempfile.TemporaryDirectory() as root:
            options = invoke('plan', *ARGS, '--out', root)
            p = json.loads(options[1])['points'][0]
            directory = Path(root, p['cell'])
            n, per, high = p['workload']['requests'], p['request_kv_bytes'], p['requested_high_active']
            run = dict(mode='required', backend='datasystem', status='OK', verify=False, device='cuda',
                       layer_trace_enabled=False, local_copy=None, window_bytes=p['pool_window_bytes'],
                       **{k: p[k] for k in ('shape', 'workload', 'request_kv_bytes')},
                       **{k: p['variants']['required-high'][k] for k in ('max_active', 'batch_size', 'io_workers')},
                       capacity=dict(observed_peak_active=high, initial_kv_bytes_per_request=per,
                                     completed_requests=n, generated_tokens=n * p['workload']['steps']),
                       replay={}, data=dict(created_objects=n * p['objects_per_request'], created_object_bytes=n * per,
                                            peak_pool_source_bytes=high * per, peak_local_source_bytes=0,
                                            live_local_source_bytes=0, max_live_requests=high, miss_rows=1,
                                            selected_onload_bytes=p['selected_row_bytes']))
            record = dict(arm='pool-high', worker_count=1, returncode=0, run=run,
                          before=dict(limit_bytes=p['host_limit_bytes']), after=dict(limit_bytes=p['host_limit_bytes']))
            path = directory / 'r2-required-high.json'
            path.write_text(json.dumps(record))
            self.assertEqual(sweep.read_capture(directory, p, 'r2', 'required-high'), record)
            for section, key, value in ((run, 'mode', 'staged'), (run, 'window_bytes', 1),
                                        (run['data'], 'created_objects', 1), (run['data'], 'peak_pool_source_bytes', 1),
                                        (record['after'], 'limit_bytes', None)):
                with self.subTest(key=key):
                    original, section[key] = section[key], value
                    path.write_text(json.dumps(record))
                    with self.assertRaises(ValueError):
                        sweep.read_capture(directory, p, 'r2', 'required-high')
                    section[key] = original


if __name__ == '__main__':
    unittest.main()
