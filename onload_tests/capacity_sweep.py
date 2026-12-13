"""Plan page-backed KV capacity controls and capture one replay in its own A cgroup."""

import argparse
import hashlib
from dataclasses import asdict
import json
import math
import os
from pathlib import Path
import shlex
import sys
from tempfile import NamedTemporaryFile

from . import replay_pressure
from .replay_workload import ReplaySpec


VARIANTS = ('local-serial', 'local-low', 'staged-low', 'required-low', 'staged-high', 'required-high')
PHASES = ('check', 'r1', 'r2', 'r3')


def job_order():
    orders = (VARIANTS, VARIANTS, VARIANTS[::-1], VARIANTS[3:] + VARIANTS[:3])
    return [dict(phase=phase, variant=variant) for phase, order in zip(PHASES, orders) for variant in order]


def verify_receipt(path):
    if path.with_suffix(".pending").exists():
        raise ValueError(f"{path}: scope has an unresolved attempt")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if path.with_suffix(".scope-ok").read_text().strip() != digest:
        raise ValueError(f"{path}: scope receipt differs from capture")


def point_name(rows, active):
    return f'ctx-{rows}-high-{active}'


def make_point(a, rows, high):
    if min(a.host_limit_bytes, a.pool_budget_bytes, a.pool_window_bytes, a.page_rows, a.heads, a.head_dim,
           a.batch_size, a.io_workers) <= 0 or a.a_non_kv_reserve_bytes < 0:
        raise ValueError('use positive capacities, dimensions and concurrency, and a nonnegative non-KV reserve')
    if not 2 <= high <= a.requests or (a.active_low is not None and not 1 <= a.active_low < high):
        raise ValueError('expected 1 <= low < high <= requests with high >= 2')
    if a.steps < 2 or (a.ttft_slo_ms is None) != (a.tpot_slo_ms is None):
        raise ValueError('use at least two steps and specify both SLO thresholds or neither')
    if a.ttft_slo_ms is not None and not all(math.isfinite(v) and v > 0 for v in (a.ttft_slo_ms, a.tpot_slo_ms)):
        raise ValueError('SLO thresholds must be finite and positive')
    workload = ReplaySpec(requests=a.requests, steps=a.steps, layers=a.layers, context_rows=rows, topk=a.topk,
                          hot_rows=a.hot_rows, seed=a.seed, pattern=a.pattern, miss_count=a.miss_count,
                          arrival_interval_ms=a.arrival_interval_ms, locality_rows=a.locality_rows,
                          hotspot_fraction=a.hotspot_fraction)
    shape = {k: getattr(a, k) for k in ('layout', 'dtype', 'heads', 'head_dim', 'page_rows')}
    row_bytes = 2 * a.heads * a.head_dim * (4 if a.dtype == 'float32' else 2)
    page_bytes = (row_bytes + (64 if a.layout == 'padded' else 0)) * a.page_rows
    objects_per_page = 2 if a.layout == 'split-kv' else 1
    pages = ((rows + a.page_rows - 1) // a.page_rows) * a.layers
    per = pages * page_bytes
    available = a.host_limit_bytes - a.a_non_kv_reserve_bytes
    scratch = (row_bytes + 8) * workload.hot_rows if a.local_copy == 'packed' else 0
    fit = max(0, available // (per + scratch))
    low = a.active_low if a.active_low is not None else min(high - 1, max(1, fit))
    variants = {}
    for variant in VARIANTS:
        mode, level = variant.split('-')
        n = 1 if level == 'serial' else high if level == 'high' else low
        blockers = []
        if mode == 'local':
            if n > fit:
                blockers.append('pinned histories and packing buffers exceed the available A budget')
        else:
            if n * per > a.pool_budget_bytes:
                blockers.append('resident pool histories exceed the declared B KV budget')
            if a.pool_window_bytes < page_bytes // objects_per_page or a.pool_window_bytes > available:
                blockers.append('A SDK window must fit one full object and the remaining host budget')
        variants[variant] = dict(arm='local-low' if mode == 'local' else f'pool-{level}', mode=mode,
                                 max_active=n, batch_size=1 if level == 'serial' else a.batch_size,
                                 io_workers=1 if level == 'serial' else a.io_workers,
                                 local_copy=a.local_copy if mode == 'local' else None, blockers=blockers)
    return dict(schema=1, cell=point_name(rows, high), workload=asdict(workload), shape=shape, variants=variants,
                host_limit_bytes=a.host_limit_bytes, a_non_kv_reserve_bytes=a.a_non_kv_reserve_bytes,
                pool_window_bytes=a.pool_window_bytes, pool_budget_bytes=a.pool_budget_bytes,
                selected_row_bytes=row_bytes, object_bytes=page_bytes // objects_per_page,
                objects_per_request=pages * objects_per_page, request_kv_bytes=per,
                local_packed_scratch_per_request=scratch, local_admission_by_budget=fit,
                requested_low_active=a.active_low, requested_high_active=high, planned_high_history_bytes=high * per,
                planned_high_exceeds_hard_limit=high * per > a.host_limit_bytes,
                total_history_bytes_created_per_arm=a.requests * per,
                ttft_slo_ms=a.ttft_slo_ms, tpot_slo_ms=a.tpot_slo_ms)


def read_point(path):
    point = json.loads(path.read_text())
    if point.get('schema') != 1:
        raise ValueError('unsupported capacity point schema')
    low = point['variants']['local-low']
    workload = point['workload']
    settings = argparse.Namespace(**workload, **point['shape'], active_low=point['requested_low_active'],
                                  io_workers=low['io_workers'], batch_size=low['batch_size'], local_copy=low['local_copy'],
                                  **{k: point[k] for k in ('host_limit_bytes', 'a_non_kv_reserve_bytes',
                                                           'pool_window_bytes', 'pool_budget_bytes',
                                                           'ttft_slo_ms', 'tpot_slo_ms')})
    expected = make_point(settings, workload['context_rows'], point['requested_high_active'])
    if point != expected or path.parent.name != expected['cell']:
        raise ValueError('capacity point differs from its budgets, workload or directory')
    return point


def freeze_point(directory, point):
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / 'point.json'
    with NamedTemporaryFile(mode='w', dir=directory, encoding='utf-8', delete=False) as tmp:
        temp_path = Path(tmp.name)
        json.dump(point, tmp, allow_nan=False, indent=2)
        tmp.write('\n')
    try:
        try:
            os.link(temp_path, target)
        except FileExistsError:
            if json.loads(target.read_text()) != point:
                raise ValueError(f'{target}: collection already has different conditions; use a new output directory')
    finally:
        temp_path.unlink()


def capture_args(a, directory, point):
    spec = point['variants'][a.variant]
    if spec['blockers']:
        raise ValueError(f"{a.variant}: {'; '.join(spec['blockers'])}")
    pids = a.a_worker_pid
    if min(pids) <= 0 or len(set(pids)) != len(pids) or a.owner_id == a.consumer_id:
        raise ValueError('worker PIDs must be positive and distinct; A and B IDs must differ')
    mode = spec['mode']
    if mode == 'local':
        source = ['--backend', 'local', '--local-memory', 'pinned', '--local-copy', spec['local_copy']]
    else:
        source = ['--backend', 'datasystem', '--mode', mode, '--config', str(a.config), '--owner-id', a.owner_id,
                  '--consumer-id', a.consumer_id, '--deployment-manifest', str(a.deployment_manifest),
                  '--evidence-key-file', str(a.evidence_key_file)]
    workload = point['workload']
    flags = {**point['shape'], **{k: v for k, v in workload.items() if k != 'arrival_offsets_ms'},
             **{k: spec[k] for k in ('max_active', 'batch_size', 'io_workers')},
             **{k: point[k] for k in ('ttft_slo_ms', 'tpot_slo_ms')}}
    dest = directory / f'{a.phase}-{a.variant}.json'
    return ['capture', '--arm', spec['arm'], '--output', str(dest), '--environment-id', a.environment_id,
            '--cgroup', str(a.cgroup), *[s for pid in pids for s in ('--a-worker-pid', str(pid))],
            '--', sys.executable, '-m', 'onload_tests.replay', '--device', 'cuda', *source,
            *[s for k, v in flags.items() if v is not None for s in ('--' + k.replace('_', '-'), str(v))],
            '--verify' if a.phase == 'check' else '--no-verify']


def read_capture(directory, point, phase, variant):
    record = json.loads((directory / f'{phase}-{variant}.json').read_text())
    s = point['variants'][variant]
    run = record.get('run') or {}
    local = s['mode'] == 'local'
    if (record.get('returncode') != 0 or run.get('status') != 'OK' or s['blockers']
            or run.get('mode') != s['mode'] or run.get('backend') != ('local' if local else 'datasystem')
            or run.get('device') != 'cuda' or run.get('verify') is not (phase == 'check')
            or run.get('layer_trace_enabled') or record.get('arm') != s['arm'] or record.get('local_client_only')
            or not record.get('worker_count')):
        raise ValueError(f'{phase}-{variant}: unexpected route, phase, accounting or unsuccessful capture')
    for k in ('workload', 'shape', 'request_kv_bytes'):
        if run[k] != point[k]:
            raise ValueError(f'{phase}-{variant}: planned {k} differs from replay')
    for k in ('max_active', 'batch_size', 'io_workers', 'local_copy'):
        if run[k] != s[k]:
            raise ValueError(f'{phase}-{variant}: planned {k} differs from replay')
    if local and run.get('local_memory') != 'pinned':
        raise ValueError('local history must be pinned')
    if not local and run['window_bytes'] != point['pool_window_bytes']:
        raise ValueError('actual A SDK window differs from the plan')
    if any(record.get(boundary, {}).get('limit_bytes') != point['host_limit_bytes'] for boundary in ('before', 'after')):
        raise ValueError('actual A memory.max differs from the plan')
    data, cap, work = run['data'], run['capacity'], point['workload']
    n, per, peak = work['requests'], point['request_kv_bytes'], cap['observed_peak_active']
    expected_outputs = n * work['steps'] * work['layers'] if phase == 'check' else 0
    if (cap['completed_requests'] != n or cap['generated_tokens'] != n * work['steps']
            or cap['initial_kv_bytes_per_request'] != per or data['max_live_requests'] != peak
            or not 0 < peak <= s['max_active'] or data['created_objects'] != n * point['objects_per_request']
            or data['created_object_bytes'] != n * per or data.get('verified_attention_outputs', 0) != expected_outputs
            or data['peak_local_source_bytes'] != (peak * per if local else 0)
            or data['peak_pool_source_bytes'] != (0 if local else peak * per) or data['live_local_source_bytes'] != 0
            or data['selected_onload_bytes'] != data['miss_rows'] * point['selected_row_bytes']):
        raise ValueError('actual resident histories, workload or delivered bytes differ from the plan')
    slo = run['replay'].get('slo') or {}
    if (slo.get('ttft_proxy_limit_ms'), slo.get('tpot_limit_ms')) != (point['ttft_slo_ms'], point['tpot_slo_ms']):
        raise ValueError('replay SLO thresholds differ from plan')
    return record


def check_scope(a, point):
    group = a.cgroup.resolve()
    if group == Path('/sys/fs/cgroup') or not group.is_relative_to('/sys/fs/cgroup'):
        raise ValueError('a dedicated A cgroup v2 is required for allocating full histories')
    limit = replay_pressure.read_limit(group / 'memory.max')
    if limit != point['host_limit_bytes']:
        raise ValueError('planned A limit must match the dedicated cgroup memory.max')
    leaves = [replay_pressure.member(pid, group)[0] for pid in (os.getpid(), *a.a_worker_pid)]
    replay_pressure.check_limits(group, leaves, limit)
    if a.variant not in ('local-low', 'local-serial'):
        if json.loads(a.config.read_text()).get('window_bytes') != point['pool_window_bytes']:
            raise ValueError('configured A SDK window differs from the plan')


def plan_arguments(p):
    for key in ('host-limit-bytes', 'a-non-kv-reserve-bytes', 'pool-budget-bytes', 'pool-window-bytes'):
        p.add_argument('--' + key, type=int, required=True)
    p.add_argument('--out', type=Path, help='write immutable point.json files below this directory')
    for key in ('context-rows', 'active-high'):
        p.add_argument('--' + key, type=int, action='append', required=True, help='repeat for multiple points')
    p.add_argument('--active-low', type=int, help='default is the planned local fit, capped at high minus one')
    for key, default in dict(heads=8, head_dim=128, layers=40, requests=8, steps=8, page_rows=256, hot_rows=64,
                             topk=16, seed=2026, batch_size=4, io_workers=1).items():
        p.add_argument('--' + key.replace('_', '-'), type=int, default=default)
    p.add_argument('--pattern', choices=('hotspot', 'window', 'uniform', 'controlled'), default='hotspot')
    p.add_argument('--layout', choices=('linear', 'padded', 'plane-major', 'head-major', 'split-kv'), default='linear')
    p.add_argument('--dtype', choices=('float16', 'bfloat16', 'float32'), default='float16')
    p.add_argument('--local-copy', choices=('packed', 'spans'), default='packed')
    p.add_argument('--miss-count', type=int)
    p.add_argument('--locality-rows', type=int)
    p.add_argument('--hotspot-fraction', type=float, default=0.8)
    p.add_argument('--arrival-interval-ms', type=float, default=0.0)
    p.add_argument('--ttft-slo-ms', type=float)
    p.add_argument('--tpot-slo-ms', type=float)


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest='action', required=True)
    plan_arguments(sub.add_parser('plan', help='describe a grid without allocating any KV pages'))
    run = sub.add_parser('run', help='capture one planned variant in the current dedicated field scope')
    run.add_argument('--point', type=Path, required=True)
    run.add_argument('--phase', choices=PHASES, required=True)
    run.add_argument('--variant', choices=VARIANTS, required=True)
    for key in ('config', 'deployment-manifest', 'evidence-key-file', 'cgroup'):
        run.add_argument('--' + key, type=Path, required=True)
    for key in ('owner-id', 'consumer-id', 'environment-id'):
        run.add_argument('--' + key, required=True)
    run.add_argument('--a-worker-pid', type=int, action='append', required=True)
    run.add_argument('--print-command', action='store_true')
    a = cli.parse_args(argv)
    try:
        if a.action == 'plan':
            if len(set(a.context_rows)) != len(a.context_rows) or len(set(a.active_high)) != len(a.active_high):
                raise ValueError('duplicate axis value')
            points = [make_point(a, rows, high) for rows in a.context_rows for high in a.active_high]
            if a.out:
                for point in points:
                    freeze_point(a.out / point['cell'], point)
            result = dict(status='PLAN', points=points, order=job_order())
        else:
            point = read_point(a.point)
            directory = a.point.parent
            command = capture_args(a, directory, point)
            if a.print_command:
                print(shlex.join([sys.executable, '-m', 'onload_tests.replay_pressure', *command]))
                return 0
            check_scope(a, point)
            rc = replay_pressure.main(command)
            if rc:
                return rc
            record = read_capture(directory, point, a.phase, a.variant)
            gaps = replay_pressure.capture_gaps(record)
            replay = record['run']
            if replay['backend'] == 'datasystem':
                gaps.extend(replay_pressure.pool_read_gaps(replay))
                gaps.extend(replay['provenance']['evidence_gaps'])
            peak = replay['capacity']['observed_peak_active'] * replay['request_kv_bytes']
            result = dict(status='FUNCTIONAL_ONLY' if gaps else 'CAPTURED', cell=point['cell'], variant=a.variant,
                          phase=a.phase, observed_active_history_bytes=peak, evidence_gaps=gaps)
        print(json.dumps(result, allow_nan=False))
        return 77 if result['status'] == 'FUNCTIONAL_ONLY' else 0
    except (KeyError, OSError, TypeError, ValueError) as exc:
        print(json.dumps(dict(status='INVALID', reason=str(exc))), file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
