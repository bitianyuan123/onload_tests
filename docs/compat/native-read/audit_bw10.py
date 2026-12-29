"""Recompute optical BW10 paired logs. Keep index-only and electric summaries distinct."""
import argparse
import csv
import hashlib
import json
import math
import re
from collections import Counter
from pathlib import Path
from statistics import mean


def require(test, tag):
    if not test:
        raise ValueError(tag)


def close(actual, target, tag, tolerance=1e-9):
    require(math.isclose(actual, target, rel_tol=1e-9, abs_tol=tolerance),
            (tag, actual, target))


def paired(d, line):
    c, s, t = d['config'], d['series'], d['totals']
    n, issuer = c['trial'], d['issuer']
    require(issuer == {'read': 'A', 'write': 'B'}[c['op']], (n, 'issuer'))
    require(c['priority'] == 0 and re.fullmatch('u[0-3](,u[0-3])*', c['paths']), n)
    digest = hashlib.sha256(json.dumps(c, sort_keys=True).encode()).hexdigest()
    require(d['shape_sha256'] == digest, (n, 'shape'))
    flows = d[issuer]['streams']
    m = len(c['paths'].split(','))
    require(len(flows) == len(d['A']['streams']) == len(d['B']['streams']) == m, n)
    shape = d['global_shape']
    require(shape['queues'] == c['jettys'] * m and shape['threads'] == c['issuers'] * m, n)
    repeats = c['steps'] * c['burst']
    wr = math.ceil(c['rows'] / (c.get('pack_rows') or c['group']))
    posts = math.ceil(wr / c['chain'])
    size = c['bytes'] * c['rows'] * repeats
    wall = max(a['end_ns'] for a in flows) - min(a['begin_ns'] for a in flows)
    require(wall == s['wall_ns'] > 0, (n, 'wall'))
    for a in flows:
        require(a['actual_priority'] == 0 and a['series_ns'] == a['end_ns'] - a['begin_ns'], n)
        require(a['wrs'] == a['completed'] == wr * repeats and a['posts'] == posts * repeats, n)
        require(a['useful_bytes'] == size and a['wrs'] == a['cqes'] + a.get('inferred_wrs', 0), n)
        for k in ('wrs', 'posts', 'cqes'):
            if 'lane_' + k in a:
                require(sum(a['lane_' + k]) == a[k], (n, k))
    for k in ('wrs', 'posts', 'useful_bytes', 'cqes'):
        require(sum(a[k] for a in flows) == (s if k == 'cqes' else t)[k], (n, k))
    rates = dict(GBps=size * m / wall, Mwr_s=1000 * t['wrs'] / wall,
                 Mrows_s=1000 * c['rows'] * repeats * m / wall,
                 cpu_ns_wr=t['issuer_cpu_ns'] / t['wrs'],
                 empty_poll_fraction=t['empty_polls'] / t['polls'])
    for k, v in rates.items():
        close(s[k], v, (n, k))
    cov = d['coverage']
    require(cov['min_ms'] == 1000 and cov['min_share'] == 0.8, n)
    checks = dict(replay=bool(c['replay']),
                  unprofiled=not (c['trace'] or c['provider_perf'] or c.get('queue_stats')
                                  or c['perf'] != 'off'),
                  long_enough=wall >= 10**9, busy=s['duty'] >= .8,
                  flows=s['common_active_fraction'] >= .8, lanes=s['lane_overlap_fraction'] >= .8)
    result = dict(site='optical', line=line, trial=n, evidence='paired', op=c['op'],
                  mode='stream' if c['stream'] else 'batch', paths=c['paths'], bytes=c['bytes'],
                  rows_per_flow=c['rows'], flows=m, total_sq=shape['queues'], threads=shape['threads'],
                  depth_per_flow=c['depth'], wall_ns=wall, useful_bytes=size * m, wrs=t['wrs'],
                  posts=t['posts'], cqes=s['cqes'], wr_per_cqe=t['wrs'] / s['cqes'], **rates)
    result.update({k: c.get(k) for k in ('chain', 'source_slots', 'source_seed', 'burst', 'steps',
                                        'schedule', 'order_group', 'cqe_group', 'group', 'pack_rows',
                                        'exclusive', 'poll', 'source_stride', 'jfs', 'jfc', 'cq_mod', 'db_group',
                                        'private_provider', 'wqe_replay')})
    result.update(polls=t['polls'], cqes_per_poll=s['cqes'] / t['polls'],
                  wr_per_poll=t['wrs'] / t['polls'], issuer_cores=t['issuer_cpu_ns'] / wall,
                  common_active=s['common_active_fraction'])
    for k in ('kernel_kib', 'region_bytes', 'plan_pages', 'page_crossings'):
        result['src_' + k] = '|'.join(str(a['memory'].get(k, '')) for a in d['B']['streams'])
    if c['stream']:
        windows = [a['sample'][0] for a in flows]
        for k in ('issuer_cpu_ns', 'polls', 'empty_polls', 'all_lanes_ns', 'useful_bytes', 'wrs', 'posts'):
            require(sum(w[k] for w in windows) == t[k], (n, k))
        intervals = sorted((w['start_ns'], w['start_ns'] + w['elapsed_ns']) for w in windows)
        union = end = 0
        for start, stop in intervals:
            union += max(0, stop - max(start, end))
            end = max(end, stop)
        common = max(0, min(b for _, b in intervals) - max(a for a, _ in intervals))
        close(s['duty'], union / wall, n)
        close(s['common_active_fraction'], common / wall, n)
        close(s['lane_overlap_fraction'], t['all_lanes_ns'] / sum(w['elapsed_ns'] for w in windows), n)
        for key, name in [('issuer', 'all_issuers'), ('lane', 'all_sq')]:
            starts = [w[key + '_begin_ns'] for w in windows]
            ends = [a + w['all_' + key + 's_ns'] for a, w in zip(starts, windows)]
            overlap = max(0, min(ends) - max(starts)) / wall
            close(s['global_' + key + '_fraction'], overlap, (n, key))
            checks[name] = overlap >= .8
        progress = min(w['crossings'] for w in windows) / ((c['steps'] - 1) * c['jettys'])
        close(s['min_crossing_fraction'], progress, n)
        if c.get('schedule') not in ('aiv', 'pull'):
            checks['ring_progress'] = progress >= .8
    else:
        batch = d['batch_ns']
        require(batch['n'] == c['steps'] and batch['p50'] <= batch['p99'] <= batch['maximum'], n)
        close(batch['mean'] * batch['n'], s['duty'] * wall, n)
        if d['alignment']:
            close(d['alignment']['span_ns'], s['duty'] * wall, n)
        result.update(batch_n=batch['n'], mean_us=batch['mean'] / 1000, p50_us=batch['p50'] / 1000,
                      p99_us=batch['p99'] / 1000)
    require(checks == cov['checks'] and all(checks.values()) == cov['sustained'], (n, 'coverage'))
    result.update(sustained=all(checks.values()), failed_checks='|'.join(k for k in checks if not checks[k]))
    return result


def optical(log):
    rows, configs = {}, {}
    command = {}
    for line, text in enumerate(log.splitlines(), 1):
        if text.startswith('{"config"'):
            record = json.loads(text)
            row = paired(record, line)
            configs[row['trial']] = record['config']
            require(row['trial'] not in rows, (line, 'duplicate'))
            rows[row['trial']] = row
        if text.startswith('trial,paths,op,mode,'):
            header = text.split(',')
        if match := re.match(r'^T(415\d\d) .*?:: GB/s ([\d.]+)', text):
            command[int(match[1])] = float(match[2])
    require(len(rows) == 68, 'optical paired count')
    for a, b, expected in [(41153, 41156, {'order_group', 'cqe_group'}),
                           (41159, 41162, {'order_group', 'cqe_group'}),
                           (41401, 41404, {'order_group', 'cqe_group'}),
                           (41529, 41530, {'order_group'}),
                           (41537, 41538, {'cqe_group'}),
                           (41553, 41554, {'source_slots'})]:
        left, right = configs[a], configs[b]
        changes = {k for k in left.keys() | right.keys() if left.get(k) != right.get(k)}
        require(changes == expected | {'trial'}, (a, b, changes))
    seen = set()
    for line, text in enumerate(log.splitlines(), 1):
        if not re.match('^41[0-9]{3},', text):
            continue
        parts = text.split(',')
        op = next(i for i, part in enumerate(parts) if part in ('read', 'write'))
        fields = [parts[0], ','.join(parts[1:op])] + parts[op:]
        require(len(fields) == len(header), line)
        r = dict(zip(header, fields))
        n = int(r['trial'])
        require(n not in seen and re.fullmatch('u[0-3](,u[0-3])*', r['paths']), line)
        seen.add(n)
        if r['tool'] != 'sparse':
            continue
        if r['series_GBps']:
            gb = float(r['series_GBps'])
            close(gb, float(r['Mrows_s']) * int(r['bytes']) / 1000, n, .000501 * (1 + int(r['bytes']) / 1000))
            if n in command:
                close(gb, command[n], n, .000501)
            if n in rows:
                close(rows[n]['GBps'], gb, n, .000501)
        if n in rows:
            require(all(str(rows[n][k]) == r[k] for k in ('bytes', 'paths', 'op', 'mode')), n)
            continue
        if not r['series_GBps']:
            continue
        m = r['paths'].count(',') + 1
        require(r['schedule'] in ('', 'base', 'pull', 'aiv'), n)
        rows[n] = dict(site='optical', line=line, trial=n, evidence='index', op=r['op'],
                       mode=r['mode'], paths=r['paths'], bytes=int(r['bytes']), GBps=gb,
                       Mrows_s=float(r['Mrows_s']), rows_per_flow=int(r['rows']), flows=m,
                       total_sq=int(r['jettys']) * m, threads=int(r['issuers']) * m,
                       depth_per_flow=int(r['depth']), schedule=r['schedule'])
        for k in ('chain', 'source_slots', 'source_seed', 'burst', 'steps', 'order_group', 'cqe_group',
                  'group', 'pack_rows', 'exclusive', 'poll', 'db_group', 'private_provider', 'wqe_replay'):
            if r[k]:
                rows[n][k] = int(r[k])
    require(len(seen) == 210 and set(rows).issubset(seen), 'optical index')
    return rows


def electric(log):
    rows = {}
    names = dict(re.findall(r'^(31\d{3}) ([a-z][a-z0-9-]+)$', log, re.M))
    ds = False
    for line, text in enumerate(log.splitlines(), 1):
        if text.startswith('=== '):
            ds = False
        if text.startswith('tag ') and 'rpc_calls' in text:
            ds = True
        if ds and re.match(r'^[a-zA-Z0-9-]+(?: \d+)?\s+\d+\.\d+\s+', text):
            tag, gb, p50, p95, p99, posts, rpc, write, peak, jets = text.rsplit(None, 9)
            if tag in rows:
                require(rows[tag]['p50_us'] == int(p50) and rows[tag]['p99_us'] == int(p99), tag)
                continue
            require(re.fullmatch('[a-zA-Z0-9 -]+', tag), line)
            count = 256 if 'small' in tag else 1024 if 'medium' in tag else 8192
            require(int(p50) <= int(p95) <= int(p99), tag)
            rows[tag] = dict(site='electric', line=line, trial=tag, evidence='ds_table',
                             op='write' if int(write) else 'read', mode='indexed', bytes=584,
                             GBps=float(gb), batch_n=64, p50_us=int(p50), p99_us=int(p99),
                             batch_rows=count, posts_per_batch=int(posts), rpc_table=int(rpc),
                             peak_depth_table=int(peak), total_sq=int(jets))
        if not re.match(r'^31\d{3} u[01](,u1)?\s+\d+\s+(stream|replay)\s+', text):
            continue
        key, paths, size, mode, gb, mwr, cpu, duty, active, empty, rest = text.split(None, 10)
        n = int(key)
        require(n not in rows, n)
        w = 31149 <= n <= 31155
        row = dict(site='electric', line=line, trial=n, evidence='probe_table',
                   op='write' if w else 'read', mode='batch' if mode == 'replay' else mode,
                   paths=paths, bytes=int(size), GBps=float(gb), Mwr_s=float(mwr),
                   cpu_ns_wr=float(cpu), empty_poll_fraction=float(empty), case=names.get(key, ''))
        if not w:
            close(float(gb), float(mwr) * int(size) / 1000, n, .00501 * (1 + int(size) / 1000))
        if mode == 'replay':
            batch, samples, *_ = rest.split()
            avg, p50, p99, maximum = map(float, batch.split('/'))
            require(p50 <= p99 <= maximum, n)
            row.update(mean_us=avg, p50_us=p50, p99_us=p99, batch_n=int(samples.strip('()')))
        rows[n] = row
    require(sum(isinstance(k, int) for k in rows) == 141, 'electric trial count')
    return rows


def abba(rows, start, key):
    a, b, c, d = (rows[start + i][key] for i in range(4))
    print(start, key, 'A %.3f B %.3f B/A %.4f' % (mean([a, d]), mean([b, c]), (b + c) / (a + d)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('electric', type=Path)
    parser.add_argument('optical', type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    electric_log, optical_log = (p.read_text(encoding='utf-8') for p in (args.electric, args.optical))
    require('25.12.0-B089' in electric_log and 'priority 6' in electric_log and
            '25.12.0-B131' in optical_log and '1fb25e0b' in electric_log and '1fb25e0b' in optical_log,
            'unexpected archive')
    e, o = electric(electric_log), optical(optical_log)
    rows = [*sorted(o.values(), key=lambda r: r['trial']), *e.values()]
    print(Counter(r['evidence'] for r in rows), 'sustained', sum(bool(r.get('sustained')) for r in rows))
    for n in (41509, 41513, 41521, 41525, 41529, 41533, 41537):
        abba(o, n, 'GBps')
    for n in (31131, 31135, 31156, 31160, 31172, 31176):
        abba(e, n, 'mean_us')
    with args.out.open('w', newline='', encoding='utf-8') as f:
        out = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)), lineterminator='\n')
        out.writeheader()
        out.writerows(rows)


if __name__ == '__main__':
    main()
