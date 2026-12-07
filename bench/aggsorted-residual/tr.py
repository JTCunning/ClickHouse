#!/usr/bin/env python3
"""Same subtraction as lab.py for the time ranges inner table (AggregatingMergeTree ORDER BY id, min/max only).

Usage: tr.py <clickhouse binary> <data dir> fill|run [rounds]
  V0  `min_time SimpleAggregateFunction(min, DateTime64(3))`, `max_time SimpleAggregateFunction(max, ...)` (as created)
  V1  both as plain DateTime64(3): the upper bound of an inline min/max
Shapes: S = 8 parts of disjoint N/8 series (1-row groups); M = 8 parts of all N series (8-row groups).
"""
import os, re, subprocess, sys, statistics

N = int(os.environ.get('N', '1000000'))
BIN, PATH, CMD = sys.argv[1], sys.argv[2], sys.argv[3]
ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 5
COLS = {
    'V0': '`min_time` SimpleAggregateFunction(min, DateTime64(3)), `max_time` SimpleAggregateFunction(max, DateTime64(3))',
    'V1': '`min_time` DateTime64(3), `max_time` DateTime64(3)',
}


def ddl(name, v, extra=''):
    s = f'CREATE TABLE {name} (`id` Tuple(UInt64, LowCardinality(UUID)), {COLS[v]}) ENGINE = AggregatingMergeTree ORDER BY id SETTINGS index_granularity = 8192'
    if v == 'V1':
        s += ', allow_dimensions_outside_sorting_key = 1'
    return s + extra


def ch(q, timing=False):
    args = [BIN, 'local', '--path', PATH, '--max_memory_usage=16000000000', '-n', '-q', q]
    if timing:
        args.insert(2, '--time')
    r = subprocess.run(args, cwd='/tmp', stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=1800)
    if r.returncode != 0:
        sys.exit('clickhouse failed: ' + r.stderr[-2000:])
    return r


def fill():
    t0 = 1764990000
    for v in COLS:
        for shape in 'SM':
            name = f'trtpl_{v}_{shape}'
            qs = [f'DROP TABLE IF EXISTS {name} SYNC', ddl(name, v, ', max_bytes_to_merge_at_max_space_in_pool = 1')]
            for p in range(8):
                rows = f'SELECT number * 8 + {p} AS n FROM numbers({N // 8})' if shape == 'S' else f'SELECT number AS n FROM numbers({N})'
                qs.append(f'INSERT INTO {name} SELECT tuple(sipHash64(n % 50), toLowCardinality(reinterpretAsUUID(sipHash128(n)))), '
                          f'toDateTime64({t0} + {p * 60}, 3), toDateTime64({t0} + {p * 60 + 45}, 3) FROM ({rows})')
            qs.append(f"SELECT '{name}', count(), sum(rows) FROM system.parts WHERE table = '{name}' AND active")
            print(ch(';\n'.join(qs)).stdout.strip(), flush=True)


def run():
    res = {}
    for r in range(ROUNDS):
        for shape in 'SM':
            for v in (list(COLS) if r % 2 == 0 else list(COLS)[::-1]):
                tpl, name = f'trtpl_{v}_{shape}', f'tr_{v}_{shape}'
                out = ch(';\n'.join([f'DROP TABLE IF EXISTS {name} SYNC', ddl(name, v),
                                     f'ALTER TABLE {name} ATTACH PARTITION tuple() FROM {tpl}',
                                     f'OPTIMIZE TABLE {name} FINAL',
                                     f"SELECT count() FROM system.parts WHERE table = '{name}' AND active"]), timing=True)
                assert out.stdout.strip() == '1', out.stdout
                res.setdefault((shape, v), []).append([float(x) for x in re.findall(r'^(\d+\.\d+)$', out.stderr, re.M)][3])
                ch(f'DROP TABLE IF EXISTS {name} SYNC')
    print('| Shape | Variant | OPTIMIZE FINAL median s | min-max | vs V0 |')
    print('|---|---|---|---|---|')
    for shape in 'SM':
        m0 = statistics.median(res[(shape, 'V0')])
        for v in COLS:
            x = res[(shape, v)]
            m = statistics.median(x)
            print(f'| {shape} | {v} | {m:.3f} | {min(x):.3f}-{max(x):.3f} | {100 * (m - m0) / m0:+.1f}% |')


{'fill': fill, 'run': run}[CMD]()
