#!/usr/bin/env python3
"""Merge-cost split of a TimeSeries samples table (AggregatingMergeTree) by schema subtraction.

Usage: lab.py <clickhouse binary> <data dir> fill|run [rounds]

Variants (same rows, same parts, only the column types differ):
  V0  the samples inner table exactly as a TimeSeries table (version 12) creates it
  V1  V0 with min_time/max_time as plain DateTime64(3) (no SimpleAggregateFunction(min/max)):
      the upper bound of what an inline min/max can save
  V2  V0 without the `histograms` column (always empty for float series)
Shapes (8 parts each, all in one bucket of 1 h):
  S   level-0 merge: each part holds a disjoint 1/8 of N series, 1 sample per row  -> 1-row groups
  M   later merge: each part holds all N series, 4 samples per row                 -> 8-row groups
  L   later merge: each part holds N/4 series, 30 samples per row                  -> 8-row groups
Each timed run copies the template's parts into a fresh table (ATTACH PARTITION FROM, hardlinks)
and times OPTIMIZE TABLE ... FINAL. Rounds rotate the variant order.
"""
import os, re, subprocess, sys, statistics, json

N = int(os.environ.get('N', '400000'))
HERE = os.path.dirname(os.path.abspath(__file__))
BIN, PATH, CMD = sys.argv[1], sys.argv[2], sys.argv[3]
ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 5
SHAPES = os.environ.get('SHAPES', 'SML')
NOMERGE = 'max_bytes_to_merge_at_max_space_in_pool = 1'


def strip_paren_column(ddl, col):
    i = ddl.index('`%s` ' % col)
    j = ddl.index('(', i)
    depth = 0
    k = j
    while True:
        if ddl[k] == '(':
            depth += 1
        elif ddl[k] == ')':
            depth -= 1
            if depth == 0:
                break
        k += 1
    end = k + 1
    assert ddl[end:end + 2] == ', '
    return ddl[:i] + ddl[end + 2:]


def ddls():
    base = open(os.path.join(HERE, 'samples_ddl.tpl')).read().strip()
    v0 = base
    v1 = base.replace('`min_time` SimpleAggregateFunction(min, DateTime64(3))', '`min_time` DateTime64(3)') \
             .replace('`max_time` SimpleAggregateFunction(max, DateTime64(3))', '`max_time` DateTime64(3)')
    assert v1 != v0
    v1 += ', allow_dimensions_outside_sorting_key = 1'
    v2 = strip_paren_column(base, 'histograms')
    while 'CODEC `histograms.' in v2:
        i = v2.index('CODEC `histograms.')
        j = v2.index('(', i)
        depth, k = 0, j
        while True:
            depth += {'(': 1, ')': -1}.get(v2[k], 0)
            if depth == 0:
                break
            k += 1
        if v2[k + 1:k + 3] == ', ':
            v2 = v2[:i] + v2[k + 3:]
        else:  # last clause: drop the ', ' before it
            assert v2[i - 2:i] == ', '
            v2 = v2[:i - 2] + v2[k + 1:]
    assert 'histograms' not in v2, v2[-600:]
    return {'V0': v0, 'V1': v1, 'V2': v2}


def ch(q, timing=False):
    args = [BIN, 'local', '--path', PATH, '--max_memory_usage=16000000000', '--enable_subcolumn_codecs=1', '-n', '-q', q]
    if timing:
        args.insert(2, '--time')
    r = subprocess.run(args, cwd='/tmp', stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=1800)
    if r.returncode != 0:
        sys.exit('clickhouse failed: ' + r.stderr[-2000:])
    return r


def insert_sql(name, shape, part):
    # id as a TimeSeries table makes it: (sipHash64(metric), LowCardinality(UUID of the tags))
    t0 = 1764990000  # a whole hour (2025-12-06 03:00 UTC)
    if shape == 'S':
        rows = f"SELECT number * 8 + {part} AS n FROM numbers({N // 8})"
        nsamp = 1
    elif shape == 'M':
        rows = f"SELECT number AS n FROM numbers({N})"
        nsamp = 4
    else:  # L: a later merge, a quarter of the series, 30 samples (7.5 min) per row
        rows = f"SELECT number AS n FROM numbers({N // 4})"
        nsamp = 30
    ts0 = f"{t0} + {part * nsamp * 15}"
    return (f"INSERT INTO {name} (id, samples, bucket, min_time, max_time) "
            f"SELECT tuple(sipHash64(n % 50), toLowCardinality(reinterpretAsUUID(sipHash128(n)))), "
            f"arrayMap(i -> (toDateTime64({ts0} + i * 15, 3), toFloat64((n * 31 + i) % 1000) / 7), range({nsamp})), "
            f"toDateTime64({t0}, 3), toDateTime64({ts0}, 3), toDateTime64({ts0} + {(nsamp - 1) * 15}, 3) "
            f"FROM ({rows})")


def fill():
    for v, ddl in ddls().items():
        for shape in SHAPES:
            name = f'tpl_{v}_{shape}'
            qs = [f'DROP TABLE IF EXISTS {name} SYNC', ddl.format(name=name) + ', ' + NOMERGE]
            qs += [insert_sql(name, shape, p) for p in range(8)]
            qs.append(f"SELECT '{name}', count(), countDistinct(name), sum(rows) FROM system.parts WHERE table = '{name}' AND active")
            print(ch(';\n'.join(qs)).stdout.strip(), flush=True)


def run():
    vs = list(ddls().items())
    res = {}
    for r in range(ROUNDS):
        for shape in SHAPES:
            order = vs[r % 3:] + vs[:r % 3]
            for v, ddl in order:
                tpl, name = f'tpl_{v}_{shape}', f'r_{v}_{shape}'
                q = ';\n'.join([
                    f'DROP TABLE IF EXISTS {name} SYNC',
                    ddl.format(name=name),
                    f'ALTER TABLE {name} ATTACH PARTITION ID \'202512\' FROM {tpl}',
                    f'OPTIMIZE TABLE {name} FINAL',
                    f"SELECT count() FROM system.parts WHERE table = '{name}' AND active",
                ])
                out = ch(q, timing=True)
                times = [float(x) for x in re.findall(r'^(\d+\.\d+)$', out.stderr, re.M)]
                parts = out.stdout.strip()
                assert parts == '1', (name, parts)
                res.setdefault((shape, v), []).append(times[3])
                ch(f'DROP TABLE IF EXISTS {name} SYNC')
        print(f'round {r + 1}/{ROUNDS} done', flush=True)
    json.dump({f'{k[0]}_{k[1]}': x for k, x in res.items()}, open(os.path.join(PATH, 'run.json'), 'w'))
    print('| Shape | Variant | OPTIMIZE FINAL median s | min-max | vs V0 |')
    print('|---|---|---|---|---|')
    for shape in SHAPES:
        m0 = statistics.median(res[(shape, 'V0')])
        for v in ('V0', 'V1', 'V2'):
            x = res[(shape, v)]
            m = statistics.median(x)
            print(f'| {shape} | {v} | {m:.3f} | {min(x):.3f}-{max(x):.3f} | {100 * (m - m0) / m0:+.1f}% |')


if CMD == 'fill':
    fill()
elif CMD == 'run':
    run()
else:
    print('fill|run')
    for v, d in ddls().items():
        print(v, len(d))
