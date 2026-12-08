#!/usr/bin/env python3
"""Merge and read cost of Compact parts with LowCardinality columns, A vs B, interleaved.

Usage: lab.py fill <clickhouse binary> <data dir>
       lab.py run <binary A> <binary B> <data dir> [rounds]

Tables (filled once, merges stopped):
  tpl_samples  the samples inner table of a TimeSeries table (version 12: id Tuple(UInt64, LowCardinality(UUID)),
               256-row granules), 8 Compact parts, each a disjoint 1/8 of N series with 1 sample per row:
               the first merge of freshly ingested parts.
  tpl_tags     a tags-shaped ReplacingMergeTree (metric_name LowCardinality(String), tags Map(LowCardinality(String), String),
               id Tuple(UInt64, LowCardinality(UUID))), 8192-row granules, 8 Compact parts of N/8 series each.
Cases (each binary runs each case in turn, the first binary alternates per round):
  merge_samples  copy tpl_samples' parts into a fresh table (hardlinks), OPTIMIZE FINAL (one merge, one thread)
  merge_tags     the same for tpl_tags
  read_uniq        SELECT uniqExact(id.2) FROM tpl_samples (blocks of many 256-row granules), max_threads = 1
  read_group_by    GROUP BY metric_name over tpl_tags (blocks of several 8192-row granules), max_threads = 1
  read_map_filter  WHERE tags['job'] = 'job3' over tpl_tags (the Map's LowCardinality keys), max_threads = 1
  Read cases run 9 times per invocation; the median of the 9 is that arm's time for the round.
"""
import os, re, subprocess, sys, statistics, json

N = int(os.environ.get('N', '400000'))
HERE = os.path.dirname(os.path.abspath(__file__))
NOMERGE = 'max_bytes_to_merge_at_max_space_in_pool = 1'
T0 = 1764990000

TAGS_DDL = ("CREATE TABLE {name} (`id` Tuple(UInt64, LowCardinality(UUID)), `metric_name` LowCardinality(String), "
            "`tags` Map(LowCardinality(String), String), `min_time` SimpleAggregateFunction(min, DateTime64(3)), "
            "`max_time` SimpleAggregateFunction(max, DateTime64(3))) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id) "
            "SETTINGS index_granularity = 8192")


def ch(binary, path, q, timing=False):
    args = [binary, 'local', '--path', path, '--max_memory_usage=16000000000', '--enable_subcolumn_codecs=1', '-n', '-q', q]
    if timing:
        args.insert(2, '--time')
    r = subprocess.run(args, cwd='/tmp', stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=1800)
    if r.returncode != 0:
        sys.exit('clickhouse failed: ' + r.stderr[-2000:])
    return r


def samples_ddl(name):
    return open(os.path.join(HERE, 'samples_ddl.tpl')).read().strip().format(name=name)


def fill(binary, path):
    qs = ['DROP TABLE IF EXISTS tpl_samples SYNC', samples_ddl('tpl_samples') + ', ' + NOMERGE,
          'DROP TABLE IF EXISTS tpl_tags SYNC', TAGS_DDL.format(name='tpl_tags') + ', ' + NOMERGE]
    for p in range(8):
        qs.append(f"INSERT INTO tpl_samples (id, samples, bucket, min_time, max_time) "
                  f"SELECT tuple(sipHash64(n % 50), toLowCardinality(reinterpretAsUUID(sipHash128(n)))), "
                  f"[(toDateTime64({T0} + {p * 15}, 3), toFloat64((n * 31) % 1000) / 7)], "
                  f"toDateTime64({T0}, 3), toDateTime64({T0} + {p * 15}, 3), toDateTime64({T0} + {p * 15}, 3) "
                  f"FROM (SELECT number * 8 + {p} AS n FROM numbers({N // 8}))")
        qs.append(f"INSERT INTO tpl_tags SELECT tuple(sipHash64(n % 50), reinterpretAsUUID(sipHash128(n))), "
                  f"concat('metric_', toString(n % 50)), "
                  f"map('job', concat('job', toString(n % 10)), 'instance', concat('host-', toString(n % 1000)), "
                  f"'pod', concat('pod-', toString(n))), toDateTime64({T0}, 3), toDateTime64({T0} + 3600, 3) "
                  f"FROM (SELECT number * 8 + {p} AS n FROM numbers({N // 8}))")
    qs.append("SELECT table, part_type, count(), sum(rows), sum(marks) FROM system.parts WHERE table LIKE 'tpl_%' AND active "
              "GROUP BY table, part_type ORDER BY table")
    print(ch(binary, path, ';\n'.join(qs)).stdout.strip(), flush=True)


def merge_case(tpl, ddl):
    name = 'r_' + tpl
    return ';\n'.join([f'DROP TABLE IF EXISTS {name} SYNC', ddl(name),
                       f"ALTER TABLE {name} ATTACH PARTITION {'ID ' + chr(39) + '202512' + chr(39) if tpl == 'tpl_samples' else 'tuple()'} FROM {tpl}",
                       f'OPTIMIZE TABLE {name} FINAL',
                       f"SELECT count() FROM system.parts WHERE table = '{name}' AND active",
                       f'DROP TABLE {name} SYNC']), 3


CASES = {
    'merge_samples': lambda: merge_case('tpl_samples', samples_ddl),
    'merge_tags': lambda: merge_case('tpl_tags', lambda n: TAGS_DDL.format(name=n)),
    'read_uniq': lambda: (';\n'.join(['SELECT uniqExact(id.2) FROM tpl_samples SETTINGS max_threads = 1'] * 9), None),
    'read_group_by': lambda: (';\n'.join(['SELECT metric_name, count() FROM tpl_tags GROUP BY metric_name ORDER BY count() DESC, metric_name LIMIT 1 SETTINGS max_threads = 1'] * 9), None),
    'read_map_filter': lambda: (';\n'.join(["SELECT count() FROM tpl_tags WHERE tags['job'] = 'job3' SETTINGS max_threads = 1"] * 9), None),
}


def run(bins, path, rounds):
    res = {}
    outs = {}
    for r in range(rounds):
        for ci, (case, mk) in enumerate(CASES.items()):
            order = ['A', 'B'] if (r + ci) % 2 == 0 else ['B', 'A']
            for arm in order:
                q, idx = mk()
                out = ch(bins[arm], path, q, timing=True)
                times = [float(x) for x in re.findall(r'^(\d+\.\d+)$', out.stderr, re.M)]
                t = times[idx] if idx is not None else statistics.median(times)
                res.setdefault((case, arm), []).append(t)
                outs.setdefault((case, arm), set()).add(out.stdout.strip())
        print(f'round {r + 1}/{rounds} done', flush=True)
    json.dump({f'{k[0]}_{k[1]}': x for k, x in res.items()}, open(os.path.join(path, 'run.json'), 'w'))
    print('| Case | A median s | A min-max | B median s | B min-max | B vs A | paired rounds B<A | results equal |')
    print('|---|---|---|---|---|---|---|---|')
    for case in CASES:
        a, b = res[(case, 'A')], res[(case, 'B')]
        ma, mb = statistics.median(a), statistics.median(b)
        wins = sum(1 for x, y in zip(a, b) if y < x)
        same = outs[(case, 'A')] == outs[(case, 'B')] and len(outs[(case, 'A')]) == 1
        print(f'| {case} | {ma:.3f} | {min(a):.3f}-{max(a):.3f} | {mb:.3f} | {min(b):.3f}-{max(b):.3f} | '
              f'{100 * (mb - ma) / ma:+.1f}% | {wins}/{len(a)} | {same} |')


if __name__ == '__main__':
    cmd = sys.argv[1]
    if cmd == 'fill':
        fill(sys.argv[2], sys.argv[3])
    elif cmd == 'run':
        run({'A': sys.argv[2], 'B': sys.argv[3]}, sys.argv[4], int(sys.argv[5]) if len(sys.argv) > 5 else 7)
    else:
        sys.exit(__doc__)
