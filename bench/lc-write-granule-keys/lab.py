#!/usr/bin/env python3
"""Cost of writing LowCardinality columns to parts (inserts and merges), A vs B, interleaved, with a byte-identity check.

Usage: lab.py fill <clickhouse binary> <data dir>
       lab.py run <binary A> <binary B> <data dir> [rounds]

Tables (filled once by `fill`, merges stopped):
  tpl_samples  the samples inner table of a TimeSeries table (version 12: id Tuple(UInt64, LowCardinality(UUID)),
               256-row granules; DDL in ../lc-adopt-granule-dict/samples_ddl.tpl), 8 Compact parts, each a disjoint 1/8
               of N series with 1 sample per row: the first merge of freshly ingested parts.
  tpl_tags     a tags-shaped ReplacingMergeTree (metric_name LowCardinality(String), tags Map(LowCardinality(String), String),
               id Tuple(UInt64, LowCardinality(UUID))), 8 Compact parts of N/8 series each.
  tpl_logs     a generic log table, not TimeSeries: service LowCardinality(String) (100 values) first in the sorting key,
               host LowCardinality(String) (5,000 values), level LowCardinality(Nullable(String)), 8 parts of L/8 rows.
Cases (each binary runs each case in turn; the first binary alternates per round; the timed statement is named):
  merge_samples_wide     tpl_samples' parts into a fresh table (hardlinks), OPTIMIZE FINAL; the merged part is Wide
  merge_samples_compact  the same into a table with min_bytes_for_wide_part = 1G, so the merged part is Compact
  merge_tags             the same for tpl_tags (merged part Wide)
  merge_logs             the same for tpl_logs (merged part Wide)
  insert_samples         INSERT of N series x 1 sample into an empty samples table (timed: the INSERT; one Wide part)
  insert_samples_small_blocks  INSERT of N/4 series in blocks of 4,096 rows (about 50 Compact parts, as remote write makes)
Every case prints the part type and hash_of_all_files of the parts it wrote, so "results equal" = byte-identical parts.
"""
import os, re, subprocess, sys, statistics, json

N = int(os.environ.get('N', '800000'))
L = int(os.environ.get('L', '2000000'))
HERE = os.path.dirname(os.path.abspath(__file__))
NOMERGE = 'max_bytes_to_merge_at_max_space_in_pool = 1'
T0 = 1764990000

TAGS_DDL = ("CREATE TABLE {name} (`id` Tuple(UInt64, LowCardinality(UUID)), `metric_name` LowCardinality(String), "
            "`tags` Map(LowCardinality(String), String), `min_time` SimpleAggregateFunction(min, DateTime64(3)), "
            "`max_time` SimpleAggregateFunction(max, DateTime64(3))) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id) "
            "SETTINGS index_granularity = 8192")
LOGS_DDL = ("CREATE TABLE {name} (`service` LowCardinality(String), `ts` DateTime64(3), `host` LowCardinality(String), "
            "`level` LowCardinality(Nullable(String)), `msg` String) ENGINE = MergeTree ORDER BY (service, ts)")


def ch(binary, path, q, timing=False):
    args = [binary, 'local', '--path', path, '--max_memory_usage=16000000000', '--enable_subcolumn_codecs=1', '-n', '-q', q]
    if timing:
        args.insert(2, '--time')
    r = subprocess.run(args, cwd='/tmp', stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=1800)
    if r.returncode != 0:
        sys.exit('clickhouse failed: ' + r.stderr[-2000:])
    return r


def samples_ddl(name, extra=''):
    ddl = open(os.path.join(HERE, '..', 'lc-adopt-granule-dict', 'samples_ddl.tpl')).read().strip().format(name=name)
    return ddl + extra


def samples_insert(table, p, n):
    return (f"INSERT INTO {table} (id, samples, bucket, min_time, max_time) "
            f"SELECT tuple(sipHash64(n % 50), toLowCardinality(reinterpretAsUUID(sipHash128(n)))), "
            f"[(toDateTime64({T0} + {p * 15}, 3), toFloat64((n * 31) % 1000) / 7)], "
            f"toDateTime64({T0}, 3), toDateTime64({T0} + {p * 15}, 3), toDateTime64({T0} + {p * 15}, 3) "
            f"FROM (SELECT number * 8 + {p} AS n FROM numbers({n}))")


def fill(binary, path):
    qs = ['DROP TABLE IF EXISTS tpl_samples SYNC', samples_ddl('tpl_samples', ', ' + NOMERGE),
          'DROP TABLE IF EXISTS tpl_tags SYNC', TAGS_DDL.format(name='tpl_tags') + ', ' + NOMERGE,
          'DROP TABLE IF EXISTS tpl_logs SYNC', LOGS_DDL.format(name='tpl_logs') + ' SETTINGS ' + NOMERGE]
    for p in range(8):
        qs.append(samples_insert('tpl_samples', p, N // 8))
        qs.append(f"INSERT INTO tpl_tags SELECT tuple(sipHash64(n % 50), reinterpretAsUUID(sipHash128(n))), "
                  f"concat('metric_', toString(n % 50)), "
                  f"map('job', concat('job', toString(n % 10)), 'instance', concat('host-', toString(n % 1000)), "
                  f"'pod', concat('pod-', toString(n))), toDateTime64({T0}, 3), toDateTime64({T0} + 3600, 3) "
                  f"FROM (SELECT number * 8 + {p} AS n FROM numbers({N // 8}))")
        qs.append(f"INSERT INTO tpl_logs SELECT concat('svc-', toString(sipHash64(n, 1) % 100)), "
                  f"toDateTime64({T0} + intDiv(n, 100), 3), concat('host-', toString(sipHash64(n, 2) % 5000)), "
                  f"if(n % 50 = 0, NULL, ['info', 'warn', 'error', ''][n % 4 + 1]), concat('message ', toString(n % 977)) "
                  f"FROM (SELECT number * 8 + {p} AS n FROM numbers({L // 8}))")
    qs.append("SELECT table, part_type, count(), sum(rows), sum(marks) FROM system.parts WHERE table LIKE 'tpl_%' AND active "
              "GROUP BY table, part_type ORDER BY table")
    print(ch(binary, path, ';\n'.join(qs)).stdout.strip(), flush=True)


def parts_of(name):
    return (f"SELECT part_type, sum(rows), groupArray(hash_of_all_files) FROM "
            f"(SELECT part_type, rows, hash_of_all_files FROM system.parts WHERE table = '{name}' AND active ORDER BY name) "
            f"GROUP BY part_type")


def merge_case(tpl, ddl, partition):
    name = 'r_' + tpl
    return ';\n'.join([f'DROP TABLE IF EXISTS {name} SYNC', ddl(name),
                       f"ALTER TABLE {name} ATTACH PARTITION {partition} FROM {tpl}",
                       f'OPTIMIZE TABLE {name} FINAL',
                       parts_of(name),
                       f'DROP TABLE {name} SYNC']), 3


def insert_case(rows, block_settings=''):
    name = 'i_samples'
    return ';\n'.join([f'DROP TABLE IF EXISTS {name} SYNC', samples_ddl(name, ', ' + NOMERGE),
                       samples_insert(name, 0, rows) + ' SETTINGS max_insert_threads = 1, max_threads = 1' + block_settings,
                       parts_of(name),
                       f'DROP TABLE {name} SYNC']), 2


CASES = {
    'merge_samples_wide': lambda: merge_case('tpl_samples', samples_ddl, "ID '202512'"),
    'merge_samples_compact': lambda: merge_case(
        'tpl_samples', lambda n: samples_ddl(n, ', min_bytes_for_wide_part = 1000000000'), "ID '202512'"),
    'merge_tags': lambda: merge_case('tpl_tags', lambda n: TAGS_DDL.format(name=n), 'tuple()'),
    'merge_logs': lambda: merge_case('tpl_logs', lambda n: LOGS_DDL.format(name=n), 'tuple()'),
    'insert_samples': lambda: insert_case(N),
    'insert_samples_small_blocks': lambda: insert_case(
        N // 4, ', max_insert_block_size = 4096, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0'),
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
                res.setdefault((case, arm), []).append(times[idx])
                outs.setdefault((case, arm), set()).add(out.stdout.strip())
        print(f'round {r + 1}/{rounds} done', flush=True)
    json.dump({f'{k[0]}_{k[1]}': x for k, x in res.items()}, open(os.path.join(path, 'run.json'), 'w'))
    json.dump({f'{k[0]}_{k[1]}': sorted(x) for k, x in outs.items()}, open(os.path.join(path, 'outs.json'), 'w'), indent=1)
    print('| Case | A median s | A min-max | B median s | B min-max | B vs A | paired rounds B<A | parts byte-identical |')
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
