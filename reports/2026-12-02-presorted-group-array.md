# Presorted append, prepend and merge in `timeSeriesGroupArray` (#34): review of upstream PR 134623
**Verdict:** Already covered by James's draft upstream PR 134623, and its approach looks right; the review bot approved its head on 2026-11-26. But it no longer builds on today's master. Upstream PR 122051 (native histograms, merged 2026-11-30) deleted the duplicate-timestamp helper that the PR's two new fast paths call. Git and GitHub see no conflict, so only a build shows it. The fix is two call sites. I also give six test cases, with a reference made on master, that tie the new paths to master's duplicate rule.
**Task:** 2026-11-25-handoff-presorted-disjoint-append-and-p, https://github.com/JTCunning/ClickHouse/issues/34 · **Build:** lab on master 26.12.1.1382 `3227166dbce0` (has 122051) and 26.12.1.922 `4a6df05e3c26` (before it); PR head `9971c97d2d04` on `2091bf34e870`, checked against master `2d138760bed9` · **Date:** 2026-12-02

## What the PR changes (plain language)
When an `AggregatingMergeTree` merges parts, or `FINAL` reads them, each row's sample array for a `SimpleAggregateFunction(timeSeriesGroupArray, …)` column is added one sample at a time. When a row is older than the state built so far, the state is marked unsorted, and the result pays for a full sort and dedup at the end. That happens whenever the merge hands over a newer part first, or parts overlap. The PR adds a bulk path for an array that is already strictly sorted:
- copy it as is into an empty state;
- append it when it starts after the state's last sample;
- prepend it when it ends before the first one;
- otherwise merge it in place from the back, folding equal timestamps.

The state stays sorted in all four cases. Unsorted input, or an overlap whose in-place merge would move more than max(256, 16 × batch) old samples, falls back to the old path.

## Numbers
From the PR's own A/B (James's build, in the PR description):

| Case | Base | PR | Ratio |
|---|---|---|---|
| `SELECT id, samples FROM ts_group_array_parts_overlap FINAL FORMAT Null` | 435.54 ms | 306.63 ms | 1.42x |
| `SELECT id, samples FROM ts_group_array_parts_reverse FINAL FORMAT Null` | 523.88 ms | 376.60 ms | 1.39x |
| `OPTIMIZE FINAL` of 8 overlapping `samples` parts | 1035.55 ms | 771.58 ms | 1.34x |
| `OPTIMIZE FINAL` of 8 reverse-order `samples` parts | 1245.62 ms | 943.81 ms | 1.32x |
| `OPTIMIZE FINAL` of 8 chronological `samples` parts | 959.42 ms | 933.26 ms | 1.03x |
| controls (scalar input, no `FINAL`) | | | 1.01–1.03x |

Normal-use figure, from the handoff (1M series of steady remote-write ingest): this add path was 6.20% of all merge CPU, and the prototype cut its cost per sample by 59.7%. That is about 3.7% of merge CPU.

My checks (no build needed):
- The PR's test `05876_timeseries_group_array_presorted_add` gives exactly its `.reference` (30 lines) on both master binaries, before and after 122051. Its reference stays valid after a rebase.
- `bench/presorted-group-array/rule_cases.sql` (6 series, below) gives the same output on both binaries: `rule_cases.reference`.

## Review
1. **It doesn't compile once merged with master at or after `c61dbcaf601` (122051, 2026-11-30).**
   - In `AggregateFunctionTimeSeriesGroupArray.h`, the two new duplicate folds still call `timeseriesMaxValueForDuplicateTimestamp`. One is the leading-duplicate loop of the append path, the other the equal-timestamp branch of the in-place merge.
   - 122051 deleted `AggregateFunctions/TimeSeries/timeseriesMaxValueForDuplicateTimestamp.h` and moved the rule to `TimeSeriesDuplicateTimestampRule::floatSampleWinner` (`src/DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h`). The file already includes that header after the merge.
   - `git merge-tree origin/master <head>` exits 0, so GitHub shows the PR as mergeable. Any CI run on a commit that includes current master (a rebase, or "Update branch") fails in the build, and merging it as it is would break master's build. 📖 Code reading: branch unbuilt.
   - **Fix:** after the rebase, `sed -i 's/timeseriesMaxValueForDuplicateTimestamp(/TimeSeriesDuplicateTimestampRule::floatSampleWinner(/' src/AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesGroupArray.h`. The argument order can stay: the new rule's result doesn't depend on it. Also update the description bullet that names the old helper.
2. **Test gap: nothing ties the new paths to the duplicate rule for two NaNs or for ±0.**
   - The old helper depended on argument order. With two NaNs it returned the second (so the stale marker could beat a quiet NaN), and `std::max(-0., 0.)` returns the first.
   - The PR's fast paths call it as (state, incoming), so which value survived depended on which part the merge read first.
   - 122051 made the rule a total order: a quiet NaN beats the stale marker by bit pattern, and +0 beats −0. With fix 1 the fast paths then match master for any part order.
   - The PR's test has a stale-vs-number case (series 6) but no stale-vs-NaN and no ±0 duplicate.
   - `rule_cases.sql` adds three shapes in both orders: a batch starting at the state's last timestamp (the fold loop), a batch overlapping inside the state (the in-place merge), and −0/+0. It runs each through `FINAL` and `OPTIMIZE FINAL`.
   - To use them, append the file minus its `SET` line to `05876…sql`, and `rule_cases.reference` to `05876…reference`. The reference comes from master's sort-and-dedup path. A fast path that still used the old helper would give the stale marker for series 2 and 4, and −0 for series 5.
3. **Nit: the two new thresholds have no comment.** `MAX_SHIFT_ELEMENTS = 256` and `MAX_SHIFT_FACTOR = 16` bound how many old samples one in-place merge may shift. One sentence in the code or the description saying so would pre-empt the "why these numbers" question. For example: a long state fed many small overlapping batches falls back to append-then-sort instead of shifting quadratically.
4. **Optional, text:** the 1.3–1.4x rows are reverse and overlapping merges. The chronological `OPTIMIZE FINAL` row is 1.03x. The handoff's ingest number (about 3.7% of merge CPU at 1M series) is the normal-use figure, if the description wants one.

CI on the 11-26 head: 176 checks passed, and 3 failed (`Integration tests (amd_llvm_coverage, 2/8)`, then `Mergeable Check` and `PR`, which follow it). I didn't check whether that shard relates to the PR. The bot's one `[Blocker]` (compaction pointer arithmetic) was fixed in `313ff30c07`, and its thread is resolved.

## Upstream overlap
- 134623 is the change itself (James's, draft, labels `pr-performance`, `comp-promql`, `ci-force-all`).
- 122051 (merged 2026-11-30) changed the same file: the helper move behind item 1.
- Draft 121216 (bucketed samples and bounded native PromQL execution) is also open on the file. It doesn't cover this change.
- Side note: James's other draft for this queue, 134606 (#28), now has a textual conflict with master in `src/Storages/StorageTimeSeries.cpp` (from 122051 and 127442).

## How to reproduce
```bash
cd /root/nerve-workspace/repos/ClickHouse
git -c gc.auto=0 fetch origin master pull/134623/head:refs/remotes/upstream-pr/134623
git -c gc.auto=0 merge-tree --write-tree origin/master upstream-pr/134623      # exit 0, tree T
git -c gc.auto=0 show T:src/AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesGroupArray.h \
  | rg -n 'timeseriesMaxValueForDuplicateTimestamp|floatSampleWinner|DuplicateTimestampRule.h'
git -c gc.auto=0 ls-tree --name-only origin/master src/AggregateFunctions/TimeSeries/timeseriesMaxValueForDuplicateTimestamp.h   # empty
# test and cases on a master binary (run outside any directory holding a config.xml)
clickhouse local --path /tmp/d1 --queries-file 05876_timeseries_group_array_presorted_add.sql < /dev/null | diff 05876_timeseries_group_array_presorted_add.reference -
clickhouse local --path /tmp/d2 --queries-file bench/presorted-group-array/rule_cases.sql < /dev/null | diff bench/presorted-group-array/rule_cases.reference -
```
