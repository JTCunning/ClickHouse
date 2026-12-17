-- Exercise sharded ContextTimeSeriesTagsCollector and zero-copy tag transforms under concurrency.

-- 1. Concurrent 32-thread storeTags with > 64 rows per block (batched path), duplicate IDs with identical tags, and lock-free reads.
SELECT
    count() AS rows,
    countIf(timeSeriesIdToTags(stored_id) = map('__name__', 'metric_a', 'env', if(id % 2 = 0, 'dev', 'prod'), 'pod', concat('pod-', toString(id % 200)))) AS tags_ok,
    uniqExact(timeSeriesIdToGroup(stored_id)) AS unique_groups,
    countIf(timeSeriesGroupToTags(timeSeriesIdToGroup(stored_id)) = timeSeriesIdToTags(stored_id)) AS roundtrip_ok
FROM
(
    SELECT
        number % 1000 AS id,
        timeSeriesStoreTags(
            id,
            map('env', if(id % 2 = 0, 'dev', 'prod'), 'pod', concat('pod-', toString(id % 200))),
            '__name__',
            'metric_a'
        ) AS stored_id
    FROM numbers_mt(4000)
)
SETTINGS max_threads = 32, max_block_size = 256;

-- 2. Generic (String) IDs and Nullable IDs under concurrency.
SELECT
    count() AS rows,
    countIf(stored_id IS NULL) AS nulls,
    countIf(stored_id IS NOT NULL AND timeSeriesIdToTags(assumeNotNull(stored_id)) = map('__name__', 'm', 'k', concat('v', toString(number % 128)))) AS ok
FROM
(
    SELECT
        number,
        timeSeriesStoreTags(
            if(number % 5 = 0, CAST(NULL, 'Nullable(String)'), concat('id-', toString(number % 128))),
            [('k', concat('v', toString(number % 128)))],
            '__name__',
            'm'
        ) AS stored_id
    FROM numbers_mt(1000)
)
SETTINGS max_threads = 16, max_block_size = 128;

-- 3. Conflicting tags for the same ID (adjacent and non-adjacent in batched path).
SELECT sum(id)
FROM
(
    SELECT timeSeriesStoreTags(toUInt64(intDiv(number, 2)), [('k', toString(number))]) AS id
    FROM numbers(200)
)
SETTINGS max_block_size = 200; -- { serverError BAD_ARGUMENTS }

SELECT sum(id)
FROM
(
    SELECT timeSeriesStoreTags(toUInt64(number % 100), [('k', toString(intDiv(number, 100)))]) AS id
    FROM numbers(200)
)
SETTINGS max_block_size = 200; -- { serverError BAD_ARGUMENTS }

SELECT sum(length(id))
FROM
(
    SELECT timeSeriesStoreTags(concat('s-', toString(number % 100)), [('k', toString(intDiv(number, 100)))]) AS id
    FROM numbers(200)
)
SETTINGS max_block_size = 200; -- { serverError BAD_ARGUMENTS }

-- 4. RemoveTag (first, interior, last, absent, empty result -> group 0) and RemoveAllTagsExcept / RemoveTags parity across Group and Map paths at 32 threads.
SELECT
    count() AS total,
    countIf(timeSeriesGroupToTags(timeSeriesRemoveTag(g, '__name__')) = timeSeriesRemoveTag(tags, '__name__')) AS rm_first,
    countIf(timeSeriesGroupToTags(timeSeriesRemoveTag(g, 'b_mid')) = timeSeriesRemoveTag(tags, 'b_mid')) AS rm_mid,
    countIf(timeSeriesGroupToTags(timeSeriesRemoveTag(g, 'z_last')) = timeSeriesRemoveTag(tags, 'z_last')) AS rm_last,
    countIf(timeSeriesRemoveTag(g, 'absent') = g) AS rm_absent_same_group,
    countIf(timeSeriesRemoveAllTagsExcept(g, ['__name__', 'a_first', 'b_mid', 'z_last']) = g) AS keep_all_same_group,
    countIf(timeSeriesRemoveAllTagsExcept(g, ['unknown']) = 0) AS keep_none_zero,
    countIf(timeSeriesRemoveAllTagsExcept(g, []) = 0) AS keep_empty_zero,
    countIf(timeSeriesGroupToTags(timeSeriesRemoveAllTagsExcept(g, ['a_first', 'z_last'])) = timeSeriesRemoveAllTagsExcept(tags, ['a_first', 'z_last'])) AS keep_subset,
    countIf(timeSeriesGroupToTags(timeSeriesRemoveTags(g, ['__name__', 'b_mid'])) = timeSeriesRemoveTags(tags, ['__name__', 'b_mid'])) AS rm_multi,
    countIf(timeSeriesRemoveTags(g, ['__name__', 'a_first', 'b_mid', 'z_last']) = 0) AS rm_all_zero,
    countIf(timeSeriesGroupToTags(timeSeriesCopyTag(g, other_g, 'b_mid')) = timeSeriesCopyTag(tags, other_tags, 'b_mid')) AS copy_one,
    countIf(timeSeriesGroupToTags(timeSeriesCopyTags(g, other_g, ['b_mid', 'extra', 'z_last'])) = timeSeriesCopyTags(tags, other_tags, ['b_mid', 'extra', 'z_last'])) AS copy_multi,
    countIf(timeSeriesGroupToTags(timeSeriesJoinTags(g, 'joined', ':', ['a_first', 'z_last'])) = timeSeriesJoinTags(tags, 'joined', ':', ['a_first', 'z_last'])) AS join_ok,
    countIf(timeSeriesGroupToTags(timeSeriesReplaceTag(g, 'rep', 'p_$1', 'z_last', 'z(.*)')) = timeSeriesReplaceTag(tags, 'rep', 'p_$1', 'z_last', 'z(.*)')) AS replace_ok,
    countIf(timeSeriesExtractTag(g, 'b_mid') = timeSeriesExtractTag(tags, 'b_mid')) AS extract_ok,
    countIf(timeSeriesGroupToSamplingKey(g) = timeSeriesGroupToSamplingKey(tags)) AS sampling_key_ok
FROM
(
    SELECT
        map('__name__', 'hist_bucket', 'a_first', concat('a', toString(number % 50)), 'b_mid', concat('b', toString(number % 100)), 'z_last', concat('z', toString(number % 500))) AS tags,
        map('b_mid', concat('nb', toString(number % 25)), 'extra', concat('e', toString(number % 10))) AS other_tags,
        timeSeriesTagsToGroup(tags) AS g,
        timeSeriesTagsToGroup(other_tags) AS other_g
    FROM numbers_mt(2000)
)
SETTINGS max_threads = 32, max_block_size = 256;

-- 5. Out-of-bounds group errors.
SELECT timeSeriesGroupToTags(toUInt64(999999)); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesGroupToSamplingKey(toUInt64(999999)); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesExtractTag(toUInt64(999999), 'a'); -- { serverError BAD_ARGUMENTS }
