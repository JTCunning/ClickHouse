#pragma once

#include <Columns/IColumn.h>
#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/PaddedSpan.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <array>
#include <chrono>
#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>


namespace DB
{
class Block;

/// Remembers the rows recently written to a target table of a TimeSeries table, so that the same rows
/// aren't written with every insert (the description of a metric family and the tags of a time series arrive with every scrape).
///
/// A row is identified by its key column, and the cache remembers the latest row of each key as the hash of all its values.
/// In bucketed mode, each key stores up to two recent `(bucket, expiration_time)` slots so bucket rollovers update the
/// existing entry in place instead of creating a second cache key and churning the SLRU probationary queue.
/// A row with a changed value is written and replaces the remembered one, so the target table gets the changes in their order.
/// Collapsing the duplicates is the job of the target table's engine (`ReplacingMergeTree` or `AggregatingMergeTree`).
///
/// An entry expires when its lifetime has passed since the row was written, hits don't prolong it. The actual lifetime of an entry
/// is uniformly random in the range `[0.8 * expiration_seconds, expiration_seconds]`, so the rows written together aren't all
/// written again at the same moment. So every row is written again at least once per expiration period, and any difference
/// between the cache and the table disappears within that period.
/// When the cache is full, the entries used only once are evicted first, then the least recently used ones (the `SLRU` policy).
/// The size of the cache is estimated from the number of entries.
///
/// The cache is local to the server and doesn't notice direct changes to the target table.
/// `SYSTEM DROP TIME SERIES CACHES` clears it without waiting for the expiration.
class TimeSeriesDeduplicationCache
{
public:
    using KeyHash = UInt128;
    using RowHash = UInt128;
    using TimePoint = std::chrono::steady_clock::time_point;

    /// One distinct bucket observed for a series in an insert block, with its maximum sample timestamp.
    struct BucketSample
    {
        Int64 bucket = 0;
        Int64 max_timestamp = 0;
    };

    /// Controls hash-ramped next-bucket prefill for warm cached series approaching a bucket boundary.
    /// Set `prefill_window = 0` to disable prefill.
    struct BucketPrefillConfig
    {
        Int64 bucket_step = 0;
        Int64 prefill_window = 0;
        Int64 max_representable_time = 0;
        bool end_inclusive_buckets = false;
    };

    /// Rows selected for writing to a bucketed tags table: `replicate_offsets` maps each series row of the
    /// input tags block to its emitted buckets in `buckets`.
    struct BucketSelection
    {
        IColumn::Offsets replicate_offsets;
        VectorWithMemoryTracking<Int64> buckets;
        bool has_multi_bucket_series = false;
    };

    /// The pending state for one key in the current insert. Kept apart from the cache until the insert finishes,
    /// because a failed insert must not make later inserts skip its rows.
    struct PendingRow
    {
        RowHash row_hash{};
        std::array<Int64, 2> buckets{};
        UInt8 bucket_count = 0;
    };

    /// The map holds at most as many keys as the cache. When a block overflows it, the keys of the block's last
    /// written rows are forgotten and removed from the cache too, so that an older row of such a key isn't skipped
    /// when it's written again.
    using PendingRows = UnorderedMapWithMemoryTracking<KeyHash, PendingRow, UInt128TrivialHash>;

    /// The source of the current time, replaceable by tests. An empty function uses the steady clock.
    using Clock = std::function<TimePoint()>;

private:
    struct BucketSlot
    {
        Int64 bucket = 0;
        TimePoint expiration_time{};
    };

    /// Immutable entry stored in the cache.
    /// Unbucketed mode uses `buckets[0]` with `bucket = 0` and `is_bucketed = false`.
    /// Bucketed mode stores up to two `(bucket, expiration_time)` slots (most recent first).
    struct WrittenRow
    {
        RowHash row_hash{};
        std::array<BucketSlot, 2> buckets{};
        bool is_bucketed = false;
        bool has_second_bucket = false;
    };

public:
    /// The approximate heap footprint of one unbucketed entry (`metric_families` and unbucketed `tags`):
    /// hash-map node, recency-list node, and shared value with its control block.
    static constexpr size_t APPROXIMATE_ENTRY_SIZE
        = (sizeof(KeyHash) + 6 * sizeof(void *)) + (sizeof(KeyHash) + 2 * sizeof(void *)) + (sizeof(RowHash) + sizeof(TimePoint) + 3 * sizeof(void *));

    /// The approximate heap footprint of one bucketed entry storing up to two bucket slots per series.
    static constexpr size_t APPROXIMATE_BUCKETED_ENTRY_SIZE
        = (sizeof(KeyHash) + 6 * sizeof(void *)) + (sizeof(KeyHash) + 2 * sizeof(void *)) + (sizeof(WrittenRow) + 3 * sizeof(void *));

    TimeSeriesDeduplicationCache(
        size_t max_size_bytes_,
        UInt64 expiration_seconds_,
        CurrentMetrics::Metric entries_metric,
        CurrentMetrics::Metric bytes_metric,
        ProfileEvents::Event hits_event_,
        ProfileEvents::Event misses_event_,
        bool bucketed_ = false,
        Clock clock_ = {});

    /// Returns `block` without the rows already written by earlier inserts (found in the cache) and without the rows pending
    /// in the same insert (found in `pending_rows`). A row is identified by the column `key_column_index` and counts as the same
    /// only if all its values are equal. The other rows are added to `pending_rows`, pass them to `markRowsAsWritten`
    /// after they are written.
    /// The rows with `filter[row] == 0` (if `filter` is passed) are removed too, without being looked up.
    Block filterOutWrittenRows(const Block & block, size_t key_column_index, PendingRows & pending_rows, PaddedPODArray<UInt8> filter = {});

    /// Selects which `(series, bucket)` rows of a bucketed tags block need to be written, skipping pairs already
    /// in the cache or `pending_rows` and optionally prefilling the next bucket for warm cached series inside
    /// `prefill.prefill_window` of the bucket end.
    BucketSelection selectBucketsToWrite(
        const Block & block,
        size_t key_column_index,
        std::span<const BucketSample> series_buckets,
        std::span<const size_t> series_bucket_offsets,
        const BucketPrefillConfig & prefill,
        PendingRows & pending_rows);

    /// Moves the pending rows to the cache, so that later inserts skip them, and leaves `pending_rows` empty.
    /// Called after the pending rows have been written to the table.
    void markRowsAsWritten(PendingRows && pending_rows);

private:
    struct WrittenRowWeight
    {
        size_t operator()(const WrittenRow & row) const
        {
            return row.is_bucketed ? APPROXIMATE_BUCKETED_ENTRY_SIZE : APPROXIMATE_ENTRY_SIZE;
        }
    };

    using Cache = CacheBase<KeyHash, WrittenRow, UInt128TrivialHash, WrittenRowWeight>;

    /// A row of a block passing the filter, with the hash of its key and the hash of all its values.
    struct HashedRow
    {
        KeyHash key_hash;
        RowHash row_hash;
        size_t row_in_filter;
    };
    using HashedRows = VectorWithMemoryTracking<HashedRow>;

    /// The entries of the cache for the keys of `HashedRows`, in the same order. An entry is null if the key isn't in the cache.
    using WrittenRows = std::vector<Cache::MappedPtr>;

    /// Resets `filter` for the rows of `block` already written or pending, and adds the other rows passing the filter
    /// to `pending_rows`, which is then trimmed to the capacity of the cache. Returns the number of rows passing the filter.
    size_t excludeWrittenRowsFromFilter(
        const Block & block, size_t key_column_index, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows);

    /// Calculates the hashes of the rows of `block` passing `filter`.
    static HashedRows hashRows(const Block & block, size_t key_column_index, PaddedSpan<const UInt8> filter);

    /// Resets `filter` for the duplicate rows and returns the number of such duplicate rows.
    /// A row is considered a duplicate in one of the following cases:
    /// - its key is already pending in this insert and the row is the same as the pending row;
    /// - its key isn't pending and the row is the same as the row written by an earlier insert (the entry in `written_rows`),
    ///   and that entry hasn't expired.
    /// Each other row becomes the pending row.
    size_t excludeDuplicateRowsFromFilter(
        const HashedRows & hashed_rows,
        const WrittenRows & written_rows,
        PaddedPODArray<UInt8> & filter,
        PendingRows & pending_rows) const;

    /// Trims `pending_rows` to the capacity of the cache, starting from the keys of the last written rows of the block
    /// (the rows passing `filter`). The trimmed keys are removed from the cache too, see `PendingRows`.
    void trimPendingRows(
        const HashedRows & hashed_rows,
        const WrittenRows & written_rows,
        PendingRows & pending_rows,
        PaddedSpan<const UInt8> filter);

    /// Whether `expiration_time` has passed: such an entry doesn't make a row a duplicate.
    static bool isExpired(TimePoint expiration_time, TimePoint now);

    /// The time when an entry written at `now` expires: `lifetime_ratio` of the expiration period after `now`.
    TimePoint getExpirationTime(TimePoint now, Float64 lifetime_ratio) const;

    TimePoint currentTime() const;

    Cache cache;
    const UInt64 expiration_seconds;
    const bool bucketed;
    const size_t max_pending_rows;
    const ProfileEvents::Event hits_event;
    const ProfileEvents::Event misses_event;
    const Clock clock;
};

using TimeSeriesDeduplicationCachePtr = std::shared_ptr<TimeSeriesDeduplicationCache>;

}
