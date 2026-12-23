#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Common/SipHash.h>
#include <Common/thread_local_rng.h>
#include <Core/Block.h>

#include <algorithm>
#include <random>


namespace DB
{

namespace
{
    /// An entry lives at least this part of the expiration period: the rest is cut off by a random amount,
    /// so the rows written together don't expire together.
    constexpr Float64 MIN_LIFETIME_RATIO = 0.8;

    /// Cap opportunistic prefills per insert block to avoid a catch-up burst when a replica starts
    /// late inside the prefill window while keeping small blocks deterministic.
    constexpr size_t MIN_PREFILLS_PER_BLOCK = 64;
    constexpr size_t PREFILL_CAP_DIVISOR = 32;

    /// Returns `block` without the rows filtered out, `num_passed_rows` is the number of rows passing the filter.
    Block applyFilter(const Block & block, PaddedSpan<const UInt8> filter, size_t num_passed_rows)
    {
        if (num_passed_rows == block.rows())
            return block;
        if (!num_passed_rows)
            return block.cloneEmpty();

        Columns filtered_columns;
        filtered_columns.reserve(block.columns());
        for (const auto & column : block)
            filtered_columns.push_back(column.column->filter(filter, num_passed_rows));
        return block.cloneWithColumns(filtered_columns);
    }

    void addBucketToPendingRow(
        TimeSeriesDeduplicationCache::PendingRow & pending,
        TimeSeriesDeduplicationCache::RowHash row_hash,
        Int64 bucket)
    {
        if (pending.row_hash != row_hash || pending.bucket_count == 0)
        {
            pending = TimeSeriesDeduplicationCache::PendingRow{
                .row_hash = row_hash,
                .buckets = {bucket, 0},
                .bucket_count = 1,
            };
            return;
        }

        if (pending.bucket_count == 1)
        {
            if (bucket == pending.buckets[0])
                return;
            if (bucket > pending.buckets[0])
            {
                pending.buckets[1] = pending.buckets[0];
                pending.buckets[0] = bucket;
            }
            else
            {
                pending.buckets[1] = bucket;
            }
            pending.bucket_count = 2;
            return;
        }

        if (bucket == pending.buckets[0] || bucket == pending.buckets[1])
            return;

        if (bucket > pending.buckets[0])
        {
            pending.buckets[1] = pending.buckets[0];
            pending.buckets[0] = bucket;
        }
        else if (bucket > pending.buckets[1])
        {
            pending.buckets[1] = bucket;
        }
    }
}

TimeSeriesDeduplicationCache::TimeSeriesDeduplicationCache(
    size_t max_size_bytes_,
    UInt64 expiration_seconds_,
    CurrentMetrics::Metric entries_metric,
    CurrentMetrics::Metric bytes_metric,
    ProfileEvents::Event hits_event_,
    ProfileEvents::Event misses_event_,
    bool bucketed_,
    Clock clock_)
    : cache(bytes_metric, entries_metric, max_size_bytes_)
    , expiration_seconds(expiration_seconds_)
    , bucketed(bucketed_)
    , max_pending_rows(max_size_bytes_ / (bucketed_ ? APPROXIMATE_BUCKETED_ENTRY_SIZE : APPROXIMATE_ENTRY_SIZE))
    , hits_event(hits_event_)
    , misses_event(misses_event_)
    , clock(std::move(clock_))
{
}

TimeSeriesDeduplicationCache::TimePoint TimeSeriesDeduplicationCache::currentTime() const
{
    return clock ? clock() : std::chrono::steady_clock::now();
}

Block TimeSeriesDeduplicationCache::filterOutWrittenRows(
    const Block & block, size_t key_column_index, PendingRows & pending_rows, PaddedPODArray<UInt8> filter)
{
    chassert(!bucketed);
    size_t num_rows = block.rows();
    if (num_rows == 0)
        return block.cloneEmpty();

    if (!filter.empty() && (countBytesInFilter(filter) == 0))
        return block.cloneEmpty();

    if (filter.empty())
        filter.resize_fill(num_rows, true);
    chassert(filter.size() == num_rows);

    size_t num_passed_rows = excludeWrittenRowsFromFilter(block, key_column_index, filter, pending_rows);
    return applyFilter(block, filter, num_passed_rows);
}

TimeSeriesDeduplicationCache::BucketSelection TimeSeriesDeduplicationCache::selectBucketsToWrite(
    const Block & block,
    size_t key_column_index,
    std::span<const BucketSample> series_buckets,
    std::span<const size_t> series_bucket_offsets,
    const BucketPrefillConfig & prefill,
    PendingRows & pending_rows)
{
    chassert(bucketed);
    const size_t num_series = block.rows();
    chassert(series_bucket_offsets.size() == num_series);

    BucketSelection result;
    result.replicate_offsets.resize(num_series);
    if (num_series == 0 || series_buckets.empty())
    {
        std::fill(result.replicate_offsets.begin(), result.replicate_offsets.end(), 0);
        return result;
    }

    HashedRows hashed_rows;
    hashed_rows.reserve(num_series);
    std::vector<KeyHash> key_hashes;
    key_hashes.reserve(num_series);

    const IColumn & key_column = *block.getByPosition(key_column_index).column;
    for (size_t row = 0; row != num_series; ++row)
    {
        const size_t b_start = (row == 0) ? 0 : series_bucket_offsets[row - 1];
        const size_t b_end = series_bucket_offsets[row];
        if (b_start == b_end)
            continue;

        SipHash key_hash_calculator;
        key_column.updateHashWithValue(row, key_hash_calculator);

        SipHash row_hash_calculator;
        for (const auto & column : block)
            column.column->updateHashWithValue(row, row_hash_calculator);

        const KeyHash key_hash = key_hash_calculator.get128();
        hashed_rows.push_back({.key_hash = key_hash, .row_hash = row_hash_calculator.get128(), .row_in_filter = row});
        key_hashes.push_back(key_hash);
    }

    auto written_rows = cache.getMany(key_hashes);
    const auto now = currentTime();

    const size_t max_prefills_in_block = std::max(MIN_PREFILLS_PER_BLOCK, hashed_rows.size() / PREFILL_CAP_DIVISOR);
    const bool prefill_enabled = (prefill.prefill_window > 0) && (prefill.bucket_step > 0);
    size_t prefilled_in_block = 0;
    size_t num_hits = 0;
    size_t num_misses = 0;

    PaddedPODArray<UInt8> emitted_series(hashed_rows.size(), false);
    size_t h = 0;

    for (size_t row = 0; row != num_series; ++row)
    {
        const size_t b_start = (row == 0) ? 0 : series_bucket_offsets[row - 1];
        const size_t b_end = series_bucket_offsets[row];
        if (b_start == b_end)
        {
            result.replicate_offsets[row] = result.buckets.size();
            continue;
        }

        chassert(h < hashed_rows.size() && hashed_rows[h].row_in_filter == row);
        const KeyHash key_hash = hashed_rows[h].key_hash;
        const RowHash row_hash = hashed_rows[h].row_hash;
        const auto & written_row = written_rows[h];
        const size_t emitted_before = result.buckets.size();

        auto pending_it = pending_rows.find(key_hash);
        bool pending_row_matches = (pending_it != pending_rows.end() && pending_it->second.row_hash == row_hash);
        bool pending_row_conflicts = (pending_it != pending_rows.end() && pending_it->second.row_hash != row_hash);

        auto has_unexpired_in_cache = [&](Int64 bucket) -> bool
        {
            if (!written_row || written_row->row_hash != row_hash)
                return false;
            if (written_row->buckets[0].bucket == bucket && !isExpired(written_row->buckets[0].expiration_time, now))
                return true;
            if (written_row->has_second_bucket && written_row->buckets[1].bucket == bucket
                && !isExpired(written_row->buckets[1].expiration_time, now))
                return true;
            return false;
        };

        auto is_bucket_pending = [&](Int64 bucket) -> bool
        {
            if (!pending_row_matches)
                return false;
            const auto & pending = pending_it->second;
            for (UInt8 k = 0; k < pending.bucket_count; ++k)
            {
                if (pending.buckets[k] == bucket)
                    return true;
            }
            return false;
        };

        auto record_pending = [&](Int64 bucket)
        {
            if (pending_it == pending_rows.end())
            {
                pending_it = pending_rows.emplace(
                    key_hash, PendingRow{.row_hash = row_hash, .buckets = {bucket, 0}, .bucket_count = 1}).first;
            }
            else
            {
                addBucketToPendingRow(pending_it->second, row_hash, bucket);
            }
            pending_row_matches = true;
            pending_row_conflicts = false;
        };

        for (size_t j = b_start; j != b_end; ++j)
        {
            const Int64 bucket = series_buckets[j].bucket;
            if (is_bucket_pending(bucket) || (!pending_row_conflicts && has_unexpired_in_cache(bucket)))
            {
                ++num_hits;
            }
            else
            {
                result.buckets.push_back(bucket);
                record_pending(bucket);
                ++num_misses;
            }
        }

        if (prefill_enabled && prefilled_in_block < max_prefills_in_block && !pending_row_conflicts)
        {
            const BucketSample & last = series_buckets[b_end - 1];
            if (has_unexpired_in_cache(last.bucket)
                && last.bucket <= prefill.max_representable_time
                && (static_cast<UInt64>(prefill.max_representable_time) - static_cast<UInt64>(last.bucket))
                    >= static_cast<UInt64>(prefill.bucket_step))
            {
                const Int64 next_bucket = last.bucket + prefill.bucket_step;
                const Int64 bucket_end = prefill.end_inclusive_buckets ? last.bucket : next_bucket;
                if (last.max_timestamp <= bucket_end
                    && !is_bucket_pending(next_bucket)
                    && !has_unexpired_in_cache(next_bucket))
                {
                    const UInt64 remaining = static_cast<UInt64>(bucket_end) - static_cast<UInt64>(last.max_timestamp);
                    const UInt64 window = static_cast<UInt64>(prefill.prefill_window);
                    if (remaining <= window)
                    {
                        SipHash prefill_hash;
                        prefill_hash.update(key_hash);
                        prefill_hash.update(next_bucket);
                        const UInt64 offset = prefill_hash.get64() % window;
                        if (remaining <= window - offset)
                        {
                            result.buckets.push_back(next_bucket);
                            record_pending(next_bucket);
                            ++num_misses;
                            ++prefilled_in_block;
                        }
                    }
                }
            }
        }

        const size_t emitted_for_series = result.buckets.size() - emitted_before;
        if (emitted_for_series > 0)
            emitted_series[h] = true;
        if (emitted_for_series > 1)
            result.has_multi_bucket_series = true;
        result.replicate_offsets[row] = result.buckets.size();
        ++h;
    }

    for (size_t i = hashed_rows.size(); (i > 0) && (pending_rows.size() > max_pending_rows); --i)
    {
        if (!emitted_series[i - 1])
            continue;

        if (pending_rows.erase(hashed_rows[i - 1].key_hash) && written_rows[i - 1])
            cache.remove(hashed_rows[i - 1].key_hash);
    }

    ProfileEvents::increment(hits_event, num_hits);
    ProfileEvents::increment(misses_event, num_misses);
    return result;
}

size_t TimeSeriesDeduplicationCache::excludeWrittenRowsFromFilter(
    const Block & block, size_t key_column_index, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows)
{
    auto hashed_rows = hashRows(block, key_column_index, filter);

    std::vector<KeyHash> key_hashes;
    key_hashes.reserve(hashed_rows.size());
    for (const auto & hashed_row : hashed_rows)
        key_hashes.push_back(hashed_row.key_hash);
    auto written_rows = cache.getMany(key_hashes);

    size_t num_hits = excludeDuplicateRowsFromFilter(hashed_rows, written_rows, filter, pending_rows);
    trimPendingRows(hashed_rows, written_rows, pending_rows, filter);

    size_t num_misses = hashed_rows.size() - num_hits;
    ProfileEvents::increment(hits_event, num_hits);
    ProfileEvents::increment(misses_event, num_misses);
    return num_misses;
}

TimeSeriesDeduplicationCache::HashedRows TimeSeriesDeduplicationCache::hashRows(
    const Block & block, size_t key_column_index, PaddedSpan<const UInt8> filter)
{
    size_t num_rows = block.rows();
    HashedRows hashed_rows;
    hashed_rows.reserve(num_rows);

    const IColumn & key_column = *block.getByPosition(key_column_index).column;
    for (size_t row = 0; row != num_rows; ++row)
    {
        if (!filter[row])
            continue;

        SipHash key_hash_calculator;
        key_column.updateHashWithValue(row, key_hash_calculator);

        SipHash row_hash_calculator;
        for (const auto & column : block)
            column.column->updateHashWithValue(row, row_hash_calculator);

        hashed_rows.push_back({.key_hash = key_hash_calculator.get128(), .row_hash = row_hash_calculator.get128(), .row_in_filter = row});
    }
    return hashed_rows;
}

size_t TimeSeriesDeduplicationCache::excludeDuplicateRowsFromFilter(
    const HashedRows & hashed_rows, const WrittenRows & written_rows, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows) const
{
    size_t num_excluded_rows = 0;
    auto now = currentTime();

    for (size_t i = 0; i != hashed_rows.size(); ++i)
    {
        const auto & [key_hash, row_hash, row_in_filter] = hashed_rows[i];

        /// The row of a key pending in this insert is compared with the pending row, not with the row written by an earlier insert.
        auto pending_it = pending_rows.find(key_hash);
        if (pending_it != pending_rows.end())
        {
            auto & pending_row_hash = pending_it->second.row_hash;
            if (pending_row_hash == row_hash)
            {
                /// The same row is already pending, so it's skipped.
                filter[row_in_filter] = false;
                ++num_excluded_rows;
            }
            else
            {
                /// The row has other values than the pending row of the key, so it's written and becomes the pending row.
                pending_row_hash = row_hash;
            }
            continue;
        }

        /// The same row was written by an earlier insert and its entry hasn't expired, so it's skipped.
        const auto & written_row = written_rows[i];
        if (written_row && (written_row->row_hash == row_hash) && !isExpired(written_row->buckets[0].expiration_time, now))
        {
            filter[row_in_filter] = false;
            ++num_excluded_rows;
            continue;
        }

        /// The row is new or its values have changed, so it's written and becomes the pending row of the key.
        pending_rows.emplace(key_hash, PendingRow{.row_hash = row_hash, .buckets = {0, 0}, .bucket_count = 1});
    }

    return num_excluded_rows;
}

void TimeSeriesDeduplicationCache::trimPendingRows(
    const HashedRows & hashed_rows, const WrittenRows & written_rows, PendingRows & pending_rows, PaddedSpan<const UInt8> filter)
{
    /// The map is capped by the capacity of the cache, see PendingRows.
    for (size_t i = hashed_rows.size(); (i > 0) && (pending_rows.size() > max_pending_rows); --i)
    {
        const auto & hashed_row = hashed_rows[i - 1];

        /// A duplicate row doesn't count, a key is forgotten by its last written row.
        if (!filter[hashed_row.row_in_filter])
            continue;

        if (pending_rows.erase(hashed_row.key_hash) && written_rows[i - 1])
            cache.remove(hashed_row.key_hash);
    }
}

TimeSeriesDeduplicationCache::TimePoint TimeSeriesDeduplicationCache::getExpirationTime(TimePoint now, Float64 lifetime_ratio) const
{
    /// `steady_clock` counts nanoseconds in `Int64`, so an expiration period which doesn't fit means the entry never expires.
    auto max_lifetime_seconds = std::chrono::duration_cast<std::chrono::seconds>(TimePoint::max() - now).count();
    if (expiration_seconds >= static_cast<UInt64>(max_lifetime_seconds))
        return TimePoint::max();

    std::chrono::duration<Float64> lifetime{static_cast<Float64>(expiration_seconds) * lifetime_ratio};
    return now + std::chrono::duration_cast<TimePoint::duration>(lifetime);
}

bool TimeSeriesDeduplicationCache::isExpired(TimePoint expiration_time, TimePoint now)
{
    return now >= expiration_time;
}

void TimeSeriesDeduplicationCache::markRowsAsWritten(PendingRows && pending_rows_)
{
    PendingRows pending_rows = std::move(pending_rows_);
    if (pending_rows.empty())
        return;

    std::vector<KeyHash> key_hashes;
    std::vector<Cache::MappedPtr> written_rows;
    key_hashes.reserve(pending_rows.size());
    written_rows.reserve(pending_rows.size());

    /// A row already in the cache is replaced: either its values have changed, or a concurrent insert has just written the same
    /// row, and then the time of writing is correct anyway.
    auto now = currentTime();
    std::uniform_real_distribution<Float64> lifetime_ratio_distribution(MIN_LIFETIME_RATIO, 1);
    for (const auto & [key_hash, pending_row] : pending_rows)
    {
        auto row = std::make_shared<WrittenRow>();
        row->row_hash = pending_row.row_hash;
        row->is_bucketed = bucketed;
        row->has_second_bucket = bucketed && (pending_row.bucket_count >= 2);
        const UInt8 num_slots = bucketed ? pending_row.bucket_count : 1;
        for (UInt8 j = 0; j < num_slots; ++j)
        {
            Float64 lifetime_ratio = lifetime_ratio_distribution(thread_local_rng);
            row->buckets[j] = BucketSlot{
                .bucket = bucketed ? pending_row.buckets[j] : 0,
                .expiration_time = getExpirationTime(now, lifetime_ratio),
            };
        }

        key_hashes.push_back(key_hash);
        written_rows.push_back(std::move(row));
    }

    if (!bucketed)
    {
        cache.setMany(key_hashes, written_rows);
        return;
    }

    cache.upsertMany(
        key_hashes,
        written_rows,
        [now](const WrittenRow & existing, WrittenRow & incoming)
        {
            if (existing.row_hash != incoming.row_hash)
                return;

            std::array<BucketSlot, 4> merged{};
            size_t count = 0;

            auto add_slot = [&](const BucketSlot & slot)
            {
                for (size_t k = 0; k < count; ++k)
                {
                    if (merged[k].bucket == slot.bucket)
                    {
                        if (slot.expiration_time > merged[k].expiration_time)
                            merged[k].expiration_time = slot.expiration_time;
                        return;
                    }
                }
                merged[count++] = slot;
            };

            add_slot(incoming.buckets[0]);
            if (incoming.has_second_bucket)
                add_slot(incoming.buckets[1]);

            if (!isExpired(existing.buckets[0].expiration_time, now))
                add_slot(existing.buckets[0]);
            if (existing.has_second_bucket && !isExpired(existing.buckets[1].expiration_time, now))
                add_slot(existing.buckets[1]);

            std::sort(
                merged.begin(),
                merged.begin() + static_cast<std::ptrdiff_t>(count),
                [](const BucketSlot & a, const BucketSlot & b) { return a.bucket > b.bucket; });

            incoming.buckets[0] = merged[0];
            if (count >= 2)
            {
                incoming.buckets[1] = merged[1];
                incoming.has_second_bucket = true;
            }
            else
            {
                incoming.buckets[1] = {};
                incoming.has_second_bucket = false;
            }
        });
}

}
