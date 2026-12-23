#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnString.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>

#include <gtest/gtest.h>

#include <chrono>
#include <limits>
#include <thread>
#include <vector>

using namespace DB;

namespace CurrentMetrics
{
    extern const Metric TimeSeriesTagsDeduplicationCacheEntries;
    extern const Metric TimeSeriesTagsDeduplicationCacheBytes;
}

namespace ProfileEvents
{
    extern const Event TimeSeriesTagsDeduplicationCacheHits;
    extern const Event TimeSeriesTagsDeduplicationCacheMisses;
}

namespace
{
    Block makeBlock(const std::vector<String> & keys)
    {
        auto column = ColumnString::create();
        for (const auto & key : keys)
            column->insert(key);
        return Block{ColumnWithTypeAndName{std::move(column), DB::make_intrusive<DataTypeString>(), "key"}};
    }

    Block makeKeyValueBlock(const std::vector<String> & keys, const std::vector<String> & values)
    {
        auto key_col = ColumnString::create();
        auto val_col = ColumnString::create();
        for (size_t i = 0; i != keys.size(); ++i)
        {
            key_col->insert(keys[i]);
            val_col->insert(values[i]);
        }
        return Block{
            ColumnWithTypeAndName{std::move(key_col), DB::make_intrusive<DataTypeString>(), "key"},
            ColumnWithTypeAndName{std::move(val_col), DB::make_intrusive<DataTypeString>(), "val"},
        };
    }

    std::vector<String> keysOf(const Block & block)
    {
        std::vector<String> keys;
        const auto & column = *block.getByPosition(0).column;
        for (size_t i = 0; i != column.size(); ++i)
            keys.emplace_back(column.getDataAt(i));
        return keys;
    }

    std::vector<String> makeKeys(size_t num_keys)
    {
        std::vector<String> keys;
        for (size_t i = 0; i != num_keys; ++i)
            keys.push_back("k" + std::to_string(i));
        return keys;
    }

    struct Fixture
    {
        static constexpr UInt64 EXPIRATION_SECONDS = 3600;
        /// Mirrors `MIN_LIFETIME_RATIO` in TimeSeriesDeduplicationCache.cpp.
        static constexpr UInt64 MIN_LIFETIME_SECONDS = EXPIRATION_SECONDS * 4 / 5;

        TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};

        TimeSeriesDeduplicationCache cache;

        explicit Fixture(UInt64 expiration_seconds = EXPIRATION_SECONDS)
            : cache(
                  1024 * 1024,
                  expiration_seconds,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheHits,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses,
                  /* bucketed_ = */ false,
                  [this] { return now; })
        {
        }

        /// Writes `keys` and marks them as written.
        void write(const std::vector<String> & keys)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            auto written = cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows);
            ASSERT_EQ(keysOf(written), keys);
            cache.markRowsAsWritten(std::move(pending_rows));
        }

        /// Returns the keys an insert of `keys` would write now, without marking them as written.
        std::vector<String> toWrite(const std::vector<String> & keys)
        {
            TimeSeriesDeduplicationCache::PendingRows pending_rows;
            return keysOf(cache.filterOutWrittenRows(makeBlock(keys), 0, pending_rows));
        }
    };

    struct BucketedFixture
    {
        static constexpr Int64 BUCKET_STEP = 86400;
        static constexpr Int64 PREFILL_WINDOW = 3600;
        static constexpr UInt64 EXPIRATION_SECONDS = 108000;

        TimeSeriesDeduplicationCache::TimePoint now{std::chrono::steady_clock::time_point{} + std::chrono::hours(1000)};
        TimeSeriesDeduplicationCache cache;

        explicit BucketedFixture(size_t max_size_bytes = 4 * 1024 * 1024, UInt64 expiration_seconds = EXPIRATION_SECONDS)
            : cache(
                  max_size_bytes,
                  expiration_seconds,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheEntries,
                  CurrentMetrics::TimeSeriesTagsDeduplicationCacheBytes,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheHits,
                  ProfileEvents::TimeSeriesTagsDeduplicationCacheMisses,
                  /* bucketed_ = */ true,
                  [this] { return now; })
        {
        }

        static TimeSeriesDeduplicationCache::BucketPrefillConfig makePrefill(
            Int64 prefill_window = PREFILL_WINDOW, bool end_inclusive = true)
        {
            return {
                .bucket_step = BUCKET_STEP,
                .prefill_window = prefill_window,
                .max_representable_time = std::numeric_limits<Int64>::max(),
                .end_inclusive_buckets = end_inclusive,
            };
        }

        TimeSeriesDeduplicationCache::BucketSelection writeSingleBucketPerSeries(
            const Block & block,
            Int64 bucket,
            Int64 max_ts,
            const TimeSeriesDeduplicationCache::BucketPrefillConfig & prefill)
        {
            const size_t n = block.rows();
            std::vector<TimeSeriesDeduplicationCache::BucketSample> samples(n, {.bucket = bucket, .max_timestamp = max_ts});
            std::vector<size_t> offsets(n);
            for (size_t i = 0; i != n; ++i)
                offsets[i] = i + 1;

            TimeSeriesDeduplicationCache::PendingRows pending;
            auto selection = cache.selectBucketsToWrite(block, 0, samples, offsets, prefill, pending);
            cache.markRowsAsWritten(std::move(pending));
            return selection;
        }
    };
}

TEST(TimeSeriesDeduplicationCache, RowsWrittenTogetherExpireAcrossTheLastFifth)
{
    Fixture f;

    const auto keys = makeKeys(100);
    f.write(keys);

    const auto written_at = f.now;

    f.now = written_at;
    EXPECT_EQ(f.toWrite(keys).size(), 0u);

    f.now = written_at + std::chrono::seconds(Fixture::MIN_LIFETIME_SECONDS - 1);
    EXPECT_EQ(f.toWrite(keys).size(), 0u);

    /// Each row's lifetime is uniform over the last fifth, so the chance that all 100 land on one side of the midpoint is 2 * 2^-100.
    f.now = written_at + std::chrono::seconds((Fixture::MIN_LIFETIME_SECONDS + Fixture::EXPIRATION_SECONDS) / 2);
    size_t num_expired_at_midpoint = f.toWrite(keys).size();
    EXPECT_GT(num_expired_at_midpoint, 0u);
    EXPECT_LT(num_expired_at_midpoint, 100u);

    f.now = written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite(keys).size(), 100u);
}

TEST(TimeSeriesDeduplicationCache, RewriteRestartsThePeriod)
{
    Fixture f;

    f.write({"a"});

    const auto first_written_at = f.now;
    f.now = first_written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
    f.write({"a"});

    const auto second_written_at = f.now;
    f.now = second_written_at + std::chrono::seconds(Fixture::MIN_LIFETIME_SECONDS - 1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now = second_written_at + std::chrono::seconds(Fixture::EXPIRATION_SECONDS);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, MaximumExpirationNeverExpires)
{
    Fixture f(std::numeric_limits<UInt64>::max());

    f.write({"a"});

    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::seconds(1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::hours(24 * 365 * 100);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});
}

TEST(TimeSeriesDeduplicationCache, OneSecondPeriodExpiresWithinASecond)
{
    Fixture f(1);

    f.write({"a"});

    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{});

    f.now += std::chrono::seconds(1);
    EXPECT_EQ(f.toWrite({"a"}), std::vector<String>{"a"});
}

TEST(TimeSeriesDeduplicationCache, BucketedTwoSlotRetentionAcrossStraddle)
{
    BucketedFixture f;
    const auto block = makeBlock(makeKeys(40));
    const auto prefill = BucketedFixture::makePrefill(/* prefill_window = */ 3600, /* end_inclusive = */ true);

    const Int64 b1 = 86400;
    const Int64 b2 = 172800;

    /// Cold insert near end of b1 writes b1 only (cache-gated: no prefill on first insert).
    auto s1 = f.writeSingleBucketPerSeries(block, b1, b1, prefill);
    ASSERT_EQ(s1.buckets.size(), 40u);
    for (Int64 b : s1.buckets)
        EXPECT_EQ(b, b1);

    /// Second insert at b1 hits b1 and prefills b2 for all 40 series.
    auto s2 = f.writeSingleBucketPerSeries(block, b1, b1, prefill);
    ASSERT_EQ(s2.buckets.size(), 40u);
    for (Int64 b : s2.buckets)
        EXPECT_EQ(b, b2);

    /// After rollover, both b2 (new bucket) and b1 (late straggler) hit with zero writes.
    auto s3 = f.writeSingleBucketPerSeries(block, b2, b1 + 30, prefill);
    EXPECT_EQ(s3.buckets.size(), 0u);

    auto s4 = f.writeSingleBucketPerSeries(block, b1, b1 - 10, prefill);
    EXPECT_EQ(s4.buckets.size(), 0u);
}

TEST(TimeSeriesDeduplicationCache, BucketedSLRURolloverAvoidsProbationaryThrash)
{
    /// Cache holds 400 series (SLRU splits 200 protected + 200 probationary).
    /// 300 active series exceed the 50% protected partition, so old (id, bucket) keying would thrash on rollover.
    constexpr size_t max_entries = 400;
    constexpr size_t active_series = 300;
    BucketedFixture f(max_entries * TimeSeriesDeduplicationCache::APPROXIMATE_BUCKETED_ENTRY_SIZE);

    const auto block = makeBlock(makeKeys(active_series));
    const auto no_prefill = BucketedFixture::makePrefill(/* prefill_window = */ 0);

    const Int64 b1 = 86400;
    const Int64 b2 = 172800;

    /// Populate b1, then hit once to promote entries into SLRU protected queue.
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b1, b1 - 7200, no_prefill).buckets.size(), active_series);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b1, b1 - 7170, no_prefill).buckets.size(), 0u);

    /// Roll over to b2: updates existing per-id entries in place, writing each series exactly once.
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b2, b1 + 30, no_prefill).buckets.size(), active_series);

    /// Subsequent scrape in b2 and straggler in b1 must both have 0 misses (zero probationary self-eviction).
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b2, b1 + 60, no_prefill).buckets.size(), 0u);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b1, b1 - 5, no_prefill).buckets.size(), 0u);
}

TEST(TimeSeriesDeduplicationCache, BucketedConcurrentUpsertAndTagValueChange)
{
    BucketedFixture f;
    const auto keys = makeKeys(200);
    const auto vals_a = std::vector<String>(keys.size(), "v1");
    const auto vals_b = std::vector<String>(keys.size(), "v2");
    const auto block_a = makeKeyValueBlock(keys, vals_a);
    const auto block_b = makeKeyValueBlock(keys, vals_b);
    const auto no_prefill = BucketedFixture::makePrefill(/* prefill_window = */ 0);

    const Int64 b1 = 86400;
    const Int64 b2 = 172800;

    std::vector<TimeSeriesDeduplicationCache::BucketSample> samples_b1(keys.size(), {.bucket = b1, .max_timestamp = b1 - 10});
    std::vector<TimeSeriesDeduplicationCache::BucketSample> samples_b2(keys.size(), {.bucket = b2, .max_timestamp = b1 + 10});
    std::vector<size_t> offsets(keys.size());
    for (size_t i = 0; i != keys.size(); ++i)
        offsets[i] = i + 1;

    /// Concurrent inserts writing b1 and b2 for the same series merge both bucket slots atomically.
    TimeSeriesDeduplicationCache::PendingRows pending_1;
    TimeSeriesDeduplicationCache::PendingRows pending_2;
    auto sel_1 = f.cache.selectBucketsToWrite(block_a, 0, samples_b1, offsets, no_prefill, pending_1);
    auto sel_2 = f.cache.selectBucketsToWrite(block_a, 0, samples_b2, offsets, no_prefill, pending_2);
    ASSERT_EQ(sel_1.buckets.size(), keys.size());
    ASSERT_EQ(sel_2.buckets.size(), keys.size());

    std::thread t1([&] { f.cache.markRowsAsWritten(std::move(pending_1)); });
    std::thread t2([&] { f.cache.markRowsAsWritten(std::move(pending_2)); });
    t1.join();
    t2.join();

    EXPECT_EQ(f.writeSingleBucketPerSeries(block_a, b1, b1 - 5, no_prefill).buckets.size(), 0u);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block_a, b2, b1 + 20, no_prefill).buckets.size(), 0u);

    /// Changing a tag value for the same key invalidates old bucket slots.
    EXPECT_EQ(f.writeSingleBucketPerSeries(block_b, b2, b1 + 30, no_prefill).buckets.size(), keys.size());
    EXPECT_EQ(f.writeSingleBucketPerSeries(block_b, b2, b1 + 40, no_prefill).buckets.size(), 0u);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block_b, b1, b1 - 5, no_prefill).buckets.size(), keys.size());
}

TEST(TimeSeriesDeduplicationCache, BucketedColdStartPrefillCatchUpCap)
{
    BucketedFixture f;
    /// 3200 series => cap is max(64, 3200 / 32) = 100 prefills per insert block.
    constexpr size_t num_series = 3200;
    constexpr size_t expected_cap = num_series / 32;
    const auto block = makeBlock(makeKeys(num_series));
    const auto prefill = BucketedFixture::makePrefill(/* prefill_window = */ 3600, /* end_inclusive = */ true);

    const Int64 b1 = 86400;
    const Int64 b2 = 172800;

    /// Scrape 1 (cold start at end of b1): writes b1 only, zero prefills.
    auto s1 = f.writeSingleBucketPerSeries(block, b1, b1, prefill);
    ASSERT_EQ(s1.buckets.size(), num_series);

    /// Scrapes 2..33 drain the backlog at exactly `expected_cap` series per block.
    size_t total_prefilled = 0;
    for (size_t round = 0; round < 32; ++round)
    {
        auto s = f.writeSingleBucketPerSeries(block, b1, b1, prefill);
        EXPECT_EQ(s.buckets.size(), expected_cap);
        for (Int64 b : s.buckets)
            EXPECT_EQ(b, b2);
        total_prefilled += s.buckets.size();
    }
    EXPECT_EQ(total_prefilled, num_series);

    /// All series are now cached for both b1 and b2.
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b1, b1, prefill).buckets.size(), 0u);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, b2, b1 + 30, prefill).buckets.size(), 0u);
}

TEST(TimeSeriesDeduplicationCache, BucketedPrefillRespectsRepresentableLimits)
{
    BucketedFixture f;
    const auto block = makeBlock(makeKeys(8));
    const Int64 max_ts = std::numeric_limits<Int64>::max();
    const TimeSeriesDeduplicationCache::BucketPrefillConfig prefill{
        .bucket_step = 86400,
        .prefill_window = 3600,
        .max_representable_time = max_ts,
        .end_inclusive_buckets = true,
    };

    /// Bucket at Int64::max cannot add bucket_step without overflow; prefill must skip cleanly.
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, max_ts, max_ts, prefill).buckets.size(), 8u);
    EXPECT_EQ(f.writeSingleBucketPerSeries(block, max_ts, max_ts, prefill).buckets.size(), 0u);
}
