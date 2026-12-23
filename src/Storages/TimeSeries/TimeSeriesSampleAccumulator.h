#pragma once

#include <Common/Logger_fwd.h>
#include <Common/ThreadPool.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTViewTargets.h>
#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>
#include <base/Decimal.h>
#include <base/types.h>

#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <utility>


namespace DB
{

class StorageTimeSeries;

struct TimeSeriesSeriesID
{
    UInt64 metric_name_hash = 0;
    UUID tags_hash{};

    bool operator==(const TimeSeriesSeriesID &) const = default;
    bool operator<(const TimeSeriesSeriesID & other) const
    {
        if (metric_name_hash != other.metric_name_hash)
            return metric_name_hash < other.metric_name_hash;
        return tags_hash.toUnderType() < other.tags_hash.toUnderType();
    }
};

struct TimeSeriesSeriesIDHash
{
    size_t operator()(const TimeSeriesSeriesID & id) const noexcept
    {
        return id.metric_name_hash ^ id.tags_hash.toUnderType().items[0] ^ id.tags_hash.toUnderType().items[1];
    }
};

UInt128 hashTimeSeriesTagString(std::string_view value);
UInt128 combineTimeSeriesSipHash128(UInt128 h1, UInt128 h2);
UInt128 hashSortedTimeSeriesTagPairHashes(std::span<const UInt128> pair_hashes);
TimeSeriesSeriesID computeDefaultTimeSeriesID(
    std::string_view metric_name,
    std::span<const std::pair<std::string_view, std::string_view>> sorted_tags);

struct TimeSeriesHistogramBucketPair
{
    Int32 index = 0;
    Int64 count_int = 0;
    Float64 count_float = 0;
};

struct TimeSeriesHistogramSampleData
{
    Int64 timestamp = 0;
    bool is_float = false;
    TimeSeriesHistogramCounterResetHint counter_reset_hint = TimeSeriesHistogramCounterResetHint::Unknown;
    Int8 schema = 0;
    Float64 zero_threshold = 0;
    Float64 sum = 0;
    Int64 count_int = 0;
    Int64 zero_count_int = 0;
    Float64 count_float = 0;
    Float64 zero_count_float = 0;
    VectorWithMemoryTracking<TimeSeriesHistogramBucketPair> positive;
    VectorWithMemoryTracking<TimeSeriesHistogramBucketPair> negative;
    VectorWithMemoryTracking<Float64> custom_values;
};

struct TimeSeriesFloatSampleEntry
{
    TimeSeriesSeriesID id;
    Int64 timestamp = 0;
    Float64 value = 0;
};

struct TimeSeriesHistogramSampleEntry
{
    TimeSeriesSeriesID id;
    TimeSeriesHistogramSampleData histogram;
};

struct TimeSeriesTagRowEntry
{
    TimeSeriesSeriesID id;
    Int64 tags_bucket = 0;
    String metric_name;
    VectorWithMemoryTracking<std::pair<String, String>> sorted_tags;
};

struct TimeSeriesMetricFamilyEntry
{
    String metric_family;
    String type;
    String unit;
    String help;
};

struct TimeSeriesAccumulatedBatch
{
    VectorWithMemoryTracking<TimeSeriesFloatSampleEntry> float_samples;
    VectorWithMemoryTracking<TimeSeriesHistogramSampleEntry> histogram_samples;
    VectorWithMemoryTracking<TimeSeriesTagRowEntry> tag_rows;
    VectorWithMemoryTracking<TimeSeriesMetricFamilyEntry> metric_families;

    [[nodiscard]] bool empty() const
    {
        return float_samples.empty() && histogram_samples.empty() && tag_rows.empty() && metric_families.empty();
    }
};

class TimeSeriesSampleAccumulator
{
public:
    using CompletionCallback = std::function<void(std::exception_ptr)>;

    struct Config
    {
        size_t max_buffered_samples = 65536;
        size_t max_buffered_bytes = 64ULL << 20;
        UInt64 flush_interval_ms = 50;
    };

    TimeSeriesSampleAccumulator(StorageTimeSeries & storage_, ContextPtr global_context_, Config config_);
    TimeSeriesSampleAccumulator(StorageTimeSeries & storage_, ContextPtr global_context_);
    ~TimeSeriesSampleAccumulator();

    static bool isFastPathCompatible(const StorageTimeSeries & storage, const ContextPtr & context);

    [[nodiscard]] UInt32 getTimestampScale() const { return timestamp_scale; }
    [[nodiscard]] bool hasHistogramsColumn() const { return has_histograms_column; }
    [[nodiscard]] bool hasBucketedTags() const { return tags_bucket_step.value != 0; }
    [[nodiscard]] Int64 computeTagsBucket(Int64 timestamp) const;

    /// Returns true if `(id, tags_bucket)` is already in the deduplication cache or queued for flush.
    bool isSeriesTagWrittenOrPending(const TimeSeriesSeriesID & id, Int64 timestamp);

    void enqueueBatch(
        TimeSeriesAccumulatedBatch && batch,
        ContextPtr insert_context,
        CompletionCallback on_complete,
        bool flush_immediately = false);

    void flushNow();
    void stopAndDrop();

private:
    struct BucketKey
    {
        TimeSeriesSeriesID id;
        Int64 bucket = 0;

        bool operator==(const BucketKey &) const = default;
        bool operator<(const BucketKey & other) const
        {
            if (id < other.id)
                return true;
            if (other.id < id)
                return false;
            return bucket < other.bucket;
        }
    };

    struct BucketKeyHash
    {
        size_t operator()(const BucketKey & key) const noexcept
        {
            return TimeSeriesSeriesIDHash{}(key.id) ^ std::hash<Int64>{}(key.bucket);
        }
    };

    struct SeriesBucketData
    {
        VectorWithMemoryTracking<std::pair<Int64, Float64>> float_samples;
        VectorWithMemoryTracking<TimeSeriesHistogramSampleData> histogram_samples;
    };

    struct PendingBuffer
    {
        UnorderedMapWithMemoryTracking<BucketKey, SeriesBucketData, BucketKeyHash> samples_by_bucket;
        UnorderedMapWithMemoryTracking<BucketKey, TimeSeriesTagRowEntry, BucketKeyHash> tag_rows;
        UnorderedMapWithMemoryTracking<String, TimeSeriesMetricFamilyEntry> metric_families;
        VectorWithMemoryTracking<CompletionCallback> callbacks;
        ContextPtr flush_context;
        size_t num_samples = 0;
        size_t approx_bytes = 0;

        [[nodiscard]] bool empty() const
        {
            return samples_by_bucket.empty() && tag_rows.empty() && metric_families.empty() && callbacks.empty();
        }
    };

    [[nodiscard]] Int64 computeSamplesBucket(Int64 timestamp, Decimal64 step) const;
    void initTableLayout(const ContextPtr & context);
    void backgroundFlushLoop();
    void flushPendingBuffer(PendingBuffer && buffer);
    void pushInnerTableBlock(ViewTarget::Kind kind, Block block, const ContextPtr & context) const;
    [[nodiscard]] Block buildTagsBlock(const UnorderedMapWithMemoryTracking<BucketKey, TimeSeriesTagRowEntry, BucketKeyHash> & tag_rows, const ContextPtr & context) const;
    [[nodiscard]] Block buildSamplesBlock(
        const UnorderedMapWithMemoryTracking<BucketKey, SeriesBucketData, BucketKeyHash> & samples_by_bucket,
        Decimal64 bucket_step) const;
    [[nodiscard]] Block buildMetricFamiliesBlock(const UnorderedMapWithMemoryTracking<String, TimeSeriesMetricFamilyEntry> & metric_families) const;

    StorageTimeSeries & storage;
    ContextPtr global_context;
    const Config config;
    LoggerPtr log;

    DataTypePtr id_type;
    DataTypePtr timestamp_type;
    DataTypePtr value_type;
    DataTypePtr histograms_array_type;
    UInt32 timestamp_scale = 3;
    Decimal64 samples_bucket_step{0};
    std::optional<Decimal64> recent_samples_bucket_step;
    Decimal64 tags_bucket_step{0};
    bool end_inclusive_buckets = true;
    bool has_histograms_column = false;
    UInt64 native_histogram_bucket_limit = 0;
    DateTime64 min_representable_time{};
    DateTime64 max_representable_time{};

    std::mutex mutex;
    std::condition_variable cv;
    PendingBuffer active_buffer;
    bool stopped = false;
    bool flush_requested = false;
    std::optional<ThreadFromGlobalPool> flush_thread;
};

using TimeSeriesSampleAccumulatorPtr = std::shared_ptr<TimeSeriesSampleAccumulator>;

}
