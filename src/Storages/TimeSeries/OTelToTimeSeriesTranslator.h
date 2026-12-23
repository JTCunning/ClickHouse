#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/TimeSeries/OTAPColumnarBatch.h>
#include <Storages/TimeSeries/TimeSeriesSampleAccumulator.h>
#include <base/types.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

enum class OTelTranslationStrategy : UInt8
{
    UnderscoreEscapingWithSuffixes,
    UnderscoreEscapingWithoutSuffixes,
    NoUTF8EscapingWithSuffixes,
    NoTranslation,
};

enum class OTelExplicitHistogramMode : UInt8
{
    NativeCustomBuckets,
    ClassicBuckets,
};

struct OTelToTimeSeriesConfig
{
    OTelTranslationStrategy translation_strategy = OTelTranslationStrategy::UnderscoreEscapingWithSuffixes;
    OTelExplicitHistogramMode explicit_histogram_mode = OTelExplicitHistogramMode::NativeCustomBuckets;
    bool reject_delta_temporality = false;
    bool promote_all_resource_attributes = false;
    UnorderedSetWithMemoryTracking<String> promote_resource_attributes;
    UnorderedSetWithMemoryTracking<String> ignore_resource_attributes;
    bool keep_identifying_resource_attributes = true;
    bool emit_target_info = true;
    bool promote_scope_metadata = false;

    static OTelToTimeSeriesConfig fromConfiguration(const Poco::Util::AbstractConfiguration & config, const String & prefix);
};

/// Translates columnar OTAP metric batches into pre-hashed `TimeSeriesAccumulatedBatch` entries.
/// One instance is held per OTAP stream so dictionary escape/hash caches and series-ID memoization survive across batches.
class OTelToTimeSeriesTranslator
{
public:
    explicit OTelToTimeSeriesTranslator(OTelToTimeSeriesConfig config_ = {});

    TimeSeriesAccumulatedBatch translate(
        const OTAPColumnarMetricsBatch & batch,
        TimeSeriesSampleAccumulator & accumulator);

private:
    struct CachedDictEntry
    {
        String escaped;
        UInt128 raw_hash = 0;
        UInt128 escaped_hash = 0;
    };

    struct DictCache
    {
        UInt64 generation = 0;
        VectorWithMemoryTracking<CachedDictEntry> entries;
    };

    struct ResolvedTag
    {
        std::string_view key;
        std::string_view value;
        UInt128 pair_hash = 0;
    };

    struct StreamSeriesMemoKey
    {
        UInt64 metric_name_hash = 0;
        UInt64 resource_hash = 0;
        UInt64 scope_hash = 0;
        UInt64 dp_attr_hash = 0;

        bool operator==(const StreamSeriesMemoKey &) const = default;
    };

    struct StreamSeriesMemoKeyHash
    {
        size_t operator()(const StreamSeriesMemoKey & k) const noexcept
        {
            return k.metric_name_hash ^ (k.resource_hash * 0x9e3779b97f4a7c15ULL)
                ^ (k.scope_hash * 0xbf58476d1ce4e5b9ULL) ^ (k.dp_attr_hash * 0x94d049bb133111ebULL);
        }
    };

    struct MemoizedSeries
    {
        TimeSeriesSeriesID id;
        UInt64 dict_generation = 0;
    };

    [[nodiscard]] String formatMetricName(std::string_view raw_name, OTAPMetricType metric_type, std::string_view unit, bool is_monotonic) const;
    [[nodiscard]] String formatLabelName(std::string_view raw_name) const;
    static String formatAttributeValue(const OTAPAttributesTableView & attrs, size_t row);
    static Int64 scaleNanosecondsToTimestamp(Int64 time_unix_nano, UInt32 scale);

    void refreshDictCache(DictCache & cache, const OTAPStringColumnView & col, bool is_label_key) const;

    const OTelToTimeSeriesConfig config;
    DictCache key_dict_cache;
    DictCache value_dict_cache;
    UnorderedMapWithMemoryTracking<StreamSeriesMemoKey, MemoizedSeries, StreamSeriesMemoKeyHash> series_id_memo;
    static constexpr size_t MAX_STREAM_MEMO_ENTRIES = 262144;
};

}
