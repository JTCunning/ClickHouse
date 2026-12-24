#pragma once

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/TimeSeries/OTAPColumnarBatch.h>
#include <base/types.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

class StorageTimeSeries;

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

/// Translates columnar OTAP metric batches directly into outer `StorageTimeSeries` `Block`s for `AsynchronousInsertQueue`.
class OTelToTimeSeriesTranslator
{
public:
    explicit OTelToTimeSeriesTranslator(OTelToTimeSeriesConfig config_ = {});

    Block translateToBlock(
        const OTAPColumnarMetricsBatch & batch,
        const StorageTimeSeries & storage,
        const StorageInMemoryMetadata & metadata);

private:
    struct DictCache
    {
        UInt64 generation = 0;
        VectorWithMemoryTracking<String> escaped;
    };

    struct AttrCSR
    {
        bool uses_sparse_map = false;
        size_t dense_limit = 0;
    };

    [[nodiscard]] String formatMetricName(std::string_view raw_name, OTAPMetricType metric_type, std::string_view unit, bool is_monotonic) const;
    [[nodiscard]] String formatLabelName(std::string_view raw_name) const;
    static String formatAttributeValue(const OTAPAttributesTableView & attrs, size_t row);
    static Int64 scaleNanosecondsToTimestamp(Int64 time_unix_nano, UInt32 scale);

    void refreshKeyDictCache(const OTAPStringColumnView & col);
    AttrCSR buildAttrCSR(const OTAPAttributesTableView & attrs);
    [[nodiscard]] std::pair<UInt32, UInt32> lookupAttrRange(const AttrCSR & csr, UInt32 parent_id) const;

    const OTelToTimeSeriesConfig config;
    DictCache key_dict_cache;
    PODArray<UInt32> csr_counts;
    PODArray<UInt32> csr_offsets;
    PODArray<UInt32> csr_rows;
    UnorderedMapWithMemoryTracking<UInt32, UInt32> sparse_id_remap;
    UnorderedSetWithMemoryTracking<String> emitted_metric_families;
};

}
