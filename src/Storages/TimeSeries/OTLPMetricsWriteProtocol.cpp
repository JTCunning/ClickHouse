#include <Storages/TimeSeries/OTLPMetricsWriteProtocol.h>

#include "config.h"
#if USE_OPENTELEMETRY_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/isValidUTF8.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/insertTimeSeriesBlock.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <Storages/TimeSeries/timeSeriesTimestampToMilliseconds.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <utility>


namespace ProfileEvents
{
    extern const Event OTLPMetricsWriteDroppedExemplars;
    extern const Event OTLPMetricsWriteHistograms;
    extern const Event OTLPMetricsWriteDroppedHistograms;
    extern const Event OTLPMetricsWriteRejectedDataPoints;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

namespace otlp_common = opentelemetry::proto::common::v1;
namespace otlp_metrics = opentelemetry::proto::metrics::v1;
namespace otlp_collector = opentelemetry::proto::collector::metrics::v1;

constexpr UInt32 DATA_POINT_FLAG_NO_RECORDED_VALUE = 1;
constexpr Float64 DEFAULT_ZERO_THRESHOLD = 1e-128;
constexpr Int8 CUSTOM_BUCKETS_SCHEMA = -53;
constexpr Int8 EXPONENTIAL_SCHEMA_MIN = -4;
constexpr Int8 EXPONENTIAL_SCHEMA_MAX = 8;

constexpr std::string_view SEMCONV_SERVICE_NAME = "service.name";
constexpr std::string_view SEMCONV_SERVICE_NAMESPACE = "service.namespace";
constexpr std::string_view SEMCONV_SERVICE_INSTANCE_ID = "service.instance.id";

using LabelView = std::pair<std::string_view, std::string_view>;
using LabelViewList = VectorWithMemoryTracking<LabelView>;

Float64 staleNaN()
{
    return std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS);
}

bool isIdentifyingResourceAttr(std::string_view key)
{
    return key == SEMCONV_SERVICE_NAME || key == SEMCONV_SERVICE_NAMESPACE || key == SEMCONV_SERVICE_INSTANCE_ID;
}

Int64 checkedUInt64ToInt64(UInt64 value, std::string_view field)
{
    if (value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        throw Exception(ErrorCodes::INCORRECT_DATA, "OTLP histogram field '{}' value {} overflows Int64", field, value);
    return static_cast<Int64>(value);
}

ALWAYS_INLINE bool isValidUTF8Fast(std::string_view sv)
{
    UInt8 high_bits = 0;
    for (char c : sv)
        high_bits |= static_cast<UInt8>(c);
    if (likely((high_bits & 0x80) == 0))
        return true;
    return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(sv.data()), sv.size()) != 0;
}

ALWAYS_INLINE Int32 decodeZigZag32(UInt64 v)
{
    const auto u = static_cast<UInt32>(v);
    return static_cast<Int32>((u >> 1) ^ (~(u & 1U) + 1U));
}

struct WireCursor
{
    const char * ptr = nullptr;
    const char * end = nullptr;

    explicit WireCursor(std::string_view sv)
        : ptr(sv.data())
        , end(sv.data() + sv.size())
    {
    }

    [[nodiscard]] ALWAYS_INLINE bool eof() const { return ptr >= end; }
    [[nodiscard]] ALWAYS_INLINE size_t remaining() const { return static_cast<size_t>(end - ptr); }

    ALWAYS_INLINE bool readVarint64(UInt64 & out)
    {
        if (unlikely(ptr >= end))
            return false;

        UInt8 b = static_cast<UInt8>(*ptr++);
        if (likely((b & 0x80U) == 0))
        {
            out = b;
            return true;
        }

        UInt64 result = static_cast<UInt64>(b & 0x7FU);
        UInt32 shift = 7;
        while (true)
        {
            if (unlikely(ptr >= end))
                return false;
            b = static_cast<UInt8>(*ptr++);
            if (shift == 63)
            {
                if (unlikely(b > 1))
                    return false;
                result |= static_cast<UInt64>(b) << 63;
                out = result;
                return true;
            }
            result |= static_cast<UInt64>(b & 0x7FU) << shift;
            if ((b & 0x80U) == 0)
            {
                out = result;
                return true;
            }
            shift += 7;
        }
    }

    ALWAYS_INLINE bool readTag(UInt32 & field_number, UInt32 & wire_type)
    {
        UInt64 tag = 0;
        if (unlikely(!readVarint64(tag) || tag > std::numeric_limits<UInt32>::max()))
            return false;
        field_number = static_cast<UInt32>(tag >> 3);
        wire_type = static_cast<UInt32>(tag & 7U);
        if (unlikely(field_number == 0 || wire_type == 3 || wire_type == 4 || wire_type >= 6))
            return false;
        return true;
    }

    ALWAYS_INLINE bool readFixed64(UInt64 & out)
    {
        if (unlikely(remaining() < 8))
            return false;
        out = unalignedLoadLittleEndian<UInt64>(ptr);
        ptr += 8;
        return true;
    }

    ALWAYS_INLINE bool readDouble(Float64 & out)
    {
        UInt64 bits = 0;
        if (unlikely(!readFixed64(bits)))
            return false;
        out = std::bit_cast<Float64>(bits);
        return true;
    }

    ALWAYS_INLINE bool readSlice(std::string_view & out)
    {
        UInt64 len = 0;
        if (unlikely(!readVarint64(len) || len > remaining()))
            return false;
        out = std::string_view{ptr, static_cast<size_t>(len)};
        ptr += len;
        return true;
    }

    ALWAYS_INLINE bool readString(std::string_view & out)
    {
        if (unlikely(!readSlice(out)))
            return false;
        return isValidUTF8Fast(out);
    }

    bool skipField(UInt32 wire_type)
    {
        switch (wire_type)
        {
            case 0:
            {
                UInt64 dummy = 0;
                return readVarint64(dummy);
            }
            case 1:
            {
                if (unlikely(remaining() < 8))
                    return false;
                ptr += 8;
                return true;
            }
            case 2:
            {
                std::string_view dummy;
                return readSlice(dummy);
            }
            case 5:
            {
                if (unlikely(remaining() < 4))
                    return false;
                ptr += 4;
                return true;
            }
            default:
                return false;
        }
    }
};

[[noreturn]] void throwMalformedProtobuf()
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse OTLP ExportMetricsServiceRequest");
}

struct MetadataRow
{
    String metric_family;
    String type;
    String unit;
    String help;
};

struct MetricNameCacheKey
{
    std::string_view name;
    std::string_view unit;
    OTLPMetricKind kind = OTLPMetricKind::Unknown;

    bool operator==(const MetricNameCacheKey & other) const
    {
        return kind == other.kind && name == other.name && unit == other.unit;
    }
};

struct MetricNameCacheKeyHash
{
    size_t operator()(const MetricNameCacheKey & key) const
    {
        SipHash h;
        h.update(static_cast<UInt8>(key.kind));
        h.update(key.name.size());
        h.update(key.name);
        h.update(key.unit.size());
        h.update(key.unit);
        return h.get64();
    }
};

struct ResourceContext
{
    std::string_view job;
    std::string_view instance;
    bool has_job = false;
    bool has_instance = false;
    LabelViewList raw_attrs;
    LabelViewList base_labels;

    PaddedPODArray<UInt8> packed_key_chars;
    PaddedPODArray<UInt8> packed_val_chars;
    PaddedPODArray<IColumn::Offset> packed_key_rel_offsets;
    PaddedPODArray<IColumn::Offset> packed_val_rel_offsets;

    void clear()
    {
        job = {};
        instance = {};
        has_job = false;
        has_instance = false;
        raw_attrs.clear();
        base_labels.clear();
        packed_key_chars.clear();
        packed_val_chars.clear();
        packed_key_rel_offsets.clear();
        packed_val_rel_offsets.clear();
    }

    void buildPackedTemplate()
    {
        packed_key_chars.clear();
        packed_val_chars.clear();
        packed_key_rel_offsets.clear();
        packed_val_rel_offsets.clear();

        size_t total_k = 0;
        size_t total_v = 0;
        for (const auto & [k, v] : base_labels)
        {
            total_k += k.size();
            total_v += v.size();
        }

        packed_key_chars.reserve(total_k);
        packed_val_chars.reserve(total_v);
        packed_key_rel_offsets.reserve(base_labels.size());
        packed_val_rel_offsets.reserve(base_labels.size());

        for (const auto & [k, v] : base_labels)
        {
            if (!k.empty())
            {
                const size_t pos = packed_key_chars.size();
                packed_key_chars.resize(pos + k.size());
                std::memcpy(packed_key_chars.data() + pos, k.data(), k.size());
            }
            packed_key_rel_offsets.push_back(packed_key_chars.size());

            if (!v.empty())
            {
                const size_t pos = packed_val_chars.size();
                packed_val_chars.resize(pos + v.size());
                std::memcpy(packed_val_chars.data() + pos, v.data(), v.size());
            }
            packed_val_rel_offsets.push_back(packed_val_chars.size());
        }
    }
};

struct ScopeContext
{
    bool active = false;
    LabelViewList sorted_labels;

    void clear()
    {
        active = false;
        sorted_labels.clear();
    }
};

void insertOrAssignLabelView(LabelViewList & sorted_labels, std::string_view key, std::string_view value, bool overwrite)
{
    auto it = std::lower_bound(
        sorted_labels.begin(),
        sorted_labels.end(),
        key,
        [](const LabelView & elem, std::string_view k) { return elem.first < k; });

    if (it != sorted_labels.end() && it->first == key)
    {
        if (overwrite || it->second.empty())
            it->second = value;
        return;
    }
    sorted_labels.emplace(it, key, value);
}

void appendBlock(Block & block, Block block_to_append)
{
    for (auto & column : block_to_append)
        block.insert(std::move(column));
}

DataTypePtr getHistogramsTimestampType(const StorageInMemoryMetadata & metadata)
{
    if (!metadata.columns.has(TimeSeriesColumnNames::Histograms))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Column `{}` is missing in a TimeSeries table storing histogram samples",
            TimeSeriesColumnNames::Histograms);
    const auto & type = metadata.columns.get(TimeSeriesColumnNames::Histograms).type;
    auto timestamp_type = TimeSeriesHistogramsColumns::tryGetTimestampType(type);
    if (!timestamp_type)
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Column `{}` must have the type of histogram samples, got {}",
            TimeSeriesColumnNames::Histograms,
            type->getName());
    return timestamp_type;
}

void convertExponentialBucketsFromSlice(
    Int64 base_offset,
    const VectorWithMemoryTracking<UInt64> & counts,
    Int32 scale_down,
    VectorWithMemoryTracking<std::pair<Int32, Int64>> & dest)
{
    dest.clear();
    if (counts.empty())
        return;

    bool has_pending = false;
    Int32 pending_idx = 0;
    Int64 pending_count = 0;

    auto flush_pending = [&]()
    {
        if (!has_pending)
            return;
        if (pending_count > 0)
            dest.emplace_back(pending_idx, pending_count);
        has_pending = false;
        pending_count = 0;
    };

    for (size_t i = 0; i < counts.size(); ++i)
    {
        const Int64 raw_idx = base_offset + static_cast<Int64>(i);
        const Int64 prom_idx_64 = (raw_idx >> scale_down) + 1;
        if (prom_idx_64 < std::numeric_limits<Int32>::min() || prom_idx_64 > std::numeric_limits<Int32>::max())
            throw Exception(ErrorCodes::INCORRECT_DATA, "OTLP exponential histogram bucket index {} overflows Int32", prom_idx_64);

        const auto prom_idx = static_cast<Int32>(prom_idx_64);
        const Int64 c = checkedUInt64ToInt64(counts[i], "bucket_counts");

        if (has_pending && pending_idx == prom_idx)
        {
            if (__builtin_add_overflow(pending_count, c, &pending_count))
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTLP exponential histogram merged bucket count overflows Int64");
        }
        else
        {
            flush_pending();
            pending_idx = prom_idx;
            pending_count = c;
            has_pending = true;
        }
    }
    flush_pending();
}

}

struct OTLPMetricsWriteProtocol::State
{
    bool store_histograms = false;
    StorageMetadataPtr storage_metadata;
    const char * samples_column_name = nullptr;

    UnorderedSetWithMemoryTracking<std::string_view> promote_or_ignore_set;

    Arena arena;
    UnorderedMapWithMemoryTracking<std::string_view, std::string_view> sanitized_label_cache;
    UnorderedMapWithMemoryTracking<MetricNameCacheKey, std::string_view, MetricNameCacheKeyHash> metric_name_cache;
    UnorderedMapWithMemoryTracking<std::string_view, std::string_view> unit_meta_cache;

    DataTypePtr metric_name_type;
    MutableColumnPtr metric_name_col;
    ColumnString * metric_name_str = nullptr;

    boost::intrusive_ptr<const DataTypeMap> tags_type;
    MutableColumnPtr tags_keys_col;
    ColumnString * tags_keys_str = nullptr;
    MutableColumnPtr tags_vals_col;
    ColumnString * tags_vals_str = nullptr;
    ColumnArray::ColumnOffsets::MutablePtr tags_offsets_col;
    ColumnArray::Offsets * tags_offsets_data = nullptr;

    boost::intrusive_ptr<const DataTypeArray> samples_type;
    MutableColumnPtr timestamps_col;
    ColumnDecimal<DateTime64>::Container * timestamps_dec_data = nullptr;
    UInt64 timestamps_ns_divisor = 1;
    MutableColumnPtr values_col;
    ColumnFloat64::Container * values_f64_data = nullptr;
    ColumnFloat32::Container * values_f32_data = nullptr;
    ColumnArray::ColumnOffsets::MutablePtr samples_offsets_col;
    ColumnArray::Offsets * samples_offsets_data = nullptr;

    size_t num_series_rows = 0;

    bool hist_initialized = false;
    DataTypePtr hist_timestamp_type;
    MutableColumnPtr hist_timestamps_col;
    ColumnDecimal<DateTime64>::Container * hist_timestamps_dec_data = nullptr;
    UInt64 hist_timestamps_ns_divisor = 1;
    TimeSeriesHistogramsColumnsMutableView::Columns hist_payload;
    std::unique_ptr<TimeSeriesHistogramsColumnsMutableView> hist_view;
    ColumnArray::ColumnOffsets::MutablePtr hist_offsets_col;
    ColumnArray::Offsets * hist_offsets_data = nullptr;
    PaddedPODArray<Int32> * hist_pos_int_indexes = nullptr;
    PaddedPODArray<Int64> * hist_pos_int_counts = nullptr;
    ColumnArray::Offsets * hist_pos_int_offsets = nullptr;
    PaddedPODArray<Int32> * hist_neg_int_indexes = nullptr;
    PaddedPODArray<Int64> * hist_neg_int_counts = nullptr;
    ColumnArray::Offsets * hist_neg_int_offsets = nullptr;
    ColumnArray::Offsets * hist_pos_float_offsets = nullptr;
    ColumnArray::Offsets * hist_neg_float_offsets = nullptr;
    PaddedPODArray<Float64> * hist_custom_elements = nullptr;
    ColumnArray::Offsets * hist_custom_offsets = nullptr;

    VectorWithMemoryTracking<MetadataRow> metadata_rows;
    UnorderedSetWithMemoryTracking<UInt128> seen_metadata;
    UnorderedSetWithMemoryTracking<UInt128> seen_target_info;

    ResourceContext resource_ctx;
    ScopeContext scope_ctx;
    LabelViewList scratch_raw_attrs;
    LabelViewList scratch_dp_labels;
    LabelViewList scratch_prev_dp_labels;
    LabelViewList scratch_merged_labels;
    LabelViewList scratch_target_labels;
    VectorWithMemoryTracking<std::string_view> scratch_res_slices;
    VectorWithMemoryTracking<std::string_view> scratch_sm_slices;
    VectorWithMemoryTracking<std::string_view> scratch_scope_slices;
    VectorWithMemoryTracking<std::string_view> scratch_metric_slices;
    VectorWithMemoryTracking<std::string_view> scratch_dp_slices;
    VectorWithMemoryTracking<UInt64> scratch_bucket_counts;
    VectorWithMemoryTracking<Float64> scratch_explicit_bounds;
    VectorWithMemoryTracking<UInt64> scratch_exp_pos_counts;
    VectorWithMemoryTracking<UInt64> scratch_exp_neg_counts;
    VectorWithMemoryTracking<std::pair<Int32, Int64>> scratch_pos_int;
    VectorWithMemoryTracking<std::pair<Int32, Int64>> scratch_neg_int;
    VectorWithMemoryTracking<Float64> scratch_custom_values;
    VectorWithMemoryTracking<std::pair<Float64, Float64>> scratch_quantiles;
    VectorWithMemoryTracking<UInt64> scratch_target_timestamps;

    WriteResult result;

    void initColumns(const StorageTimeSeries & storage, const ContextPtr & context)
    {
        const auto metadata_handle = storage.getInMemoryMetadataPtr(context, false);
        storage_metadata = metadata_handle;
        const auto version = storage.getVersion();
        samples_column_name = TimeSeriesColumnNames::getOuterSamples(version);

        metric_name_type = storage_metadata->columns.get(TimeSeriesColumnNames::MetricName).type;
        metric_name_col = metric_name_type->createColumn();
        metric_name_str = typeid_cast<ColumnString *>(metric_name_col.get());

        tags_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(
            storage_metadata->columns.get(TimeSeriesColumnNames::Tags).type);
        if (!tags_type)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);
        tags_keys_col = tags_type->getKeyType()->createColumn();
        tags_keys_str = typeid_cast<ColumnString *>(tags_keys_col.get());
        tags_vals_col = tags_type->getValueType()->createColumn();
        tags_vals_str = typeid_cast<ColumnString *>(tags_vals_col.get());
        tags_offsets_col = ColumnArray::ColumnOffsets::create();
        tags_offsets_data = &tags_offsets_col->getData();

        samples_type = typeid_cast<boost::intrusive_ptr<const DataTypeArray>>(
            storage_metadata->columns.get(samples_column_name).type);
        if (!samples_type)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have an Array type", samples_column_name);
        auto [timestamp_type, value_type] = splitTimeSeriesType(samples_type);
        timestamps_col = timestamp_type->createColumn();
        if (auto * dec_ts = typeid_cast<ColumnDecimal<DateTime64> *>(timestamps_col.get()))
        {
            if (dec_ts->getScale() <= 9)
            {
                timestamps_dec_data = &dec_ts->getData();
                timestamps_ns_divisor = static_cast<UInt64>(DecimalUtils::scaleMultiplier<Int64>(9 - dec_ts->getScale()));
            }
        }
        values_col = value_type->createColumn();
        if (auto * f64 = typeid_cast<ColumnFloat64 *>(values_col.get()))
            values_f64_data = &f64->getData();
        else if (auto * f32 = typeid_cast<ColumnFloat32 *>(values_col.get()))
            values_f32_data = &f32->getData();
        samples_offsets_col = ColumnArray::ColumnOffsets::create();
        samples_offsets_data = &samples_offsets_col->getData();
    }

    void ensureHistogramsInitialized()
    {
        if (hist_initialized)
            return;

        using MutableView = TimeSeriesHistogramsColumnsMutableView;
        namespace Registry = TimeSeriesHistogramsColumns;

        hist_timestamp_type = getHistogramsTimestampType(*storage_metadata);
        hist_timestamps_col = hist_timestamp_type->createColumn();
        if (auto * dec_ts = typeid_cast<ColumnDecimal<DateTime64> *>(hist_timestamps_col.get()))
        {
            if (dec_ts->getScale() <= 9)
            {
                hist_timestamps_dec_data = &dec_ts->getData();
                hist_timestamps_ns_divisor = static_cast<UInt64>(DecimalUtils::scaleMultiplier<Int64>(9 - dec_ts->getScale()));
            }
        }

        hist_payload = MutableView::createPayloadColumns();
        hist_view = std::make_unique<MutableView>(*hist_timestamps_col, hist_payload);

        hist_pos_int_indexes = &assert_cast<ColumnInt32 &>(
            assert_cast<ColumnTuple &>(hist_view->positive_int.getData()).getColumn(Registry::getPairIndexPosition())).getData();
        hist_pos_int_counts = &assert_cast<ColumnInt64 &>(
            assert_cast<ColumnTuple &>(hist_view->positive_int.getData()).getColumn(Registry::getPairCountPosition())).getData();
        hist_pos_int_offsets = &hist_view->positive_int.getOffsets();

        hist_neg_int_indexes = &assert_cast<ColumnInt32 &>(
            assert_cast<ColumnTuple &>(hist_view->negative_int.getData()).getColumn(Registry::getPairIndexPosition())).getData();
        hist_neg_int_counts = &assert_cast<ColumnInt64 &>(
            assert_cast<ColumnTuple &>(hist_view->negative_int.getData()).getColumn(Registry::getPairCountPosition())).getData();
        hist_neg_int_offsets = &hist_view->negative_int.getOffsets();

        hist_pos_float_offsets = &hist_view->positive_float.getOffsets();
        hist_neg_float_offsets = &hist_view->negative_float.getOffsets();
        hist_custom_elements = &assert_cast<ColumnFloat64 &>(hist_view->custom_values.getData()).getData();
        hist_custom_offsets = &hist_view->custom_values.getOffsets();

        hist_offsets_col = ColumnArray::ColumnOffsets::create();
        hist_offsets_data = &hist_offsets_col->getData();
        hist_offsets_data->resize_fill(num_series_rows, 0);
        hist_initialized = true;
    }

    ALWAYS_INLINE std::string_view arenaCopy(std::string_view s)
    {
        if (s.empty())
            return {};
        char * dst = arena.alloc(s.size());
        std::memcpy(dst, s.data(), s.size());
        return std::string_view{dst, s.size()};
    }

    std::string_view getSanitizedLabelName(std::string_view raw_key, const OTLPTranslationSettings & translation_settings)
    {
        if (likely(isAlreadyValidOTLPLabelName(raw_key, translation_settings)))
            return raw_key;

        auto it = sanitized_label_cache.find(raw_key);
        if (it != sanitized_label_cache.end())
            return it->second;

        const String translated = translateOTLPLabelName(raw_key, translation_settings);
        const std::string_view cached_key = arenaCopy(raw_key);
        const std::string_view cached_val = arenaCopy(translated);
        sanitized_label_cache.emplace(cached_key, cached_val);
        return cached_val;
    }

    std::string_view getTranslatedMetricName(
        std::string_view name,
        std::string_view unit,
        OTLPMetricKind kind,
        const OTLPTranslationSettings & translation_settings)
    {
        const MetricNameCacheKey lookup{name, unit, kind};
        auto it = metric_name_cache.find(lookup);
        if (it != metric_name_cache.end())
            return it->second;

        const String translated = translateOTLPMetricName(name, unit, kind, translation_settings);
        const MetricNameCacheKey owned_key{arenaCopy(name), arenaCopy(unit), kind};
        const std::string_view cached_val = arenaCopy(translated);
        metric_name_cache.emplace(owned_key, cached_val);
        return cached_val;
    }

    std::string_view getTranslatedUnitMeta(std::string_view unit, bool utf8_allowed)
    {
        if (unit.empty())
            return {};
        auto it = unit_meta_cache.find(unit);
        if (it != unit_meta_cache.end())
            return it->second;

        const String translated = translateOTLPUnit(unit, utf8_allowed);
        const std::string_view cached_key = arenaCopy(unit);
        const std::string_view cached_val = arenaCopy(translated);
        unit_meta_cache.emplace(cached_key, cached_val);
        return cached_val;
    }

    static ALWAYS_INLINE void appendString(ColumnString * fast_col, IColumn & generic_col, std::string_view s)
    {
        if (likely(fast_col != nullptr))
        {
            auto & chars = fast_col->getChars();
            auto & offsets = fast_col->getOffsets();
            const size_t old_size = chars.size();
            const size_t len = s.size();
            if (len > 0)
            {
                chars.resize(old_size + len);
                std::memcpy(chars.data() + old_size, s.data(), len);
            }
            offsets.push_back(old_size + len);
        }
        else
        {
            generic_col.insertData(s.data(), s.size());
        }
    }

    ALWAYS_INLINE void appendTagPair(std::string_view k, std::string_view v)
    {
        appendString(tags_keys_str, *tags_keys_col, k);
        appendString(tags_vals_str, *tags_vals_col, v);
    }

    ALWAYS_INLINE void appendTimestamp(UInt64 ts_ns)
    {
        if (likely(timestamps_dec_data != nullptr))
        {
            const UInt64 scaled = ts_ns / timestamps_ns_divisor;
            if (unlikely(scaled > static_cast<UInt64>(std::numeric_limits<Int64>::max())))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Timestamp {} ns is out of the range of DateTime64", ts_ns);
            timestamps_dec_data->push_back(DateTime64{static_cast<Int64>(scaled)});
        }
        else
        {
            insertNanosecondsAsTimeSeriesTimestamp(ts_ns, *timestamps_col);
        }
    }

    ALWAYS_INLINE void appendFloatValue(Float64 val)
    {
        if (likely(values_f64_data != nullptr))
            values_f64_data->push_back(val);
        else if (values_f32_data != nullptr)
            values_f32_data->push_back(static_cast<Float32>(val));
        else
            values_col->insert(val);
    }

    [[nodiscard]] ALWAYS_INLINE size_t currentTimestampsCount() const
    {
        return timestamps_dec_data ? timestamps_dec_data->size() : timestamps_col->size();
    }

    [[nodiscard]] ALWAYS_INLINE size_t currentTagsCount() const
    {
        return tags_keys_str ? tags_keys_str->getOffsets().size() : tags_keys_col->size();
    }

    void appendPackedResourceTags(const ResourceContext & rctx)
    {
        if (likely(tags_keys_str != nullptr && tags_vals_str != nullptr))
        {
            const size_t n_tags = rctx.packed_key_rel_offsets.size();
            if (n_tags > 0)
            {
                auto & k_chars = tags_keys_str->getChars();
                auto & k_offsets = tags_keys_str->getOffsets();
                const size_t k_base = k_chars.size();
                const size_t k_bytes = rctx.packed_key_chars.size();
                if (k_bytes > 0)
                {
                    k_chars.resize(k_base + k_bytes);
                    std::memcpy(k_chars.data() + k_base, rctx.packed_key_chars.data(), k_bytes);
                }
                const size_t k_off_base = k_offsets.size();
                k_offsets.resize(k_off_base + n_tags);
                for (size_t i = 0; i < n_tags; ++i)
                    k_offsets[k_off_base + i] = k_base + rctx.packed_key_rel_offsets[i];

                auto & v_chars = tags_vals_str->getChars();
                auto & v_offsets = tags_vals_str->getOffsets();
                const size_t v_base = v_chars.size();
                const size_t v_bytes = rctx.packed_val_chars.size();
                if (v_bytes > 0)
                {
                    v_chars.resize(v_base + v_bytes);
                    std::memcpy(v_chars.data() + v_base, rctx.packed_val_chars.data(), v_bytes);
                }
                const size_t v_off_base = v_offsets.size();
                v_offsets.resize(v_off_base + n_tags);
                for (size_t i = 0; i < n_tags; ++i)
                    v_offsets[v_off_base + i] = v_base + rctx.packed_val_rel_offsets[i];
            }
            tags_offsets_data->push_back(tags_keys_str->getOffsets().size());
        }
        else
        {
            for (const auto & [k, v] : rctx.base_labels)
            {
                tags_keys_col->insertData(k.data(), k.size());
                tags_vals_col->insertData(v.data(), v.size());
            }
            tags_offsets_data->push_back(tags_keys_col->size());
        }
    }

    void appendMergedTags(
        const LabelViewList & dp_labels,
        const ResourceContext & rctx,
        const ScopeContext & sctx,
        std::optional<LabelView> extra_label)
    {
        if (likely(!sctx.active && !extra_label.has_value()))
        {
            if (dp_labels.empty())
            {
                appendPackedResourceTags(rctx);
                return;
            }

            const auto & res_labels = rctx.base_labels;
            size_t i = 0;
            size_t j = 0;
            const size_t n_dp = dp_labels.size();
            const size_t n_res = res_labels.size();

            while (i < n_dp && j < n_res)
            {
                const auto & dp_pair = dp_labels[i];
                const auto & res_pair = res_labels[j];
                if (dp_pair.first < res_pair.first)
                {
                    appendTagPair(dp_pair.first, dp_pair.second);
                    ++i;
                }
                else if (res_pair.first < dp_pair.first)
                {
                    appendTagPair(res_pair.first, res_pair.second);
                    ++j;
                }
                else
                {
                    const bool res_wins = (res_pair.first == "job" && rctx.has_job)
                        || (res_pair.first == "instance" && rctx.has_instance);
                    appendTagPair(res_pair.first, res_wins ? res_pair.second : dp_pair.second);
                    ++i;
                    ++j;
                }
            }
            while (i < n_dp)
            {
                appendTagPair(dp_labels[i].first, dp_labels[i].second);
                ++i;
            }
            while (j < n_res)
            {
                appendTagPair(res_labels[j].first, res_labels[j].second);
                ++j;
            }
            tags_offsets_data->push_back(currentTagsCount());
            return;
        }

        scratch_merged_labels.clear();
        const auto & res_labels = rctx.base_labels;
        scratch_merged_labels.reserve(dp_labels.size() + res_labels.size() + sctx.sorted_labels.size() + 1);

        size_t i = 0;
        size_t j = 0;
        while (i < dp_labels.size() && j < res_labels.size())
        {
            if (dp_labels[i].first < res_labels[j].first)
            {
                scratch_merged_labels.push_back(dp_labels[i++]);
            }
            else if (res_labels[j].first < dp_labels[i].first)
            {
                scratch_merged_labels.push_back(res_labels[j++]);
            }
            else
            {
                const bool res_wins = (res_labels[j].first == "job" && rctx.has_job)
                    || (res_labels[j].first == "instance" && rctx.has_instance);
                scratch_merged_labels.emplace_back(res_labels[j].first, res_wins ? res_labels[j].second : dp_labels[i].second);
                ++i;
                ++j;
            }
        }
        while (i < dp_labels.size())
            scratch_merged_labels.push_back(dp_labels[i++]);
        while (j < res_labels.size())
            scratch_merged_labels.push_back(res_labels[j++]);

        if (sctx.active)
        {
            for (const auto & [k, v] : sctx.sorted_labels)
                insertOrAssignLabelView(scratch_merged_labels, k, v, /*overwrite=*/ true);
        }

        if (extra_label.has_value())
            insertOrAssignLabelView(scratch_merged_labels, extra_label->first, extra_label->second, /*overwrite=*/ true);

        for (const auto & [k, v] : scratch_merged_labels)
        {
            if (likely(k != TimeSeriesTagNames::MetricName && !v.empty()))
                appendTagPair(k, v);
        }
        tags_offsets_data->push_back(currentTagsCount());
    }

    void emitFloatRow(
        std::string_view metric_name,
        const LabelViewList & dp_labels,
        const ResourceContext & rctx,
        const ScopeContext & sctx,
        std::optional<LabelView> extra_label,
        UInt64 ts_ns,
        Float64 val)
    {
        appendString(metric_name_str, *metric_name_col, metric_name);
        appendMergedTags(dp_labels, rctx, sctx, extra_label);
        appendTimestamp(ts_ns);
        appendFloatValue(val);
        samples_offsets_data->push_back(currentTimestampsCount());
        if (unlikely(hist_initialized))
            hist_offsets_data->push_back(hist_view->size());
        ++num_series_rows;
    }

    ALWAYS_INLINE void appendSampleToOpenFloatRow(UInt64 ts_ns, Float64 val)
    {
        appendTimestamp(ts_ns);
        appendFloatValue(val);
        samples_offsets_data->back() = currentTimestampsCount();
    }

    void emitRawLabelsFloatRow(
        std::string_view metric_name,
        const LabelViewList & sorted_labels,
        const VectorWithMemoryTracking<UInt64> & timestamps_ns,
        Float64 val)
    {
        if (timestamps_ns.empty())
            return;
        appendString(metric_name_str, *metric_name_col, metric_name);
        for (const auto & [k, v] : sorted_labels)
            appendTagPair(k, v);
        tags_offsets_data->push_back(currentTagsCount());
        for (UInt64 ts_ns : timestamps_ns)
        {
            appendTimestamp(ts_ns);
            appendFloatValue(val);
        }
        samples_offsets_data->push_back(currentTimestampsCount());
        if (unlikely(hist_initialized))
            hist_offsets_data->push_back(hist_view->size());
        ++num_series_rows;
    }

    void emitHistogramRow(
        std::string_view metric_name,
        const LabelViewList & dp_labels,
        const ResourceContext & rctx,
        const ScopeContext & sctx,
        UInt64 ts_ns,
        Int8 schema,
        Float64 zero_threshold,
        Float64 sum,
        Int64 count_int,
        Int64 zero_count_int,
        const VectorWithMemoryTracking<std::pair<Int32, Int64>> & pos_int,
        const VectorWithMemoryTracking<std::pair<Int32, Int64>> & neg_int,
        const VectorWithMemoryTracking<Float64> & custom_values)
    {
        ensureHistogramsInitialized();

        appendString(metric_name_str, *metric_name_col, metric_name);
        appendMergedTags(dp_labels, rctx, sctx, std::nullopt);
        samples_offsets_data->push_back(currentTimestampsCount());

        if (likely(hist_timestamps_dec_data != nullptr))
        {
            const UInt64 scaled = ts_ns / hist_timestamps_ns_divisor;
            if (unlikely(scaled > static_cast<UInt64>(std::numeric_limits<Int64>::max())))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Timestamp {} ns is out of the range of DateTime64", ts_ns);
            hist_timestamps_dec_data->push_back(DateTime64{static_cast<Int64>(scaled)});
        }
        else
        {
            insertNanosecondsAsTimeSeriesTimestamp(ts_ns, *hist_timestamps_col);
        }

        hist_view->is_float.insertValue(0);
        hist_view->counter_reset_hint.insertValue(std::to_underlying(TimeSeriesHistogramCounterResetHint::Unknown));
        hist_view->schema.insertValue(schema);
        hist_view->zero_threshold.insertValue(zero_threshold);
        hist_view->sum.insertValue(sum);
        hist_view->count_int.insertValue(count_int);
        hist_view->zero_count_int.insertValue(zero_count_int);
        hist_view->count_float.insertValue(0.0);
        hist_view->zero_count_float.insertValue(0.0);

        for (const auto & [idx, cnt] : pos_int)
        {
            hist_pos_int_indexes->push_back(idx);
            hist_pos_int_counts->push_back(cnt);
        }
        hist_pos_int_offsets->push_back(hist_pos_int_indexes->size());

        for (const auto & [idx, cnt] : neg_int)
        {
            hist_neg_int_indexes->push_back(idx);
            hist_neg_int_counts->push_back(cnt);
        }
        hist_neg_int_offsets->push_back(hist_neg_int_indexes->size());

        hist_pos_float_offsets->push_back(hist_pos_float_offsets->empty() ? 0 : hist_pos_float_offsets->back());
        hist_neg_float_offsets->push_back(hist_neg_float_offsets->empty() ? 0 : hist_neg_float_offsets->back());

        hist_custom_elements->insert(custom_values.begin(), custom_values.end());
        hist_custom_offsets->push_back(hist_custom_elements->size());

        hist_offsets_data->push_back(hist_view->size());
        ++num_series_rows;
    }

    void addMetadata(std::string_view metric_family, std::string_view type, std::string_view unit, std::string_view help)
    {
        if (metric_family.empty())
            return;
        SipHash hash;
        hash.update(metric_family.size());
        hash.update(metric_family);
        hash.update(type.size());
        hash.update(type);
        hash.update(unit.size());
        hash.update(unit);
        hash.update(help.size());
        hash.update(help);
        if (seen_metadata.insert(hash.get128()).second)
            metadata_rows.push_back(MetadataRow{String(metric_family), String(type), String(unit), String(help)});
    }

    void recordRejection(size_t count, std::string_view reason)
    {
        result.rejected_data_points += count;
        if (result.partial_error_message.empty() && !reason.empty())
            result.partial_error_message = String(reason);
    }

    /// Resolves raw `(key, value)` pairs into sorted, sanitized, deduplicated non-empty `out` labels.
    void resolveRawAttributes(
        LabelViewList & raw_attrs,
        LabelViewList & out,
        const OTLPTranslationSettings & translation_settings)
    {
        out.clear();
        if (raw_attrs.empty())
            return;

        bool all_already_valid = true;
        for (const auto & [k, _] : raw_attrs)
        {
            if (!isAlreadyValidOTLPLabelName(k, translation_settings))
            {
                all_already_valid = false;
                break;
            }
        }

        if (raw_attrs.size() > 1)
            std::sort(raw_attrs.begin(), raw_attrs.end(), [](const LabelView & a, const LabelView & b) { return a.first < b.first; });

        if (!all_already_valid)
        {
            for (auto & [k, _] : raw_attrs)
                k = getSanitizedLabelName(k, translation_settings);

            if (raw_attrs.size() > 1)
            {
                std::stable_sort(
                    raw_attrs.begin(),
                    raw_attrs.end(),
                    [](const LabelView & a, const LabelView & b) { return a.first < b.first; });
            }
        }

        const bool should_escape = translation_settings.shouldEscape();
        out.reserve(raw_attrs.size());

        for (const auto & [final_key, val] : raw_attrs)
        {
            if (final_key == TimeSeriesTagNames::MetricName)
                continue;

            if (!out.empty() && out.back().first == final_key)
            {
                if (!should_escape)
                {
                    out.back().second = val;
                }
                else if (!out.back().second.empty())
                {
                    const size_t n1 = out.back().second.size();
                    const size_t n2 = val.size();
                    char * buf = arena.alloc(n1 + 1 + n2);
                    std::memcpy(buf, out.back().second.data(), n1);
                    buf[n1] = ';';
                    if (n2 > 0)
                        std::memcpy(buf + n1 + 1, val.data(), n2);
                    out.back().second = std::string_view{buf, n1 + 1 + n2};
                }
                else
                {
                    out.back().second = val;
                }
            }
            else
            {
                out.emplace_back(final_key, val);
            }
        }

        std::erase_if(out, [](const LabelView & p) { return p.second.empty(); });
    }

    std::string_view parseWireAnyValue(std::string_view slice)
    {
        WireCursor cur(slice);
        std::string_view result_sv;
        bool has_complex = false;

        while (!cur.eof())
        {
            UInt32 field_num = 0;
            UInt32 wire_type = 0;
            if (unlikely(!cur.readTag(field_num, wire_type)))
                throwMalformedProtobuf();

            switch (field_num)
            {
                case 1: /// string_value
                {
                    if (unlikely(wire_type != 2 || !cur.readString(result_sv)))
                        throwMalformedProtobuf();
                    has_complex = false;
                    break;
                }
                case 2: /// bool_value
                {
                    UInt64 b = 0;
                    if (unlikely(wire_type != 0 || !cur.readVarint64(b)))
                        throwMalformedProtobuf();
                    result_sv = (b != 0) ? std::string_view{"true"} : std::string_view{"false"};
                    has_complex = false;
                    break;
                }
                case 3: /// int_value
                {
                    UInt64 raw_i = 0;
                    if (unlikely(wire_type != 0 || !cur.readVarint64(raw_i)))
                        throwMalformedProtobuf();
                    char buf[32];
                    auto [p, ec] = std::to_chars(buf, buf + sizeof(buf), static_cast<Int64>(raw_i));
                    if (unlikely(ec != std::errc{}))
                        throwMalformedProtobuf();
                    result_sv = arenaCopy(std::string_view{buf, static_cast<size_t>(p - buf)});
                    has_complex = false;
                    break;
                }
                case 4: /// double_value
                {
                    Float64 d = 0.0;
                    if (unlikely(wire_type != 1 || !cur.readDouble(d)))
                        throwMalformedProtobuf();
                    WriteBufferFromOwnString wb;
                    writeFloatText(d, wb);
                    result_sv = arenaCopy(wb.str());
                    has_complex = false;
                    break;
                }
                case 5: /// array_value
                case 6: /// kvlist_value
                case 7: /// bytes_value
                {
                    if (unlikely(wire_type != 2 || !cur.skipField(wire_type)))
                        throwMalformedProtobuf();
                    has_complex = true;
                    break;
                }
                case 8: /// string_value_strindex
                {
                    if (unlikely(wire_type != 0 || !cur.skipField(wire_type)))
                        throwMalformedProtobuf();
                    result_sv = {};
                    has_complex = false;
                    break;
                }
                default:
                {
                    if (unlikely(!cur.skipField(wire_type)))
                        throwMalformedProtobuf();
                    break;
                }
            }
        }

        if (unlikely(has_complex))
        {
            otlp_common::AnyValue pb_val;
            if (!pb_val.ParseFromArray(slice.data(), static_cast<int>(slice.size())))
                throwMalformedProtobuf();
            result_sv = arenaCopy(otlpAnyValueToString(pb_val));
        }

        return result_sv;
    }

    LabelView parseWireKeyValue(std::string_view slice)
    {
        WireCursor cur(slice);
        std::string_view key;
        std::string_view val;
        while (!cur.eof())
        {
            UInt32 field_num = 0;
            UInt32 wire_type = 0;
            if (unlikely(!cur.readTag(field_num, wire_type)))
                throwMalformedProtobuf();

            if (field_num == 1)
            {
                if (unlikely(wire_type != 2 || !cur.readString(key)))
                    throwMalformedProtobuf();
            }
            else if (field_num == 2)
            {
                std::string_view val_slice;
                if (unlikely(wire_type != 2 || !cur.readSlice(val_slice)))
                    throwMalformedProtobuf();
                val = parseWireAnyValue(val_slice);
            }
            else if (unlikely(!cur.skipField(wire_type)))
            {
                throwMalformedProtobuf();
            }
        }
        return {key, val};
    }

    void buildResourceContextFromRawAttrs(const OTLPTranslationSettings & translation_settings)
    {
        std::string_view service_name;
        std::string_view service_namespace;

        for (const auto & [k, v] : resource_ctx.raw_attrs)
        {
            if (k == SEMCONV_SERVICE_NAME)
                service_name = v;
            else if (k == SEMCONV_SERVICE_NAMESPACE)
                service_namespace = v;
            else if (k == SEMCONV_SERVICE_INSTANCE_ID)
                resource_ctx.instance = v;
        }

        if (!service_name.empty())
        {
            if (!service_namespace.empty())
            {
                const size_t n1 = service_namespace.size();
                const size_t n2 = service_name.size();
                char * buf = arena.alloc(n1 + 1 + n2);
                std::memcpy(buf, service_namespace.data(), n1);
                buf[n1] = '/';
                std::memcpy(buf + n1 + 1, service_name.data(), n2);
                resource_ctx.job = std::string_view{buf, n1 + 1 + n2};
            }
            else
            {
                resource_ctx.job = service_name;
            }
        }

        resource_ctx.has_job = !resource_ctx.job.empty();
        resource_ctx.has_instance = !resource_ctx.instance.empty();

        if (translation_settings.promote_all_resource_attributes || !promote_or_ignore_set.empty())
        {
            scratch_raw_attrs.clear();
            for (const auto & [k, v] : resource_ctx.raw_attrs)
            {
                if (k.empty() || k == TimeSeriesTagNames::MetricName || v.empty())
                    continue;
                const bool should_promote = translation_settings.promote_all_resource_attributes
                    ? !promote_or_ignore_set.contains(k)
                    : promote_or_ignore_set.contains(k);
                if (should_promote)
                    scratch_raw_attrs.emplace_back(k, v);
            }
            std::sort(
                scratch_raw_attrs.begin(),
                scratch_raw_attrs.end(),
                [](const LabelView & a, const LabelView & b) { return a.first < b.first; });
            for (const auto & [raw_k, val] : scratch_raw_attrs)
            {
                const std::string_view final_k = getSanitizedLabelName(raw_k, translation_settings);
                if (final_k != TimeSeriesTagNames::MetricName)
                    insertOrAssignLabelView(resource_ctx.base_labels, final_k, val, /*overwrite=*/ true);
            }
        }

        if (resource_ctx.has_job)
            insertOrAssignLabelView(resource_ctx.base_labels, "job", resource_ctx.job, /*overwrite=*/ true);
        if (resource_ctx.has_instance)
            insertOrAssignLabelView(resource_ctx.base_labels, "instance", resource_ctx.instance, /*overwrite=*/ true);

        resource_ctx.buildPackedTemplate();
    }

    void emitTargetInfoIfEnabled(
        UInt64 min_ts_ns,
        UInt64 max_ts_ns,
        const OTLPTranslationSettings & translation_settings)
    {
        if (translation_settings.disable_target_info || min_ts_ns == std::numeric_limits<UInt64>::max())
            return;

        if (!resource_ctx.has_job && !resource_ctx.has_instance)
            return;

        size_t non_identifying_count = 0;
        for (const auto & [k, _] : resource_ctx.raw_attrs)
        {
            if (!isIdentifyingResourceAttr(k))
                ++non_identifying_count;
        }
        if (non_identifying_count == 0)
            return;

        const String target_info_name_str = translation_settings.metric_namespace.empty()
            ? String("target_info")
            : translation_settings.metric_namespace + "_target_info";
        const std::string_view target_info_name = target_info_name_str;

        scratch_raw_attrs.clear();
        const bool ignore_identifying = !translation_settings.keep_identifying_resource_attributes;
        for (const auto & [k, v] : resource_ctx.raw_attrs)
        {
            if (k.empty() || k == TimeSeriesTagNames::MetricName)
                continue;
            if (ignore_identifying && isIdentifyingResourceAttr(k))
                continue;
            scratch_raw_attrs.emplace_back(k, v);
        }

        resolveRawAttributes(scratch_raw_attrs, scratch_target_labels, translation_settings);
        if (resource_ctx.has_job)
            insertOrAssignLabelView(scratch_target_labels, "job", resource_ctx.job, /*overwrite=*/ true);
        if (resource_ctx.has_instance)
            insertOrAssignLabelView(scratch_target_labels, "instance", resource_ctx.instance, /*overwrite=*/ true);
        std::erase_if(
            scratch_target_labels,
            [](const LabelView & p) { return p.first == TimeSeriesTagNames::MetricName || p.second.empty(); });

        addMetadata(target_info_name, "gauge", "", "Target metadata");

        SipHash base_hash;
        base_hash.update(target_info_name.size());
        base_hash.update(target_info_name);
        base_hash.update(scratch_target_labels.size());
        for (const auto & [k, v] : scratch_target_labels)
        {
            base_hash.update(k.size());
            base_hash.update(k);
            base_hash.update(v.size());
            base_hash.update(v);
        }
        const UInt128 series_hash = base_hash.get128();

        const UInt64 lookback_ms = translation_settings.lookback_delta_ms ? translation_settings.lookback_delta_ms : 300'000;
        const UInt64 step_ns = (lookback_ms / 2) * 1'000'000ULL;

        scratch_target_timestamps.clear();
        auto try_add_ts = [&](UInt64 ts_ns)
        {
            SipHash h;
            h.update(series_hash);
            h.update(ts_ns / 1'000'000ULL);
            if (seen_target_info.insert(h.get128()).second)
                scratch_target_timestamps.push_back(ts_ns);
        };

        if (step_ns > 0 && min_ts_ns < max_ts_ns)
        {
            for (UInt64 ts = min_ts_ns; ts < max_ts_ns; ts += step_ns)
                try_add_ts(ts);
        }
        try_add_ts(max_ts_ns);

        emitRawLabelsFloatRow(target_info_name, scratch_target_labels, scratch_target_timestamps, 1.0);
    }

    bool checkCumulative(
        Int32 temporality,
        size_t num_points,
        std::string_view metric_name,
        const OTLPTranslationSettings & translation_settings)
    {
        if (temporality == otlp_metrics::AGGREGATION_TEMPORALITY_CUMULATIVE)
            return true;

        const String msg = fmt::format(
            "Unsupported aggregation temporality for metric '{}' (only CUMULATIVE temporality is supported)", metric_name);
        if (translation_settings.delta_temporality_policy == OTLPDeltaTemporalityPolicy::RejectRequest)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", msg);

        recordRejection(num_points, msg);
        return false;
    }

    void parseWireNumberDataPoints(
        std::string_view prom_name,
        const VectorWithMemoryTracking<std::string_view> & dp_slices,
        const OTLPTranslationSettings & translation_settings,
        UInt64 & min_ts_ns,
        UInt64 & max_ts_ns)
    {
        bool has_open_row = false;
        scratch_prev_dp_labels.clear();

        for (std::string_view dp_slice : dp_slices)
        {
            WireCursor cur(dp_slice);
            scratch_raw_attrs.clear();
            UInt64 ts_ns = 0;
            Float64 val_double = 0.0;
            Int64 val_int = 0;
            bool value_is_int = false;
            UInt32 flags = 0;
            size_t exemplar_count = 0;

            while (!cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                switch (field_num)
                {
                    case 7: /// attributes
                    {
                        std::string_view kv_slice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(kv_slice)))
                            throwMalformedProtobuf();
                        auto [k, v] = parseWireKeyValue(kv_slice);
                        if (!k.empty() && k != TimeSeriesTagNames::MetricName)
                            scratch_raw_attrs.emplace_back(k, v);
                        break;
                    }
                    case 3: /// time_unix_nano
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(ts_ns)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 4: /// as_double
                    {
                        if (unlikely(wire_type != 1 || !cur.readDouble(val_double)))
                            throwMalformedProtobuf();
                        value_is_int = false;
                        break;
                    }
                    case 6: /// as_int
                    {
                        UInt64 raw_int = 0;
                        if (unlikely(wire_type != 1 || !cur.readFixed64(raw_int)))
                            throwMalformedProtobuf();
                        val_int = static_cast<Int64>(raw_int);
                        value_is_int = true;
                        break;
                    }
                    case 8: /// flags
                    {
                        UInt64 raw_flags = 0;
                        if (unlikely(wire_type != 0 || !cur.readVarint64(raw_flags)))
                            throwMalformedProtobuf();
                        flags = static_cast<UInt32>(raw_flags);
                        break;
                    }
                    case 5: /// exemplars
                    {
                        if (unlikely(wire_type != 2 || !cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        ++exemplar_count;
                        break;
                    }
                    case 2: /// start_time_unix_nano
                    {
                        if (unlikely(wire_type != 1 || !cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        break;
                    }
                    default:
                    {
                        if (unlikely(!cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        break;
                    }
                }
            }

            min_ts_ns = std::min(min_ts_ns, ts_ns);
            max_ts_ns = std::max(max_ts_ns, ts_ns);

            Float64 val = 0.0;
            if (unlikely((flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0))
                val = staleNaN();
            else if (value_is_int)
                val = static_cast<Float64>(val_int);
            else
                val = val_double;

            resolveRawAttributes(scratch_raw_attrs, scratch_dp_labels, translation_settings);

            if (has_open_row && scratch_dp_labels == scratch_prev_dp_labels)
            {
                appendSampleToOpenFloatRow(ts_ns, val);
            }
            else
            {
                emitFloatRow(prom_name, scratch_dp_labels, resource_ctx, scope_ctx, std::nullopt, ts_ns, val);
                std::swap(scratch_prev_dp_labels, scratch_dp_labels);
                has_open_row = true;
            }

            result.dropped_exemplars += exemplar_count;
            ++result.accepted_data_points;
        }
    }

    void parseWireHistogramDataPoints(
        std::string_view prom_name,
        const VectorWithMemoryTracking<std::string_view> & dp_slices,
        const OTLPTranslationSettings & translation_settings,
        UInt64 & min_ts_ns,
        UInt64 & max_ts_ns)
    {
        String sum_name;
        String count_name;
        String bucket_name;
        if (!translation_settings.convert_histograms_to_nhcb)
        {
            sum_name = String(prom_name) + "_sum";
            count_name = String(prom_name) + "_count";
            bucket_name = String(prom_name) + "_bucket";
        }

        for (std::string_view dp_slice : dp_slices)
        {
            WireCursor cur(dp_slice);
            scratch_raw_attrs.clear();
            scratch_bucket_counts.clear();
            scratch_explicit_bounds.clear();
            UInt64 ts_ns = 0;
            UInt64 count = 0;
            Float64 sum = 0.0;
            bool has_sum = false;
            UInt32 flags = 0;
            size_t exemplar_count = 0;

            while (!cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                switch (field_num)
                {
                    case 9: /// attributes
                    {
                        std::string_view kv_slice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(kv_slice)))
                            throwMalformedProtobuf();
                        auto [k, v] = parseWireKeyValue(kv_slice);
                        if (!k.empty() && k != TimeSeriesTagNames::MetricName)
                            scratch_raw_attrs.emplace_back(k, v);
                        break;
                    }
                    case 3: /// time_unix_nano
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(ts_ns)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 4: /// count
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(count)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 5: /// sum
                    {
                        if (unlikely(wire_type != 1 || !cur.readDouble(sum)))
                            throwMalformedProtobuf();
                        has_sum = true;
                        break;
                    }
                    case 6: /// bucket_counts (repeated fixed64, packed or unpacked)
                    {
                        if (wire_type == 2)
                        {
                            std::string_view packed;
                            if (unlikely(!cur.readSlice(packed) || (packed.size() % 8) != 0))
                                throwMalformedProtobuf();
                            const size_t n = packed.size() / 8;
                            scratch_bucket_counts.reserve(scratch_bucket_counts.size() + n);
                            for (size_t i = 0; i < n; ++i)
                                scratch_bucket_counts.push_back(unalignedLoadLittleEndian<UInt64>(packed.data() + i * 8));
                        }
                        else if (wire_type == 1)
                        {
                            UInt64 bc = 0;
                            if (unlikely(!cur.readFixed64(bc)))
                                throwMalformedProtobuf();
                            scratch_bucket_counts.push_back(bc);
                        }
                        else
                        {
                            throwMalformedProtobuf();
                        }
                        break;
                    }
                    case 7: /// explicit_bounds (repeated double, packed or unpacked)
                    {
                        if (wire_type == 2)
                        {
                            std::string_view packed;
                            if (unlikely(!cur.readSlice(packed) || (packed.size() % 8) != 0))
                                throwMalformedProtobuf();
                            const size_t n = packed.size() / 8;
                            scratch_explicit_bounds.reserve(scratch_explicit_bounds.size() + n);
                            for (size_t i = 0; i < n; ++i)
                                scratch_explicit_bounds.push_back(
                                    std::bit_cast<Float64>(unalignedLoadLittleEndian<UInt64>(packed.data() + i * 8)));
                        }
                        else if (wire_type == 1)
                        {
                            Float64 b = 0.0;
                            if (unlikely(!cur.readDouble(b)))
                                throwMalformedProtobuf();
                            scratch_explicit_bounds.push_back(b);
                        }
                        else
                        {
                            throwMalformedProtobuf();
                        }
                        break;
                    }
                    case 8: /// exemplars
                    {
                        if (unlikely(wire_type != 2 || !cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        ++exemplar_count;
                        break;
                    }
                    case 10: /// flags
                    {
                        UInt64 raw_flags = 0;
                        if (unlikely(wire_type != 0 || !cur.readVarint64(raw_flags)))
                            throwMalformedProtobuf();
                        flags = static_cast<UInt32>(raw_flags);
                        break;
                    }
                    default:
                    {
                        if (unlikely(!cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        break;
                    }
                }
            }

            min_ts_ns = std::min(min_ts_ns, ts_ns);
            max_ts_ns = std::max(max_ts_ns, ts_ns);
            const bool stale = (flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0;
            resolveRawAttributes(scratch_raw_attrs, scratch_dp_labels, translation_settings);

            if (translation_settings.convert_histograms_to_nhcb)
            {
                scratch_pos_int.clear();
                scratch_neg_int.clear();
                scratch_custom_values.clear();
                Float64 nh_sum = 0.0;
                Int64 nh_count_int = 0;

                if (stale)
                {
                    nh_sum = staleNaN();
                }
                else
                {
                    scratch_custom_values.reserve(scratch_explicit_bounds.size());
                    for (Float64 bound : scratch_explicit_bounds)
                    {
                        if (std::isinf(bound) && bound > 0)
                            break;
                        scratch_custom_values.push_back(bound);
                    }

                    const size_t effective_bounds = scratch_custom_values.size();
                    Int64 total_bucket_count = 0;
                    for (size_t i = 0; i <= effective_bounds; ++i)
                    {
                        Int64 c = 0;
                        if (i < scratch_bucket_counts.size())
                            c = checkedUInt64ToInt64(scratch_bucket_counts[i], "bucket_counts");
                        if (__builtin_add_overflow(total_bucket_count, c, &total_bucket_count))
                            throw Exception(ErrorCodes::INCORRECT_DATA, "OTLP histogram bucket counts overflow Int64");
                        if (c > 0)
                            scratch_pos_int.emplace_back(static_cast<Int32>(i), c);
                    }

                    const Int64 declared_count = checkedUInt64ToInt64(count, "count");
                    if (declared_count > total_bucket_count)
                    {
                        const Int64 remainder = declared_count - total_bucket_count;
                        const auto inf_idx = static_cast<Int32>(effective_bounds);
                        if (!scratch_pos_int.empty() && scratch_pos_int.back().first == inf_idx)
                            scratch_pos_int.back().second += remainder;
                        else
                            scratch_pos_int.emplace_back(inf_idx, remainder);
                        total_bucket_count = declared_count;
                    }

                    nh_count_int = total_bucket_count;
                    nh_sum = has_sum ? sum : 0.0;
                }

                emitHistogramRow(
                    prom_name,
                    scratch_dp_labels,
                    resource_ctx,
                    scope_ctx,
                    ts_ns,
                    CUSTOM_BUCKETS_SCHEMA,
                    0.0,
                    nh_sum,
                    nh_count_int,
                    0,
                    scratch_pos_int,
                    scratch_neg_int,
                    scratch_custom_values);
                ++result.histograms;
            }
            else
            {
                if (has_sum)
                    emitFloatRow(sum_name, scratch_dp_labels, resource_ctx, scope_ctx, std::nullopt, ts_ns, stale ? staleNaN() : sum);

                emitFloatRow(
                    count_name,
                    scratch_dp_labels,
                    resource_ctx,
                    scope_ctx,
                    std::nullopt,
                    ts_ns,
                    stale ? staleNaN() : static_cast<Float64>(count));

                UInt64 cumulative = 0;
                const size_t num_bounds = std::min(scratch_explicit_bounds.size(), scratch_bucket_counts.size());
                char le_buf[512];
                for (size_t i = 0; i < num_bounds; ++i)
                {
                    cumulative += scratch_bucket_counts[i];
                    const std::string_view le_val = formatPrometheusFloatToBuffer(scratch_explicit_bounds[i], le_buf, sizeof(le_buf));
                    emitFloatRow(
                        bucket_name,
                        scratch_dp_labels,
                        resource_ctx,
                        scope_ctx,
                        LabelView{"le", le_val},
                        ts_ns,
                        stale ? staleNaN() : static_cast<Float64>(cumulative));
                }

                emitFloatRow(
                    bucket_name,
                    scratch_dp_labels,
                    resource_ctx,
                    scope_ctx,
                    LabelView{"le", "+Inf"},
                    ts_ns,
                    stale ? staleNaN() : static_cast<Float64>(count));
            }

            result.dropped_exemplars += exemplar_count;
            ++result.accepted_data_points;
        }
    }

    static void parseWireExpBuckets(std::string_view slice, Int32 & offset, VectorWithMemoryTracking<UInt64> & counts)
    {
        WireCursor cur(slice);
        while (!cur.eof())
        {
            UInt32 field_num = 0;
            UInt32 wire_type = 0;
            if (unlikely(!cur.readTag(field_num, wire_type)))
                throwMalformedProtobuf();

            if (field_num == 1)
            {
                UInt64 raw_off = 0;
                if (unlikely(wire_type != 0 || !cur.readVarint64(raw_off)))
                    throwMalformedProtobuf();
                offset = decodeZigZag32(raw_off);
            }
            else if (field_num == 2)
            {
                if (wire_type == 2)
                {
                    std::string_view packed;
                    if (unlikely(!cur.readSlice(packed)))
                        throwMalformedProtobuf();
                    WireCursor pcur(packed);
                    while (!pcur.eof())
                    {
                        UInt64 v = 0;
                        if (unlikely(!pcur.readVarint64(v)))
                            throwMalformedProtobuf();
                        counts.push_back(v);
                    }
                }
                else if (wire_type == 0)
                {
                    UInt64 v = 0;
                    if (unlikely(!cur.readVarint64(v)))
                        throwMalformedProtobuf();
                    counts.push_back(v);
                }
                else
                {
                    throwMalformedProtobuf();
                }
            }
            else if (unlikely(!cur.skipField(wire_type)))
            {
                throwMalformedProtobuf();
            }
        }
    }

    void parseWireExpHistogramDataPoints(
        std::string_view prom_name,
        const VectorWithMemoryTracking<std::string_view> & dp_slices,
        const OTLPTranslationSettings & translation_settings,
        UInt64 & min_ts_ns,
        UInt64 & max_ts_ns)
    {
        for (std::string_view dp_slice : dp_slices)
        {
            WireCursor cur(dp_slice);
            scratch_raw_attrs.clear();
            scratch_exp_pos_counts.clear();
            scratch_exp_neg_counts.clear();
            UInt64 ts_ns = 0;
            UInt64 count = 0;
            Float64 sum = 0.0;
            bool has_sum = false;
            Int32 scale = 0;
            UInt64 zero_count = 0;
            Int32 pos_offset = 0;
            Int32 neg_offset = 0;
            UInt32 flags = 0;
            size_t exemplar_count = 0;
            Float64 zero_threshold = 0.0;

            while (!cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                switch (field_num)
                {
                    case 1: /// attributes
                    {
                        std::string_view kv_slice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(kv_slice)))
                            throwMalformedProtobuf();
                        auto [k, v] = parseWireKeyValue(kv_slice);
                        if (!k.empty() && k != TimeSeriesTagNames::MetricName)
                            scratch_raw_attrs.emplace_back(k, v);
                        break;
                    }
                    case 3: /// time_unix_nano
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(ts_ns)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 4: /// count
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(count)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 5: /// sum
                    {
                        if (unlikely(wire_type != 1 || !cur.readDouble(sum)))
                            throwMalformedProtobuf();
                        has_sum = true;
                        break;
                    }
                    case 6: /// scale (sint32)
                    {
                        UInt64 raw_scale = 0;
                        if (unlikely(wire_type != 0 || !cur.readVarint64(raw_scale)))
                            throwMalformedProtobuf();
                        scale = decodeZigZag32(raw_scale);
                        break;
                    }
                    case 7: /// zero_count
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(zero_count)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 8: /// positive
                    {
                        std::string_view bslice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(bslice)))
                            throwMalformedProtobuf();
                        parseWireExpBuckets(bslice, pos_offset, scratch_exp_pos_counts);
                        break;
                    }
                    case 9: /// negative
                    {
                        std::string_view bslice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(bslice)))
                            throwMalformedProtobuf();
                        parseWireExpBuckets(bslice, neg_offset, scratch_exp_neg_counts);
                        break;
                    }
                    case 10: /// flags
                    {
                        UInt64 raw_flags = 0;
                        if (unlikely(wire_type != 0 || !cur.readVarint64(raw_flags)))
                            throwMalformedProtobuf();
                        flags = static_cast<UInt32>(raw_flags);
                        break;
                    }
                    case 11: /// exemplars
                    {
                        if (unlikely(wire_type != 2 || !cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        ++exemplar_count;
                        break;
                    }
                    case 14: /// zero_threshold
                    {
                        if (unlikely(wire_type != 1 || !cur.readDouble(zero_threshold)))
                            throwMalformedProtobuf();
                        break;
                    }
                    default:
                    {
                        if (unlikely(!cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        break;
                    }
                }
            }

            if (scale < EXPONENTIAL_SCHEMA_MIN)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "OTLP exponential histogram scale {} must be >= {}",
                    scale,
                    EXPONENTIAL_SCHEMA_MIN);

            Int32 scale_down = 0;
            if (scale > EXPONENTIAL_SCHEMA_MAX)
            {
                scale_down = scale - EXPONENTIAL_SCHEMA_MAX;
                scale = EXPONENTIAL_SCHEMA_MAX;
            }

            min_ts_ns = std::min(min_ts_ns, ts_ns);
            max_ts_ns = std::max(max_ts_ns, ts_ns);
            resolveRawAttributes(scratch_raw_attrs, scratch_dp_labels, translation_settings);

            scratch_pos_int.clear();
            scratch_neg_int.clear();
            scratch_custom_values.clear();
            const Float64 eff_zero_threshold = (zero_threshold != 0.0) ? zero_threshold : DEFAULT_ZERO_THRESHOLD;
            Float64 nh_sum = 0.0;
            Int64 nh_count_int = 0;
            Int64 nh_zero_count_int = 0;

            if ((flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0)
            {
                nh_sum = staleNaN();
            }
            else
            {
                nh_zero_count_int = checkedUInt64ToInt64(zero_count, "zero_count");
                convertExponentialBucketsFromSlice(pos_offset, scratch_exp_pos_counts, scale_down, scratch_pos_int);
                convertExponentialBucketsFromSlice(neg_offset, scratch_exp_neg_counts, scale_down, scratch_neg_int);
                nh_count_int = checkedUInt64ToInt64(count, "count");
                nh_sum = has_sum ? sum : 0.0;
            }

            emitHistogramRow(
                prom_name,
                scratch_dp_labels,
                resource_ctx,
                scope_ctx,
                ts_ns,
                static_cast<Int8>(scale),
                eff_zero_threshold,
                nh_sum,
                nh_count_int,
                nh_zero_count_int,
                scratch_pos_int,
                scratch_neg_int,
                scratch_custom_values);
            result.dropped_exemplars += exemplar_count;
            ++result.histograms;
            ++result.accepted_data_points;
        }
    }

    void parseWireSummaryDataPoints(
        std::string_view prom_name,
        const VectorWithMemoryTracking<std::string_view> & dp_slices,
        const OTLPTranslationSettings & translation_settings,
        UInt64 & min_ts_ns,
        UInt64 & max_ts_ns)
    {
        const String sum_name = String(prom_name) + "_sum";
        const String count_name = String(prom_name) + "_count";

        for (std::string_view dp_slice : dp_slices)
        {
            WireCursor cur(dp_slice);
            scratch_raw_attrs.clear();
            scratch_quantiles.clear();
            UInt64 ts_ns = 0;
            UInt64 count = 0;
            Float64 sum = 0.0;
            UInt32 flags = 0;

            while (!cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                switch (field_num)
                {
                    case 7: /// attributes
                    {
                        std::string_view kv_slice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(kv_slice)))
                            throwMalformedProtobuf();
                        auto [k, v] = parseWireKeyValue(kv_slice);
                        if (!k.empty() && k != TimeSeriesTagNames::MetricName)
                            scratch_raw_attrs.emplace_back(k, v);
                        break;
                    }
                    case 3: /// time_unix_nano
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(ts_ns)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 4: /// count
                    {
                        if (unlikely(wire_type != 1 || !cur.readFixed64(count)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 5: /// sum
                    {
                        if (unlikely(wire_type != 1 || !cur.readDouble(sum)))
                            throwMalformedProtobuf();
                        break;
                    }
                    case 6: /// quantile_values
                    {
                        std::string_view qslice;
                        if (unlikely(wire_type != 2 || !cur.readSlice(qslice)))
                            throwMalformedProtobuf();
                        WireCursor qcur(qslice);
                        Float64 q = 0.0;
                        Float64 v = 0.0;
                        while (!qcur.eof())
                        {
                            UInt32 qf = 0;
                            UInt32 qwt = 0;
                            if (unlikely(!qcur.readTag(qf, qwt)))
                                throwMalformedProtobuf();
                            if (qf == 1)
                            {
                                if (unlikely(qwt != 1 || !qcur.readDouble(q)))
                                    throwMalformedProtobuf();
                            }
                            else if (qf == 2)
                            {
                                if (unlikely(qwt != 1 || !qcur.readDouble(v)))
                                    throwMalformedProtobuf();
                            }
                            else if (unlikely(!qcur.skipField(qwt)))
                            {
                                throwMalformedProtobuf();
                            }
                        }
                        scratch_quantiles.emplace_back(q, v);
                        break;
                    }
                    case 8: /// flags
                    {
                        UInt64 raw_flags = 0;
                        if (unlikely(wire_type != 0 || !cur.readVarint64(raw_flags)))
                            throwMalformedProtobuf();
                        flags = static_cast<UInt32>(raw_flags);
                        break;
                    }
                    default:
                    {
                        if (unlikely(!cur.skipField(wire_type)))
                            throwMalformedProtobuf();
                        break;
                    }
                }
            }

            min_ts_ns = std::min(min_ts_ns, ts_ns);
            max_ts_ns = std::max(max_ts_ns, ts_ns);
            const bool stale = (flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0;
            resolveRawAttributes(scratch_raw_attrs, scratch_dp_labels, translation_settings);

            emitFloatRow(sum_name, scratch_dp_labels, resource_ctx, scope_ctx, std::nullopt, ts_ns, stale ? staleNaN() : sum);
            emitFloatRow(
                count_name,
                scratch_dp_labels,
                resource_ctx,
                scope_ctx,
                std::nullopt,
                ts_ns,
                stale ? staleNaN() : static_cast<Float64>(count));

            char q_buf[512];
            for (const auto & [q, v] : scratch_quantiles)
            {
                const std::string_view q_val = formatPrometheusFloatToBuffer(q, q_buf, sizeof(q_buf));
                emitFloatRow(
                    prom_name,
                    scratch_dp_labels,
                    resource_ctx,
                    scope_ctx,
                    LabelView{"quantile", q_val},
                    ts_ns,
                    stale ? staleNaN() : v);
            }
            ++result.accepted_data_points;
        }
    }

    void parseWireResourceMetrics(
        std::string_view rm_slice,
        const OTLPTranslationSettings & translation_settings,
        UInt64 table_version)
    {
        scratch_res_slices.clear();
        scratch_sm_slices.clear();

        WireCursor rm_cur(rm_slice);
        while (!rm_cur.eof())
        {
            UInt32 field_num = 0;
            UInt32 wire_type = 0;
            if (unlikely(!rm_cur.readTag(field_num, wire_type)))
                throwMalformedProtobuf();

            if (field_num == 1)
            {
                std::string_view res_slice;
                if (unlikely(wire_type != 2 || !rm_cur.readSlice(res_slice)))
                    throwMalformedProtobuf();
                scratch_res_slices.push_back(res_slice);
            }
            else if (field_num == 2)
            {
                std::string_view sm_slice;
                if (unlikely(wire_type != 2 || !rm_cur.readSlice(sm_slice)))
                    throwMalformedProtobuf();
                scratch_sm_slices.push_back(sm_slice);
            }
            else if (field_num == 3)
            {
                std::string_view schema_url;
                if (unlikely(wire_type != 2 || !rm_cur.readString(schema_url)))
                    throwMalformedProtobuf();
            }
            else if (unlikely(!rm_cur.skipField(wire_type)))
            {
                throwMalformedProtobuf();
            }
        }

        resource_ctx.clear();
        for (std::string_view res_slice : scratch_res_slices)
        {
            WireCursor res_cur(res_slice);
            while (!res_cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!res_cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                if (field_num == 1)
                {
                    std::string_view kv_slice;
                    if (unlikely(wire_type != 2 || !res_cur.readSlice(kv_slice)))
                        throwMalformedProtobuf();
                    resource_ctx.raw_attrs.push_back(parseWireKeyValue(kv_slice));
                }
                else if (unlikely(!res_cur.skipField(wire_type)))
                {
                    throwMalformedProtobuf();
                }
            }
        }
        buildResourceContextFromRawAttrs(translation_settings);

        UInt64 min_ts_ns = std::numeric_limits<UInt64>::max();
        UInt64 max_ts_ns = 0;
        const bool utf8_allowed = !translation_settings.shouldEscape();

        for (std::string_view sm_slice : scratch_sm_slices)
        {
            scratch_scope_slices.clear();
            scratch_metric_slices.clear();
            std::string_view sm_schema_url;

            WireCursor sm_cur(sm_slice);
            while (!sm_cur.eof())
            {
                UInt32 field_num = 0;
                UInt32 wire_type = 0;
                if (unlikely(!sm_cur.readTag(field_num, wire_type)))
                    throwMalformedProtobuf();

                if (field_num == 1)
                {
                    std::string_view sc_slice;
                    if (unlikely(wire_type != 2 || !sm_cur.readSlice(sc_slice)))
                        throwMalformedProtobuf();
                    scratch_scope_slices.push_back(sc_slice);
                }
                else if (field_num == 2)
                {
                    std::string_view m_slice;
                    if (unlikely(wire_type != 2 || !sm_cur.readSlice(m_slice)))
                        throwMalformedProtobuf();
                    scratch_metric_slices.push_back(m_slice);
                }
                else if (field_num == 3)
                {
                    if (unlikely(wire_type != 2 || !sm_cur.readString(sm_schema_url)))
                        throwMalformedProtobuf();
                }
                else if (unlikely(!sm_cur.skipField(wire_type)))
                {
                    throwMalformedProtobuf();
                }
            }

            scope_ctx.clear();
            if (translation_settings.promote_scope_metadata && !scratch_scope_slices.empty())
            {
                std::string_view scope_name;
                std::string_view scope_version;
                scratch_raw_attrs.clear();

                for (std::string_view sc_slice : scratch_scope_slices)
                {
                    WireCursor sc_cur(sc_slice);
                    while (!sc_cur.eof())
                    {
                        UInt32 f = 0;
                        UInt32 wt = 0;
                        if (unlikely(!sc_cur.readTag(f, wt)))
                            throwMalformedProtobuf();
                        if (f == 1)
                        {
                            if (unlikely(wt != 2 || !sc_cur.readString(scope_name)))
                                throwMalformedProtobuf();
                        }
                        else if (f == 2)
                        {
                            if (unlikely(wt != 2 || !sc_cur.readString(scope_version)))
                                throwMalformedProtobuf();
                        }
                        else if (f == 3)
                        {
                            std::string_view kv_slice;
                            if (unlikely(wt != 2 || !sc_cur.readSlice(kv_slice)))
                                throwMalformedProtobuf();
                            scratch_raw_attrs.push_back(parseWireKeyValue(kv_slice));
                        }
                        else if (unlikely(!sc_cur.skipField(wt)))
                        {
                            throwMalformedProtobuf();
                        }
                    }
                }

                if (!scope_name.empty())
                {
                    scope_ctx.active = true;
                    for (const auto & [k, v] : scratch_raw_attrs)
                    {
                        if (k.empty() || v.empty())
                            continue;
                        const String prefixed = "otel_scope_" + String(k);
                        const std::string_view final_k = getSanitizedLabelName(prefixed, translation_settings);
                        const std::string_view owned_k = (final_k.data() == prefixed.data()) ? arenaCopy(final_k) : final_k;
                        insertOrAssignLabelView(scope_ctx.sorted_labels, owned_k, v, /*overwrite=*/ true);
                    }
                    insertOrAssignLabelView(scope_ctx.sorted_labels, "otel_scope_name", scope_name, /*overwrite=*/ true);
                    if (!scope_version.empty())
                        insertOrAssignLabelView(scope_ctx.sorted_labels, "otel_scope_version", scope_version, /*overwrite=*/ true);
                    if (!sm_schema_url.empty())
                        insertOrAssignLabelView(scope_ctx.sorted_labels, "otel_scope_schema_url", sm_schema_url, /*overwrite=*/ true);
                }
            }
            else if (!scratch_scope_slices.empty())
            {
                for (std::string_view sc_slice : scratch_scope_slices)
                {
                    WireCursor sc_cur(sc_slice);
                    while (!sc_cur.eof())
                    {
                        UInt32 f = 0;
                        UInt32 wt = 0;
                        if (unlikely(!sc_cur.readTag(f, wt)))
                            throwMalformedProtobuf();
                        if (f == 1 || f == 2)
                        {
                            std::string_view dummy;
                            if (unlikely(wt != 2 || !sc_cur.readString(dummy)))
                                throwMalformedProtobuf();
                        }
                        else if (unlikely(!sc_cur.skipField(wt)))
                        {
                            throwMalformedProtobuf();
                        }
                    }
                }
            }

            for (std::string_view m_slice : scratch_metric_slices)
            {
                std::string_view m_name;
                std::string_view m_desc;
                std::string_view m_unit;
                UInt32 data_field = 0;
                std::string_view data_slice;

                WireCursor m_cur(m_slice);
                while (!m_cur.eof())
                {
                    UInt32 f = 0;
                    UInt32 wt = 0;
                    if (unlikely(!m_cur.readTag(f, wt)))
                        throwMalformedProtobuf();

                    switch (f)
                    {
                        case 1:
                            if (unlikely(wt != 2 || !m_cur.readString(m_name)))
                                throwMalformedProtobuf();
                            break;
                        case 2:
                            if (unlikely(wt != 2 || !m_cur.readString(m_desc)))
                                throwMalformedProtobuf();
                            break;
                        case 3:
                            if (unlikely(wt != 2 || !m_cur.readString(m_unit)))
                                throwMalformedProtobuf();
                            break;
                        case 5:
                        case 7:
                        case 9:
                        case 10:
                        case 11:
                            if (unlikely(wt != 2 || !m_cur.readSlice(data_slice)))
                                throwMalformedProtobuf();
                            data_field = f;
                            break;
                        default:
                            if (unlikely(!m_cur.skipField(wt)))
                                throwMalformedProtobuf();
                            break;
                    }
                }

                if (data_field == 0)
                    continue;

                const std::string_view unit_meta = getTranslatedUnitMeta(m_unit, utf8_allowed);
                scratch_dp_slices.clear();
                Int32 temporality = 0;
                bool is_monotonic = false;

                WireCursor d_cur(data_slice);
                while (!d_cur.eof())
                {
                    UInt32 f = 0;
                    UInt32 wt = 0;
                    if (unlikely(!d_cur.readTag(f, wt)))
                        throwMalformedProtobuf();

                    if (f == 1)
                    {
                        std::string_view dp_slice;
                        if (unlikely(wt != 2 || !d_cur.readSlice(dp_slice)))
                            throwMalformedProtobuf();
                        scratch_dp_slices.push_back(dp_slice);
                    }
                    else if (f == 2 && (data_field == 7 || data_field == 9 || data_field == 10))
                    {
                        UInt64 raw_temp = 0;
                        if (unlikely(wt != 0 || !d_cur.readVarint64(raw_temp)))
                            throwMalformedProtobuf();
                        temporality = static_cast<Int32>(raw_temp);
                    }
                    else if (f == 3 && data_field == 7)
                    {
                        UInt64 raw_mono = 0;
                        if (unlikely(wt != 0 || !d_cur.readVarint64(raw_mono)))
                            throwMalformedProtobuf();
                        is_monotonic = (raw_mono != 0);
                    }
                    else if (unlikely(!d_cur.skipField(wt)))
                    {
                        throwMalformedProtobuf();
                    }
                }

                if (scratch_dp_slices.empty())
                    continue;

                switch (data_field)
                {
                    case 5: /// Gauge
                    {
                        const std::string_view prom_name = getTranslatedMetricName(m_name, m_unit, OTLPMetricKind::Gauge, translation_settings);
                        addMetadata(prom_name, "gauge", unit_meta, m_desc);
                        parseWireNumberDataPoints(prom_name, scratch_dp_slices, translation_settings, min_ts_ns, max_ts_ns);
                        break;
                    }
                    case 7: /// Sum
                    {
                        if (!checkCumulative(temporality, scratch_dp_slices.size(), m_name, translation_settings))
                            break;
                        const auto kind = is_monotonic ? OTLPMetricKind::MonotonicCounter : OTLPMetricKind::NonMonotonicCounter;
                        const std::string_view prom_name = getTranslatedMetricName(m_name, m_unit, kind, translation_settings);
                        addMetadata(prom_name, is_monotonic ? "counter" : "gauge", unit_meta, m_desc);
                        parseWireNumberDataPoints(prom_name, scratch_dp_slices, translation_settings, min_ts_ns, max_ts_ns);
                        break;
                    }
                    case 9: /// Histogram
                    {
                        if (!checkCumulative(temporality, scratch_dp_slices.size(), m_name, translation_settings))
                            break;
                        const std::string_view prom_name
                            = getTranslatedMetricName(m_name, m_unit, OTLPMetricKind::Histogram, translation_settings);
                        if (translation_settings.convert_histograms_to_nhcb && !store_histograms)
                        {
                            result.histograms += scratch_dp_slices.size();
                            result.dropped_histograms += scratch_dp_slices.size();
                            recordRejection(
                                scratch_dp_slices.size(),
                                fmt::format(
                                    "Table version {} does not store native histograms (requires version {} or later)",
                                    table_version,
                                    TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS));
                            break;
                        }
                        addMetadata(prom_name, "histogram", unit_meta, m_desc);
                        parseWireHistogramDataPoints(prom_name, scratch_dp_slices, translation_settings, min_ts_ns, max_ts_ns);
                        break;
                    }
                    case 10: /// ExponentialHistogram
                    {
                        if (!checkCumulative(temporality, scratch_dp_slices.size(), m_name, translation_settings))
                            break;
                        if (!store_histograms)
                        {
                            result.histograms += scratch_dp_slices.size();
                            result.dropped_histograms += scratch_dp_slices.size();
                            recordRejection(
                                scratch_dp_slices.size(),
                                fmt::format(
                                    "Table version {} does not store native histograms (requires version {} or later)",
                                    table_version,
                                    TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS));
                            break;
                        }
                        const std::string_view prom_name
                            = getTranslatedMetricName(m_name, m_unit, OTLPMetricKind::ExponentialHistogram, translation_settings);
                        addMetadata(prom_name, "histogram", unit_meta, m_desc);
                        parseWireExpHistogramDataPoints(prom_name, scratch_dp_slices, translation_settings, min_ts_ns, max_ts_ns);
                        break;
                    }
                    case 11: /// Summary
                    {
                        const std::string_view prom_name
                            = getTranslatedMetricName(m_name, m_unit, OTLPMetricKind::Summary, translation_settings);
                        addMetadata(prom_name, "summary", unit_meta, m_desc);
                        parseWireSummaryDataPoints(prom_name, scratch_dp_slices, translation_settings, min_ts_ns, max_ts_ns);
                        break;
                    }
                    default:
                        break;
                }
            }
        }

        emitTargetInfoIfEnabled(min_ts_ns, max_ts_ns, translation_settings);
    }

    std::string_view pbAnyValueToArenaView(const otlp_common::AnyValue & val)
    {
        if (val.value_case() == otlp_common::AnyValue::kStringValue)
            return val.string_value();
        if (val.value_case() == otlp_common::AnyValue::kBoolValue)
            return val.bool_value() ? std::string_view{"true"} : std::string_view{"false"};
        if (val.value_case() == otlp_common::AnyValue::VALUE_NOT_SET)
            return {};
        return arenaCopy(otlpAnyValueToString(val));
    }

    void collectPbAttributes(
        const google::protobuf::RepeatedPtrField<otlp_common::KeyValue> & attributes,
        LabelViewList & dst,
        bool include_empty_keys)
    {
        dst.clear();
        dst.reserve(attributes.size());
        for (const auto & kv : attributes)
        {
            const std::string_view k = kv.key();
            if (!include_empty_keys && (k.empty() || k == TimeSeriesTagNames::MetricName))
                continue;
            dst.emplace_back(k, pbAnyValueToArenaView(kv.value()));
        }
    }
};

OTLPMetricsWriteProtocol::OTLPMetricsWriteProtocol(
    StoragePtr time_series_storage_,
    const ContextMutablePtr & context_,
    OTLPTranslationSettings settings_)
    : WithMutableContext(context_)
    , time_series_storage(storagePtrToTimeSeries(time_series_storage_))
    , settings(std::move(settings_))
    , log(getLogger("OTLPMetricsWriteProtocol"))
    , state(std::make_unique<State>())
{
    checkTimeSeriesVersionIsWritable(*time_series_storage);
    state->store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();
    state->initColumns(*time_series_storage, getContext());

    const Strings & attr_list = settings.promote_all_resource_attributes
        ? settings.ignore_resource_attributes
        : settings.promote_resource_attributes;
    for (const auto & attr : attr_list)
        state->promote_or_ignore_set.insert(state->arenaCopy(attr));
}

OTLPMetricsWriteProtocol::~OTLPMetricsWriteProtocol() = default;

void OTLPMetricsWriteProtocol::parseAndAddProtobuf(std::string_view data)
{
    if (data.empty())
        return;

    if (state->num_series_rows == 0 && data.size() >= 4096)
    {
        const size_t est_rows = std::min<size_t>(data.size() / 64, 65536);
        state->metric_name_col->reserve(est_rows);
        state->tags_offsets_data->reserve(est_rows);
        state->samples_offsets_data->reserve(est_rows);
        state->timestamps_col->reserve(est_rows);
        state->values_col->reserve(est_rows);
    }

    const UInt64 table_version = time_series_storage->getVersion();
    WireCursor cur(data);
    while (!cur.eof())
    {
        UInt32 field_num = 0;
        UInt32 wire_type = 0;
        if (unlikely(!cur.readTag(field_num, wire_type)))
            throwMalformedProtobuf();

        if (field_num == 1)
        {
            std::string_view rm_slice;
            if (unlikely(wire_type != 2 || !cur.readSlice(rm_slice)))
                throwMalformedProtobuf();
            state->parseWireResourceMetrics(rm_slice, settings, table_version);
        }
        else if (unlikely(!cur.skipField(wire_type)))
        {
            throwMalformedProtobuf();
        }
    }
}

void OTLPMetricsWriteProtocol::addRequest(const otlp_collector::ExportMetricsServiceRequest & request)
{
    for (const auto & rm : request.resource_metrics())
        addResourceMetrics(rm);
}

void OTLPMetricsWriteProtocol::addResourceMetrics(const otlp_metrics::ResourceMetrics & resource_metrics)
{
    const auto & resource = resource_metrics.resource();
    state->resource_ctx.clear();
    state->collectPbAttributes(resource.attributes(), state->resource_ctx.raw_attrs, /*include_empty_keys=*/ true);
    state->buildResourceContextFromRawAttrs(settings);

    UInt64 min_ts_ns = std::numeric_limits<UInt64>::max();
    UInt64 max_ts_ns = 0;
    auto track_ts = [&](UInt64 ts_ns)
    {
        min_ts_ns = std::min(min_ts_ns, ts_ns);
        max_ts_ns = std::max(max_ts_ns, ts_ns);
    };

    const bool utf8_allowed = !settings.shouldEscape();
    const UInt64 table_version = time_series_storage->getVersion();

    for (const auto & scope_metrics : resource_metrics.scope_metrics())
    {
        state->scope_ctx.clear();
        if (settings.promote_scope_metadata && !scope_metrics.scope().name().empty())
        {
            const auto & scope = scope_metrics.scope();
            state->scope_ctx.active = true;
            for (const auto & kv : scope.attributes())
            {
                if (kv.key().empty())
                    continue;
                const std::string_view val = state->pbAnyValueToArenaView(kv.value());
                if (val.empty())
                    continue;
                const String prefixed = "otel_scope_" + kv.key();
                const std::string_view final_k = state->getSanitizedLabelName(prefixed, settings);
                const std::string_view owned_k = (final_k.data() == prefixed.data()) ? state->arenaCopy(final_k) : final_k;
                insertOrAssignLabelView(state->scope_ctx.sorted_labels, owned_k, val, /*overwrite=*/ true);
            }
            insertOrAssignLabelView(state->scope_ctx.sorted_labels, "otel_scope_name", scope.name(), /*overwrite=*/ true);
            if (!scope.version().empty())
                insertOrAssignLabelView(state->scope_ctx.sorted_labels, "otel_scope_version", scope.version(), /*overwrite=*/ true);
            if (!scope_metrics.schema_url().empty())
                insertOrAssignLabelView(
                    state->scope_ctx.sorted_labels, "otel_scope_schema_url", scope_metrics.schema_url(), /*overwrite=*/ true);
        }

        for (const auto & metric : scope_metrics.metrics())
        {
            const std::string_view unit_meta = state->getTranslatedUnitMeta(metric.unit(), utf8_allowed);

            switch (metric.data_case())
            {
                case otlp_metrics::Metric::kGauge:
                {
                    const auto & gauge = metric.gauge();
                    if (gauge.data_points().empty())
                        break;

                    const std::string_view prom_name
                        = state->getTranslatedMetricName(metric.name(), metric.unit(), OTLPMetricKind::Gauge, settings);
                    state->addMetadata(prom_name, "gauge", unit_meta, metric.description());

                    bool has_open_row = false;
                    state->scratch_prev_dp_labels.clear();
                    for (const auto & dp : gauge.data_points())
                    {
                        track_ts(dp.time_unix_nano());
                        state->collectPbAttributes(dp.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                        state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);
                        Float64 val = 0.0;
                        if ((dp.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0)
                            val = staleNaN();
                        else if (dp.value_case() == otlp_metrics::NumberDataPoint::kAsInt)
                            val = static_cast<Float64>(dp.as_int());
                        else
                            val = dp.as_double();

                        if (has_open_row && state->scratch_dp_labels == state->scratch_prev_dp_labels)
                        {
                            state->appendSampleToOpenFloatRow(dp.time_unix_nano(), val);
                        }
                        else
                        {
                            state->emitFloatRow(
                                prom_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                std::nullopt,
                                dp.time_unix_nano(),
                                val);
                            std::swap(state->scratch_prev_dp_labels, state->scratch_dp_labels);
                            has_open_row = true;
                        }
                        state->result.dropped_exemplars += dp.exemplars_size();
                        ++state->result.accepted_data_points;
                    }
                    break;
                }

                case otlp_metrics::Metric::kSum:
                {
                    const auto & sum = metric.sum();
                    if (sum.data_points().empty())
                        break;
                    if (!state->checkCumulative(sum.aggregation_temporality(), sum.data_points_size(), metric.name(), settings))
                        break;

                    const auto kind = sum.is_monotonic() ? OTLPMetricKind::MonotonicCounter : OTLPMetricKind::NonMonotonicCounter;
                    const std::string_view prom_name = state->getTranslatedMetricName(metric.name(), metric.unit(), kind, settings);
                    state->addMetadata(prom_name, sum.is_monotonic() ? "counter" : "gauge", unit_meta, metric.description());

                    bool has_open_row = false;
                    state->scratch_prev_dp_labels.clear();
                    for (const auto & dp : sum.data_points())
                    {
                        track_ts(dp.time_unix_nano());
                        state->collectPbAttributes(dp.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                        state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);
                        Float64 val = 0.0;
                        if ((dp.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0)
                            val = staleNaN();
                        else if (dp.value_case() == otlp_metrics::NumberDataPoint::kAsInt)
                            val = static_cast<Float64>(dp.as_int());
                        else
                            val = dp.as_double();

                        if (has_open_row && state->scratch_dp_labels == state->scratch_prev_dp_labels)
                        {
                            state->appendSampleToOpenFloatRow(dp.time_unix_nano(), val);
                        }
                        else
                        {
                            state->emitFloatRow(
                                prom_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                std::nullopt,
                                dp.time_unix_nano(),
                                val);
                            std::swap(state->scratch_prev_dp_labels, state->scratch_dp_labels);
                            has_open_row = true;
                        }
                        state->result.dropped_exemplars += dp.exemplars_size();
                        ++state->result.accepted_data_points;
                    }
                    break;
                }

                case otlp_metrics::Metric::kHistogram:
                {
                    const auto & hist = metric.histogram();
                    if (hist.data_points().empty())
                        break;
                    if (!state->checkCumulative(hist.aggregation_temporality(), hist.data_points_size(), metric.name(), settings))
                        break;

                    const std::string_view prom_name
                        = state->getTranslatedMetricName(metric.name(), metric.unit(), OTLPMetricKind::Histogram, settings);

                    if (settings.convert_histograms_to_nhcb)
                    {
                        if (!state->store_histograms)
                        {
                            state->result.histograms += hist.data_points_size();
                            state->result.dropped_histograms += hist.data_points_size();
                            state->recordRejection(
                                hist.data_points_size(),
                                fmt::format(
                                    "Table version {} does not store native histograms (requires version {} or later)",
                                    table_version,
                                    TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS));
                            break;
                        }

                        state->addMetadata(prom_name, "histogram", unit_meta, metric.description());

                        for (const auto & pt : hist.data_points())
                        {
                            track_ts(pt.time_unix_nano());
                            state->collectPbAttributes(pt.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                            state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);

                            state->scratch_pos_int.clear();
                            state->scratch_neg_int.clear();
                            state->scratch_custom_values.clear();
                            Float64 nh_sum = 0.0;
                            Int64 nh_count_int = 0;

                            if ((pt.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0)
                            {
                                nh_sum = staleNaN();
                            }
                            else
                            {
                                const int num_bounds = pt.explicit_bounds_size();
                                state->scratch_custom_values.reserve(num_bounds);
                                for (int i = 0; i < num_bounds; ++i)
                                {
                                    const Float64 bound = pt.explicit_bounds(i);
                                    if (std::isinf(bound) && bound > 0)
                                        break;
                                    state->scratch_custom_values.push_back(bound);
                                }

                                const size_t effective_bounds = state->scratch_custom_values.size();
                                Int64 total_bucket_count = 0;
                                const int num_counts = pt.bucket_counts_size();

                                for (size_t i = 0; i <= effective_bounds; ++i)
                                {
                                    Int64 c = 0;
                                    if (static_cast<int>(i) < num_counts)
                                        c = checkedUInt64ToInt64(pt.bucket_counts(static_cast<int>(i)), "bucket_counts");
                                    if (__builtin_add_overflow(total_bucket_count, c, &total_bucket_count))
                                        throw Exception(ErrorCodes::INCORRECT_DATA, "OTLP histogram bucket counts overflow Int64");
                                    if (c > 0)
                                        state->scratch_pos_int.emplace_back(static_cast<Int32>(i), c);
                                }

                                const Int64 declared_count = checkedUInt64ToInt64(pt.count(), "count");
                                if (declared_count > total_bucket_count)
                                {
                                    const Int64 remainder = declared_count - total_bucket_count;
                                    const auto inf_idx = static_cast<Int32>(effective_bounds);
                                    if (!state->scratch_pos_int.empty() && state->scratch_pos_int.back().first == inf_idx)
                                        state->scratch_pos_int.back().second += remainder;
                                    else
                                        state->scratch_pos_int.emplace_back(inf_idx, remainder);
                                    total_bucket_count = declared_count;
                                }

                                nh_count_int = total_bucket_count;
                                nh_sum = pt.has_sum() ? pt.sum() : 0.0;
                            }

                            state->emitHistogramRow(
                                prom_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                pt.time_unix_nano(),
                                CUSTOM_BUCKETS_SCHEMA,
                                0.0,
                                nh_sum,
                                nh_count_int,
                                0,
                                state->scratch_pos_int,
                                state->scratch_neg_int,
                                state->scratch_custom_values);
                            state->result.dropped_exemplars += pt.exemplars_size();
                            ++state->result.histograms;
                            ++state->result.accepted_data_points;
                        }
                    }
                    else
                    {
                        state->addMetadata(prom_name, "histogram", unit_meta, metric.description());

                        const String sum_name = String(prom_name) + "_sum";
                        const String count_name = String(prom_name) + "_count";
                        const String bucket_name = String(prom_name) + "_bucket";

                        for (const auto & pt : hist.data_points())
                        {
                            track_ts(pt.time_unix_nano());
                            const bool stale = (pt.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0;
                            state->collectPbAttributes(pt.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                            state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);

                            if (pt.has_sum())
                                state->emitFloatRow(
                                    sum_name,
                                    state->scratch_dp_labels,
                                    state->resource_ctx,
                                    state->scope_ctx,
                                    std::nullopt,
                                    pt.time_unix_nano(),
                                    stale ? staleNaN() : pt.sum());

                            state->emitFloatRow(
                                count_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                std::nullopt,
                                pt.time_unix_nano(),
                                stale ? staleNaN() : static_cast<Float64>(pt.count()));

                            UInt64 cumulative = 0;
                            const int num_bounds = std::min(pt.explicit_bounds_size(), pt.bucket_counts_size());
                            char le_buf[512];
                            for (int i = 0; i < num_bounds; ++i)
                            {
                                cumulative += pt.bucket_counts(i);
                                const std::string_view le_val
                                    = formatPrometheusFloatToBuffer(pt.explicit_bounds(i), le_buf, sizeof(le_buf));
                                state->emitFloatRow(
                                    bucket_name,
                                    state->scratch_dp_labels,
                                    state->resource_ctx,
                                    state->scope_ctx,
                                    LabelView{"le", le_val},
                                    pt.time_unix_nano(),
                                    stale ? staleNaN() : static_cast<Float64>(cumulative));
                            }

                            state->emitFloatRow(
                                bucket_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                LabelView{"le", "+Inf"},
                                pt.time_unix_nano(),
                                stale ? staleNaN() : static_cast<Float64>(pt.count()));

                            state->result.dropped_exemplars += pt.exemplars_size();
                            ++state->result.accepted_data_points;
                        }
                    }
                    break;
                }

                case otlp_metrics::Metric::kExponentialHistogram:
                {
                    const auto & exp_hist = metric.exponential_histogram();
                    if (exp_hist.data_points().empty())
                        break;
                    if (!state->checkCumulative(exp_hist.aggregation_temporality(), exp_hist.data_points_size(), metric.name(), settings))
                        break;

                    if (!state->store_histograms)
                    {
                        state->result.histograms += exp_hist.data_points_size();
                        state->result.dropped_histograms += exp_hist.data_points_size();
                        state->recordRejection(
                            exp_hist.data_points_size(),
                            fmt::format(
                                "Table version {} does not store native histograms (requires version {} or later)",
                                table_version,
                                TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS));
                        break;
                    }

                    const std::string_view prom_name
                        = state->getTranslatedMetricName(metric.name(), metric.unit(), OTLPMetricKind::ExponentialHistogram, settings);
                    state->addMetadata(prom_name, "histogram", unit_meta, metric.description());

                    for (const auto & pt : exp_hist.data_points())
                    {
                        Int32 scale = pt.scale();
                        if (scale < EXPONENTIAL_SCHEMA_MIN)
                            throw Exception(
                                ErrorCodes::INCORRECT_DATA,
                                "OTLP exponential histogram scale {} must be >= {}",
                                scale,
                                EXPONENTIAL_SCHEMA_MIN);

                        Int32 scale_down = 0;
                        if (scale > EXPONENTIAL_SCHEMA_MAX)
                        {
                            scale_down = scale - EXPONENTIAL_SCHEMA_MAX;
                            scale = EXPONENTIAL_SCHEMA_MAX;
                        }

                        track_ts(pt.time_unix_nano());
                        state->collectPbAttributes(pt.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                        state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);

                        state->scratch_pos_int.clear();
                        state->scratch_neg_int.clear();
                        state->scratch_custom_values.clear();
                        const Float64 eff_zero_threshold = (pt.zero_threshold() != 0.0) ? pt.zero_threshold() : DEFAULT_ZERO_THRESHOLD;
                        Float64 nh_sum = 0.0;
                        Int64 nh_count_int = 0;
                        Int64 nh_zero_count_int = 0;

                        if ((pt.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0)
                        {
                            nh_sum = staleNaN();
                        }
                        else
                        {
                            nh_zero_count_int = checkedUInt64ToInt64(pt.zero_count(), "zero_count");
                            state->scratch_exp_pos_counts.assign(pt.positive().bucket_counts().begin(), pt.positive().bucket_counts().end());
                            state->scratch_exp_neg_counts.assign(pt.negative().bucket_counts().begin(), pt.negative().bucket_counts().end());
                            convertExponentialBucketsFromSlice(pt.positive().offset(), state->scratch_exp_pos_counts, scale_down, state->scratch_pos_int);
                            convertExponentialBucketsFromSlice(pt.negative().offset(), state->scratch_exp_neg_counts, scale_down, state->scratch_neg_int);
                            nh_count_int = checkedUInt64ToInt64(pt.count(), "count");
                            nh_sum = pt.has_sum() ? pt.sum() : 0.0;
                        }

                        state->emitHistogramRow(
                            prom_name,
                            state->scratch_dp_labels,
                            state->resource_ctx,
                            state->scope_ctx,
                            pt.time_unix_nano(),
                            static_cast<Int8>(scale),
                            eff_zero_threshold,
                            nh_sum,
                            nh_count_int,
                            nh_zero_count_int,
                            state->scratch_pos_int,
                            state->scratch_neg_int,
                            state->scratch_custom_values);
                        state->result.dropped_exemplars += pt.exemplars_size();
                        ++state->result.histograms;
                        ++state->result.accepted_data_points;
                    }
                    break;
                }

                case otlp_metrics::Metric::kSummary:
                {
                    const auto & summary = metric.summary();
                    if (summary.data_points().empty())
                        break;

                    const std::string_view prom_name
                        = state->getTranslatedMetricName(metric.name(), metric.unit(), OTLPMetricKind::Summary, settings);
                    state->addMetadata(prom_name, "summary", unit_meta, metric.description());

                    const String sum_name = String(prom_name) + "_sum";
                    const String count_name = String(prom_name) + "_count";

                    for (const auto & pt : summary.data_points())
                    {
                        track_ts(pt.time_unix_nano());
                        const bool stale = (pt.flags() & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0;
                        state->collectPbAttributes(pt.attributes(), state->scratch_raw_attrs, /*include_empty_keys=*/ false);
                        state->resolveRawAttributes(state->scratch_raw_attrs, state->scratch_dp_labels, settings);

                        state->emitFloatRow(
                            sum_name,
                            state->scratch_dp_labels,
                            state->resource_ctx,
                            state->scope_ctx,
                            std::nullopt,
                            pt.time_unix_nano(),
                            stale ? staleNaN() : pt.sum());
                        state->emitFloatRow(
                            count_name,
                            state->scratch_dp_labels,
                            state->resource_ctx,
                            state->scope_ctx,
                            std::nullopt,
                            pt.time_unix_nano(),
                            stale ? staleNaN() : static_cast<Float64>(pt.count()));

                        char q_buf[512];
                        for (const auto & qv : pt.quantile_values())
                        {
                            const std::string_view q_val = formatPrometheusFloatToBuffer(qv.quantile(), q_buf, sizeof(q_buf));
                            state->emitFloatRow(
                                prom_name,
                                state->scratch_dp_labels,
                                state->resource_ctx,
                                state->scope_ctx,
                                LabelView{"quantile", q_val},
                                pt.time_unix_nano(),
                                stale ? staleNaN() : qv.value());
                        }
                        ++state->result.accepted_data_points;
                    }
                    break;
                }

                case otlp_metrics::Metric::DATA_NOT_SET:
                    break;
            }
        }
    }

    state->emitTargetInfoIfEnabled(min_ts_ns, max_ts_ns, settings);
}

OTLPMetricsWriteProtocol::WriteResult OTLPMetricsWriteProtocol::finish()
{
    const auto storage_id = time_series_storage->getStorageID();
    const auto & metadata = state->storage_metadata;

    const size_t num_series = state->num_series_rows;
    const size_t num_metadata = state->metadata_rows.size();
    const size_t num_rows = num_series + num_metadata;

    Block block;

    if (num_series > 0)
    {
        if (num_metadata > 0)
        {
            state->metric_name_col->insertManyDefaults(num_metadata);
            const size_t final_tags_count = state->currentTagsCount();
            const size_t final_ts_count = state->currentTimestampsCount();
            state->tags_offsets_data->resize_fill(num_rows, final_tags_count);
            state->samples_offsets_data->resize_fill(num_rows, final_ts_count);
        }

        Columns tags_tuple_columns;
        tags_tuple_columns.push_back(std::move(state->tags_keys_col));
        tags_tuple_columns.push_back(std::move(state->tags_vals_col));
        auto tags_column = ColumnMap::create(
            ColumnArray::create(ColumnTuple::create(std::move(tags_tuple_columns)), std::move(state->tags_offsets_col)));

        Columns time_series_tuple_columns;
        time_series_tuple_columns.push_back(std::move(state->timestamps_col));
        time_series_tuple_columns.push_back(std::move(state->values_col));
        auto time_series_column = ColumnArray::create(
            ColumnTuple::create(std::move(time_series_tuple_columns)), std::move(state->samples_offsets_col));

        block.insert(ColumnWithTypeAndName{std::move(state->metric_name_col), state->metric_name_type, TimeSeriesColumnNames::MetricName});
        block.insert(ColumnWithTypeAndName{std::move(tags_column), state->tags_type, TimeSeriesColumnNames::Tags});
        block.insert(ColumnWithTypeAndName{std::move(time_series_column), state->samples_type, state->samples_column_name});

        if (state->hist_initialized)
        {
            namespace Registry = TimeSeriesHistogramsColumns;
            if (num_metadata > 0)
                state->hist_offsets_data->resize_fill(num_rows, state->hist_view->size());

            MutableColumns elements(Registry::getPayloadElements().size() + 1);
            elements[Registry::getTimestampPosition()] = std::move(state->hist_timestamps_col);
            for (const auto col_kind : Registry::getPayloadElements())
                elements[Registry::getTuplePosition(col_kind)] = std::move(state->hist_payload[static_cast<size_t>(col_kind)]);

            block.insert(ColumnWithTypeAndName{
                ColumnArray::create(ColumnTuple::create(std::move(elements)), std::move(state->hist_offsets_col)),
                Registry::makeHistogramsArrayType(state->hist_timestamp_type),
                TimeSeriesColumnNames::Histograms});
        }
    }

    if (num_metadata > 0)
    {
        const auto metric_family_type = metadata->columns.get(TimeSeriesColumnNames::MetricFamily).type;
        const auto type_type = metadata->columns.get(TimeSeriesColumnNames::Type).type;
        const auto unit_type = metadata->columns.get(TimeSeriesColumnNames::Unit).type;
        const auto help_type = metadata->columns.get(TimeSeriesColumnNames::Help).type;

        auto metric_family_column = metric_family_type->createColumn();
        auto type_column = type_type->createColumn();
        auto unit_column = unit_type->createColumn();
        auto help_column = help_type->createColumn();
        metric_family_column->reserve(num_rows);
        type_column->reserve(num_rows);
        unit_column->reserve(num_rows);
        help_column->reserve(num_rows);

        metric_family_column->insertManyDefaults(num_series);
        type_column->insertManyDefaults(num_series);
        unit_column->insertManyDefaults(num_series);
        help_column->insertManyDefaults(num_series);

        for (const auto & row : state->metadata_rows)
        {
            metric_family_column->insertData(row.metric_family.data(), row.metric_family.size());
            type_column->insertData(row.type.data(), row.type.size());
            unit_column->insertData(row.unit.data(), row.unit.size());
            help_column->insertData(row.help.data(), row.help.size());
        }

        Block meta_block;
        meta_block.insert(ColumnWithTypeAndName{std::move(metric_family_column), metric_family_type, TimeSeriesColumnNames::MetricFamily});
        meta_block.insert(ColumnWithTypeAndName{std::move(type_column), type_type, TimeSeriesColumnNames::Type});
        meta_block.insert(ColumnWithTypeAndName{std::move(unit_column), unit_type, TimeSeriesColumnNames::Unit});
        meta_block.insert(ColumnWithTypeAndName{std::move(help_column), help_type, TimeSeriesColumnNames::Help});
        appendBlock(block, std::move(meta_block));
    }

    const WriteResult result = state->result;
    insertTimeSeriesBlock(
        std::move(block),
        *time_series_storage,
        getContext(),
        [dropped_exemplars = result.dropped_exemplars,
         histograms = result.histograms,
         dropped_histograms = result.dropped_histograms,
         rejected = result.rejected_data_points]
        {
            if (dropped_exemplars)
                ProfileEvents::increment(ProfileEvents::OTLPMetricsWriteDroppedExemplars, dropped_exemplars);
            if (histograms)
                ProfileEvents::increment(ProfileEvents::OTLPMetricsWriteHistograms, histograms);
            if (dropped_histograms)
                ProfileEvents::increment(ProfileEvents::OTLPMetricsWriteDroppedHistograms, dropped_histograms);
            if (rejected)
                ProfileEvents::increment(ProfileEvents::OTLPMetricsWriteRejectedDataPoints, rejected);
        });

    LOG_TRACE(
        log,
        "{}: OTLP metrics written: {} series, {} metadata, {} accepted data points, {} rejected data points, {} exemplars dropped",
        storage_id.getNameForLogs(),
        num_series,
        num_metadata,
        result.accepted_data_points,
        result.rejected_data_points,
        result.dropped_exemplars);

    return result;
}

}

#endif
