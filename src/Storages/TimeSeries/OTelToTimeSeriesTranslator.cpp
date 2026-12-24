#include <Storages/TimeSeries/OTelToTimeSeriesTranslator.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Base64.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <fmt/format.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>


namespace ProfileEvents
{
    extern const Event OTAPDroppedDeltaDataPoints;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCORRECT_DATA;
}

namespace
{
    constexpr UInt32 OTEL_DATA_POINT_FLAG_NO_RECORDED_VALUE = 1U;
    constexpr Int8 PROMETHEUS_EXP_SCHEMA_MIN = -4;
    constexpr Int8 PROMETHEUS_EXP_SCHEMA_MAX = 8;
    constexpr Int8 PROMETHEUS_NHCB_SCHEMA = -53;
    constexpr size_t MAX_DENSE_CSR_BUCKETS = 1U << 20;

    bool isPrometheusIdentifierStart(char c)
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == ':';
    }

    bool isPrometheusIdentifierChar(char c)
    {
        return isPrometheusIdentifierStart(c) || (c >= '0' && c <= '9');
    }

    bool isPrometheusLabelStart(char c)
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    bool isPrometheusLabelChar(char c)
    {
        return isPrometheusLabelStart(c) || (c >= '0' && c <= '9');
    }

    String escapeUnderscoresMetric(std::string_view name)
    {
        if (name.empty())
            return {};
        String out;
        out.reserve(name.size() + 1);
        for (size_t i = 0; i < name.size(); ++i)
        {
            const char c = name[i];
            if (i == 0 && !isPrometheusIdentifierStart(c))
            {
                if (c >= '0' && c <= '9')
                {
                    out.push_back('_');
                    out.push_back(c);
                }
                else
                {
                    out.push_back('_');
                }
            }
            else if (isPrometheusIdentifierChar(c))
            {
                out.push_back(c);
            }
            else
            {
                out.push_back('_');
            }
        }
        return out;
    }

    String escapeUnderscoresLabel(std::string_view name)
    {
        if (name.empty())
            return {};
        String out;
        out.reserve(name.size() + 4);
        if (name[0] >= '0' && name[0] <= '9')
            out.append("key_");
        for (size_t i = 0; i < name.size(); ++i)
        {
            const char c = name[i];
            if ((i == 0 && out.empty()) ? isPrometheusLabelStart(c) : isPrometheusLabelChar(c))
                out.push_back(c);
            else
                out.push_back('_');
        }
        return out;
    }

    std::string_view mapUnitSuffix(std::string_view unit)
    {
        if (unit.empty() || unit == "1" || (unit.starts_with('{') && unit.ends_with('}')))
            return {};
        if (unit == "s")
            return "seconds";
        if (unit == "ms")
            return "milliseconds";
        if (unit == "us")
            return "microseconds";
        if (unit == "ns")
            return "nanoseconds";
        if (unit == "By")
            return "bytes";
        if (unit == "bit")
            return "bits";
        if (unit == "%")
            return "percent";
        if (unit == "Hz")
            return "hertz";
        return {};
    }

    std::string_view otelMetricTypeToPrometheusType(OTAPMetricType type, bool is_monotonic)
    {
        switch (type)
        {
            case OTAPMetricType::Gauge: return "gauge";
            case OTAPMetricType::Sum: return is_monotonic ? "counter" : "gauge";
            case OTAPMetricType::Histogram:
            case OTAPMetricType::ExponentialHistogram: return "histogram";
            case OTAPMetricType::Summary: return "summary";
            default: return "unknown";
        }
    }

    Float64 staleNaN()
    {
        return std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS);
    }

    String formatFloatTag(Float64 val)
    {
        if (std::isinf(val))
            return val > 0 ? "+Inf" : "-Inf";
        if (std::isnan(val))
            return "NaN";
        return fmt::format("{}", val);
    }

    struct HistogramPair
    {
        Int32 index = 0;
        Int64 count = 0;
    };

    void appendExpHistogramSide(
        Int32 otel_offset,
        const OTAPListPrimitiveView<UInt64> & counts_list,
        size_t row,
        Int32 scale_shift,
        VectorWithMemoryTracking<HistogramPair> & out_pairs,
        Int64 & running_bucket_total)
    {
        auto [begin, end] = counts_list.rangeAt(row);
        if (begin >= end)
            return;

        if (scale_shift == 0)
        {
            out_pairs.reserve(end - begin);
            for (size_t i = begin; i < end; ++i)
            {
                const UInt64 raw = counts_list.valueAtIndex(i);
                if (raw > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram bucket count overflows Int64");
                const Int64 cnt = static_cast<Int64>(raw);
                const Int64 prom_index = static_cast<Int64>(otel_offset) + static_cast<Int64>(i - begin) + 1;
                if (prom_index < std::numeric_limits<Int32>::min() || prom_index > std::numeric_limits<Int32>::max())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram bucket index overflows Int32");
                out_pairs.push_back(HistogramPair{.index = static_cast<Int32>(prom_index), .count = cnt});
                if (__builtin_add_overflow(running_bucket_total, cnt, &running_bucket_total))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram total count overflows Int64");
            }
            return;
        }

        for (size_t i = begin; i < end; ++i)
        {
            const UInt64 raw = counts_list.valueAtIndex(i);
            if (raw > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram bucket count overflows Int64");
            const Int64 cnt = static_cast<Int64>(raw);
            const Int64 otel_idx = static_cast<Int64>(otel_offset) + static_cast<Int64>(i - begin);
            const Int64 downscaled_otel_idx = otel_idx >= 0
                ? (otel_idx >> scale_shift)
                : -(((-otel_idx) + (1LL << scale_shift) - 1) >> scale_shift);
            const Int64 prom_index = downscaled_otel_idx + 1;
            if (prom_index < std::numeric_limits<Int32>::min() || prom_index > std::numeric_limits<Int32>::max())
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP downscaled exponential histogram bucket index overflows Int32");

            if (!out_pairs.empty() && out_pairs.back().index == static_cast<Int32>(prom_index))
            {
                if (__builtin_add_overflow(out_pairs.back().count, cnt, &out_pairs.back().count))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP downscaled histogram bucket overflows Int64");
            }
            else
            {
                out_pairs.push_back(HistogramPair{.index = static_cast<Int32>(prom_index), .count = cnt});
            }

            if (__builtin_add_overflow(running_bucket_total, cnt, &running_bucket_total))
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP downscaled histogram total count overflows Int64");
        }
    }

    struct HistogramColumnBuilder
    {
        MutableColumnPtr timestamps;
        TimeSeriesHistogramsColumnsMutableView::Columns payload;
        TimeSeriesHistogramsColumnsMutableView view;
        ColumnInt32::Container & pos_int_idx;
        ColumnInt64::Container & pos_int_cnt;
        ColumnArray::Offsets & pos_int_off;
        ColumnInt32::Container & neg_int_idx;
        ColumnInt64::Container & neg_int_cnt;
        ColumnArray::Offsets & neg_int_off;
        ColumnArray::Offsets & pos_flt_off;
        ColumnArray::Offsets & neg_flt_off;
        ColumnFloat64::Container & custom_vals;
        ColumnArray::Offsets & custom_off;
        ColumnArray::ColumnOffsets::MutablePtr outer_offsets;
        size_t num_histograms = 0;

        explicit HistogramColumnBuilder(const DataTypePtr & timestamp_type, size_t reserve_rows)
            : timestamps(timestamp_type->createColumn())
            , payload(TimeSeriesHistogramsColumnsMutableView::createPayloadColumns())
            , view(*timestamps, payload)
            , pos_int_idx(assert_cast<ColumnInt32 &>(assert_cast<ColumnTuple &>(view.positive_int.getData()).getColumn(TimeSeriesHistogramsColumns::getPairIndexPosition())).getData())
            , pos_int_cnt(assert_cast<ColumnInt64 &>(assert_cast<ColumnTuple &>(view.positive_int.getData()).getColumn(TimeSeriesHistogramsColumns::getPairCountPosition())).getData())
            , pos_int_off(view.positive_int.getOffsets())
            , neg_int_idx(assert_cast<ColumnInt32 &>(assert_cast<ColumnTuple &>(view.negative_int.getData()).getColumn(TimeSeriesHistogramsColumns::getPairIndexPosition())).getData())
            , neg_int_cnt(assert_cast<ColumnInt64 &>(assert_cast<ColumnTuple &>(view.negative_int.getData()).getColumn(TimeSeriesHistogramsColumns::getPairCountPosition())).getData())
            , neg_int_off(view.negative_int.getOffsets())
            , pos_flt_off(view.positive_float.getOffsets())
            , neg_flt_off(view.negative_float.getOffsets())
            , custom_vals(assert_cast<ColumnFloat64 &>(view.custom_values.getData()).getData())
            , custom_off(view.custom_values.getOffsets())
            , outer_offsets(ColumnArray::ColumnOffsets::create())
        {
            outer_offsets->reserve(reserve_rows);
        }

        void appendEmptyRow()
        {
            outer_offsets->insert(num_histograms);
        }

        void appendHistogram(
            Int64 scaled_ts,
            bool is_dt64,
            Int8 schema,
            Float64 zero_threshold,
            Float64 sum,
            Int64 count_int,
            Int64 zero_count_int,
            std::span<const HistogramPair> pos_pairs,
            std::span<const HistogramPair> neg_pairs,
            std::span<const Float64> custom_bounds)
        {
            if (is_dt64)
                assert_cast<ColumnDecimal<DateTime64> &>(*timestamps).insertValue(DateTime64(scaled_ts));
            else
                assert_cast<ColumnUInt32 &>(*timestamps).insertValue(static_cast<UInt32>(std::clamp<Int64>(scaled_ts, 0, std::numeric_limits<UInt32>::max())));

            view.is_float.insertValue(0);
            view.counter_reset_hint.insertValue(static_cast<Int8>(TimeSeriesHistogramCounterResetHint::Unknown));
            view.schema.insertValue(schema);
            view.zero_threshold.insertValue(zero_threshold);
            view.sum.insertValue(sum);
            view.count_int.insertValue(count_int);
            view.zero_count_int.insertValue(zero_count_int);
            view.count_float.insertValue(0.0);
            view.zero_count_float.insertValue(0.0);

            for (const auto & p : pos_pairs)
            {
                pos_int_idx.push_back(p.index);
                pos_int_cnt.push_back(p.count);
            }
            pos_int_off.push_back(pos_int_idx.size());

            for (const auto & p : neg_pairs)
            {
                neg_int_idx.push_back(p.index);
                neg_int_cnt.push_back(p.count);
            }
            neg_int_off.push_back(neg_int_idx.size());

            pos_flt_off.push_back(pos_flt_off.empty() ? 0 : pos_flt_off.back());
            neg_flt_off.push_back(neg_flt_off.empty() ? 0 : neg_flt_off.back());

            for (Float64 b : custom_bounds)
                custom_vals.push_back(b);
            custom_off.push_back(custom_vals.size());

            ++num_histograms;
            outer_offsets->insert(num_histograms);
        }

        ColumnPtr finish()
        {
            MutableColumns tuple_cols;
            tuple_cols.reserve(1 + payload.size());
            tuple_cols.push_back(std::move(timestamps));
            for (auto & col : payload)
                tuple_cols.push_back(std::move(col));
            return ColumnArray::create(ColumnTuple::create(std::move(tuple_cols)), std::move(outer_offsets));
        }
    };
}

OTelToTimeSeriesConfig OTelToTimeSeriesConfig::fromConfiguration(
    const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    OTelToTimeSeriesConfig res;
    if (!config.has(prefix))
        return res;

    const String strategy = config.getString(prefix + ".translation_strategy", "UnderscoreEscapingWithSuffixes");
    if (strategy == "UnderscoreEscapingWithSuffixes")
        res.translation_strategy = OTelTranslationStrategy::UnderscoreEscapingWithSuffixes;
    else if (strategy == "UnderscoreEscapingWithoutSuffixes")
        res.translation_strategy = OTelTranslationStrategy::UnderscoreEscapingWithoutSuffixes;
    else if (strategy == "NoUTF8EscapingWithSuffixes")
        res.translation_strategy = OTelTranslationStrategy::NoUTF8EscapingWithSuffixes;
    else if (strategy == "NoTranslation")
        res.translation_strategy = OTelTranslationStrategy::NoTranslation;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown OTAP translation_strategy '{}'", strategy);

    const String hist_mode = config.getString(prefix + ".explicit_histogram_mode", "native_custom_buckets");
    if (hist_mode == "native_custom_buckets" || hist_mode == "nhcb")
        res.explicit_histogram_mode = OTelExplicitHistogramMode::NativeCustomBuckets;
    else if (hist_mode == "classic" || hist_mode == "classic_buckets")
        res.explicit_histogram_mode = OTelExplicitHistogramMode::ClassicBuckets;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown OTAP explicit_histogram_mode '{}'", hist_mode);

    res.reject_delta_temporality = config.getBool(prefix + ".reject_delta_temporality", false);
    res.promote_all_resource_attributes = config.getBool(prefix + ".promote_all_resource_attributes", false);
    res.keep_identifying_resource_attributes = config.getBool(prefix + ".keep_identifying_resource_attributes", true);
    res.emit_target_info = config.getBool(prefix + ".emit_target_info", true);
    res.promote_scope_metadata = config.getBool(prefix + ".promote_scope_metadata", false);

    auto load_set = [&](const String & key, UnorderedSetWithMemoryTracking<String> & dst)
    {
        if (!config.has(key))
            return;
        Poco::Util::AbstractConfiguration::Keys subkeys;
        config.keys(key, subkeys);
        for (const auto & sub : subkeys)
            dst.insert(config.getString(key + "." + sub));
    };
    load_set(prefix + ".promote_resource_attributes", res.promote_resource_attributes);
    load_set(prefix + ".ignore_resource_attributes", res.ignore_resource_attributes);
    return res;
}

OTelToTimeSeriesTranslator::OTelToTimeSeriesTranslator(OTelToTimeSeriesConfig config_)
    : config(std::move(config_))
{
}

String OTelToTimeSeriesTranslator::formatMetricName(
    std::string_view raw_name, OTAPMetricType metric_type, std::string_view unit, bool is_monotonic) const
{
    if (config.translation_strategy == OTelTranslationStrategy::NoTranslation)
        return String(raw_name);

    String name = (config.translation_strategy == OTelTranslationStrategy::NoUTF8EscapingWithSuffixes)
        ? String(raw_name)
        : escapeUnderscoresMetric(raw_name);

    if (config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithoutSuffixes)
        return name;

    const std::string_view unit_suffix = mapUnitSuffix(unit);
    if (!unit_suffix.empty() && !name.ends_with(unit_suffix))
    {
        if (!name.empty() && name.back() != '_')
            name.push_back('_');
        name.append(unit_suffix);
    }

    if (metric_type == OTAPMetricType::Sum && is_monotonic && !name.ends_with("_total"))
        name.append("_total");

    return name;
}

String OTelToTimeSeriesTranslator::formatLabelName(std::string_view raw_name) const
{
    if (config.translation_strategy == OTelTranslationStrategy::NoTranslation
        || config.translation_strategy == OTelTranslationStrategy::NoUTF8EscapingWithSuffixes)
        return String(raw_name);
    return escapeUnderscoresLabel(raw_name);
}

String OTelToTimeSeriesTranslator::formatAttributeValue(const OTAPAttributesTableView & attrs, size_t row)
{
    const auto type = static_cast<OTAPAttributeValueType>(attrs.types.valueAt(row));
    switch (type)
    {
        case OTAPAttributeValueType::Empty:
            return {};
        case OTAPAttributeValueType::Str:
            return String(attrs.str_values.stringAt(row));
        case OTAPAttributeValueType::Int:
            return attrs.int_values.isNull(row) ? String{} : std::to_string(attrs.int_values.valueAt(row));
        case OTAPAttributeValueType::Double:
            return attrs.double_values.isNull(row) ? String{} : formatFloatTag(attrs.double_values.valueAt(row));
        case OTAPAttributeValueType::Bool:
            return attrs.bool_values.isNull(row) ? String{} : (attrs.bool_values.valueAt(row) ? "true" : "false");
        case OTAPAttributeValueType::Map:
        case OTAPAttributeValueType::Slice:
            return row < attrs.cbor_json_values.size() ? attrs.cbor_json_values[row] : String{};
        case OTAPAttributeValueType::Bytes:
        {
            const std::string_view raw = attrs.bytes_values.stringAt(row);
            return raw.empty() ? String{} : base64Encode(String(raw));
        }
    }
    return {};
}

Int64 OTelToTimeSeriesTranslator::scaleNanosecondsToTimestamp(Int64 time_unix_nano, UInt32 scale)
{
    if (scale == 9)
        return time_unix_nano;
    if (scale < 9)
    {
        const Int64 divisor = DecimalUtils::scaleMultiplier<Int64>(9 - scale);
        return time_unix_nano / divisor;
    }
    const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(scale - 9);
    Int64 res = 0;
    if (__builtin_mul_overflow(time_unix_nano, multiplier, &res))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Timestamp {} ns overflows DateTime64({})", time_unix_nano, scale);
    return res;
}

void OTelToTimeSeriesTranslator::refreshKeyDictCache(const OTAPStringColumnView & col)
{
    if (!col.isDictionary())
        return;
    if (key_dict_cache.generation != col.dict_generation)
    {
        key_dict_cache.escaped.clear();
        key_dict_cache.generation = col.dict_generation;
    }
    if (key_dict_cache.escaped.size() >= col.dict_size)
        return;

    const size_t old_size = key_dict_cache.escaped.size();
    key_dict_cache.escaped.resize(col.dict_size);
    for (size_t i = old_size; i < col.dict_size; ++i)
        key_dict_cache.escaped[i] = formatLabelName(col.dictEntry(static_cast<UInt32>(i)));
}

OTelToTimeSeriesTranslator::AttrCSR OTelToTimeSeriesTranslator::buildAttrCSR(const OTAPAttributesTableView & attrs)
{
    AttrCSR csr;
    csr_rows.clear();
    csr_offsets.clear();
    if (attrs.empty())
        return csr;

    refreshKeyDictCache(attrs.keys);

    UInt32 max_pid = 0;
    for (size_t r = 0; r < attrs.num_rows; ++r)
        max_pid = std::max(max_pid, attrs.parent_ids[r]);

    const size_t dense_cap = std::min<size_t>(MAX_DENSE_CSR_BUCKETS, attrs.num_rows * 4 + 1024);
    if (static_cast<size_t>(max_pid) < dense_cap)
    {
        const size_t num_buckets = static_cast<size_t>(max_pid) + 1;
        csr.uses_sparse_map = false;
        csr.dense_limit = num_buckets;

        csr_counts.assign(num_buckets, UInt32{0});
        for (size_t r = 0; r < attrs.num_rows; ++r)
            ++csr_counts[attrs.parent_ids[r]];

        csr_offsets.resize(num_buckets + 1);
        UInt32 sum = 0;
        for (size_t b = 0; b < num_buckets; ++b)
        {
            csr_offsets[b] = sum;
            sum += csr_counts[b];
            csr_counts[b] = csr_offsets[b];
        }
        csr_offsets[num_buckets] = sum;

        csr_rows.resize(attrs.num_rows);
        for (size_t r = 0; r < attrs.num_rows; ++r)
            csr_rows[csr_counts[attrs.parent_ids[r]]++] = static_cast<UInt32>(r);
        return csr;
    }

    csr.uses_sparse_map = true;
    sparse_id_remap.clear();
    csr_counts.clear();
    for (size_t r = 0; r < attrs.num_rows; ++r)
    {
        const UInt32 pid = attrs.parent_ids[r];
        auto [it, inserted] = sparse_id_remap.try_emplace(pid, static_cast<UInt32>(csr_counts.size()));
        if (inserted)
            csr_counts.push_back(1);
        else
            ++csr_counts[it->second];
    }

    const size_t num_buckets = csr_counts.size();
    csr_offsets.resize(num_buckets + 1);
    UInt32 sum = 0;
    for (size_t b = 0; b < num_buckets; ++b)
    {
        csr_offsets[b] = sum;
        sum += csr_counts[b];
        csr_counts[b] = csr_offsets[b];
    }
    csr_offsets[num_buckets] = sum;

    csr_rows.resize(attrs.num_rows);
    for (size_t r = 0; r < attrs.num_rows; ++r)
    {
        const UInt32 slot = sparse_id_remap[attrs.parent_ids[r]];
        csr_rows[csr_counts[slot]++] = static_cast<UInt32>(r);
    }
    return csr;
}

std::pair<UInt32, UInt32> OTelToTimeSeriesTranslator::lookupAttrRange(const AttrCSR & csr, UInt32 parent_id) const
{
    if (csr_offsets.empty())
        return {0, 0};
    if (!csr.uses_sparse_map)
    {
        if (parent_id >= csr.dense_limit)
            return {0, 0};
        return {csr_offsets[parent_id], csr_offsets[parent_id + 1]};
    }
    auto it = sparse_id_remap.find(parent_id);
    if (it == sparse_id_remap.end())
        return {0, 0};
    return {csr_offsets[it->second], csr_offsets[it->second + 1]};
}

Block OTelToTimeSeriesTranslator::translateToBlock(
    const OTAPColumnarMetricsBatch & batch,
    const StorageTimeSeries & storage,
    const StorageInMemoryMetadata & metadata)
{
    if (batch.metrics.empty())
        return {};

    const UInt64 version = storage.getVersion();
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(version);
    const bool store_histograms = storage.getStorageSettings()->hasHistogramsInSamples();

    const auto metric_name_type = metadata.columns.get(TimeSeriesColumnNames::MetricName).type;
    const auto tags_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(metadata.columns.get(TimeSeriesColumnNames::Tags).type);
    if (!tags_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);

    const auto samples_type = typeid_cast<boost::intrusive_ptr<const DataTypeArray>>(metadata.columns.get(samples_column_name).type);
    if (!samples_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have an Array type", samples_column_name);

    auto [timestamp_type, value_type] = splitTimeSeriesType(samples_type);
    const bool is_dt64 = isDateTime64(timestamp_type);
    const UInt32 ts_scale = is_dt64 ? tryGetDecimalScale(*timestamp_type).value_or(3) : 0;

    struct OwnedTag
    {
        String key;
        String value;
    };

    struct PrebuiltResource
    {
        VectorWithMemoryTracking<OwnedTag> promoted_tags;
        VectorWithMemoryTracking<OwnedTag> target_info_tags;
        bool has_target_info = false;
    };

    UnorderedMapWithMemoryTracking<UInt16, PrebuiltResource> resources_by_id;
    if (!batch.resource_attrs.empty())
    {
        UnorderedMapWithMemoryTracking<UInt16, VectorWithMemoryTracking<size_t>> res_rows;
        for (size_t r = 0; r < batch.resource_attrs.num_rows; ++r)
            res_rows[static_cast<UInt16>(batch.resource_attrs.parent_ids[r])].push_back(r);

        for (const auto & [res_id, rows] : res_rows)
        {
            PrebuiltResource & res = resources_by_id[res_id];
            String service_name;
            String service_namespace;
            String service_instance_id;

            for (size_t r : rows)
            {
                const std::string_view raw_k = batch.resource_attrs.keys.stringAt(r);
                const String val = formatAttributeValue(batch.resource_attrs, r);
                if (raw_k.empty() || val.empty())
                    continue;

                if (raw_k == "service.name")
                    service_name = val;
                else if (raw_k == "service.namespace")
                    service_namespace = val;
                else if (raw_k == "service.instance.id")
                    service_instance_id = val;

                String escaped_k = formatLabelName(raw_k);
                if (escaped_k.empty())
                    continue;
                res.target_info_tags.push_back(OwnedTag{escaped_k, val});

                const String raw_k_str(raw_k);
                const bool ignored = config.ignore_resource_attributes.contains(raw_k_str);
                const bool promoted = !ignored
                    && (config.promote_all_resource_attributes || config.promote_resource_attributes.contains(raw_k_str));
                if (promoted)
                    res.promoted_tags.push_back(OwnedTag{std::move(escaped_k), val});
            }

            if (config.keep_identifying_resource_attributes)
            {
                String job;
                if (!service_namespace.empty() && !service_name.empty())
                    job = service_namespace + "/" + service_name;
                else if (!service_name.empty())
                    job = service_name;
                else if (!service_namespace.empty())
                    job = service_namespace;

                if (!job.empty())
                {
                    res.promoted_tags.push_back(OwnedTag{"job", job});
                    res.target_info_tags.push_back(OwnedTag{"job", std::move(job)});
                }
                if (!service_instance_id.empty())
                {
                    res.promoted_tags.push_back(OwnedTag{"instance", service_instance_id});
                    res.target_info_tags.push_back(OwnedTag{"instance", std::move(service_instance_id)});
                }
            }

            res.has_target_info = config.emit_target_info && !res.target_info_tags.empty();
        }
    }

    UnorderedMapWithMemoryTracking<UInt16, VectorWithMemoryTracking<OwnedTag>> scopes_by_id;
    if (config.promote_scope_metadata && !batch.scope_attrs.empty())
    {
        for (size_t r = 0; r < batch.scope_attrs.num_rows; ++r)
        {
            const UInt16 pid = static_cast<UInt16>(batch.scope_attrs.parent_ids[r]);
            String escaped_k = formatLabelName(batch.scope_attrs.keys.stringAt(r));
            String val = formatAttributeValue(batch.scope_attrs, r);
            if (escaped_k.empty() || val.empty())
                continue;
            scopes_by_id[pid].push_back(OwnedTag{std::move(escaped_k), std::move(val)});
        }
    }

    struct MetricFamilyRow
    {
        String metric_family;
        String type;
        String unit;
        String help;
    };
    VectorWithMemoryTracking<MetricFamilyRow> new_metric_families;

    struct MetricInfo
    {
        OTAPMetricType type = OTAPMetricType::Empty;
        OTAPAggregationTemporality temporality = OTAPAggregationTemporality::Unspecified;
        bool is_monotonic = false;
        String base_name;
        bool has_resource = false;
        UInt16 resource_id = 0;
        VectorWithMemoryTracking<OwnedTag> scope_meta_tags;
    };

    UnorderedMapWithMemoryTracking<UInt16, MetricInfo> metrics_by_id;
    metrics_by_id.reserve(batch.metrics.num_rows);

    for (size_t r = 0; r < batch.metrics.num_rows; ++r)
    {
        const UInt16 metric_id = batch.metrics.ids[r];
        const auto mtype = static_cast<OTAPMetricType>(batch.metrics.metric_types.valueAt(r));
        const auto temp = batch.metrics.aggregation_temporalities.empty()
            ? OTAPAggregationTemporality::Cumulative
            : static_cast<OTAPAggregationTemporality>(batch.metrics.aggregation_temporalities.valueAt(r));
        const bool monotonic = !batch.metrics.is_monotonic.empty() && batch.metrics.is_monotonic.valueAt(r);
        const std::string_view raw_name = batch.metrics.names.stringAt(r);
        const std::string_view unit = batch.metrics.units.empty() ? std::string_view{} : batch.metrics.units.stringAt(r);
        const std::string_view desc = batch.metrics.descriptions.empty() ? std::string_view{} : batch.metrics.descriptions.stringAt(r);

        String formatted = formatMetricName(raw_name, mtype, unit, monotonic);
        if ((!unit.empty() || !desc.empty()) && !formatted.empty() && emitted_metric_families.insert(formatted).second)
        {
            new_metric_families.push_back(MetricFamilyRow{
                .metric_family = formatted,
                .type = String(otelMetricTypeToPrometheusType(mtype, monotonic)),
                .unit = String(unit),
                .help = String(desc),
            });
        }

        MetricInfo info;
        info.type = mtype;
        info.temporality = temp;
        info.is_monotonic = monotonic;
        info.base_name = std::move(formatted);
        if (r < batch.metrics.has_resource_id.size() && batch.metrics.has_resource_id[r])
        {
            info.has_resource = true;
            info.resource_id = batch.metrics.resource_ids[r];
        }
        if (config.promote_scope_metadata)
        {
            auto add_scope = [&](std::string_view k, std::string_view v)
            {
                if (!v.empty())
                    info.scope_meta_tags.push_back(OwnedTag{String(k), String(v)});
            };
            add_scope("otel_scope_name", batch.metrics.scope_names.stringAt(r));
            add_scope("otel_scope_version", batch.metrics.scope_versions.stringAt(r));
            add_scope("otel_scope_schema_url", batch.metrics.schema_urls.stringAt(r));
            if (r < batch.metrics.has_scope_id.size() && batch.metrics.has_scope_id[r])
            {
                if (auto it = scopes_by_id.find(batch.metrics.scope_ids[r]); it != scopes_by_id.end())
                {
                    for (const auto & st : it->second)
                        info.scope_meta_tags.push_back(st);
                }
            }
        }
        metrics_by_id.emplace(metric_id, std::move(info));
    }

    const size_t est_series_rows = batch.number_dps.num_rows
        + batch.exp_histogram_dps.num_rows
        + batch.histogram_dps.num_rows
        + batch.summary_dps.num_rows * 4
        + resources_by_id.size();

    auto col_metric_name = metric_name_type->createColumn();
    col_metric_name->reserve(est_series_rows + new_metric_families.size());

    auto col_tags_keys = tags_type->getKeyType()->createColumn();
    auto col_tags_vals = tags_type->getValueType()->createColumn();
    auto col_tags_offsets = ColumnArray::ColumnOffsets::create();
    col_tags_offsets->reserve(est_series_rows + new_metric_families.size());
    const size_t est_attrs = batch.number_dp_attrs.num_rows + batch.histogram_dp_attrs.num_rows
        + batch.exp_histogram_dp_attrs.num_rows + batch.summary_dp_attrs.num_rows;
    col_tags_keys->reserve(est_attrs + est_series_rows * 2);
    col_tags_vals->reserve(est_attrs + est_series_rows * 2);

    auto col_ts = timestamp_type->createColumn();
    auto col_val = value_type->createColumn();
    auto col_samples_offsets = ColumnArray::ColumnOffsets::create();
    col_ts->reserve(est_series_rows);
    col_val->reserve(est_series_rows);
    col_samples_offsets->reserve(est_series_rows + new_metric_families.size());

    auto * dt64_ts_col = typeid_cast<ColumnDecimal<DateTime64> *>(col_ts.get());
    auto * u32_ts_col = typeid_cast<ColumnUInt32 *>(col_ts.get());
    auto * f64_val_col = typeid_cast<ColumnFloat64 *>(col_val.get());

    const bool can_have_histograms = store_histograms
        && (!batch.exp_histogram_dps.empty()
            || (!batch.histogram_dps.empty() && config.explicit_histogram_mode == OTelExplicitHistogramMode::NativeCustomBuckets));
    std::optional<HistogramColumnBuilder> hist_builder;
    if (can_have_histograms)
        hist_builder.emplace(timestamp_type, est_series_rows + new_metric_families.size());

    size_t num_series_rows = 0;

    DequeWithMemoryTracking<String> temp_strings;
    VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>> scratch_tags;

    auto write_tags_for_row = [&](
        const MetricInfo & metric,
        const OTAPAttributesTableView & dp_attrs,
        std::pair<UInt32, UInt32> attr_range,
        std::optional<std::pair<std::string_view, std::string_view>> extra_tag)
    {
        const PrebuiltResource * res_ptr = nullptr;
        if (metric.has_resource)
        {
            if (auto it = resources_by_id.find(metric.resource_id); it != resources_by_id.end())
                res_ptr = &it->second;
        }

        const bool has_promoted = (res_ptr && !res_ptr->promoted_tags.empty()) || !metric.scope_meta_tags.empty();
        if (!has_promoted && !extra_tag)
        {
            const bool key_is_dict = dp_attrs.keys.isDictionary();
            const bool val_is_dict = dp_attrs.str_values.isDictionary();
            for (UInt32 idx = attr_range.first; idx < attr_range.second; ++idx)
            {
                const size_t r = csr_rows[idx];
                std::string_view key_sv;
                String escaped_key_buf;
                if (key_is_dict)
                {
                    const UInt32 kidx = dp_attrs.keys.dictIndexAt(r);
                    if (kidx >= key_dict_cache.escaped.size())
                        continue;
                    key_sv = key_dict_cache.escaped[kidx];
                }
                else
                {
                    escaped_key_buf = formatLabelName(dp_attrs.keys.stringAt(r));
                    key_sv = escaped_key_buf;
                }
                if (key_sv.empty())
                    continue;

                std::string_view val_sv;
                String formatted_val_buf;
                const auto atype = static_cast<OTAPAttributeValueType>(dp_attrs.types.valueAt(r));
                if (atype == OTAPAttributeValueType::Str)
                {
                    val_sv = val_is_dict
                        ? dp_attrs.str_values.dictEntry(dp_attrs.str_values.dictIndexAt(r))
                        : dp_attrs.str_values.stringAt(r);
                }
                else
                {
                    formatted_val_buf = formatAttributeValue(dp_attrs, r);
                    val_sv = formatted_val_buf;
                }
                if (val_sv.empty())
                    continue;

                col_tags_keys->insertData(key_sv.data(), key_sv.size());
                col_tags_vals->insertData(val_sv.data(), val_sv.size());
            }
            col_tags_offsets->insert(col_tags_keys->size());
            return;
        }

        temp_strings.clear();
        scratch_tags.clear();
        if (res_ptr)
        {
            for (const auto & t : res_ptr->promoted_tags)
                scratch_tags.emplace_back(t.key, t.value);
        }
        for (const auto & t : metric.scope_meta_tags)
            scratch_tags.emplace_back(t.key, t.value);

        const bool key_is_dict = dp_attrs.keys.isDictionary();
        const bool val_is_dict = dp_attrs.str_values.isDictionary();
        for (UInt32 idx = attr_range.first; idx < attr_range.second; ++idx)
        {
            const size_t r = csr_rows[idx];
            std::string_view key_sv;
            if (key_is_dict)
            {
                const UInt32 kidx = dp_attrs.keys.dictIndexAt(r);
                if (kidx >= key_dict_cache.escaped.size())
                    continue;
                key_sv = key_dict_cache.escaped[kidx];
            }
            else
            {
                temp_strings.push_back(formatLabelName(dp_attrs.keys.stringAt(r)));
                key_sv = temp_strings.back();
            }
            if (key_sv.empty())
                continue;

            std::string_view val_sv;
            const auto atype = static_cast<OTAPAttributeValueType>(dp_attrs.types.valueAt(r));
            if (atype == OTAPAttributeValueType::Str)
            {
                val_sv = val_is_dict
                    ? dp_attrs.str_values.dictEntry(dp_attrs.str_values.dictIndexAt(r))
                    : dp_attrs.str_values.stringAt(r);
            }
            else
            {
                temp_strings.push_back(formatAttributeValue(dp_attrs, r));
                val_sv = temp_strings.back();
            }
            if (val_sv.empty())
                continue;

            scratch_tags.emplace_back(key_sv, val_sv);
        }
        if (extra_tag && !extra_tag->second.empty())
            scratch_tags.emplace_back(extra_tag->first, extra_tag->second);

        /// Deduplicate colliding keys with last-write-wins (data-point attrs override promoted resource attrs).
        for (size_t i = 0; i < scratch_tags.size(); ++i)
        {
            bool overwritten = false;
            for (size_t j = i + 1; j < scratch_tags.size(); ++j)
            {
                if (scratch_tags[j].first == scratch_tags[i].first)
                {
                    overwritten = true;
                    break;
                }
            }
            if (!overwritten)
            {
                col_tags_keys->insertData(scratch_tags[i].first.data(), scratch_tags[i].first.size());
                col_tags_vals->insertData(scratch_tags[i].second.data(), scratch_tags[i].second.size());
            }
        }
        col_tags_offsets->insert(col_tags_keys->size());
    };

    auto push_float_row = [&](
        const MetricInfo & metric,
        std::string_view metric_name,
        const OTAPAttributesTableView & dp_attrs,
        std::pair<UInt32, UInt32> attr_range,
        std::optional<std::pair<std::string_view, std::string_view>> extra_tag,
        Int64 scaled_ts,
        Float64 val)
    {
        if (metric_name.empty())
            throw Exception(ErrorCodes::ILLEGAL_TIME_SERIES_TAGS, "OTAP metric name must not be empty");
        col_metric_name->insertData(metric_name.data(), metric_name.size());
        write_tags_for_row(metric, dp_attrs, attr_range, extra_tag);

        if (dt64_ts_col)
            dt64_ts_col->insertValue(DateTime64(scaled_ts));
        else if (u32_ts_col)
            u32_ts_col->insertValue(static_cast<UInt32>(std::clamp<Int64>(scaled_ts, 0, std::numeric_limits<UInt32>::max())));
        else
            col_ts->insert(scaled_ts);

        if (f64_val_col)
            f64_val_col->insertValue(val);
        else
            col_val->insert(val);

        col_samples_offsets->insert(col_ts->size());
        if (hist_builder)
            hist_builder->appendEmptyRow();
        ++num_series_rows;
    };

    UnorderedSetWithMemoryTracking<UInt16> emitted_target_info_resources;
    auto maybe_emit_target_info = [&](const MetricInfo & metric, Int64 scaled_ts)
    {
        if (!metric.has_resource || !emitted_target_info_resources.insert(metric.resource_id).second)
            return;
        auto it = resources_by_id.find(metric.resource_id);
        if (it == resources_by_id.end() || !it->second.has_target_info)
            return;

        static constexpr std::string_view TARGET_INFO = "target_info";
        col_metric_name->insertData(TARGET_INFO.data(), TARGET_INFO.size());
        const auto & ttags = it->second.target_info_tags;
        for (size_t i = 0; i < ttags.size(); ++i)
        {
            bool overwritten = false;
            for (size_t j = i + 1; j < ttags.size(); ++j)
            {
                if (ttags[j].key == ttags[i].key)
                {
                    overwritten = true;
                    break;
                }
            }
            if (!overwritten)
            {
                col_tags_keys->insertData(ttags[i].key.data(), ttags[i].key.size());
                col_tags_vals->insertData(ttags[i].value.data(), ttags[i].value.size());
            }
        }
        col_tags_offsets->insert(col_tags_keys->size());

        if (dt64_ts_col)
            dt64_ts_col->insertValue(DateTime64(scaled_ts));
        else if (u32_ts_col)
            u32_ts_col->insertValue(static_cast<UInt32>(std::clamp<Int64>(scaled_ts, 0, std::numeric_limits<UInt32>::max())));
        else
            col_ts->insert(scaled_ts);

        if (f64_val_col)
            f64_val_col->insertValue(1.0);
        else
            col_val->insert(1.0);

        col_samples_offsets->insert(col_ts->size());
        if (hist_builder)
            hist_builder->appendEmptyRow();
        ++num_series_rows;
    };

    auto check_temporality = [&](const MetricInfo & metric) -> bool
    {
        if (metric.type == OTAPMetricType::Gauge || metric.type == OTAPMetricType::Summary)
            return true;
        if (metric.temporality == OTAPAggregationTemporality::Delta)
        {
            if (config.reject_delta_temporality)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Delta aggregation temporality is not supported for TimeSeries metric '{}'", metric.base_name);
            ProfileEvents::increment(ProfileEvents::OTAPDroppedDeltaDataPoints);
            return false;
        }
        return true;
    };

    /// 1. Number data points (Gauge & Sum).
    if (!batch.number_dps.empty())
    {
        const auto csr = buildAttrCSR(batch.number_dp_attrs);
        for (size_t r = 0; r < batch.number_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.number_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.number_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const auto attr_range = (r < batch.number_dps.has_id.size() && batch.number_dps.has_id[r])
                ? lookupAttrRange(csr, batch.number_dps.ids[r])
                : std::pair<UInt32, UInt32>{0, 0};

            const UInt32 flags = batch.number_dps.flags.empty() ? 0U : batch.number_dps.flags.valueAt(r);
            Float64 val = 0.0;
            if (flags & OTEL_DATA_POINT_FLAG_NO_RECORDED_VALUE)
                val = staleNaN();
            else if (!batch.number_dps.double_values.isNull(r))
                val = batch.number_dps.double_values.valueAt(r);
            else if (!batch.number_dps.int_values.isNull(r))
                val = static_cast<Float64>(batch.number_dps.int_values.valueAt(r));

            push_float_row(mit->second, mit->second.base_name, batch.number_dp_attrs, attr_range, std::nullopt, ts, val);
        }
    }

    /// 2. Exponential histogram data points (native histograms on TimeSeries v12+).
    if (!batch.exp_histogram_dps.empty() && hist_builder)
    {
        const auto csr = buildAttrCSR(batch.exp_histogram_dp_attrs);
        VectorWithMemoryTracking<HistogramPair> pos_pairs;
        VectorWithMemoryTracking<HistogramPair> neg_pairs;

        for (size_t r = 0; r < batch.exp_histogram_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.exp_histogram_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.exp_histogram_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const auto attr_range = (r < batch.exp_histogram_dps.has_id.size() && batch.exp_histogram_dps.has_id[r])
                ? lookupAttrRange(csr, batch.exp_histogram_dps.ids[r])
                : std::pair<UInt32, UInt32>{0, 0};

            const Int32 raw_scale = batch.exp_histogram_dps.scales.valueAt(r);
            if (raw_scale < PROMETHEUS_EXP_SCHEMA_MIN)
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram scale {} is below minimum {}", raw_scale, PROMETHEUS_EXP_SCHEMA_MIN);

            const Int32 scale_shift = raw_scale > PROMETHEUS_EXP_SCHEMA_MAX ? (raw_scale - PROMETHEUS_EXP_SCHEMA_MAX) : 0;
            const Int8 schema = static_cast<Int8>(raw_scale > PROMETHEUS_EXP_SCHEMA_MAX ? PROMETHEUS_EXP_SCHEMA_MAX : raw_scale);

            const UInt64 zero_cnt_u64 = batch.exp_histogram_dps.zero_counts.valueAt(r);
            const UInt64 total_cnt_u64 = batch.exp_histogram_dps.counts.valueAt(r);
            if (zero_cnt_u64 > static_cast<UInt64>(std::numeric_limits<Int64>::max())
                || total_cnt_u64 > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram count overflows Int64");

            const Int64 zero_cnt = static_cast<Int64>(zero_cnt_u64);
            Int64 running_total = zero_cnt;
            pos_pairs.clear();
            neg_pairs.clear();
            appendExpHistogramSide(
                batch.exp_histogram_dps.positive_offsets.valueAt(r),
                batch.exp_histogram_dps.positive_bucket_counts,
                r, scale_shift, pos_pairs, running_total);
            appendExpHistogramSide(
                batch.exp_histogram_dps.negative_offsets.valueAt(r),
                batch.exp_histogram_dps.negative_bucket_counts,
                r, scale_shift, neg_pairs, running_total);

            const Int64 count_int = total_cnt_u64 ? static_cast<Int64>(total_cnt_u64) : running_total;
            const Float64 zero_threshold = batch.exp_histogram_dps.zero_thresholds.isNull(r) ? 0.0 : batch.exp_histogram_dps.zero_thresholds.valueAt(r);
            const Float64 sum = batch.exp_histogram_dps.sums.isNull(r) ? 0.0 : batch.exp_histogram_dps.sums.valueAt(r);

            col_metric_name->insertData(mit->second.base_name.data(), mit->second.base_name.size());
            write_tags_for_row(mit->second, batch.exp_histogram_dp_attrs, attr_range, std::nullopt);
            col_samples_offsets->insert(col_ts->size());
            hist_builder->appendHistogram(ts, is_dt64, schema, zero_threshold, sum, count_int, zero_cnt, pos_pairs, neg_pairs, {});
            ++num_series_rows;
        }
    }

    /// 3. Explicit-bucket histogram data points (NHCB schema=-53 or classic _bucket/_sum/_count).
    if (!batch.histogram_dps.empty())
    {
        const auto csr = buildAttrCSR(batch.histogram_dp_attrs);
        VectorWithMemoryTracking<HistogramPair> nhcb_pairs;
        VectorWithMemoryTracking<Float64> custom_bounds;

        for (size_t r = 0; r < batch.histogram_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.histogram_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.histogram_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const auto attr_range = (r < batch.histogram_dps.has_id.size() && batch.histogram_dps.has_id[r])
                ? lookupAttrRange(csr, batch.histogram_dps.ids[r])
                : std::pair<UInt32, UInt32>{0, 0};

            auto [b_begin, b_end] = batch.histogram_dps.explicit_bounds.rangeAt(r);
            auto [c_begin, c_end] = batch.histogram_dps.bucket_counts.rangeAt(r);
            const size_t num_bounds = b_end - b_begin;
            const size_t num_counts = c_end - c_begin;

            if (hist_builder && config.explicit_histogram_mode == OTelExplicitHistogramMode::NativeCustomBuckets)
            {
                const UInt64 total_cnt_u64 = batch.histogram_dps.counts.valueAt(r);
                if (total_cnt_u64 > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP explicit histogram count overflows Int64");

                custom_bounds.clear();
                custom_bounds.reserve(num_bounds);
                for (size_t i = b_begin; i < b_end; ++i)
                    custom_bounds.push_back(batch.histogram_dps.explicit_bounds.valueAtIndex(i));

                nhcb_pairs.clear();
                nhcb_pairs.reserve(num_counts);
                Int64 running_total = 0;
                for (size_t i = 0; i < num_counts; ++i)
                {
                    const UInt64 raw = batch.histogram_dps.bucket_counts.valueAtIndex(c_begin + i);
                    if (raw > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                        throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP explicit histogram bucket count overflows Int64");
                    const Int64 cnt = static_cast<Int64>(raw);
                    nhcb_pairs.push_back(HistogramPair{.index = static_cast<Int32>(i), .count = cnt});
                    running_total += cnt;
                }

                const Int64 count_int = total_cnt_u64 ? static_cast<Int64>(total_cnt_u64) : running_total;
                const Float64 sum = batch.histogram_dps.sums.isNull(r) ? 0.0 : batch.histogram_dps.sums.valueAt(r);

                col_metric_name->insertData(mit->second.base_name.data(), mit->second.base_name.size());
                write_tags_for_row(mit->second, batch.histogram_dp_attrs, attr_range, std::nullopt);
                col_samples_offsets->insert(col_ts->size());
                hist_builder->appendHistogram(ts, is_dt64, PROMETHEUS_NHCB_SCHEMA, 0.0, sum, count_int, 0, nhcb_pairs, {}, custom_bounds);
                ++num_series_rows;
            }
            else
            {
                const String bucket_name = mit->second.base_name + "_bucket";
                UInt64 cumulative = 0;
                for (size_t i = 0; i < num_counts; ++i)
                {
                    cumulative += batch.histogram_dps.bucket_counts.valueAtIndex(c_begin + i);
                    const String le_val = i < num_bounds
                        ? formatFloatTag(batch.histogram_dps.explicit_bounds.valueAtIndex(b_begin + i))
                        : String("+Inf");
                    push_float_row(mit->second, bucket_name, batch.histogram_dp_attrs, attr_range, std::pair<std::string_view, std::string_view>{"le", le_val}, ts, static_cast<Float64>(cumulative));
                }
                if (!batch.histogram_dps.sums.isNull(r))
                    push_float_row(mit->second, mit->second.base_name + "_sum", batch.histogram_dp_attrs, attr_range, std::nullopt, ts, batch.histogram_dps.sums.valueAt(r));
                push_float_row(mit->second, mit->second.base_name + "_count", batch.histogram_dp_attrs, attr_range, std::nullopt, ts, static_cast<Float64>(batch.histogram_dps.counts.valueAt(r)));
            }
        }
    }

    /// 4. Summary data points.
    if (!batch.summary_dps.empty())
    {
        const auto csr = buildAttrCSR(batch.summary_dp_attrs);
        for (size_t r = 0; r < batch.summary_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.summary_dps.parent_ids[r]);
            if (mit == metrics_by_id.end())
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.summary_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const auto attr_range = (r < batch.summary_dps.has_id.size() && batch.summary_dps.has_id[r])
                ? lookupAttrRange(csr, batch.summary_dps.ids[r])
                : std::pair<UInt32, UInt32>{0, 0};

            if (!batch.summary_dps.sums.isNull(r))
                push_float_row(mit->second, mit->second.base_name + "_sum", batch.summary_dp_attrs, attr_range, std::nullopt, ts, batch.summary_dps.sums.valueAt(r));
            push_float_row(mit->second, mit->second.base_name + "_count", batch.summary_dp_attrs, attr_range, std::nullopt, ts, static_cast<Float64>(batch.summary_dps.counts.valueAt(r)));

            auto [q_begin, q_end] = batch.summary_dps.quantiles.rangeAt(r);
            for (size_t qi = q_begin; qi < q_end; ++qi)
            {
                const String q_str = formatFloatTag(batch.summary_dps.quantiles.quantiles[qi]);
                push_float_row(
                    mit->second,
                    mit->second.base_name,
                    batch.summary_dp_attrs,
                    attr_range,
                    std::pair<std::string_view, std::string_view>{"quantile", q_str},
                    ts,
                    batch.summary_dps.quantiles.values[qi]);
            }
        }
    }

    const size_t num_metadata_rows = new_metric_families.size();
    if (num_series_rows == 0 && num_metadata_rows == 0)
        return {};

    Block block;
    if (num_series_rows > 0)
    {
        if (num_metadata_rows > 0)
        {
            col_metric_name->insertManyDefaults(num_metadata_rows);
            for (size_t i = 0; i < num_metadata_rows; ++i)
            {
                col_tags_offsets->insert(col_tags_keys->size());
                col_samples_offsets->insert(col_ts->size());
                if (hist_builder)
                    hist_builder->appendEmptyRow();
            }
        }

        Columns tags_tuple_cols;
        tags_tuple_cols.reserve(2);
        tags_tuple_cols.push_back(std::move(col_tags_keys));
        tags_tuple_cols.push_back(std::move(col_tags_vals));
        auto tags_column = ColumnMap::create(
            ColumnArray::create(ColumnTuple::create(std::move(tags_tuple_cols)), std::move(col_tags_offsets)));

        Columns samples_tuple_cols;
        samples_tuple_cols.reserve(2);
        samples_tuple_cols.push_back(std::move(col_ts));
        samples_tuple_cols.push_back(std::move(col_val));
        auto samples_column = ColumnArray::create(
            ColumnTuple::create(std::move(samples_tuple_cols)), std::move(col_samples_offsets));

        block.insert(ColumnWithTypeAndName{std::move(col_metric_name), metric_name_type, TimeSeriesColumnNames::MetricName});
        block.insert(ColumnWithTypeAndName{std::move(tags_column), tags_type, TimeSeriesColumnNames::Tags});
        block.insert(ColumnWithTypeAndName{std::move(samples_column), samples_type, samples_column_name});

        if (hist_builder && hist_builder->num_histograms > 0)
        {
            const auto histograms_type = TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type);
            block.insert(ColumnWithTypeAndName{hist_builder->finish(), histograms_type, TimeSeriesColumnNames::Histograms});
        }
    }

    if (num_metadata_rows > 0)
    {
        const size_t total_rows = num_series_rows + num_metadata_rows;
        const auto mf_type = metadata.columns.get(TimeSeriesColumnNames::MetricFamily).type;
        const auto type_type = metadata.columns.get(TimeSeriesColumnNames::Type).type;
        const auto unit_type = metadata.columns.get(TimeSeriesColumnNames::Unit).type;
        const auto help_type = metadata.columns.get(TimeSeriesColumnNames::Help).type;

        auto col_mf = mf_type->createColumn();
        auto col_type = type_type->createColumn();
        auto col_unit = unit_type->createColumn();
        auto col_help = help_type->createColumn();
        col_mf->reserve(total_rows);
        col_type->reserve(total_rows);
        col_unit->reserve(total_rows);
        col_help->reserve(total_rows);

        if (num_series_rows > 0)
        {
            col_mf->insertManyDefaults(num_series_rows);
            col_type->insertManyDefaults(num_series_rows);
            col_unit->insertManyDefaults(num_series_rows);
            col_help->insertManyDefaults(num_series_rows);
        }

        for (const auto & mf : new_metric_families)
        {
            col_mf->insertData(mf.metric_family.data(), mf.metric_family.size());
            col_type->insertData(mf.type.data(), mf.type.size());
            col_unit->insertData(mf.unit.data(), mf.unit.size());
            col_help->insertData(mf.help.data(), mf.help.size());
        }

        block.insert(ColumnWithTypeAndName{std::move(col_mf), mf_type, TimeSeriesColumnNames::MetricFamily});
        block.insert(ColumnWithTypeAndName{std::move(col_type), type_type, TimeSeriesColumnNames::Type});
        block.insert(ColumnWithTypeAndName{std::move(col_unit), unit_type, TimeSeriesColumnNames::Unit});
        block.insert(ColumnWithTypeAndName{std::move(col_help), help_type, TimeSeriesColumnNames::Help});
    }

    return block;
}

}
