#include <Storages/TimeSeries/OTelToTimeSeriesTranslator.h>

#include <Common/Base64.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <base/sort.h>
#include <fmt/format.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>


namespace ProfileEvents
{
    extern const Event OTAPDroppedDeltaDataPoints;
    extern const Event OTAPDroppedExemplars;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCORRECT_DATA;
}

namespace
{
    constexpr UInt32 OTEL_DATA_POINT_FLAG_NO_RECORDED_VALUE = 1U;
    constexpr Int8 PROMETHEUS_EXP_SCHEMA_MIN = -4;
    constexpr Int8 PROMETHEUS_EXP_SCHEMA_MAX = 8;
    constexpr Int8 PROMETHEUS_NHCB_SCHEMA = -53;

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

    /// Downscales OTel exponential histogram bucket array by merging `2^shift` adjacent buckets.
    void appendExpHistogramSide(
        Int32 otel_offset,
        const OTAPListPrimitiveView<UInt64> & counts_list,
        size_t row,
        Int32 scale_shift,
        VectorWithMemoryTracking<TimeSeriesHistogramBucketPair> & out_pairs,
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
                out_pairs.push_back(TimeSeriesHistogramBucketPair{.index = static_cast<Int32>(prom_index), .count_int = cnt, .count_float = 0});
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
                if (__builtin_add_overflow(out_pairs.back().count_int, cnt, &out_pairs.back().count_int))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP downscaled histogram bucket overflows Int64");
            }
            else
            {
                out_pairs.push_back(TimeSeriesHistogramBucketPair{.index = static_cast<Int32>(prom_index), .count_int = cnt, .count_float = 0});
            }

            if (__builtin_add_overflow(running_bucket_total, cnt, &running_bucket_total))
                throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP exponential histogram total count overflows Int64");
        }
    }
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
    const bool use_underscore_escape = config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithSuffixes
        || config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithoutSuffixes;
    const bool append_suffixes = config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithSuffixes
        || config.translation_strategy == OTelTranslationStrategy::NoUTF8EscapingWithSuffixes;

    String name = use_underscore_escape ? escapeUnderscoresMetric(raw_name) : String(raw_name);
    if (!append_suffixes)
        return name;

    const std::string_view unit_suffix = mapUnitSuffix(unit);
    if (!unit_suffix.empty() && !name.ends_with(unit_suffix))
    {
        if (!name.empty() && name.back() != '_')
            name.push_back('_');
        name.append(unit_suffix);
    }

    if (metric_type == OTAPMetricType::Sum && is_monotonic && !name.ends_with("_total"))
    {
        if (!name.empty() && name.back() != '_')
            name.push_back('_');
        name.append("total");
    }

    return name;
}

String OTelToTimeSeriesTranslator::formatLabelName(std::string_view raw_name) const
{
    if (config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithSuffixes
        || config.translation_strategy == OTelTranslationStrategy::UnderscoreEscapingWithoutSuffixes)
        return escapeUnderscoresLabel(raw_name);
    return String(raw_name);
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

void OTelToTimeSeriesTranslator::refreshDictCache(
    DictCache & cache, const OTAPStringColumnView & col, bool is_label_key) const
{
    if (!col.isDictionary())
        return;
    if (cache.generation != col.dict_generation)
    {
        cache.entries.clear();
        cache.generation = col.dict_generation;
    }
    if (cache.entries.size() >= col.dict_size)
        return;

    const size_t old_size = cache.entries.size();
    cache.entries.resize(col.dict_size);
    for (size_t i = old_size; i < col.dict_size; ++i)
    {
        const std::string_view raw = col.dictEntry(static_cast<UInt32>(i));
        auto & entry = cache.entries[i];
        entry.raw_hash = hashTimeSeriesTagString(raw);
        if (is_label_key)
        {
            entry.escaped = formatLabelName(raw);
            entry.escaped_hash = hashTimeSeriesTagString(entry.escaped);
        }
        else
        {
            entry.escaped_hash = entry.raw_hash;
        }
    }
}

TimeSeriesAccumulatedBatch OTelToTimeSeriesTranslator::translate(
    const OTAPColumnarMetricsBatch & batch,
    TimeSeriesSampleAccumulator & accumulator)
{
    TimeSeriesAccumulatedBatch out;
    if (batch.dropped_exemplars)
        ProfileEvents::increment(ProfileEvents::OTAPDroppedExemplars, batch.dropped_exemplars);

    if (batch.metrics.empty())
        return out;

    const UInt32 ts_scale = accumulator.getTimestampScale();
    const bool store_histograms = accumulator.hasHistogramsColumn();

    struct OwnedTag
    {
        String key;
        String value;
        UInt128 pair_hash = 0;
    };

    struct PrebuiltResource
    {
        VectorWithMemoryTracking<OwnedTag> promoted_tags;
        VectorWithMemoryTracking<OwnedTag> target_info_tags;
        UInt64 promoted_hash = 0;
        bool has_target_info = false;
    };

    UnorderedMapWithMemoryTracking<UInt16, PrebuiltResource> resources_by_id;
    {
        UnorderedMapWithMemoryTracking<UInt16, VectorWithMemoryTracking<std::pair<String, String>>> raw_res_attrs;
        for (size_t r = 0; r < batch.resource_attrs.num_rows; ++r)
        {
            const UInt16 pid = static_cast<UInt16>(batch.resource_attrs.parent_ids[r]);
            const std::string_view raw_k = batch.resource_attrs.keys.stringAt(r);
            if (raw_k.empty())
                continue;
            String val = formatAttributeValue(batch.resource_attrs, r);
            if (val.empty())
                continue;
            raw_res_attrs[pid].emplace_back(String(raw_k), std::move(val));
        }

        for (const auto & [res_id, attrs] : raw_res_attrs)
        {
            auto & res = resources_by_id[res_id];
            String service_name;
            String service_namespace;
            String service_instance_id;

            for (const auto & [raw_k, val] : attrs)
            {
                if (raw_k == "service.name")
                    service_name = val;
                else if (raw_k == "service.namespace")
                    service_namespace = val;
                else if (raw_k == "service.instance.id")
                    service_instance_id = val;

                String escaped_k = formatLabelName(raw_k);
                if (escaped_k.empty())
                    continue;
                const UInt128 ph = combineTimeSeriesSipHash128(hashTimeSeriesTagString(escaped_k), hashTimeSeriesTagString(val));
                res.target_info_tags.push_back(OwnedTag{escaped_k, val, ph});

                const bool ignored = config.ignore_resource_attributes.contains(raw_k);
                const bool promoted = !ignored
                    && (config.promote_all_resource_attributes || config.promote_resource_attributes.contains(raw_k));
                if (promoted)
                    res.promoted_tags.push_back(OwnedTag{std::move(escaped_k), val, ph});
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
                    const UInt128 ph = combineTimeSeriesSipHash128(hashTimeSeriesTagString("job"), hashTimeSeriesTagString(job));
                    res.promoted_tags.push_back(OwnedTag{"job", job, ph});
                    res.target_info_tags.push_back(OwnedTag{"job", std::move(job), ph});
                }
                if (!service_instance_id.empty())
                {
                    const UInt128 ph = combineTimeSeriesSipHash128(hashTimeSeriesTagString("instance"), hashTimeSeriesTagString(service_instance_id));
                    res.promoted_tags.push_back(OwnedTag{"instance", service_instance_id, ph});
                    res.target_info_tags.push_back(OwnedTag{"instance", std::move(service_instance_id), ph});
                }
            }

            SipHash h;
            for (const auto & t : res.promoted_tags)
                h.update(t.pair_hash);
            res.promoted_hash = h.get64();
            res.has_target_info = config.emit_target_info && !res.target_info_tags.empty();
        }
    }

    UnorderedMapWithMemoryTracking<UInt16, VectorWithMemoryTracking<OwnedTag>> scopes_by_id;
    if (config.promote_scope_metadata)
    {
        for (size_t r = 0; r < batch.scope_attrs.num_rows; ++r)
        {
            const UInt16 pid = static_cast<UInt16>(batch.scope_attrs.parent_ids[r]);
            String escaped_k = formatLabelName(batch.scope_attrs.keys.stringAt(r));
            String val = formatAttributeValue(batch.scope_attrs, r);
            if (escaped_k.empty() || val.empty())
                continue;
            const UInt128 ph = combineTimeSeriesSipHash128(hashTimeSeriesTagString(escaped_k), hashTimeSeriesTagString(val));
            scopes_by_id[pid].push_back(OwnedTag{std::move(escaped_k), std::move(val), ph});
        }
    }

    struct MetricInfo
    {
        OTAPMetricType type = OTAPMetricType::Empty;
        OTAPAggregationTemporality temporality = OTAPAggregationTemporality::Cumulative;
        bool is_monotonic = false;
        String base_name;
        UInt16 resource_id = 0;
        bool has_resource = false;
        UInt16 scope_id = 0;
        bool has_scope = false;
        VectorWithMemoryTracking<OwnedTag> scope_meta_tags;
        UInt64 scope_hash = 0;
    };

    UnorderedMapWithMemoryTracking<UInt16, MetricInfo> metrics_by_id;
    metrics_by_id.reserve(batch.metrics.num_rows);
    UnorderedSetWithMemoryTracking<String> emitted_families;
    UnorderedSetWithMemoryTracking<UInt16> emitted_target_info_resources;

    for (size_t r = 0; r < batch.metrics.num_rows; ++r)
    {
        const UInt16 metric_id = batch.metrics.ids[r];
        const auto mtype = static_cast<OTAPMetricType>(batch.metrics.metric_types.valueAt(r));
        const bool monotonic = !batch.metrics.is_monotonic.empty() && batch.metrics.is_monotonic.valueAt(r);
        const auto temp = batch.metrics.aggregation_temporalities.empty()
            ? OTAPAggregationTemporality::Cumulative
            : static_cast<OTAPAggregationTemporality>(batch.metrics.aggregation_temporalities.valueAt(r));

        const std::string_view raw_name = batch.metrics.names.stringAt(r);
        const std::string_view unit = batch.metrics.units.stringAt(r);
        const std::string_view desc = batch.metrics.descriptions.stringAt(r);
        String formatted = formatMetricName(raw_name, mtype, unit, monotonic);

        if (!formatted.empty() && emitted_families.insert(formatted).second)
        {
            out.metric_families.push_back(TimeSeriesMetricFamilyEntry{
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
        if (r < batch.metrics.has_scope_id.size() && batch.metrics.has_scope_id[r])
        {
            info.has_scope = true;
            info.scope_id = batch.metrics.scope_ids[r];
        }
        if (config.promote_scope_metadata)
        {
            auto add_scope_meta = [&](std::string_view k, std::string_view v)
            {
                if (v.empty())
                    return;
                const UInt128 ph = combineTimeSeriesSipHash128(hashTimeSeriesTagString(k), hashTimeSeriesTagString(v));
                info.scope_meta_tags.push_back(OwnedTag{String(k), String(v), ph});
            };
            add_scope_meta("otel_scope_name", batch.metrics.scope_names.stringAt(r));
            add_scope_meta("otel_scope_version", batch.metrics.scope_versions.stringAt(r));
            add_scope_meta("otel_scope_schema_url", batch.metrics.schema_urls.stringAt(r));
            if (info.has_scope)
            {
                if (auto it = scopes_by_id.find(info.scope_id); it != scopes_by_id.end())
                {
                    for (const auto & st : it->second)
                        info.scope_meta_tags.push_back(st);
                }
            }
            SipHash sh;
            for (const auto & st : info.scope_meta_tags)
                sh.update(st.pair_hash);
            info.scope_hash = sh.get64();
        }
        metrics_by_id.emplace(metric_id, std::move(info));
    }

    auto index_dp_attrs = [&](const OTAPAttributesTableView & attrs)
    {
        UnorderedMapWithMemoryTracking<UInt32, VectorWithMemoryTracking<size_t>> rows_by_parent;
        if (attrs.empty())
            return rows_by_parent;
        refreshDictCache(key_dict_cache, attrs.keys, /* is_label_key = */ true);
        refreshDictCache(value_dict_cache, attrs.str_values, /* is_label_key = */ false);
        for (size_t r = 0; r < attrs.num_rows; ++r)
            rows_by_parent[attrs.parent_ids[r]].push_back(r);
        return rows_by_parent;
    };

    const UInt128 name_key_hash = hashTimeSeriesTagString(TimeSeriesTagNames::MetricName);

    auto resolve_series_and_maybe_record_tags = [&](
        const MetricInfo & metric,
        std::string_view series_metric_name,
        const OTAPAttributesTableView & dp_attrs,
        const VectorWithMemoryTracking<size_t> * dp_attr_rows,
        std::optional<std::pair<std::string_view, String>> extra_tag,
        Int64 scaled_ts) -> TimeSeriesSeriesID
    {
        if (series_metric_name.empty())
            throw Exception(ErrorCodes::ILLEGAL_TIME_SERIES_TAGS, "OTAP metric name must not be empty");

        const UInt64 metric_hash = sipHash64(series_metric_name.data(), series_metric_name.size());
        const PrebuiltResource * res_ptr = nullptr;
        if (metric.has_resource)
        {
            if (auto it = resources_by_id.find(metric.resource_id); it != resources_by_id.end())
                res_ptr = &it->second;
        }

        const bool dp_uses_dict = dp_attrs.keys.isDictionary() && dp_attrs.str_values.isDictionary();
        SipHash dp_sig_hash;
        bool all_dp_dict_str = dp_uses_dict;
        if (dp_attr_rows)
        {
            for (size_t r : *dp_attr_rows)
            {
                const auto atype = static_cast<OTAPAttributeValueType>(dp_attrs.types.valueAt(r));
                if (atype != OTAPAttributeValueType::Str || !dp_uses_dict)
                {
                    all_dp_dict_str = false;
                    break;
                }
                dp_sig_hash.update(dp_attrs.keys.dictIndexAt(r));
                dp_sig_hash.update(dp_attrs.str_values.dictIndexAt(r));
            }
        }
        if (extra_tag)
        {
            dp_sig_hash.update(extra_tag->first.data(), extra_tag->first.size());
            dp_sig_hash.update(extra_tag->second.data(), extra_tag->second.size());
        }

        const UInt64 combined_dict_gen = dp_attrs.keys.dict_generation ^ (dp_attrs.str_values.dict_generation * 31ULL);
        const StreamSeriesMemoKey memo_key{
            .metric_name_hash = metric_hash,
            .resource_hash = res_ptr ? res_ptr->promoted_hash : 0,
            .scope_hash = metric.scope_hash,
            .dp_attr_hash = dp_sig_hash.get64(),
        };

        if (all_dp_dict_str)
        {
            if (auto it = series_id_memo.find(memo_key); it != series_id_memo.end() && it->second.dict_generation == combined_dict_gen)
            {
                if (accumulator.isSeriesTagWrittenOrPending(it->second.id, scaled_ts))
                    return it->second.id;
            }
        }

        DequeWithMemoryTracking<String> temp_strings;
        VectorWithMemoryTracking<ResolvedTag> resolved;
        const size_t est = 2 + (res_ptr ? res_ptr->promoted_tags.size() : 0)
            + metric.scope_meta_tags.size() + (dp_attr_rows ? dp_attr_rows->size() : 0);
        resolved.reserve(est);

        resolved.push_back(ResolvedTag{
            .key = TimeSeriesTagNames::MetricName,
            .value = series_metric_name,
            .pair_hash = combineTimeSeriesSipHash128(name_key_hash, hashTimeSeriesTagString(series_metric_name)),
        });

        if (res_ptr)
        {
            for (const auto & t : res_ptr->promoted_tags)
                resolved.push_back(ResolvedTag{t.key, t.value, t.pair_hash});
        }
        for (const auto & t : metric.scope_meta_tags)
            resolved.push_back(ResolvedTag{t.key, t.value, t.pair_hash});

        if (dp_attr_rows)
        {
            for (size_t r : *dp_attr_rows)
            {
                std::string_view key_sv;
                UInt128 key_hash = 0;
                if (dp_attrs.keys.isDictionary())
                {
                    const UInt32 kidx = dp_attrs.keys.dictIndexAt(r);
                    if (kidx >= key_dict_cache.entries.size())
                        continue;
                    key_sv = key_dict_cache.entries[kidx].escaped;
                    key_hash = key_dict_cache.entries[kidx].escaped_hash;
                }
                else
                {
                    temp_strings.push_back(formatLabelName(dp_attrs.keys.stringAt(r)));
                    key_sv = temp_strings.back();
                    key_hash = hashTimeSeriesTagString(key_sv);
                }
                if (key_sv.empty())
                    continue;

                std::string_view val_sv;
                UInt128 val_hash = 0;
                const auto atype = static_cast<OTAPAttributeValueType>(dp_attrs.types.valueAt(r));
                if (atype == OTAPAttributeValueType::Str && dp_attrs.str_values.isDictionary())
                {
                    const UInt32 vidx = dp_attrs.str_values.dictIndexAt(r);
                    if (vidx >= value_dict_cache.entries.size())
                        continue;
                    val_sv = dp_attrs.str_values.dictEntry(vidx);
                    val_hash = value_dict_cache.entries[vidx].raw_hash;
                }
                else if (atype == OTAPAttributeValueType::Str)
                {
                    val_sv = dp_attrs.str_values.stringAt(r);
                    val_hash = hashTimeSeriesTagString(val_sv);
                }
                else
                {
                    temp_strings.push_back(formatAttributeValue(dp_attrs, r));
                    val_sv = temp_strings.back();
                    val_hash = hashTimeSeriesTagString(val_sv);
                }
                if (val_sv.empty())
                    continue;

                resolved.push_back(ResolvedTag{key_sv, val_sv, combineTimeSeriesSipHash128(key_hash, val_hash)});
            }
        }

        if (extra_tag && !extra_tag->second.empty())
        {
            const UInt128 ph = combineTimeSeriesSipHash128(
                hashTimeSeriesTagString(extra_tag->first), hashTimeSeriesTagString(extra_tag->second));
            resolved.push_back(ResolvedTag{extra_tag->first, extra_tag->second, ph});
        }

        std::sort(resolved.begin(), resolved.end(), [](const ResolvedTag & a, const ResolvedTag & b)
        {
            if (a.key != b.key)
                return a.key < b.key;
            return a.value < b.value;
        });

        size_t unique_count = 0;
        for (size_t i = 0; i < resolved.size(); ++i)
        {
            if (unique_count > 0 && resolved[i].key == resolved[unique_count - 1].key)
            {
                /// Data-point attributes override promoted resource attributes on collision (last write wins).
                resolved[unique_count - 1] = resolved[i];
                continue;
            }
            resolved[unique_count++] = resolved[i];
        }
        resolved.resize(unique_count);

        VectorWithMemoryTracking<UInt128> pair_hashes;
        pair_hashes.reserve(resolved.size());
        for (const auto & t : resolved)
            pair_hashes.push_back(t.pair_hash);

        const TimeSeriesSeriesID series_id{
            .metric_name_hash = metric_hash,
            .tags_hash = UUID{hashSortedTimeSeriesTagPairHashes(pair_hashes)},
        };

        if (all_dp_dict_str)
        {
            if (series_id_memo.size() >= MAX_STREAM_MEMO_ENTRIES)
                series_id_memo.clear();
            series_id_memo[memo_key] = MemoizedSeries{series_id, combined_dict_gen};
        }

        if (!accumulator.isSeriesTagWrittenOrPending(series_id, scaled_ts))
        {
            TimeSeriesTagRowEntry tag_row;
            tag_row.id = series_id;
            tag_row.tags_bucket = accumulator.computeTagsBucket(scaled_ts);
            tag_row.metric_name = String(series_metric_name);
            tag_row.sorted_tags.reserve(resolved.size());
            for (const auto & t : resolved)
                tag_row.sorted_tags.emplace_back(String(t.key), String(t.value));
            out.tag_rows.push_back(std::move(tag_row));
        }

        return series_id;
    };

    auto maybe_emit_target_info = [&](const MetricInfo & metric, Int64 scaled_ts)
    {
        if (!metric.has_resource || !emitted_target_info_resources.insert(metric.resource_id).second)
            return;
        auto it = resources_by_id.find(metric.resource_id);
        if (it == resources_by_id.end() || !it->second.has_target_info)
            return;

        static constexpr std::string_view TARGET_INFO = "target_info";
        VectorWithMemoryTracking<ResolvedTag> tags;
        tags.reserve(it->second.target_info_tags.size() + 1);
        tags.push_back(ResolvedTag{
            TimeSeriesTagNames::MetricName,
            TARGET_INFO,
            combineTimeSeriesSipHash128(name_key_hash, hashTimeSeriesTagString(TARGET_INFO)),
        });
        for (const auto & t : it->second.target_info_tags)
            tags.push_back(ResolvedTag{t.key, t.value, t.pair_hash});

        std::sort(tags.begin(), tags.end(), [](const ResolvedTag & a, const ResolvedTag & b) { return a.key < b.key; });
        size_t uniq = 0;
        for (size_t i = 0; i < tags.size(); ++i)
        {
            if (uniq > 0 && tags[i].key == tags[uniq - 1].key)
                tags[uniq - 1] = tags[i];
            else
                tags[uniq++] = tags[i];
        }
        tags.resize(uniq);

        VectorWithMemoryTracking<UInt128> pair_hashes;
        pair_hashes.reserve(tags.size());
        for (const auto & t : tags)
            pair_hashes.push_back(t.pair_hash);

        const TimeSeriesSeriesID sid{
            .metric_name_hash = sipHash64(TARGET_INFO.data(), TARGET_INFO.size()),
            .tags_hash = UUID{hashSortedTimeSeriesTagPairHashes(pair_hashes)},
        };
        if (!accumulator.isSeriesTagWrittenOrPending(sid, scaled_ts))
        {
            TimeSeriesTagRowEntry row;
            row.id = sid;
            row.tags_bucket = accumulator.computeTagsBucket(scaled_ts);
            row.metric_name = String(TARGET_INFO);
            row.sorted_tags.reserve(tags.size());
            for (const auto & t : tags)
                row.sorted_tags.emplace_back(String(t.key), String(t.value));
            out.tag_rows.push_back(std::move(row));
        }
        out.float_samples.push_back(TimeSeriesFloatSampleEntry{sid, scaled_ts, 1.0});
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
        auto dp_attrs_map = index_dp_attrs(batch.number_dp_attrs);
        out.float_samples.reserve(out.float_samples.size() + batch.number_dps.num_rows);
        for (size_t r = 0; r < batch.number_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.number_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.number_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const VectorWithMemoryTracking<size_t> * attr_rows = nullptr;
            if (r < batch.number_dps.has_id.size() && batch.number_dps.has_id[r])
            {
                if (auto ait = dp_attrs_map.find(batch.number_dps.ids[r]); ait != dp_attrs_map.end())
                    attr_rows = &ait->second;
            }

            const UInt32 flags = batch.number_dps.flags.empty() ? 0U : batch.number_dps.flags.valueAt(r);
            Float64 val = 0.0;
            if (flags & OTEL_DATA_POINT_FLAG_NO_RECORDED_VALUE)
                val = staleNaN();
            else if (!batch.number_dps.double_values.isNull(r))
                val = batch.number_dps.double_values.valueAt(r);
            else if (!batch.number_dps.int_values.isNull(r))
                val = static_cast<Float64>(batch.number_dps.int_values.valueAt(r));

            const TimeSeriesSeriesID sid = resolve_series_and_maybe_record_tags(
                mit->second, mit->second.base_name, batch.number_dp_attrs, attr_rows, std::nullopt, ts);
            out.float_samples.push_back(TimeSeriesFloatSampleEntry{sid, ts, val});
        }
    }

    /// 2. Exponential histogram data points (native histograms on TimeSeries v12+).
    if (!batch.exp_histogram_dps.empty() && store_histograms)
    {
        auto dp_attrs_map = index_dp_attrs(batch.exp_histogram_dp_attrs);
        out.histogram_samples.reserve(out.histogram_samples.size() + batch.exp_histogram_dps.num_rows);
        for (size_t r = 0; r < batch.exp_histogram_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.exp_histogram_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.exp_histogram_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const VectorWithMemoryTracking<size_t> * attr_rows = nullptr;
            if (r < batch.exp_histogram_dps.has_id.size() && batch.exp_histogram_dps.has_id[r])
            {
                if (auto ait = dp_attrs_map.find(batch.exp_histogram_dps.ids[r]); ait != dp_attrs_map.end())
                    attr_rows = &ait->second;
            }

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

            TimeSeriesHistogramSampleData h;
            h.timestamp = ts;
            h.is_float = false;
            h.counter_reset_hint = TimeSeriesHistogramCounterResetHint::Unknown;
            h.schema = schema;
            h.zero_threshold = batch.exp_histogram_dps.zero_thresholds.isNull(r) ? 0.0 : batch.exp_histogram_dps.zero_thresholds.valueAt(r);
            h.sum = batch.exp_histogram_dps.sums.isNull(r) ? 0.0 : batch.exp_histogram_dps.sums.valueAt(r);
            h.zero_count_int = static_cast<Int64>(zero_cnt_u64);

            Int64 running_total = h.zero_count_int;
            appendExpHistogramSide(
                batch.exp_histogram_dps.positive_offsets.valueAt(r),
                batch.exp_histogram_dps.positive_bucket_counts,
                r,
                scale_shift,
                h.positive,
                running_total);
            appendExpHistogramSide(
                batch.exp_histogram_dps.negative_offsets.valueAt(r),
                batch.exp_histogram_dps.negative_bucket_counts,
                r,
                scale_shift,
                h.negative,
                running_total);
            h.count_int = total_cnt_u64 ? static_cast<Int64>(total_cnt_u64) : running_total;

            const TimeSeriesSeriesID sid = resolve_series_and_maybe_record_tags(
                mit->second, mit->second.base_name, batch.exp_histogram_dp_attrs, attr_rows, std::nullopt, ts);
            out.histogram_samples.push_back(TimeSeriesHistogramSampleEntry{sid, std::move(h)});
        }
    }

    /// 3. Explicit-bucket histogram data points (NHCB schema=-53 or classic _bucket/_sum/_count).
    if (!batch.histogram_dps.empty())
    {
        auto dp_attrs_map = index_dp_attrs(batch.histogram_dp_attrs);
        for (size_t r = 0; r < batch.histogram_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.histogram_dps.parent_ids[r]);
            if (mit == metrics_by_id.end() || !check_temporality(mit->second))
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.histogram_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const VectorWithMemoryTracking<size_t> * attr_rows = nullptr;
            if (r < batch.histogram_dps.has_id.size() && batch.histogram_dps.has_id[r])
            {
                if (auto ait = dp_attrs_map.find(batch.histogram_dps.ids[r]); ait != dp_attrs_map.end())
                    attr_rows = &ait->second;
            }

            auto [b_begin, b_end] = batch.histogram_dps.explicit_bounds.rangeAt(r);
            auto [c_begin, c_end] = batch.histogram_dps.bucket_counts.rangeAt(r);
            const size_t num_bounds = b_end - b_begin;
            const size_t num_counts = c_end - c_begin;

            if (config.explicit_histogram_mode == OTelExplicitHistogramMode::NativeCustomBuckets && store_histograms && num_counts > 0)
            {
                TimeSeriesHistogramSampleData h;
                h.timestamp = ts;
                h.is_float = false;
                h.counter_reset_hint = TimeSeriesHistogramCounterResetHint::Unknown;
                h.schema = PROMETHEUS_NHCB_SCHEMA;
                h.zero_threshold = 0.0;
                h.zero_count_int = 0;
                h.sum = batch.histogram_dps.sums.isNull(r) ? 0.0 : batch.histogram_dps.sums.valueAt(r);

                h.custom_values.reserve(num_bounds);
                for (size_t i = b_begin; i < b_end; ++i)
                    h.custom_values.push_back(batch.histogram_dps.explicit_bounds.valueAtIndex(i));

                h.positive.reserve(num_counts);
                Int64 total = 0;
                for (size_t i = 0; i < num_counts; ++i)
                {
                    const UInt64 raw = batch.histogram_dps.bucket_counts.valueAtIndex(c_begin + i);
                    if (raw > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                        throw Exception(ErrorCodes::INCORRECT_DATA, "OTAP histogram bucket count overflows Int64");
                    const Int64 cnt = static_cast<Int64>(raw);
                    h.positive.push_back(TimeSeriesHistogramBucketPair{.index = static_cast<Int32>(i), .count_int = cnt, .count_float = 0});
                    total += cnt;
                }
                const UInt64 declared_count = batch.histogram_dps.counts.valueAt(r);
                h.count_int = declared_count ? static_cast<Int64>(declared_count) : total;

                const TimeSeriesSeriesID sid = resolve_series_and_maybe_record_tags(
                    mit->second, mit->second.base_name, batch.histogram_dp_attrs, attr_rows, std::nullopt, ts);
                out.histogram_samples.push_back(TimeSeriesHistogramSampleEntry{sid, std::move(h)});
            }
            else
            {
                const String bucket_metric = mit->second.base_name + "_bucket";
                const String sum_metric = mit->second.base_name + "_sum";
                const String count_metric = mit->second.base_name + "_count";

                UInt64 cumulative = 0;
                for (size_t i = 0; i < num_counts; ++i)
                {
                    cumulative += batch.histogram_dps.bucket_counts.valueAtIndex(c_begin + i);
                    String le_val = (i < num_bounds)
                        ? formatFloatTag(batch.histogram_dps.explicit_bounds.valueAtIndex(b_begin + i))
                        : "+Inf";
                    const TimeSeriesSeriesID bsid = resolve_series_and_maybe_record_tags(
                        mit->second, bucket_metric, batch.histogram_dp_attrs, attr_rows, std::pair{std::string_view{"le"}, std::move(le_val)}, ts);
                    out.float_samples.push_back(TimeSeriesFloatSampleEntry{bsid, ts, static_cast<Float64>(cumulative)});
                }

                if (!batch.histogram_dps.sums.isNull(r))
                {
                    const TimeSeriesSeriesID ssid = resolve_series_and_maybe_record_tags(
                        mit->second, sum_metric, batch.histogram_dp_attrs, attr_rows, std::nullopt, ts);
                    out.float_samples.push_back(TimeSeriesFloatSampleEntry{ssid, ts, batch.histogram_dps.sums.valueAt(r)});
                }
                const TimeSeriesSeriesID csid = resolve_series_and_maybe_record_tags(
                    mit->second, count_metric, batch.histogram_dp_attrs, attr_rows, std::nullopt, ts);
                out.float_samples.push_back(TimeSeriesFloatSampleEntry{csid, ts, static_cast<Float64>(batch.histogram_dps.counts.valueAt(r))});
            }
        }
    }

    /// 4. Summary data points.
    if (!batch.summary_dps.empty())
    {
        auto dp_attrs_map = index_dp_attrs(batch.summary_dp_attrs);
        for (size_t r = 0; r < batch.summary_dps.num_rows; ++r)
        {
            auto mit = metrics_by_id.find(batch.summary_dps.parent_ids[r]);
            if (mit == metrics_by_id.end())
                continue;

            const Int64 ts = scaleNanosecondsToTimestamp(batch.summary_dps.time_unix_nano.valueAt(r), ts_scale);
            maybe_emit_target_info(mit->second, ts);

            const VectorWithMemoryTracking<size_t> * attr_rows = nullptr;
            if (r < batch.summary_dps.has_id.size() && batch.summary_dps.has_id[r])
            {
                if (auto ait = dp_attrs_map.find(batch.summary_dps.ids[r]); ait != dp_attrs_map.end())
                    attr_rows = &ait->second;
            }

            if (!batch.summary_dps.sums.isNull(r))
            {
                const String sum_name = mit->second.base_name + "_sum";
                const TimeSeriesSeriesID ssid = resolve_series_and_maybe_record_tags(
                    mit->second, sum_name, batch.summary_dp_attrs, attr_rows, std::nullopt, ts);
                out.float_samples.push_back(TimeSeriesFloatSampleEntry{ssid, ts, batch.summary_dps.sums.valueAt(r)});
            }

            const String count_name = mit->second.base_name + "_count";
            const TimeSeriesSeriesID csid = resolve_series_and_maybe_record_tags(
                mit->second, count_name, batch.summary_dp_attrs, attr_rows, std::nullopt, ts);
            out.float_samples.push_back(TimeSeriesFloatSampleEntry{csid, ts, static_cast<Float64>(batch.summary_dps.counts.valueAt(r))});

            auto [q_begin, q_end] = batch.summary_dps.quantiles.rangeAt(r);
            for (size_t i = q_begin; i < q_end; ++i)
            {
                const Float64 q = batch.summary_dps.quantiles.quantiles[i];
                const Float64 v = batch.summary_dps.quantiles.values[i];
                const TimeSeriesSeriesID qsid = resolve_series_and_maybe_record_tags(
                    mit->second,
                    mit->second.base_name,
                    batch.summary_dp_attrs,
                    attr_rows,
                    std::pair{std::string_view{"quantile"}, formatFloatTag(q)},
                    ts);
                out.float_samples.push_back(TimeSeriesFloatSampleEntry{qsid, ts, v});
            }
        }
    }

    return out;
}

}
