#pragma once

#include "config.h"

#include <Common/StringUtils.h>
#include <Core/Types.h>
#include <base/types.h>

#include <string_view>


#if USE_OPENTELEMETRY_PROTOBUFS
namespace opentelemetry::proto::common::v1
{
class AnyValue;
}
#endif

namespace DB
{

enum class OTLPTranslationStrategy : uint8_t
{
    UnderscoreEscapingWithSuffixes,
    UnderscoreEscapingWithoutSuffixes,
    NoUTF8EscapingWithSuffixes,
    NoTranslation,
};

enum class OTLPDeltaTemporalityPolicy : uint8_t
{
    RejectWithPartialSuccess,
    RejectRequest,
};

enum class OTLPMetricKind : uint8_t
{
    Unknown,
    Gauge,
    MonotonicCounter,
    NonMonotonicCounter,
    Histogram,
    ExponentialHistogram,
    Summary,
};

struct OTLPTranslationSettings
{
    OTLPTranslationStrategy translation_strategy = OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes;
    String metric_namespace;

    bool promote_all_resource_attributes = false;
    Strings promote_resource_attributes;
    Strings ignore_resource_attributes;
    bool keep_identifying_resource_attributes = false;
    bool disable_target_info = false;

    bool promote_scope_metadata = false;
    bool convert_histograms_to_nhcb = false;

    bool label_name_underscore_sanitization = true;
    bool label_name_preserve_multiple_underscores = true;

    OTLPDeltaTemporalityPolicy delta_temporality_policy = OTLPDeltaTemporalityPolicy::RejectWithPartialSuccess;
    UInt64 lookback_delta_ms = 300'000;

    [[nodiscard]] bool shouldEscape() const
    {
        return translation_strategy == OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes
            || translation_strategy == OTLPTranslationStrategy::UnderscoreEscapingWithoutSuffixes;
    }

    [[nodiscard]] bool shouldAddSuffixes() const
    {
        return translation_strategy == OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes
            || translation_strategy == OTLPTranslationStrategy::NoUTF8EscapingWithSuffixes;
    }
};

OTLPTranslationStrategy parseOTLPTranslationStrategy(std::string_view value);
OTLPDeltaTemporalityPolicy parseOTLPDeltaTemporalityPolicy(std::string_view value);

/// Translates an OTLP metric name, unit, and kind into a Prometheus metric name according to `settings`.
/// Throws `BAD_ARGUMENTS` if the resulting name is empty or contains only underscores.
String translateOTLPMetricName(
    std::string_view name,
    std::string_view unit,
    OTLPMetricKind kind,
    const OTLPTranslationSettings & settings);

/// Translates an OTLP UCUM unit string into Prometheus metadata unit format.
String translateOTLPUnit(std::string_view unit, bool utf8_allowed);

/// Returns true when `label` is already valid under `settings` and `translateOTLPLabelName` would return it unchanged.
inline bool isAlreadyValidOTLPLabelName(std::string_view label, const OTLPTranslationSettings & settings)
{
    if (label.empty())
        return false;

    if (!settings.shouldEscape())
    {
        for (char c : label)
        {
            if (c != '_')
                return true;
        }
        return false;
    }

    const char first = label.front();
    if (isNumericASCII(first))
        return false;
    if (settings.label_name_underscore_sanitization && first == '_' && !label.starts_with("__"))
        return false;

    bool has_non_underscore = false;
    for (char c : label)
    {
        if (isAlphaNumericASCII(c))
            has_non_underscore = true;
        else if (c != '_')
            return false;
    }
    if (!has_non_underscore)
        return false;

    if (!settings.label_name_preserve_multiple_underscores)
    {
        const bool is_reserved = label.size() >= 4 && label.starts_with("__") && label.ends_with("__");
        const std::string_view body = is_reserved ? label.substr(2, label.size() - 4) : label;
        if (body.contains("__"))
            return false;
    }

    return true;
}

/// Translates an OTLP attribute key into a Prometheus label name according to `settings`.
/// Throws `BAD_ARGUMENTS` if the label name is empty or invalid.
String translateOTLPLabelName(std::string_view label, const OTLPTranslationSettings & settings);

/// Formats a floating-point histogram bound (`le`) or summary quantile (`quantile`) label value
/// into `buf` without heap allocation, returning a view of `buf` or a static literal.
std::string_view formatPrometheusFloatToBuffer(Float64 value, char * buf, size_t cap);

/// Formats a floating-point histogram bound (`le`) or summary quantile (`quantile`) label value
/// matching Go's `strconv.FormatFloat(v, 'f', -1, 64)`.
String formatPrometheusFloatLabelValue(Float64 value);

#if USE_OPENTELEMETRY_PROTOBUFS
/// Serializes an OTLP `AnyValue` to its UTF-8 string representation matching OTel `pcommon.Value.AsString()`.
String otlpAnyValueToString(const opentelemetry::proto::common::v1::AnyValue & value);
#endif

}
