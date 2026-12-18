#include <Storages/TimeSeries/OTLPMetricsTranslation.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#if USE_OPENTELEMETRY_PROTOBUFS
#include <opentelemetry/proto/common/v1/common.pb.h>
#endif

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstring>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

constexpr std::array<std::pair<std::string_view, std::string_view>, 24> UNIT_MAP = {{
    {"d", "days"},
    {"h", "hours"},
    {"min", "minutes"},
    {"s", "seconds"},
    {"ms", "milliseconds"},
    {"us", "microseconds"},
    {"ns", "nanoseconds"},
    {"By", "bytes"},
    {"KiBy", "kibibytes"},
    {"MiBy", "mebibytes"},
    {"GiBy", "gibibytes"},
    {"TiBy", "tibibytes"},
    {"KBy", "kilobytes"},
    {"MBy", "megabytes"},
    {"GBy", "gigabytes"},
    {"TBy", "terabytes"},
    {"m", "meters"},
    {"V", "volts"},
    {"A", "amperes"},
    {"J", "joules"},
    {"W", "watts"},
    {"g", "grams"},
    {"Cel", "celsius"},
    {"Hz", "hertz"},
}};

constexpr std::array<std::pair<std::string_view, std::string_view>, 7> PER_UNIT_MAP = {{
    {"s", "second"},
    {"m", "minute"},
    {"h", "hour"},
    {"d", "day"},
    {"w", "week"},
    {"mo", "month"},
    {"y", "year"},
}};

std::string_view lookupMainUnit(std::string_view unit)
{
    if (unit == "1")
        return "";
    if (unit == "%")
        return "percent";
    for (const auto & [otlp_unit, prom_unit] : UNIT_MAP)
    {
        if (otlp_unit == unit)
            return prom_unit;
    }
    return unit;
}

std::string_view lookupPerUnit(std::string_view unit)
{
    for (const auto & [otlp_unit, prom_unit] : PER_UNIT_MAP)
    {
        if (otlp_unit == unit)
            return prom_unit;
    }
    return unit;
}

std::string_view trimASCIIWhitespace(std::string_view s)
{
    while (!s.empty() && isWhitespaceASCII(s.front()))
        s.remove_prefix(1);
    while (!s.empty() && isWhitespaceASCII(s.back()))
        s.remove_suffix(1);
    return s;
}

bool isValidCompliantMetricByte(char c)
{
    return isAlphaNumericASCII(c) || c == ':';
}

bool isValidCompliantLabelByte(char c)
{
    return isAlphaNumericASCII(c);
}

bool hasUnderscoresOnly(std::string_view s)
{
    return std::ranges::all_of(s, [](char c) { return c == '_'; });
}

size_t utf8CharStep(std::string_view s, size_t pos)
{
    const size_t len = UTF8::seqLength(static_cast<UInt8>(s[pos]));
    return std::min(len, s.size() - pos);
}

String cleanUpUnit(std::string_view unit)
{
    String out;
    out.reserve(unit.size());
    bool prev_underscore = false;

    for (size_t i = 0; i < unit.size();)
    {
        const size_t step = utf8CharStep(unit, i);
        if (step == 1 && isValidCompliantMetricByte(unit[i]))
        {
            out.push_back(unit[i]);
            prev_underscore = false;
        }
        else if (!prev_underscore)
        {
            out.push_back('_');
            prev_underscore = true;
        }
        i += step;
    }

    if (!out.empty() && out.front() == '_')
        out.erase(out.begin());
    return out;
}

std::pair<String, String> buildUnitSuffixes(std::string_view unit)
{
    const size_t slash = unit.find('/');
    const std::string_view main_raw = trimASCIIWhitespace(slash == std::string_view::npos ? unit : unit.substr(0, slash));

    String main_suffix;
    if (!main_raw.empty() && main_raw.find_first_of("{}") == std::string_view::npos)
        main_suffix = String(lookupMainUnit(main_raw));

    String per_suffix;
    if (slash != std::string_view::npos)
    {
        const std::string_view per_raw = trimASCIIWhitespace(unit.substr(slash + 1));
        if (!per_raw.empty() && per_raw.find_first_of("{}") == std::string_view::npos)
        {
            const std::string_view mapped = lookupPerUnit(per_raw);
            if (!mapped.empty())
            {
                per_suffix.reserve(4 + mapped.size());
                per_suffix.append("per_");
                per_suffix.append(mapped);
            }
        }
    }

    return {std::move(main_suffix), std::move(per_suffix)};
}

template <typename IsKeepByte>
VectorWithMemoryTracking<String> splitTokens(std::string_view input, IsKeepByte is_keep_byte)
{
    VectorWithMemoryTracking<String> tokens;
    size_t pos = 0;
    while (pos < input.size())
    {
        while (pos < input.size())
        {
            const size_t step = utf8CharStep(input, pos);
            if (step == 1 && is_keep_byte(input[pos]))
                break;
            pos += step;
        }
        if (pos >= input.size())
            break;
        const size_t start = pos;
        while (pos < input.size())
        {
            const size_t step = utf8CharStep(input, pos);
            if (step != 1 || !is_keep_byte(input[pos]))
                break;
            pos += step;
        }
        tokens.emplace_back(input.substr(start, pos - start));
    }
    return tokens;
}

String joinTokens(const VectorWithMemoryTracking<String> & tokens)
{
    if (tokens.empty())
        return {};
    size_t total_len = tokens.size() - 1;
    for (const auto & token : tokens)
        total_len += token.size();
    String res;
    res.reserve(total_len);
    for (size_t i = 0; i < tokens.size(); ++i)
    {
        if (i > 0)
            res.push_back('_');
        res.append(tokens[i]);
    }
    return res;
}

String trimSuffixAndDelimiter(std::string_view name, std::string_view suffix)
{
    if (name.ends_with(suffix) && name.size() > suffix.size() + 1)
        return String(name.substr(0, name.size() - (suffix.size() + 1)));
    return String(name);
}

String normalizeMetricNameWithSuffixes(
    std::string_view name,
    std::string_view unit,
    OTLPMetricKind kind,
    std::string_view metric_namespace)
{
    auto tokens = splitTokens(name, isValidCompliantMetricByte);

    auto [main_raw, per_raw] = buildUnitSuffixes(unit);
    String main_unit = cleanUpUnit(main_raw);
    String per_unit = cleanUpUnit(per_raw);

    if (std::ranges::find(tokens, main_unit) != tokens.end())
        main_unit.clear();

    if (per_unit == "per_")
    {
        per_unit.clear();
    }
    else
    {
        if (per_unit.ends_with('_'))
            per_unit.pop_back();
        if (std::ranges::find(tokens, per_unit) != tokens.end())
            per_unit.clear();
    }

    if (!per_unit.empty() && main_unit.ends_with('_'))
        main_unit.pop_back();

    if (!main_unit.empty())
        tokens.push_back(std::move(main_unit));
    if (!per_unit.empty())
        tokens.push_back(std::move(per_unit));

    if (kind == OTLPMetricKind::MonotonicCounter)
    {
        std::erase(tokens, "total");
        tokens.emplace_back("total");
    }

    if (unit == "1" && kind == OTLPMetricKind::Gauge)
    {
        std::erase(tokens, "ratio");
        tokens.emplace_back("ratio");
    }

    if (!metric_namespace.empty())
        tokens.insert(tokens.begin(), String(metric_namespace));

    String normalized = joinTokens(tokens);
    if (!normalized.empty() && isNumericASCII(normalized.front()))
        normalized.insert(normalized.begin(), '_');
    return normalized;
}

String sanitizeLabelName(std::string_view name, bool preserve_multiple_underscores)
{
    if (preserve_multiple_underscores)
    {
        String out;
        out.reserve(name.size());
        for (size_t i = 0; i < name.size();)
        {
            const size_t step = utf8CharStep(name, i);
            if (step == 1 && isValidCompliantLabelByte(name[i]))
                out.push_back(name[i]);
            else
                out.push_back('_');
            i += step;
        }
        return out;
    }

    const bool is_reserved = name.size() >= 4 && name.starts_with("__") && name.ends_with("__");
    const std::string_view body = is_reserved ? name.substr(2, name.size() - 4) : name;

    String out;
    out.reserve(name.size());
    if (is_reserved)
        out.append("__");

    bool prev_underscore = false;
    for (size_t i = 0; i < body.size();)
    {
        const size_t step = utf8CharStep(body, i);
        if (step == 1 && isValidCompliantLabelByte(body[i]))
        {
            out.push_back(body[i]);
            prev_underscore = false;
        }
        else if (!prev_underscore)
        {
            out.push_back('_');
            prev_underscore = true;
        }
        i += step;
    }

    if (is_reserved)
        out.append("__");
    return out;
}

#if USE_OPENTELEMETRY_PROTOBUFS
void writeAnyValueAsJSON(const opentelemetry::proto::common::v1::AnyValue & value, WriteBuffer & out)
{
    using opentelemetry::proto::common::v1::AnyValue;
    switch (value.value_case())
    {
        case AnyValue::kStringValue:
            writeJSONString(value.string_value(), out, getDefaultFormatSettings());
            return;
        case AnyValue::kBoolValue:
            writeString(value.bool_value() ? "true" : "false", out);
            return;
        case AnyValue::kIntValue:
            writeIntText(value.int_value(), out);
            return;
        case AnyValue::kDoubleValue:
            writeFloatText(value.double_value(), out);
            return;
        case AnyValue::kBytesValue:
            writeJSONString(base64Encode(value.bytes_value()), out, getDefaultFormatSettings());
            return;
        case AnyValue::kArrayValue:
        {
            writeChar('[', out);
            const auto & values = value.array_value().values();
            for (int i = 0; i < values.size(); ++i)
            {
                if (i > 0)
                    writeChar(',', out);
                writeAnyValueAsJSON(values[i], out);
            }
            writeChar(']', out);
            return;
        }
        case AnyValue::kKvlistValue:
        {
            writeChar('{', out);
            const auto & values = value.kvlist_value().values();
            for (int i = 0; i < values.size(); ++i)
            {
                if (i > 0)
                    writeChar(',', out);
                writeJSONString(values[i].key(), out, getDefaultFormatSettings());
                writeChar(':', out);
                writeAnyValueAsJSON(values[i].value(), out);
            }
            writeChar('}', out);
            return;
        }
        case AnyValue::VALUE_NOT_SET:
        default:
            writeString("null", out);
            return;
    }
}
#endif

}

OTLPTranslationStrategy parseOTLPTranslationStrategy(std::string_view value)
{
    if (value == "UnderscoreEscapingWithSuffixes")
        return OTLPTranslationStrategy::UnderscoreEscapingWithSuffixes;
    if (value == "UnderscoreEscapingWithoutSuffixes")
        return OTLPTranslationStrategy::UnderscoreEscapingWithoutSuffixes;
    if (value == "NoUTF8EscapingWithSuffixes")
        return OTLPTranslationStrategy::NoUTF8EscapingWithSuffixes;
    if (value == "NoTranslation")
        return OTLPTranslationStrategy::NoTranslation;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Unknown OTLP translation_strategy '{}' (expected UnderscoreEscapingWithSuffixes, "
        "UnderscoreEscapingWithoutSuffixes, NoUTF8EscapingWithSuffixes, or NoTranslation)",
        value);
}

OTLPDeltaTemporalityPolicy parseOTLPDeltaTemporalityPolicy(std::string_view value)
{
    if (value == "reject_with_partial_success" || value == "partial_success")
        return OTLPDeltaTemporalityPolicy::RejectWithPartialSuccess;
    if (value == "reject_request")
        return OTLPDeltaTemporalityPolicy::RejectRequest;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Unknown OTLP delta_temporality_policy '{}' (expected reject_with_partial_success or reject_request)",
        value);
}

String translateOTLPMetricName(
    std::string_view name,
    std::string_view unit,
    OTLPMetricKind kind,
    const OTLPTranslationSettings & settings)
{
    if (!settings.shouldEscape())
    {
        String out;
        if (!settings.metric_namespace.empty())
        {
            out.reserve(settings.metric_namespace.size() + 1 + name.size());
            out.append(settings.metric_namespace);
            out.push_back('_');
            out.append(name);
        }
        else
        {
            out = String(name);
        }

        if (settings.shouldAddSuffixes())
        {
            const bool add_ratio = (unit == "1" && kind == OTLPMetricKind::Gauge);
            const bool add_total = (kind == OTLPMetricKind::MonotonicCounter);
            auto [main_unit, per_unit] = buildUnitSuffixes(unit);

            if (add_ratio)
                out = trimSuffixAndDelimiter(out, "ratio");
            if (add_total)
                out = trimSuffixAndDelimiter(out, "total");
            if (!per_unit.empty())
                out = trimSuffixAndDelimiter(out, per_unit);

            if (!main_unit.empty() && !out.ends_with(main_unit))
            {
                out.push_back('_');
                out.append(main_unit);
            }
            if (!per_unit.empty())
            {
                out.push_back('_');
                out.append(per_unit);
            }
            if (add_total)
                out.append("_total");
            if (add_ratio)
                out.append("_ratio");
        }

        if (out.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP metric name '{}' normalized to an empty name", name);
        return out;
    }

    String normalized;
    if (settings.shouldAddSuffixes())
    {
        normalized = normalizeMetricNameWithSuffixes(name, unit, kind, settings.metric_namespace);
    }
    else
    {
        const auto is_keep = [](char c) { return isValidCompliantMetricByte(c) || c == '_'; };
        String metric_name = joinTokens(splitTokens(name, is_keep));
        if (!settings.metric_namespace.empty())
        {
            String ns = joinTokens(splitTokens(settings.metric_namespace, is_keep));
            normalized = ns + "_" + metric_name;
        }
        else
        {
            if (!metric_name.empty() && isNumericASCII(metric_name.front()))
                metric_name.insert(metric_name.begin(), '_');
            normalized = std::move(metric_name);
        }
    }

    if (normalized.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP metric name '{}' normalized to an empty name", name);
    if (normalized != name && hasUnderscoresOnly(normalized))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP metric name '{}' normalized to invalid name '{}'", name, normalized);

    return normalized;
}

String translateOTLPUnit(std::string_view unit, bool utf8_allowed)
{
    auto [main_unit, per_unit] = buildUnitSuffixes(unit);
    if (!utf8_allowed)
    {
        main_unit = cleanUpUnit(main_unit);
        per_unit = cleanUpUnit(per_unit);
    }

    String result;
    if (!main_unit.empty() && !per_unit.empty())
        result = main_unit + "_" + per_unit;
    else if (!main_unit.empty())
        result = std::move(main_unit);
    else
        result = std::move(per_unit);

    if (!result.empty() && result.front() == '_')
        result.erase(result.begin());
    if (!result.empty() && result.back() == '_')
        result.pop_back();
    return result;
}

String translateOTLPLabelName(std::string_view label, const OTLPTranslationSettings & settings)
{
    if (label.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP attribute name is empty");

    if (!settings.shouldEscape())
    {
        if (hasUnderscoresOnly(label))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP attribute name '{}' contains only underscores", label);
        return String(label);
    }

    String normalized = sanitizeLabelName(label, settings.label_name_preserve_multiple_underscores);
    if (normalized.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP attribute name '{}' normalized to an empty label", label);

    if (isNumericASCII(normalized.front()))
        normalized = "key_" + normalized;
    else if (settings.label_name_underscore_sanitization && normalized.starts_with('_') && !normalized.starts_with("__"))
        normalized = "key" + normalized;

    if (hasUnderscoresOnly(normalized))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTLP attribute name '{}' normalized to invalid label '{}'", label, normalized);

    return normalized;
}

std::string_view formatPrometheusFloatToBuffer(Float64 value, char * buf, size_t cap)
{
    if (std::isnan(value))
        return "NaN";
    if (std::isinf(value))
        return value > 0 ? "+Inf" : "-Inf";
    if (value == 0.0)
        return "0";

    auto [ptr, ec] = std::to_chars(buf, buf + cap, value, std::chars_format::fixed);
    if (ec == std::errc{})
        return std::string_view{buf, static_cast<size_t>(ptr - buf)};

    WriteBufferFromOwnString wb;
    writeFloatText(value, wb);
    const String fallback = wb.str();
    const size_t n = std::min(fallback.size(), cap);
    std::memcpy(buf, fallback.data(), n);
    return std::string_view{buf, n};
}

String formatPrometheusFloatLabelValue(Float64 value)
{
    char buf[512];
    return String(formatPrometheusFloatToBuffer(value, buf, sizeof(buf)));
}

#if USE_OPENTELEMETRY_PROTOBUFS
String otlpAnyValueToString(const opentelemetry::proto::common::v1::AnyValue & value)
{
    using opentelemetry::proto::common::v1::AnyValue;
    switch (value.value_case())
    {
        case AnyValue::kStringValue:
            return value.string_value();
        case AnyValue::kBoolValue:
            return value.bool_value() ? "true" : "false";
        case AnyValue::kIntValue:
            return toString(value.int_value());
        case AnyValue::kDoubleValue:
        {
            WriteBufferFromOwnString wb;
            writeFloatText(value.double_value(), wb);
            return wb.str();
        }
        case AnyValue::kBytesValue:
            return base64Encode(value.bytes_value());
        case AnyValue::kArrayValue:
        case AnyValue::kKvlistValue:
        {
            WriteBufferFromOwnString wb;
            writeAnyValueAsJSON(value, wb);
            return wb.str();
        }
        case AnyValue::VALUE_NOT_SET:
        default:
            return {};
    }
}
#endif

}
