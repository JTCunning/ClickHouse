#include <Storages/MergeTree/PartitionTierRollup.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <IO/ReadHelpers.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
}

namespace
{

std::string_view trimWhitespace(std::string_view s)
{
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t'))
        s.remove_prefix(1);
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t'))
        s.remove_suffix(1);
    return s;
}

bool tryParseDurationSeconds(std::string_view token, UInt64 & out_seconds)
{
    token = trimWhitespace(token);
    if (token.empty())
        return false;

    UInt64 multiplier = 1;
    if (token.ends_with("s"))
    {
        multiplier = 1;
        token.remove_suffix(1);
    }
    else if (token.ends_with("m"))
    {
        multiplier = 60;
        token.remove_suffix(1);
    }
    else if (token.ends_with("h"))
    {
        multiplier = 3600;
        token.remove_suffix(1);
    }
    else if (token.ends_with("d"))
    {
        multiplier = 86400;
        token.remove_suffix(1);
    }
    else if (token.ends_with("w"))
    {
        multiplier = 604800;
        token.remove_suffix(1);
    }

    UInt64 count = 0;
    if (!tryParse<UInt64>(count, token) || count == 0)
        return false;

    if (count > std::numeric_limits<UInt64>::max() / multiplier)
        return false;

    out_seconds = count * multiplier;
    return true;
}

bool tryParseSingleTier(std::string_view item, size_t tier_index, PartitionTierSpec & out_spec, String & out_error)
{
    item = trimWhitespace(item);
    std::array<std::string_view, 4> parts{};
    size_t num_parts = 0;

    while (!item.empty())
    {
        if (num_parts >= parts.size())
        {
            out_error = "expected `<max_age>:<window>[:<index_granularity>:<index_granularity_bytes>]`";
            return false;
        }
        const size_t colon = item.find(':');
        if (colon == std::string_view::npos)
        {
            parts[num_parts++] = trimWhitespace(item);
            break;
        }
        parts[num_parts++] = trimWhitespace(item.substr(0, colon));
        item.remove_prefix(colon + 1);
        if (item.empty())
        {
            out_error = "trailing colon in tier specification";
            return false;
        }
    }

    if (num_parts != 2 && num_parts != 4)
    {
        out_error = "expected 2 or 4 colon-separated fields per tier";
        return false;
    }

    if (tier_index + 1 < PartitionTierRollupPolicy::NUM_TIERS)
    {
        if (!tryParseDurationSeconds(parts[0], out_spec.max_age_seconds))
        {
            out_error = "invalid max_age duration in tier " + std::to_string(tier_index);
            return false;
        }
    }
    else
    {
        if (parts[0] != "inf" && parts[0] != "INF" && parts[0] != "0")
        {
            out_error = "final tier max_age must be `inf`";
            return false;
        }
        out_spec.max_age_seconds = 0;
    }

    const std::string_view win = parts[1];
    if (tier_index == 0)
    {
        if (!win.ends_with("h"))
        {
            out_error = "tier 0 window must be in hours (for example `1h` or `3h`)";
            return false;
        }
        UInt32 hours = 0;
        if (!tryParse<UInt32>(hours, win.substr(0, win.size() - 1)) || hours == 0 || hours > 12 || (24 % hours != 0))
        {
            out_error = "tier 0 window hours must divide 24 and be at most 12";
            return false;
        }
        out_spec.tier0_hours = hours;
    }
    else if (tier_index == 1)
    {
        if (win != "1d")
        {
            out_error = "tier 1 window must be `1d`";
            return false;
        }
    }
    else
    {
        if (win != "1mo" && win != "1M")
        {
            out_error = "tier 2 window must be `1mo`";
            return false;
        }
    }

    if (num_parts == 4)
    {
        UInt64 gran = 0;
        UInt64 gran_bytes = 0;
        if (!tryParse<UInt64>(gran, parts[2]) || gran == 0)
        {
            out_error = "tier index_granularity must be a positive integer";
            return false;
        }
        if (!tryParse<UInt64>(gran_bytes, parts[3]) || gran_bytes < 1024)
        {
            out_error = "tier index_granularity_bytes must be at least 1024";
            return false;
        }
        out_spec.index_granularity = gran;
        out_spec.index_granularity_bytes = gran_bytes;
    }

    return true;
}

}

std::optional<PartitionTierRollupPolicy> PartitionTierRollupPolicy::tryParse(std::string_view spec, String & out_error)
{
    spec = trimWhitespace(spec);
    if (spec.empty())
        return std::nullopt;

    PartitionTierRollupPolicy policy;
    size_t tier_idx = 0;

    while (!spec.empty())
    {
        if (tier_idx >= NUM_TIERS)
        {
            out_error = "expected exactly 3 comma-separated tiers (hourly, daily, monthly)";
            return std::nullopt;
        }
        const size_t comma = spec.find(',');
        std::string_view token = (comma == std::string_view::npos) ? spec : spec.substr(0, comma);
        if (!tryParseSingleTier(token, tier_idx, policy.tiers[tier_idx], out_error))
            return std::nullopt;
        ++tier_idx;
        if (comma == std::string_view::npos)
            break;
        spec.remove_prefix(comma + 1);
        if (spec.empty())
        {
            out_error = "trailing comma in tier policy";
            return std::nullopt;
        }
    }

    if (tier_idx != NUM_TIERS)
    {
        out_error = "expected exactly 3 comma-separated tiers (hourly, daily, monthly)";
        return std::nullopt;
    }

    return policy;
}

PartitionTierRollupPolicy PartitionTierRollupPolicy::parse(std::string_view spec)
{
    String error;
    auto parsed = tryParse(spec, error);
    if (!parsed)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Invalid partition tier policy '{}': {}", spec, error);
    return *parsed;
}

UInt8 PartitionTierRollupPolicy::selectTierForTimestamp(Int64 bucket_seconds, Int64 now_seconds) const
{
    const auto & utc_lut = DateLUT::instance("UTC");
    const auto clamped = static_cast<time_t>(std::clamp<Int64>(bucket_seconds, 0, std::numeric_limits<UInt32>::max()));

    const UInt16 year = utc_lut.toYear(clamped);
    const UInt8 month = utc_lut.toMonth(clamped);
    const UInt8 day = utc_lut.toDayOfMonth(clamped);

    const UInt16 next_year = (month == 12) ? static_cast<UInt16>(year + 1) : year;
    const UInt8 next_month = (month == 12) ? 1 : static_cast<UInt8>(month + 1);
    const Int64 month_end = static_cast<Int64>(utc_lut.makeDate(next_year, next_month, 1));
    if (now_seconds >= month_end && static_cast<UInt64>(now_seconds - month_end) >= tiers[1].max_age_seconds)
        return 2;

    const Int64 day_end = static_cast<Int64>(utc_lut.makeDate(year, month, day)) + 86400;
    if (now_seconds >= day_end && static_cast<UInt64>(now_seconds - day_end) >= tiers[0].max_age_seconds)
        return 1;

    return 0;
}

bool PartitionTierRollupPolicy::isChildWindowExpired(UInt8 tier, UInt64 window_id, Int64 now_seconds) const
{
    if (tier >= NUM_TIERS - 1)
        return false;

    const auto & utc_lut = DateLUT::instance("UTC");
    const UInt64 parent_id = getParentWindowId(window_id);

    if (tier == 0)
    {
        const UInt64 year = parent_id / 10000;
        const UInt64 month = (parent_id / 100) % 100;
        const UInt64 day = parent_id % 100;
        if (year < 1970 || year > 2106 || month < 1 || month > 12 || day < 1 || day > 31)
            return false;

        const Int64 day_end = static_cast<Int64>(utc_lut.makeDate(static_cast<UInt16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day))) + 86400;
        return now_seconds >= day_end && static_cast<UInt64>(now_seconds - day_end) >= tiers[0].max_age_seconds;
    }

    const UInt64 year = parent_id / 100;
    const UInt64 month = parent_id % 100;
    if (year < 1970 || year > 2106 || month < 1 || month > 12)
        return false;

    const UInt16 next_year = (month == 12) ? static_cast<UInt16>(year + 1) : static_cast<UInt16>(year);
    const UInt8 next_month = (month == 12) ? 1 : static_cast<UInt8>(month + 1);
    const Int64 month_end = static_cast<Int64>(utc_lut.makeDate(next_year, next_month, 1));
    return now_seconds >= month_end && static_cast<UInt64>(now_seconds - month_end) >= tiers[1].max_age_seconds;
}

}
