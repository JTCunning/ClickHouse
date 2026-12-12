#pragma once

#include <array>
#include <optional>
#include <string_view>

#include <base/types.h>


namespace DB
{

struct PartitionTierSpec
{
    UInt64 max_age_seconds = 0;
    UInt32 tier0_hours = 1;
    std::optional<UInt64> index_granularity;
    std::optional<UInt64> index_granularity_bytes;

    bool operator==(const PartitionTierSpec &) const = default;
};

struct PartitionTierRollupPolicy
{
    static constexpr size_t NUM_TIERS = 3;
    static constexpr const char * DEFAULT_TIER_COLUMN_NAME = "_tier";
    static constexpr const char * DEFAULT_TIME_SERIES_SPEC = "6h:3h:64:65536,4d:1d:64:65536,inf:1mo:256:262144";

    String tier_column_name = DEFAULT_TIER_COLUMN_NAME;
    std::array<PartitionTierSpec, NUM_TIERS> tiers{};

    static std::optional<PartitionTierRollupPolicy> tryParse(std::string_view spec, String & out_error);
    static PartitionTierRollupPolicy parse(std::string_view spec);

    [[nodiscard]] UInt8 selectTierForTimestamp(Int64 bucket_seconds, Int64 now_seconds) const;
    [[nodiscard]] bool isChildWindowExpired(UInt8 tier, UInt64 window_id, Int64 now_seconds) const;
    [[nodiscard]] bool isParentMonthClosed(UInt64 parent_month_id, Int64 now_seconds) const;

    static constexpr UInt64 getParentWindowId(UInt64 child_window_id)
    {
        return child_window_id / 100;
    }

    bool operator==(const PartitionTierRollupPolicy &) const = default;
};

}
