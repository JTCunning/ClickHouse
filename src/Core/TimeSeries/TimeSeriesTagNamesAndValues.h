#pragma once

#include <base/types.h>

#include <algorithm>
#include <span>
#include <string_view>
#include <type_traits>


namespace DB
{

/// A single (tag_name, tag_value) pair referencing externally owned string storage.
struct TimeSeriesTagView
{
    std::string_view first;
    std::string_view second;

    bool operator==(const TimeSeriesTagView &) const = default;
    auto operator<=>(const TimeSeriesTagView &) const = default;
};
static_assert(std::is_trivially_copyable_v<TimeSeriesTagView>);

/// A sorted set of tags of a time series referencing externally owned storage.
using TimeSeriesTagViews = std::span<const TimeSeriesTagView>;

inline bool areTimeSeriesTagsEqual(TimeSeriesTagViews left, TimeSeriesTagViews right)
{
    return std::ranges::equal(left, right);
}

}
