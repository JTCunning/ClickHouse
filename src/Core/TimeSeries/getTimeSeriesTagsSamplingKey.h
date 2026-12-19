#pragma once

#include <Core/TimeSeries/TimeSeriesTagNamesAndValues.h>

#include <span>
#include <string_view>


namespace DB
{

using TimeSeriesTagNameAndValueViews = std::span<const std::pair<std::string_view, std::string_view>>;

/// Returns the sampling key for a sorted set of tags: a stable UInt64 hash derived from the tags.
/// It's intended as a deterministic sort key for sampling operations like `limitk` and `limit_ratio`.
UInt64 getTimeSeriesTagsSamplingKey(const TimeSeriesTagNamesAndValues & tags);
UInt64 getTimeSeriesTagsSamplingKey(TimeSeriesTagNameAndValueViews tags);

}
