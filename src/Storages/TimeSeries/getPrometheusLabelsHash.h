#pragma once

#include <base/types.h>

#include <span>
#include <string_view>
#include <utility>


namespace DB
{

/// Returns `labels.Hash()` of the default stringlabels build of Prometheus 3.5 for labels sorted by name:
/// XXH64 of the names and values, each prefixed with its length.
UInt64 getPrometheusLabelsHash(std::span<const std::pair<std::string_view, std::string_view>> sorted_labels);

}
