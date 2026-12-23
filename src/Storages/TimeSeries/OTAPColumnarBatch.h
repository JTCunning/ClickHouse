#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <cstdint>
#include <string_view>


namespace DB
{

enum class OTAPAttributeValueType : UInt8
{
    Empty = 0,
    Str = 1,
    Int = 2,
    Double = 3,
    Bool = 4,
    Map = 5,
    Slice = 6,
    Bytes = 7,
};

enum class OTAPMetricType : UInt8
{
    Empty = 0,
    Gauge = 1,
    Sum = 2,
    Histogram = 3,
    ExponentialHistogram = 4,
    Summary = 5,
};

enum class OTAPAggregationTemporality : Int32
{
    Unspecified = 0,
    Delta = 1,
    Cumulative = 2,
};

struct OTAPNullBitmapView
{
    const UInt8 * bitmap = nullptr;
    Int64 offset = 0;

    [[nodiscard]] bool isNull(size_t row) const
    {
        if (!bitmap)
            return false;
        const size_t bit_index = static_cast<size_t>(offset) + row;
        return ((bitmap[bit_index >> 3] >> (bit_index & 7)) & 1U) == 0;
    }
};

struct OTAPStringColumnView
{
    size_t num_rows = 0;
    OTAPNullBitmapView nulls;

    /// Plain Utf8 / Binary buffers when `dict_offsets == nullptr`.
    const Int32 * plain_offsets = nullptr;
    const char * plain_bytes = nullptr;
    Int64 plain_offset = 0;

    /// Dictionary buffers when `dict_offsets != nullptr`.
    const void * dict_indices = nullptr;
    Int64 dict_indices_offset = 0;
    UInt8 dict_index_bits = 0;
    bool dict_index_signed = false;

    const Int32 * dict_offsets = nullptr;
    const char * dict_bytes = nullptr;
    size_t dict_size = 0;
    OTAPNullBitmapView dict_nulls;
    UInt64 dict_generation = 0;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
    [[nodiscard]] bool isDictionary() const { return dict_offsets != nullptr; }

    [[nodiscard]] bool isNull(size_t row) const
    {
        if (row >= num_rows)
            return true;
        if (nulls.isNull(row))
            return true;
        if (isDictionary())
        {
            const UInt32 idx = dictIndexAt(row);
            return idx >= dict_size || dict_nulls.isNull(idx);
        }
        return plain_offsets == nullptr;
    }

    [[nodiscard]] UInt32 dictIndexAt(size_t row) const
    {
        const size_t pos = static_cast<size_t>(dict_indices_offset) + row;
        switch (dict_index_bits)
        {
            case 8:
            {
                if (dict_index_signed)
                {
                    const auto v = reinterpret_cast<const Int8 *>(dict_indices)[pos];
                    return v < 0 ? static_cast<UInt32>(dict_size) : static_cast<UInt32>(v);
                }
                return reinterpret_cast<const UInt8 *>(dict_indices)[pos];
            }
            case 16:
            {
                if (dict_index_signed)
                {
                    const auto v = unalignedLoad<Int16>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(Int16));
                    return v < 0 ? static_cast<UInt32>(dict_size) : static_cast<UInt32>(v);
                }
                return unalignedLoad<UInt16>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(UInt16));
            }
            case 32:
            {
                if (dict_index_signed)
                {
                    const auto v = unalignedLoad<Int32>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(Int32));
                    return v < 0 ? static_cast<UInt32>(dict_size) : static_cast<UInt32>(v);
                }
                return unalignedLoad<UInt32>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(UInt32));
            }
            default:
                return static_cast<UInt32>(dict_size);
        }
    }

    [[nodiscard]] std::string_view dictEntry(UInt32 idx) const
    {
        if (!dict_offsets || idx >= dict_size)
            return {};
        const Int32 start = dict_offsets[idx];
        const Int32 end = dict_offsets[idx + 1];
        if (end < start)
            return {};
        return std::string_view(dict_bytes + start, static_cast<size_t>(end - start));
    }

    [[nodiscard]] std::string_view stringAt(size_t row) const
    {
        if (isNull(row))
            return {};
        if (isDictionary())
            return dictEntry(dictIndexAt(row));
        const size_t pos = static_cast<size_t>(plain_offset) + row;
        const Int32 start = plain_offsets[pos];
        const Int32 end = plain_offsets[pos + 1];
        if (end < start)
            return {};
        return std::string_view(plain_bytes + start, static_cast<size_t>(end - start));
    }
};

template <typename T>
struct OTAPPrimitiveColumnView
{
    size_t num_rows = 0;
    OTAPNullBitmapView nulls;

    const T * plain_values = nullptr;
    Int64 plain_offset = 0;

    const void * dict_indices = nullptr;
    Int64 dict_indices_offset = 0;
    UInt8 dict_index_bits = 0;
    bool dict_index_signed = false;
    const T * dict_values = nullptr;
    size_t dict_size = 0;
    OTAPNullBitmapView dict_nulls;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
    [[nodiscard]] bool isDictionary() const { return dict_values != nullptr; }

    [[nodiscard]] UInt32 dictIndexAt(size_t row) const
    {
        const size_t pos = static_cast<size_t>(dict_indices_offset) + row;
        switch (dict_index_bits)
        {
            case 8:
                return dict_index_signed
                    ? static_cast<UInt32>(reinterpret_cast<const Int8 *>(dict_indices)[pos])
                    : static_cast<UInt32>(reinterpret_cast<const UInt8 *>(dict_indices)[pos]);
            case 16:
                return dict_index_signed
                    ? static_cast<UInt32>(unalignedLoad<Int16>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(Int16)))
                    : static_cast<UInt32>(unalignedLoad<UInt16>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(UInt16)));
            case 32:
                return unalignedLoad<UInt32>(reinterpret_cast<const char *>(dict_indices) + pos * sizeof(UInt32));
            default:
                return static_cast<UInt32>(dict_size);
        }
    }

    [[nodiscard]] bool isNull(size_t row) const
    {
        if (row >= num_rows || nulls.isNull(row))
            return true;
        if (isDictionary())
        {
            const UInt32 idx = dictIndexAt(row);
            return idx >= dict_size || dict_nulls.isNull(idx);
        }
        return plain_values == nullptr;
    }

    [[nodiscard]] T valueAt(size_t row) const
    {
        if (isNull(row))
            return T{};
        if (isDictionary())
            return dict_values[dictIndexAt(row)];
        return unalignedLoad<T>(reinterpret_cast<const char *>(plain_values) + (static_cast<size_t>(plain_offset) + row) * sizeof(T));
    }
};

struct OTAPBoolColumnView
{
    size_t num_rows = 0;
    OTAPNullBitmapView nulls;
    const UInt8 * bits = nullptr;
    Int64 offset = 0;

    [[nodiscard]] bool empty() const { return num_rows == 0; }

    [[nodiscard]] bool isNull(size_t row) const
    {
        return row >= num_rows || !bits || nulls.isNull(row);
    }

    [[nodiscard]] bool valueAt(size_t row) const
    {
        if (isNull(row))
            return false;
        const size_t bit_index = static_cast<size_t>(offset) + row;
        return ((bits[bit_index >> 3] >> (bit_index & 7)) & 1U) != 0;
    }
};

template <typename T>
struct OTAPListPrimitiveView
{
    size_t num_rows = 0;
    OTAPNullBitmapView nulls;
    const Int32 * list_offsets = nullptr;
    Int64 list_offset = 0;
    const T * values = nullptr;
    Int64 values_offset = 0;
    size_t values_len = 0;

    [[nodiscard]] bool empty() const { return num_rows == 0 || !list_offsets; }

    [[nodiscard]] bool isNull(size_t row) const
    {
        return row >= num_rows || !list_offsets || nulls.isNull(row);
    }

    [[nodiscard]] std::pair<size_t, size_t> rangeAt(size_t row) const
    {
        if (isNull(row) || !values)
            return {0, 0};
        const size_t pos = static_cast<size_t>(list_offset) + row;
        const Int32 start = list_offsets[pos];
        const Int32 end = list_offsets[pos + 1];
        if (start < 0 || end < start)
            return {0, 0};
        const size_t s = static_cast<size_t>(values_offset) + static_cast<size_t>(start);
        const size_t e = static_cast<size_t>(values_offset) + static_cast<size_t>(end);
        if (e > static_cast<size_t>(values_offset) + values_len)
            return {0, 0};
        return {s, e};
    }

    [[nodiscard]] T valueAtIndex(size_t idx) const
    {
        return unalignedLoad<T>(reinterpret_cast<const char *>(values) + idx * sizeof(T));
    }
};

struct OTAPQuantileListView
{
    size_t num_rows = 0;
    OTAPNullBitmapView nulls;
    const Int32 * list_offsets = nullptr;
    Int64 list_offset = 0;
    const Float64 * quantiles = nullptr;
    const Float64 * values = nullptr;
    Int64 child_offset = 0;
    size_t child_len = 0;

    [[nodiscard]] bool empty() const { return num_rows == 0 || !list_offsets || !quantiles || !values; }

    [[nodiscard]] std::pair<size_t, size_t> rangeAt(size_t row) const
    {
        if (row >= num_rows || !list_offsets || nulls.isNull(row))
            return {0, 0};
        const size_t pos = static_cast<size_t>(list_offset) + row;
        const Int32 start = list_offsets[pos];
        const Int32 end = list_offsets[pos + 1];
        if (start < 0 || end < start)
            return {0, 0};
        const size_t s = static_cast<size_t>(child_offset) + static_cast<size_t>(start);
        const size_t e = static_cast<size_t>(child_offset) + static_cast<size_t>(end);
        if (e > static_cast<size_t>(child_offset) + child_len)
            return {0, 0};
        return {s, e};
    }
};

struct OTAPAttributesTableView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt32> parent_ids;
    OTAPStringColumnView keys;
    OTAPPrimitiveColumnView<UInt8> types;
    OTAPStringColumnView str_values;
    OTAPPrimitiveColumnView<Int64> int_values;
    OTAPPrimitiveColumnView<Float64> double_values;
    OTAPBoolColumnView bool_values;
    OTAPStringColumnView bytes_values;
    /// Decoded JSON strings for CBOR-encoded `Map` (5) and `Slice` (6) rows; empty for other rows.
    VectorWithMemoryTracking<String> cbor_json_values;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPUnivariateMetricsView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt16> ids;
    VectorWithMemoryTracking<UInt16> resource_ids;
    VectorWithMemoryTracking<UInt8> has_resource_id;
    VectorWithMemoryTracking<UInt16> scope_ids;
    VectorWithMemoryTracking<UInt8> has_scope_id;
    OTAPStringColumnView scope_names;
    OTAPStringColumnView scope_versions;
    OTAPStringColumnView schema_urls;
    OTAPPrimitiveColumnView<UInt8> metric_types;
    OTAPStringColumnView names;
    OTAPStringColumnView descriptions;
    OTAPStringColumnView units;
    OTAPPrimitiveColumnView<Int32> aggregation_temporalities;
    OTAPBoolColumnView is_monotonic;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPNumberDataPointsView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt32> ids;
    VectorWithMemoryTracking<UInt8> has_id;
    VectorWithMemoryTracking<UInt16> parent_ids;
    OTAPPrimitiveColumnView<Int64> time_unix_nano;
    OTAPPrimitiveColumnView<Int64> int_values;
    OTAPPrimitiveColumnView<Float64> double_values;
    OTAPPrimitiveColumnView<UInt32> flags;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPHistogramDataPointsView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt32> ids;
    VectorWithMemoryTracking<UInt8> has_id;
    VectorWithMemoryTracking<UInt16> parent_ids;
    OTAPPrimitiveColumnView<Int64> time_unix_nano;
    OTAPPrimitiveColumnView<UInt64> counts;
    OTAPPrimitiveColumnView<Float64> sums;
    OTAPListPrimitiveView<UInt64> bucket_counts;
    OTAPListPrimitiveView<Float64> explicit_bounds;
    OTAPPrimitiveColumnView<UInt32> flags;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPExpHistogramDataPointsView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt32> ids;
    VectorWithMemoryTracking<UInt8> has_id;
    VectorWithMemoryTracking<UInt16> parent_ids;
    OTAPPrimitiveColumnView<Int64> time_unix_nano;
    OTAPPrimitiveColumnView<UInt64> counts;
    OTAPPrimitiveColumnView<Float64> sums;
    OTAPPrimitiveColumnView<Int32> scales;
    OTAPPrimitiveColumnView<UInt64> zero_counts;
    OTAPPrimitiveColumnView<Float64> zero_thresholds;
    OTAPPrimitiveColumnView<Int32> positive_offsets;
    OTAPListPrimitiveView<UInt64> positive_bucket_counts;
    OTAPPrimitiveColumnView<Int32> negative_offsets;
    OTAPListPrimitiveView<UInt64> negative_bucket_counts;
    OTAPPrimitiveColumnView<UInt32> flags;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPSummaryDataPointsView
{
    size_t num_rows = 0;
    VectorWithMemoryTracking<UInt32> ids;
    VectorWithMemoryTracking<UInt8> has_id;
    VectorWithMemoryTracking<UInt16> parent_ids;
    OTAPPrimitiveColumnView<Int64> time_unix_nano;
    OTAPPrimitiveColumnView<UInt64> counts;
    OTAPPrimitiveColumnView<Float64> sums;
    OTAPQuantileListView quantiles;
    OTAPPrimitiveColumnView<UInt32> flags;

    [[nodiscard]] bool empty() const { return num_rows == 0; }
};

struct OTAPColumnarMetricsBatch
{
    OTAPUnivariateMetricsView metrics;
    OTAPAttributesTableView resource_attrs;
    OTAPAttributesTableView scope_attrs;
    OTAPAttributesTableView metric_attrs;

    OTAPNumberDataPointsView number_dps;
    OTAPAttributesTableView number_dp_attrs;

    OTAPHistogramDataPointsView histogram_dps;
    OTAPAttributesTableView histogram_dp_attrs;

    OTAPExpHistogramDataPointsView exp_histogram_dps;
    OTAPAttributesTableView exp_histogram_dp_attrs;

    OTAPSummaryDataPointsView summary_dps;
    OTAPAttributesTableView summary_dp_attrs;

    UInt64 dropped_exemplars = 0;
};

}
