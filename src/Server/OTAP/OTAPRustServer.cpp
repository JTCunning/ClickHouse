#include <Server/OTAP/createOTAPServer.h>

#if USE_GRPC

#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Server/IGRPCServer.h>
#include <Server/IServer.h>
#include <Server/OTAP/OTAPAuthAndRouting.h>
#include <Storages/TimeSeries/OTAPColumnarBatch.h>
#include <Storages/TimeSeries/OTelToTimeSeriesTranslator.h>

#if defined(USE_OTAP_RUST) && USE_OTAP_RUST
#include <otap_ffi.h>
#endif

#include <algorithm>
#include <cstring>
#include <string_view>


namespace ProfileEvents
{
    extern const Event OTAPReceivedBatches;
    extern const Event OTAPDroppedExemplars;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NETWORK_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

#if defined(USE_OTAP_RUST) && USE_OTAP_RUST

namespace
{
    constexpr int32_t GRPC_STATUS_OK = 0;
    constexpr int32_t GRPC_STATUS_INVALID_ARGUMENT = 3;
    constexpr int32_t GRPC_STATUS_RESOURCE_EXHAUSTED = 8;
    constexpr int32_t GRPC_STATUS_INTERNAL = 13;
    constexpr int32_t GRPC_STATUS_UNAUTHENTICATED = 16;

    constexpr int32_t PAYLOAD_RESOURCE_ATTRS = 1;
    constexpr int32_t PAYLOAD_SCOPE_ATTRS = 2;
    constexpr int32_t PAYLOAD_UNIVARIATE_METRICS = 10;
    constexpr int32_t PAYLOAD_NUMBER_DATA_POINTS = 11;
    constexpr int32_t PAYLOAD_SUMMARY_DATA_POINTS = 12;
    constexpr int32_t PAYLOAD_HISTOGRAM_DATA_POINTS = 13;
    constexpr int32_t PAYLOAD_EXP_HISTOGRAM_DATA_POINTS = 14;
    constexpr int32_t PAYLOAD_NUMBER_DP_ATTRS = 15;
    constexpr int32_t PAYLOAD_SUMMARY_DP_ATTRS = 16;
    constexpr int32_t PAYLOAD_HISTOGRAM_DP_ATTRS = 17;
    constexpr int32_t PAYLOAD_EXP_HISTOGRAM_DP_ATTRS = 18;
    constexpr int32_t PAYLOAD_METRIC_ATTRS = 26;

    struct OwnedArrowPayload
    {
        ::ArrowArray array{};
        ::ArrowSchema schema{};

        OwnedArrowPayload() = default;
        OwnedArrowPayload(const OwnedArrowPayload &) = delete;
        OwnedArrowPayload & operator=(const OwnedArrowPayload &) = delete;

        OwnedArrowPayload(OwnedArrowPayload && other) noexcept
            : array(other.array), schema(other.schema)
        {
            other.array = {};
            other.schema = {};
        }

        ~OwnedArrowPayload()
        {
            if (array.release)
                array.release(&array);
            if (schema.release)
                schema.release(&schema);
        }
    };

    int32_t exceptionCodeToGrpcStatus(int code)
    {
        if (code == ErrorCodes::AUTHENTICATION_FAILED)
            return GRPC_STATUS_UNAUTHENTICATED;
        if (code == ErrorCodes::BAD_ARGUMENTS || code == ErrorCodes::INCORRECT_DATA)
            return GRPC_STATUS_INVALID_ARGUMENT;
        if (code == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            return GRPC_STATUS_RESOURCE_EXHAUSTED;
        return GRPC_STATUS_INTERNAL;
    }

    bool parseDictIndexFormat(const char * fmt, UInt8 & bits, bool & is_signed)
    {
        if (!fmt || !fmt[0])
            return false;
        switch (fmt[0])
        {
            case 'c':
                bits = 8;
                is_signed = true;
                return true;
            case 'C':
                bits = 8;
                is_signed = false;
                return true;
            case 's':
                bits = 16;
                is_signed = true;
                return true;
            case 'S':
                bits = 16;
                is_signed = false;
                return true;
            case 'i':
                bits = 32;
                is_signed = true;
                return true;
            case 'I':
                bits = 32;
                is_signed = false;
                return true;
            default:
                return false;
        }
    }

    void checkZeroOffset(const ::ArrowArray & arr, std::string_view name)
    {
        if (arr.offset != 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Non-zero Arrow C Data offset {} in column '{}'", arr.offset, name);
    }

    OTAPStringColumnView viewStringColumn(const ::ArrowArray & arr, const ::ArrowSchema & sch, UInt64 dict_generation)
    {
        checkZeroOffset(arr, sch.name ? sch.name : "");
        OTAPStringColumnView view;
        view.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        if (arr.null_count != 0 && arr.n_buffers >= 1 && arr.buffers[0])
            view.nulls.bitmap = static_cast<const UInt8 *>(arr.buffers[0]);

        if (sch.dictionary && arr.dictionary)
        {
            UInt8 bits = 0;
            bool is_signed = false;
            if (!parseDictIndexFormat(sch.format, bits, is_signed))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow dictionary index format '{}'", sch.format ? sch.format : "");
            if (arr.n_buffers < 2)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow dictionary array missing index buffer");

            const auto & dict = *arr.dictionary;
            checkZeroOffset(dict, "dictionary");
            if (dict.n_buffers < 3)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow string dictionary missing offsets/bytes buffers");

            view.dict_indices = static_cast<const char *>(arr.buffers[1]);
            view.dict_index_bits = bits;
            view.dict_index_signed = is_signed;
            view.dict_offsets = static_cast<const Int32 *>(dict.buffers[1]);
            view.dict_bytes = static_cast<const char *>(dict.buffers[2]);
            view.dict_size = static_cast<size_t>(std::max<int64_t>(0, dict.length));
            if (dict.null_count != 0 && dict.buffers[0])
                view.dict_nulls.bitmap = static_cast<const UInt8 *>(dict.buffers[0]);
            view.dict_generation = dict_generation;
            return view;
        }

        if (arr.n_buffers < 3)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow Utf8/Binary column missing buffers");
        view.plain_offsets = static_cast<const Int32 *>(arr.buffers[1]);
        view.plain_bytes = static_cast<const char *>(arr.buffers[2]);
        return view;
    }

    template <typename T>
    OTAPPrimitiveColumnView<T> viewPrimitiveColumn(const ::ArrowArray & arr, const ::ArrowSchema & sch)
    {
        checkZeroOffset(arr, sch.name ? sch.name : "");
        OTAPPrimitiveColumnView<T> view;
        view.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        if (arr.null_count != 0 && arr.n_buffers >= 1 && arr.buffers[0])
            view.nulls.bitmap = static_cast<const UInt8 *>(arr.buffers[0]);

        if (arr.n_buffers < 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow primitive column missing data buffer");

        if (sch.dictionary && arr.dictionary)
        {
            UInt8 bits = 0;
            bool is_signed = false;
            if (!parseDictIndexFormat(sch.format, bits, is_signed))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow primitive dictionary index format");
            const auto & dict = *arr.dictionary;
            checkZeroOffset(dict, "primitive_dict");
            if (dict.n_buffers < 2)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow primitive dictionary missing value buffer");

            view.dict_indices = static_cast<const char *>(arr.buffers[1]);
            view.dict_index_bits = bits;
            view.dict_index_signed = is_signed;
            view.dict_values = static_cast<const T *>(dict.buffers[1]);
            view.dict_size = static_cast<size_t>(std::max<int64_t>(0, dict.length));
            if (dict.null_count != 0 && dict.buffers[0])
                view.dict_nulls.bitmap = static_cast<const UInt8 *>(dict.buffers[0]);
            return view;
        }

        view.plain_values = static_cast<const T *>(arr.buffers[1]);
        return view;
    }

    OTAPBoolColumnView viewBoolColumn(const ::ArrowArray & arr, const ::ArrowSchema & sch)
    {
        checkZeroOffset(arr, sch.name ? sch.name : "");
        OTAPBoolColumnView view;
        view.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        if (arr.null_count != 0 && arr.n_buffers >= 1 && arr.buffers[0])
            view.nulls.bitmap = static_cast<const UInt8 *>(arr.buffers[0]);
        if (arr.n_buffers >= 2)
            view.bits = static_cast<const UInt8 *>(arr.buffers[1]);
        return view;
    }

    template <typename T>
    OTAPListPrimitiveView<T> viewListPrimitiveColumn(const ::ArrowArray & arr, const ::ArrowSchema & sch)
    {
        checkZeroOffset(arr, sch.name ? sch.name : "");
        OTAPListPrimitiveView<T> view;
        view.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        if (arr.null_count != 0 && arr.n_buffers >= 1 && arr.buffers[0])
            view.nulls.bitmap = static_cast<const UInt8 *>(arr.buffers[0]);
        if (arr.n_buffers < 2 || arr.n_children < 1 || !arr.children[0])
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow List column missing offsets or child array");
        view.list_offsets = static_cast<const Int32 *>(arr.buffers[1]);
        const auto & child = *arr.children[0];
        checkZeroOffset(child, "list_child");
        view.values_len = static_cast<size_t>(std::max<int64_t>(0, child.length));
        if (child.n_buffers >= 2)
            view.values = static_cast<const T *>(child.buffers[1]);
        return view;
    }

    OTAPQuantileListView viewQuantileListColumn(const ::ArrowArray & arr, const ::ArrowSchema & sch)
    {
        checkZeroOffset(arr, sch.name ? sch.name : "");
        OTAPQuantileListView view;
        view.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        if (arr.null_count != 0 && arr.n_buffers >= 1 && arr.buffers[0])
            view.nulls.bitmap = static_cast<const UInt8 *>(arr.buffers[0]);
        if (arr.n_buffers < 2 || arr.n_children < 1 || sch.n_children < 1 || !arr.children[0] || !sch.children[0])
            throw Exception(ErrorCodes::INCORRECT_DATA, "Summary quantile List missing child struct");

        view.list_offsets = static_cast<const Int32 *>(arr.buffers[1]);
        const auto & st_arr = *arr.children[0];
        const auto & st_sch = *sch.children[0];
        checkZeroOffset(st_arr, "quantile_struct");
        view.child_len = static_cast<size_t>(std::max<int64_t>(0, st_arr.length));

        for (int64_t i = 0; i < st_arr.n_children && i < st_sch.n_children; ++i)
        {
            const std::string_view cname = st_sch.children[i]->name ? st_sch.children[i]->name : "";
            const auto & c_arr = *st_arr.children[i];
            checkZeroOffset(c_arr, cname);
            if (c_arr.n_buffers < 2)
                continue;
            if (cname == "quantile")
                view.quantiles = static_cast<const Float64 *>(c_arr.buffers[1]);
            else if (cname == "value")
                view.values = static_cast<const Float64 *>(c_arr.buffers[1]);
        }
        return view;
    }

    template <typename T>
    void copyDecodedIdColumn(
        const ::ArrowArray & arr,
        const ::ArrowSchema & sch,
        VectorWithMemoryTracking<T> & dst,
        VectorWithMemoryTracking<UInt8> * has_value = nullptr)
    {
        auto col = viewPrimitiveColumn<T>(arr, sch);
        dst.resize(col.num_rows);
        if (has_value)
            has_value->assign(col.num_rows, 0);
        for (size_t r = 0; r < col.num_rows; ++r)
        {
            if (col.isNull(r))
            {
                dst[r] = 0;
            }
            else
            {
                dst[r] = col.valueAt(r);
                if (has_value)
                    (*has_value)[r] = 1;
            }
        }
    }

    void populateAttributesFromCData(
        const ::ArrowArray & arr,
        const ::ArrowSchema & sch,
        const uint64_t * dict_gens,
        size_t num_gens,
        OTAPAttributesTableView & out)
    {
        out.num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));
        for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
        {
            const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
            const auto & c_arr = *arr.children[i];
            const auto & c_sch = *sch.children[i];
            const UInt64 gen = (dict_gens && static_cast<size_t>(i) < num_gens) ? dict_gens[i] : 0;

            if (name == "parent_id")
                copyDecodedIdColumn<UInt32>(c_arr, c_sch, out.parent_ids);
            else if (name == "key")
                out.keys = viewStringColumn(c_arr, c_sch, gen);
            else if (name == "type")
                out.types = viewPrimitiveColumn<UInt8>(c_arr, c_sch);
            else if (name == "str")
                out.str_values = viewStringColumn(c_arr, c_sch, gen);
            else if (name == "int")
                out.int_values = viewPrimitiveColumn<Int64>(c_arr, c_sch);
            else if (name == "double")
                out.double_values = viewPrimitiveColumn<Float64>(c_arr, c_sch);
            else if (name == "bool")
                out.bool_values = viewBoolColumn(c_arr, c_sch);
            else if (name == "bytes")
                out.bytes_values = viewStringColumn(c_arr, c_sch, gen);
            else if (name == "cbor_json")
            {
                auto col = viewStringColumn(c_arr, c_sch, 0);
                out.cbor_json_values.resize(out.num_rows);
                for (size_t r = 0; r < out.num_rows; ++r)
                {
                    if (!col.isNull(r))
                        out.cbor_json_values[r] = String(col.stringAt(r));
                }
            }
        }
    }

    void populateBatchFromCData(
        ChOtapDecodedPayload * payloads,
        size_t num_payloads,
        UInt64 dropped_exemplars,
        VectorWithMemoryTracking<OwnedArrowPayload> & owned,
        OTAPColumnarMetricsBatch & batch)
    {
        batch.dropped_exemplars = dropped_exemplars;
        owned.reserve(num_payloads);

        for (size_t p = 0; p < num_payloads; ++p)
        {
            OwnedArrowPayload holder;
            holder.array = payloads[p].array;
            holder.schema = payloads[p].schema;
            payloads[p].array = {};
            payloads[p].schema = {};
            owned.push_back(std::move(holder));

            const auto & arr = owned.back().array;
            const auto & sch = owned.back().schema;
            const uint64_t * gens = payloads[p].dict_generations;
            const size_t num_gens = payloads[p].num_columns;
            const size_t num_rows = static_cast<size_t>(std::max<int64_t>(0, arr.length));

            switch (payloads[p].payload_type)
            {
                case PAYLOAD_RESOURCE_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.resource_attrs);
                    break;
                case PAYLOAD_SCOPE_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.scope_attrs);
                    break;
                case PAYLOAD_METRIC_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.metric_attrs);
                    break;
                case PAYLOAD_NUMBER_DP_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.number_dp_attrs);
                    break;
                case PAYLOAD_HISTOGRAM_DP_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.histogram_dp_attrs);
                    break;
                case PAYLOAD_EXP_HISTOGRAM_DP_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.exp_histogram_dp_attrs);
                    break;
                case PAYLOAD_SUMMARY_DP_ATTRS:
                    populateAttributesFromCData(arr, sch, gens, num_gens, batch.summary_dp_attrs);
                    break;
                case PAYLOAD_UNIVARIATE_METRICS:
                {
                    auto & mv = batch.metrics;
                    mv.num_rows = num_rows;
                    for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
                    {
                        const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
                        const auto & c_arr = *arr.children[i];
                        const auto & c_sch = *sch.children[i];
                        const UInt64 gen = (gens && static_cast<size_t>(i) < num_gens) ? gens[i] : 0;

                        if (name == "id")
                            copyDecodedIdColumn<UInt16>(c_arr, c_sch, mv.ids);
                        else if (name == "resource")
                        {
                            for (int64_t j = 0; j < c_arr.n_children && j < c_sch.n_children; ++j)
                            {
                                const std::string_view rname = c_sch.children[j]->name ? c_sch.children[j]->name : "";
                                if (rname == "id")
                                    copyDecodedIdColumn<UInt16>(*c_arr.children[j], *c_sch.children[j], mv.resource_ids, &mv.has_resource_id);
                            }
                        }
                        else if (name == "scope")
                        {
                            for (int64_t j = 0; j < c_arr.n_children && j < c_sch.n_children; ++j)
                            {
                                const std::string_view sname = c_sch.children[j]->name ? c_sch.children[j]->name : "";
                                if (sname == "id")
                                    copyDecodedIdColumn<UInt16>(*c_arr.children[j], *c_sch.children[j], mv.scope_ids, &mv.has_scope_id);
                                else if (sname == "name")
                                    mv.scope_names = viewStringColumn(*c_arr.children[j], *c_sch.children[j], 0);
                                else if (sname == "version")
                                    mv.scope_versions = viewStringColumn(*c_arr.children[j], *c_sch.children[j], 0);
                            }
                        }
                        else if (name == "schema_url")
                            mv.schema_urls = viewStringColumn(c_arr, c_sch, gen);
                        else if (name == "metric_type")
                            mv.metric_types = viewPrimitiveColumn<UInt8>(c_arr, c_sch);
                        else if (name == "name")
                            mv.names = viewStringColumn(c_arr, c_sch, gen);
                        else if (name == "description")
                            mv.descriptions = viewStringColumn(c_arr, c_sch, gen);
                        else if (name == "unit")
                            mv.units = viewStringColumn(c_arr, c_sch, gen);
                        else if (name == "aggregation_temporality")
                            mv.aggregation_temporalities = viewPrimitiveColumn<Int32>(c_arr, c_sch);
                        else if (name == "is_monotonic")
                            mv.is_monotonic = viewBoolColumn(c_arr, c_sch);
                    }
                    break;
                }
                case PAYLOAD_NUMBER_DATA_POINTS:
                {
                    auto & dv = batch.number_dps;
                    dv.num_rows = num_rows;
                    for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
                    {
                        const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
                        const auto & c_arr = *arr.children[i];
                        const auto & c_sch = *sch.children[i];
                        if (name == "id")
                            copyDecodedIdColumn<UInt32>(c_arr, c_sch, dv.ids, &dv.has_id);
                        else if (name == "parent_id")
                            copyDecodedIdColumn<UInt16>(c_arr, c_sch, dv.parent_ids);
                        else if (name == "time_unix_nano")
                            dv.time_unix_nano = viewPrimitiveColumn<Int64>(c_arr, c_sch);
                        else if (name == "int_value")
                            dv.int_values = viewPrimitiveColumn<Int64>(c_arr, c_sch);
                        else if (name == "double_value")
                            dv.double_values = viewPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "flags")
                            dv.flags = viewPrimitiveColumn<UInt32>(c_arr, c_sch);
                    }
                    break;
                }
                case PAYLOAD_HISTOGRAM_DATA_POINTS:
                {
                    auto & hv = batch.histogram_dps;
                    hv.num_rows = num_rows;
                    for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
                    {
                        const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
                        const auto & c_arr = *arr.children[i];
                        const auto & c_sch = *sch.children[i];
                        if (name == "id")
                            copyDecodedIdColumn<UInt32>(c_arr, c_sch, hv.ids, &hv.has_id);
                        else if (name == "parent_id")
                            copyDecodedIdColumn<UInt16>(c_arr, c_sch, hv.parent_ids);
                        else if (name == "time_unix_nano")
                            hv.time_unix_nano = viewPrimitiveColumn<Int64>(c_arr, c_sch);
                        else if (name == "count")
                            hv.counts = viewPrimitiveColumn<UInt64>(c_arr, c_sch);
                        else if (name == "sum")
                            hv.sums = viewPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "bucket_counts")
                            hv.bucket_counts = viewListPrimitiveColumn<UInt64>(c_arr, c_sch);
                        else if (name == "explicit_bounds")
                            hv.explicit_bounds = viewListPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "flags")
                            hv.flags = viewPrimitiveColumn<UInt32>(c_arr, c_sch);
                    }
                    break;
                }
                case PAYLOAD_EXP_HISTOGRAM_DATA_POINTS:
                {
                    auto & eh = batch.exp_histogram_dps;
                    eh.num_rows = num_rows;
                    for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
                    {
                        const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
                        const auto & c_arr = *arr.children[i];
                        const auto & c_sch = *sch.children[i];
                        if (name == "id")
                            copyDecodedIdColumn<UInt32>(c_arr, c_sch, eh.ids, &eh.has_id);
                        else if (name == "parent_id")
                            copyDecodedIdColumn<UInt16>(c_arr, c_sch, eh.parent_ids);
                        else if (name == "time_unix_nano")
                            eh.time_unix_nano = viewPrimitiveColumn<Int64>(c_arr, c_sch);
                        else if (name == "count")
                            eh.counts = viewPrimitiveColumn<UInt64>(c_arr, c_sch);
                        else if (name == "sum")
                            eh.sums = viewPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "scale")
                            eh.scales = viewPrimitiveColumn<Int32>(c_arr, c_sch);
                        else if (name == "zero_count")
                            eh.zero_counts = viewPrimitiveColumn<UInt64>(c_arr, c_sch);
                        else if (name == "zero_threshold")
                            eh.zero_thresholds = viewPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "positive")
                        {
                            for (int64_t j = 0; j < c_arr.n_children && j < c_sch.n_children; ++j)
                            {
                                const std::string_view pname = c_sch.children[j]->name ? c_sch.children[j]->name : "";
                                if (pname == "offset")
                                    eh.positive_offsets = viewPrimitiveColumn<Int32>(*c_arr.children[j], *c_sch.children[j]);
                                else if (pname == "bucket_counts")
                                    eh.positive_bucket_counts = viewListPrimitiveColumn<UInt64>(*c_arr.children[j], *c_sch.children[j]);
                            }
                        }
                        else if (name == "negative")
                        {
                            for (int64_t j = 0; j < c_arr.n_children && j < c_sch.n_children; ++j)
                            {
                                const std::string_view nname = c_sch.children[j]->name ? c_sch.children[j]->name : "";
                                if (nname == "offset")
                                    eh.negative_offsets = viewPrimitiveColumn<Int32>(*c_arr.children[j], *c_sch.children[j]);
                                else if (nname == "bucket_counts")
                                    eh.negative_bucket_counts = viewListPrimitiveColumn<UInt64>(*c_arr.children[j], *c_sch.children[j]);
                            }
                        }
                        else if (name == "flags")
                            eh.flags = viewPrimitiveColumn<UInt32>(c_arr, c_sch);
                    }
                    break;
                }
                case PAYLOAD_SUMMARY_DATA_POINTS:
                {
                    auto & sv = batch.summary_dps;
                    sv.num_rows = num_rows;
                    for (int64_t i = 0; i < arr.n_children && i < sch.n_children; ++i)
                    {
                        const std::string_view name = sch.children[i]->name ? sch.children[i]->name : "";
                        const auto & c_arr = *arr.children[i];
                        const auto & c_sch = *sch.children[i];
                        if (name == "id")
                            copyDecodedIdColumn<UInt32>(c_arr, c_sch, sv.ids, &sv.has_id);
                        else if (name == "parent_id")
                            copyDecodedIdColumn<UInt16>(c_arr, c_sch, sv.parent_ids);
                        else if (name == "time_unix_nano")
                            sv.time_unix_nano = viewPrimitiveColumn<Int64>(c_arr, c_sch);
                        else if (name == "count")
                            sv.counts = viewPrimitiveColumn<UInt64>(c_arr, c_sch);
                        else if (name == "sum")
                            sv.sums = viewPrimitiveColumn<Float64>(c_arr, c_sch);
                        else if (name == "quantile")
                            sv.quantiles = viewQuantileListColumn(c_arr, c_sch);
                        else if (name == "flags")
                            sv.flags = viewPrimitiveColumn<UInt32>(c_arr, c_sch);
                    }
                    break;
                }
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported OTAP metrics payload type {}", payloads[p].payload_type);
            }
        }
    }

    struct RustStreamState
    {
        OTAPStreamSession session;
        OTelToTimeSeriesTranslator translator;

        explicit RustStreamState(OTAPStreamSession session_)
            : session(std::move(session_))
            , translator(session.translator_config)
        {
        }
    };

    class OTAPRustServer final : public IGRPCServer
    {
    public:
        OTAPRustServer(IServer & iserver_, const Poco::Net::SocketAddress & address_to_listen_)
            : iserver(iserver_)
            , address_to_listen(address_to_listen_)
            , logger(getLogger("OTAPRustServer"))
        {
        }

        ~OTAPRustServer() override
        {
            stop();
        }

        void start() override
        {
            const auto & cfg = iserver.config();
            const String host = address_to_listen.host().toString();
            const String cert_file = cfg.getBool("otap.enable_ssl", false)
                ? cfg.getString("otap.ssl_cert_file", cfg.getString("openSSL.server.certificateFile", ""))
                : String{};
            const String key_file = cfg.getBool("otap.enable_ssl", false)
                ? cfg.getString("otap.ssl_key_file", cfg.getString("openSSL.server.privateKeyFile", ""))
                : String{};

            ChOtapServerConfig rust_cfg{};
            rust_cfg.listen_addr = host.data();
            rust_cfg.listen_addr_len = host.size();
            rust_cfg.listen_port = address_to_listen.port();
            rust_cfg.max_message_size_bytes = static_cast<size_t>(cfg.getUInt64("otap.max_receive_message_size", 64ULL * 1024ULL * 1024ULL));
            rust_cfg.max_stream_memory_bytes = static_cast<size_t>(cfg.getUInt64("otap.max_stream_memory_bytes", 128ULL * 1024ULL * 1024ULL));
            rust_cfg.worker_threads = static_cast<size_t>(cfg.getUInt64("otap.worker_threads", 0));
            rust_cfg.tls_cert_file = cert_file.data();
            rust_cfg.tls_cert_file_len = cert_file.size();
            rust_cfg.tls_key_file = key_file.data();
            rust_cfg.tls_key_file_len = key_file.size();

            ChOtapCallbacks cbs{};
            cbs.on_stream_open = &OTAPRustServer::onStreamOpen;
            cbs.on_stream_batch = &OTAPRustServer::onStreamBatch;
            cbs.on_stream_close = &OTAPRustServer::onStreamClose;

            char * err_str = nullptr;
            const int32_t rc = ch_otap_rust_server_start(&rust_cfg, &cbs, this, &rust_server, &err_str);
            if (rc != 0 || !rust_server)
            {
                String err_msg = err_str ? String(err_str) : "Unknown OTAP Rust server start failure";
                if (err_str)
                    ch_otap_rust_free_string(err_str);
                throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to start OTAP Rust server on {}: {}", address_to_listen.toString(), err_msg);
            }

            LOG_INFO(logger, "Listening for OTAP (Rust) on {}:{}", host, ch_otap_rust_server_bound_port(rust_server));
        }

        void stop() override
        {
            if (rust_server)
            {
                ch_otap_rust_server_stop(rust_server);
                rust_server = nullptr;
            }
        }

        [[nodiscard]] UInt16 portNumber() const override
        {
            return rust_server ? ch_otap_rust_server_bound_port(rust_server) : address_to_listen.port();
        }

        [[nodiscard]] size_t currentConnections() const override
        {
            return rust_server ? ch_otap_rust_server_active_streams(rust_server) : 0;
        }

        [[nodiscard]] size_t currentThreads() const override
        {
            return currentConnections();
        }

    private:
        static int32_t onStreamOpen(
            void * server_ctx,
            const char * peer_addr_ptr,
            size_t peer_addr_len,
            const ChOtapHeader * headers,
            size_t num_headers,
            void ** out_stream_ctx,
            char * err_buf,
            size_t err_buf_len)
        {
            DB::setThreadName(ThreadName::OTAP_SERVER);
            std::optional<ThreadStatus> thread_status;
            if (!CurrentThread::isInitialized())
                thread_status.emplace();

            auto * self = static_cast<OTAPRustServer *>(server_ctx);
            try
            {
                OTAPHeaderMap hdr_map;
                for (size_t i = 0; i < num_headers; ++i)
                {
                    if (headers[i].key_ptr && headers[i].val_ptr)
                        hdr_map.emplace(
                            String(headers[i].key_ptr, headers[i].key_len),
                            String(headers[i].val_ptr, headers[i].val_len));
                }

                Poco::Net::SocketAddress peer_addr;
                if (peer_addr_ptr && peer_addr_len > 0)
                {
                    try
                    {
                        peer_addr = Poco::Net::SocketAddress(String(peer_addr_ptr, peer_addr_len));
                    }
                    catch (...)
                    {
                        peer_addr = Poco::Net::SocketAddress("127.0.0.1", 0);
                    }
                }

                auto session = openOTAPStreamSession(self->iserver, hdr_map, peer_addr);
                *out_stream_ctx = new RustStreamState(std::move(session));
                return GRPC_STATUS_OK;
            }
            catch (const Exception & e)
            {
                if (err_buf && err_buf_len > 0)
                {
                    const auto n = std::min(e.message().size(), err_buf_len - 1);
                    memcpy(err_buf, e.message().data(), n);
                    err_buf[n] = '\0';
                }
                return exceptionCodeToGrpcStatus(e.code());
            }
            catch (const std::exception & e)
            {
                if (err_buf && err_buf_len > 0)
                {
                    const std::string_view sv(e.what());
                    const auto n = std::min(sv.size(), err_buf_len - 1);
                    memcpy(err_buf, sv.data(), n);
                    err_buf[n] = '\0';
                }
                return GRPC_STATUS_INTERNAL;
            }
        }

        static void onStreamBatch(
            void * /*server_ctx*/,
            void * stream_ctx,
            int64_t /*batch_id*/,
            ChOtapDecodedPayload * payloads,
            size_t num_payloads,
            uint64_t dropped_exemplars,
            ChOtapBatchCompletion * completion)
        {
            DB::setThreadName(ThreadName::OTAP_SERVER);
            std::optional<ThreadStatus> thread_status;
            if (!CurrentThread::isInitialized())
                thread_status.emplace();

            auto * st = static_cast<RustStreamState *>(stream_ctx);
            VectorWithMemoryTracking<OwnedArrowPayload> owned;
            try
            {
                OTAPColumnarMetricsBatch batch;
                populateBatchFromCData(payloads, num_payloads, dropped_exemplars, owned, batch);

                ProfileEvents::increment(ProfileEvents::OTAPReceivedBatches);
                if (dropped_exemplars > 0)
                    ProfileEvents::increment(ProfileEvents::OTAPDroppedExemplars, dropped_exemplars);

                auto translated = st->translator.translate(batch, *st->session.accumulator);
                st->session.accumulator->enqueueBatch(
                    std::move(translated),
                    st->session.query_context,
                    [completion](std::exception_ptr err)
                    {
                        if (!err)
                        {
                            ch_otap_rust_complete_batch(completion, GRPC_STATUS_OK, "", 0);
                            return;
                        }
                        try
                        {
                            std::rethrow_exception(err);
                        }
                        catch (const Exception & e)
                        {
                            ch_otap_rust_complete_batch(
                                completion, exceptionCodeToGrpcStatus(e.code()), e.message().data(), e.message().size());
                        }
                        catch (const std::exception & e)
                        {
                            const std::string_view sv(e.what());
                            ch_otap_rust_complete_batch(completion, GRPC_STATUS_INTERNAL, sv.data(), sv.size());
                        }
                    });
            }
            catch (const Exception & e)
            {
                ch_otap_rust_complete_batch(
                    completion, exceptionCodeToGrpcStatus(e.code()), e.message().data(), e.message().size());
            }
            catch (const std::exception & e)
            {
                const std::string_view sv(e.what());
                ch_otap_rust_complete_batch(completion, GRPC_STATUS_INTERNAL, sv.data(), sv.size());
            }
        }

        static void onStreamClose(void * /*server_ctx*/, void * stream_ctx)
        {
            std::optional<ThreadStatus> thread_status;
            if (!CurrentThread::isInitialized())
                thread_status.emplace();

            delete static_cast<RustStreamState *>(stream_ctx);
        }

        IServer & iserver;
        Poco::Net::SocketAddress address_to_listen;
        LoggerPtr logger;
        ChOtapServer * rust_server = nullptr;
    };
}

std::unique_ptr<IGRPCServer> createOTAPServer(IServer & iserver, const Poco::Net::SocketAddress & address_to_listen)
{
    return std::make_unique<OTAPRustServer>(iserver, address_to_listen);
}

#else

std::unique_ptr<IGRPCServer> createOTAPServer(IServer &, const Poco::Net::SocketAddress &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "OTAP Rust server is disabled in this build");
}

#endif

}

#endif
