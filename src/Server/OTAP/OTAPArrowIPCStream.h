#pragma once

#include "config.h"

#if USE_GRPC && USE_ARROW

#include <Common/PODArray.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/Impl/ArrowIPC/BufferCompression.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Storages/TimeSeries/OTAPColumnarBatch.h>
#include <arrow_service.pb.h>
#include <base/types.h>

#include <cstdint>
#include <memory>


namespace DB
{

struct OTAPDecodedMetricsBatch
{
    OTAPColumnarMetricsBatch batch;
    VectorWithMemoryTracking<PODArray<char>> owned_bodies;
};

/// Stateful per-gRPC-stream OTAP Arrow IPC reader keeping raw dictionary buffers without row materialization.
class OTAPArrowIPCStream
{
public:
    explicit OTAPArrowIPCStream(size_t max_stream_memory_bytes_ = 128ULL << 20);

    [[nodiscard]] OTAPDecodedMetricsBatch decode(const opentelemetry::proto::experimental::arrow::v1::BatchArrowRecords & bar);

private:
    struct RawBufferSlice
    {
        size_t offset = 0;
        size_t size = 0;
    };

    struct RawDictionary
    {
        ArrowIPC::TypeKind value_kind = ArrowIPC::TypeKind::Utf8;
        int bit_width = 0;
        size_t num_entries = 0;
        UInt64 generation = 1;
        PODArray<UInt8> null_bitmap;
        bool has_nulls = false;
        PODArray<Int32> string_offsets;
        PODArray<char> data_bytes;

        [[nodiscard]] size_t memoryBytes() const
        {
            return null_bitmap.size() + string_offsets.size() * sizeof(Int32) + data_bytes.size();
        }
    };

    struct PayloadState
    {
        String schema_id;
        ArrowIPC::ArrowSchema schema;
        UnorderedMapWithMemoryTracking<Int64, ArrowIPC::ArrowField> dict_value_fields;
        UnorderedMapWithMemoryTracking<Int64, RawDictionary> dictionaries;

        [[nodiscard]] size_t memoryBytes() const;
    };

    struct ParsedRecordBatch
    {
        size_t num_rows = 0;
        const ArrowIPC::flatbuf::RecordBatch * fb_batch = nullptr;
        VectorWithMemoryTracking<RawBufferSlice> slices;
    };

    void checkMemoryBudget() const;
    static void collectDictFields(
        const ArrowIPC::ArrowFields & fields,
        UnorderedMapWithMemoryTracking<Int64, ArrowIPC::ArrowField> & out);
    void decompressRecordBatchBody(
        const ArrowIPC::flatbuf::RecordBatch & fb_batch,
        const PODArray<char> & raw_body,
        PODArray<char> & decompressed_out,
        VectorWithMemoryTracking<RawBufferSlice> & slices_out);
    void applyDictionaryBatch(
        PayloadState & state,
        const ArrowIPC::flatbuf::DictionaryBatch & dict_batch,
        const PODArray<char> & raw_body);

    const size_t max_stream_memory_bytes;
    UInt64 next_dict_generation = 1;
    ArrowIPC::Decompressor decompressor;
    UnorderedMapWithMemoryTracking<Int32, PayloadState> states;
};

}

#endif
