#include <Server/OTAP/OTAPArrowIPCStream.h>

#if USE_GRPC && USE_ARROW

#include <Common/Exception.h>
#include <IO/ReadBufferFromMemory.h>
#include <Processors/Formats/Impl/ArrowIPC/FlatBuffersCommon.h>
#include <Processors/Formats/Impl/ArrowIPC/MessageReader.h>
#include <Server/OTAP/OTAPCbor.h>
#include <base/unaligned.h>

#include <bit>
#include <cstring>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{
    namespace proto = opentelemetry::proto::experimental::arrow::v1;
    namespace flatbuf = ArrowIPC::flatbuf;

    bool isExemplarDataPayload(proto::ArrowPayloadType type)
    {
        return type == proto::NUMBER_DP_EXEMPLARS
            || type == proto::HISTOGRAM_DP_EXEMPLARS
            || type == proto::EXP_HISTOGRAM_DP_EXEMPLARS;
    }

    bool isExemplarAttrsPayload(proto::ArrowPayloadType type)
    {
        return type == proto::NUMBER_DP_EXEMPLAR_ATTRS
            || type == proto::HISTOGRAM_DP_EXEMPLAR_ATTRS
            || type == proto::EXP_HISTOGRAM_DP_EXEMPLAR_ATTRS;
    }

    bool isPlainEncodedField(const ArrowIPC::ArrowField & field)
    {
        auto it = field.custom_metadata.find("encoding");
        return it != field.custom_metadata.end() && it->second == "plain";
    }

    struct RawBufferView
    {
        const char * ptr = nullptr;
        size_t size = 0;
    };

    /// Cursor walking pre-order Arrow IPC `FieldNode` and `Buffer` arrays alongside `ArrowField` schema.
    struct FieldCursor
    {
        const flatbuf::RecordBatch & batch;
        const VectorWithMemoryTracking<RawBufferView> & buffers;
        size_t node_idx = 0;
        size_t buf_idx = 0;

        [[nodiscard]] const flatbuf::FieldNode & nextNode()
        {
            if (!batch.nodes() || node_idx >= batch.nodes()->size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC RecordBatch ran out of field nodes");
            return *batch.nodes()->Get(static_cast<flatbuffers::uoffset_t>(node_idx++));
        }

        [[nodiscard]] RawBufferView nextBuffer()
        {
            if (buf_idx >= buffers.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC RecordBatch ran out of buffers");
            return buffers[buf_idx++];
        }

        void skipField(const ArrowIPC::ArrowField & field)
        {
            (void)nextNode();
            if (field.dictionary)
            {
                (void)nextBuffer(); /// validity
                (void)nextBuffer(); /// indices
                return;
            }
            switch (field.type.kind)
            {
                case ArrowIPC::TypeKind::Null:
                    return;
                case ArrowIPC::TypeKind::Utf8:
                case ArrowIPC::TypeKind::LargeUtf8:
                case ArrowIPC::TypeKind::Binary:
                case ArrowIPC::TypeKind::LargeBinary:
                    (void)nextBuffer();
                    (void)nextBuffer();
                    (void)nextBuffer();
                    return;
                case ArrowIPC::TypeKind::List:
                case ArrowIPC::TypeKind::LargeList:
                case ArrowIPC::TypeKind::Map:
                    (void)nextBuffer();
                    (void)nextBuffer();
                    for (const auto & child : field.type.children)
                        skipField(child);
                    return;
                case ArrowIPC::TypeKind::Struct:
                    (void)nextBuffer();
                    for (const auto & child : field.type.children)
                        skipField(child);
                    return;
                default:
                    (void)nextBuffer();
                    (void)nextBuffer();
                    return;
            }
        }
    };

    template <typename DictMap>
    OTAPStringColumnView readStringColumn(
        FieldCursor & cursor,
        const ArrowIPC::ArrowField & field,
        const DictMap & dictionaries)
    {
        const auto & node = cursor.nextNode();
        OTAPStringColumnView view;
        view.num_rows = static_cast<size_t>(std::max<Int64>(0, node.length()));

        const auto validity = cursor.nextBuffer();
        if (validity.size > 0 && node.null_count() != 0)
            view.nulls.bitmap = reinterpret_cast<const UInt8 *>(validity.ptr);

        if (field.dictionary)
        {
            const auto indices = cursor.nextBuffer();
            auto dit = dictionaries.find(field.dictionary->id);
            if (dit == dictionaries.end())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Missing Arrow dictionary id {}", field.dictionary->id);
            const auto & dict = dit->second;
            view.dict_indices = indices.ptr;
            view.dict_index_bits = static_cast<UInt8>(field.dictionary->index_bit_width);
            view.dict_index_signed = field.dictionary->index_is_signed;
            view.dict_offsets = dict.string_offsets.data();
            view.dict_bytes = dict.data_bytes.data();
            view.dict_size = dict.num_entries;
            if (dict.has_nulls && !dict.null_bitmap.empty())
                view.dict_nulls.bitmap = dict.null_bitmap.data();
            view.dict_generation = dict.generation;
            return view;
        }

        const auto offsets = cursor.nextBuffer();
        const auto data = cursor.nextBuffer();
        if (view.num_rows > 0 && offsets.size < (view.num_rows + 1) * sizeof(Int32))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow Utf8/Binary offsets buffer too small for {} rows", view.num_rows);
        view.plain_offsets = reinterpret_cast<const Int32 *>(offsets.ptr);
        view.plain_bytes = data.ptr;
        return view;
    }

    template <typename T, typename DictMap>
    OTAPPrimitiveColumnView<T> readPrimitiveColumn(
        FieldCursor & cursor,
        const ArrowIPC::ArrowField & field,
        const DictMap & dictionaries)
    {
        const auto & node = cursor.nextNode();
        OTAPPrimitiveColumnView<T> view;
        view.num_rows = static_cast<size_t>(std::max<Int64>(0, node.length()));

        const auto validity = cursor.nextBuffer();
        if (validity.size > 0 && node.null_count() != 0)
            view.nulls.bitmap = reinterpret_cast<const UInt8 *>(validity.ptr);

        const auto data = cursor.nextBuffer();
        if (field.dictionary)
        {
            auto dit = dictionaries.find(field.dictionary->id);
            if (dit == dictionaries.end())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Missing Arrow primitive dictionary id {}", field.dictionary->id);
            const auto & dict = dit->second;
            view.dict_indices = data.ptr;
            view.dict_index_bits = static_cast<UInt8>(field.dictionary->index_bit_width);
            view.dict_index_signed = field.dictionary->index_is_signed;
            view.dict_values = reinterpret_cast<const T *>(dict.data_bytes.data());
            view.dict_size = dict.num_entries;
            if (dict.has_nulls && !dict.null_bitmap.empty())
                view.dict_nulls.bitmap = dict.null_bitmap.data();
            return view;
        }

        if (view.num_rows > 0 && data.size < view.num_rows * sizeof(T))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow primitive buffer too small for {} rows", view.num_rows);
        view.plain_values = reinterpret_cast<const T *>(data.ptr);
        return view;
    }

    OTAPBoolColumnView readBoolColumn(FieldCursor & cursor)
    {
        const auto & node = cursor.nextNode();
        OTAPBoolColumnView view;
        view.num_rows = static_cast<size_t>(std::max<Int64>(0, node.length()));
        const auto validity = cursor.nextBuffer();
        if (validity.size > 0 && node.null_count() != 0)
            view.nulls.bitmap = reinterpret_cast<const UInt8 *>(validity.ptr);
        const auto bits = cursor.nextBuffer();
        view.bits = reinterpret_cast<const UInt8 *>(bits.ptr);
        return view;
    }

    template <typename T>
    OTAPListPrimitiveView<T> readListPrimitiveColumn(FieldCursor & cursor, const ArrowIPC::ArrowField & field)
    {
        const auto & list_node = cursor.nextNode();
        OTAPListPrimitiveView<T> view;
        view.num_rows = static_cast<size_t>(std::max<Int64>(0, list_node.length()));
        const auto list_validity = cursor.nextBuffer();
        if (list_validity.size > 0 && list_node.null_count() != 0)
            view.nulls.bitmap = reinterpret_cast<const UInt8 *>(list_validity.ptr);
        const auto list_offsets = cursor.nextBuffer();
        if (view.num_rows > 0 && list_offsets.size < (view.num_rows + 1) * sizeof(Int32))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow List offsets buffer too small");
        view.list_offsets = reinterpret_cast<const Int32 *>(list_offsets.ptr);

        if (field.type.children.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow List field missing element child");
        const auto & child_node = cursor.nextNode();
        (void)cursor.nextBuffer(); /// child validity
        const auto child_values = cursor.nextBuffer();
        view.values_len = static_cast<size_t>(std::max<Int64>(0, child_node.length()));
        if (view.values_len > 0 && child_values.size < view.values_len * sizeof(T))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow List child primitive buffer too small");
        view.values = reinterpret_cast<const T *>(child_values.ptr);
        return view;
    }

    OTAPQuantileListView readQuantileListColumn(FieldCursor & cursor, const ArrowIPC::ArrowField & field)
    {
        const auto & list_node = cursor.nextNode();
        OTAPQuantileListView view;
        view.num_rows = static_cast<size_t>(std::max<Int64>(0, list_node.length()));
        const auto list_validity = cursor.nextBuffer();
        if (list_validity.size > 0 && list_node.null_count() != 0)
            view.nulls.bitmap = reinterpret_cast<const UInt8 *>(list_validity.ptr);
        const auto list_offsets = cursor.nextBuffer();
        view.list_offsets = reinterpret_cast<const Int32 *>(list_offsets.ptr);

        if (field.type.children.empty() || field.type.children[0].type.kind != ArrowIPC::TypeKind::Struct)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Summary quantile column must be List<Struct>");
        const auto & struct_field = field.type.children[0];
        const auto & struct_node = cursor.nextNode();
        (void)cursor.nextBuffer(); /// struct validity
        view.child_len = static_cast<size_t>(std::max<Int64>(0, struct_node.length()));

        for (const auto & sf : struct_field.type.children)
        {
            const auto & cn = cursor.nextNode();
            (void)cn;
            (void)cursor.nextBuffer();
            const auto vals = cursor.nextBuffer();
            if (sf.name == "quantile")
                view.quantiles = reinterpret_cast<const Float64 *>(vals.ptr);
            else if (sf.name == "value")
                view.values = reinterpret_cast<const Float64 *>(vals.ptr);
        }
        return view;
    }

    template <typename T>
    void decodeDeltaColumn(
        const OTAPPrimitiveColumnView<T> & src,
        bool is_plain,
        VectorWithMemoryTracking<T> & dst,
        VectorWithMemoryTracking<UInt8> * has_value = nullptr)
    {
        dst.resize(src.num_rows);
        if (has_value)
            has_value->assign(src.num_rows, 0);
        T acc = 0;
        for (size_t r = 0; r < src.num_rows; ++r)
        {
            if (src.isNull(r))
            {
                dst[r] = 0;
                continue;
            }
            if (has_value)
                (*has_value)[r] = 1;
            const T raw = src.valueAt(r);
            if (is_plain)
            {
                dst[r] = raw;
            }
            else
            {
                acc = static_cast<T>(acc + raw);
                dst[r] = acc;
            }
        }
    }

    bool attributeRowValueEqualsPrev(const OTAPAttributesTableView & attrs, size_t row)
    {
        const auto type = static_cast<OTAPAttributeValueType>(attrs.types.valueAt(row));
        if (type == OTAPAttributeValueType::Empty || type == OTAPAttributeValueType::Map || type == OTAPAttributeValueType::Slice)
            return false;
        if (attrs.types.valueAt(row - 1) != attrs.types.valueAt(row))
            return false;
        if (attrs.keys.isDictionary())
        {
            if (attrs.keys.dictIndexAt(row - 1) != attrs.keys.dictIndexAt(row))
                return false;
        }
        else if (attrs.keys.stringAt(row - 1) != attrs.keys.stringAt(row))
            return false;

        switch (type)
        {
            case OTAPAttributeValueType::Str:
                if (attrs.str_values.isNull(row) || attrs.str_values.isNull(row - 1))
                    return false;
                if (attrs.str_values.isDictionary())
                    return attrs.str_values.dictIndexAt(row - 1) == attrs.str_values.dictIndexAt(row);
                return attrs.str_values.stringAt(row - 1) == attrs.str_values.stringAt(row);
            case OTAPAttributeValueType::Int:
                if (attrs.int_values.isNull(row) || attrs.int_values.isNull(row - 1))
                    return false;
                return attrs.int_values.valueAt(row - 1) == attrs.int_values.valueAt(row);
            case OTAPAttributeValueType::Double:
                if (attrs.double_values.isNull(row) || attrs.double_values.isNull(row - 1))
                    return false;
                return std::bit_cast<UInt64>(attrs.double_values.valueAt(row - 1))
                    == std::bit_cast<UInt64>(attrs.double_values.valueAt(row));
            case OTAPAttributeValueType::Bool:
                if (attrs.bool_values.isNull(row) || attrs.bool_values.isNull(row - 1))
                    return false;
                return attrs.bool_values.valueAt(row - 1) == attrs.bool_values.valueAt(row);
            case OTAPAttributeValueType::Bytes:
                if (attrs.bytes_values.isNull(row) || attrs.bytes_values.isNull(row - 1))
                    return false;
                return attrs.bytes_values.stringAt(row - 1) == attrs.bytes_values.stringAt(row);
            default:
                return false;
        }
    }

    template <typename DictMap>
    void populateAttributesTable(
        FieldCursor & cursor,
        const ArrowIPC::ArrowSchema & schema,
        const DictMap & dictionaries,
        size_t num_rows,
        OTAPAttributesTableView & out)
    {
        out.num_rows = num_rows;
        OTAPPrimitiveColumnView<UInt16> parent16;
        OTAPPrimitiveColumnView<UInt32> parent32;
        bool is_parent16 = false;
        bool is_plain = false;
        OTAPStringColumnView ser_col;

        for (const auto & field : schema.fields)
        {
            if (field.name == "parent_id")
            {
                is_plain = isPlainEncodedField(field);
                if (field.type.kind == ArrowIPC::TypeKind::Int && field.type.bit_width == 16)
                {
                    is_parent16 = true;
                    parent16 = readPrimitiveColumn<UInt16>(cursor, field, dictionaries);
                }
                else
                {
                    parent32 = readPrimitiveColumn<UInt32>(cursor, field, dictionaries);
                }
            }
            else if (field.name == "key")
                out.keys = readStringColumn(cursor, field, dictionaries);
            else if (field.name == "type")
                out.types = readPrimitiveColumn<UInt8>(cursor, field, dictionaries);
            else if (field.name == "str")
                out.str_values = readStringColumn(cursor, field, dictionaries);
            else if (field.name == "int")
                out.int_values = readPrimitiveColumn<Int64>(cursor, field, dictionaries);
            else if (field.name == "double")
                out.double_values = readPrimitiveColumn<Float64>(cursor, field, dictionaries);
            else if (field.name == "bool")
                out.bool_values = readBoolColumn(cursor);
            else if (field.name == "bytes")
                out.bytes_values = readStringColumn(cursor, field, dictionaries);
            else if (field.name == "ser")
                ser_col = readStringColumn(cursor, field, dictionaries);
            else
                cursor.skipField(field);
        }

        out.parent_ids.resize(num_rows);
        UInt32 prev = 0;
        for (size_t r = 0; r < num_rows; ++r)
        {
            const UInt32 raw = is_parent16 ? static_cast<UInt32>(parent16.valueAt(r)) : parent32.valueAt(r);
            if (is_plain || r == 0 || !attributeRowValueEqualsPrev(out, r))
                prev = raw;
            else
                prev = is_parent16 ? static_cast<UInt32>(static_cast<UInt16>(prev + raw)) : (prev + raw);
            out.parent_ids[r] = prev;
        }

        if (!ser_col.empty())
        {
            out.cbor_json_values.resize(num_rows);
            for (size_t r = 0; r < num_rows; ++r)
            {
                const auto t = static_cast<OTAPAttributeValueType>(out.types.valueAt(r));
                if ((t == OTAPAttributeValueType::Map || t == OTAPAttributeValueType::Slice) && !ser_col.isNull(r))
                    out.cbor_json_values[r] = decodeOTAPCborToJSON(ser_col.stringAt(r));
            }
        }
    }
}

size_t OTAPArrowIPCStream::PayloadState::memoryBytes() const
{
    size_t total = schema_id.size();
    for (const auto & [_, dict] : dictionaries)
        total += dict.memoryBytes();
    return total;
}

OTAPArrowIPCStream::OTAPArrowIPCStream(size_t max_stream_memory_bytes_)
    : max_stream_memory_bytes(max_stream_memory_bytes_)
{
}

void OTAPArrowIPCStream::checkMemoryBudget() const
{
    size_t total = 0;
    for (const auto & [_, state] : states)
        total += state.memoryBytes();
    if (total > max_stream_memory_bytes)
        throw Exception(
            ErrorCodes::MEMORY_LIMIT_EXCEEDED,
            "OTAP stream dictionary memory {} exceeds per-stream cap {}",
            total,
            max_stream_memory_bytes);
}

void OTAPArrowIPCStream::collectDictFields(
    const ArrowIPC::ArrowFields & fields,
    UnorderedMapWithMemoryTracking<Int64, ArrowIPC::ArrowField> & out)
{
    for (const auto & f : fields)
    {
        if (f.dictionary)
        {
            ArrowIPC::ArrowField value_field = f;
            value_field.dictionary.reset();
            value_field.nullable = true;
            out.emplace(f.dictionary->id, std::move(value_field));
        }
        collectDictFields(f.type.children, out);
    }
}

void OTAPArrowIPCStream::decompressRecordBatchBody(
    const flatbuf::RecordBatch & fb_batch,
    const PODArray<char> & raw_body,
    PODArray<char> & decompressed_out,
    VectorWithMemoryTracking<RawBufferSlice> & slices_out)
{
    const auto * fb_buffers = fb_batch.buffers();
    const size_t num_buffers = fb_buffers ? fb_buffers->size() : 0;
    slices_out.clear();
    slices_out.resize(num_buffers);

    if (!fb_batch.compression())
    {
        for (size_t i = 0; i < num_buffers; ++i)
        {
            const auto * b = fb_buffers->Get(static_cast<flatbuffers::uoffset_t>(i));
            if (b->length() == 0)
                continue;
            if (b->offset() < 0 || b->length() < 0
                || static_cast<size_t>(b->offset()) + static_cast<size_t>(b->length()) > raw_body.size())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC buffer offset/length out of bounds");
            slices_out[i] = {static_cast<size_t>(b->offset()), static_cast<size_t>(b->length())};
        }
        return;
    }

    if (fb_batch.compression()->method() != flatbuf::BodyCompressionMethod_BUFFER)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow IPC body compression method");

    const auto codec_fb = fb_batch.compression()->codec();
    ArrowIPC::CompressionCodec codec = ArrowIPC::CompressionCodec::Zstd;
    if (codec_fb == flatbuf::CompressionType_LZ4_FRAME)
        codec = ArrowIPC::CompressionCodec::Lz4Frame;
    else if (codec_fb == flatbuf::CompressionType_ZSTD)
        codec = ArrowIPC::CompressionCodec::Zstd;
    else
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow IPC compression codec {}", static_cast<int>(codec_fb));

    struct Slot { size_t dst_off; size_t dst_len; const char * src; size_t src_len; bool raw; };
    VectorWithMemoryTracking<Slot> slots(num_buffers);
    size_t total_out = 0;

    for (size_t i = 0; i < num_buffers; ++i)
    {
        total_out = (total_out + 7) & ~size_t(7);
        const auto * b = fb_buffers->Get(static_cast<flatbuffers::uoffset_t>(i));
        if (b->length() == 0)
        {
            slots[i] = {total_out, 0, nullptr, 0, true};
            continue;
        }
        if (b->offset() < 0 || b->length() < 8
            || static_cast<size_t>(b->offset()) + static_cast<size_t>(b->length()) > raw_body.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Compressed Arrow IPC buffer out of bounds");

        const char * src = raw_body.data() + b->offset();
        const Int64 uncompressed_len = unalignedLoad<Int64>(src);
        if (uncompressed_len == -1)
        {
            const size_t raw_len = static_cast<size_t>(b->length() - 8);
            slots[i] = {total_out, raw_len, src + 8, raw_len, true};
            total_out += raw_len;
        }
        else if (uncompressed_len >= 0)
        {
            const size_t ulen = static_cast<size_t>(uncompressed_len);
            if (ulen > max_stream_memory_bytes)
                throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Decompressed Arrow IPC buffer exceeds OTAP memory limit");
            slots[i] = {total_out, ulen, src + 8, static_cast<size_t>(b->length() - 8), false};
            total_out += ulen;
        }
        else
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid negative uncompressed length in Arrow IPC buffer");
        }
    }

    decompressed_out.resize(total_out);
    for (size_t i = 0; i < num_buffers; ++i)
    {
        const auto & slot = slots[i];
        if (slot.dst_len == 0)
            continue;
        char * dst = decompressed_out.data() + slot.dst_off;
        if (slot.raw)
            memcpy(dst, slot.src, slot.dst_len);
        else
            decompressor.decompress(codec, slot.src, slot.src_len, dst, slot.dst_len);
        slices_out[i] = {slot.dst_off, slot.dst_len};
    }
}

void OTAPArrowIPCStream::applyDictionaryBatch(
    PayloadState & state,
    const flatbuf::DictionaryBatch & dict_batch,
    const PODArray<char> & raw_body)
{
    if (!dict_batch.data())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC DictionaryBatch missing data");

    const Int64 dict_id = dict_batch.id();
    auto fit = state.dict_value_fields.find(dict_id);
    if (fit == state.dict_value_fields.end())
        return;

    const auto & value_field = fit->second;
    PODArray<char> decompressed;
    VectorWithMemoryTracking<RawBufferSlice> slices;
    decompressRecordBatchBody(*dict_batch.data(), raw_body, decompressed, slices);
    const char * base = dict_batch.data()->compression() ? decompressed.data() : raw_body.data();

    const auto * nodes = dict_batch.data()->nodes();
    if (!nodes || nodes->empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC DictionaryBatch has no FieldNode");
    const size_t batch_entries = static_cast<size_t>(std::max<Int64>(0, nodes->Get(0)->length()));
    const bool batch_has_nulls = nodes->Get(0)->null_count() != 0;

    auto & dict = state.dictionaries[dict_id];
    const bool is_delta = dict_batch.isDelta();
    if (!is_delta)
    {
        dict.value_kind = value_field.type.kind;
        dict.bit_width = value_field.type.bit_width;
        dict.num_entries = 0;
        dict.generation = ++next_dict_generation;
        dict.null_bitmap.clear();
        dict.has_nulls = false;
        dict.string_offsets.clear();
        dict.data_bytes.clear();
    }

    const size_t prev_entries = dict.num_entries;
    if (batch_has_nulls || dict.has_nulls)
    {
        const size_t new_total = prev_entries + batch_entries;
        const size_t new_bytes = (new_total + 7) >> 3;
        const size_t old_bytes = dict.null_bitmap.size();
        dict.null_bitmap.resize(new_bytes);
        if (!dict.has_nulls)
            memset(dict.null_bitmap.data(), 0xFF, new_bytes);
        else if (new_bytes > old_bytes)
            memset(dict.null_bitmap.data() + old_bytes, 0xFF, new_bytes - old_bytes);

        if (batch_has_nulls && !slices.empty() && slices[0].size > 0)
        {
            const auto * src_bits = reinterpret_cast<const UInt8 *>(base + slices[0].offset);
            for (size_t i = 0; i < batch_entries; ++i)
            {
                const bool valid = ((src_bits[i >> 3] >> (i & 7)) & 1U) != 0;
                const size_t dst_bit = prev_entries + i;
                if (!valid)
                    dict.null_bitmap[dst_bit >> 3] &= static_cast<UInt8>(~(1U << (dst_bit & 7)));
            }
        }
        dict.has_nulls = true;
    }

    if (value_field.type.kind == ArrowIPC::TypeKind::Utf8 || value_field.type.kind == ArrowIPC::TypeKind::Binary)
    {
        if (slices.size() < 3)
            throw Exception(ErrorCodes::INCORRECT_DATA, "String DictionaryBatch missing offset/data buffers");
        if (batch_entries > 0 && slices[1].size < (batch_entries + 1) * sizeof(Int32))
            throw Exception(ErrorCodes::INCORRECT_DATA, "String DictionaryBatch offsets buffer too small");

        const auto * src_offsets = reinterpret_cast<const Int32 *>(base + slices[1].offset);
        const Int32 base_byte_offset = dict.string_offsets.empty() ? 0 : dict.string_offsets.back();
        if (dict.string_offsets.empty())
            dict.string_offsets.push_back(0);

        const Int32 src_base = batch_entries > 0 ? src_offsets[0] : 0;
        const size_t src_bytes_len = batch_entries > 0 ? static_cast<size_t>(src_offsets[batch_entries] - src_base) : 0;
        if (src_bytes_len > slices[2].size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "String DictionaryBatch data buffer shorter than offsets");

        for (size_t i = 1; i <= batch_entries; ++i)
            dict.string_offsets.push_back(base_byte_offset + (src_offsets[i] - src_base));

        const size_t old_data_size = dict.data_bytes.size();
        dict.data_bytes.resize(old_data_size + src_bytes_len);
        if (src_bytes_len > 0)
            memcpy(dict.data_bytes.data() + old_data_size, base + slices[2].offset + src_base, src_bytes_len);
    }
    else
    {
        if (slices.size() < 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Primitive DictionaryBatch missing value buffer");
        const size_t elem_size = value_field.type.kind == ArrowIPC::TypeKind::FixedSizeBinary
            ? static_cast<size_t>(value_field.type.byte_width)
            : static_cast<size_t>(std::max(1, value_field.type.bit_width / 8));
        const size_t copy_bytes = batch_entries * elem_size;
        if (copy_bytes > slices[1].size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Primitive DictionaryBatch value buffer too small");
        const size_t old_data_size = dict.data_bytes.size();
        dict.data_bytes.resize(old_data_size + copy_bytes);
        if (copy_bytes > 0)
            memcpy(dict.data_bytes.data() + old_data_size, base + slices[1].offset, copy_bytes);
    }

    dict.num_entries = prev_entries + batch_entries;
    checkMemoryBudget();
}

OTAPDecodedMetricsBatch OTAPArrowIPCStream::decode(const proto::BatchArrowRecords & bar)
{
    OTAPDecodedMetricsBatch result;
    result.owned_bodies.reserve(bar.arrow_payloads_size());

    for (const auto & payload : bar.arrow_payloads())
    {
        const auto ptype = payload.type();
        if (ptype == proto::UNKNOWN || ptype == proto::MULTIVARIATE_METRICS)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported OTAP payload type {}", static_cast<int>(ptype));

        if (isExemplarAttrsPayload(ptype))
            continue;

        if (isExemplarDataPayload(ptype))
        {
            ReadBufferFromMemory in(payload.record().data(), payload.record().size());
            ArrowIPC::MessageReader reader(in);
            ArrowIPC::MessageReader::Message msg;
            while (reader.readNextMessage(msg))
            {
                if (msg.header->header_type() == flatbuf::MessageHeader_RecordBatch)
                {
                    const auto * rb = msg.header->header_as_RecordBatch();
                    if (rb && rb->length() > 0)
                        result.batch.dropped_exemplars += static_cast<UInt64>(rb->length());
                }
                reader.skipBody(msg.body_length);
            }
            continue;
        }

        auto & state = states[static_cast<Int32>(ptype)];
        if (state.schema_id != payload.schema_id())
        {
            state = PayloadState{};
            state.schema_id = payload.schema_id();
        }

        ReadBufferFromMemory in(payload.record().data(), payload.record().size());
        ArrowIPC::MessageReader reader(in);
        ArrowIPC::MessageReader::Message msg;
        PODArray<char> raw_body;

        while (reader.readNextMessage(msg))
        {
            const auto header_type = msg.header->header_type();
            if (header_type == flatbuf::MessageHeader_Schema)
            {
                state.schema = ArrowIPC::parseSchema(*msg.header->header_as_Schema(), msg.header->version());
                state.dict_value_fields.clear();
                state.dictionaries.clear();
                collectDictFields(state.schema.fields, state.dict_value_fields);
                reader.skipBody(msg.body_length);
                continue;
            }
            if (header_type == flatbuf::MessageHeader_DictionaryBatch)
            {
                const auto * dict_batch = msg.header->header_as_DictionaryBatch();
                if (!dict_batch || !dict_batch->data())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Empty Arrow IPC DictionaryBatch");
                ArrowIPC::MessageReader::checkRecordBatchAlignment(*dict_batch->data());
                reader.readBody(*dict_batch->data(), msg.body_length, raw_body);
                applyDictionaryBatch(state, *dict_batch, raw_body);
                continue;
            }
            if (header_type != flatbuf::MessageHeader_RecordBatch)
            {
                reader.skipBody(msg.body_length);
                continue;
            }

            const auto * rb = msg.header->header_as_RecordBatch();
            if (!rb || rb->length() < 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Arrow IPC RecordBatch");
            const size_t num_rows = static_cast<size_t>(rb->length());
            reader.readBody(*rb, msg.body_length, raw_body);

            PODArray<char> body_holder;
            VectorWithMemoryTracking<RawBufferSlice> slices_raw;
            if (rb->compression())
            {
                decompressRecordBatchBody(*rb, raw_body, body_holder, slices_raw);
            }
            else
            {
                body_holder = std::move(raw_body);
                decompressRecordBatchBody(*rb, body_holder, body_holder, slices_raw);
            }

            result.owned_bodies.push_back(std::move(body_holder));
            const char * base_ptr = result.owned_bodies.back().data();
            VectorWithMemoryTracking<RawBufferView> slices(slices_raw.size());
            for (size_t i = 0; i < slices.size(); ++i)
            {
                if (slices_raw[i].size > 0)
                    slices[i] = {base_ptr + slices_raw[i].offset, slices_raw[i].size};
            }

            FieldCursor cursor{*rb, slices};
            switch (ptype)
            {
                case proto::RESOURCE_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.resource_attrs);
                    break;
                case proto::SCOPE_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.scope_attrs);
                    break;
                case proto::METRIC_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.metric_attrs);
                    break;
                case proto::NUMBER_DP_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.number_dp_attrs);
                    break;
                case proto::HISTOGRAM_DP_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.histogram_dp_attrs);
                    break;
                case proto::EXP_HISTOGRAM_DP_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.exp_histogram_dp_attrs);
                    break;
                case proto::SUMMARY_DP_ATTRS:
                    populateAttributesTable(cursor, state.schema, state.dictionaries, num_rows, result.batch.summary_dp_attrs);
                    break;
                case proto::UNIVARIATE_METRICS:
                {
                    auto & mv = result.batch.metrics;
                    mv.num_rows = num_rows;
                    for (const auto & field : state.schema.fields)
                    {
                        if (field.name == "id")
                        {
                            auto col = readPrimitiveColumn<UInt16>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), mv.ids);
                        }
                        else if (field.name == "resource" && field.type.kind == ArrowIPC::TypeKind::Struct)
                        {
                            (void)cursor.nextNode();
                            (void)cursor.nextBuffer();
                            for (const auto & rf : field.type.children)
                            {
                                if (rf.name == "id")
                                {
                                    auto col = readPrimitiveColumn<UInt16>(cursor, rf, state.dictionaries);
                                    decodeDeltaColumn(col, isPlainEncodedField(rf), mv.resource_ids, &mv.has_resource_id);
                                }
                                else
                                    cursor.skipField(rf);
                            }
                        }
                        else if (field.name == "scope" && field.type.kind == ArrowIPC::TypeKind::Struct)
                        {
                            (void)cursor.nextNode();
                            (void)cursor.nextBuffer();
                            for (const auto & sf : field.type.children)
                            {
                                if (sf.name == "id")
                                {
                                    auto col = readPrimitiveColumn<UInt16>(cursor, sf, state.dictionaries);
                                    decodeDeltaColumn(col, isPlainEncodedField(sf), mv.scope_ids, &mv.has_scope_id);
                                }
                                else if (sf.name == "name")
                                    mv.scope_names = readStringColumn(cursor, sf, state.dictionaries);
                                else if (sf.name == "version")
                                    mv.scope_versions = readStringColumn(cursor, sf, state.dictionaries);
                                else
                                    cursor.skipField(sf);
                            }
                        }
                        else if (field.name == "schema_url")
                            mv.schema_urls = readStringColumn(cursor, field, state.dictionaries);
                        else if (field.name == "metric_type")
                            mv.metric_types = readPrimitiveColumn<UInt8>(cursor, field, state.dictionaries);
                        else if (field.name == "name")
                            mv.names = readStringColumn(cursor, field, state.dictionaries);
                        else if (field.name == "description")
                            mv.descriptions = readStringColumn(cursor, field, state.dictionaries);
                        else if (field.name == "unit")
                            mv.units = readStringColumn(cursor, field, state.dictionaries);
                        else if (field.name == "aggregation_temporality")
                            mv.aggregation_temporalities = readPrimitiveColumn<Int32>(cursor, field, state.dictionaries);
                        else if (field.name == "is_monotonic")
                            mv.is_monotonic = readBoolColumn(cursor);
                        else
                            cursor.skipField(field);
                    }
                    break;
                }
                case proto::NUMBER_DATA_POINTS:
                {
                    auto & dv = result.batch.number_dps;
                    dv.num_rows = num_rows;
                    for (const auto & field : state.schema.fields)
                    {
                        if (field.name == "id")
                        {
                            auto col = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), dv.ids, &dv.has_id);
                        }
                        else if (field.name == "parent_id")
                        {
                            auto col = readPrimitiveColumn<UInt16>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), dv.parent_ids);
                        }
                        else if (field.name == "time_unix_nano")
                            dv.time_unix_nano = readPrimitiveColumn<Int64>(cursor, field, state.dictionaries);
                        else if (field.name == "int_value")
                            dv.int_values = readPrimitiveColumn<Int64>(cursor, field, state.dictionaries);
                        else if (field.name == "double_value")
                            dv.double_values = readPrimitiveColumn<Float64>(cursor, field, state.dictionaries);
                        else if (field.name == "flags")
                            dv.flags = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                        else
                            cursor.skipField(field);
                    }
                    break;
                }
                case proto::HISTOGRAM_DATA_POINTS:
                {
                    auto & hv = result.batch.histogram_dps;
                    hv.num_rows = num_rows;
                    for (const auto & field : state.schema.fields)
                    {
                        if (field.name == "id")
                        {
                            auto col = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), hv.ids, &hv.has_id);
                        }
                        else if (field.name == "parent_id")
                        {
                            auto col = readPrimitiveColumn<UInt16>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), hv.parent_ids);
                        }
                        else if (field.name == "time_unix_nano")
                            hv.time_unix_nano = readPrimitiveColumn<Int64>(cursor, field, state.dictionaries);
                        else if (field.name == "count")
                            hv.counts = readPrimitiveColumn<UInt64>(cursor, field, state.dictionaries);
                        else if (field.name == "sum")
                            hv.sums = readPrimitiveColumn<Float64>(cursor, field, state.dictionaries);
                        else if (field.name == "bucket_counts")
                            hv.bucket_counts = readListPrimitiveColumn<UInt64>(cursor, field);
                        else if (field.name == "explicit_bounds")
                            hv.explicit_bounds = readListPrimitiveColumn<Float64>(cursor, field);
                        else if (field.name == "flags")
                            hv.flags = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                        else
                            cursor.skipField(field);
                    }
                    break;
                }
                case proto::EXP_HISTOGRAM_DATA_POINTS:
                {
                    auto & eh = result.batch.exp_histogram_dps;
                    eh.num_rows = num_rows;
                    for (const auto & field : state.schema.fields)
                    {
                        if (field.name == "id")
                        {
                            auto col = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), eh.ids, &eh.has_id);
                        }
                        else if (field.name == "parent_id")
                        {
                            auto col = readPrimitiveColumn<UInt16>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), eh.parent_ids);
                        }
                        else if (field.name == "time_unix_nano")
                            eh.time_unix_nano = readPrimitiveColumn<Int64>(cursor, field, state.dictionaries);
                        else if (field.name == "count")
                            eh.counts = readPrimitiveColumn<UInt64>(cursor, field, state.dictionaries);
                        else if (field.name == "sum")
                            eh.sums = readPrimitiveColumn<Float64>(cursor, field, state.dictionaries);
                        else if (field.name == "scale")
                            eh.scales = readPrimitiveColumn<Int32>(cursor, field, state.dictionaries);
                        else if (field.name == "zero_count")
                            eh.zero_counts = readPrimitiveColumn<UInt64>(cursor, field, state.dictionaries);
                        else if (field.name == "zero_threshold")
                            eh.zero_thresholds = readPrimitiveColumn<Float64>(cursor, field, state.dictionaries);
                        else if (field.name == "positive" && field.type.kind == ArrowIPC::TypeKind::Struct)
                        {
                            (void)cursor.nextNode();
                            (void)cursor.nextBuffer();
                            for (const auto & pf : field.type.children)
                            {
                                if (pf.name == "offset")
                                    eh.positive_offsets = readPrimitiveColumn<Int32>(cursor, pf, state.dictionaries);
                                else if (pf.name == "bucket_counts")
                                    eh.positive_bucket_counts = readListPrimitiveColumn<UInt64>(cursor, pf);
                                else
                                    cursor.skipField(pf);
                            }
                        }
                        else if (field.name == "negative" && field.type.kind == ArrowIPC::TypeKind::Struct)
                        {
                            (void)cursor.nextNode();
                            (void)cursor.nextBuffer();
                            for (const auto & nf : field.type.children)
                            {
                                if (nf.name == "offset")
                                    eh.negative_offsets = readPrimitiveColumn<Int32>(cursor, nf, state.dictionaries);
                                else if (nf.name == "bucket_counts")
                                    eh.negative_bucket_counts = readListPrimitiveColumn<UInt64>(cursor, nf);
                                else
                                    cursor.skipField(nf);
                            }
                        }
                        else if (field.name == "flags")
                            eh.flags = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                        else
                            cursor.skipField(field);
                    }
                    break;
                }
                case proto::SUMMARY_DATA_POINTS:
                {
                    auto & sv = result.batch.summary_dps;
                    sv.num_rows = num_rows;
                    for (const auto & field : state.schema.fields)
                    {
                        if (field.name == "id")
                        {
                            auto col = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), sv.ids, &sv.has_id);
                        }
                        else if (field.name == "parent_id")
                        {
                            auto col = readPrimitiveColumn<UInt16>(cursor, field, state.dictionaries);
                            decodeDeltaColumn(col, isPlainEncodedField(field), sv.parent_ids);
                        }
                        else if (field.name == "time_unix_nano")
                            sv.time_unix_nano = readPrimitiveColumn<Int64>(cursor, field, state.dictionaries);
                        else if (field.name == "count")
                            sv.counts = readPrimitiveColumn<UInt64>(cursor, field, state.dictionaries);
                        else if (field.name == "sum")
                            sv.sums = readPrimitiveColumn<Float64>(cursor, field, state.dictionaries);
                        else if (field.name == "quantile")
                            sv.quantiles = readQuantileListColumn(cursor, field);
                        else if (field.name == "flags")
                            sv.flags = readPrimitiveColumn<UInt32>(cursor, field, state.dictionaries);
                        else
                            cursor.skipField(field);
                    }
                    break;
                }
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported OTAP metrics payload type {}", static_cast<int>(ptype));
            }
        }
    }

    return result;
}

}

#endif
