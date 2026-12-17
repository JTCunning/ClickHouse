#include <Interpreters/ContextTimeSeriesTagsCollector.h>

#include <Core/TimeSeries/TimeSeriesTagsTransforms.h>
#include <Core/TimeSeries/getTimeSeriesTagsSamplingKey.h>

#include <Common/PODArray.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FieldVisitors.h>
#include <Common/SharedLockGuard.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <base/unaligned.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
}

namespace
{
    using TagViews = ContextTimeSeriesTagsCollector::TagViews;
    using Group = ContextTimeSeriesTagsCollector::Group;

    const Group INVALID_GROUP = static_cast<Group>(-1);
    const TimeSeriesTagView EMPTY_TAGS_SENTINEL{};

    [[noreturn]] void throwGroupOutOfBound(Group group, size_t num_groups)
    {
        if (num_groups > 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Group {} is out of bounds, must be between 0 and {}", group, num_groups - 1);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No groups exist");
    }

    [[noreturn]] void throwIDWasAddedWithOtherTags(const IColumn & id_column, size_t row, TagViews tags, TagViews existing_tags)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot add identifier {} with tags {} because it was added before with tags {}",
                        applyVisitor(FieldVisitorToString{}, id_column[row]),
                        ContextTimeSeriesTagsCollector::toString(tags),
                        ContextTimeSeriesTagsCollector::toString(existing_tags));
    }

    [[noreturn]] void throwUnknownID(const IColumn & id_column, size_t row)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown identifier {}", applyVisitor(FieldVisitorToString{}, id_column[row]));
    }

    struct GroupPairHash
    {
        size_t operator()(const std::pair<Group, Group> & p) const
        {
            return CityHash_v1_0_2::Hash128to64({p.first, p.second});
        }
    };

    /// Represents an identifier column with Const/Sparse/LowCardinality/Nullable wrappers removed.
    struct UnwrappedIDColumn
    {
        ColumnPtr column;                   /// The full column, it keeps `data` and `null_map` alive.
        const IColumn * data = nullptr;     /// The column containing values of identifiers (not Nullable).
        std::optional<NullMapView> null_map; /// The null map if the original column was Nullable and has a null map.
        bool is_nullable = false;           /// Whether the original column was Nullable.
    };

    UnwrappedIDColumn unwrapIDColumn(const ColumnPtr & id_column)
    {
        UnwrappedIDColumn res;
        res.column = id_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        res.data = res.column.get();
        res.null_map.reset();
        if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(res.data))
        {
            res.null_map = nullable_column->tryGetNullMapData();
            res.is_nullable = true;
            res.data = &nullable_column->getNestedColumn();
        }
        return res;
    }

    /// Converts an element of an identifier column to its representation in a typed map.
    UInt64 toIDComponent(UInt64 x) { return x; }
    UInt128 toIDComponent(const UInt128 & x) { return x; }
    UInt128 toIDComponent(const UUID & x) { return x.toUnderType(); }

    /// Gets identifiers stored in a single column.
    template <typename Type>
    struct OneComponentID
    {
        using IDType = decltype(toIDComponent(Type{}));
        const Type * data;
        [[nodiscard]] IDType get(size_t i) const { return toIDComponent(data[i]); }
    };

    /// Gets identifiers stored in a `FixedString(16)` column, which holds them as raw bytes
    /// without a separate element type, so they are read with the same representation as UInt128.
    struct FixedString16ID
    {
        using IDType = UInt128;
        const UInt8 * data;
        [[nodiscard]] IDType get(size_t i) const { return unalignedLoad<UInt128>(data + sizeof(UInt128) * i); }
    };

    /// Gets identifiers stored in a two-element tuple column by combining two component getters.
    template <typename FirstGetter, typename SecondGetter>
    struct TwoComponentID
    {
        using IDType = std::pair<typename FirstGetter::IDType, typename SecondGetter::IDType>;
        FirstGetter first;
        SecondGetter second;
        [[nodiscard]] IDType get(size_t i) const { return {first.get(i), second.get(i)}; }
    };

    /// Gets identifier components stored in a LowCardinality column: the per-row dictionary index
    /// addresses the getter of the dictionary column, producing the same native representation
    /// as a plain column of the dictionary type.
    template <typename IndexType, typename DictionaryGetter>
    struct LowCardinalityID
    {
        using IDType = typename DictionaryGetter::IDType;
        const IndexType * indexes;
        DictionaryGetter dictionary;
        [[nodiscard]] IDType get(size_t i) const { return dictionary.get(indexes[i]); }
    };

    /// Calls `func` with the raw data of a LowCardinality index column.
    template <typename F>
    void dispatchLowCardinalityIndexes(const IColumn & indexes, F && func)
    {
        if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(&indexes))
            func(indexes_uint8->getData().data());
        else if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(&indexes))
            func(indexes_uint16->getData().data());
        else if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(&indexes))
            func(indexes_uint32->getData().data());
        else if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(&indexes))
            func(indexes_uint64->getData().data());
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected index column {} of a LowCardinality column", indexes.getName());
    }

    /// Calls `func` with the typed id getter matching the column's layout and returns true,
    /// or returns false if there is no typed map for this column's layout (the generic map must be used).
    template <typename F>
    bool dispatchIDType(const IColumn & id_data, F && func)
    {
        if (const auto * column_uint64 = typeid_cast<const ColumnUInt64 *>(&id_data))
        {
            func(OneComponentID<UInt64>{column_uint64->getData().data()});
            return true;
        }
        if (const auto * column_uint128 = typeid_cast<const ColumnUInt128 *>(&id_data))
        {
            func(OneComponentID<UInt128>{column_uint128->getData().data()});
            return true;
        }
        if (const auto * column_uuid = typeid_cast<const ColumnUUID *>(&id_data))
        {
            func(OneComponentID<UUID>{column_uuid->getData().data()});
            return true;
        }
        if (const auto * column_fixed_string = typeid_cast<const ColumnFixedString *>(&id_data))
        {
            if (column_fixed_string->getN() == sizeof(UInt128))
            {
                func(FixedString16ID{column_fixed_string->getChars().data()});
                return true;
            }
            return false;
        }

        const auto * column_tuple = typeid_cast<const ColumnTuple *>(&id_data);
        if (!column_tuple || (column_tuple->tupleSize() != 2))
            return false;

        const auto * first = typeid_cast<const ColumnUInt64 *>(&column_tuple->getColumn(0));
        if (!first)
            return false;
        OneComponentID<UInt64> first_getter{first->getData().data()};

        const IColumn & second_column = column_tuple->getColumn(1);
        if (const auto * second_uint64 = typeid_cast<const ColumnUInt64 *>(&second_column))
        {
            func(TwoComponentID{first_getter, OneComponentID<UInt64>{second_uint64->getData().data()}});
            return true;
        }
        if (const auto * second_uint128 = typeid_cast<const ColumnUInt128 *>(&second_column))
        {
            func(TwoComponentID{first_getter, OneComponentID<UInt128>{second_uint128->getData().data()}});
            return true;
        }
        if (const auto * second_uuid = typeid_cast<const ColumnUUID *>(&second_column))
        {
            func(TwoComponentID{first_getter, OneComponentID<UUID>{second_uuid->getData().data()}});
            return true;
        }
        if (const auto * second_fixed_string = typeid_cast<const ColumnFixedString *>(&second_column))
        {
            if (second_fixed_string->getN() == sizeof(UInt128))
            {
                func(TwoComponentID{first_getter, FixedString16ID{second_fixed_string->getChars().data()}});
                return true;
            }
            return false;
        }

        /// A dictionary-encoded (LowCardinality) second component is read through its dictionary:
        /// the getter produces the same native representation as a plain column of the dictionary
        /// type, so these identifiers share their typed map with the plain layout (the store side
        /// receives materialized columns and picks that same map).
        if (const auto * second_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&second_column))
        {
            if (second_low_cardinality->nestedIsNullable())
                return false;

            const IColumn & dictionary = *second_low_cardinality->getDictionary().getNestedColumn();
            bool dispatched = false;
            dispatchLowCardinalityIndexes(second_low_cardinality->getIndexes(), [&](const auto * index_data)
            {
                if (const auto * dictionary_uint64 = typeid_cast<const ColumnUInt64 *>(&dictionary))
                {
                    func(TwoComponentID{first_getter, LowCardinalityID{index_data, OneComponentID<UInt64>{dictionary_uint64->getData().data()}}});
                    dispatched = true;
                }
                else if (const auto * dictionary_uint128 = typeid_cast<const ColumnUInt128 *>(&dictionary))
                {
                    func(TwoComponentID{first_getter, LowCardinalityID{index_data, OneComponentID<UInt128>{dictionary_uint128->getData().data()}}});
                    dispatched = true;
                }
                else if (const auto * dictionary_uuid = typeid_cast<const ColumnUUID *>(&dictionary))
                {
                    func(TwoComponentID{first_getter, LowCardinalityID{index_data, OneComponentID<UUID>{dictionary_uuid->getData().data()}}});
                    dispatched = true;
                }
                else if (const auto * dictionary_fixed_string = typeid_cast<const ColumnFixedString *>(&dictionary))
                {
                    if (dictionary_fixed_string->getN() == sizeof(UInt128))
                    {
                        func(TwoComponentID{first_getter, LowCardinalityID{index_data, FixedString16ID{dictionary_fixed_string->getChars().data()}}});
                        dispatched = true;
                    }
                }
            });
            return dispatched;
        }

        return false;
    }

    /// For an id layout the typed dispatch does not handle, returns the column with any remaining
    /// dictionary encoding materialized (e.g. a LowCardinality first tuple component), to retry
    /// the dispatch with: the choice between a typed map and the generic map must match the store
    /// side, which receives materialized columns. Returns null if there is nothing to materialize.
    ColumnPtr tryMaterializeUnhandledLowCardinalityID(const IColumn & id_data)
    {
        ColumnPtr materialized = recursiveRemoveLowCardinality(id_data.getPtr());
        if (materialized.get() == &id_data)
            return nullptr;
        return materialized;
    }

    /// Serializes identifiers from a column to be used as keys in the mapping.
    /// Identifiers which are NULLs are skipped (their keys are left empty).
    VectorWithMemoryTracking<std::string_view> serializeIDs(const IColumn & id_data, const UInt8 * null_map, Arena & arena)
    {
        size_t num_rows = id_data.size();
        VectorWithMemoryTracking<std::string_view> keys;
        keys.resize(num_rows);
        for (size_t i = 0; i != num_rows; ++i)
        {
            if (null_map && null_map[i])
                continue;
            const char * begin = nullptr;
            keys[i] = id_data.serializeValueIntoArena(i, arena, begin, /* settings = */ nullptr);
        }
        return keys;
    }

    template <typename TransformFunc2>
    class TransformFunc2To1Adapter
    {
    public:
        static constexpr bool preserves_backing_strings = false;

        TransformFunc2To1Adapter(
            TransformFunc2 && transform_func_, TagViews other_argument_, bool is_other_argument_second_)
            : transform_func(std::move(transform_func_))
            , other_argument(other_argument_)
            , is_other_argument_second(is_other_argument_second_)
        {
        }

        TagViews operator()(TagViews tags, Arena & arena)
        {
            if (is_other_argument_second)
                return transform_func(tags, other_argument, arena);
            else
                return transform_func(other_argument, tags, arena);
        }

    private:
        TransformFunc2 transform_func;
        TagViews other_argument;
        bool is_other_argument_second;
    };

    std::string_view findTagValue(TagViews tags, std::string_view tag_to_extract, bool & found)
    {
        auto it = std::lower_bound(
            tags.begin(),
            tags.end(),
            tag_to_extract,
            [](const TimeSeriesTagView & tag, std::string_view target) { return tag.first < target; });
        if (it != tags.end() && it->first == tag_to_extract)
        {
            found = true;
            return it->second;
        }
        found = false;
        return {};
    }
}


ContextTimeSeriesTagsCollector::SegmentedGroupTable::~SegmentedGroupTable()
{
    AllocatorWithMemoryTracking<GroupEntry> alloc;
    for (size_t seg_idx = 0; seg_idx != MAX_SEGMENTS; ++seg_idx)
    {
        if (auto * seg = segments[seg_idx].load(std::memory_order_relaxed))
        {
            size_t cap = segmentCapacity(seg_idx);
            alloc.deallocate(seg, cap);
        }
    }
}

size_t ContextTimeSeriesTagsCollector::SegmentedGroupTable::segmentCapacity(size_t seg_idx)
{
    return seg_idx == 0 ? FIRST_SEGMENT_SIZE : (1ULL << (seg_idx + FIRST_SEGMENT_BITS - 1));
}

std::pair<size_t, size_t> ContextTimeSeriesTagsCollector::SegmentedGroupTable::locateGroup(Group group)
{
    size_t seg_idx = std::bit_width(group >> FIRST_SEGMENT_BITS);
    size_t base = seg_idx == 0 ? 0 : (1ULL << (seg_idx + FIRST_SEGMENT_BITS - 1));
    return {seg_idx, static_cast<size_t>(group - base)};
}

ContextTimeSeriesTagsCollector::GroupEntry * ContextTimeSeriesTagsCollector::SegmentedGroupTable::getOrCreateSegment(size_t seg_idx)
{
    if (auto * seg = segments[seg_idx].load(std::memory_order_acquire))
        return seg;

    std::lock_guard lock{segment_alloc_mutex};
    if (auto * seg = segments[seg_idx].load(std::memory_order_relaxed))
        return seg;

    size_t cap = segmentCapacity(seg_idx);
    AllocatorWithMemoryTracking<GroupEntry> alloc;
    GroupEntry * seg = alloc.allocate(cap);
    std::uninitialized_value_construct_n(seg, cap);
    segments[seg_idx].store(seg, std::memory_order_release);
    return seg;
}

Group ContextTimeSeriesTagsCollector::SegmentedGroupTable::reserveBatch(size_t count)
{
    return next_group.fetch_add(count, std::memory_order_relaxed);
}

void ContextTimeSeriesTagsCollector::SegmentedGroupTable::publishAt(Group group, TagViews tags, UInt64 sampling_key)
{
    auto [seg_idx, offset] = locateGroup(group);
    GroupEntry * seg = getOrCreateSegment(seg_idx);
    GroupEntry & entry = seg[offset];
    entry.size = tags.size();
    entry.sampling_key = sampling_key;
    const TimeSeriesTagView * ptr = tags.empty() ? &EMPTY_TAGS_SENTINEL : tags.data();
    entry.data.store(ptr, std::memory_order_release);
}

Group ContextTimeSeriesTagsCollector::SegmentedGroupTable::publish(TagViews tags, UInt64 sampling_key)
{
    Group group = reserveBatch(1);
    publishAt(group, tags, sampling_key);
    return group;
}

std::pair<TagViews, UInt64> ContextTimeSeriesTagsCollector::SegmentedGroupTable::getTagsAndSamplingKey(Group group) const
{
    UInt64 count = next_group.load(std::memory_order_acquire);
    if (group >= count)
        throwGroupOutOfBound(group, count);

    auto [seg_idx, offset] = locateGroup(group);
    if (seg_idx >= MAX_SEGMENTS)
        throwGroupOutOfBound(group, count);

    const GroupEntry * seg = segments[seg_idx].load(std::memory_order_acquire);
    if (!seg)
        throwGroupOutOfBound(group, count);

    const GroupEntry & entry = seg[offset];
    const TimeSeriesTagView * ptr = entry.data.load(std::memory_order_acquire);
    if (!ptr)
        throwGroupOutOfBound(group, count);

    return {TagViews{ptr, entry.size}, entry.sampling_key};
}

TagViews ContextTimeSeriesTagsCollector::SegmentedGroupTable::getTags(Group group) const
{
    return getTagsAndSamplingKey(group).first;
}

UInt64 ContextTimeSeriesTagsCollector::SegmentedGroupTable::getSamplingKey(Group group) const
{
    return getTagsAndSamplingKey(group).second;
}


String ContextTimeSeriesTagsCollector::toString(TagViews tags)
{
    WriteBufferFromOwnString ostr;
    ostr << "{";
    for (size_t i = 0; i != tags.size(); ++i)
    {
        if (i)
            ostr << ", ";
        ostr << quoteString(tags[i].first) << ": " << quoteString(tags[i].second);
    }
    ostr << "}";
    return ostr.str();
}


ContextTimeSeriesTagsCollector::TagsKey::TagsKey(TagViews tags_)
    : tags(tags_)
    , hash(getTimeSeriesTagsSamplingKey(tags_))
{
}


bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKey & left, const TagsKey & right) const
{
    return left.hash == right.hash && areTimeSeriesTagsEqual(left.tags, right.tags);
}


ContextTimeSeriesTagsCollector::ContextTimeSeriesTagsCollector()
{
    /// Group #0 is reserved for an empty set of tags.
    Group group = getOrAddGroupForKey(TagsKey{TagViews{}, 0}, /* backing_strings_owned = */ true, /* descriptor_owned = */ true);
    chassert(group == getGroupForNoTags());
}


ContextTimeSeriesTagsCollector::~ContextTimeSeriesTagsCollector() = default;


TagViews ContextTimeSeriesTagsCollector::internTagsInArena(Arena & arena, TagViews tags, bool backing_strings_owned, bool descriptor_owned)
{
    if (tags.empty() || descriptor_owned)
        return tags;

    const size_t pairs_bytes = tags.size() * sizeof(TimeSeriesTagView);

    if (backing_strings_owned)
    {
        auto * dst = reinterpret_cast<TimeSeriesTagView *>(arena.alignedAlloc(pairs_bytes, alignof(TimeSeriesTagView)));
        std::memcpy(dst, tags.data(), pairs_bytes);
        return {dst, tags.size()};
    }

    size_t str_bytes = 0;
    for (const auto & [name, value] : tags)
        str_bytes += name.size() + value.size();

    char * buf = arena.alignedAlloc(pairs_bytes + str_bytes, alignof(TimeSeriesTagView));
    auto * dst = reinterpret_cast<TimeSeriesTagView *>(buf);
    char * str_pos = buf + pairs_bytes;

    for (size_t i = 0; i != tags.size(); ++i)
    {
        const auto & [name, value] = tags[i];
        char * stored_name = str_pos;
        if (!name.empty())
        {
            std::memcpy(stored_name, name.data(), name.size());
            str_pos += name.size();
        }
        char * stored_value = str_pos;
        if (!value.empty())
        {
            std::memcpy(stored_value, value.data(), value.size());
            str_pos += value.size();
        }
        dst[i] = {std::string_view{stored_name, name.size()}, std::string_view{stored_value, value.size()}};
    }

    return {dst, tags.size()};
}


Group ContextTimeSeriesTagsCollector::getOrAddGroupForKey(const TagsKey & key, bool backing_strings_owned, bool descriptor_owned)
{
    auto & shard = shards[shardIndex(key.hash)];
    {
        SharedLockGuard lock{shard.mutex};
        if (auto it = shard.groups_for_tags.find(key); it != shard.groups_for_tags.end())
            return it->second;
    }

    std::lock_guard lock{shard.mutex};
    auto [it, inserted] = shard.groups_for_tags.try_emplace(key, INVALID_GROUP);
    if (!inserted)
        return it->second;

    try
    {
        TagViews stored_tags = internTagsInArena(shard.arena, key.tags, backing_strings_owned, descriptor_owned);
        it->first.tags = stored_tags;
        Group group = group_table.publish(stored_tags, key.hash);
        it->second = group;
        return group;
    }
    catch (...)
    {
        shard.groups_for_tags.erase(it);
        throw;
    }
}


void ContextTimeSeriesTagsCollector::resolveKeysBatched(std::span<const BatchKeyInput> inputs, std::span<Group> out_groups)
{
    const size_t n = inputs.size();
    chassert(out_groups.size() == n);

    if (n <= 64)
    {
        for (size_t i = 0; i != n; ++i)
        {
            if (inputs[i].key.tags.empty())
                out_groups[i] = getGroupForNoTags();
            else
                out_groups[i] = getOrAddGroupForKey(inputs[i].key, inputs[i].backing_strings_owned, inputs[i].descriptor_owned);
        }
        return;
    }

    std::array<UInt32, NUM_SHARDS> counts{};
    size_t non_empty = 0;
    for (size_t i = 0; i != n; ++i)
    {
        if (inputs[i].key.tags.empty())
        {
            out_groups[i] = getGroupForNoTags();
        }
        else
        {
            ++counts[shardIndex(inputs[i].key.hash)];
            ++non_empty;
        }
    }

    if (non_empty == 0)
        return;

    std::array<UInt32, NUM_SHARDS + 1> offsets{};
    for (size_t s = 0; s != NUM_SHARDS; ++s)
        offsets[s + 1] = offsets[s] + counts[s];

    std::array<UInt32, NUM_SHARDS> write_pos{};
    std::copy_n(offsets.begin(), NUM_SHARDS, write_pos.begin());

    VectorWithMemoryTracking<UInt32> order(non_empty);
    for (size_t i = 0; i != n; ++i)
    {
        if (!inputs[i].key.tags.empty())
        {
            size_t s = shardIndex(inputs[i].key.hash);
            order[write_pos[s]++] = static_cast<UInt32>(i);
        }
    }

    static std::atomic<UInt32> stagger{0};
    const size_t start_shard = stagger.fetch_add(1, std::memory_order_relaxed) & (NUM_SHARDS - 1);

    constexpr Group PENDING_BIT = 1ULL << 63;
    struct PendingEntry
    {
        TagViews stored_tags;
        UInt64 hash;
        Group * map_slot;
    };
    VectorWithMemoryTracking<PendingEntry> pending;
    bool prefer_exclusive = false;

    for (size_t step = 0; step != NUM_SHARDS; ++step)
    {
        const size_t s = (start_shard + step) & (NUM_SHARDS - 1);
        const UInt32 begin = offsets[s];
        const UInt32 end = offsets[s + 1];
        if (begin == end)
            continue;

        const size_t bucket_len = end - begin;
        auto & shard = shards[s];

        size_t bucket_misses = bucket_len;
        if (!prefer_exclusive)
        {
            bucket_misses = 0;
            {
                SharedLockGuard lock{shard.mutex};
                for (UInt32 p = begin; p != end; ++p)
                {
                    const UInt32 idx = order[p];
                    if (auto it = shard.groups_for_tags.find(inputs[idx].key); it != shard.groups_for_tags.end())
                    {
                        out_groups[idx] = it->second;
                    }
                    else
                    {
                        out_groups[idx] = INVALID_GROUP;
                        ++bucket_misses;
                    }
                }
            }
            if (bucket_misses == 0)
                continue;
            if (bucket_misses * 2 > bucket_len)
                prefer_exclusive = true;
        }
        else
        {
            for (UInt32 p = begin; p != end; ++p)
                out_groups[order[p]] = INVALID_GROUP;
        }

        pending.clear();
        size_t hits_in_exclusive = 0;
        std::lock_guard lock{shard.mutex};
        shard.groups_for_tags.reserve(shard.groups_for_tags.size() + bucket_misses);
        try
        {
            for (UInt32 p = begin; p != end; ++p)
            {
                const UInt32 idx = order[p];
                if (out_groups[idx] != INVALID_GROUP)
                    continue;
                const auto & in = inputs[idx];
                const UInt64 local_k = pending.size();
                auto [it, inserted] = shard.groups_for_tags.try_emplace(in.key, PENDING_BIT | local_k);
                if (!inserted)
                {
                    out_groups[idx] = it->second;
                    ++hits_in_exclusive;
                }
                else
                {
                    try
                    {
                        TagViews stored_tags = internTagsInArena(shard.arena, in.key.tags, in.backing_strings_owned, in.descriptor_owned);
                        it->first.tags = stored_tags;
                        pending.push_back({stored_tags, in.key.hash, &it->second});
                        out_groups[idx] = PENDING_BIT | local_k;
                    }
                    catch (...)
                    {
                        shard.groups_for_tags.erase(it);
                        throw;
                    }
                }
            }

            if (!pending.empty())
            {
                const Group base = group_table.reserveBatch(pending.size());
                for (size_t k = 0; k != pending.size(); ++k)
                {
                    const Group group = base + k;
                    group_table.publishAt(group, pending[k].stored_tags, pending[k].hash);
                    *pending[k].map_slot = group;
                }
                for (UInt32 p = begin; p != end; ++p)
                {
                    Group & group = out_groups[order[p]];
                    if (group & PENDING_BIT)
                        group = base + (group & ~PENDING_BIT);
                }
            }
        }
        catch (...)
        {
            for (const auto & entry : pending)
            {
                if (*entry.map_slot & PENDING_BIT)
                    shard.groups_for_tags.erase(TagsKey{entry.stored_tags, entry.hash});
            }
            throw;
        }

        if (prefer_exclusive && hits_in_exclusive * 2 > bucket_len)
            prefer_exclusive = false;
    }
}


Group ContextTimeSeriesTagsCollector::getGroupForTags(TagViews tags)
{
    if (tags.empty())
        return getGroupForNoTags();
    return getOrAddGroupForKey(TagsKey{tags});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::getGroupForTags(std::span<const TagViews> tags_vector)
{
    VectorWithMemoryTracking<Group> res;
    res.resize(tags_vector.size(), INVALID_GROUP);

    if (tags_vector.size() <= 64)
    {
        TagViews prev_tags;
        bool has_prev = false;
        Group prev_group = INVALID_GROUP;

        for (size_t i = 0; i != tags_vector.size(); ++i)
        {
            TagViews tags = tags_vector[i];
            if (tags.empty())
            {
                res[i] = getGroupForNoTags();
                continue;
            }
            if (has_prev && ((tags.data() == prev_tags.data() && tags.size() == prev_tags.size()) || areTimeSeriesTagsEqual(tags, prev_tags)))
            {
                res[i] = prev_group;
                continue;
            }
            prev_group = getOrAddGroupForKey(TagsKey{tags});
            prev_tags = tags;
            has_prev = true;
            res[i] = prev_group;
        }
        return res;
    }

    VectorWithMemoryTracking<BatchKeyInput> inputs;
    inputs.reserve(tags_vector.size());
    for (TagViews tags : tags_vector)
        inputs.push_back(BatchKeyInput{.key = tags.empty() ? TagsKey{tags, 0} : TagsKey{tags}});

    resolveKeysBatched(inputs, res);
    return res;
}


TagViews ContextTimeSeriesTagsCollector::getTagsByGroup(Group group) const
{
    return group_table.getTags(group);
}


VectorWithMemoryTracking<TagViews> ContextTimeSeriesTagsCollector::getTagsByGroup(std::span<const Group> groups_) const
{
    VectorWithMemoryTracking<TagViews> res;
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
        res[i] = group_table.getTags(groups_[i]);
    return res;
}


UInt64 ContextTimeSeriesTagsCollector::getSamplingKeyByGroup(Group group) const
{
    return group_table.getSamplingKey(group);
}


void ContextTimeSeriesTagsCollector::getSamplingKeyByGroup(std::span<const Group> groups_, PaddedPODArray<UInt64> & res) const
{
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
        res[i] = group_table.getSamplingKey(groups_[i]);
}


String ContextTimeSeriesTagsCollector::extractTag(Group group, const String & tag_to_extract) const
{
    bool found = false;
    auto value = findTagValue(group_table.getTags(group), tag_to_extract, found);
    return found ? String{value} : String{};
}

VectorWithMemoryTracking<String> ContextTimeSeriesTagsCollector::extractTag(std::span<const Group> groups_, const String & tag_to_extract) const
{
    VectorWithMemoryTracking<String> res;
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
    {
        bool found = false;
        auto value = findTagValue(group_table.getTags(groups_[i]), tag_to_extract, found);
        if (found)
            res[i].assign(value.data(), value.size());
    }
    return res;
}

void ContextTimeSeriesTagsCollector::extractTag(
    std::span<const Group> groups_,
    const String & tag_to_extract,
    ColumnString & out_column,
    PaddedPODArray<UInt8> & null_map) const
{
    out_column.reserve(groups_.size());
    null_map.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
    {
        bool found = false;
        auto value = findTagValue(group_table.getTags(groups_[i]), tag_to_extract, found);
        if (found)
        {
            out_column.insertData(value.data(), value.size());
            null_map[i] = value.empty();
        }
        else
        {
            out_column.insertDefault();
            null_map[i] = 1;
        }
    }
}


template <typename IDType>
ContextTimeSeriesTagsCollector::FlatMap<IDType, Group, ContextTimeSeriesTagsCollector::IDMapHash> &
ContextTimeSeriesTagsCollector::Shard::getTypedIDMap()
{
    if constexpr (std::is_same_v<IDType, UInt64>)
        return id_map_uint64;
    else if constexpr (std::is_same_v<IDType, UInt128>)
        return id_map_uint128;
    else if constexpr (std::is_same_v<IDType, std::pair<UInt64, UInt64>>)
        return id_map_pair_uint64_uint64;
    else
    {
        static_assert(std::is_same_v<IDType, std::pair<UInt64, UInt128>>);
        return id_map_pair_uint64_uint128;
    }
}


template <typename IDType>
const ContextTimeSeriesTagsCollector::FlatMap<IDType, Group, ContextTimeSeriesTagsCollector::IDMapHash> &
ContextTimeSeriesTagsCollector::Shard::getTypedIDMap() const
{
    if constexpr (std::is_same_v<IDType, UInt64>)
        return id_map_uint64;
    else if constexpr (std::is_same_v<IDType, UInt128>)
        return id_map_uint128;
    else if constexpr (std::is_same_v<IDType, std::pair<UInt64, UInt64>>)
        return id_map_pair_uint64_uint64;
    else
    {
        static_assert(std::is_same_v<IDType, std::pair<UInt64, UInt128>>);
        return id_map_pair_uint64_uint128;
    }
}


void ContextTimeSeriesTagsCollector::storeTags(const ColumnPtr & id_column, std::span<const TagViews> tags_vector)
{
    auto unwrapped = unwrapIDColumn(id_column);
    std::optional<NullMapView> null_map = unwrapped.null_map;
    size_t num_rows = unwrapped.data->size();
    chassert(num_rows == tags_vector.size());

    size_t num_rows_to_store = num_rows;
    if (null_map)
        num_rows_to_store -= countBytesInFilter(*null_map);
    if (!num_rows_to_store)
        return;

    const UInt8 * null_map_data = null_map ? null_map->data() : nullptr;

    bool dispatched = dispatchIDType(*unwrapped.data, [&](const auto & id_getter)
    {
        storeTagsTyped(id_getter, *unwrapped.data, null_map_data, tags_vector);
    });
    if (dispatched)
        return;

    if (ColumnPtr materialized = tryMaterializeUnhandledLowCardinalityID(*unwrapped.data))
    {
        dispatched = dispatchIDType(*materialized, [&](const auto & id_getter)
        {
            storeTagsTyped(id_getter, *materialized, null_map_data, tags_vector);
        });
        if (!dispatched)
            storeTagsGeneric(*materialized, null_map_data, tags_vector);
        return;
    }

    storeTagsGeneric(*unwrapped.data, null_map_data, tags_vector);
}


template <typename IDGetter>
void ContextTimeSeriesTagsCollector::storeTagsTyped(
    const IDGetter & id_getter,
    const IColumn & id_data,
    const UInt8 * null_map,
    std::span<const TagViews> tags_vector)
{
    using IDType = typename IDGetter::IDType;

    const size_t num_rows = tags_vector.size();
    if (num_rows <= 64)
    {
        IDType prev_id{};
        size_t prev_row = 0;
        bool has_prev = false;

        for (size_t i = 0; i != num_rows; ++i)
        {
            if (null_map && null_map[i])
                continue;

            IDType id = id_getter.get(i);
            if (has_prev && id == prev_id)
            {
                if (!areTimeSeriesTagsEqual(tags_vector[i], tags_vector[prev_row]))
                    throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], tags_vector[prev_row]);
                continue;
            }

            UInt64 id_hash = IDMapHash{}(id);
            auto & id_shard = shards[shardIndex(id_hash)];

            Group existing_group = INVALID_GROUP;
            {
                SharedLockGuard lock{id_shard.mutex};
                const auto & id_map = const_cast<const Shard &>(id_shard).template getTypedIDMap<IDType>();
                if (auto it = id_map.find(id); it != id_map.end())
                    existing_group = it->second;
            }

            if (existing_group != INVALID_GROUP)
            {
                TagViews existing_tags = group_table.getTags(existing_group);
                if (!areTimeSeriesTagsEqual(tags_vector[i], existing_tags))
                    throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], existing_tags);
                prev_id = id;
                prev_row = i;
                has_prev = true;
                continue;
            }

            Group group = getGroupForTags(tags_vector[i]);

            Group conflict_group = INVALID_GROUP;
            {
                std::lock_guard lock{id_shard.mutex};
                auto & id_map = id_shard.template getTypedIDMap<IDType>();
                auto [it, inserted] = id_map.try_emplace(id, group);
                if (!inserted && it->second != group)
                    conflict_group = it->second;
            }

            if (conflict_group != INVALID_GROUP)
                throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], group_table.getTags(conflict_group));

            prev_id = id;
            prev_row = i;
            has_prev = true;
        }
        return;
    }

    struct RowID
    {
        IDType id{};
        UInt32 row = 0;
        UInt8 shard = 0;
    };

    VectorWithMemoryTracking<RowID> rows;
    rows.reserve(num_rows);
    std::array<UInt32, NUM_SHARDS> counts{};

    IDType prev_id{};
    size_t prev_row = 0;
    bool has_prev = false;
    for (size_t i = 0; i != num_rows; ++i)
    {
        if (null_map && null_map[i])
            continue;

        IDType id = id_getter.get(i);
        if (has_prev && id == prev_id)
        {
            if (!areTimeSeriesTagsEqual(tags_vector[i], tags_vector[prev_row]))
                throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], tags_vector[prev_row]);
            continue;
        }

        UInt8 s = static_cast<UInt8>(shardIndex(IDMapHash{}(id)));
        rows.push_back({id, static_cast<UInt32>(i), s});
        ++counts[s];
        prev_id = id;
        prev_row = i;
        has_prev = true;
    }

    if (rows.empty())
        return;

    std::array<UInt32, NUM_SHARDS + 1> offsets{};
    for (size_t s = 0; s != NUM_SHARDS; ++s)
        offsets[s + 1] = offsets[s] + counts[s];

    std::array<UInt32, NUM_SHARDS> write_pos{};
    std::copy_n(offsets.begin(), NUM_SHARDS, write_pos.begin());

    VectorWithMemoryTracking<RowID> ordered(rows.size());
    for (const auto & item : rows)
        ordered[write_pos[item.shard]++] = item;

    static std::atomic<UInt32> stagger{0};
    const size_t start_shard = stagger.fetch_add(1, std::memory_order_relaxed) & (NUM_SHARDS - 1);

    VectorWithMemoryTracking<UInt32> miss_positions;
    miss_positions.reserve(ordered.size());

    for (size_t step = 0; step != NUM_SHARDS; ++step)
    {
        const size_t s = (start_shard + step) & (NUM_SHARDS - 1);
        const UInt32 begin = offsets[s];
        const UInt32 end = offsets[s + 1];
        if (begin == end)
            continue;

        auto & id_shard = shards[s];
        SharedLockGuard lock{id_shard.mutex};
        const auto & id_map = const_cast<const Shard &>(id_shard).template getTypedIDMap<IDType>();
        if (id_map.empty())
        {
            for (UInt32 p = begin; p != end; ++p)
                miss_positions.push_back(p);
            continue;
        }
        for (UInt32 p = begin; p != end; ++p)
        {
            const auto & item = ordered[p];
            if (auto it = id_map.find(item.id); it != id_map.end())
            {
                TagViews existing_tags = group_table.getTags(it->second);
                if (!areTimeSeriesTagsEqual(tags_vector[item.row], existing_tags))
                    throwIDWasAddedWithOtherTags(id_data, item.row, tags_vector[item.row], existing_tags);
            }
            else
            {
                miss_positions.push_back(p);
            }
        }
    }

    if (miss_positions.empty())
        return;

    VectorWithMemoryTracking<BatchKeyInput> key_inputs;
    key_inputs.reserve(miss_positions.size());
    for (UInt32 p : miss_positions)
    {
        TagViews tags = tags_vector[ordered[p].row];
        key_inputs.push_back(BatchKeyInput{.key = tags.empty() ? TagsKey{tags, 0} : TagsKey{tags}});
    }

    VectorWithMemoryTracking<Group> miss_groups(miss_positions.size(), INVALID_GROUP);
    resolveKeysBatched(key_inputs, miss_groups);

    size_t m = 0;
    while (m < miss_positions.size())
    {
        const size_t s = ordered[miss_positions[m]].shard;
        size_t m_end = m + 1;
        while (m_end < miss_positions.size() && ordered[miss_positions[m_end]].shard == s)
            ++m_end;

        auto & id_shard = shards[s];
        UInt32 conflict_row = 0;
        Group conflict_group = INVALID_GROUP;
        {
            std::lock_guard lock{id_shard.mutex};
            auto & id_map = id_shard.template getTypedIDMap<IDType>();
            id_map.reserve(id_map.size() + (m_end - m));
            for (size_t k = m; k != m_end; ++k)
            {
                const auto & item = ordered[miss_positions[k]];
                auto [it, inserted] = id_map.try_emplace(item.id, miss_groups[k]);
                if (!inserted && it->second != miss_groups[k])
                {
                    conflict_row = item.row;
                    conflict_group = it->second;
                    break;
                }
            }
        }

        if (conflict_group != INVALID_GROUP)
            throwIDWasAddedWithOtherTags(id_data, conflict_row, tags_vector[conflict_row], group_table.getTags(conflict_group));

        m = m_end;
    }
}


void ContextTimeSeriesTagsCollector::storeTagsGeneric(
    const IColumn & id_data,
    const UInt8 * null_map,
    std::span<const TagViews> tags_vector)
{
    size_t num_rows = tags_vector.size();

    Arena temp_arena;
    auto ids = serializeIDs(id_data, null_map, temp_arena);

    std::string_view prev_id;
    size_t prev_row = 0;

    for (size_t i = 0; i != num_rows; ++i)
    {
        std::string_view id = ids[i];
        if (id.empty())
            continue;

        if (!prev_id.empty() && id == prev_id)
        {
            if (!areTimeSeriesTagsEqual(tags_vector[i], tags_vector[prev_row]))
                throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], tags_vector[prev_row]);
            continue;
        }

        UInt64 id_hash = StringViewHash{}(id);
        auto & id_shard = shards[shardIndex(id_hash)];

        Group existing_group = INVALID_GROUP;
        {
            SharedLockGuard lock{id_shard.mutex};
            if (auto it = id_shard.generic_id_map.find(id); it != id_shard.generic_id_map.end())
                existing_group = it->second;
        }

        if (existing_group != INVALID_GROUP)
        {
            TagViews existing_tags = group_table.getTags(existing_group);
            if (!areTimeSeriesTagsEqual(tags_vector[i], existing_tags))
                throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], existing_tags);
            prev_id = id;
            prev_row = i;
            continue;
        }

        Group group = getGroupForTags(tags_vector[i]);

        Group conflict_group = INVALID_GROUP;
        {
            std::lock_guard lock{id_shard.mutex};
            if (auto it = id_shard.generic_id_map.find(id); it != id_shard.generic_id_map.end())
            {
                if (it->second != group)
                    conflict_group = it->second;
            }
            else
            {
                const char * stored = id_shard.arena.insert(id.data(), id.size());
                id_shard.generic_id_map.emplace(std::string_view{stored, id.size()}, group);
            }
        }

        if (conflict_group != INVALID_GROUP)
            throwIDWasAddedWithOtherTags(id_data, i, tags_vector[i], group_table.getTags(conflict_group));

        prev_id = id;
        prev_row = i;
    }
}


void ContextTimeSeriesTagsCollector::getGroupByID(const ColumnPtr & id_column, PaddedPODArray<Group> & res) const
{
    auto unwrapped = unwrapIDColumn(id_column);
    if (unwrapped.is_nullable)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected Nullable column {} of identifiers", id_column->getName());
    size_t num_rows = unwrapped.data->size();

    bool dispatched = dispatchIDType(*unwrapped.data, [&](const auto & id_getter)
    {
        getGroupByIDTyped(id_getter, *unwrapped.data, num_rows, res);
    });
    if (dispatched)
        return;

    if (ColumnPtr materialized = tryMaterializeUnhandledLowCardinalityID(*unwrapped.data))
    {
        dispatched = dispatchIDType(*materialized, [&](const auto & id_getter)
        {
            getGroupByIDTyped(id_getter, *materialized, num_rows, res);
        });
        if (!dispatched)
            getGroupByIDGeneric(*materialized, num_rows, res);
        return;
    }

    getGroupByIDGeneric(*unwrapped.data, num_rows, res);
}


template <typename IDGetter>
void ContextTimeSeriesTagsCollector::getGroupByIDTyped(
    const IDGetter & id_getter, const IColumn & id_data, size_t num_rows, PaddedPODArray<Group> & res) const
{
    using IDType = typename IDGetter::IDType;

    res.resize(num_rows);
    Group * __restrict out = res.data();

    /// Id columns arrive in long runs of equal values (samples are sorted by id), so reuse the previous row's group.
    IDType prev_id{};
    Group prev_group = INVALID_GROUP;
    for (size_t i = 0; i != num_rows; ++i)
    {
        IDType id = id_getter.get(i);
        if ((id == prev_id) && (prev_group != INVALID_GROUP))
        {
            out[i] = prev_group;
            continue;
        }
        const auto & id_shard = shards[shardIndex(IDMapHash{}(id))];
        Group found_group = INVALID_GROUP;
        {
            SharedLockGuard lock{id_shard.mutex};
            const auto & id_map = id_shard.template getTypedIDMap<IDType>();
            if (auto it = id_map.find(id); it != id_map.end())
                found_group = it->second;
        }
        if (found_group == INVALID_GROUP)
            throwUnknownID(id_data, i);
        prev_id = id;
        prev_group = found_group;
        out[i] = prev_group;
    }
}


void ContextTimeSeriesTagsCollector::getGroupByIDGeneric(const IColumn & id_data, size_t num_rows, PaddedPODArray<Group> & res) const
{
    Arena temp_arena;

    res.resize(num_rows);
    Group * __restrict out = res.data();

    /// Id columns arrive in long runs of equal values (samples are sorted by id), so reuse the previous row's group.
    Group prev_group = INVALID_GROUP;
    for (size_t i = 0; i != num_rows; ++i)
    {
        if ((i > 0) && id_data.compareAt(i, i - 1, id_data, /* nan_direction_hint = */ 1) == 0)
        {
            chassert(prev_group != INVALID_GROUP);
            out[i] = prev_group;
            continue;
        }
        const char * begin = nullptr;
        auto id = id_data.serializeValueIntoArena(i, temp_arena, begin, /* settings = */ nullptr);
        const auto & id_shard = shards[shardIndex(StringViewHash{}(id))];
        Group found_group = INVALID_GROUP;
        {
            SharedLockGuard lock{id_shard.mutex};
            if (auto it = id_shard.generic_id_map.find(id); it != id_shard.generic_id_map.end())
                found_group = it->second;
        }
        if (found_group == INVALID_GROUP)
            throwUnknownID(id_data, i);
        prev_group = found_group;
        out[i] = prev_group;
    }
}


VectorWithMemoryTracking<TagViews> ContextTimeSeriesTagsCollector::getTagsByID(const ColumnPtr & id_column) const
{
    auto unwrapped = unwrapIDColumn(id_column);
    if (unwrapped.is_nullable)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected Nullable column {} of identifiers", id_column->getName());
    size_t num_rows = unwrapped.data->size();

    VectorWithMemoryTracking<TagViews> res;
    bool dispatched = dispatchIDType(*unwrapped.data, [&](const auto & id_getter)
    {
        res = getTagsByIDTyped(id_getter, *unwrapped.data, num_rows);
    });
    if (dispatched)
        return res;

    if (ColumnPtr materialized = tryMaterializeUnhandledLowCardinalityID(*unwrapped.data))
    {
        dispatched = dispatchIDType(*materialized, [&](const auto & id_getter)
        {
            res = getTagsByIDTyped(id_getter, *materialized, num_rows);
        });
        if (dispatched)
            return res;

        return getTagsByIDGeneric(*materialized, num_rows);
    }

    return getTagsByIDGeneric(*unwrapped.data, num_rows);
}


template <typename IDGetter>
VectorWithMemoryTracking<TagViews> ContextTimeSeriesTagsCollector::getTagsByIDTyped(
    const IDGetter & id_getter, const IColumn & id_data, size_t num_rows) const
{
    using IDType = typename IDGetter::IDType;

    VectorWithMemoryTracking<TagViews> res;
    res.reserve(num_rows);

    /// Id columns arrive in long runs of equal values (samples are sorted by id), so reuse the previous row's tags.
    IDType prev_id{};
    TagViews prev_tags;
    bool has_prev = false;
    for (size_t i = 0; i != num_rows; ++i)
    {
        IDType id = id_getter.get(i);
        if (has_prev && id == prev_id)
        {
            res.push_back(prev_tags);
            continue;
        }
        const auto & id_shard = shards[shardIndex(IDMapHash{}(id))];
        Group found_group = INVALID_GROUP;
        {
            SharedLockGuard lock{id_shard.mutex};
            const auto & id_map = id_shard.template getTypedIDMap<IDType>();
            if (auto it = id_map.find(id); it != id_map.end())
                found_group = it->second;
        }
        if (found_group == INVALID_GROUP)
            throwUnknownID(id_data, i);
        prev_id = id;
        prev_tags = group_table.getTags(found_group);
        has_prev = true;
        res.push_back(prev_tags);
    }

    return res;
}


VectorWithMemoryTracking<TagViews> ContextTimeSeriesTagsCollector::getTagsByIDGeneric(
    const IColumn & id_data, size_t num_rows) const
{
    Arena temp_arena;
    auto keys = serializeIDs(id_data, nullptr, temp_arena);

    VectorWithMemoryTracking<TagViews> res;
    res.reserve(num_rows);

    for (size_t i = 0; i != num_rows; ++i)
    {
        const auto & id_shard = shards[shardIndex(StringViewHash{}(keys[i]))];
        Group found_group = INVALID_GROUP;
        {
            SharedLockGuard lock{id_shard.mutex};
            if (auto it = id_shard.generic_id_map.find(keys[i]); it != id_shard.generic_id_map.end())
                found_group = it->second;
        }
        if (found_group == INVALID_GROUP)
            throwUnknownID(id_data, i);
        res.push_back(group_table.getTags(found_group));
    }

    return res;
}


template <typename TransformFunc>
Group ContextTimeSeriesTagsCollector::transformTags(Group group, TransformFunc && transform_func)
{
    Arena transform_arena;
    TagViews old_tags = group_table.getTags(group);
    TagViews new_tags = transform_func(old_tags, transform_arena);
    if ((new_tags.data() == old_tags.data() && new_tags.size() == old_tags.size()) || areTimeSeriesTagsEqual(new_tags, old_tags))
        return group;
    if (new_tags.empty())
        return getGroupForNoTags();

    constexpr bool backing_strings_owned = std::decay_t<TransformFunc>::preserves_backing_strings;
    bool descriptor_owned = backing_strings_owned
        && new_tags.data() >= old_tags.data()
        && (new_tags.data() + new_tags.size()) <= (old_tags.data() + old_tags.size());
    return getOrAddGroupForKey(TagsKey{new_tags}, backing_strings_owned, descriptor_owned);
}


template <typename TransformFunc>
VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::transformTags(std::span<const Group> groups_, TransformFunc && transform_func)
{
    if (groups_.empty())
        return {};

    VectorWithMemoryTracking<Group> res;
    res.resize(groups_.size());

    Arena transform_arena;
    constexpr bool backing_strings_owned = std::decay_t<TransformFunc>::preserves_backing_strings;

    VectorWithMemoryTracking<Group> unique_groups;
    unique_groups.reserve(groups_.size());

    auto [min_group_it, max_group_it] = std::minmax_element(groups_.begin(), groups_.end());
    Group min_group = *min_group_it;
    Group group_range = *max_group_it - min_group;

    /// Groups are dense integer indices, and a block usually contains a compact range of them.
    /// Avoid a large lookup array when a block contains only a sparse subset of all known groups.
    constexpr size_t max_dense_range_to_input_size_ratio = 4;
    bool use_dense_mapping = group_range / groups_.size() < max_dense_range_to_input_size_ratio;

    if (use_dense_mapping)
    {
        const size_t not_found = groups_.size();
        VectorWithMemoryTracking<size_t> indices_by_group;
        indices_by_group.resize(static_cast<size_t>(group_range) + 1, not_found);

        for (size_t i = 0; i != groups_.size(); ++i)
        {
            Group old_group = groups_[i];
            size_t & index = indices_by_group[old_group - min_group];
            if (index == not_found)
            {
                index = unique_groups.size();
                unique_groups.push_back(old_group);
            }
            res[i] = index;
        }
    }
    else
    {
        FlatMap<Group, size_t> indices_by_group;

        for (size_t i = 0; i != groups_.size(); ++i)
        {
            Group old_group = groups_[i];
            auto [it, inserted] = indices_by_group.try_emplace(old_group, unique_groups.size());
            if (inserted)
                unique_groups.push_back(old_group);
            res[i] = it->second;
        }
    }

    VectorWithMemoryTracking<Group> unique_new_groups(unique_groups.size(), INVALID_GROUP);
    VectorWithMemoryTracking<size_t> lookup_positions;
    VectorWithMemoryTracking<BatchKeyInput> lookup_inputs;
    lookup_positions.reserve(unique_groups.size());
    lookup_inputs.reserve(unique_groups.size());

    for (size_t u = 0; u != unique_groups.size(); ++u)
    {
        Group old_group = unique_groups[u];
        TagViews old_tags = group_table.getTags(old_group);
        TagViews new_tags = transform_func(old_tags, transform_arena);
        if (new_tags.data() == old_tags.data() && new_tags.size() == old_tags.size())
        {
            unique_new_groups[u] = old_group;
        }
        else if (new_tags.empty())
        {
            unique_new_groups[u] = getGroupForNoTags();
        }
        else
        {
            bool descriptor_owned = backing_strings_owned
                && new_tags.data() >= old_tags.data()
                && (new_tags.data() + new_tags.size()) <= (old_tags.data() + old_tags.size());
            lookup_positions.push_back(u);
            lookup_inputs.push_back(BatchKeyInput{
                .key = TagsKey{new_tags},
                .backing_strings_owned = backing_strings_owned,
                .descriptor_owned = descriptor_owned});
        }
    }

    if (!lookup_inputs.empty())
    {
        VectorWithMemoryTracking<Group> resolved_groups(lookup_inputs.size(), INVALID_GROUP);
        resolveKeysBatched(lookup_inputs, resolved_groups);
        for (size_t k = 0; k != lookup_positions.size(); ++k)
            unique_new_groups[lookup_positions[k]] = resolved_groups[k];
    }

    for (Group & index : res)
        index = unique_new_groups[index];

    return res;
}


Group ContextTimeSeriesTagsCollector::removeTag(Group group, const String & tag_to_remove)
{
    return transformTags(group, TimeSeriesTagsTransforms::RemoveTag{tag_to_remove});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeTag(std::span<const Group> groups_, const String & tag_to_remove)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::RemoveTag{tag_to_remove});
}


Group ContextTimeSeriesTagsCollector::removeTags(Group group, const Strings & tags_to_remove)
{
    return transformTags(group, TimeSeriesTagsTransforms::RemoveTags{tags_to_remove});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeTags(std::span<const Group> groups_, const Strings & tags_to_remove)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::RemoveTags{tags_to_remove});
}


Group ContextTimeSeriesTagsCollector::removeAllTagsExcept(Group group, const Strings & tags_to_keep)
{
    return transformTags(group, TimeSeriesTagsTransforms::RemoveAllTagsExcept{tags_to_keep});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeAllTagsExcept(std::span<const Group> groups_, const Strings & tags_to_keep)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::RemoveAllTagsExcept{tags_to_keep});
}


template <typename TransformFunc2>
Group ContextTimeSeriesTagsCollector::transformTags2(Group group1, Group group2, TransformFunc2 && transform_func)
{
    Arena transform_arena;
    TagViews tags1 = group_table.getTags(group1);
    TagViews tags2 = group_table.getTags(group2);
    TagViews new_tags = transform_func(tags1, tags2, transform_arena);
    if (new_tags.data() == tags1.data() && new_tags.size() == tags1.size())
        return group1;
    if (new_tags.empty())
        return getGroupForNoTags();
    return getOrAddGroupForKey(TagsKey{new_tags});
}


template <typename TransformFunc2>
VectorWithMemoryTracking<Group>
ContextTimeSeriesTagsCollector::transformTags2(std::span<const Group> groups1, Group group2, TransformFunc2 && transform_func)
{
    return transformTags(
        groups1,
        TransformFunc2To1Adapter<TransformFunc2>
        {
            std::forward<TransformFunc2>(transform_func),
            /* other_argument = */ getTagsByGroup(group2),
            /* is_other_argument_second = */ true
        });
}


template <typename TransformFunc2>
VectorWithMemoryTracking<Group>
ContextTimeSeriesTagsCollector::transformTags2(Group group1, std::span<const Group> groups2, TransformFunc2 && transform_func)
{
    return transformTags(
        groups2,
        TransformFunc2To1Adapter<TransformFunc2>
        {
            std::forward<TransformFunc2>(transform_func),
            /* other_argument = */ getTagsByGroup(group1),
            /* is_other_argument_second = */ false
        });
}


template <typename TransformFunc2>
VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::transformTags2(std::span<const Group> groups1, std::span<const Group> groups2, TransformFunc2 && transform_func)
{
    chassert(groups1.size() == groups2.size());

    VectorWithMemoryTracking<Group> res;
    res.resize(groups1.size());

    Arena transform_arena;
    FlatMap<std::pair<Group, Group>, Group, GroupPairHash> new_group_by_pair;

    for (size_t i = 0; i != groups1.size(); ++i)
    {
        Group group1 = groups1[i];
        Group group2 = groups2[i];
        auto [it, inserted] = new_group_by_pair.try_emplace(std::make_pair(group1, group2), INVALID_GROUP);
        if (inserted)
        {
            TagViews tags1 = group_table.getTags(group1);
            TagViews tags2 = group_table.getTags(group2);
            TagViews new_tags = transform_func(tags1, tags2, transform_arena);
            if (new_tags.data() == tags1.data() && new_tags.size() == tags1.size())
                it->second = group1;
            else if (new_tags.empty())
                it->second = getGroupForNoTags();
            else
                it->second = getOrAddGroupForKey(TagsKey{new_tags});
        }
        res[i] = it->second;
    }

    return res;
}


Group ContextTimeSeriesTagsCollector::copyTag(Group dest_group, Group src_group, const String & tag_to_copy)
{
    return transformTags2(dest_group, src_group, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(Group dest_group, std::span<const Group> src_groups, const String & tag_to_copy)
{
    return transformTags2(dest_group, src_groups, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(std::span<const Group> dest_groups, Group src_group, const String & tag_to_copy)
{
    return transformTags2(dest_groups, src_group, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(std::span<const Group> dest_groups, std::span<const Group> src_groups, const String & tag_to_copy)
{
    return transformTags2(dest_groups, src_groups, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


Group ContextTimeSeriesTagsCollector::copyTags(Group dest_group, Group src_group, const Strings & tags_to_copy)
{
    return transformTags2(dest_group, src_group, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(Group dest_group, std::span<const Group> src_groups, const Strings & tags_to_copy)
{
    return transformTags2(dest_group, src_groups, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(std::span<const Group> dest_groups, Group src_group, const Strings & tags_to_copy)
{
    return transformTags2(dest_groups, src_group, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(std::span<const Group> dest_groups, std::span<const Group> src_groups, const Strings & tags_to_copy)
{
    return transformTags2(dest_groups, src_groups, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


Group ContextTimeSeriesTagsCollector::joinTags(Group group, const String & dest_tag, const String & separator, const Strings & src_tags)
{
    return transformTags(group, TimeSeriesTagsTransforms::JoinTags{dest_tag, separator, src_tags});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::joinTags(std::span<const Group> groups_, const String & dest_tag, const String & separator, const Strings & src_tags)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::JoinTags{dest_tag, separator, src_tags});
}


Group ContextTimeSeriesTagsCollector::replaceTag(Group group, const String & dest_tag, const String & replacement, const String & src_tag, const String & regex)
{
    return transformTags(group, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::replaceTag(std::span<const Group> groups_, const String & dest_tag, const String & replacement, const String & src_tag, const String & regex)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});
}


}
