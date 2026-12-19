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
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/SharedLockGuard.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <optional>
#include <utility>
#include <boost/container_hash/hash.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
}

namespace
{
    using TagNamesAndValues = ContextTimeSeriesTagsCollector::TagNamesAndValues;
    using TagNamesAndValuesPtr = ContextTimeSeriesTagsCollector::TagNamesAndValuesPtr;
    using TagNameAndValueViewVector = ContextTimeSeriesTagsCollector::TagNameAndValueViewVector;
    using Group = ContextTimeSeriesTagsCollector::Group;

    const Group INVALID_GROUP = static_cast<Group>(-1);

    [[noreturn]] void throwGroupOutOfBound(Group group, size_t num_groups)
    {
        if (num_groups > 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Group {} is out of bounds, must be between 0 and {}", group, num_groups - 1);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No groups exist");
    }

    [[noreturn]] void throwIDWasAddedWithOtherTags(
        const IColumn & id_column,
        size_t row,
        TimeSeriesTagNameAndValueViews tags,
        const TagNamesAndValues & existing_tags)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot add identifier {} with tags {} because it was added before with tags {}",
            applyVisitor(FieldVisitorToString{}, id_column[row]),
            ContextTimeSeriesTagsCollector::toString(tags),
            ContextTimeSeriesTagsCollector::toString(existing_tags));
    }

    [[noreturn]] void throwUnknownID(const IColumn & id_column, size_t row)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown identifier {}", applyVisitor(FieldVisitorToString{}, id_column[row]));
    }

    bool equalTags(const TagNamesAndValues & left, TimeSeriesTagNameAndValueViews right) noexcept
    {
        if (left.size() != right.size())
            return false;
        for (size_t i = 0; i != left.size(); ++i)
        {
            if ((left[i].first != right[i].first) || (left[i].second != right[i].second))
                return false;
        }
        return true;
    }

    constexpr size_t kShardShift = 64 - 6;

    size_t shardForTagHash(UInt64 hash) noexcept
    {
        return static_cast<size_t>(intHash64(hash) >> kShardShift);
    }

    size_t shardForIDHash(size_t hash) noexcept
    {
        return hash >> kShardShift;
    }

    std::pair<size_t, size_t> getSlabPosition(Group group) noexcept
    {
        constexpr size_t initial_bits = 6;
        constexpr Group initial_size = Group{1} << initial_bits;
        if (group < initial_size)
            return {0, static_cast<size_t>(group)};
        unsigned top_bit = 63 - static_cast<unsigned>(std::countl_zero(group));
        return {top_bit - initial_bits + 1, static_cast<size_t>(group ^ (Group{1} << top_bit))};
    }

    size_t getSlabCapacity(size_t slab_idx) noexcept
    {
        constexpr size_t initial_size = size_t{1} << 6;
        return (slab_idx == 0) ? initial_size : (initial_size << (slab_idx - 1));
    }

    class TagsPtrVectorViewsSource final : public ContextTimeSeriesTagsCollector::ITagRowViewsSource
    {
    public:
        explicit TagsPtrVectorViewsSource(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector_)
            : tags_vector(tags_vector_)
        {
        }

        [[nodiscard]] size_t size() const override { return tags_vector.size(); }

        void extractRow(size_t row, TagNameAndValueViewVector & out) const override
        {
            const auto & tags = *tags_vector[row];
            out.clear();
            out.reserve(tags.size());
            for (const auto & [name, value] : tags)
                out.emplace_back(name, value);
        }

    private:
        const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector;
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
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected index column {} of LowCardinality", indexes.getName());
    }

    /// If `id_data` matches one of the typed identifier layouts, calls `func` with a getter
    /// extracting the identifiers in the layout's map key representation and returns true.
    template <typename F>
    bool dispatchIDType(const IColumn & id_data, F && func)
    {
        if (const auto * col_uint64 = typeid_cast<const ColumnUInt64 *>(&id_data))
        {
            func(OneComponentID<UInt64>{col_uint64->getData().data()});
            return true;
        }
        if (const auto * col_uint128 = typeid_cast<const ColumnUInt128 *>(&id_data))
        {
            func(OneComponentID<UInt128>{col_uint128->getData().data()});
            return true;
        }
        if (const auto * col_uuid = typeid_cast<const ColumnUUID *>(&id_data))
        {
            func(OneComponentID<UUID>{col_uuid->getData().data()});
            return true;
        }
        if (const auto * col_fixed_string = typeid_cast<const ColumnFixedString *>(&id_data))
        {
            if (col_fixed_string->getN() == sizeof(UInt128))
            {
                func(FixedString16ID{col_fixed_string->getChars().data()});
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
        /// type, so these identifiers share their typed map with the plain layout.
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
    /// side. Returns null if there is nothing to materialize.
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

    template <typename TagsRange>
    String formatTagsRange(const TagsRange & tags)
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

    VectorWithMemoryTracking<std::string_view> makeSortedTagList(const Strings & names)
    {
        VectorWithMemoryTracking<std::string_view> sorted;
        sorted.reserve(names.size());
        for (const auto & name : names)
            sorted.emplace_back(name);
        std::sort(sorted.begin(), sorted.end());
        sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
        return sorted;
    }

    void filterRemoveSortedTags(
        const TagNamesAndValues & old_tags,
        const VectorWithMemoryTracking<std::string_view> & sorted_remove,
        TagNameAndValueViewVector & out)
    {
        out.clear();
        size_t i = 0;
        size_t j = 0;
        while ((i != old_tags.size()) && (j != sorted_remove.size()))
        {
            int cmp = old_tags[i].first.compare(sorted_remove[j]);
            if (cmp < 0)
            {
                out.emplace_back(old_tags[i].first, old_tags[i].second);
                ++i;
            }
            else if (cmp > 0)
            {
                ++j;
            }
            else
            {
                ++i;
                ++j;
            }
        }
        for (; i != old_tags.size(); ++i)
            out.emplace_back(old_tags[i].first, old_tags[i].second);
    }

    void filterKeepSortedTags(
        const TagNamesAndValues & old_tags,
        const VectorWithMemoryTracking<std::string_view> & sorted_keep,
        TagNameAndValueViewVector & out)
    {
        out.clear();
        size_t i = 0;
        size_t j = 0;
        while ((i != old_tags.size()) && (j != sorted_keep.size()))
        {
            int cmp = old_tags[i].first.compare(sorted_keep[j]);
            if (cmp < 0)
            {
                ++i;
            }
            else if (cmp > 0)
            {
                ++j;
            }
            else
            {
                out.emplace_back(old_tags[i].first, old_tags[i].second);
                ++i;
                ++j;
            }
        }
    }

    template <typename TransformFunc2>
    class TransformFunc2To1Adapter
    {
    public:
        TransformFunc2To1Adapter(
            TransformFunc2 && transform_func_, const TagNamesAndValuesPtr & other_argument_, bool is_other_argument_second_)
            : transform_func(std::move(transform_func_))
            , other_argument(other_argument_)
            , is_other_argument_second(is_other_argument_second_)
        {
        }

        TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & tags)
        {
            if (is_other_argument_second)
                return transform_func(tags, other_argument);
            else
                return transform_func(other_argument, tags);
        }

    private:
        TransformFunc2 transform_func;
        TagNamesAndValuesPtr other_argument;
        bool is_other_argument_second;
    };
}


String ContextTimeSeriesTagsCollector::toString(const TagNamesAndValues & tags)
{
    return formatTagsRange(tags);
}

String ContextTimeSeriesTagsCollector::toString(const TagNamesAndValuesPtr & tags)
{
    return toString(*tags);
}

String ContextTimeSeriesTagsCollector::toString(TimeSeriesTagNameAndValueViews tags)
{
    return formatTagsRange(tags);
}


ContextTimeSeriesTagsCollector::TagsKey::TagsKey(TagNamesAndValuesPtr tags_)
    : tags(std::move(tags_))
    , hash(getTimeSeriesTagsSamplingKey(*tags))
{
}

ContextTimeSeriesTagsCollector::TagsKey::TagsKey(TagNamesAndValuesPtr tags_, UInt64 hash_)
    : tags(std::move(tags_))
    , hash(hash_)
{
}


bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKey & left, const TagsKey & right) const noexcept
{
    return (left.hash == right.hash) && (*left.tags == *right.tags);
}

bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKey & left, const TagsKeyRef & right) const noexcept
{
    return (left.hash == right.hash) && (*left.tags == *right.tags);
}

bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKeyRef & left, const TagsKey & right) const noexcept
{
    return (left.hash == right.hash) && (*left.tags == *right.tags);
}

bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKey & left, const TagsKeyView & right) const noexcept
{
    return (left.hash == right.hash) && equalTags(*left.tags, right.tags);
}

bool ContextTimeSeriesTagsCollector::Equal::operator()(const TagsKeyView & left, const TagsKey & right) const noexcept
{
    return (left.hash == right.hash) && equalTags(*right.tags, left.tags);
}


ContextTimeSeriesTagsCollector::ContextTimeSeriesTagsCollector()
{
    /// Group #0 is reserved for an empty set of tags.
    auto no_tags = std::make_shared<TagNamesAndValues>();
    Group group = allocateGroup(no_tags, 0);
    chassert(group == getGroupForNoTags());
    GroupShard & shard = group_shards[shardForTagHash(0)];
    std::lock_guard lock{shard.mutex};
    shard.groups_for_tags.emplace(TagsKey{std::move(no_tags), 0}, group);
    shard.has_entries.store(true, std::memory_order_relaxed);
}


ContextTimeSeriesTagsCollector::~ContextTimeSeriesTagsCollector() = default;


const ContextTimeSeriesTagsCollector::GroupSlot & ContextTimeSeriesTagsCollector::getSlot(Group group) const
{
    auto [slab_idx, offset] = getSlabPosition(group);
    const GroupSlot * slab = slabs[slab_idx].load(std::memory_order_acquire);
    if (!slab || !slab[offset].published.load(std::memory_order_acquire))
        throwGroupOutOfBound(group, static_cast<size_t>(next_group.load(std::memory_order_acquire)));

    return slab[offset];
}


Group ContextTimeSeriesTagsCollector::allocateGroup(TagNamesAndValuesPtr tags, UInt64 hash)
{
    Group group = next_group.fetch_add(1, std::memory_order_relaxed);
    auto [slab_idx, offset] = getSlabPosition(group);
    GroupSlot * slab = slabs[slab_idx].load(std::memory_order_acquire);
    if (!slab)
    {
        std::lock_guard lock{slab_alloc_mutex};
        slab = slabs[slab_idx].load(std::memory_order_relaxed);
        if (!slab)
        {
            slab_owners[slab_idx] = std::make_unique<GroupSlot[]>(getSlabCapacity(slab_idx));
            slab = slab_owners[slab_idx].get();
            slabs[slab_idx].store(slab, std::memory_order_release);
        }
    }

    slab[offset].tags = std::move(tags);
    slab[offset].sampling_key = hash;
    slab[offset].published.store(true, std::memory_order_release);
    return group;
}


Group ContextTimeSeriesTagsCollector::getGroupForTagViews(TimeSeriesTagNameAndValueViews views)
{
    if (views.empty())
        return getGroupForNoTags();

    UInt64 hash = getTimeSeriesTagsSamplingKey(views);
    GroupShard & shard = group_shards[shardForTagHash(hash)];

    if (shard.has_entries.load(std::memory_order_relaxed))
    {
        SharedLockGuard lock{shard.mutex};
        auto it = shard.groups_for_tags.find(TagsKeyView{views, hash});
        if (it != shard.groups_for_tags.end())
            return it->second;
    }

    {
        std::lock_guard lock{shard.mutex};
        auto it = shard.groups_for_tags.find(TagsKeyView{views, hash});
        if (it != shard.groups_for_tags.end())
            return it->second;

        auto owned_tags = std::make_shared<TagNamesAndValues>(views.begin(), views.end());
        Group new_group = allocateGroup(owned_tags, hash);
        shard.groups_for_tags.emplace(TagsKey{std::move(owned_tags), hash}, new_group);
        shard.has_entries.store(true, std::memory_order_relaxed);
        return new_group;
    }
}


void ContextTimeSeriesTagsCollector::getGroupsForTagViewsBatch(
    const TagNameAndValueViewVector & flat_views,
    const VectorWithMemoryTracking<PendingTagSlice> & slices,
    VectorWithMemoryTracking<Group> & out_groups)
{
    size_t num_slices = slices.size();
    out_groups.assign(num_slices, INVALID_GROUP);
    if (!num_slices)
        return;

    std::array<size_t, kNumShards + 1> shard_counts{};
    for (const auto & slice : slices)
        ++shard_counts[shardForTagHash(slice.hash) + 1];
    for (size_t s = 0; s != kNumShards; ++s)
        shard_counts[s + 1] += shard_counts[s];

    auto shard_offsets = shard_counts;
    VectorWithMemoryTracking<size_t> order(num_slices);
    for (size_t i = 0; i != num_slices; ++i)
    {
        size_t s = shardForTagHash(slices[i].hash);
        order[shard_counts[s]++] = i;
    }

    size_t start_shard = (reinterpret_cast<uintptr_t>(&out_groups) >> 6) & (kNumShards - 1);
    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        GroupShard & shard = group_shards[s];
        size_t missing = 0;
        if (!shard.has_entries.load(std::memory_order_relaxed))
        {
            missing = end - begin;
        }
        else
        {
            SharedLockGuard lock{shard.mutex};
            for (size_t pos = begin; pos != end; ++pos)
            {
                size_t idx = order[pos];
                const auto & sl = slices[idx];
                TimeSeriesTagNameAndValueViews views{flat_views.data() + sl.offset, sl.length};
                auto it = shard.groups_for_tags.find(TagsKeyView{views, sl.hash});
                if (it != shard.groups_for_tags.end())
                    out_groups[idx] = it->second;
                else
                    ++missing;
            }
        }

        if (!missing)
            continue;

        {
            std::lock_guard lock{shard.mutex};
            bool inserted_any = false;
            for (size_t pos = begin; pos != end; ++pos)
            {
                size_t idx = order[pos];
                if (out_groups[idx] != INVALID_GROUP)
                    continue;

                const auto & sl = slices[idx];
                TimeSeriesTagNameAndValueViews views{flat_views.data() + sl.offset, sl.length};
                auto it = shard.groups_for_tags.find(TagsKeyView{views, sl.hash});
                if (it != shard.groups_for_tags.end())
                {
                    out_groups[idx] = it->second;
                }
                else
                {
                    auto owned_tags = std::make_shared<TagNamesAndValues>(views.begin(), views.end());
                    Group new_group = allocateGroup(owned_tags, sl.hash);
                    shard.groups_for_tags.emplace(TagsKey{std::move(owned_tags), sl.hash}, new_group);
                    out_groups[idx] = new_group;
                    inserted_any = true;
                }

                if (--missing == 0)
                    break;
            }
            if (inserted_any)
                shard.has_entries.store(true, std::memory_order_relaxed);
        }
    }
}


Group ContextTimeSeriesTagsCollector::getGroupForTags(const TagNamesAndValuesPtr & tags)
{
    if (tags->empty())
        return getGroupForNoTags();

    UInt64 hash = getTimeSeriesTagsSamplingKey(*tags);
    GroupShard & shard = group_shards[shardForTagHash(hash)];

    if (shard.has_entries.load(std::memory_order_relaxed))
    {
        SharedLockGuard lock{shard.mutex};
        auto it = shard.groups_for_tags.find(TagsKeyRef{tags.get(), hash});
        if (it != shard.groups_for_tags.end())
            return it->second;
    }

    {
        std::lock_guard lock{shard.mutex};
        auto it = shard.groups_for_tags.find(TagsKeyRef{tags.get(), hash});
        if (it != shard.groups_for_tags.end())
            return it->second;

        Group new_group = allocateGroup(tags, hash);
        shard.groups_for_tags.emplace(TagsKey{tags, hash}, new_group);
        shard.has_entries.store(true, std::memory_order_relaxed);
        return new_group;
    }
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::getGroupForTags(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector)
{
    size_t num_rows = tags_vector.size();
    VectorWithMemoryTracking<Group> res(num_rows, INVALID_GROUP);
    if (!num_rows)
        return res;

    VectorWithMemoryTracking<UInt64> hashes(num_rows, 0);
    std::array<size_t, kNumShards + 1> shard_counts{};
    size_t non_empty = 0;

    for (size_t i = 0; i != num_rows; ++i)
    {
        if (tags_vector[i]->empty())
        {
            res[i] = getGroupForNoTags();
            continue;
        }
        UInt64 h = getTimeSeriesTagsSamplingKey(*tags_vector[i]);
        hashes[i] = h;
        ++shard_counts[shardForTagHash(h) + 1];
        ++non_empty;
    }

    if (!non_empty)
        return res;

    for (size_t s = 0; s != kNumShards; ++s)
        shard_counts[s + 1] += shard_counts[s];

    auto shard_offsets = shard_counts;
    VectorWithMemoryTracking<size_t> order(non_empty);
    for (size_t i = 0; i != num_rows; ++i)
    {
        if (res[i] != INVALID_GROUP)
            continue;
        size_t s = shardForTagHash(hashes[i]);
        order[shard_counts[s]++] = i;
    }

    size_t start_shard = (reinterpret_cast<uintptr_t>(&res) >> 6) & (kNumShards - 1);
    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        GroupShard & shard = group_shards[s];
        size_t missing = 0;
        if (!shard.has_entries.load(std::memory_order_relaxed))
        {
            missing = end - begin;
        }
        else
        {
            SharedLockGuard lock{shard.mutex};
            for (size_t pos = begin; pos != end; ++pos)
            {
                size_t idx = order[pos];
                auto it = shard.groups_for_tags.find(TagsKeyRef{tags_vector[idx].get(), hashes[idx]});
                if (it != shard.groups_for_tags.end())
                    res[idx] = it->second;
                else
                    ++missing;
            }
        }

        if (!missing)
            continue;

        {
            std::lock_guard lock{shard.mutex};
            bool inserted_any = false;
            for (size_t pos = begin; pos != end; ++pos)
            {
                size_t idx = order[pos];
                if (res[idx] != INVALID_GROUP)
                    continue;

                auto it = shard.groups_for_tags.find(TagsKeyRef{tags_vector[idx].get(), hashes[idx]});
                if (it != shard.groups_for_tags.end())
                {
                    res[idx] = it->second;
                }
                else
                {
                    Group new_group = allocateGroup(tags_vector[idx], hashes[idx]);
                    shard.groups_for_tags.emplace(TagsKey{tags_vector[idx], hashes[idx]}, new_group);
                    res[idx] = new_group;
                    inserted_any = true;
                }

                if (--missing == 0)
                    break;
            }
            if (inserted_any)
                shard.has_entries.store(true, std::memory_order_relaxed);
        }
    }

    return res;
}


TagNamesAndValuesPtr ContextTimeSeriesTagsCollector::getTagsByGroup(Group group) const
{
    return getSlot(group).tags;
}


VectorWithMemoryTracking<TagNamesAndValuesPtr> ContextTimeSeriesTagsCollector::getTagsByGroup(const VectorWithMemoryTracking<Group> & groups_) const
{
    VectorWithMemoryTracking<TagNamesAndValuesPtr> res;
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
        res[i] = getSlot(groups_[i]).tags;
    return res;
}


UInt64 ContextTimeSeriesTagsCollector::getSamplingKeyByGroup(Group group) const
{
    return getSlot(group).sampling_key;
}


void ContextTimeSeriesTagsCollector::getSamplingKeyByGroup(const VectorWithMemoryTracking<Group> & groups_, PaddedPODArray<UInt64> & res) const
{
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
        res[i] = getSlot(groups_[i]).sampling_key;
}


String ContextTimeSeriesTagsCollector::extractTag(Group group, const String & tag_to_extract) const
{
    const auto & tags = *getSlot(group).tags;
    for (const auto & [tag_name, tag_value] : tags)
    {
        if (tag_name == tag_to_extract)
            return tag_value;
    }
    return {};
}


VectorWithMemoryTracking<String> ContextTimeSeriesTagsCollector::extractTag(const VectorWithMemoryTracking<Group> & groups_, const String & tag_to_extract) const
{
    VectorWithMemoryTracking<String> res;
    res.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
    {
        const auto & tags = *getSlot(groups_[i]).tags;
        for (const auto & [tag_name, tag_value] : tags)
        {
            if (tag_name == tag_to_extract)
            {
                res[i] = tag_value;
                break;
            }
        }
    }
    return res;
}


void ContextTimeSeriesTagsCollector::extractTag(
    const VectorWithMemoryTracking<Group> & groups_,
    const String & tag_to_extract,
    ColumnString & out_column,
    PaddedPODArray<UInt8> & null_map) const
{
    out_column.reserve(groups_.size());
    null_map.resize(groups_.size());
    for (size_t i = 0; i != groups_.size(); ++i)
    {
        const auto & tags = *getSlot(groups_[i]).tags;
        bool found = false;
        for (const auto & [tag_name, tag_value] : tags)
        {
            if (tag_name == tag_to_extract)
            {
                out_column.insertData(tag_value.data(), tag_value.size());
                null_map[i] = tag_value.empty();
                found = true;
                break;
            }
        }
        if (!found)
        {
            out_column.insertDefault();
            null_map[i] = 1;
        }
    }
}


template <typename IDType>
const ContextTimeSeriesTagsCollector::IDMap<IDType> * ContextTimeSeriesTagsCollector::IDShard::tryGetTypedIDMap() const
{
    if constexpr (std::is_same_v<IDType, UInt64>)
        return id_map_uint64.get();
    else if constexpr (std::is_same_v<IDType, UInt128>)
        return id_map_uint128.get();
    else if constexpr (std::is_same_v<IDType, std::pair<UInt64, UInt64>>)
        return id_map_pair_uint64_uint64.get();
    else
    {
        static_assert(std::is_same_v<IDType, std::pair<UInt64, UInt128>>);
        return id_map_pair_uint64_uint128.get();
    }
}


template <typename IDType>
ContextTimeSeriesTagsCollector::IDMap<IDType> & ContextTimeSeriesTagsCollector::IDShard::getOrCreateTypedIDMap()
{
    if constexpr (std::is_same_v<IDType, UInt64>)
    {
        if (!id_map_uint64)
            id_map_uint64 = std::make_unique<IDMap<UInt64>>();
        return *id_map_uint64;
    }
    else if constexpr (std::is_same_v<IDType, UInt128>)
    {
        if (!id_map_uint128)
            id_map_uint128 = std::make_unique<IDMap<UInt128>>();
        return *id_map_uint128;
    }
    else if constexpr (std::is_same_v<IDType, std::pair<UInt64, UInt64>>)
    {
        if (!id_map_pair_uint64_uint64)
            id_map_pair_uint64_uint64 = std::make_unique<IDMap<std::pair<UInt64, UInt64>>>();
        return *id_map_pair_uint64_uint64;
    }
    else
    {
        static_assert(std::is_same_v<IDType, std::pair<UInt64, UInt128>>);
        if (!id_map_pair_uint64_uint128)
            id_map_pair_uint64_uint128 = std::make_unique<IDMap<std::pair<UInt64, UInt128>>>();
        return *id_map_pair_uint64_uint128;
    }
}


void ContextTimeSeriesTagsCollector::storeTags(const ColumnPtr & id_column, const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector)
{
    chassert(id_column->size() == tags_vector.size());
    TagsPtrVectorViewsSource source{tags_vector};
    storeTags(id_column, source);
}


void ContextTimeSeriesTagsCollector::storeTags(const ColumnPtr & id_column, const ITagRowViewsSource & tags_source)
{
    auto unwrapped = unwrapIDColumn(id_column);
    std::optional<NullMapView> null_map = unwrapped.null_map;
    size_t num_rows = unwrapped.data->size();
    chassert(num_rows == tags_source.size());
    if (!num_rows)
        return;

    const UInt8 * null_map_data = null_map ? null_map->data() : nullptr;
    size_t num_rows_to_store = num_rows;
    if (null_map)
        num_rows_to_store -= countBytesInFilter(*null_map);

    if (!num_rows_to_store)
    {
        TagNameAndValueViewVector scratch_views;
        for (size_t i = 0; i != num_rows; ++i)
            tags_source.extractRow(i, scratch_views);
        return;
    }

    bool dispatched = dispatchIDType(*unwrapped.data, [&](const auto & id_getter)
    {
        storeTagsTyped(id_getter, *unwrapped.data, null_map_data, num_rows_to_store, tags_source);
    });
    if (dispatched)
        return;

    if (ColumnPtr materialized = tryMaterializeUnhandledLowCardinalityID(*unwrapped.data))
    {
        dispatched = dispatchIDType(*materialized, [&](const auto & id_getter)
        {
            storeTagsTyped(id_getter, *materialized, null_map_data, num_rows_to_store, tags_source);
        });
        if (!dispatched)
            storeTagsGeneric(*materialized, null_map_data, num_rows_to_store, tags_source);
        return;
    }

    storeTagsGeneric(*unwrapped.data, null_map_data, num_rows_to_store, tags_source);
}


template <typename IDGetter>
void ContextTimeSeriesTagsCollector::storeTagsTyped(
    const IDGetter & id_getter,
    const IColumn & id_data,
    const UInt8 * null_map,
    size_t num_rows_to_store,
    const ITagRowViewsSource & tags_source)
{
    using IDType = typename IDGetter::IDType;

    size_t num_rows = tags_source.size();
    VectorWithMemoryTracking<size_t> id_hashes(num_rows, 0);
    std::array<size_t, kNumShards + 1> shard_counts{};

    for (size_t i = 0; i != num_rows; ++i)
    {
        if (null_map && null_map[i])
            continue;
        size_t h = IDMapHash{}(id_getter.get(i));
        id_hashes[i] = h;
        ++shard_counts[shardForIDHash(h) + 1];
    }

    for (size_t s = 0; s != kNumShards; ++s)
        shard_counts[s + 1] += shard_counts[s];

    auto shard_offsets = shard_counts;
    VectorWithMemoryTracking<size_t> order(num_rows_to_store);
    for (size_t i = 0; i != num_rows; ++i)
    {
        if (null_map && null_map[i])
            continue;
        size_t s = shardForIDHash(id_hashes[i]);
        order[shard_counts[s]++] = i;
    }

    VectorWithMemoryTracking<Group> existing_groups(num_rows, INVALID_GROUP);
    size_t num_found_groups = 0;
    size_t start_shard = (reinterpret_cast<uintptr_t>(&existing_groups) >> 6) & (kNumShards - 1);

    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        const IDShard & shard = id_shards[s];
        if (!shard.has_entries.load(std::memory_order_relaxed))
            continue;

        SharedLockGuard lock{shard.mutex};
        const auto * id_map = shard.tryGetTypedIDMap<IDType>();
        if (!id_map)
            continue;

        for (size_t pos = begin; pos != end; ++pos)
        {
            size_t i = order[pos];
            if (const auto * it = id_map->map.find(id_getter.get(i), id_hashes[i]))
            {
                existing_groups[i] = it->getMapped();
                ++num_found_groups;
            }
        }
    }

    TagNameAndValueViewVector scratch_views;
    scratch_views.reserve(32);

    size_t num_missing = num_rows_to_store - num_found_groups;
    VectorWithMemoryTracking<Group> new_groups;
    TagNameAndValueViewVector flat_views;
    VectorWithMemoryTracking<PendingTagSlice> pending_slices;
    VectorWithMemoryTracking<size_t> pending_rows;

    if (num_missing)
    {
        new_groups.resize(num_rows, INVALID_GROUP);
        flat_views.reserve(num_missing * 16);
        pending_slices.reserve(num_missing);
        pending_rows.reserve(num_missing);
    }

    for (size_t i = 0; i != num_rows; ++i)
    {
        tags_source.extractRow(i, scratch_views);
        if (null_map && null_map[i])
            continue;

        if (existing_groups[i] != INVALID_GROUP)
        {
            const auto & existing_tags = *getSlot(existing_groups[i]).tags;
            if (!equalTags(existing_tags, scratch_views))
                throwIDWasAddedWithOtherTags(id_data, i, scratch_views, existing_tags);
            continue;
        }

        if (scratch_views.empty())
        {
            new_groups[i] = getGroupForNoTags();
            continue;
        }

        size_t slice_offset = flat_views.size();
        flat_views.insert(flat_views.end(), scratch_views.begin(), scratch_views.end());
        UInt64 tag_hash = getTimeSeriesTagsSamplingKey(scratch_views);
        pending_slices.push_back(PendingTagSlice{slice_offset, scratch_views.size(), tag_hash});
        pending_rows.push_back(i);
    }

    if (!num_missing)
        return;

    if (!pending_slices.empty())
    {
        VectorWithMemoryTracking<Group> resolved_groups;
        getGroupsForTagViewsBatch(flat_views, pending_slices, resolved_groups);
        for (size_t k = 0; k != pending_slices.size(); ++k)
            new_groups[pending_rows[k]] = resolved_groups[k];
    }

    size_t conflict_row = num_rows;
    Group conflict_existing_group = INVALID_GROUP;

    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        size_t missing_in_shard = 0;
        for (size_t pos = begin; pos != end; ++pos)
        {
            if (existing_groups[order[pos]] == INVALID_GROUP)
                ++missing_in_shard;
        }
        if (!missing_in_shard)
            continue;

        IDShard & shard = id_shards[s];
        std::lock_guard lock{shard.mutex};
        auto & id_map = shard.getOrCreateTypedIDMap<IDType>().map;
        bool inserted_any = false;

        for (size_t pos = begin; pos != end; ++pos)
        {
            size_t i = order[pos];
            if (existing_groups[i] != INVALID_GROUP)
                continue;

            Group group = new_groups[i];
            typename HashMap<IDType, Group, IDMapHash>::LookupResult it = nullptr;
            bool inserted = false;
            id_map.emplace(id_getter.get(i), it, inserted, id_hashes[i]);

            if (inserted)
            {
                it->getMapped() = group;
                inserted_any = true;
            }
            else if ((it->getMapped() != group) && (i < conflict_row))
            {
                conflict_row = i;
                conflict_existing_group = it->getMapped();
            }
        }
        if (inserted_any)
            shard.has_entries.store(true, std::memory_order_relaxed);
    }

    if (conflict_row != num_rows)
    {
        tags_source.extractRow(conflict_row, scratch_views);
        throwIDWasAddedWithOtherTags(id_data, conflict_row, scratch_views, *getSlot(conflict_existing_group).tags);
    }
}


void ContextTimeSeriesTagsCollector::storeTagsGeneric(
    const IColumn & id_data,
    const UInt8 * null_map,
    size_t num_rows_to_store,
    const ITagRowViewsSource & tags_source)
{
    size_t num_rows = tags_source.size();

    Arena temp_arena;
    auto ids = serializeIDs(id_data, null_map, temp_arena);

    VectorWithMemoryTracking<size_t> id_hashes(num_rows, 0);
    std::array<size_t, kNumShards + 1> shard_counts{};

    for (size_t i = 0; i != num_rows; ++i)
    {
        if (null_map && null_map[i])
            continue;
        size_t h = DefaultHash<std::string_view>{}(ids[i]);
        id_hashes[i] = h;
        ++shard_counts[shardForIDHash(h) + 1];
    }

    for (size_t s = 0; s != kNumShards; ++s)
        shard_counts[s + 1] += shard_counts[s];

    auto shard_offsets = shard_counts;
    VectorWithMemoryTracking<size_t> order(num_rows_to_store);
    for (size_t i = 0; i != num_rows; ++i)
    {
        if (null_map && null_map[i])
            continue;
        size_t s = shardForIDHash(id_hashes[i]);
        order[shard_counts[s]++] = i;
    }

    VectorWithMemoryTracking<Group> existing_groups(num_rows, INVALID_GROUP);
    size_t num_found_groups = 0;
    size_t start_shard = (reinterpret_cast<uintptr_t>(&existing_groups) >> 6) & (kNumShards - 1);

    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        const IDShard & shard = id_shards[s];
        if (!shard.has_entries.load(std::memory_order_relaxed))
            continue;

        SharedLockGuard lock{shard.mutex};
        if (!shard.generic_id_map)
            continue;

        for (size_t pos = begin; pos != end; ++pos)
        {
            size_t i = order[pos];
            if (const auto * it = shard.generic_id_map->map.find(ids[i], id_hashes[i]))
            {
                existing_groups[i] = it->getMapped();
                ++num_found_groups;
            }
        }
    }

    TagNameAndValueViewVector scratch_views;
    scratch_views.reserve(32);

    size_t num_missing = num_rows_to_store - num_found_groups;
    VectorWithMemoryTracking<Group> new_groups;
    TagNameAndValueViewVector flat_views;
    VectorWithMemoryTracking<PendingTagSlice> pending_slices;
    VectorWithMemoryTracking<size_t> pending_rows;

    if (num_missing)
    {
        new_groups.resize(num_rows, INVALID_GROUP);
        flat_views.reserve(num_missing * 16);
        pending_slices.reserve(num_missing);
        pending_rows.reserve(num_missing);
    }

    for (size_t i = 0; i != num_rows; ++i)
    {
        tags_source.extractRow(i, scratch_views);
        if (null_map && null_map[i])
            continue;

        if (existing_groups[i] != INVALID_GROUP)
        {
            const auto & existing_tags = *getSlot(existing_groups[i]).tags;
            if (!equalTags(existing_tags, scratch_views))
                throwIDWasAddedWithOtherTags(id_data, i, scratch_views, existing_tags);
            continue;
        }

        if (scratch_views.empty())
        {
            new_groups[i] = getGroupForNoTags();
            continue;
        }

        size_t slice_offset = flat_views.size();
        flat_views.insert(flat_views.end(), scratch_views.begin(), scratch_views.end());
        UInt64 tag_hash = getTimeSeriesTagsSamplingKey(scratch_views);
        pending_slices.push_back(PendingTagSlice{slice_offset, scratch_views.size(), tag_hash});
        pending_rows.push_back(i);
    }

    if (!num_missing)
        return;

    if (!pending_slices.empty())
    {
        VectorWithMemoryTracking<Group> resolved_groups;
        getGroupsForTagViewsBatch(flat_views, pending_slices, resolved_groups);
        for (size_t k = 0; k != pending_slices.size(); ++k)
            new_groups[pending_rows[k]] = resolved_groups[k];
    }

    size_t conflict_row = num_rows;
    Group conflict_existing_group = INVALID_GROUP;

    for (size_t step = 0; step != kNumShards; ++step)
    {
        size_t s = (start_shard + step) & (kNumShards - 1);
        size_t begin = shard_offsets[s];
        size_t end = shard_offsets[s + 1];
        if (begin == end)
            continue;

        size_t missing_in_shard = 0;
        for (size_t pos = begin; pos != end; ++pos)
        {
            if (existing_groups[order[pos]] == INVALID_GROUP)
                ++missing_in_shard;
        }
        if (!missing_in_shard)
            continue;

        IDShard & shard = id_shards[s];
        std::lock_guard lock{shard.mutex};
        if (!shard.generic_id_map)
            shard.generic_id_map = std::make_unique<GenericIDMap>();
        auto & generic_map = *shard.generic_id_map;
        bool inserted_any = false;

        for (size_t pos = begin; pos != end; ++pos)
        {
            size_t i = order[pos];
            if (existing_groups[i] != INVALID_GROUP)
                continue;

            Group group = new_groups[i];
            GenericIDMap::Map::LookupResult it = nullptr;
            bool inserted = false;
            generic_map.map.emplace(ArenaKeyHolder{ids[i], generic_map.arena}, it, inserted, id_hashes[i]);

            if (inserted)
            {
                it->getMapped() = group;
                inserted_any = true;
            }
            else if ((it->getMapped() != group) && (i < conflict_row))
            {
                conflict_row = i;
                conflict_existing_group = it->getMapped();
            }
        }
        if (inserted_any)
            shard.has_entries.store(true, std::memory_order_relaxed);
    }

    if (conflict_row != num_rows)
    {
        tags_source.extractRow(conflict_row, scratch_views);
        throwIDWasAddedWithOtherTags(id_data, conflict_row, scratch_views, *getSlot(conflict_existing_group).tags);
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
    if (!num_rows)
        return;

    Group * __restrict out = res.data();

    /// Id columns arrive in runs of equal values (samples are sorted by id), so look up only run starts.
    VectorWithMemoryTracking<size_t> run_rows;
    VectorWithMemoryTracking<size_t> run_hashes;
    run_rows.reserve(num_rows);
    run_hashes.reserve(num_rows);

    std::array<size_t, kNumShards + 1> shard_counts{};
    IDType prev_id{};
    for (size_t i = 0; i != num_rows; ++i)
    {
        IDType id = id_getter.get(i);
        if ((i != 0) && (id == prev_id))
        {
            out[i] = INVALID_GROUP;
            continue;
        }
        prev_id = id;
        size_t h = IDMapHash{}(id);
        run_rows.push_back(i);
        run_hashes.push_back(h);
        ++shard_counts[shardForIDHash(h) + 1];
    }

    size_t num_runs = run_rows.size();
    if (num_runs <= 32)
    {
        for (size_t r = 0; r != num_runs; ++r)
        {
            size_t row = run_rows[r];
            size_t h = run_hashes[r];
            const IDShard & shard = id_shards[shardForIDHash(h)];
            SharedLockGuard lock{shard.mutex};
            const auto * id_map = shard.tryGetTypedIDMap<IDType>();
            if (!id_map)
                throwUnknownID(id_data, row);
            const auto * it = id_map->map.find(id_getter.get(row), h);
            if (!it)
                throwUnknownID(id_data, row);
            out[row] = it->getMapped();
        }
    }
    else
    {
        for (size_t s = 0; s != kNumShards; ++s)
            shard_counts[s + 1] += shard_counts[s];

        auto shard_offsets = shard_counts;
        VectorWithMemoryTracking<size_t> order(num_runs);
        for (size_t r = 0; r != num_runs; ++r)
        {
            size_t s = shardForIDHash(run_hashes[r]);
            order[shard_counts[s]++] = r;
        }

        size_t missing_row = num_rows;
        size_t start_shard = (reinterpret_cast<uintptr_t>(&run_rows) >> 6) & (kNumShards - 1);

        for (size_t step = 0; step != kNumShards; ++step)
        {
            size_t s = (start_shard + step) & (kNumShards - 1);
            size_t begin = shard_offsets[s];
            size_t end = shard_offsets[s + 1];
            if (begin == end)
                continue;

            const IDShard & shard = id_shards[s];
            SharedLockGuard lock{shard.mutex};
            const auto * id_map = shard.tryGetTypedIDMap<IDType>();
            if (!id_map)
            {
                for (size_t pos = begin; pos != end; ++pos)
                    missing_row = std::min(missing_row, run_rows[order[pos]]);
                continue;
            }

            for (size_t pos = begin; pos != end; ++pos)
            {
                size_t r = order[pos];
                size_t row = run_rows[r];
                const auto * it = id_map->map.find(id_getter.get(row), run_hashes[r]);
                if (!it)
                    missing_row = std::min(missing_row, row);
                else
                    out[row] = it->getMapped();
            }
        }

        if (missing_row != num_rows)
            throwUnknownID(id_data, missing_row);
    }

    Group cur_group = out[0];
    for (size_t i = 1; i != num_rows; ++i)
    {
        if (out[i] != INVALID_GROUP)
            cur_group = out[i];
        else
            out[i] = cur_group;
    }
}


void ContextTimeSeriesTagsCollector::getGroupByIDGeneric(const IColumn & id_data, size_t num_rows, PaddedPODArray<Group> & res) const
{
    res.resize(num_rows);
    if (!num_rows)
        return;

    Arena temp_arena;
    Group * __restrict out = res.data();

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
        size_t h = DefaultHash<std::string_view>{}(id);
        const IDShard & shard = id_shards[shardForIDHash(h)];
        SharedLockGuard lock{shard.mutex};
        if (!shard.generic_id_map)
            throwUnknownID(id_data, i);
        const auto * it = shard.generic_id_map->map.find(id, h);
        if (!it)
            throwUnknownID(id_data, i);
        prev_group = it->getMapped();
        out[i] = prev_group;
    }
}


VectorWithMemoryTracking<TagNamesAndValuesPtr> ContextTimeSeriesTagsCollector::getTagsByID(const ColumnPtr & id_column) const
{
    PaddedPODArray<Group> row_groups;
    getGroupByID(id_column, row_groups);

    VectorWithMemoryTracking<TagNamesAndValuesPtr> res;
    res.resize(row_groups.size());
    for (size_t i = 0; i != row_groups.size(); ++i)
        res[i] = getSlot(row_groups[i]).tags;
    return res;
}


template <typename TransformFunc>
Group ContextTimeSeriesTagsCollector::transformTags(Group group, TransformFunc && transform_func)
{
    auto old_tags = getTagsByGroup(group);
    auto new_tags = transform_func(old_tags);
    if (*new_tags == *old_tags)
        return group;
    return getGroupForTags(new_tags);
}


template <typename TransformFunc>
VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::transformTags(const VectorWithMemoryTracking<Group> & groups_, TransformFunc && transform_func)
{
    if (groups_.empty())
        return {};

    auto tags_vector = getTagsByGroup(groups_);
    chassert(tags_vector.size() == groups_.size());

    VectorWithMemoryTracking<Group> res;
    res.resize(groups_.size());

    size_t num_new_tags = 0;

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
            size_t & index = indices_by_group[groups_[i] - min_group];
            if (index == not_found)
            {
                index = num_new_tags;
                tags_vector[num_new_tags++] = transform_func(tags_vector[i]);
            }
            res[i] = index;
        }
    }
    else
    {
        UnorderedMapWithMemoryTracking<Group, size_t> indices_by_group;

        for (size_t i = 0; i != groups_.size(); ++i)
        {
            Group group = groups_[i];
            auto [it, inserted] = indices_by_group.try_emplace(group, num_new_tags);
            if (inserted)
                tags_vector[num_new_tags++] = transform_func(tags_vector[i]);
            res[i] = it->second;
        }
    }

    tags_vector.resize(num_new_tags);

    auto new_groups = getGroupForTags(tags_vector);

    for (auto & index : res)
        index = new_groups.at(index);

    return res;
}


template <typename KeepPredicate>
Group ContextTimeSeriesTagsCollector::filterGroupTags(Group group, KeepPredicate && keep_predicate)
{
    const auto & old_tags = *getSlot(group).tags;
    TagNameAndValueViewVector views;
    views.reserve(old_tags.size());
    keep_predicate(old_tags, views);

    if (views.size() == old_tags.size())
        return group;
    if (views.empty())
        return getGroupForNoTags();
    return getGroupForTagViews(views);
}


template <typename KeepPredicate>
VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::filterGroupTags(
    const VectorWithMemoryTracking<Group> & groups_,
    KeepPredicate && keep_predicate)
{
    if (groups_.empty())
        return {};

    VectorWithMemoryTracking<Group> res;
    res.resize(groups_.size());

    auto [min_group_it, max_group_it] = std::minmax_element(groups_.begin(), groups_.end());
    Group min_group = *min_group_it;
    Group group_range = *max_group_it - min_group;

    constexpr size_t max_dense_range_to_input_size_ratio = 4;
    bool use_dense_mapping = group_range / groups_.size() < max_dense_range_to_input_size_ratio;

    VectorWithMemoryTracking<Group> unique_groups;
    unique_groups.reserve(groups_.size());

    TagNameAndValueViewVector scratch_views;
    scratch_views.reserve(32);
    TagNameAndValueViewVector flat_views;
    VectorWithMemoryTracking<PendingTagSlice> pending_slices;
    VectorWithMemoryTracking<size_t> pending_unique_indices;

    auto add_unique_group = [&](Group src_group) -> size_t
    {
        const auto & old_tags = *getSlot(src_group).tags;
        size_t unique_idx = unique_groups.size();
        keep_predicate(old_tags, scratch_views);

        if (scratch_views.size() == old_tags.size())
        {
            unique_groups.push_back(src_group);
        }
        else if (scratch_views.empty())
        {
            unique_groups.push_back(getGroupForNoTags());
        }
        else
        {
            size_t slice_offset = flat_views.size();
            flat_views.insert(flat_views.end(), scratch_views.begin(), scratch_views.end());
            UInt64 hash = getTimeSeriesTagsSamplingKey(scratch_views);
            pending_slices.push_back(PendingTagSlice{slice_offset, scratch_views.size(), hash});
            pending_unique_indices.push_back(unique_idx);
            unique_groups.push_back(INVALID_GROUP);
        }
        return unique_idx;
    };

    if (use_dense_mapping)
    {
        const size_t not_found = groups_.size();
        VectorWithMemoryTracking<size_t> indices_by_group(static_cast<size_t>(group_range) + 1, not_found);

        for (size_t i = 0; i != groups_.size(); ++i)
        {
            Group src_group = groups_[i];
            size_t & index = indices_by_group[src_group - min_group];
            if (index == not_found)
                index = add_unique_group(src_group);
            res[i] = index;
        }
    }
    else
    {
        UnorderedMapWithMemoryTracking<Group, size_t> indices_by_group;
        indices_by_group.reserve(groups_.size());

        for (size_t i = 0; i != groups_.size(); ++i)
        {
            Group src_group = groups_[i];
            auto [it, inserted] = indices_by_group.try_emplace(src_group, unique_groups.size());
            if (inserted)
                add_unique_group(src_group);
            res[i] = it->second;
        }
    }

    if (!pending_slices.empty())
    {
        VectorWithMemoryTracking<Group> resolved_groups;
        getGroupsForTagViewsBatch(flat_views, pending_slices, resolved_groups);
        for (size_t k = 0; k != pending_slices.size(); ++k)
            unique_groups[pending_unique_indices[k]] = resolved_groups[k];
    }

    for (auto & index : res)
        index = unique_groups[index];

    return res;
}


Group ContextTimeSeriesTagsCollector::removeTag(Group group, const String & tag_to_remove)
{
    return filterGroupTags(group, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        out.clear();
        for (const auto & [name, value] : old_tags)
        {
            if (name != tag_to_remove)
                out.emplace_back(name, value);
        }
    });
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeTag(const VectorWithMemoryTracking<Group> & groups_, const String & tag_to_remove)
{
    return filterGroupTags(groups_, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        out.clear();
        for (const auto & [name, value] : old_tags)
        {
            if (name != tag_to_remove)
                out.emplace_back(name, value);
        }
    });
}


Group ContextTimeSeriesTagsCollector::removeTags(Group group, const Strings & tags_to_remove)
{
    auto sorted_remove = makeSortedTagList(tags_to_remove);
    return filterGroupTags(group, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        filterRemoveSortedTags(old_tags, sorted_remove, out);
    });
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeTags(const VectorWithMemoryTracking<Group> & groups_, const Strings & tags_to_remove)
{
    auto sorted_remove = makeSortedTagList(tags_to_remove);
    return filterGroupTags(groups_, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        filterRemoveSortedTags(old_tags, sorted_remove, out);
    });
}


Group ContextTimeSeriesTagsCollector::removeAllTagsExcept(Group group, const Strings & tags_to_keep)
{
    auto sorted_keep = makeSortedTagList(tags_to_keep);
    return filterGroupTags(group, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        filterKeepSortedTags(old_tags, sorted_keep, out);
    });
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::removeAllTagsExcept(const VectorWithMemoryTracking<Group> & groups_, const Strings & tags_to_keep)
{
    auto sorted_keep = makeSortedTagList(tags_to_keep);
    return filterGroupTags(groups_, [&](const TagNamesAndValues & old_tags, TagNameAndValueViewVector & out)
    {
        filterKeepSortedTags(old_tags, sorted_keep, out);
    });
}


template <typename TransformFunc2>
Group ContextTimeSeriesTagsCollector::transformTags2(Group group1, Group group2, TransformFunc2 && transform_func)
{
    auto tags1 = getTagsByGroup(group1);
    auto tags2 = getTagsByGroup(group2);
    auto new_tags = transform_func(tags1, tags2);
    return getGroupForTags(new_tags);
}


template <typename TransformFunc2>
VectorWithMemoryTracking<Group>
ContextTimeSeriesTagsCollector::transformTags2(const VectorWithMemoryTracking<Group> & groups1, Group group2, TransformFunc2 && transform_func)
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
ContextTimeSeriesTagsCollector::transformTags2(Group group1, const VectorWithMemoryTracking<Group> & groups2, TransformFunc2 && transform_func)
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
VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::transformTags2(const VectorWithMemoryTracking<Group> & groups1, const VectorWithMemoryTracking<Group> & groups2, TransformFunc2 && transform_func)
{
    chassert(groups1.size() == groups2.size());

    auto tags_vector1 = getTagsByGroup(groups1);
    auto tags_vector2 = getTagsByGroup(groups2);
    chassert(tags_vector1.size() == groups1.size());
    chassert(tags_vector2.size() == groups2.size());

    UnorderedMapWithMemoryTracking<std::pair<Group, Group>, size_t, boost::hash<std::pair<Group, Group>>> indices_in_result_vector;
    size_t num_new_tags = 0;

    for (size_t i = 0; i != groups1.size(); ++i)
    {
        Group group1 = groups1[i];
        Group group2 = groups2[i];
        auto it = indices_in_result_vector.find(std::make_pair(group1, group2));
        if (it == indices_in_result_vector.end())
        {
            const auto & tags1 = tags_vector1[i];
            const auto & tags2 = tags_vector2[i];
            auto new_tags = transform_func(tags1, tags2);
            indices_in_result_vector[std::make_pair(group1, group2)] = num_new_tags;
            tags_vector1[num_new_tags++] = new_tags;
        }
    }

    tags_vector1.resize(num_new_tags);

    auto new_groups = getGroupForTags(tags_vector1);

    VectorWithMemoryTracking<Group> res;
    res.reserve(groups1.size());

    for (size_t i = 0; i != groups1.size(); ++i)
    {
        Group group1 = groups1[i];
        Group group2 = groups2[i];
        auto new_group = new_groups.at(indices_in_result_vector.at(std::make_pair(group1, group2)));
        res.push_back(new_group);
    }

    return res;
}


Group ContextTimeSeriesTagsCollector::copyTag(Group dest_group, Group src_group, const String & tag_to_copy)
{
    return transformTags2(dest_group, src_group, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(Group dest_group, const VectorWithMemoryTracking<Group> & src_groups, const String & tag_to_copy)
{
    return transformTags2(dest_group, src_groups, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(const VectorWithMemoryTracking<Group> & dest_groups, Group src_group, const String & tag_to_copy)
{
    return transformTags2(dest_groups, src_group, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTag(const VectorWithMemoryTracking<Group> & dest_groups, const VectorWithMemoryTracking<Group> & src_groups, const String & tag_to_copy)
{
    return transformTags2(dest_groups, src_groups, TimeSeriesTagsTransforms::CopyTag{tag_to_copy});
}


Group ContextTimeSeriesTagsCollector::copyTags(Group dest_group, Group src_group, const Strings & tags_to_copy)
{
    return transformTags2(dest_group, src_group, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(Group dest_group, const VectorWithMemoryTracking<Group> & src_groups, const Strings & tags_to_copy)
{
    return transformTags2(dest_group, src_groups, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(const VectorWithMemoryTracking<Group> & dest_groups, Group src_group, const Strings & tags_to_copy)
{
    return transformTags2(dest_groups, src_group, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::copyTags(const VectorWithMemoryTracking<Group> & dest_groups, const VectorWithMemoryTracking<Group> & src_groups, const Strings & tags_to_copy)
{
    return transformTags2(dest_groups, src_groups, TimeSeriesTagsTransforms::CopyTags{tags_to_copy});
}


Group ContextTimeSeriesTagsCollector::joinTags(Group group, const String & dest_tag, const String & separator, const Strings & src_tags)
{
    return transformTags(group, TimeSeriesTagsTransforms::JoinTags{dest_tag, separator, src_tags});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::joinTags(const VectorWithMemoryTracking<Group> & groups_, const String & dest_tag, const String & separator, const Strings & src_tags)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::JoinTags{dest_tag, separator, src_tags});
}


Group ContextTimeSeriesTagsCollector::replaceTag(Group group, const String & dest_tag, const String & replacement, const String & src_tag, const String & regex)
{
    return transformTags(group, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});
}


VectorWithMemoryTracking<Group> ContextTimeSeriesTagsCollector::replaceTag(const VectorWithMemoryTracking<Group> & groups_, const String & dest_tag, const String & replacement, const String & src_tag, const String & regex)
{
    return transformTags(groups_, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});
}


}
