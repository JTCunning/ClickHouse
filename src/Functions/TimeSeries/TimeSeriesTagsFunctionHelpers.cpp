#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionHelpers.h>

#include <algorithm>
#include <cstring>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


namespace DB::TimeSeriesTagsFunctionHelpers
{

namespace
{
    /// Checks if a type is Array(Tuple(String, String)) or Map(String, String).
    bool isTypeOfTagsArray(const DataTypePtr & type)
    {
        auto nested_type = removeNullableOrLowCardinalityNullable(type);

        if (const auto * map_type = typeid_cast<const DataTypeMap *>(nested_type.get()))
            nested_type = map_type->getNestedType();

        if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested_type.get()))
        {
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()))
            {
                if (tuple_type->getElements().size() == 2)
                {
                    auto first_type = removeNullableOrLowCardinalityNullable(tuple_type->getElements()[0]);
                    auto second_type = removeNullableOrLowCardinalityNullable(tuple_type->getElements()[1]);
                    if (isStringOrFixedString(first_type) && isStringOrFixedString(second_type))
                        return true;
                }
            }

            if (isNothing(array_type->getNestedType()))
                return true;
        }

        return isNothing(nested_type);
    }

    /// Checks that the type is Array(Tuple(String, String)) or Map(String, String).
    void checkTypeOfTagsArrayArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        if (isTypeOfTagsArray(type))
            return;

        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Argument #{} of function {} has wrong type {}, it must be {}",
            argument_index + 1,
            function_name,
            type,
            "Array(Tuple(String, String))");
    }

    /// Checks if a column keeps its values as FixedString, possibly wrapped in Const, Nullable or LowCardinality.
    bool isFixedStringColumn(const IColumn & column)
    {
        if (const auto * const_column = checkAndGetColumn<ColumnConst>(&column))
            return isFixedStringColumn(const_column->getDataColumn());

        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&column))
            return isFixedStringColumn(nullable_column->getNestedColumn());

        if (const auto * low_cardinality_column = checkAndGetColumn<ColumnLowCardinality>(&column))
            return isFixedStringColumn(*low_cardinality_column->getDictionary().getNestedColumn());

        return checkColumn<ColumnFixedString>(&column);
    }

    bool columnMayContainNulls(const IColumn & column)
    {
        if (const auto * const_column = checkAndGetColumn<ColumnConst>(&column))
            return columnMayContainNulls(const_column->getDataColumn());
        if (checkColumn<ColumnNullable>(&column))
            return true;
        if (const auto * lc = checkAndGetColumn<ColumnLowCardinality>(&column))
            return lc->nestedIsNullable();
        return checkColumn<ColumnNothing>(&column);
    }

    struct StringColumnReader
    {
        const IColumn * column = nullptr;
        const ColumnString * plain_string = nullptr;
        bool is_fixed_string = false;
        bool may_be_null = false;

        explicit StringColumnReader(const IColumn & col)
            : column(&col)
            , plain_string(checkAndGetColumn<ColumnString>(&col))
            , is_fixed_string(!plain_string && isFixedStringColumn(col))
            , may_be_null(!plain_string && columnMayContainNulls(col))
        {
        }

        [[nodiscard]] std::string_view get(size_t row) const
        {
            if (plain_string)
                return plain_string->getDataAt(row);

            if (may_be_null && column->isNullAt(row))
                return {};

            auto value = std::string_view{column->getDataAt(row)};

            /// FixedString pads its values with zero bytes, they are not a part of a tag name or a tag value.
            if (is_fixed_string)
                trimRight(value, '\0');

            return value;
        }
    };

    struct ResolvedTagsArrayColumn
    {
        const ColumnArray * array_column = nullptr;
        const IColumn * tag_names = nullptr;
        const IColumn * tag_values = nullptr;
    };

    ResolvedTagsArrayColumn resolveTagsArrayColumn(
        std::string_view function_name,
        size_t argument_index,
        const IColumn & column_tags_array,
        VectorWithMemoryTracking<ColumnPtr> & column_holders)
    {
        if (const auto * array_column = checkAndGetColumn<ColumnArray>(&column_tags_array))
        {
            const auto * tuple_column = checkAndGetColumn<ColumnTuple>(&array_column->getData());
            if (tuple_column && (tuple_column->tupleSize() == 2))
            {
                return {array_column, &tuple_column->getColumn(0), &tuple_column->getColumn(1)};
            }

            /// [] is of type Array(Nothing).
            if (checkColumn<ColumnNothing>(&array_column->getData()))
                return {};
        }

        /// The argument can be literal NULL.
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&column_tags_array))
        {
            if (checkColumn<ColumnNothing>(&nullable_column->getNestedColumn()))
                return {};
        }

        /// The argument can be wrapped in a ColumnMap.
        if (const auto * map_column = checkAndGetColumn<ColumnMap>(&column_tags_array))
            return resolveTagsArrayColumn(function_name, argument_index, map_column->getNestedColumn(), column_holders);

        /// The argument can be wrapped in ColumnConst or ColumnLowCardinality.
        if (auto full_column = column_tags_array.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality(); full_column.get() != &column_tags_array)
        {
            column_holders.push_back(full_column);
            return resolveTagsArrayColumn(function_name, argument_index, *full_column, column_holders);
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of argument #{} of function {}, it must be {}",
            column_tags_array.getName(), argument_index + 1, function_name, "Array(Tuple(String, String))");
    }

    size_t sortAndDeduplicateRowTags(std::string_view function_name, TimeSeriesTagView * begin, size_t len)
    {
        if (len <= 32)
        {
            for (size_t i = 1; i < len; ++i)
            {
                TimeSeriesTagView key = begin[i];
                size_t j = i;
                while (j > 0 && key < begin[j - 1])
                {
                    begin[j] = begin[j - 1];
                    --j;
                }
                begin[j] = key;
            }
        }
        else
        {
            std::sort(begin, begin + len);
        }

        auto * end = std::unique(begin, begin + len);
        size_t unique_len = static_cast<size_t>(end - begin);

        for (size_t i = 1; i < unique_len; ++i)
        {
            if (begin[i - 1].first == begin[i].first)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Found two tags with the same name {} but different values {} and {} while executing function {}",
                    quoteString(begin[i - 1].first), quoteString(begin[i - 1].second), quoteString(begin[i].second), function_name);
            }
        }

        return unique_len;
    }

    ExtractedTags extractTagViewsImpl(
        std::string_view function_name,
        const ColumnsWithTypeAndName & arguments,
        size_t start_argument_index,
        size_t end_argument_index)
    {
        const auto & column_tags_array = *arguments[start_argument_index].column;
        const size_t num_rows = column_tags_array.size();
        const size_t num_extra_tags = (end_argument_index - start_argument_index - 1) / 2;

        ExtractedTags out;
        out.rows.resize(num_rows);

        auto resolved = resolveTagsArrayColumn(function_name, start_argument_index, column_tags_array, out.column_holders);

        if (num_rows == 0)
            return out;

        size_t total_pairs = num_rows * num_extra_tags;
        std::optional<IColumn::OffsetsView> offsets;
        if (resolved.array_column)
        {
            offsets.emplace(resolved.array_column->getOffsets());
            total_pairs += (*offsets)[num_rows - 1];
        }

        out.pairs.resize(total_pairs);

        std::optional<StringColumnReader> array_name_reader;
        std::optional<StringColumnReader> array_value_reader;
        if (resolved.array_column)
        {
            array_name_reader.emplace(*resolved.tag_names);
            array_value_reader.emplace(*resolved.tag_values);
        }

        VectorWithMemoryTracking<std::pair<StringColumnReader, StringColumnReader>> extra_readers;
        extra_readers.reserve(num_extra_tags);
        for (size_t arg_idx = start_argument_index + 1; arg_idx < end_argument_index; arg_idx += 2)
            extra_readers.emplace_back(StringColumnReader{*arguments[arg_idx].column}, StringColumnReader{*arguments[arg_idx + 1].column});

        size_t write_pos = 0;
        TimeSeriesTagView * pairs_data = out.pairs.data();

        for (size_t i = 0; i != num_rows; ++i)
        {
            TimeSeriesTagView * row_begin = pairs_data + write_pos;
            size_t row_len = 0;
            bool strictly_sorted = true;

            auto append_pair = [&](std::string_view tag_name, std::string_view tag_value)
            {
                if (unlikely(tag_name.empty()))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
                if (tag_value.empty())
                    return;
                if (row_len > 0 && !(row_begin[row_len - 1].first < tag_name))
                    strictly_sorted = false;
                row_begin[row_len++] = {tag_name, tag_value};
            };

            if (resolved.array_column)
            {
                size_t start_offset = (*offsets)[static_cast<ssize_t>(i) - 1];
                size_t end_offset = (*offsets)[i];
                for (size_t j = start_offset; j != end_offset; ++j)
                    append_pair(array_name_reader->get(j), array_value_reader->get(j));
            }

            for (const auto & [name_reader, value_reader] : extra_readers)
                append_pair(name_reader.get(i), value_reader.get(i));

            if (!strictly_sorted)
                row_len = sortAndDeduplicateRowTags(function_name, row_begin, row_len);

            out.rows[i] = TagViews{row_begin, row_len};
            write_pos += row_len;
        }

        return out;
    }

    /// Checks that the column's type is String or FixedString.
    void checkTypeOfTagNameArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        auto nested_type = removeNullableOrLowCardinalityNullable(type);

        if (isStringOrFixedString(nested_type) || isNothing(nested_type))
            return;

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "String or FixedString");
    }

    void checkTypeOfTagValueArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        checkTypeOfTagNameArgument(function_name, type, argument_index);
    }

    /// Extracts a group from a column.
    VectorWithMemoryTracking<Group> extractGroupFromColumn(std::string_view function_name, size_t argument_index, const IColumn & column, bool return_single_element_if_const_column)
    {
        /// Group must be UInt64.
        if (checkColumn<ColumnUInt64>(&column))
        {
            std::string_view data = column.getRawData();
            chassert(data.size() == column.size() * sizeof(UInt64));
            const UInt64 * begin = reinterpret_cast<const UInt64 *>(data.data());
            return VectorWithMemoryTracking<Group>(begin, begin + column.size());
        }

        /// The argument can be wrapped in ColumnConst.
        if (return_single_element_if_const_column)
        {
            if (const auto * data_column = checkAndGetColumnConstData<ColumnUInt64>(&column))
            {
                chassert(data_column->size() == 1);
                return extractGroupFromColumn(function_name, argument_index, *data_column, false);
            }
        }

        /// The argument can be wrapped in ColumnLowCardinality.
        if (auto full_column = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality(); full_column.get() != &column)
        {
            return extractGroupFromColumn(function_name, argument_index, *full_column, false);
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of argument #{} of function {}, it must be {}",
            column.getName(), argument_index + 1, function_name, "UInt64");
    }

}


void checkArgumentTypesForTagNamesAndValues(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    if (start_argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} should be called with at least {} arguments", function_name, start_argument_index + 1);

    checkTypeOfTagsArrayArgument(function_name, arguments[start_argument_index].type, start_argument_index);

    if (start_argument_index + 1 < arguments.size())
    {
        bool nargs_should_be_odd = (start_argument_index % 2) == 0;
        if ((arguments.size() % 2) != nargs_should_be_odd)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Expected {} number of arguments of function {}",
                            nargs_should_be_odd ? "odd" : "even",
                            function_name);
        }

        for (size_t i = start_argument_index + 1; i < arguments.size(); i += 2)
        {
            checkTypeOfTagNameArgument(function_name, arguments[i].type, i);
            checkTypeOfTagValueArgument(function_name, arguments[i + 1].type, i + 1);
        }
    }
}

ExtractedTags extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    chassert(start_argument_index < arguments.size());
    chassert((arguments.size() % 2) == ((start_argument_index % 2) == 0));
    return extractTagViewsImpl(function_name, arguments, start_argument_index, arguments.size());
}


void checkArgumentTypeForGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isUInt64(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "UInt64");
}


VectorWithMemoryTracking<Group> extractGroupFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool return_single_element_if_const_column)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;
    return extractGroupFromColumn(function_name, argument_index, column, return_single_element_if_const_column);
}


void checkArgumentTypeForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;

    if (isUInt64(removeLowCardinality(type)) || isTypeOfTagsArray(type))
        return;

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                    argument_index + 1, function_name, type, "UInt64, Map(String, String) or Array(Tuple(String, String))");
}


void checkArgumentTypesForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t first_argument_index, size_t second_argument_index)
{
    checkArgumentTypeForTagsArrayOrGroup(function_name, arguments, first_argument_index);
    checkArgumentTypeForTagsArrayOrGroup(function_name, arguments, second_argument_index);

    bool is_first_group = isUInt64(removeLowCardinality(arguments[first_argument_index].type));
    bool is_second_group = isUInt64(removeLowCardinality(arguments[second_argument_index].type));
    if (is_first_group == is_second_group)
        return;

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments #{} and #{} of function {} have types {} and {}, they must be either both groups or both sets of tags",
                    first_argument_index + 1, second_argument_index + 1, function_name,
                    arguments[first_argument_index].type, arguments[second_argument_index].type);
}


ExtractedTags extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    chassert(argument_index < arguments.size());
    return extractTagViewsImpl(function_name, arguments, argument_index, argument_index + 1);
}


void checkArgumentTypeForConstString(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isString(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "String");
}


void checkArgumentTypeForConstTagName(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    checkArgumentTypeForConstString(function_name, arguments, argument_index);
}


String extractConstStringFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;

    if (!checkColumnConst<ColumnString>(&column))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant string", argument_index + 1, function_name);

    return String{column.getDataAt(0)};
}


String extractConstTagNameFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    String tag_name = extractConstStringFromArgument(function_name, arguments, argument_index);
    if (tag_name.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
    }
    return tag_name;
}


void checkArgumentTypeForConstStrings(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isArray(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "Array(String)");

    auto element_type = typeid_cast<const DataTypeArray &>(*nested_type).getNestedType();
    if (!isString(element_type) && !isNothing(element_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "Array(String)");
}


void checkArgumentTypeForConstTagNames(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    checkArgumentTypeForConstStrings(function_name, arguments, argument_index);
}


Strings extractConstStringsFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;

    const auto * array_column = checkAndGetColumnConstData<ColumnArray>(&column);
    if (!array_column)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant Array(String)", argument_index + 1, function_name);

    if (checkAndGetColumn<ColumnNothing>(&array_column->getData()))
        return {};

    size_t count = array_column->getOffsets()[0];
    const auto * string_column = checkAndGetColumn<ColumnString>(&array_column->getData());
    if (!string_column)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant Array(String)", argument_index + 1, function_name);

    Strings res;
    res.reserve(count);
    for (size_t i = 0; i != count; ++i)
        res.emplace_back(String{string_column->getDataAt(i)});

    return res;
}


Strings extractConstTagNamesFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    Strings tag_names = extractConstStringsFromArgument(function_name, arguments, argument_index);
    for (const auto & tag_name : tag_names)
    {
        if (tag_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
    }
    return tag_names;
}


void checkArgumentTypeForID(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool allow_nullable)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = removeLowCardinality(arguments[argument_index].type);

    if (allow_nullable)
        type = removeNullable(type);

    bool id_ok = !type->isNullable() && !isNothing(*type) && type->isComparable()
        && !isVariant(*type) && !type->hasDynamicSubcolumns();
    if (!id_ok)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Argument #{} of function {} has wrong type {}, it must be a comparable non-Nullable type",
                        argument_index + 1, function_name, arguments[argument_index].type);
}


ColumnPtr makeColumnForGroup(std::span<const Group> groups)
{
    auto res = ColumnUInt64::create(groups.size());
    if (!groups.empty())
        std::memcpy(res->getData().data(), groups.data(), groups.size() * sizeof(Group));
    return res;
}


ColumnPtr makeColumnForTagNamesAndValues(std::span<const TagViews> tags_vector)
{
    size_t total_tags = 0;
    size_t total_name_bytes = 0;
    size_t total_value_bytes = 0;
    for (const auto & tags : tags_vector)
    {
        total_tags += tags.size();
        for (const auto & [tag_name, tag_value] : tags)
        {
            total_name_bytes += tag_name.size();
            total_value_bytes += tag_value.size();
        }
    }

    auto tag_names = ColumnString::create();
    auto tag_values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    tag_names->getOffsets().reserve(total_tags);
    tag_names->getChars().reserve(total_name_bytes);
    tag_values->getOffsets().reserve(total_tags);
    tag_values->getChars().reserve(total_value_bytes);
    offsets->reserve(tags_vector.size());

    for (const auto & tags : tags_vector)
    {
        for (const auto & [tag_name, tag_value] : tags)
        {
            tag_names->insertData(tag_name.data(), tag_name.size());
            tag_values->insertData(tag_value.data(), tag_value.size());
        }
        offsets->insertValue(tag_names->size());
    }

    MutableColumns tuple_columns;
    tuple_columns.reserve(2);
    tuple_columns.push_back(std::move(tag_names));
    tuple_columns.push_back(std::move(tag_values));
    MutableColumnPtr nested_column = ColumnArray::create(ColumnTuple::create(std::move(tuple_columns)), std::move(offsets));
    return ColumnMap::create(std::move(nested_column));
}

}
