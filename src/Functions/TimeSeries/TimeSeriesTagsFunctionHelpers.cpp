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
#include <Columns/ColumnsNumber.h>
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
#include <base/insertAtEnd.h>

#include <algorithm>
#include <optional>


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
        auto nested_type = removeLowCardinalityAndNullable(type);

        if (const auto * map_type = typeid_cast<const DataTypeMap *>(nested_type.get()))
            nested_type = map_type->getNestedType();

        if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested_type.get()))
        {
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()))
            {
                if (tuple_type->getElements().size() == 2)
                {
                    auto first_type = removeLowCardinalityAndNullable(tuple_type->getElements()[0]);
                    auto second_type = removeLowCardinalityAndNullable(tuple_type->getElements()[1]);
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

    /// Extracts a string from a column. `is_fixed_string` must be the result of `isFixedStringColumn` for this column.
    std::string_view extractStringViewAt(const IColumn & column, size_t row, bool is_fixed_string)
    {
        if (column.isNullAt(row))
            return {};

        auto value = std::string_view{column.getDataAt(row)};

        /// FixedString pads its values with zero bytes, they are not a part of a tag name or a tag value.
        if (is_fixed_string)
            trimRight(value, '\0');

        return value;
    }

    /// Devirtualized reader for string tag columns (`String`, `LowCardinality(String)`, `Const`, and fallback).
    struct StringColumnReader
    {
        enum class Kind : UInt8
        {
            PlainString,
            LowCardUInt8String,
            LowCardUInt16String,
            LowCardUInt32String,
            ConstString,
            Generic,
        };

        Kind kind = Kind::Generic;
        bool is_fixed_string = false;
        const ColumnString * col_string = nullptr;
        const UInt8 * lc_idx8 = nullptr;
        const UInt16 * lc_idx16 = nullptr;
        const UInt32 * lc_idx32 = nullptr;
        std::string_view const_value;
        const IColumn * generic_col = nullptr;

        explicit StringColumnReader(const IColumn & col)
            : is_fixed_string(isFixedStringColumn(col))
            , generic_col(&col)
        {
            if (const auto * plain_str = checkAndGetColumn<ColumnString>(&col))
            {
                kind = Kind::PlainString;
                col_string = plain_str;
                return;
            }

            if (const auto * const_col = checkAndGetColumn<ColumnConst>(&col))
            {
                kind = Kind::ConstString;
                const_value = extractStringViewAt(const_col->getDataColumn(), 0, is_fixed_string);
                return;
            }

            if (const auto * lc_col = checkAndGetColumn<ColumnLowCardinality>(&col))
            {
                if (!lc_col->nestedIsNullable())
                {
                    if (const auto * dict_str = checkAndGetColumn<ColumnString>(lc_col->getDictionary().getNestedColumn().get()))
                    {
                        col_string = dict_str;
                        const IColumn & indexes = lc_col->getIndexes();
                        if (const auto * idx8 = checkAndGetColumn<ColumnUInt8>(&indexes))
                        {
                            kind = Kind::LowCardUInt8String;
                            lc_idx8 = idx8->getData().data();
                            return;
                        }
                        if (const auto * idx16 = checkAndGetColumn<ColumnUInt16>(&indexes))
                        {
                            kind = Kind::LowCardUInt16String;
                            lc_idx16 = idx16->getData().data();
                            return;
                        }
                        if (const auto * idx32 = checkAndGetColumn<ColumnUInt32>(&indexes))
                        {
                            kind = Kind::LowCardUInt32String;
                            lc_idx32 = idx32->getData().data();
                            return;
                        }
                    }
                }
            }
        }

        [[nodiscard]] std::string_view get(size_t row) const
        {
            switch (kind)
            {
                case Kind::PlainString:
                    return col_string->getDataAt(row);
                case Kind::LowCardUInt8String:
                    return col_string->getDataAt(lc_idx8[row]);
                case Kind::LowCardUInt16String:
                    return col_string->getDataAt(lc_idx16[row]);
                case Kind::LowCardUInt32String:
                    return col_string->getDataAt(lc_idx32[row]);
                case Kind::ConstString:
                    return const_value;
                case Kind::Generic:
                    return extractStringViewAt(*generic_col, row, is_fixed_string);
            }
        }
    };

    /// Checks that the column's type is String or FixedString.
    void checkTypeOfTagNameArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        auto nested_type = removeLowCardinalityAndNullable(type);

        if (isStringOrFixedString(nested_type) || isNothing(nested_type))
            return;

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "String or FixedString");
    }

    void checkTypeOfTagValueArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        checkTypeOfTagNameArgument(function_name, type, argument_index);
    }

    /// Extracts sorted, deduplicated sets of tags with empty tag values dropped.
    /// Reads `arguments[start_argument_index]` as the tags array/map and optional
    /// `(tag_name, tag_value)` pairs from `[start_argument_index + 1, end_argument_index)`.
    VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesImpl(
        std::string_view function_name,
        const ColumnsWithTypeAndName & arguments,
        size_t start_argument_index,
        size_t end_argument_index)
    {
        chassert(start_argument_index < end_argument_index);
        chassert(end_argument_index <= arguments.size());

        const IColumn * col = arguments[start_argument_index].column.get();
        size_t num_rows = col->size();
        bool array_is_const = false;

        if (const auto * const_col = checkAndGetColumn<ColumnConst>(col))
        {
            array_is_const = true;
            col = &const_col->getDataColumn();
        }

        if (const auto * map_col = checkAndGetColumn<ColumnMap>(col))
            col = &map_col->getNestedColumn();

        ColumnPtr unwrapped_array_holder;
        if (!checkColumn<ColumnArray>(col) && !checkColumn<ColumnNullable>(col))
        {
            unwrapped_array_holder = col->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
            col = unwrapped_array_holder.get();
            if (const auto * map_col = checkAndGetColumn<ColumnMap>(col))
                col = &map_col->getNestedColumn();
        }

        bool valid_array = false;
        bool has_tags_array = false;
        std::optional<IColumn::OffsetsView> array_offsets;
        std::optional<StringColumnReader> array_name_reader;
        std::optional<StringColumnReader> array_value_reader;

        if (const auto * array_col = checkAndGetColumn<ColumnArray>(col))
        {
            const auto * tuple_col = checkAndGetColumn<ColumnTuple>(&array_col->getData());
            if (tuple_col && (tuple_col->tupleSize() == 2))
            {
                has_tags_array = true;
                array_offsets.emplace(array_col->getOffsets());
                array_name_reader.emplace(tuple_col->getColumn(0));
                array_value_reader.emplace(tuple_col->getColumn(1));
                valid_array = true;
            }
            else if (checkColumn<ColumnNothing>(&array_col->getData()))
            {
                valid_array = true;
            }
        }
        else if (const auto * nullable_col = checkAndGetColumn<ColumnNullable>(col))
        {
            if (checkColumn<ColumnNothing>(&nullable_col->getNestedColumn()))
                valid_array = true;
        }

        if (!valid_array)
        {
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument #{} of function {}, it must be {}",
                arguments[start_argument_index].column->getName(),
                start_argument_index + 1,
                function_name,
                "Array(Tuple(String, String))");
        }

        VectorWithMemoryTracking<std::pair<StringColumnReader, StringColumnReader>> extra_readers;
        if (start_argument_index + 1 < end_argument_index)
        {
            chassert(((end_argument_index - start_argument_index - 1) % 2) == 0);
            extra_readers.reserve((end_argument_index - start_argument_index - 1) / 2);
            for (size_t i = start_argument_index + 1; i < end_argument_index; i += 2)
                extra_readers.emplace_back(StringColumnReader{*arguments[i].column}, StringColumnReader{*arguments[i + 1].column});
        }

        VectorWithMemoryTracking<TagNamesAndValuesPtr> res;
        res.reserve(num_rows);
        VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>> row_views;

        for (size_t row = 0; row != num_rows; ++row)
        {
            row_views.clear();

            size_t start_offset = 0;
            size_t end_offset = 0;
            if (has_tags_array)
            {
                size_t array_row = array_is_const ? 0 : row;
                const auto & offsets = *array_offsets;
                start_offset = offsets[static_cast<ssize_t>(array_row) - 1];
                end_offset = offsets[array_row];
            }

            row_views.reserve((end_offset - start_offset) + extra_readers.size());

            /// Emit separate tag pairs (typically `'__name__'`) before the tags array so already-sorted
            /// Prometheus tag rows stay strictly ascending and skip `std::sort`.
            for (const auto & [name_reader, value_reader] : extra_readers)
            {
                auto tag_name = name_reader.get(row);
                if (tag_name.empty())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
                auto tag_value = value_reader.get(row);
                if (!tag_value.empty())
                    row_views.emplace_back(tag_name, tag_value);
            }

            if (has_tags_array)
            {
                const auto & name_reader = *array_name_reader;
                const auto & value_reader = *array_value_reader;
                for (size_t j = start_offset; j != end_offset; ++j)
                {
                    auto tag_name = name_reader.get(j);
                    if (tag_name.empty())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
                    auto tag_value = value_reader.get(j);
                    if (!tag_value.empty())
                        row_views.emplace_back(tag_name, tag_value);
                }
            }

            if (row_views.size() > 1)
            {
                bool strictly_sorted = true;
                for (size_t k = 1; k != row_views.size(); ++k)
                {
                    if (!(row_views[k - 1].first < row_views[k].first))
                    {
                        strictly_sorted = false;
                        break;
                    }
                }

                if (!strictly_sorted)
                {
                    std::sort(row_views.begin(), row_views.end());
                    row_views.erase(std::unique(row_views.begin(), row_views.end()), row_views.end());

                    auto adjacent = std::adjacent_find(
                        row_views.begin(),
                        row_views.end(),
                        [](const auto & left, const auto & right) { return left.first == right.first; });
                    if (adjacent != row_views.end())
                    {
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Found two tags with the same name {} but different values {} and {} while executing function {}",
                            quoteString(adjacent->first),
                            quoteString(adjacent->second),
                            quoteString(std::next(adjacent)->second),
                            function_name);
                    }
                }
            }

            auto tags = std::make_shared<TagNamesAndValues>();
            tags->reserve(row_views.size());
            for (const auto & [tag_name, tag_value] : row_views)
                tags->emplace_back(tag_name, tag_value);
            res.push_back(std::move(tags));
        }

        return res;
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

VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    return extractTagNamesAndValuesImpl(function_name, arguments, start_argument_index, arguments.size());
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


VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    return extractTagNamesAndValuesImpl(function_name, arguments, argument_index, argument_index + 1);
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


ColumnPtr makeColumnForGroup(const VectorWithMemoryTracking<Group> & groups)
{
    auto res = ColumnUInt64::create();
    res->reserve(groups.size());
    for (auto group : groups)
        res->insertValue(group);
    return res;
}


ColumnPtr makeColumnForTagNamesAndValues(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector)
{
    size_t total_tags = 0;
    for (const auto & tags : tags_vector)
        total_tags += tags->size();

    auto tag_names = ColumnString::create();
    auto tag_values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    tag_names->reserve(total_tags);
    tag_values->reserve(total_tags);
    offsets->reserve(tags_vector.size());

    for (const auto & tags : tags_vector)
    {
        for (const auto & [tag_name, tag_value] : *tags)
        {
            tag_names->insertData(tag_name.data(), tag_name.length());
            tag_values->insertData(tag_value.data(), tag_value.length());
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
