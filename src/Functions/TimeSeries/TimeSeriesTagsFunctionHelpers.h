#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>
#include <base/types.h>

#include <optional>


namespace DB
{
    class ColumnString;
    struct ColumnWithTypeAndName;
    using ColumnsWithTypeAndName = VectorWithMemoryTracking<ColumnWithTypeAndName>;
}


namespace DB::TimeSeriesTagsFunctionHelpers
{
using TagNamesAndValues = ContextTimeSeriesTagsCollector::TagNamesAndValues;
using TagNamesAndValuesPtr = ContextTimeSeriesTagsCollector::TagNamesAndValuesPtr;
using TagNameAndValueViewVector = ContextTimeSeriesTagsCollector::TagNameAndValueViewVector;
using Group = ContextTimeSeriesTagsCollector::Group;

/// Checks the types of specified function arguments containing names and values of tags.
/// The first of these arguments is an argument containing an array of tuples Array(Tuple(String, String)),
/// and zero or even number of other arguments contain separate pairs name & value.
/// It looks like this: [('tag_name1', 'tag_value1'), ...], 'tag_name2', 'tag_value2', ...
void checkArgumentTypesForTagNamesAndValues(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index);

/// Extracts names and values of tags from specified function arguments.
/// The first of these arguments is an argument containing an array of tuples Array(Tuple(String, String)),
/// and zero or even number of other arguments contain separate pairs name & value.
/// It looks like this: [('tag_name1', 'tag_value1'), ...], 'tag_name2', 'tag_value2', ...
VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index);

/// Streams sorted, deduplicated `(tag_name, tag_value)` string views row by row from function arguments
/// without materializing `LowCardinality` columns or allocating `String` objects per row.
class TagRowViewExtractor final : public ContextTimeSeriesTagsCollector::ITagRowViewsSource
{
public:
    TagRowViewExtractor(
        std::string_view function_name_,
        const ColumnsWithTypeAndName & arguments,
        size_t start_argument_index);

    [[nodiscard]] size_t size() const override { return num_rows; }
    void extractRow(size_t row, TagNameAndValueViewVector & out) const override;

private:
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

        explicit StringColumnReader(const IColumn & col);
        [[nodiscard]] std::string_view get(size_t row) const;
    };

    std::string_view function_name;
    size_t num_rows = 0;
    ColumnPtr unwrapped_array_holder;
    bool has_tags_array = false;
    bool array_is_const = false;
    std::optional<IColumn::OffsetsView> array_offsets;
    std::optional<StringColumnReader> array_name_reader;
    std::optional<StringColumnReader> array_value_reader;
    VectorWithMemoryTracking<std::pair<StringColumnReader, StringColumnReader>> extra_readers;
};

/// Checks the type of a function argument containing a group.
/// Group is an integer (UInt64) which is used to identify a set of tags.
void checkArgumentTypeForGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Extracts a group from a function argument.
/// Group is an integer (UInt64) which is used to identify a set of tags.
VectorWithMemoryTracking<Group> extractGroupFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool return_single_element_if_const_column = false);

/// Checks the type of a function argument containing either a tags array or a group.
/// A tags array is a set of tags specified as Map(String, String) or Array(Tuple(String, String)).
void checkArgumentTypeForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the types of two function arguments, each containing either a tags array or a group.
/// The arguments must be of the same kind: either both tags arrays or both groups.
void checkArgumentTypesForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t first_argument_index, size_t second_argument_index);

/// Extracts sets of tags from a function argument containing a tags array.
/// Each returned set of tags is sorted by tag name, and tags with empty values are removed.
VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant tag name.
void checkArgumentTypeForConstTagName(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
void checkArgumentTypeForConstString(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Extracts a constant tag name from a function argument.
String extractConstTagNameFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
String extractConstStringFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant array of tag names.
void checkArgumentTypeForConstTagNames(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
void checkArgumentTypeForConstStrings(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant array of tag names.
Strings extractConstTagNamesFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
Strings extractConstStringsFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing an identifier of time series.
/// Identifiers can be of any comparable non-Nullable type.
/// If `allow_nullable` is set, the argument can also be wrapped in Nullable:
/// NULL means a row without an identifier (`timeSeriesStoreTags` skips such rows), not a nullable identifier.
void checkArgumentTypeForID(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool allow_nullable = false);

/// Converts a vector of groups to a column.
ColumnPtr makeColumnForGroup(const VectorWithMemoryTracking<Group> & groups);

/// Converts a vector of tags to a column of type Map(String, String).
ColumnPtr makeColumnForTagNamesAndValues(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector);

/// Applies a transformation to each set of tags extracted from a function argument containing a tags array,
/// returns the transformed sets of tags as a column of type Map(String, String).
template <typename Transform>
ColumnPtr transformTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, Transform && transform)
{
    auto tags_vector = extractTagsArrayFromArgument(function_name, arguments, argument_index);
    for (auto & tags : tags_vector)
        tags = transform(tags);
    return makeColumnForTagNamesAndValues(tags_vector);
}

}
