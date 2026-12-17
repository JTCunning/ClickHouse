#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/Arena.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>
#include <base/types.h>

#include <span>


namespace DB
{
    struct ColumnWithTypeAndName;
    using ColumnsWithTypeAndName = VectorWithMemoryTracking<ColumnWithTypeAndName>;
}


namespace DB::TimeSeriesTagsFunctionHelpers
{
using TagViews = ContextTimeSeriesTagsCollector::TagViews;
using Group = ContextTimeSeriesTagsCollector::Group;

/// Flat extracted tags for a chunk: `rows` references `pairs`, whose string views point into
/// the input columns or into materialized wrappers kept alive by `column_holders`.
struct ExtractedTags
{
    VectorWithMemoryTracking<ColumnPtr> column_holders;
    VectorWithMemoryTracking<TimeSeriesTagView> pairs;
    VectorWithMemoryTracking<TagViews> rows;

    [[nodiscard]] size_t size() const { return rows.size(); }
};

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
ExtractedTags extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index);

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
ExtractedTags extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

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
ColumnPtr makeColumnForGroup(std::span<const Group> groups);

/// Converts a vector of tags to a column of type Map(String, String).
ColumnPtr makeColumnForTagNamesAndValues(std::span<const TagViews> tags_vector);

/// Applies a transformation to each set of tags extracted from a function argument containing a tags array,
/// returns the transformed sets of tags as a column of type Map(String, String).
template <typename Transform>
ColumnPtr transformTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, Transform && transform)
{
    auto extracted = extractTagsArrayFromArgument(function_name, arguments, argument_index);
    Arena arena;
    for (auto & tags : extracted.rows)
        tags = transform(tags, arena);
    return makeColumnForTagNamesAndValues(extracted.rows);
}

}
