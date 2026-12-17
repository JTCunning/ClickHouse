#include <Core/TimeSeries/TimeSeriesTagsTransforms.h>

#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <IO/ReadHelpers.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstring>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}


namespace DB::TimeSeriesTagsTransforms
{

namespace
{
    constexpr size_t INLINE_TAG_BUFFER_SIZE = 64;

    TimeSeriesTagView * allocTagViews(Arena & arena, size_t count)
    {
        return reinterpret_cast<TimeSeriesTagView *>(arena.alignedAlloc(count * sizeof(TimeSeriesTagView), alignof(TimeSeriesTagView)));
    }

    TimeSeriesTagViews copyTagViewsToArena(const TimeSeriesTagView * src, size_t count, Arena & arena)
    {
        if (count == 0)
            return {};
        TimeSeriesTagView * dst = allocTagViews(arena, count);
        std::memcpy(dst, src, count * sizeof(TimeSeriesTagView));
        return {dst, count};
    }

    auto findTagByName(TimeSeriesTagViews tags, std::string_view name)
    {
        return std::lower_bound(
            tags.begin(),
            tags.end(),
            name,
            [](const TimeSeriesTagView & tag, std::string_view target) { return tag.first < target; });
    }

    /// Adds the tag `dest_tag` with a specified value to the list of tags keeping the list sorted.
    /// If the specified value is empty then the function will remove this tag from the list.
    TimeSeriesTagViews addDestTag(TimeSeriesTagViews old_tags, std::string_view dest_tag, std::string_view dest_value, Arena & arena)
    {
        auto it = findTagByName(old_tags, dest_tag);
        size_t insert_pos = static_cast<size_t>(it - old_tags.begin());
        bool found = (it != old_tags.end() && it->first == dest_tag);
        std::string_view current_value = found ? it->second : std::string_view{};

        if (current_value == dest_value)
            return old_tags;

        size_t new_size = old_tags.size() + !dest_value.empty() - found;
        if (new_size == 0)
            return {};

        if (dest_value.empty() && found)
        {
            if (insert_pos == 0)
                return old_tags.subspan(1);
            if (insert_pos + 1 == old_tags.size())
                return old_tags.first(insert_pos);
        }

        TimeSeriesTagView * dst = allocTagViews(arena, new_size);
        if (insert_pos > 0)
            std::memcpy(dst, old_tags.data(), insert_pos * sizeof(TimeSeriesTagView));

        size_t write_pos = insert_pos;
        if (!dest_value.empty())
            dst[write_pos++] = {dest_tag, dest_value};

        size_t next_pos = found ? (insert_pos + 1) : insert_pos;
        if (next_pos < old_tags.size())
            std::memcpy(dst + write_pos, old_tags.data() + next_pos, (old_tags.size() - next_pos) * sizeof(TimeSeriesTagView));

        chassert(write_pos + (old_tags.size() - next_pos) == new_size);
        return {dst, new_size};
    }

    VectorWithMemoryTracking<std::string_view> makeSortedUniqueTagNames(const Strings & names)
    {
        VectorWithMemoryTracking<std::string_view> res;
        res.reserve(names.size());
        for (const auto & name : names)
            res.emplace_back(name);
        std::sort(res.begin(), res.end());
        res.erase(std::unique(res.begin(), res.end()), res.end());
        return res;
    }
}


RemoveTag::RemoveTag(const String & tag_to_remove_)
    : tag_to_remove(tag_to_remove_)
{
}

TimeSeriesTagViews RemoveTag::operator()(TimeSeriesTagViews old_tags, Arena & arena) const
{
    size_t old_size = old_tags.size();
    if (old_size == 0)
        return old_tags;

    if (old_tags[0].first == tag_to_remove)
        return old_tags.subspan(1);

    auto it = findTagByName(old_tags.subspan(1), tag_to_remove);
    if (it == old_tags.end() || it->first != tag_to_remove)
        return old_tags;

    size_t remove_pos = static_cast<size_t>(it - old_tags.begin());
    if (remove_pos + 1 == old_size)
        return old_tags.first(remove_pos);

    TimeSeriesTagView * dst = allocTagViews(arena, old_size - 1);
    std::memcpy(dst, old_tags.data(), remove_pos * sizeof(TimeSeriesTagView));
    std::memcpy(dst + remove_pos, old_tags.data() + remove_pos + 1, (old_size - remove_pos - 1) * sizeof(TimeSeriesTagView));
    return {dst, old_size - 1};
}


RemoveTags::RemoveTags(const Strings & tags_to_remove_)
    : tags_to_remove(makeSortedUniqueTagNames(tags_to_remove_))
{
}

TimeSeriesTagViews RemoveTags::operator()(TimeSeriesTagViews old_tags, Arena & arena) const
{
    if (old_tags.empty() || tags_to_remove.empty())
        return old_tags;

    auto filter_into = [&](TimeSeriesTagView * buf) -> size_t
    {
        size_t kept = 0;
        size_t i = 0;
        size_t j = 0;
        const size_t n = old_tags.size();
        const size_t m = tags_to_remove.size();
        while (i < n && j < m)
        {
            int cmp = old_tags[i].first.compare(tags_to_remove[j]);
            if (cmp < 0)
                buf[kept++] = old_tags[i++];
            else if (cmp > 0)
                ++j;
            else
            {
                ++i;
                ++j;
            }
        }
        while (i < n)
            buf[kept++] = old_tags[i++];
        return kept;
    };

    if (old_tags.size() <= INLINE_TAG_BUFFER_SIZE)
    {
        std::array<TimeSeriesTagView, INLINE_TAG_BUFFER_SIZE> buf;
        size_t kept = filter_into(buf.data());
        if (kept == old_tags.size())
            return old_tags;
        return copyTagViewsToArena(buf.data(), kept, arena);
    }

    VectorWithMemoryTracking<TimeSeriesTagView> buf(old_tags.size());
    size_t kept = filter_into(buf.data());
    if (kept == old_tags.size())
        return old_tags;
    return copyTagViewsToArena(buf.data(), kept, arena);
}


RemoveAllTagsExcept::RemoveAllTagsExcept(const Strings & tags_to_keep_)
    : tags_to_keep(makeSortedUniqueTagNames(tags_to_keep_))
{
}

TimeSeriesTagViews RemoveAllTagsExcept::operator()(TimeSeriesTagViews old_tags, Arena & arena) const
{
    if (old_tags.empty() || tags_to_keep.empty())
        return {};

    auto filter_into = [&](TimeSeriesTagView * buf) -> size_t
    {
        size_t kept = 0;
        size_t i = 0;
        size_t j = 0;
        const size_t n = old_tags.size();
        const size_t m = tags_to_keep.size();
        while (i < n && j < m)
        {
            int cmp = old_tags[i].first.compare(tags_to_keep[j]);
            if (cmp < 0)
                ++i;
            else if (cmp > 0)
                ++j;
            else
            {
                buf[kept++] = old_tags[i++];
                ++j;
            }
        }
        return kept;
    };

    if (old_tags.size() <= INLINE_TAG_BUFFER_SIZE)
    {
        std::array<TimeSeriesTagView, INLINE_TAG_BUFFER_SIZE> buf;
        size_t kept = filter_into(buf.data());
        if (kept == old_tags.size())
            return old_tags;
        return copyTagViewsToArena(buf.data(), kept, arena);
    }

    VectorWithMemoryTracking<TimeSeriesTagView> buf(old_tags.size());
    size_t kept = filter_into(buf.data());
    if (kept == old_tags.size())
        return old_tags;
    return copyTagViewsToArena(buf.data(), kept, arena);
}


CopyTag::CopyTag(const String & tag_to_copy_)
    : tag_to_copy(tag_to_copy_)
{
}

TimeSeriesTagViews CopyTag::operator()(TimeSeriesTagViews dest_tags, TimeSeriesTagViews src_tags, Arena & arena) const
{
    std::string_view new_value;
    auto it = findTagByName(src_tags, tag_to_copy);
    if (it != src_tags.end() && it->first == tag_to_copy)
        new_value = it->second;

    return addDestTag(dest_tags, tag_to_copy, new_value, arena);
}


CopyTags::CopyTags(const Strings & tags_to_copy_)
{
    tags_to_copy.reserve(tags_to_copy_.size());
    for (const auto & tag_name : tags_to_copy_)
        tags_to_copy.emplace_back(tag_name, std::string_view{});

    /// We make the list `tags_to_copy` sorted because we'll use the merge algorithm in operator().
    std::sort(tags_to_copy.begin(), tags_to_copy.end());
    tags_to_copy.erase(std::unique(tags_to_copy.begin(), tags_to_copy.end()), tags_to_copy.end());

    num_tags_to_copy = tags_to_copy.size();
}

TimeSeriesTagViews CopyTags::operator()(TimeSeriesTagViews dest_tags, TimeSeriesTagViews src_tags, Arena & arena)
{
    if (num_tags_to_copy == 0)
        return dest_tags;

    /// Extract values of `tags_to_copy` from sorted `src_tags` in a single merge pass.
    size_t num_new_values = 0;
    {
        size_t i = 0;
        size_t j = 0;
        const size_t src_size = src_tags.size();
        while (j < num_tags_to_copy)
        {
            tags_to_copy[j].second = {};
            while (i < src_size && src_tags[i].first < tags_to_copy[j].first)
                ++i;
            if (i < src_size && src_tags[i].first == tags_to_copy[j].first)
            {
                if (!src_tags[i].second.empty())
                {
                    tags_to_copy[j].second = src_tags[i].second;
                    ++num_new_values;
                }
                ++i;
            }
            ++j;
        }
    }

    auto merge_into = [&](TimeSeriesTagView * buf) -> size_t
    {
        size_t out = 0;
        size_t i = 0;
        size_t j = 0;
        const size_t num_dest_tags = dest_tags.size();
        while (i < num_dest_tags && j < num_tags_to_copy)
        {
            const auto & [dest_tag, dest_value] = dest_tags[i];
            const auto & [tag_to_copy, new_value] = tags_to_copy[j];
            int cmp = dest_tag.compare(tag_to_copy);
            if (cmp < 0)
            {
                buf[out++] = {dest_tag, dest_value};
                ++i;
            }
            else
            {
                if (!new_value.empty())
                    buf[out++] = {tag_to_copy, new_value};
                if (cmp == 0)
                    ++i;
                ++j;
            }
        }
        while (i < num_dest_tags)
            buf[out++] = dest_tags[i++];
        while (j < num_tags_to_copy)
        {
            const auto & [tag_to_copy, new_value] = tags_to_copy[j++];
            if (!new_value.empty())
                buf[out++] = {tag_to_copy, new_value};
        }
        return out;
    };

    const size_t max_out = dest_tags.size() + num_new_values;
    if (max_out <= INLINE_TAG_BUFFER_SIZE)
    {
        std::array<TimeSeriesTagView, INLINE_TAG_BUFFER_SIZE> buf;
        size_t out = merge_into(buf.data());
        if (areTimeSeriesTagsEqual({buf.data(), out}, dest_tags))
            return dest_tags;
        return copyTagViewsToArena(buf.data(), out, arena);
    }

    VectorWithMemoryTracking<TimeSeriesTagView> buf(max_out);
    size_t out = merge_into(buf.data());
    if (areTimeSeriesTagsEqual({buf.data(), out}, dest_tags))
        return dest_tags;
    return copyTagViewsToArena(buf.data(), out, arena);
}


JoinTags::JoinTags(const String & dest_tag_, const String & separator_, const Strings & src_tags_)
    : dest_tag(dest_tag_), separator(separator_)
{
    src_values.resize(src_tags_.size());
    for (size_t i = 0; i != src_tags_.size(); ++i)
        positions_in_src_tags[src_tags_[i]].push_back(i);
    separators_total_length = src_values.empty() ? 0 : (separator.length() * (src_values.size() - 1));
}

TimeSeriesTagViews JoinTags::operator()(TimeSeriesTagViews old_tags, Arena & arena)
{
    for (auto & src_value : src_values)
        src_value = {};

    size_t dest_length = separators_total_length;

    for (const auto & [tag_name, tag_value] : old_tags)
    {
        auto it = positions_in_src_tags.find(tag_name);
        if (it != positions_in_src_tags.end())
        {
            for (size_t i : it->second)
            {
                src_values[i] = tag_value;
                dest_length += tag_value.length();
            }
        }
    }

    std::string_view dest_value;
    if (!src_values.empty() && dest_length > 0)
    {
        char * buf = arena.alloc(dest_length);
        char * pos = buf;
        if (!src_values[0].empty())
        {
            std::memcpy(pos, src_values[0].data(), src_values[0].size());
            pos += src_values[0].size();
        }
        for (size_t i = 1; i != src_values.size(); ++i)
        {
            if (!separator.empty())
            {
                std::memcpy(pos, separator.data(), separator.size());
                pos += separator.size();
            }
            if (!src_values[i].empty())
            {
                std::memcpy(pos, src_values[i].data(), src_values[i].size());
                pos += src_values[i].size();
            }
        }
        chassert(static_cast<size_t>(pos - buf) == dest_length);
        dest_value = {buf, dest_length};
    }

    return addDestTag(old_tags, dest_tag, dest_value, arena);
}


ReplaceTag::ReplaceTag(const String & dest_tag_, const String & replacement_, const String & src_tag_, const String & regex_)
    : dest_tag(dest_tag_)
    , src_tag(src_tag_)
    , regex(regex_)
{
    if (!regex.ok())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid regular expression {}: {}",
                        quoteString(regex_), regex.error());
    }
    parseReplacementPattern(replacement_);
    submatches.resize(1 + regex.NumberOfCapturingGroups());
}

TimeSeriesTagViews ReplaceTag::operator()(TimeSeriesTagViews old_tags, Arena & arena)
{
    std::string_view src_value;
    if (!src_tag.empty())
    {
        auto it = findTagByName(old_tags, src_tag);
        if (it != old_tags.end() && it->first == src_tag)
            src_value = it->second;
    }

    if (!regex.Match(src_value, 0, src_value.length(), re2::RE2::ANCHOR_BOTH, submatches.data(), static_cast<int>(submatches.size())))
        return old_tags;

    size_t dest_length = 0;
    for (const auto & fragment : replacement_fragments)
    {
        if (!fragment.text.empty())
            dest_length += fragment.text.size();
        else
            dest_length += submatches.at(fragment.capturing_group).size();
    }

    std::string_view dest_value;
    if (dest_length > 0)
    {
        char * buf = arena.alloc(dest_length);
        char * pos = buf;
        for (const auto & fragment : replacement_fragments)
        {
            std::string_view part = !fragment.text.empty() ? std::string_view{fragment.text} : submatches.at(fragment.capturing_group);
            if (!part.empty())
            {
                std::memcpy(pos, part.data(), part.size());
                pos += part.size();
            }
        }
        chassert(static_cast<size_t>(pos - buf) == dest_length);
        dest_value = {buf, dest_length};
    }

    return addDestTag(old_tags, dest_tag, dest_value, arena);
}

void ReplaceTag::parseReplacementPattern(std::string_view replacement_)
{
    for (size_t pos = 0; pos != replacement_.length();)
    {
        if (replacement_[pos] != '$')
        {
            addTextFragment(replacement_[pos]);
            ++pos;
            continue;
        }

        if ((pos + 1 < replacement_.length()) && (replacement_[pos + 1] == '$'))
        {
            addTextFragment('$');
            pos += 2;
            continue;
        }

        bool brace = (pos + 1 < replacement_.length()) && (replacement_[pos + 1] == '{');
        size_t name_start = pos + 1 + (brace ? 1 : 0);
        size_t name_end = name_start;
        while ((name_end < replacement_.length())
               && (std::isalnum(static_cast<unsigned char>(replacement_[name_end])) || replacement_[name_end] == '_'))
            ++name_end;

        /// `$` with no name, or `${...` without a closing `}` — treat the `$` as literal.
        if ((name_end == name_start) || (brace && (name_end >= replacement_.length() || replacement_[name_end] != '}')))
        {
            addTextFragment('$');
            ++pos;
            continue;
        }

        addCapturingGroupFragment(replacement_.substr(name_start, name_end - name_start));
        pos = name_end + (brace ? 1 : 0);
    }
}

void ReplaceTag::addTextFragment(std::string_view text)
{
    if (text.empty())
        return;
    if (replacement_fragments.empty() || replacement_fragments.back().text.empty())
        replacement_fragments.emplace_back(ReplacementFragment{.text = String{text}});
    else
        replacement_fragments.back().text += text;
}

void ReplaceTag::addTextFragment(char c)
{
    addTextFragment(std::string_view{&c, 1});
}

void ReplaceTag::addCapturingGroupFragment(std::string_view name)
{
    chassert(!name.empty());

    /// At most 9 digits: longer all-digit names fall through to a named-group lookup.
    bool numeric = (name.size() <= 9)
        && std::all_of(name.begin(), name.end(), [](char c) { return std::isdigit(static_cast<unsigned char>(c)); });

    /// A multi-digit name with a leading zero (e.g. "01") is treated as a named-group reference,
    /// and not a numeric one.
    if (numeric && (name.size() > 1) && (name.front() == '0'))
        numeric = false;

    if (numeric)
    {
        addCapturingGroupFragment(parseFromString<int>(name));
        return;
    }

    const auto & groups = regex.NamedCapturingGroups();
    auto it = groups.find(String{name});
    if (it != groups.end())
        addCapturingGroupFragment(it->second);
}

void ReplaceTag::addCapturingGroupFragment(int capturing_group)
{
    if (capturing_group <= regex.NumberOfCapturingGroups())
        replacement_fragments.emplace_back().capturing_group = capturing_group;
}

}
