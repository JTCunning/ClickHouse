#include <Core/TimeSeries/getTimeSeriesTagsSamplingKey.h>

#include <city.h>


namespace DB
{

namespace
{
    template <typename TagsRange>
    UInt64 getTimeSeriesTagsSamplingKeyImpl(const TagsRange & tags)
    {
        UInt64 hash = 0;
        for (const auto & [tag_name, tag_value] : tags)
        {
            hash = CityHash_v1_0_2::CityHash64WithSeed(tag_name.data(), tag_name.length(), hash);
            hash = CityHash_v1_0_2::CityHash64WithSeed(tag_value.data(), tag_value.length(), hash);
        }
        return hash;
    }
}

UInt64 getTimeSeriesTagsSamplingKey(const TimeSeriesTagNamesAndValues & tags)
{
    return getTimeSeriesTagsSamplingKeyImpl(tags);
}

UInt64 getTimeSeriesTagsSamplingKey(TimeSeriesTagNameAndValueViews tags)
{
    return getTimeSeriesTagsSamplingKeyImpl(tags);
}

}
