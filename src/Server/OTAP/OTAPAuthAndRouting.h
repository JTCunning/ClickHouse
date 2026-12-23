#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/Session.h>
#include <Parsers/StorageID.h>
#include <Poco/Net/SocketAddress.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/OTelToTimeSeriesTranslator.h>
#include <Storages/TimeSeries/TimeSeriesSampleAccumulator.h>
#include <base/types.h>

#include <memory>


namespace DB
{

class IServer;

struct OTAPStreamSession
{
    std::shared_ptr<Session> session;
    ContextMutablePtr query_context;
    std::shared_ptr<StorageTimeSeries> storage;
    TimeSeriesSampleAccumulatorPtr accumulator;
    OTelToTimeSeriesConfig translator_config;
};

using OTAPHeaderMap = UnorderedMapWithMemoryTracking<String, String>;

/// Authenticates an OTAP stream from lowercase HTTP/2 metadata headers and resolves its target `TimeSeries` table.
OTAPStreamSession openOTAPStreamSession(
    IServer & server,
    const OTAPHeaderMap & headers,
    const Poco::Net::SocketAddress & client_address);

}
