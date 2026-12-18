#pragma once

#include "config.h"
#if USE_OPENTELEMETRY_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/TimeSeries/OTLPMetricsTranslation.h>
#include <opentelemetry/proto/collector/metrics/v1/metrics_service.pb.h>
#include <opentelemetry/proto/metrics/v1/metrics.pb.h>

#include <memory>
#include <string_view>


namespace DB
{
class StorageTimeSeries;

/// Translates OTLP `ExportMetricsServiceRequest` payloads into outer blocks and writes them into a `TimeSeries` table.
class OTLPMetricsWriteProtocol : WithMutableContext
{
public:
    struct WriteResult
    {
        size_t accepted_data_points = 0;
        size_t rejected_data_points = 0;
        size_t dropped_exemplars = 0;
        size_t histograms = 0;
        size_t dropped_histograms = 0;
        String partial_error_message;
    };

    OTLPMetricsWriteProtocol(
        StoragePtr time_series_storage_,
        const ContextMutablePtr & context_,
        OTLPTranslationSettings settings_ = {});
    ~OTLPMetricsWriteProtocol();

    /// Parses and accumulates a binary protobuf `ExportMetricsServiceRequest` directly from a contiguous buffer.
    void parseAndAddProtobuf(std::string_view data);

    /// Translates and accumulates one `ResourceMetrics` message.
    void addResourceMetrics(const opentelemetry::proto::metrics::v1::ResourceMetrics & resource_metrics);

    /// Translates and accumulates all `ResourceMetrics` messages of an already-parsed request.
    void addRequest(const opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest & request);

    /// Builds the outer `Block` from all accumulated series and metadata and inserts it into the `TimeSeries` table.
    WriteResult finish();

private:
    struct State;

    std::shared_ptr<StorageTimeSeries> time_series_storage;
    OTLPTranslationSettings settings;
    LoggerPtr log;
    std::unique_ptr<State> state;
};

}

#endif
