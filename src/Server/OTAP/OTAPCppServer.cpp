#include <Server/OTAP/createOTAPServer.h>

#if USE_GRPC

#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Poco/FileStream.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/StreamCopier.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Server/IServer.h>
#include <Server/OTAP/OTAPArrowIPCStream.h>
#include <Server/OTAP/OTAPAuthAndRouting.h>
#include <Storages/TimeSeries/OTelToTimeSeriesTranslator.h>
#include <arrow_service.grpc.pb.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <mutex>


namespace ProfileEvents
{
    extern const Event OTAPReceivedBatches;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCORRECT_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NETWORK_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{
    namespace proto = opentelemetry::proto::experimental::arrow::v1;

    String readFileContents(const String & path)
    {
        Poco::FileInputStream ifs(path);
        String buf;
        Poco::StreamCopier::copyToString(ifs, buf);
        return buf;
    }

    Poco::Net::SocketAddress parseGrpcPeerAddress(const grpc::CallbackServerContext & context)
    {
        String peer = context.peer();
        constexpr std::string_view ipv4_prefix = "ipv4:";
        constexpr std::string_view ipv6_prefix = "ipv6:";
        if (peer.starts_with(ipv4_prefix))
        {
            String decoded;
            Poco::URI::decode(peer.substr(ipv4_prefix.size()), decoded);
            return Poco::Net::SocketAddress(Poco::Net::AddressFamily::Family::IPv4, decoded);
        }
        if (peer.starts_with(ipv6_prefix))
        {
            String decoded;
            Poco::URI::decode(peer.substr(ipv6_prefix.size()), decoded);
            return Poco::Net::SocketAddress(Poco::Net::AddressFamily::Family::IPv6, decoded);
        }
        return Poco::Net::SocketAddress("127.0.0.1", 0);
    }

    OTAPHeaderMap extractHeaders(const grpc::CallbackServerContext & context)
    {
        OTAPHeaderMap headers;
        for (const auto & [k, v] : context.client_metadata())
            headers.emplace(Poco::toLower(String(k.data(), k.size())), String(v.data(), v.size()));
        return headers;
    }

    proto::StatusCode exceptionCodeToOTAPStatus(int code)
    {
        if (code == ErrorCodes::BAD_ARGUMENTS || code == ErrorCodes::INCORRECT_DATA || code == ErrorCodes::ILLEGAL_TIME_SERIES_TAGS)
            return proto::INVALID_ARGUMENT;
        if (code == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            return proto::RESOURCE_EXHAUSTED;
        if (code == ErrorCodes::AUTHENTICATION_FAILED)
            return proto::UNAUTHENTICATED;
        return proto::UNAVAILABLE;
    }

#if USE_ARROW
    class OTAPMetricsStreamReactor final : public grpc::ServerBidiReactor<proto::BatchArrowRecords, proto::BatchStatus>
    {
    public:
        static constexpr size_t MAX_IN_FLIGHT = 64;

        OTAPMetricsStreamReactor(
            IServer & server_,
            grpc::CallbackServerContext * context_,
            std::atomic<size_t> & active_streams_,
            LoggerPtr log_)
            : active_streams(active_streams_)
            , log(std::move(log_))
        {
            ++active_streams;
            try
            {
                const auto headers = extractHeaders(*context_);
                const auto peer = parseGrpcPeerAddress(*context_);
                stream_session.emplace(openOTAPStreamSession(server_, headers, peer));
                const size_t max_mem = server_.config().getUInt64("otap.max_stream_memory_bytes", 128ULL << 20);
                decoder.emplace(max_mem);
                translator.emplace(stream_session->translator_config);
                StartRead(&incoming_bar);
            }
            catch (const Exception & e)
            {
                const auto grpc_code = (e.code() == ErrorCodes::AUTHENTICATION_FAILED)
                    ? grpc::StatusCode::UNAUTHENTICATED
                    : grpc::StatusCode::INVALID_ARGUMENT;
                Finish(grpc::Status(grpc_code, e.message()));
            }
            catch (const std::exception & e)
            {
                Finish(grpc::Status(grpc::StatusCode::INTERNAL, e.what()));
            }
        }

        void OnReadDone(bool ok) override
        {
            DB::setThreadName(ThreadName::OTAP_SERVER);
            ThreadStatus thread_status;

            if (!ok)
            {
                bool should_finish = false;
                {
                    std::lock_guard lock{mu};
                    reads_done = true;
                    should_finish = (in_flight == 0 && !write_in_progress && write_queue.empty() && !finished);
                    if (should_finish)
                        finished = true;
                }
                if (should_finish)
                    Finish(grpc::Status::OK);
                return;
            }

            const Int64 batch_id = incoming_bar.batch_id();
            ProfileEvents::increment(ProfileEvents::OTAPReceivedBatches);

            try
            {
                auto decoded = decoder->decode(incoming_bar);
                auto acc_batch = translator->translate(decoded.batch, *stream_session->accumulator);

                {
                    std::lock_guard lock{mu};
                    ++in_flight;
                }

                stream_session->accumulator->enqueueBatch(
                    std::move(acc_batch),
                    stream_session->query_context,
                    [this, batch_id](std::exception_ptr err)
                    {
                        proto::BatchStatus status;
                        status.set_batch_id(batch_id);
                        if (!err)
                        {
                            status.set_status_code(proto::OK);
                        }
                        else
                        {
                            try
                            {
                                std::rethrow_exception(err);
                            }
                            catch (const Exception & e)
                            {
                                status.set_status_code(exceptionCodeToOTAPStatus(e.code()));
                                status.set_status_message(e.message());
                            }
                            catch (const std::exception & e)
                            {
                                status.set_status_code(proto::INTERNAL);
                                status.set_status_message(e.what());
                            }
                        }
                        enqueueStatusWrite(std::move(status), /* dec_in_flight = */ true);
                    });
            }
            catch (const Exception & e)
            {
                proto::BatchStatus status;
                status.set_batch_id(batch_id);
                status.set_status_code(exceptionCodeToOTAPStatus(e.code()));
                status.set_status_message(e.message());
                enqueueStatusWrite(std::move(status), /* dec_in_flight = */ false);
            }
            catch (const std::exception & e)
            {
                proto::BatchStatus status;
                status.set_batch_id(batch_id);
                status.set_status_code(proto::INTERNAL);
                status.set_status_message(e.what());
                enqueueStatusWrite(std::move(status), /* dec_in_flight = */ false);
            }

            incoming_bar.Clear();
            bool start_next_read = false;
            {
                std::lock_guard lock{mu};
                if (!reads_done && !finished)
                {
                    if (in_flight < MAX_IN_FLIGHT)
                        start_next_read = true;
                    else
                        read_paused = true;
                }
            }
            if (start_next_read)
                StartRead(&incoming_bar);
        }

        void OnWriteDone(bool ok) override
        {
            const proto::BatchStatus * msg_to_write = nullptr;
            bool should_finish = false;
            grpc::Status finish_status = grpc::Status::OK;
            {
                std::lock_guard lock{mu};
                write_in_progress = false;
                if (!write_queue.empty())
                    write_queue.pop_front();

                if (!ok)
                {
                    reads_done = true;
                    write_queue.clear();
                    if (in_flight == 0 && !finished)
                    {
                        finished = true;
                        should_finish = true;
                        finish_status = grpc::Status(grpc::StatusCode::CANCELLED, "OTAP status write failed");
                    }
                }
                else if (!write_queue.empty())
                {
                    write_in_progress = true;
                    msg_to_write = &write_queue.front();
                }
                else if (reads_done && in_flight == 0 && !finished)
                {
                    finished = true;
                    should_finish = true;
                }
            }

            if (msg_to_write)
                StartWrite(msg_to_write);
            else if (should_finish)
                Finish(finish_status);
        }

        void OnDone() override
        {
            --active_streams;
            delete this;
        }

    private:
        void enqueueStatusWrite(proto::BatchStatus && status, bool dec_in_flight)
        {
            const proto::BatchStatus * msg_to_write = nullptr;
            bool resume_read = false;
            {
                std::lock_guard lock{mu};
                if (dec_in_flight && in_flight > 0)
                    --in_flight;
                if (read_paused && !reads_done && !finished && in_flight < MAX_IN_FLIGHT)
                {
                    read_paused = false;
                    resume_read = true;
                }
                if (!finished)
                {
                    write_queue.push_back(std::move(status));
                    if (!write_in_progress)
                    {
                        write_in_progress = true;
                        msg_to_write = &write_queue.front();
                    }
                }
            }
            if (msg_to_write)
                StartWrite(msg_to_write);
            if (resume_read)
                StartRead(&incoming_bar);
        }

        std::atomic<size_t> & active_streams;
        LoggerPtr log;
        std::optional<OTAPStreamSession> stream_session;
        std::optional<OTAPArrowIPCStream> decoder;
        std::optional<OTelToTimeSeriesTranslator> translator;
        proto::BatchArrowRecords incoming_bar;

        std::mutex mu;
        DequeWithMemoryTracking<proto::BatchStatus> write_queue;
        size_t in_flight = 0;
        bool write_in_progress = false;
        bool reads_done = false;
        bool read_paused = false;
        bool finished = false;
    };

    class OTAPMetricsCallbackService final : public proto::ArrowMetricsService::CallbackService
    {
    public:
        OTAPMetricsCallbackService(IServer & server_, std::atomic<size_t> & active_streams_, LoggerPtr log_)
            : server(server_)
            , active_streams(active_streams_)
            , log(std::move(log_))
        {
        }

        grpc::ServerBidiReactor<proto::BatchArrowRecords, proto::BatchStatus> *
        ArrowMetrics(grpc::CallbackServerContext * context) override
        {
            return new OTAPMetricsStreamReactor(server, context, active_streams, log);
        }

    private:
        IServer & server;
        std::atomic<size_t> & active_streams;
        LoggerPtr log;
    };

    class OTAPCppServer final : public IGRPCServer
    {
    public:
        OTAPCppServer(IServer & server_, const Poco::Net::SocketAddress & address_to_listen_)
            : server(server_)
            , address_to_listen(address_to_listen_)
            , log(getLogger("OTAPCppServer"))
            , service(server, active_streams, log)
        {
        }

        ~OTAPCppServer() override
        {
            stop();
        }

        void start() override
        {
            std::shared_ptr<grpc::ServerCredentials> credentials;
            if (server.config().getBool("otap.enable_ssl", false))
            {
                grpc::SslServerCredentialsOptions opts;
                grpc::SslServerCredentialsOptions::PemKeyCertPair pair;
                pair.cert_chain = readFileContents(server.config().getString("otap.ssl_cert_file"));
                pair.private_key = readFileContents(server.config().getString("otap.ssl_key_file"));
                opts.pem_key_cert_pairs.emplace_back(std::move(pair));
                if (server.config().getBool("otap.ssl_require_client_auth", false) && server.config().has("otap.ssl_ca_cert_file"))
                {
                    opts.pem_root_certs = readFileContents(server.config().getString("otap.ssl_ca_cert_file"));
                    opts.client_certificate_request = GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY;
                }
                credentials = grpc::SslServerCredentials(opts);
            }
            else
            {
                credentials = grpc::InsecureServerCredentials();
            }

            grpc::ServerBuilder builder;
            int selected_port = 0;
            builder.AddListeningPort(address_to_listen.toString(), credentials, &selected_port);
            builder.RegisterService(&service);
            builder.SetMaxReceiveMessageSize(server.config().getInt("otap.max_receive_message_size", -1));
            builder.SetMaxSendMessageSize(server.config().getInt("otap.max_send_message_size", -1));
            grpc_server = builder.BuildAndStart();
            if (!grpc_server || selected_port == 0)
                throw Exception(ErrorCodes::NETWORK_ERROR, "Failed to start OTAP C++ gRPC server on {}", address_to_listen.toString());
        }

        void stop() override
        {
            if (grpc_server)
            {
                grpc_server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
                grpc_server->Wait();
                grpc_server.reset();
            }
        }

        [[nodiscard]] UInt16 portNumber() const override { return address_to_listen.port(); }
        [[nodiscard]] size_t currentConnections() const override { return active_streams.load(); }
        [[nodiscard]] size_t currentThreads() const override { return 0; }

    private:
        IServer & server;
        const Poco::Net::SocketAddress address_to_listen;
        LoggerPtr log;
        std::atomic<size_t> active_streams{0};
        OTAPMetricsCallbackService service;
        std::unique_ptr<grpc::Server> grpc_server;
    };
#endif
}

std::unique_ptr<IGRPCServer> createOTAPServer(IServer & server, const Poco::Net::SocketAddress & address_to_listen)
{
#if USE_ARROW
    return std::make_unique<OTAPCppServer>(server, address_to_listen);
#else
    UNUSED(server, address_to_listen);
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "OTAP C++ server requires Arrow IPC support");
#endif
}

}

#endif
