#include <Server/OTAP/createOTAPServer.h>

#if USE_GRPC

#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/QueryScope.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Poco/FileStream.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/StreamCopier.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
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
#include <condition_variable>
#include <memory>
#include <mutex>


namespace ProfileEvents
{
    extern const Event OTAPReceivedBatches;
    extern const Event OTAPDroppedExemplars;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool async_insert;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsBool wait_for_async_insert;
    extern const SettingsSeconds wait_for_async_insert_timeout;
}

namespace ErrorCodes
{
    extern const int ASYNC_INSERT_FLUSH_TIMEOUT;
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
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
        if (code == ErrorCodes::ASYNC_INSERT_FLUSH_TIMEOUT)
            return proto::UNAVAILABLE;
        return proto::UNAVAILABLE;
    }

    ASTPtr makeInsertAST(const StorageID & storage_id, const Block & block)
    {
        auto insert_query = make_intrusive<ASTInsertQuery>();
        insert_query->table_id = storage_id;
        insert_query->format = "Native";

        auto columns_ast = make_intrusive<ASTExpressionList>();
        for (const auto & name : block.getNames())
            columns_ast->children.emplace_back(make_intrusive<ASTIdentifier>(name));
        insert_query->columns = columns_ast;
        return insert_query;
    }

#if USE_ARROW
    class OTAPMetricsStreamReactor final : public grpc::ServerBidiReactor<proto::BatchArrowRecords, proto::BatchStatus>
    {
    public:
        static constexpr size_t MAX_IN_FLIGHT = 64;

        struct ReactorControl
        {
            std::mutex mu;
            std::condition_variable ops_cv;
            OTAPMetricsStreamReactor * reactor = nullptr;
            DequeWithMemoryTracking<proto::BatchStatus> write_queue;
            size_t in_flight = 0;
            size_t active_ops = 0;
            bool write_in_progress = false;
            bool reads_done = false;
            bool read_paused = false;
            bool cancelled = false;
            bool finished = false;
        };

        OTAPMetricsStreamReactor(
            IServer & server_,
            grpc::CallbackServerContext * context_,
            std::atomic<size_t> & active_streams_,
            LoggerPtr log_)
            : active_streams(active_streams_)
            , log(std::move(log_))
            , ctrl(std::make_shared<ReactorControl>())
        {
            ctrl->reactor = this;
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
                ctrl->finished = true;
                Finish(grpc::Status(grpc_code, e.message()));
            }
            catch (const std::exception & e)
            {
                ctrl->finished = true;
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
                    std::lock_guard lock{ctrl->mu};
                    ctrl->reads_done = true;
                    should_finish = (ctrl->in_flight == 0 && !ctrl->write_in_progress && ctrl->write_queue.empty() && !ctrl->finished);
                    if (should_finish)
                        ctrl->finished = true;
                }
                if (should_finish)
                    Finish(grpc::Status::OK);
                return;
            }

            const Int64 batch_id = incoming_bar.batch_id();
            ProfileEvents::increment(ProfileEvents::OTAPReceivedBatches);

            try
            {
                auto batch_context = Context::createCopy(stream_session->query_context);
                batch_context->setCurrentQueryId("");
                QueryScope query_scope = QueryScope::create(batch_context);
                const auto & settings = batch_context->getSettingsRef();
                auto * queue = batch_context->tryGetAsynchronousInsertQueue();
                const bool use_async_insert = queue
                    && settings[Setting::async_insert]
                    && !AsynchronousInsertQueue::checkInsideTransaction(batch_context);

                auto decoded = decoder->decode(incoming_bar);
                const UInt64 dropped_exemplars = decoded.batch.dropped_exemplars;
                auto metadata = stream_session->storage->getInMemoryMetadataPtr(batch_context, false);

                if (use_async_insert)
                {
                    auto queued_data_tracker = tryCreateMemoryTrackerUnderCurrentQuery(VariableContext::Process);
                    if (queued_data_tracker)
                        queued_data_tracker->setDriftExpected();

                    Block block;
                    {
                        std::optional<MemoryTrackerSwitcher> switcher;
                        if (queued_data_tracker)
                            switcher.emplace(queued_data_tracker.get());
                        block = translator->translateToBlock(decoded.batch, *stream_session->storage, *metadata);
                    }

                    if (!block.rows())
                    {
                        if (dropped_exemplars)
                            ProfileEvents::increment(ProfileEvents::OTAPDroppedExemplars, dropped_exemplars);
                        proto::BatchStatus status;
                        status.set_batch_id(batch_id);
                        status.set_status_code(proto::OK);
                        enqueueStatusWrite(ctrl, std::move(status), /* dec_in_flight = */ false);
                    }
                    else
                    {
                        auto insert_ast = makeInsertAST(stream_session->storage->getStorageID(), block);
                        const bool wait_for_flush = settings[Setting::wait_for_async_insert];
                        auto on_accepted = [dropped_exemplars]()
                        {
                            if (dropped_exemplars)
                                ProfileEvents::increment(ProfileEvents::OTAPDroppedExemplars, dropped_exemplars);
                        };

                        if (wait_for_flush)
                        {
                            {
                                std::lock_guard lock{ctrl->mu};
                                ++ctrl->in_flight;
                            }

                            const auto timeout = saturatedMilliseconds(settings[Setting::wait_for_async_insert_timeout].totalMilliseconds());
                            const auto deadline = std::chrono::steady_clock::now() + timeout;
                            auto on_finish = [ctrl_ref = ctrl, batch_id, deadline, timeout](std::exception_ptr err)
                            {
                                proto::BatchStatus status;
                                status.set_batch_id(batch_id);
                                if (!err)
                                {
                                    if (std::chrono::steady_clock::now() > deadline)
                                    {
                                        status.set_status_code(proto::UNAVAILABLE);
                                        status.set_status_message(
                                            fmt::format("Wait for asynchronous insert timeout ({} ms) exceeded", timeout.count()));
                                    }
                                    else
                                    {
                                        status.set_status_code(proto::OK);
                                    }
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
                                enqueueStatusWrite(ctrl_ref, std::move(status), /* dec_in_flight = */ true);
                            };

                            try
                            {
                                auto push_res = queue->pushQueryWithBlock(
                                    insert_ast,
                                    std::move(block),
                                    batch_context,
                                    std::move(queued_data_tracker),
                                    std::move(on_accepted),
                                    std::move(on_finish));
                                if (push_res.status != AsynchronousInsertQueue::PushResult::OK)
                                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of pushing an OTAP block to the asynchronous insert queue");
                            }
                            catch (...)
                            {
                                {
                                    std::lock_guard lock{ctrl->mu};
                                    if (ctrl->in_flight > 0)
                                        --ctrl->in_flight;
                                }
                                throw;
                            }
                        }
                        else
                        {
                            auto push_res = queue->pushQueryWithBlock(
                                insert_ast,
                                std::move(block),
                                batch_context,
                                std::move(queued_data_tracker),
                                std::move(on_accepted),
                                {});
                            if (push_res.status != AsynchronousInsertQueue::PushResult::OK)
                                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of pushing an OTAP block to the asynchronous insert queue");

                            proto::BatchStatus status;
                            status.set_batch_id(batch_id);
                            status.set_status_code(proto::OK);
                            enqueueStatusWrite(ctrl, std::move(status), /* dec_in_flight = */ false);
                        }
                    }
                }
                else
                {
                    auto block = translator->translateToBlock(decoded.batch, *stream_session->storage, *metadata);
                    if (block.rows())
                    {
                        auto insert_ast = makeInsertAST(stream_session->storage->getStorageID(), block);
                        InterpreterInsertQuery interpreter(
                            insert_ast,
                            batch_context,
                            settings[Setting::insert_allow_materialized_columns],
                            /* no_squash = */ false,
                            /* no_destination = */ false,
                            /* async_insert = */ false);
                        auto io = interpreter.execute();
                        PushingPipelineExecutor executor(io.pipeline);
                        executor.start();
                        executor.push(std::move(block));
                        executor.finish();
                    }
                    if (dropped_exemplars)
                        ProfileEvents::increment(ProfileEvents::OTAPDroppedExemplars, dropped_exemplars);

                    proto::BatchStatus status;
                    status.set_batch_id(batch_id);
                    status.set_status_code(proto::OK);
                    enqueueStatusWrite(ctrl, std::move(status), /* dec_in_flight = */ false);
                }
            }
            catch (const Exception & e)
            {
                proto::BatchStatus status;
                status.set_batch_id(batch_id);
                status.set_status_code(exceptionCodeToOTAPStatus(e.code()));
                status.set_status_message(e.message());
                enqueueStatusWrite(ctrl, std::move(status), /* dec_in_flight = */ false);
            }
            catch (const std::exception & e)
            {
                proto::BatchStatus status;
                status.set_batch_id(batch_id);
                status.set_status_code(proto::INTERNAL);
                status.set_status_message(e.what());
                enqueueStatusWrite(ctrl, std::move(status), /* dec_in_flight = */ false);
            }

            incoming_bar.Clear();
            bool start_next_read = false;
            {
                std::lock_guard lock{ctrl->mu};
                if (!ctrl->reads_done && !ctrl->finished)
                {
                    if (ctrl->in_flight < MAX_IN_FLIGHT)
                        start_next_read = true;
                    else
                        ctrl->read_paused = true;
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
                std::lock_guard lock{ctrl->mu};
                ctrl->write_in_progress = false;
                if (!ctrl->write_queue.empty())
                    ctrl->write_queue.pop_front();

                if (!ok || ctrl->cancelled)
                {
                    ctrl->reads_done = true;
                    ctrl->write_queue.clear();
                    if (!ctrl->finished)
                    {
                        ctrl->finished = true;
                        should_finish = true;
                        finish_status = grpc::Status(grpc::StatusCode::CANCELLED, "OTAP status write failed");
                    }
                }
                else if (!ctrl->write_queue.empty())
                {
                    ctrl->write_in_progress = true;
                    msg_to_write = &ctrl->write_queue.front();
                }
                else if (ctrl->reads_done && ctrl->in_flight == 0 && !ctrl->finished)
                {
                    ctrl->finished = true;
                    should_finish = true;
                }
            }

            if (msg_to_write)
                StartWrite(msg_to_write);
            else if (should_finish)
                Finish(finish_status);
        }

        void OnCancel() override
        {
            bool should_finish = false;
            {
                std::lock_guard lock{ctrl->mu};
                ctrl->cancelled = true;
                ctrl->reads_done = true;
                ctrl->write_queue.clear();
                if (!ctrl->write_in_progress && !ctrl->finished)
                {
                    ctrl->finished = true;
                    should_finish = true;
                }
            }
            if (should_finish)
                Finish(grpc::Status::CANCELLED);
        }

        void OnDone() override
        {
            {
                std::unique_lock lock{ctrl->mu};
                ctrl->reactor = nullptr;
                ctrl->finished = true;
                ctrl->ops_cv.wait(lock, [this] { return ctrl->active_ops == 0; });
            }
            --active_streams;
            delete this;
        }

    private:
        static void enqueueStatusWrite(const std::shared_ptr<ReactorControl> & ctrl_ref, proto::BatchStatus && status, bool dec_in_flight)
        {
            OTAPMetricsStreamReactor * target = nullptr;
            const proto::BatchStatus * msg_to_write = nullptr;
            bool resume_read = false;
            {
                std::lock_guard lock{ctrl_ref->mu};
                if (dec_in_flight && ctrl_ref->in_flight > 0)
                    --ctrl_ref->in_flight;

                target = ctrl_ref->reactor;
                if (!target || ctrl_ref->finished || ctrl_ref->cancelled)
                    return;

                if (ctrl_ref->read_paused && !ctrl_ref->reads_done && ctrl_ref->in_flight < MAX_IN_FLIGHT)
                {
                    ctrl_ref->read_paused = false;
                    resume_read = true;
                }
                ctrl_ref->write_queue.push_back(std::move(status));
                if (!ctrl_ref->write_in_progress)
                {
                    ctrl_ref->write_in_progress = true;
                    msg_to_write = &ctrl_ref->write_queue.front();
                }
                if (msg_to_write || resume_read)
                    ++ctrl_ref->active_ops;
            }
            if (msg_to_write)
                target->StartWrite(msg_to_write);
            if (resume_read)
                target->StartRead(&target->incoming_bar);
            if (msg_to_write || resume_read)
            {
                std::lock_guard lock{ctrl_ref->mu};
                if (--ctrl_ref->active_ops == 0)
                    ctrl_ref->ops_cv.notify_all();
            }
        }

        std::atomic<size_t> & active_streams;
        LoggerPtr log;
        std::shared_ptr<ReactorControl> ctrl;
        std::optional<OTAPStreamSession> stream_session;
        std::optional<OTAPArrowIPCStream> decoder;
        std::optional<OTelToTimeSeriesTranslator> translator;
        proto::BatchArrowRecords incoming_bar;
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
        [[nodiscard]] size_t currentThreads() const override { return active_streams.load(); }

    private:
        IServer & server;
        Poco::Net::SocketAddress address_to_listen;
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
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "OTAP server requires Arrow support");
#endif
}

}

#endif
