#include <Server/OTAP/OTAPAuthAndRouting.h>

#include <Access/Common/AccessType.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/SettingsChanges.h>
#include <Core/QualifiedTableName.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Poco/Exception.h>
#include <Poco/String.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Server/IServer.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool async_insert;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_session_user;
}

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
}

namespace
{
    constexpr std::string_view SETTING_HEADER_PREFIX = "x-clickhouse-setting-";

    std::pair<String, String> extractCredentials(const IServer & server, const OTAPHeaderMap & headers)
    {
        if (auto auth_it = headers.find("authorization"); auth_it != headers.end())
        {
            const String & val = auth_it->second;
            const String lower = Poco::toLower(val);
            if (lower.starts_with("basic "))
            {
                String decoded;
                try
                {
                    decoded = base64Decode(val.substr(6), /* url_encoding = */ false, /* no_padding = */ true);
                }
                catch (const Poco::Exception &)
                {
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Cannot decode Base64 credentials in 'authorization' header");
                }
                const auto sep = decoded.find(':');
                if (sep == String::npos)
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Malformed Basic credentials in 'authorization' header");
                return {decoded.substr(0, sep), decoded.substr(sep + 1)};
            }
        }

        if (auto user_it = headers.find("x-clickhouse-user"); user_it != headers.end() && !user_it->second.empty())
        {
            auto key_it = headers.find("x-clickhouse-key");
            return {user_it->second, key_it != headers.end() ? key_it->second : String{}};
        }

        const String default_user = server.context()->getServerSettings()[ServerSetting::default_session_user];
        if (!default_user.empty())
            return {default_user, ""};

        throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Missing OTAP authentication credentials");
    }

    StorageID resolveTimeSeriesTableID(const Poco::Util::AbstractConfiguration & config, const OTAPHeaderMap & headers)
    {
        QualifiedTableName full_name;
        full_name.database = config.getString("otap.database", "");
        full_name.table = config.getString("otap.table", "");

        if (auto db_it = headers.find("x-clickhouse-database"); db_it != headers.end() && !db_it->second.empty())
        {
            if (!full_name.database.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The OTAP database is pinned in configuration and cannot be overridden by header");
            full_name.database = db_it->second;
        }

        if (auto tbl_it = headers.find("x-clickhouse-table"); tbl_it != headers.end() && !tbl_it->second.empty())
        {
            if (!full_name.table.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The OTAP table is pinned in configuration and cannot be overridden by header");
            full_name.table = tbl_it->second;
        }

        if (full_name.table.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "OTAP target TimeSeries table is not set in config (<otap><table>) or 'x-clickhouse-table' header");

        if (full_name.database.empty())
        {
            full_name = QualifiedTableName::parseFromString(full_name.table);
            if (full_name.database.empty())
                full_name.database = "default";
        }

        return StorageID{full_name};
    }
}

OTAPStreamSession openOTAPStreamSession(
    IServer & server,
    const OTAPHeaderMap & headers,
    const Poco::Net::SocketAddress & client_address)
{
    auto [username, password] = extractCredentials(server, headers);

    auto session = std::make_shared<Session>(server.context(), ClientInfo::Interface::GRPC);
    session->authenticate(username, password, client_address);

    auto query_context = session->makeQueryContext(ClientInfo{session->getClientInfo()});

    if (auto role_it = headers.find("x-clickhouse-role"); role_it != headers.end() && !role_it->second.empty())
        query_context->setCurrentRoles({role_it->second});

    if (auto quota_it = headers.find("x-clickhouse-quota"); quota_it != headers.end() && !quota_it->second.empty())
        query_context->getClientInfo().quota_key = quota_it->second;

    SettingsChanges settings_changes;
    for (const auto & [k, v] : headers)
    {
        if (k.starts_with(SETTING_HEADER_PREFIX) && k.size() > SETTING_HEADER_PREFIX.size())
            settings_changes.setSetting(k.substr(SETTING_HEADER_PREFIX.size()), v);
    }
    if (!settings_changes.empty())
    {
        query_context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
        query_context->applySettingsChanges(settings_changes);
    }

    if (query_context->getSettingsRef()[Setting::async_insert])
        AsynchronousInsertQueue::validateSettings(query_context->getSettingsRef(), nullptr);

    if (auto qid_it = headers.find("x-clickhouse-query-id"); qid_it != headers.end())
        query_context->setCurrentQueryId(qid_it->second);
    else
        query_context->setCurrentQueryId("");

    const auto storage_id = resolveTimeSeriesTableID(server.config(), headers);
    query_context->checkAccess(AccessType::INSERT, storage_id);
    auto table = DatabaseCatalog::instance().getTable(storage_id, query_context);
    auto ts_storage = storagePtrToTimeSeries(table);
    checkTimeSeriesVersionIsWritable(*ts_storage);
    ts_storage->checkInsertIsAllowed(query_context);

    return OTAPStreamSession{
        .session = std::move(session),
        .query_context = std::move(query_context),
        .storage = std::move(ts_storage),
        .translator_config = OTelToTimeSeriesConfig::fromConfiguration(server.config(), "otap"),
    };
}

}
