#include <Server/OTAP/createOTAPServer.h>

#if USE_GRPC

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

std::unique_ptr<IGRPCServer> createOTAPServer(IServer &, const Poco::Net::SocketAddress &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "OTAP server backend is not enabled in this build");
}

}

#endif
