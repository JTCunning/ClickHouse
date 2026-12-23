#pragma once

#include "config.h"

#if USE_GRPC

#include <base/types.h>
#include <Poco/Net/SocketAddress.h>
#include <Server/IGRPCServer.h>

#include <memory>


namespace DB
{

class IServer;

std::unique_ptr<IGRPCServer> createOTAPServer(IServer & server, const Poco::Net::SocketAddress & address_to_listen);

}

#endif
