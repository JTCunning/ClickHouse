#pragma once

#include <base/types.h>

#include <string_view>


namespace DB
{

/// Decodes an RFC 8949 CBOR payload into a compact JSON string.
String decodeOTAPCborToJSON(std::string_view cbor);

}
