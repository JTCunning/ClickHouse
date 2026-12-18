option(ENABLE_OPENTELEMETRY_PROTOBUFS "Enable OpenTelemetry Protobufs" ${ENABLE_PROTOBUF})

if(NOT ENABLE_OPENTELEMETRY_PROTOBUFS)
  message(STATUS "Not using opentelemetry-proto")
  return()
endif()

set(Protobuf_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/google-protobuf/src")
set(OpenTelemetry_INCLUDE_DIR "${ClickHouse_SOURCE_DIR}/contrib/opentelemetry-proto")

# Protobuf_IMPORT_DIRS specify where the protobuf compiler will look for .proto files.
set(Old_Protobuf_IMPORT_DIRS ${Protobuf_IMPORT_DIRS})
list(APPEND Protobuf_IMPORT_DIRS "${Protobuf_INCLUDE_DIR}" "${OpenTelemetry_INCLUDE_DIR}")

PROTOBUF_GENERATE_CPP(opentelemetry_protobufs_sources opentelemetry_protobufs_headers
    "opentelemetry/proto/common/v1/common.proto"
    "opentelemetry/proto/resource/v1/resource.proto"
    "opentelemetry/proto/metrics/v1/metrics.proto"
    "opentelemetry/proto/collector/metrics/v1/metrics_service.proto"
)

set(Protobuf_IMPORT_DIRS ${Old_Protobuf_IMPORT_DIRS})

# Ignore warnings while compiling protobuf-generated *.pb.h and *.pb.cpp files.
set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -w")

# Disable clang-tidy for protobuf-generated *.pb.h and *.pb.cpp files.
set (CMAKE_CXX_CLANG_TIDY "")

add_library(_opentelemetry_protobufs ${opentelemetry_protobufs_sources} ${opentelemetry_protobufs_headers})
target_include_directories(_opentelemetry_protobufs SYSTEM PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries (_opentelemetry_protobufs PUBLIC ch_contrib::protobuf)

add_library (ch_contrib::opentelemetry_protobufs ALIAS _opentelemetry_protobufs)
