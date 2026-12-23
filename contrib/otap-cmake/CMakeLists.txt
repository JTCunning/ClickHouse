option (ENABLE_OTAP_RUST "Enable embedded Rust OTAP gRPC server" ${ENABLE_LIBRARIES})

if (SANITIZE STREQUAL "memory")
    set (ENABLE_OTAP_RUST OFF)
endif()

if (NOT ENABLE_OTAP_RUST OR NOT TARGET ch_contrib::arrow_ipc_metadata)
    message(STATUS "Not using otap_rust")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_otap FEATURE otap)
target_include_directories(_ch_rust_otap INTERFACE include)
add_library(ch_rust::otap ALIAS _ch_rust_otap)
