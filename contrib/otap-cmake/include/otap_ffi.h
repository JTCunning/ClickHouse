#ifndef CLICKHOUSE_OTAP_FFI_H
#define CLICKHOUSE_OTAP_FFI_H

// NOLINTBEGIN(modernize-deprecated-headers,modernize-use-using,google-objc-function-naming)

#ifdef __cplusplus
#include <cstddef>
#include <cstdint>
extern "C" {
#else
#include <stddef.h>
#include <stdint.h>
#endif

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema
{
    const char * format;
    const char * name;
    const char * metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema ** children;
    struct ArrowSchema * dictionary;
    void (*release)(struct ArrowSchema *);
    void * private_data;
};

struct ArrowArray
{
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void ** buffers;
    struct ArrowArray ** children;
    struct ArrowArray * dictionary;
    void (*release)(struct ArrowArray *);
    void * private_data;
};

#endif

typedef struct ChOtapServer ChOtapServer;
typedef struct ChOtapBatchCompletion ChOtapBatchCompletion;

typedef struct ChOtapHeader
{
    const char * key_ptr;
    size_t key_len;
    const char * val_ptr;
    size_t val_len;
} ChOtapHeader;

typedef struct ChOtapDecodedPayload
{
    int32_t payload_type;
    struct ArrowArray array;
    struct ArrowSchema schema;
    const uint64_t * dict_generations;
    size_t num_columns;
} ChOtapDecodedPayload;

typedef struct ChOtapServerConfig
{
    const char * listen_addr;
    size_t listen_addr_len;
    uint16_t listen_port;
    size_t max_message_size_bytes;
    size_t max_stream_memory_bytes;
    size_t worker_threads;
    const char * tls_cert_file;
    size_t tls_cert_file_len;
    const char * tls_key_file;
    size_t tls_key_file_len;
} ChOtapServerConfig;

typedef int32_t (*ChOtapStreamOpenFn)(
    void * server_ctx,
    const char * peer_addr_ptr,
    size_t peer_addr_len,
    const ChOtapHeader * headers,
    size_t num_headers,
    void ** out_stream_ctx,
    char * err_buf,
    size_t err_buf_len);

typedef void (*ChOtapStreamBatchFn)(
    void * server_ctx,
    void * stream_ctx,
    int64_t batch_id,
    ChOtapDecodedPayload * payloads,
    size_t num_payloads,
    uint64_t dropped_exemplars,
    ChOtapBatchCompletion * completion);

typedef void (*ChOtapStreamCloseFn)(
    void * server_ctx,
    void * stream_ctx);

typedef struct ChOtapCallbacks
{
    ChOtapStreamOpenFn on_stream_open;
    ChOtapStreamBatchFn on_stream_batch;
    ChOtapStreamCloseFn on_stream_close;
} ChOtapCallbacks;

int32_t ch_otap_rust_server_start(
    const ChOtapServerConfig * cfg,
    const ChOtapCallbacks * cbs,
    void * server_ctx,
    ChOtapServer ** out_server,
    char ** out_err);

void ch_otap_rust_server_stop(ChOtapServer * server);

uint16_t ch_otap_rust_server_bound_port(const ChOtapServer * server);

size_t ch_otap_rust_server_active_streams(const ChOtapServer * server);

void ch_otap_rust_complete_batch(
    ChOtapBatchCompletion * completion,
    int32_t status_code,
    const char * msg_ptr,
    size_t msg_len);

void ch_otap_rust_free_string(char * s);

#ifdef __cplusplus
}
#endif

// NOLINTEND(modernize-deprecated-headers,modernize-use-using,google-objc-function-naming)

#endif
