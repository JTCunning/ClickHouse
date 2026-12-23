// Copyright 2015 gRPC authors.
// Licensed under the Apache License, Version 2.0.

#include "src/core/lib/compression/message_compress.h"

#include <grpc/slice_buffer.h>
#include <grpc/support/alloc.h>
#include <grpc/support/port_platform.h>
#include <string.h>
#include <zconf.h>
#include <zlib.h>
#include <zstd.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>

#include "src/core/lib/slice/slice.h"
#include "src/core/util/grpc_check.h"
#include "src/core/util/status_helper.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

#define OUTPUT_BLOCK_SIZE 1024

namespace grpc_core {
namespace {

absl::StatusOr<SliceBuffer> ZlibBody(z_stream* zs, const SliceBuffer& input,
                                     int (*flate)(z_stream* zs, int flush),
                                     std::optional<uint32_t> max_output_size) {
  int r = Z_STREAM_END;
  int flush;
  size_t i;
  uint32_t remaining_output_size = max_output_size.value_or(UINT32_MAX);
  SliceBuffer output_sb;
  const uInt uint_max = ~uInt{0};
  auto outbuf = MutableSlice::CreateUninitialized(
      std::min<uint32_t>(remaining_output_size, OUTPUT_BLOCK_SIZE));

  GRPC_CHECK(outbuf.length() <= uint_max);
  zs->avail_out = static_cast<uInt>(outbuf.length());
  zs->next_out = const_cast<uint8_t*>(outbuf.begin());
  flush = Z_NO_FLUSH;
  for (i = 0; i < input.Count(); i++) {
    if (i == input.Count() - 1) {
      flush = Z_FINISH;
    }
    GRPC_CHECK(input[i].length() <= uint_max);
    zs->avail_in = static_cast<uInt>(input[i].length());
    zs->next_in = const_cast<uint8_t*>(input[i].begin());
    do {
      if (zs->avail_out == 0) {
        if (max_output_size.has_value() && remaining_output_size == 0) {
          VLOG(2) << "zlib: max provided output size exceeded";
          return absl::ResourceExhaustedError(
              "Decompressed message larger than max");
        }
        output_sb.AppendIndexed(Slice(std::move(outbuf)));
        outbuf = MutableSlice::CreateUninitialized(
            std::min<uint32_t>(remaining_output_size, OUTPUT_BLOCK_SIZE));
        if (max_output_size.has_value()) {
          remaining_output_size -= outbuf.length();
        }
        GRPC_CHECK(outbuf.length() <= uint_max);
        zs->avail_out = static_cast<uInt>(outbuf.length());
        zs->next_out = const_cast<uint8_t*>(outbuf.begin());
      }
      r = flate(zs, flush);
      if (r < 0 && r != Z_BUF_ERROR) {
        VLOG(2) << "zlib error (" << r << ")";
        return absl::InternalError("Decompression failed due to zlib error");
      }
    } while (zs->avail_out == 0);
    if (zs->avail_in) {
      VLOG(2) << "zlib: not all input consumed";
      return absl::InternalError(
          "Decompression failed due to not all input consumed");
    }
  }
  if (r != Z_STREAM_END) {
    VLOG(2) << "zlib: Data error";
    return absl::InternalError("Decompression failed due to data error");
  }

  grpc_slice slice = outbuf.TakeCSlice();
  if (slice.refcount) {
    slice.data.refcounted.length -= zs->avail_out;
  } else {
    slice.data.inlined.length -= zs->avail_out;
  }
  output_sb.AppendIndexed(Slice(slice));
  return output_sb;
}

void* ZallocGpr(void* /*opaque*/, unsigned int items, unsigned int size) {
  return gpr_malloc(items * size);
}

void ZFreeGpr(void* /*opaque*/, void* address) { gpr_free(address); }

std::optional<SliceBuffer> ZlibCompress(const SliceBuffer& input, int gzip) {
  z_stream zs;
  absl::StatusOr<SliceBuffer> compression_result;
  memset(&zs, 0, sizeof(zs));
  zs.zalloc = ZallocGpr;
  zs.zfree = ZFreeGpr;
  bool r = deflateInit2(&zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED,
                        15 | (gzip ? 16 : 0), 8, Z_DEFAULT_STRATEGY);
  GRPC_CHECK(r == Z_OK);
  compression_result = ZlibBody(&zs, input, deflate, input.Length());
  deflateEnd(&zs);
  if (compression_result.ok() &&
      compression_result->Length() < input.Length()) {
    return std::move(*compression_result);
  }
  return std::nullopt;
}

absl::StatusOr<SliceBuffer> ZlibDecompress(
    const SliceBuffer& input, int gzip,
    std::optional<uint32_t> max_output_size) {
  z_stream zs;
  absl::StatusOr<SliceBuffer> decompression_result;
  memset(&zs, 0, sizeof(zs));
  zs.zalloc = ZallocGpr;
  zs.zfree = ZFreeGpr;
  bool r = inflateInit2(&zs, 15 | (gzip ? 16 : 0));
  GRPC_CHECK(r == Z_OK);
  decompression_result = ZlibBody(&zs, input, inflate, max_output_size);
  inflateEnd(&zs);
  return decompression_result;
}

std::optional<SliceBuffer> ZstdCompress(const SliceBuffer& input) {
  const size_t total_in = input.Length();
  if (total_in == 0) {
    return std::nullopt;
  }

  std::string flat;
  flat.resize(total_in);
  size_t pos = 0;
  for (size_t i = 0; i < input.Count(); ++i) {
    const size_t len = input[i].length();
    if (len > 0) {
      memcpy(flat.data() + pos, input[i].begin(), len);
      pos += len;
    }
  }

  const size_t bound = ZSTD_compressBound(total_in);
  auto outbuf = MutableSlice::CreateUninitialized(bound);
  const size_t written = ZSTD_compress(outbuf.begin(), bound, flat.data(), total_in, 3);
  if (ZSTD_isError(written) || written >= total_in) {
    return std::nullopt;
  }

  grpc_slice slice = outbuf.TakeCSlice();
  if (slice.refcount) {
    slice.data.refcounted.length = written;
  } else {
    slice.data.inlined.length = static_cast<uint8_t>(written);
  }
  SliceBuffer output_sb;
  output_sb.AppendIndexed(Slice(slice));
  return output_sb;
}

absl::StatusOr<SliceBuffer> ZstdDecompress(
    const SliceBuffer& input, std::optional<uint32_t> max_output_size) {
  if (input.Length() == 0) {
    return SliceBuffer();
  }

  ZSTD_DStream* dstream = ZSTD_createDStream();
  if (dstream == nullptr) {
    return absl::InternalError("Failed to allocate ZSTD_DStream");
  }
  const size_t init_res = ZSTD_initDStream(dstream);
  if (ZSTD_isError(init_res)) {
    ZSTD_freeDStream(dstream);
    return absl::InternalError("Failed to initialize ZSTD_DStream");
  }

  const size_t chunk_size = std::max<size_t>(ZSTD_DStreamOutSize(), 16384);
  size_t total_out = 0;
  SliceBuffer output_sb;
  size_t last_ret = 0;

  for (size_t i = 0; i < input.Count(); ++i) {
    ZSTD_inBuffer zin{input[i].begin(), input[i].length(), 0};
    while (zin.pos < zin.size) {
      size_t alloc_size = chunk_size;
      if (max_output_size.has_value()) {
        if (total_out >= *max_output_size) {
          ZSTD_freeDStream(dstream);
          return absl::ResourceExhaustedError("Decompressed zstd message larger than max");
        }
        alloc_size = std::min<size_t>(alloc_size, *max_output_size - total_out);
      }
      auto outbuf = MutableSlice::CreateUninitialized(alloc_size);
      ZSTD_outBuffer zout{outbuf.begin(), outbuf.length(), 0};
      last_ret = ZSTD_decompressStream(dstream, &zout, &zin);
      if (ZSTD_isError(last_ret)) {
        const char* err_name = ZSTD_getErrorName(last_ret);
        ZSTD_freeDStream(dstream);
        return absl::InternalError(std::string("ZSTD decompression failed: ") + err_name);
      }
      total_out += zout.pos;
      if (zout.pos > 0) {
        grpc_slice slice = outbuf.TakeCSlice();
        if (slice.refcount) {
          slice.data.refcounted.length = zout.pos;
        } else {
          slice.data.inlined.length = static_cast<uint8_t>(zout.pos);
        }
        output_sb.AppendIndexed(Slice(slice));
      }
    }
  }

  ZSTD_freeDStream(dstream);
  if (last_ret != 0) {
    return absl::InternalError("Truncated ZSTD frame in gRPC message");
  }
  return output_sb;
}

}  // namespace

std::optional<SliceBuffer> MessageCompress(grpc_compression_algorithm algorithm,
                                           const SliceBuffer& input) {
  switch (algorithm) {
    case GRPC_COMPRESS_NONE:
      return std::nullopt;
    case GRPC_COMPRESS_DEFLATE:
      return ZlibCompress(input, 0);
    case GRPC_COMPRESS_GZIP:
      return ZlibCompress(input, 1);
    case GRPC_COMPRESS_ZSTD:
      return ZstdCompress(input);
    case GRPC_COMPRESS_ALGORITHMS_COUNT:
      break;
  }
  LOG(ERROR) << "invalid compression algorithm " << algorithm;
  return std::nullopt;
}

absl::StatusOr<SliceBuffer> MessageDecompress(
    grpc_compression_algorithm algorithm, const SliceBuffer& input,
    std::optional<uint32_t> max_output_size) {
  switch (algorithm) {
    case GRPC_COMPRESS_NONE: {
      SliceBuffer output;
      output.Append(input);
      return output;
    }
    case GRPC_COMPRESS_DEFLATE:
      return ZlibDecompress(input, 0, max_output_size);
    case GRPC_COMPRESS_GZIP:
      return ZlibDecompress(input, 1, max_output_size);
    case GRPC_COMPRESS_ZSTD:
      return ZstdDecompress(input, max_output_size);
    case GRPC_COMPRESS_ALGORITHMS_COUNT:
      break;
  }
  LOG(ERROR) << "invalid compression algorithm " << algorithm;
  return absl::InternalError("Invalid compression algorithm");
}

}  // namespace grpc_core

int grpc_msg_compress(grpc_compression_algorithm algorithm,
                      grpc_slice_buffer* input, grpc_slice_buffer* output) {
  int retval = 1;
  grpc_core::SliceBuffer input_sb;
  grpc_slice_buffer_swap(input, input_sb.c_slice_buffer());
  std::optional<grpc_core::SliceBuffer> output_sb =
      grpc_core::MessageCompress(algorithm, input_sb);
  if (!output_sb.has_value()) {
    output_sb.emplace();
    output_sb->Append(input_sb);
    retval = 0;
  }
  grpc_slice_buffer_swap(input, input_sb.c_slice_buffer());
  grpc_slice_buffer_swap(output, output_sb->c_slice_buffer());
  return retval;
}

int grpc_msg_decompress(grpc_compression_algorithm algorithm,
                        grpc_slice_buffer* input, grpc_slice_buffer* output) {
  grpc_core::SliceBuffer input_sb;
  grpc_slice_buffer_swap(input, input_sb.c_slice_buffer());

  absl::StatusOr<grpc_core::SliceBuffer> output_sb =
      grpc_core::MessageDecompress(algorithm, input_sb, std::nullopt);
  if (!output_sb.ok()) {
    return 0;
  }
  grpc_slice_buffer_swap(input, input_sb.c_slice_buffer());
  grpc_slice_buffer_swap(output, output_sb->c_slice_buffer());
  return 1;
}
