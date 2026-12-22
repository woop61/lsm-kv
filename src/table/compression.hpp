#pragma once

// Block compression. Snappy and Zstd are optional dependencies: CMake defines
// KVSTORE_HAVE_SNAPPY / KVSTORE_HAVE_ZSTD when it finds them.
//
// A build without a library can still open a database written with it; it
// throws CorruptionError on the first block it can't decode, naming the
// missing codec, instead of returning garbage.

#include "table/format.hpp"

#include <cstddef>
#include <string>
#include <string_view>

#ifdef KVSTORE_HAVE_SNAPPY
#include <snappy.h>
#endif
#ifdef KVSTORE_HAVE_ZSTD
#include <zstd.h>
#endif

namespace sstable {

inline const char* CompressionName(CompressionType type) {
    switch (type) {
        case CompressionType::kNone: return "none";
        case CompressionType::kSnappy: return "snappy";
        case CompressionType::kZstd: return "zstd";
    }
    return "unknown";
}

// Whether this build can write and read `type`.
inline bool CompressionSupported(CompressionType type) {
    switch (type) {
        case CompressionType::kNone:
            return true;
        case CompressionType::kSnappy:
#ifdef KVSTORE_HAVE_SNAPPY
            return true;
#else
            return false;
#endif
        case CompressionType::kZstd:
#ifdef KVSTORE_HAVE_ZSTD
            return true;
#else
            return false;
#endif
    }
    return false;
}

// Best codec this build has: what Options::compression defaults to.
inline CompressionType DefaultCompression() { return Options::kDefaultCompression; }

// Compresses `input` into `output`. Returns false (output unspecified) if
// the codec is not available in this build.
inline bool Compress(CompressionType type, std::string_view input, int zstd_level, std::string& output) {
    switch (type) {
        case CompressionType::kNone:
            output.assign(input);
            return true;
        case CompressionType::kSnappy:
#ifdef KVSTORE_HAVE_SNAPPY
            output.clear();
            snappy::Compress(input.data(), input.size(), &output);
            return true;
#else
            return false;
#endif
        case CompressionType::kZstd: {
#ifdef KVSTORE_HAVE_ZSTD
            output.resize(ZSTD_compressBound(input.size()));
            const size_t n = ZSTD_compress(output.data(), output.size(), input.data(), input.size(), zstd_level);
            if (ZSTD_isError(n)) return false;
            output.resize(n);
            return true;
#else
            (void)zstd_level;
            return false;
#endif
        }
    }
    return false;
}

// Compress() with a reusable zstd context: a context costs far more to set
// up than compressing a small record, so callers that compress many small
// inputs (the WAL writer) keep one. Other codecs go to Compress().
class Compressor {
public:
    Compressor(CompressionType type, int zstd_level) : type_(type), zstd_level_(zstd_level) {}
    ~Compressor() {
#ifdef KVSTORE_HAVE_ZSTD
        if (cctx_ != nullptr) ZSTD_freeCCtx(cctx_);
#endif
    }
    Compressor(const Compressor&) = delete;
    Compressor& operator=(const Compressor&) = delete;

    [[nodiscard]] CompressionType type() const noexcept { return type_; }

    bool Compress(std::string_view input, std::string& output) {
#ifdef KVSTORE_HAVE_ZSTD
        if (type_ == CompressionType::kZstd) {
            if (cctx_ == nullptr) cctx_ = ZSTD_createCCtx();
            if (cctx_ == nullptr) return false;
            output.resize(ZSTD_compressBound(input.size()));
            const size_t n = ZSTD_compressCCtx(cctx_, output.data(), output.size(), input.data(), input.size(),
                                               zstd_level_);
            if (ZSTD_isError(n)) return false;
            output.resize(n);
            return true;
        }
#endif
        return sstable::Compress(type_, input, zstd_level_, output);
    }

private:
    CompressionType type_;
    int zstd_level_;
#ifdef KVSTORE_HAVE_ZSTD
    ZSTD_CCtx* cctx_ = nullptr;
#endif
};

// Largest uncompressed block a table can hold: one entry with the largest
// value a write accepts (256 MiB, the WAL record limit) plus its key. A
// block header claiming more is corrupt, and is rejected before anything
// that size is allocated.
inline constexpr size_t kMaxUncompressedBlockSize = (size_t{1} << 28) + (size_t{1} << 20);

// Snappy can't expand data more than ~22x (a 3-byte copy op emits at most
// 64 bytes), so a claimed length beyond this is corrupt too.
inline constexpr size_t kMaxSnappyExpansion = 24;

// Decompresses a stored block. Throws CorruptionError for an unknown codec,
// a codec missing from this build, or data that does not decode.
inline std::string Uncompress(CompressionType type, std::string_view input) {
    switch (type) {
        case CompressionType::kNone:
            return std::string(input);
        case CompressionType::kSnappy: {
#ifdef KVSTORE_HAVE_SNAPPY
            size_t length = 0;
            if (!snappy::GetUncompressedLength(input.data(), input.size(), &length) ||
                length > kMaxUncompressedBlockSize || length > input.size() * kMaxSnappyExpansion + 64) {
                throw CorruptionError("corrupt snappy block header");
            }
            std::string out;
            if (!snappy::Uncompress(input.data(), input.size(), &out)) {
                throw CorruptionError("corrupt snappy block");
            }
            return out;
#else
            throw CorruptionError("block is snappy-compressed but this build has no snappy support");
#endif
        }
        case CompressionType::kZstd: {
#ifdef KVSTORE_HAVE_ZSTD
            const unsigned long long size = ZSTD_getFrameContentSize(input.data(), input.size());
            if (size == ZSTD_CONTENTSIZE_ERROR || size == ZSTD_CONTENTSIZE_UNKNOWN ||
                size > kMaxUncompressedBlockSize) {
                throw CorruptionError("corrupt zstd block header");
            }
            std::string out(static_cast<size_t>(size), '\0');
            const size_t n = ZSTD_decompress(out.data(), out.size(), input.data(), input.size());
            if (ZSTD_isError(n) || n != out.size()) {
                throw CorruptionError("corrupt zstd block");
            }
            return out;
#else
            throw CorruptionError("block is zstd-compressed but this build has no zstd support");
#endif
        }
    }
    throw CorruptionError("unknown block compression type " + std::to_string(static_cast<int>(type)));
}

}  // namespace sstable
