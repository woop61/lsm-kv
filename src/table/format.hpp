#pragma once

// On-disk SSTable format.
//
//   [data block 0][trailer]
//   ...
//   [data block N-1][trailer]
//   [filter block][trailer]        bloom filter over all user keys
//   [index block][trailer]         last internal key of each data block -> BlockHandle
//   [footer]                       fixed kEncodedLength bytes
//
// Block trailer: 1 byte compression type (0 = none, 1 = snappy, 2 = zstd)
// + fixed32 CRC32 of (stored block contents || type byte). The checksum
// covers the bytes as stored, so corruption is caught before decompression.
// Only data blocks are ever compressed; the filter and index are not.
//
// Footer: filter BlockHandle, index BlockHandle (varints, zero-padded to
// 2 * BlockHandle::kMaxEncodedLength), fixed32 format version, fixed64 magic.
//
// Keys stored in data blocks are encoded internal keys:
//   user_key || fixed64((sequence << 8) | type)
// ordered by user_key ascending, then by (sequence, type) descending, which
// matches InternalKey::operator< used by the memtable.

#include "engine/internal_key.hpp"
#include "engine/coding.hpp"

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

namespace sstable {

// Thrown when on-disk data fails validation (bad magic, checksum mismatch, ...).
class CorruptionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

enum class CompressionType : uint8_t { kNone = 0, kSnappy = 1, kZstd = 2 };

class BlockCache;  // table/block_cache.hpp

struct Options {
    // Target uncompressed size of a data block.
    size_t block_size = 4 * 1024;
    // Number of keys between restart points for delta encoding of keys.
    int block_restart_interval = 16;
    // Bloom filter bits per key; 0 disables the filter.
    int bloom_bits_per_key = 10;
    // Verify block checksums on every read.
    bool verify_checksums = true;
    // fsync the table file (and its directory on flush) before returning.
    bool sync = true;
    // Codec for data blocks written from now on. Reading handles any codec
    // this build supports, whatever this says. A block is stored
    // uncompressed when compression saves less than 1/8 of its size.
    // Defaults to snappy when built with it (see table/compression.hpp).
    CompressionType compression = kDefaultCompression;
    // zstd compression level (1 = fastest .. 22 = smallest).
    int zstd_level = 3;
    // Shared cache of uncompressed data blocks; null disables caching.
    std::shared_ptr<BlockCache> block_cache;

#ifdef KVSTORE_HAVE_SNAPPY
    static constexpr CompressionType kDefaultCompression = CompressionType::kSnappy;
#else
    static constexpr CompressionType kDefaultCompression = CompressionType::kNone;
#endif
};

// ---------------------------------------------------------------------------
// Internal key encoding
// ---------------------------------------------------------------------------

// kMaxSequenceNumber (2^56 - 1) comes from engine/internal_key.hpp.
inline constexpr size_t kInternalKeyTrailerSize = 8;

inline uint64_t PackSequenceAndType(SequenceNumber seq, ValueType type) {
    if (seq > kMaxSequenceNumber) {
        throw std::invalid_argument("sequence number exceeds 56 bits");
    }
    return (seq << 8) | static_cast<uint8_t>(type);
}

inline void AppendInternalKey(std::string& dst, std::string_view user_key,
                              SequenceNumber seq, ValueType type) {
    dst.append(user_key);
    coding::PutFixed64(dst, PackSequenceAndType(seq, type));
}

inline std::string EncodeInternalKey(std::string_view user_key, SequenceNumber seq, ValueType type) {
    std::string result;
    result.reserve(user_key.size() + kInternalKeyTrailerSize);
    AppendInternalKey(result, user_key, seq, type);
    return result;
}

inline std::string EncodeInternalKey(const InternalKey& key) {
    return EncodeInternalKey(key.user_key(), key.sequence_number(), key.type());
}

struct ParsedInternalKey {
    std::string_view user_key;
    SequenceNumber sequence = 0;
    ValueType type = ValueType::kTypeValue;
};

inline ParsedInternalKey ParseInternalKey(std::string_view encoded) {
    if (encoded.size() < kInternalKeyTrailerSize) {
        throw CorruptionError("internal key too short");
    }
    const size_t n = encoded.size() - kInternalKeyTrailerSize;
    const uint64_t packed = coding::DecodeFixed64(encoded.data() + n);
    const auto raw_type = static_cast<uint8_t>(packed & 0xFF);
    if (raw_type > static_cast<uint8_t>(ValueType::kTypeValue)) {
        throw CorruptionError("unknown value type in internal key");
    }
    return ParsedInternalKey{encoded.substr(0, n), packed >> 8, static_cast<ValueType>(raw_type)};
}

// The user key part of an encoded internal key. A key too short to have a
// trailer (only possible in damaged data) is all user key.
inline std::string_view ExtractUserKey(std::string_view encoded) {
    if (encoded.size() < kInternalKeyTrailerSize) return encoded;
    return encoded.substr(0, encoded.size() - kInternalKeyTrailerSize);
}

// The packed (sequence << 8 | type) trailer, 0 for a key too short to have one.
inline uint64_t ExtractTrailer(std::string_view encoded) {
    if (encoded.size() < kInternalKeyTrailerSize) return 0;
    return coding::DecodeFixed64(encoded.data() + encoded.size() - kInternalKeyTrailerSize);
}

// Three-way comparison of encoded internal keys. Returns <0, 0, >0.
// Total and memory-safe for any bytes, so a damaged block (read with
// checksums off) can at worst yield wrong results, never a bad read.
inline int CompareInternalKeys(std::string_view a, std::string_view b) {
    const int r = ExtractUserKey(a).compare(ExtractUserKey(b));
    if (r != 0) {
        return r;
    }
    const uint64_t a_num = ExtractTrailer(a);
    const uint64_t b_num = ExtractTrailer(b);
    if (a_num > b_num) return -1;  // newer entries first
    if (a_num < b_num) return 1;
    return 0;
}

// ---------------------------------------------------------------------------
// Block handle, trailer, footer
// ---------------------------------------------------------------------------

struct BlockHandle {
    static constexpr size_t kMaxEncodedLength = 10 + 10;

    uint64_t offset = 0;
    uint64_t size = 0;

    void EncodeTo(std::string& dst) const {
        coding::PutVarint64(dst, offset);
        coding::PutVarint64(dst, size);
    }

    static BlockHandle DecodeFrom(std::string_view& input) {
        auto off = coding::GetVarint64(input);
        auto sz = off ? coding::GetVarint64(input) : std::nullopt;
        if (!off || !sz) {
            throw CorruptionError("bad block handle");
        }
        return BlockHandle{*off, *sz};
    }
};

inline constexpr size_t kBlockTrailerSize = 1 + 4;  // type + crc32

inline constexpr uint64_t kTableMagicNumber = 0x4c534d4b56535354ULL;  // "LSMKVSST"
inline constexpr uint32_t kFormatVersion = 1;

struct Footer {
    static constexpr size_t kEncodedLength = 2 * BlockHandle::kMaxEncodedLength + 4 + 8;

    BlockHandle filter_handle;
    BlockHandle index_handle;

    void EncodeTo(std::string& dst) const {
        const size_t start = dst.size();
        filter_handle.EncodeTo(dst);
        index_handle.EncodeTo(dst);
        dst.resize(start + 2 * BlockHandle::kMaxEncodedLength, '\0');
        coding::PutFixed32(dst, kFormatVersion);
        coding::PutFixed64(dst, kTableMagicNumber);
    }

    static Footer DecodeFrom(std::string_view input) {
        if (input.size() != kEncodedLength) {
            throw CorruptionError("footer has wrong size");
        }
        const char* tail = input.data() + 2 * BlockHandle::kMaxEncodedLength;
        if (coding::DecodeFixed64(tail + 4) != kTableMagicNumber) {
            throw CorruptionError("not an sstable (bad magic number)");
        }
        if (coding::DecodeFixed32(tail) != kFormatVersion) {
            throw CorruptionError("unsupported sstable format version");
        }
        std::string_view handles = input.substr(0, 2 * BlockHandle::kMaxEncodedLength);
        Footer footer;
        footer.filter_handle = BlockHandle::DecodeFrom(handles);
        footer.index_handle = BlockHandle::DecodeFrom(handles);
        return footer;
    }
};

} // namespace sstable
