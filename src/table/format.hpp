#pragma once

#include "table/comparator.hpp"

// On-disk SSTable format.
//
// Format version 2 (written by this code):
//
//   [data block 0][trailer]
//   ...
//   [data block N-1][trailer]
//   [index block][trailer]         last internal key of each data block -> BlockHandle
//   [filter block][trailer]        bloom filter over user keys and/or key prefixes
//   [range deletion block][trailer] range tombstones (only if the table has any)
//   [properties block][trailer]    name -> value pairs (see table/meta_block.hpp)
//   [metaindex block][trailer]     block name -> BlockHandle of the blocks above
//   [footer]                       fixed kEncodedLength bytes
//
// Version 1 (still readable) had only [data][filter][index][footer], and
// its footer's first handle pointed at the filter instead of the metaindex.
//
// Version 3 is version 2 with a partitioned index (Options::
// index_partition_size > 0); tables without one are still written as v2,
// so builds that predate partitioning read them. In v3 the index is
// split into partitions written after the data:
//
//   [filter partition 0][trailer]  (only with partitioned filters)
//   [index partition 0][trailer]   same layout as a v2 index block
//   ...
//   [top-level index][trailer]     last internal key of each partition ->
//                                  index partition BlockHandle, followed by
//                                  the filter partition's BlockHandle when
//                                  filters are partitioned
//
// and the footer's index handle points at the top-level index. A filter
// partition is a one-entry block whose value is the filter over the user
// keys (and/or prefixes) of that index partition's data blocks. Only the
// top-level index stays in memory; partitions are read on demand through
// the block cache.
//
// Block trailer: 1 byte compression type (0 = none, 1 = snappy, 2 = zstd)
// + fixed32 CRC32 of (stored block contents || type byte). The checksum
// covers the bytes as stored, so corruption is caught before decompression.
// Only data blocks are ever compressed; the filter and index are not.
//
// Footer: meta BlockHandle (v2: metaindex, v1: filter), index BlockHandle
// (varints, zero-padded to 2 * BlockHandle::kMaxEncodedLength), fixed32
// format version, fixed64 magic.
//
// Keys stored in data blocks are encoded internal keys:
//   user_key || fixed64((sequence << 8) | type)
// ordered by user_key ascending, then by (sequence, type) descending, which
// matches InternalKey::operator< used by the memtable.

#include "engine/internal_key.hpp"
#include "engine/coding.hpp"
#include "table/ribbon_filter.hpp"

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

// Block trailer type of a zstd block compressed with the table's dictionary
// (the "compression.dict" meta block). Not a CompressionType: a table gets
// it from Options::zstd_dict_bytes. Builds older than dictionaries reject
// the block as an unknown compression type instead of misreading it.
inline constexpr uint8_t kBlockTypeZstdWithDictionary = 3;

class BlockCache;       // table/block_cache.hpp
class PrefixExtractor;  // table/prefix_extractor.hpp
class RateLimiter;      // table/rate_limiter.hpp

struct Options {
    // Order of the user keys (see comparator.hpp). The DB sets it from
    // Options::comparator; a table records its name.
    const Comparator* comparator = BytewiseComparator();
    // Target uncompressed size of a data block.
    size_t block_size = 4 * 1024;
    // Number of keys between restart points for delta encoding of keys.
    int block_restart_interval = 16;
    // Give each data block a hash index from user key to restart run, so a
    // point lookup goes to its key's run instead of binary-searching the
    // block, and learns that a block lacks the key without searching it.
    // Costs about one byte per distinct key / data_block_hash_util_ratio.
    // Blocks with more than 253 restart runs go without. Builds that predate
    // it can't read such tables (they report a bad restart count).
    bool data_block_hash_index = false;
    double data_block_hash_util_ratio = 0.75;
    // Bloom filter bits per key; 0 disables the filter.
    int bloom_bits_per_key = 10;
    // Filter written into new tables. kRibbon reaches the false positive
    // rate of a Bloom filter with bloom_bits_per_key bits per key in about
    // 30% less space, for more CPU while the table is built. Tables of
    // either kind are read whatever this says.
    filter::FilterType filter_type = filter::FilterType::kBloom;
    // Split the index into partitions of about this many bytes, with a
    // small top-level index over them (format v3). 0 keeps one index block.
    // A table's index and filter are otherwise held in memory for as long
    // as the table is open: about 1-2% of its size, which adds up with
    // large tables and many open files. Partitions are read on demand
    // through block_cache, so set one (with no cache every lookup reads
    // its partition from disk). Older builds can't open v3 tables.
    size_t index_partition_size = 0;
    // With a partitioned index, also split the filter: one per index
    // partition, read on demand like the partitions. A point lookup then
    // reads one filter partition instead of keeping the whole filter in
    // memory.
    bool partition_filters = true;
    // Verify block checksums on every read.
    bool verify_checksums = true;
    // Iterators that read data blocks from disk one after another (a scan)
    // start reading ahead after the second such block: 8 KiB at first,
    // doubling with each read up to this many bytes, so one read brings in
    // the next several blocks. A seek elsewhere starts over. 0 turns it off.
    // ReadOptions::readahead_size and Options::compaction_readahead_size
    // set a fixed size instead.
    size_t max_auto_readahead_size = 256 * 1024;
    // fsync the table file (and its directory on flush) before returning.
    bool sync = true;
    // Codec for data blocks written from now on. Reading handles any codec
    // this build supports, whatever this says. A block is stored
    // uncompressed when compression saves less than 1/8 of its size.
    // Defaults to snappy when built with it (see table/compression.hpp).
    CompressionType compression = kDefaultCompression;
    // zstd compression level (1 = fastest .. 22 = smallest).
    int zstd_level = 3;
    // With zstd: train a dictionary of up to this many bytes from each new
    // table's first data blocks, store it in the table, and compress every
    // data block with it. Blocks are compressed one at a time, so small
    // values repeat field names, prefixes and formats a single block can't
    // exploit; a dictionary gives every block that shared context (16 KiB
    // is a good start). 0 turns it off. Older builds can't read such
    // tables.
    size_t zstd_dict_bytes = 0;
    // Raw data the dictionary is trained on: the table's first blocks up to
    // this many bytes are held in memory until it is ready. 0 means 10 x
    // zstd_dict_bytes, which compressed as well as 100 x in the benchmarks
    // (docs/BENCHMARKS.md) and keeps training nearly free.
    size_t zstd_max_train_bytes = 0;
    // Shared cache of uncompressed data blocks; null disables caching.
    std::shared_ptr<BlockCache> block_cache;
    // When set, the bloom filter also holds the prefix of every key in the
    // extractor's domain, so prefix seeks (ReadOptions::prefix_same_as_start)
    // can skip tables that don't have the prefix. Tables remember the
    // extractor's Name(); a table written with another extractor (or none)
    // is never skipped by prefix.
    std::shared_ptr<const PrefixExtractor> prefix_extractor;
    // Put whole keys in the bloom filter (point lookups use it). Turning it
    // off with a prefix extractor makes the filter smaller; point lookups
    // then check the key's prefix instead.
    bool whole_key_filtering = true;
    // Charged for every byte a TableBuilder with these options writes
    // (compaction outputs; see table/rate_limiter.hpp). Null = unlimited.
    std::shared_ptr<RateLimiter> rate_limiter;
    // Recorded in the table's properties (kv.column_family.*), so DB::Repair
    // can tell which column family a table belongs to. Empty name: none.
    uint32_t column_family_id = 0;
    std::string column_family_name;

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
    if (!IsKnownTableValueType(raw_type)) {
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
inline int CompareInternalKeys(const Comparator* cmp, std::string_view a, std::string_view b) {
    const int r = CompareUserKeys(cmp, ExtractUserKey(a), ExtractUserKey(b));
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
inline constexpr uint32_t kFormatVersionLegacy = 1;  // [data][filter][index]
inline constexpr uint32_t kFormatVersion = 2;        // metaindex, see above
inline constexpr uint32_t kFormatVersionPartitioned = 3;  // v2 + partitioned index

struct Footer {
    static constexpr size_t kEncodedLength = 2 * BlockHandle::kMaxEncodedLength + 4 + 8;

    uint32_t version = kFormatVersion;
    BlockHandle meta_handle;  // v2: metaindex block; v1: filter block (size 0 = none)
    BlockHandle index_handle;

    void EncodeTo(std::string& dst) const {
        const size_t start = dst.size();
        meta_handle.EncodeTo(dst);
        index_handle.EncodeTo(dst);
        dst.resize(start + 2 * BlockHandle::kMaxEncodedLength, '\0');
        coding::PutFixed32(dst, version);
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
        const uint32_t version = coding::DecodeFixed32(tail);
        if (version != kFormatVersion && version != kFormatVersionLegacy && version != kFormatVersionPartitioned) {
            throw CorruptionError("unsupported sstable format version");
        }
        std::string_view handles = input.substr(0, 2 * BlockHandle::kMaxEncodedLength);
        Footer footer;
        footer.version = version;
        footer.meta_handle = BlockHandle::DecodeFrom(handles);
        footer.index_handle = BlockHandle::DecodeFrom(handles);
        return footer;
    }
};

} // namespace sstable
