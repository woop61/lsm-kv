#pragma once

#include <cstddef>
#include <cstdint>

// WAL record layout (all integers little-endian):
//
//   +---------+---------+-------------------------------------------------+
//   | crc32   | length  | payload (length bytes)                          |
//   | 4 bytes | 4 bytes |                                                 |
//   +---------+---------+-------------------------------------------------+
//
//   single update:
//   payload = type (1) | sequence (8) | key_len (4) | key | val_len (4) | value
//   type = 0 (delete) or 1 (put)
//
//   write batch (several updates committed atomically, see write_batch.hpp):
//   payload = kBatchRecordType (1) | first sequence (8) | count (4) | entries
//   entry   = type (1) | key_len (4) | key | val_len (4) | value
//        or   0x80 | type (1) | column family (4) | key_len (4) | key | val_len (4) | value
//   (the second form for column families other than the default one; a
//   single update to one of them is always written as a batch record)
//   The i-th entry (from 0) has sequence first + i. The whole batch is one
//   record under one CRC, so recovery replays all of it or none of it.
//
//   two-phase commit (see engine/transaction_db.hpp), a named batch:
//   payload = record type (1) | sequence (8) | name_len (4) | name | count (4) | entries
//   kPrepareRecordType: a prepared transaction's writes, NOT applied on
//     recovery (sequence 0); they wait for a commit or rollback record with
//     the same name. Every new WAL starts with the prepares still pending,
//     so the live WALs always hold them all.
//   kCommitRecordType: the transaction's writes, applied like a batch
//     record (sequence = first), and the end of its prepared state.
//   kRollbackRecordType: the end of its prepared state (count 0).
//
//   compressed record (Options::wal_compression):
//   payload = kCompressedRecordType (1) | codec (1) | uncompressed length (4) | compressed bytes
//   The compressed bytes decode to the payload of one of the records above
//   (never another compressed record). The CRC covers the compressed form,
//   so a torn or corrupt record is caught before decompression. Records
//   that don't shrink by at least 1/8 are written uncompressed, so one WAL
//   can mix both.
//
// The CRC is computed over the 4 length bytes followed by the payload, so a
// corrupted length field is detected instead of being trusted blindly.
namespace wal {

inline constexpr size_t kChecksumSize = 4;
inline constexpr size_t kLengthSize = 4;
inline constexpr size_t kHeaderSize = kChecksumSize + kLengthSize;

// type + sequence + key_len + val_len, with empty key and value. Also a
// lower bound for batch records (header 13 + at least one 9-byte entry).
inline constexpr size_t kMinPayloadSize = 1 + 8 + 4 + 4;

// Record type byte of a write batch record. Distinct from every ValueType.
inline constexpr uint8_t kBatchRecordType = 0x7F;
// Batch header: type + first sequence + count.
inline constexpr size_t kBatchHeaderSize = 1 + 8 + 4;
// Two-phase commit records (named batches).
inline constexpr uint8_t kPrepareRecordType = 0x7E;
inline constexpr uint8_t kCommitRecordType = 0x7D;
inline constexpr uint8_t kRollbackRecordType = 0x7C;
// type + sequence + name length + count, with an empty name.
inline constexpr size_t kNamedHeaderSize = 1 + 8 + 4 + 4;
// A record whose payload is another record's payload, compressed.
inline constexpr uint8_t kCompressedRecordType = 0x7B;
// type + codec + uncompressed length.
inline constexpr size_t kCompressedHeaderSize = 1 + 1 + 4;
// Payloads shorter than this are never compressed.
inline constexpr size_t kMinCompressiblePayload = 64;

// Upper bound on a single record's payload. Anything larger is treated as
// corruption rather than allocating an arbitrary amount of memory.
inline constexpr uint32_t kMaxPayloadSize = 256u * 1024u * 1024u;

} // namespace wal
