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
//   payload = type (1) | sequence (8) | key_len (4) | key | val_len (4) | value
//
// The CRC is computed over the 4 length bytes followed by the payload, so a
// corrupted length field is detected instead of being trusted blindly.
namespace wal {

inline constexpr size_t kChecksumSize = 4;
inline constexpr size_t kLengthSize = 4;
inline constexpr size_t kHeaderSize = kChecksumSize + kLengthSize;

// type + sequence + key_len + val_len, with empty key and value.
inline constexpr size_t kMinPayloadSize = 1 + 8 + 4 + 4;

// Upper bound on a single record's payload. Anything larger is treated as
// corruption rather than allocating an arbitrary amount of memory.
inline constexpr uint32_t kMaxPayloadSize = 256u * 1024u * 1024u;

} // namespace wal
