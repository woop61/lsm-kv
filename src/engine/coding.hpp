#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

// Fixed-width little-endian encoding helpers.
//
// The on-disk formats (WAL, later SSTables) are defined as little-endian
// regardless of host byte order, so files are portable between machines.
// The byte-by-byte shifts below compile down to a plain load/store on
// little-endian hosts.
namespace coding {

inline void EncodeFixed32(char* dst, uint32_t value) noexcept {
    auto* buf = reinterpret_cast<unsigned char*>(dst);
    buf[0] = static_cast<unsigned char>(value);
    buf[1] = static_cast<unsigned char>(value >> 8);
    buf[2] = static_cast<unsigned char>(value >> 16);
    buf[3] = static_cast<unsigned char>(value >> 24);
}

inline void EncodeFixed64(char* dst, uint64_t value) noexcept {
    auto* buf = reinterpret_cast<unsigned char*>(dst);
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<unsigned char>(value >> (8 * i));
    }
}

inline uint32_t DecodeFixed32(const char* src) noexcept {
    const auto* buf = reinterpret_cast<const unsigned char*>(src);
    return static_cast<uint32_t>(buf[0]) |
           (static_cast<uint32_t>(buf[1]) << 8) |
           (static_cast<uint32_t>(buf[2]) << 16) |
           (static_cast<uint32_t>(buf[3]) << 24);
}

inline uint64_t DecodeFixed64(const char* src) noexcept {
    const auto* buf = reinterpret_cast<const unsigned char*>(src);
    uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value |= static_cast<uint64_t>(buf[i]) << (8 * i);
    }
    return value;
}

inline void PutFixed32(std::string& dst, uint32_t value) {
    char buf[sizeof(value)];
    EncodeFixed32(buf, value);
    dst.append(buf, sizeof(buf));
}

inline void PutFixed64(std::string& dst, uint64_t value) {
    char buf[sizeof(value)];
    EncodeFixed64(buf, value);
    dst.append(buf, sizeof(buf));
}

} // namespace coding
