#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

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

// Varint (LEB128) encoding, used by the SSTable block format.

inline void PutVarint64(std::string& dst, uint64_t v) {
    while (v >= 0x80) {
        dst.push_back(static_cast<char>((v & 0x7F) | 0x80));
        v >>= 7;
    }
    dst.push_back(static_cast<char>(v));
}

inline void PutVarint32(std::string& dst, uint32_t v) {
    PutVarint64(dst, v);
}

// Decodes a varint from the front of `input` and advances it.
// Returns std::nullopt on truncated or over-long input.
inline std::optional<uint64_t> GetVarint64(std::string_view& input) {
    uint64_t result = 0;
    for (unsigned shift = 0; shift <= 63 && !input.empty(); shift += 7) {
        const auto byte = static_cast<uint8_t>(input.front());
        input.remove_prefix(1);
        result |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) {
            return result;
        }
    }
    return std::nullopt;
}

inline std::optional<uint32_t> GetVarint32(std::string_view& input) {
    std::string_view copy = input;
    auto v = GetVarint64(copy);
    if (!v || *v > UINT32_MAX) {
        return std::nullopt;
    }
    input = copy;
    return static_cast<uint32_t>(*v);
}

inline void PutLengthPrefixed(std::string& dst, std::string_view value) {
    PutVarint32(dst, static_cast<uint32_t>(value.size()));
    dst.append(value);
}

inline std::optional<std::string_view> GetLengthPrefixed(std::string_view& input) {
    std::string_view copy = input;
    auto len = GetVarint32(copy);
    if (!len || copy.size() < *len) {
        return std::nullopt;
    }
    std::string_view result = copy.substr(0, *len);
    copy.remove_prefix(*len);
    input = copy;
    return result;
}

} // namespace coding
