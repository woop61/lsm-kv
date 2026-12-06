#pragma once

// Portable little-endian fixed-width and varint encoding helpers used by the
// on-disk SSTable format. All multi-byte integers on disk are little-endian,
// independent of the host byte order.

#include <cstdint>
#include <cstddef>
#include <string>
#include <string_view>
#include <optional>

namespace coding {

inline void PutFixed32(std::string& dst, uint32_t v) {
    char buf[4];
    for (int i = 0; i < 4; ++i) {
        buf[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
    }
    dst.append(buf, sizeof(buf));
}

inline void PutFixed64(std::string& dst, uint64_t v) {
    char buf[8];
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
    }
    dst.append(buf, sizeof(buf));
}

inline uint32_t DecodeFixed32(const char* p) {
    const auto* b = reinterpret_cast<const uint8_t*>(p);
    return static_cast<uint32_t>(b[0]) |
           (static_cast<uint32_t>(b[1]) << 8) |
           (static_cast<uint32_t>(b[2]) << 16) |
           (static_cast<uint32_t>(b[3]) << 24);
}

inline uint64_t DecodeFixed64(const char* p) {
    const uint64_t lo = DecodeFixed32(p);
    const uint64_t hi = DecodeFixed32(p + 4);
    return lo | (hi << 32);
}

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
