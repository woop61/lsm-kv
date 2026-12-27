#pragma once

// CRC32C (Castagnoli polynomial), slicing-by-8 in software.
//
// Used for whole-file table checksums (Options::file_checksums). Those must
// not use the IEEE CRC32 of engine/crc32.hpp: every block of a table ends
// with the CRC32 of its contents, stored unmasked, and a CRC over
// "data || CRC(data)" is the same constant for any data. A whole-file CRC32
// therefore depends only on the bytes after the last block (the footer):
// two tables with the same layout get the same value. A different
// polynomial has no such relation to the block trailers.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace crc32c {

namespace detail {

constexpr std::array<std::array<uint32_t, 256>, 8> GenerateTables() {
    std::array<std::array<uint32_t, 256>, 8> t{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t crc = i;
        for (int j = 0; j < 8; ++j) crc = (crc & 1) ? (0x82F63B78u ^ (crc >> 1)) : (crc >> 1);
        t[0][i] = crc;
    }
    for (uint32_t i = 0; i < 256; ++i) {
        for (size_t k = 1; k < 8; ++k) t[k][i] = (t[k - 1][i] >> 8) ^ t[0][t[k - 1][i] & 0xFF];
    }
    return t;
}

inline constexpr auto kTables = GenerateTables();

}  // namespace detail

// Extend(Value(a), b) == Value(a || b); Extend(0, ...) starts a new value.
inline uint32_t Extend(uint32_t crc, const void* data, size_t length) {
    const auto& t = detail::kTables;
    const auto* p = static_cast<const uint8_t*>(data);
    crc ^= 0xFFFFFFFFu;
    while (length >= 8) {
        // Little-endian load, independent of the host byte order.
        const uint32_t lo = static_cast<uint32_t>(p[0]) | static_cast<uint32_t>(p[1]) << 8 |
                            static_cast<uint32_t>(p[2]) << 16 | static_cast<uint32_t>(p[3]) << 24;
        const uint32_t hi = static_cast<uint32_t>(p[4]) | static_cast<uint32_t>(p[5]) << 8 |
                            static_cast<uint32_t>(p[6]) << 16 | static_cast<uint32_t>(p[7]) << 24;
        const uint32_t x = crc ^ lo;
        crc = t[7][x & 0xFF] ^ t[6][(x >> 8) & 0xFF] ^ t[5][(x >> 16) & 0xFF] ^ t[4][x >> 24] ^
              t[3][hi & 0xFF] ^ t[2][(hi >> 8) & 0xFF] ^ t[1][(hi >> 16) & 0xFF] ^ t[0][hi >> 24];
        p += 8;
        length -= 8;
    }
    while (length-- > 0) crc = (crc >> 8) ^ t[0][(crc ^ *p++) & 0xFF];
    return crc ^ 0xFFFFFFFFu;
}

inline uint32_t Value(const void* data, size_t length) { return Extend(0, data, length); }

}  // namespace crc32c
