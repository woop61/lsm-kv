#pragma once

#include <cstdint>
#include <cstddef>
#include <span>
#include <array>

namespace crc32 {

// CRC32 IEEE 802.3 polynom's table
    constexpr auto GenerateTable() {
        std::array<uint32_t, 256> table{};
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t crc = i;
            for (int j = 0; j < 8; ++j) {
                crc = (crc & 1) ? (0xEDB88320L ^ (crc >> 1)) : (crc >> 1);
            }
            table[i] = crc;
        }
        return table;
    }

    // Extends a finished CRC value `crc` with more data, so that
    // Extend(Checksum(a), b) == Checksum(a || b).
    inline uint32_t Extend(uint32_t crc, const void* data, size_t length) {
        static constexpr auto kTable = GenerateTable();
        const auto* byte_data = static_cast<const uint8_t*>(data);
        crc ^= 0xFFFFFFFF;

        for (size_t i = 0; i < length; ++i) {
            uint8_t index = static_cast<uint8_t>(crc ^ byte_data[i]);
            crc = (crc >> 8) ^ kTable[index];
        }

        return crc ^ 0xFFFFFFFF;
    }

    inline uint32_t Checksum(const void* data, size_t length) {
        return Extend(0, data, length);
    }

} // namespace crc32