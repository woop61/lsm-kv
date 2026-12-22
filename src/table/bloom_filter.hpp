#pragma once

// Bloom filter over user keys, stored in the SSTable "filter" block.
//
// Encoding: [bit array][1 byte: number of probes k]
// Probing uses double hashing (Kirsch-Mitzenmacher) from a single 32-bit hash,
// the same scheme LevelDB uses.

#include "engine/coding.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace bloom {

// Murmur-inspired 32-bit hash (LevelDB's Hash()).
inline uint32_t Hash(std::string_view data, uint32_t seed = 0xbc9f1d34) {
    constexpr uint32_t m = 0xc6a4a793;
    constexpr uint32_t r = 24;
    const char* p = data.data();
    const char* limit = p + data.size();
    uint32_t h = seed ^ (static_cast<uint32_t>(data.size()) * m);

    while (limit - p >= 4) {
        const uint32_t w = coding::DecodeFixed32(p);
        p += 4;
        h += w;
        h *= m;
        h ^= (h >> 16);
    }

    switch (limit - p) {
        case 3:
            h += static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16;
            [[fallthrough]];
        case 2:
            h += static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8;
            [[fallthrough]];
        case 1:
            h += static_cast<uint32_t>(static_cast<uint8_t>(p[0]));
            h *= m;
            h ^= (h >> r);
            break;
        default:
            break;
    }
    return h;
}

class BloomFilterPolicy {
public:
    explicit BloomFilterPolicy(int bits_per_key = 10) : bits_per_key_(std::max(1, bits_per_key)) {
        // Optimal k = bits_per_key * ln(2), clamped to a sane range.
        k_ = static_cast<int>(static_cast<double>(bits_per_key_) * 0.69);
        k_ = std::clamp(k_, 1, 30);
    }

    [[nodiscard]] int bits_per_key() const noexcept { return bits_per_key_; }

    // Appends a filter covering `keys` to `dst`.
    void CreateFilter(const std::vector<std::string>& keys, std::string& dst) const {
        size_t bits = keys.size() * static_cast<size_t>(bits_per_key_);
        // Small key sets would otherwise have a very high false positive rate.
        bits = std::max<size_t>(bits, 64);
        size_t bytes = (bits + 7) / 8;
        // Probe positions are hash % bits. With a power-of-two size that
        // keeps only the hash's low bits, which short keys differing in
        // their last byte share (they land in the same positions): a filter
        // over "p000" would match "p001". One more byte avoids it. Readers
        // take the size from the filter, so nothing else changes.
        if ((bytes & (bytes - 1)) == 0) ++bytes;
        bits = bytes * 8;

        const size_t init_size = dst.size();
        dst.resize(init_size + bytes, 0);
        dst.push_back(static_cast<char>(k_));
        char* array = dst.data() + init_size;

        for (const auto& key : keys) {
            uint32_t h = Hash(key);
            const uint32_t delta = (h >> 17) | (h << 15);
            for (int j = 0; j < k_; ++j) {
                const size_t bitpos = h % bits;
                array[bitpos / 8] = static_cast<char>(array[bitpos / 8] | (1 << (bitpos % 8)));
                h += delta;
            }
        }
    }

    // Returns false only if `key` is definitely not in the set.
    [[nodiscard]] static bool KeyMayMatch(std::string_view key, std::string_view filter) {
        if (filter.size() < 2) {
            return false;
        }
        const size_t bytes = filter.size() - 1;
        const size_t bits = bytes * 8;
        const auto k = static_cast<uint8_t>(filter.back());
        if (k > 30) {
            // Reserved for future encodings: treat as "may match".
            return true;
        }

        uint32_t h = Hash(key);
        const uint32_t delta = (h >> 17) | (h << 15);
        for (uint8_t j = 0; j < k; ++j) {
            const size_t bitpos = h % bits;
            if ((static_cast<uint8_t>(filter[bitpos / 8]) & (1 << (bitpos % 8))) == 0) {
                return false;
            }
            h += delta;
        }
        return true;
    }

private:
    int bits_per_key_;
    int k_;
};

} // namespace bloom
