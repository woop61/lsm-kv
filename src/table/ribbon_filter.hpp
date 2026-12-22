#pragma once

// Ribbon filter (Dillinger & Walzer, "Ribbon filter: practically smaller
// than Bloom and Xor", 2021): the same job as the Bloom filter in
// bloom_filter.hpp, about 30% smaller at the same false positive rate, for
// a few times the CPU at build time.
//
// Each key hashes to a starting slot s, a 64-bit coefficient row c (bit 0
// set) and an r-bit fingerprint f. Building solves, over GF(2), for r bits
// S[i] per slot such that, for every key, the XOR of S[s + j] over the set
// bits j of c equals f. A query recomputes that XOR: a key in the set always
// matches, any other key matches with probability 2^-r.
//
// The system is solved incrementally ("banding", Gaussian elimination where
// each row only touches the 64 slots after its start) and then by back
// substitution. With m = n * (1 + 1/16) + 64 slots it almost always
// succeeds; when it doesn't, the build retries with another hash seed, and
// after a few seeds with more slots.
//
// Encoding, stored in the SSTable filter block like a Bloom filter:
//   [r columns of ceil(m / 8) + 8 bytes: bit i of column b is bit b of S[i]]
//   [fixed32 m][fixed32 seed][1 byte r][1 byte kRibbonMarker]
// The last byte of a Bloom filter is its probe count (1..30); readers treat
// anything above 30 as "may match", so builds from before ribbon filters
// read a ribbon-filtered table correctly, only without filtering.

#include "engine/coding.hpp"
#include "table/bloom_filter.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace ribbon {

inline constexpr uint8_t kRibbonMarker = 0xFE;
inline constexpr uint32_t kWidth = 64;  // coefficient bits per key
inline constexpr size_t kTrailerSize = 4 + 4 + 1 + 1;

// 64-bit key hash: two independent 32-bit hashes.
inline uint64_t Hash64(std::string_view key) {
    return (static_cast<uint64_t>(bloom::Hash(key, 0x9747b28c)) << 32) | bloom::Hash(key);
}

inline uint64_t Mix(uint64_t x) {  // splitmix64 finalizer
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
}

struct Row {
    uint32_t start;
    uint64_t coeff;
    uint32_t result;
};

// `slots` > kWidth; `bits` in 1..16.
inline Row RowFor(uint64_t hash, uint32_t seed, uint32_t slots, int bits) {
    const uint64_t a = Mix(hash ^ (0x9e3779b97f4a7c15ULL * (static_cast<uint64_t>(seed) + 1)));
    const uint64_t b = Mix(a + 0x632be59bd9b4e019ULL);
    Row row;
    row.start = static_cast<uint32_t>(((a >> 32) * static_cast<uint64_t>(slots - kWidth + 1)) >> 32);
    row.coeff = b | 1;
    row.result = static_cast<uint32_t>(a) & ((1u << bits) - 1);
    return row;
}

// Bits of fingerprint for a Bloom-equivalent bits_per_key: a Bloom filter
// with b bits per key has a false positive rate of about 0.6185^b, which
// is 2^-r for r = 0.69 b.
inline int ResultBitsFor(int bloom_bits_per_key) {
    return std::clamp(static_cast<int>(std::lround(bloom_bits_per_key * 0.6935)), 1, 16);
}

class RibbonFilterPolicy {
public:
    explicit RibbonFilterPolicy(int bloom_bits_per_key = 10) : bits_(ResultBitsFor(bloom_bits_per_key)) {}

    [[nodiscard]] int result_bits() const noexcept { return bits_; }

    // Appends a filter covering `keys` (duplicates allowed) to `dst`.
    void CreateFilter(const std::vector<std::string>& keys, std::string& dst) const {
        std::vector<uint64_t> hashes;
        hashes.reserve(keys.size());
        for (const auto& k : keys) hashes.push_back(Hash64(k));
        const size_t n = hashes.size();
        uint64_t slots = n + n / 16 + kWidth;
        for (int grow = 0;; ++grow) {
            for (uint32_t seed = 0; seed < 4; ++seed) {
                const uint32_t m = static_cast<uint32_t>(std::min<uint64_t>(slots, UINT32_MAX - kWidth));
                if (TryBuild(hashes, seed + 4 * static_cast<uint32_t>(grow), m, dst)) return;
            }
            slots += slots / 4;
        }
    }

    // Returns false only if `key` is definitely not in the set.
    [[nodiscard]] static bool KeyMayMatch(std::string_view key, std::string_view filter) {
        if (filter.size() < kTrailerSize) return true;
        const char* trailer = filter.data() + filter.size() - kTrailerSize;
        const uint32_t m = coding::DecodeFixed32(trailer);
        const uint32_t seed = coding::DecodeFixed32(trailer + 4);
        const int bits = static_cast<uint8_t>(trailer[8]);
        const size_t column_bytes = ColumnBytes(m);
        if (m <= kWidth || bits < 1 || bits > 16 ||
            filter.size() - kTrailerSize != column_bytes * static_cast<size_t>(bits)) {
            return true;  // not something this build wrote: never a false negative
        }
        const Row row = RowFor(Hash64(key), seed, m, bits);
        for (int b = 0; b < bits; ++b) {
            const uint64_t window = Load64(filter.data() + column_bytes * static_cast<size_t>(b), row.start);
            const uint32_t bit = static_cast<uint32_t>(std::popcount(window & row.coeff) & 1);
            if (bit != ((row.result >> b) & 1)) return false;
        }
        return true;
    }

private:
    // One extra 8 bytes so a 64-bit window starting at any slot stays inside.
    static size_t ColumnBytes(uint32_t m) { return (static_cast<size_t>(m) + 7) / 8 + 8; }

    // Bits [pos, pos + 64) of a little-endian bit array.
    static uint64_t Load64(const char* column, uint32_t pos) {
        const char* p = column + pos / 8;
        const unsigned shift = pos % 8;
        uint64_t lo = coding::DecodeFixed64(p);
        if (shift == 0) return lo;
        const uint64_t hi = static_cast<uint8_t>(p[8]);
        return (lo >> shift) | (hi << (64 - shift));
    }

    bool TryBuild(const std::vector<uint64_t>& hashes, uint32_t seed, uint32_t m, std::string& dst) const {
        std::vector<uint64_t> coeffs(m, 0);
        std::vector<uint32_t> results(m, 0);
        for (uint64_t h : hashes) {
            Row row = RowFor(h, seed, m, bits_);
            uint32_t i = row.start;
            uint64_t c = row.coeff;
            uint32_t r = row.result;
            for (;;) {
                if (coeffs[i] == 0) {
                    coeffs[i] = c;
                    results[i] = r;
                    break;
                }
                c ^= coeffs[i];
                r ^= results[i];
                if (c == 0) {
                    if (r != 0) return false;  // inconsistent: retry with another seed
                    break;                     // the same row again (a duplicate key)
                }
                const int tz = std::countr_zero(c);
                i += static_cast<uint32_t>(tz);
                c >>= tz;
            }
        }
        // Back substitution, from the last slot down. state[b] holds bit b
        // of S[i + 1 .. i + 64] (bit j = S[i + j] once shifted).
        const size_t column_bytes = ColumnBytes(m);
        const size_t base = dst.size();
        dst.resize(base + column_bytes * static_cast<size_t>(bits_) + kTrailerSize, 0);
        char* out = dst.data() + base;
        std::vector<uint64_t> state(static_cast<size_t>(bits_), 0);
        for (uint32_t i = m; i-- > 0;) {
            const uint64_t c = coeffs[i];
            for (int b = 0; b < bits_; ++b) {
                uint64_t s = state[static_cast<size_t>(b)] << 1;
                uint32_t bit = 0;
                if (c != 0) {
                    // c's bit 0 meets s's (empty) bit 0: only bits 1..63 count.
                    bit = ((results[i] >> b) & 1) ^ static_cast<uint32_t>(std::popcount(s & c) & 1);
                }
                s |= bit;
                state[static_cast<size_t>(b)] = s;
                if (bit) {
                    char& byte = out[column_bytes * static_cast<size_t>(b) + i / 8];
                    byte = static_cast<char>(byte | (1 << (i % 8)));
                }
            }
        }
        char* trailer = out + column_bytes * static_cast<size_t>(bits_);
        coding::EncodeFixed32(trailer, m);
        coding::EncodeFixed32(trailer + 4, seed);
        trailer[8] = static_cast<char>(bits_);
        trailer[9] = static_cast<char>(kRibbonMarker);
        return true;
    }

    int bits_;
};

}  // namespace ribbon

namespace filter {

enum class FilterType : uint8_t { kBloom = 0, kRibbon = 1 };

// Builds the filter block for `keys` with the given type.
inline void CreateFilter(FilterType type, int bits_per_key, const std::vector<std::string>& keys, std::string& dst) {
    if (type == FilterType::kRibbon) {
        ribbon::RibbonFilterPolicy(bits_per_key).CreateFilter(keys, dst);
    } else {
        bloom::BloomFilterPolicy(bits_per_key).CreateFilter(keys, dst);
    }
}

// Probes a filter block of either type; its last byte says which.
inline bool KeyMayMatch(std::string_view key, std::string_view block) {
    if (!block.empty() && static_cast<uint8_t>(block.back()) == ribbon::kRibbonMarker) {
        return ribbon::RibbonFilterPolicy::KeyMayMatch(key, block);
    }
    return bloom::BloomFilterPolicy::KeyMayMatch(key, block);
}

}  // namespace filter
