#pragma once

// The order of user keys (Options::comparator).
//
// Everything that sorts or searches keys goes through one: memtables,
// tables and their blocks and indexes, levels, iterators, range deletions,
// compaction and write batches with an index. A database (and each of its
// tables) records the comparator's Name(), and opening it with a
// comparator of another name fails: the data on disk is sorted by the old
// order.
//
// Requirements:
//   * a strict weak order that never changes for a given Name();
//   * Compare(a, b) == 0 only if a and b are the same bytes (two spellings
//     of one key would be two keys to the engine, yet sort as one);
//   * thread-safe (called from every thread at once).
//
// The bytewise comparator (the default) takes an inline fast path; any
// other costs a virtual call per comparison.

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace sstable {

class BytewiseComparatorImpl;

class Comparator {
public:
    virtual ~Comparator() = default;
    // Recorded in the manifest and in each table. Change it whenever the
    // order changes.
    [[nodiscard]] virtual const char* Name() const = 0;
    // <0, 0 or >0 as a sorts before, equal to or after b.
    [[nodiscard]] virtual int Compare(std::string_view a, std::string_view b) const = 0;
    // True only for the built-in bytewise comparator (the fast path).
    [[nodiscard]] bool IsBytewise() const noexcept { return bytewise_; }
    // User-defined timestamps (see BytewiseComparatorWithU64Ts): 0, or the
    // size of the timestamp every user key ends with. The engine then
    // treats keys that differ only in their timestamp as versions of one
    // key, newest timestamp first. Such a comparator must order the keys
    // themselves (without timestamps) bytewise; only 8-byte uint64
    // timestamps are supported (DB::Put with a timestamp).
    [[nodiscard]] virtual size_t timestamp_size() const noexcept { return 0; }

protected:
    Comparator() = default;

private:
    friend class BytewiseComparatorImpl;
    explicit Comparator(bool bytewise) : bytewise_(bytewise) {}

    bool bytewise_ = false;
};

class BytewiseComparatorImpl final : public Comparator {
public:
    BytewiseComparatorImpl() : Comparator(true) {}
    [[nodiscard]] const char* Name() const override { return "kvstore.BytewiseComparator"; }
    [[nodiscard]] int Compare(std::string_view a, std::string_view b) const override { return a.compare(b); }
};

// Bytewise order, reversed: "b" < "ab" < "a".
class ReverseBytewiseComparatorImpl final : public Comparator {
public:
    [[nodiscard]] const char* Name() const override { return "kvstore.ReverseBytewiseComparator"; }
    [[nodiscard]] int Compare(std::string_view a, std::string_view b) const override { return b.compare(a); }
};

inline const Comparator* BytewiseComparator() {
    static const BytewiseComparatorImpl instance;
    return &instance;
}
inline const Comparator* ReverseBytewiseComparator() {
    static const ReverseBytewiseComparatorImpl instance;
    return &instance;
}

// User-defined timestamps: every user key is the application's key plus 8
// bytes of timestamp (a uint64_t, big-endian). Keys sort bytewise, and the
// versions of one key by timestamp, newest (largest) first. DB::Put and the
// other writes then take a timestamp, and ReadOptions::timestamp reads the
// database as it was at that time.
class BytewiseComparatorWithU64TsImpl final : public Comparator {
public:
    static constexpr size_t kTimestampSize = 8;
    [[nodiscard]] const char* Name() const override { return "kvstore.BytewiseComparator.u64ts"; }
    [[nodiscard]] size_t timestamp_size() const noexcept override { return kTimestampSize; }
    [[nodiscard]] int Compare(std::string_view a, std::string_view b) const override {
        const std::string_view ka = a.substr(0, a.size() - std::min(a.size(), kTimestampSize));
        const std::string_view kb = b.substr(0, b.size() - std::min(b.size(), kTimestampSize));
        if (const int r = ka.compare(kb); r != 0) return r;
        return b.substr(kb.size()).compare(a.substr(ka.size()));  // newest first
    }
};

inline const Comparator* BytewiseComparatorWithU64Ts() {
    static const BytewiseComparatorWithU64TsImpl instance;
    return &instance;
}

// The 8-byte form of a timestamp, and back.
inline std::string EncodeTimestamp(uint64_t ts) {
    std::string out(8, '\0');
    for (int i = 7; i >= 0; --i, ts >>= 8) out[static_cast<size_t>(i)] = static_cast<char>(ts & 0xff);
    return out;
}
inline uint64_t DecodeTimestamp(std::string_view encoded) {
    uint64_t ts = 0;
    for (size_t i = 0; i < 8 && i < encoded.size(); ++i) ts = (ts << 8) | static_cast<unsigned char>(encoded[i]);
    return ts;
}

// `user_key` without its last `ts_size` bytes.
inline std::string_view StripTimestamp(std::string_view user_key, size_t ts_size) {
    return user_key.substr(0, user_key.size() - std::min(user_key.size(), ts_size));
}

// The timestamp size of `c` (0 for null).
inline size_t TimestampSize(const Comparator* c) { return c == nullptr ? 0 : c->timestamp_size(); }

// User-key comparison with the bytewise fast path. `c` may be null
// (bytewise).
inline int CompareUserKeys(const Comparator* c, std::string_view a, std::string_view b) {
    if (c == nullptr || c->IsBytewise()) return a.compare(b);
    return c->Compare(a, b);
}

// A less-than functor for ordered containers and algorithms.
struct UserKeyLess {
    const Comparator* cmp = nullptr;
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const { return CompareUserKeys(cmp, a, b) < 0; }
};

}  // namespace sstable
