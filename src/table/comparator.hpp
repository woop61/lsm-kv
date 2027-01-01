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
