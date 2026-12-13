#pragma once

// Key prefixes for prefix bloom filters and prefix seeks.
//
// A PrefixExtractor maps a user key to its prefix: the leading bytes that
// group related keys (a user id, a table id...). With one configured
// (Options::prefix_extractor), every table's bloom filter also holds the
// prefixes of its keys, and an iterator opened with
// ReadOptions::prefix_same_as_start stays inside the prefix of the key it
// seeks to, skipping every table whose filter says the prefix is absent.
//
// Contract (checked where it is cheap to): Transform(key) must return
// leading bytes of `key` (a prefix in the string sense). Then every key with
// prefix p sorts in [p, PrefixSuccessor(p)), which is what lets a prefix
// seek be an ordinary bounded scan. InDomain(key) says whether the key has a
// prefix at all; keys outside the domain are never put in the filter as
// prefixes, and a seek to one scans in total order.
//
// Name() is stored in every table. Change it whenever Transform changes:
// a table whose name differs from the current extractor's is never skipped
// by prefix (its filter holds other prefixes).

#include <algorithm>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace sstable {

class PrefixExtractor {
public:
    virtual ~PrefixExtractor() = default;
    [[nodiscard]] virtual std::string Name() const = 0;
    [[nodiscard]] virtual bool InDomain(std::string_view key) const = 0;
    // Requires InDomain(key). Returns leading bytes of `key`.
    [[nodiscard]] virtual std::string_view Transform(std::string_view key) const = 0;
};

// The first `n` bytes; keys shorter than `n` have no prefix.
class FixedPrefixExtractor final : public PrefixExtractor {
public:
    explicit FixedPrefixExtractor(size_t n) : n_(n) {}
    [[nodiscard]] std::string Name() const override { return "kv.fixed:" + std::to_string(n_); }
    [[nodiscard]] bool InDomain(std::string_view key) const override { return key.size() >= n_; }
    [[nodiscard]] std::string_view Transform(std::string_view key) const override { return key.substr(0, n_); }

private:
    size_t n_;
};

// The first `n` bytes, or the whole key if it is shorter: every key has a prefix.
class CappedPrefixExtractor final : public PrefixExtractor {
public:
    explicit CappedPrefixExtractor(size_t n) : n_(n) {}
    [[nodiscard]] std::string Name() const override { return "kv.capped:" + std::to_string(n_); }
    [[nodiscard]] bool InDomain(std::string_view) const override { return true; }
    [[nodiscard]] std::string_view Transform(std::string_view key) const override {
        return key.substr(0, std::min(n_, key.size()));
    }

private:
    size_t n_;
};

inline std::shared_ptr<const PrefixExtractor> NewFixedPrefixExtractor(size_t n) {
    return std::make_shared<FixedPrefixExtractor>(n);
}

inline std::shared_ptr<const PrefixExtractor> NewCappedPrefixExtractor(size_t n) {
    return std::make_shared<CappedPrefixExtractor>(n);
}

// The smallest string greater than every string that starts with `prefix`,
// or nullopt if there is none (empty prefix, or all bytes 0xff).
inline std::optional<std::string> PrefixSuccessor(std::string_view prefix) {
    std::string s(prefix);
    while (!s.empty()) {
        auto& last = reinterpret_cast<unsigned char&>(s.back());
        if (last != 0xff) {
            ++last;
            return s;
        }
        s.pop_back();
    }
    return std::nullopt;
}

}  // namespace sstable
