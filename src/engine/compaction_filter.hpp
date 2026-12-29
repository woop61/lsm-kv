#pragma once

// Compaction filter: drop or rewrite values while compaction rewrites them.
//
// Compaction calls Filter() for the newest value of each key that no live
// snapshot can see (so filtering never changes what a snapshot reads).
// Flushes don't call it: a value is filtered the first time compaction
// rewrites its table.
//
//   kKeep         keep the value
//   kRemove       delete the key: the value becomes a tombstone with the
//                 same sequence number, so older versions in deeper levels
//                 stay hidden; the tombstone is dropped later like any other
//   kChangeValue  replace the value with *new_value
//
// Filter() sees plain values, including the result of a merge that
// compaction resolved; FilterEntity() sees wide-column entities (its
// kChangeValue writes *new_columns as the new entity). Neither sees merge
// operands or tombstones.
// Called from the compaction thread; must be thread-safe and fast.
//
// TtlCompactionFilter below is the classic use: values carry an expiry
// time, and compaction purges expired ones.

#include "engine/coding.hpp"
#include "engine/wide_columns.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

class CompactionFilter {
public:
    enum class Decision { kKeep, kRemove, kChangeValue };

    virtual ~CompactionFilter() = default;
    [[nodiscard]] virtual std::string Name() const = 0;

    // `level`: the level the compaction writes to.
    virtual Decision Filter(int level, std::string_view key, std::string_view value,
                            std::string* new_value) const = 0;

    // Entities (see DB::PutEntity). The default keeps every entity.
    virtual Decision FilterEntity(int /*level*/, std::string_view /*key*/, const WideColumns& /*columns*/,
                                  WideColumns* /*new_columns*/) const {
        return Decision::kKeep;
    }
};

// Values with a time to live. A TTL value is
//   fixed64 expiry (seconds since the Unix epoch, 0 = never) || payload.
// Wrap() builds one; reads get the stored bytes back and use Unwrap() /
// IsExpired(). Expired values stay readable until compaction reaches them,
// so readers that must not see them should check IsExpired() (GetLive()
// does both).
namespace ttl {

inline uint64_t NowSeconds() {
    return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch())
                    .count());
}

// `expires_at` in seconds since the epoch; 0 means it never expires.
inline std::string Wrap(std::string_view payload, uint64_t expires_at) {
    std::string out;
    out.reserve(8 + payload.size());
    coding::PutFixed64(out, expires_at);
    out.append(payload);
    return out;
}

inline std::string WrapWithTtl(std::string_view payload, std::chrono::seconds ttl, uint64_t now = NowSeconds()) {
    return Wrap(payload, now + static_cast<uint64_t>(ttl.count()));
}

// The expiry time, or nullopt for bytes too short to be a TTL value.
inline std::optional<uint64_t> ExpiresAt(std::string_view stored) {
    if (stored.size() < 8) return std::nullopt;
    return coding::DecodeFixed64(stored.data());
}

inline bool IsExpired(std::string_view stored, uint64_t now = NowSeconds()) {
    const auto at = ExpiresAt(stored);
    return at && *at != 0 && *at <= now;
}

// The payload, or nullopt for bytes too short to be a TTL value.
inline std::optional<std::string_view> Unwrap(std::string_view stored) {
    if (stored.size() < 8) return std::nullopt;
    return stored.substr(8);
}

// The payload of a stored TTL value if it has not expired.
inline std::optional<std::string> GetLive(const std::optional<std::string>& stored, uint64_t now = NowSeconds()) {
    if (!stored || IsExpired(*stored, now)) return std::nullopt;
    auto payload = Unwrap(*stored);
    if (!payload) return std::nullopt;
    return std::string(*payload);
}

}  // namespace ttl

// Removes TTL values (see ttl::Wrap) whose expiry time has passed. Values
// too short to carry an expiry are kept. `now` is injectable for tests.
class TtlCompactionFilter final : public CompactionFilter {
public:
    explicit TtlCompactionFilter(std::function<uint64_t()> now = ttl::NowSeconds) : now_(std::move(now)) {}

    [[nodiscard]] std::string Name() const override { return "kv.ttl"; }

    Decision Filter(int, std::string_view, std::string_view value, std::string*) const override {
        return ttl::IsExpired(value, now_()) ? Decision::kRemove : Decision::kKeep;
    }

private:
    std::function<uint64_t()> now_;
};
