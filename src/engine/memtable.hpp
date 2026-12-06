#pragma once

#include "engine/internal_key.hpp"
#include "engine/skiplist.hpp"

#include <cstddef>
#include <string>
#include <string_view>

// In-memory sorted buffer of recent writes.
//
// MemTable does not own a sequence counter: every entry is stamped with a
// sequence number that the caller (DB) allocates from its global counter, so
// ordering stays correct across memtable swaps and restarts.
//
// Concurrency: one writer (Add), serialized by the caller, plus any number
// of concurrent lock-free readers (Get, iteration). Entries are never removed
// or changed, so readers simply ignore entries newer than their snapshot.
// The size counters (ApproximateMemoryUsage, NumEntries, Empty) belong to
// the writer side.
class MemTable {
public:
    using Table = SkipList<InternalKey, std::string>;

    MemTable() = default;
    ~MemTable() = default;

    MemTable(const MemTable&) = delete;
    MemTable& operator=(const MemTable&) = delete;
    MemTable(MemTable&&) noexcept = default;
    MemTable& operator=(MemTable&&) noexcept = default;

    void Add(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value) {
        if (type == ValueType::kTypeDeletion) {
            value = {};  // tombstones never carry a value
        }
        const size_t key_heap = HeapBytes(key.size());
        const size_t value_heap = HeapBytes(value.size());

        // Sequence numbers are unique, so Put() always inserts. If a caller
        // ever re-adds the same (key, seq, type) we still count the new value
        // so the estimate errs on the high side.
        table_.Put(InternalKey(key, seq, type), std::string(value));
        payload_memory_ += key_heap + value_heap;

        if (seq > max_seq_) {
            max_seq_ = seq;
        }
    }

    void Put(SequenceNumber seq, std::string_view key, std::string_view value) {
        Add(seq, ValueType::kTypeValue, key, value);
    }

    void Delete(SequenceNumber seq, std::string_view key) {
        Add(seq, ValueType::kTypeDeletion, key, {});
    }

    struct GetResult {
        bool found{false};       // an entry for the key exists at or below the snapshot
        bool is_deleted{false};  // ...and that entry is a tombstone
        std::string value{};
    };

    // Returns the newest version of `key` with sequence number <= snapshot.
    [[nodiscard]] GetResult Get(std::string_view key,
                                SequenceNumber snapshot = kMaxSequenceNumber) const {
        const InternalKey lookup_key(key, snapshot, ValueType::kTypeValue);

        auto it = table_.lower_bound(lookup_key);
        if (it.Valid() && it.key().user_key() == key) {
            if (it.key().type() == ValueType::kTypeDeletion) {
                return GetResult{.found = true, .is_deleted = true, .value = {}};
            }
            return GetResult{.found = true, .is_deleted = false, .value = it.value()};
        }
        return GetResult{};
    }

    // Approximate bytes held by this memtable: skip list nodes, their
    // forward-pointer arrays, and heap buffers of keys/values that do not fit
    // in the small-string buffer.
    [[nodiscard]] size_t ApproximateMemoryUsage() const noexcept {
        return table_.NodeMemoryUsage() + payload_memory_;
    }

    [[nodiscard]] size_t NumEntries() const noexcept { return table_.size(); }
    [[nodiscard]] bool Empty() const noexcept { return table_.empty(); }

    // Highest sequence number stored here (0 if empty).
    [[nodiscard]] SequenceNumber MaxSequenceNumber() const noexcept { return max_seq_; }

    auto begin() const { return table_.begin(); }
    auto end() const { return table_.end(); }

    // Positioning for iterators (lock-free, see above).
    [[nodiscard]] Table::Iterator Seek(const InternalKey& target) const { return table_.lower_bound(target); }
    [[nodiscard]] Table::Iterator SeekLessThan(const InternalKey& target) const {
        return table_.FindLessThan(target);
    }
    [[nodiscard]] Table::Iterator Last() const { return table_.FindLast(); }

private:
    // Heap bytes a std::string of `len` chars allocates (0 when it fits in SSO).
    static size_t HeapBytes(size_t len) noexcept {
        static const size_t kSsoCapacity = std::string().capacity();
        return len > kSsoCapacity ? len + 1 : 0;
    }

    Table table_;
    size_t payload_memory_{0};
    SequenceNumber max_seq_{0};
};
