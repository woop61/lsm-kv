#pragma once

#include "engine/internal_key.hpp"
#include "engine/skiplist.hpp"
#include "table/range_del.hpp"

#include <algorithm>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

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

    // For kTypeRangeDeletion, `key` is the range's begin and `value` its end.
    void Add(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value) {
        if (type == ValueType::kTypeRangeDeletion) {
            AddRangeTombstone(seq, key, value);
            return;
        }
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

    // Range tombstone [begin, end)@seq. An empty range is ignored.
    void AddRangeTombstone(SequenceNumber seq, std::string_view begin, std::string_view end) {
        if (begin >= end) return;
        range_dels_.Put(InternalKey(begin, seq, ValueType::kTypeRangeDeletion), std::string(end));
        payload_memory_ += HeapBytes(begin.size()) + HeapBytes(end.size());
        ++num_range_dels_;
        if (seq > max_seq_) {
            max_seq_ = seq;
        }
    }

    // Newest range tombstone seq <= `snapshot` that covers `key`, or 0.
    // Lock-free; linear in the tombstones whose begin <= key (memtables
    // hold few of them; tables store theirs fragmented).
    [[nodiscard]] SequenceNumber MaxCoveringTombstone(std::string_view key, SequenceNumber snapshot) const {
        SequenceNumber best = 0;
        for (auto it = range_dels_.begin(); it.Valid(); ++it) {
            const InternalKey& begin = it.key();
            if (begin.user_key() > key) break;
            const SequenceNumber seq = begin.sequence_number();
            if (seq <= snapshot && seq > best && key < it.value()) best = seq;
        }
        return best;
    }

    // Every range tombstone (any order), e.g. for a flush or an iterator.
    [[nodiscard]] std::vector<sstable::RangeTombstone> RangeTombstones() const {
        std::vector<sstable::RangeTombstone> out;
        for (auto it = range_dels_.begin(); it.Valid(); ++it) {
            out.push_back(sstable::RangeTombstone{std::string(it.key().user_key()), it.value(),
                                                  it.key().sequence_number()});
        }
        return out;
    }

    // Reader-safe (unlike the size counters): looks at the skiplist itself.
    [[nodiscard]] bool HasRangeTombstones() const noexcept { return range_dels_.begin().Valid(); }

    // Calls fn(type, sequence, value) for the point versions of `key` with
    // sequence <= `snapshot`, newest first, until fn returns true. Returns
    // whether fn did.
    template <typename Fn>
    bool ForEachVersion(std::string_view key, SequenceNumber snapshot, Fn&& fn) const {
        for (auto it = table_.lower_bound(InternalKey(key, snapshot, ValueType::kTypeRangeDeletion));
             it.Valid() && it.key().user_key() == key; ++it) {
            if (fn(it.key().type(), it.key().sequence_number(), std::string_view(it.value()))) return true;
        }
        return false;
    }

    struct GetResult {
        bool found{false};       // an entry for the key exists at or below the snapshot
        bool is_deleted{false};  // ...and that entry is a tombstone
        std::string value{};
    };

    // Returns the newest version of `key` with sequence number <= snapshot.
    [[nodiscard]] GetResult Get(std::string_view key,
                                SequenceNumber snapshot = kMaxSequenceNumber) const {
        const InternalKey lookup_key(key, snapshot, kValueTypeForSeek);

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
        return table_.NodeMemoryUsage() + range_dels_.NodeMemoryUsage() + payload_memory_;
    }

    // Point entries (range tombstones not included).
    [[nodiscard]] size_t NumEntries() const noexcept { return table_.size(); }
    [[nodiscard]] size_t NumRangeTombstones() const noexcept { return num_range_dels_; }
    [[nodiscard]] bool Empty() const noexcept { return table_.empty() && range_dels_.empty(); }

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
    // Range tombstones: (begin, seq) -> end. Same concurrency rules as table_.
    SkipList<InternalKey, std::string> range_dels_;
    size_t num_range_dels_{0};
    size_t payload_memory_{0};
    SequenceNumber max_seq_{0};
};
