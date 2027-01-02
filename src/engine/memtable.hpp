#pragma once

#include "engine/internal_key.hpp"
#include "engine/skiplist.hpp"
#include "table/bloom_filter.hpp"
#include "table/range_del.hpp"
#include "engine/perf_context.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

// A Bloom filter over the user keys of a memtable's point entries, so a
// lookup of a key the memtable doesn't hold skips the skiplist search.
// Cache-blocked: each key sets kProbes bits in one 64-byte block. One
// writer adds, any number of readers check, lock-free; a reader that can
// see an entry (through the sequence number the writer published after
// adding it) also sees its bits.
class MemTableBloom {
public:
    explicit MemTableBloom(size_t bytes)
        : blocks_(std::max<size_t>(1, bytes / 64)), words_(blocks_ * kWordsPerBlock) {}

    void Add(std::string_view key) noexcept {
        uint64_t h = 0;
        std::atomic<uint64_t>* block = Block(key, &h);
        for (int i = 0; i < kProbes; ++i, h >>= 9) {
            block[(h & 511) >> 6].fetch_or(uint64_t{1} << (h & 63), std::memory_order_relaxed);
        }
    }
    [[nodiscard]] bool MayContain(std::string_view key) const noexcept {
        uint64_t h = 0;
        const std::atomic<uint64_t>* block = const_cast<MemTableBloom*>(this)->Block(key, &h);
        for (int i = 0; i < kProbes; ++i, h >>= 9) {
            if ((block[(h & 511) >> 6].load(std::memory_order_relaxed) & (uint64_t{1} << (h & 63))) == 0) {
                return false;
            }
        }
        return true;
    }
    [[nodiscard]] size_t MemoryUsage() const noexcept { return words_.size() * sizeof(uint64_t); }

private:
    static constexpr int kProbes = 6;
    static constexpr size_t kWordsPerBlock = 8;  // 512 bits

    static uint64_t Mix(uint64_t x) noexcept {  // splitmix64 finalizer
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebULL;
        x ^= x >> 31;
        return x;
    }
    // The key's block; *probes gets independent bits for the probes.
    std::atomic<uint64_t>* Block(std::string_view key, uint64_t* probes) noexcept {
        const uint64_t h = Mix(bloom::Hash(key));
        const size_t block = static_cast<size_t>(((h >> 32) * static_cast<uint64_t>(blocks_)) >> 32);  // < 2^32 blocks
        *probes = Mix(h ^ 0x9e3779b97f4a7c15ULL);
        return &words_[block * kWordsPerBlock];
    }

    size_t blocks_;
    std::vector<std::atomic<uint64_t>> words_;
};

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
    using Table = SkipList<InternalKey, std::string, InternalKeyLess>;

    MemTable() = default;
    // With a Bloom filter of `bloom_bytes` over its keys (0: none; see
    // ColumnFamilyOptions::memtable_bloom_size_ratio), keys ordered by `cmp`
    // (null: bytewise).
    explicit MemTable(size_t bloom_bytes, const sstable::Comparator* cmp = nullptr)
        : cmp_(cmp),
          ts_size_(sstable::TimestampSize(cmp)),
          bloom_(bloom_bytes > 0 ? std::make_unique<MemTableBloom>(bloom_bytes) : nullptr),
          table_(InternalKeyLess{cmp}),
          range_dels_(InternalKeyLess{cmp}) {}
    [[nodiscard]] const sstable::Comparator* comparator() const noexcept { return cmp_; }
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
        if (IsPointDeletion(type)) {
            value = {};  // tombstones never carry a value
        }
        const size_t key_heap = HeapBytes(key.size());
        const size_t value_heap = HeapBytes(value.size());

        // Sequence numbers are unique, so Put() always inserts. If a caller
        // ever re-adds the same (key, seq, type) we still count the new value
        // so the estimate errs on the high side.
        if (bloom_) bloom_->Add(sstable::StripTimestamp(key, ts_size_));  // before the entry is visible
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
        if (sstable::CompareUserKeys(cmp_, begin, end) >= 0) return;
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
    // With timestamps, a tombstone is stored as begin|ts -> end|max, `key`
    // ends with the read timestamp, and tombstones after it don't count.
    [[nodiscard]] SequenceNumber MaxCoveringTombstone(std::string_view key, SequenceNumber snapshot) const {
        SequenceNumber best = 0;
        if (ts_size_ > 0) {
            const std::string_view key_part = sstable::StripTimestamp(key, ts_size_);
            const uint64_t read_ts = sstable::DecodeTimestamp(key.substr(key_part.size()));
            for (auto it = range_dels_.begin(); it.Valid(); ++it) {
                const std::string_view begin = it.key().user_key();
                const std::string_view begin_part = sstable::StripTimestamp(begin, ts_size_);
                if (begin_part > key_part) break;
                const SequenceNumber seq = it.key().sequence_number();
                if (seq <= snapshot && seq > best && sstable::DecodeTimestamp(begin.substr(begin_part.size())) <= read_ts &&
                    key_part < sstable::StripTimestamp(it.value(), ts_size_)) {
                    best = seq;
                }
            }
            return best;
        }
        for (auto it = range_dels_.begin(); it.Valid(); ++it) {
            const InternalKey& begin = it.key();
            if (sstable::CompareUserKeys(cmp_, begin.user_key(), key) > 0) break;
            const SequenceNumber seq = begin.sequence_number();
            if (seq <= snapshot && seq > best && sstable::CompareUserKeys(cmp_, key, it.value()) < 0) best = seq;
        }
        return best;
    }

    // Every range tombstone (any order), e.g. for a flush or an iterator.
    [[nodiscard]] std::vector<sstable::RangeTombstone> RangeTombstones() const {
        std::vector<sstable::RangeTombstone> out;
        for (auto it = range_dels_.begin(); it.Valid(); ++it) {
            out.push_back(sstable::RangeTombstone{std::string(it.key().user_key()), it.value(),
                                                  it.key().sequence_number()});
            if (ts_size_ > 0) {
                // begin|ts -> begin|max, with ts kept beside the tombstone.
                std::string& begin = out.back().begin;
                out.back().ts = sstable::DecodeTimestamp(std::string_view(begin).substr(begin.size() - ts_size_));
                begin.replace(begin.size() - ts_size_, ts_size_, ts_size_, '\xff');
            }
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
        if (!MayContain(key)) {
            PerfCount(&PerfContext::memtable_bloom_skips);
            return false;
        }
        PerfCount(&PerfContext::memtables_searched);
        // With timestamps, `key` ends with the read timestamp: the versions
        // are every entry of the same key at or below it.
        const std::string_view match = sstable::StripTimestamp(key, ts_size_);
        for (auto it = table_.lower_bound(InternalKey(key, snapshot, ValueType::kTypeRangeDeletion));
             it.Valid() && sstable::StripTimestamp(it.key().user_key(), ts_size_) == match; ++it) {
            // With timestamps, versions of other timestamps may be newer
            // than the snapshot.
            if (it.key().sequence_number() > snapshot) continue;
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
        if (!MayContain(key)) return GetResult{};
        const InternalKey lookup_key(key, snapshot, kValueTypeForSeek);

        auto it = table_.lower_bound(lookup_key);
        if (it.Valid() && sstable::StripTimestamp(it.key().user_key(), ts_size_) == sstable::StripTimestamp(key, ts_size_)) {
            if (IsPointDeletion(it.key().type())) {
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
        return table_.NodeMemoryUsage() + range_dels_.NodeMemoryUsage() + payload_memory_ +
               (bloom_ ? bloom_->MemoryUsage() : 0);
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

    // False if the memtable surely has no point entry for `key`.
    [[nodiscard]] bool MayContain(std::string_view key) const noexcept {
        return bloom_ == nullptr || bloom_->MayContain(sstable::StripTimestamp(key, ts_size_));
    }
    [[nodiscard]] bool HasBloom() const noexcept { return bloom_ != nullptr; }

private:
    // Heap bytes a std::string of `len` chars allocates (0 when it fits in SSO).
    static size_t HeapBytes(size_t len) noexcept {
        static const size_t kSsoCapacity = std::string().capacity();
        return len > kSsoCapacity ? len + 1 : 0;
    }

    const sstable::Comparator* cmp_ = nullptr;
    size_t ts_size_ = 0;  // cmp_'s timestamp size
    std::unique_ptr<MemTableBloom> bloom_;
    Table table_;
    // Range tombstones: (begin, seq) -> end. Same concurrency rules as table_.
    SkipList<InternalKey, std::string, InternalKeyLess> range_dels_;
    size_t num_range_dels_{0};
    size_t payload_memory_{0};
    SequenceNumber max_seq_{0};
};
