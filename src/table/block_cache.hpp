#pragma once

// Cache of decoded (uncompressed, checksum-verified) SSTable data blocks.
//
// Keyed by (table cache id, block offset): every Table gets its own id from
// NewId(), so blocks of a deleted table are never confused with blocks of a
// newer table that reuses the file name, they just age out.
//
// The cache is split into shards, each an LRU list behind its own mutex, so
// concurrent readers rarely contend. Capacity is in bytes and is split
// evenly between the shards. Values are shared_ptrs: a block evicted while
// an iterator still uses it stays alive until the iterator lets go; it just
// no longer counts against the capacity.
//
// Priorities: index and filter partitions (see table/format.hpp, format v3)
// are inserted at kHigh, data blocks at kLow. Each shard keeps two LRU
// lists. Eviction takes the least recently used low-priority block first,
// so a scan of data blocks can't push out the metadata that every lookup
// needs. High-priority blocks may fill up to `high_priority_ratio` of the
// capacity; past that, the least recently used of them are demoted to the
// front of the low-priority list (they still get a full turn there). When
// nothing is inserted at kHigh, the cache is a plain LRU.
//
// With a CompressedSecondaryCache (table/secondary_cache.hpp), evicted
// blocks go there, compressed, and a miss here is looked up there before
// the caller reads the file.

#include "table/block.hpp"
#include "table/secondary_cache.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <iterator>
#include <unordered_map>
#include <utility>
#include <vector>

namespace sstable {

enum class CachePriority { kLow, kHigh };

struct BlockCacheStats {
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t inserts = 0;
    uint64_t evictions = 0;
    size_t usage = 0;     // bytes currently charged
    size_t capacity = 0;  // bytes
    size_t high_priority_usage = 0;  // part of usage in the high-priority pool
};

class BlockCache {
public:
    static constexpr size_t kNumShards = 16;

    explicit BlockCache(size_t capacity_bytes, double high_priority_ratio = 0.5,
                        std::shared_ptr<CompressedSecondaryCache> secondary = nullptr)
        : capacity_(capacity_bytes), secondary_(std::move(secondary)) {
        if (!(high_priority_ratio >= 0.0 && high_priority_ratio <= 1.0)) {
            throw std::invalid_argument("high_priority_ratio must be in [0, 1]");
        }
        const size_t per_shard = (capacity_bytes + kNumShards - 1) / kNumShards;
        for (auto& shard : shards_) {
            shard.capacity = per_shard;
            shard.high_capacity = static_cast<size_t>(static_cast<double>(per_shard) * high_priority_ratio);
        }
    }

    BlockCache(const BlockCache&) = delete;
    BlockCache& operator=(const BlockCache&) = delete;

    // A fresh id for a table's keys.
    uint64_t NewId() { return next_id_.fetch_add(1, std::memory_order_relaxed) + 1; }

    [[nodiscard]] const std::shared_ptr<CompressedSecondaryCache>& secondary() const noexcept { return secondary_; }

    // The cached block, or nullptr. A hit makes it the most recently used.
    // A miss here that the secondary cache has moves the block back up
    // (`from_secondary`, if given, says so).
    std::shared_ptr<const Block> Lookup(uint64_t id, uint64_t offset, bool* from_secondary = nullptr) {
        if (from_secondary != nullptr) *from_secondary = false;
        if (auto block = LookupPrimary(id, offset)) return block;
        if (!secondary_) return nullptr;
        std::optional<CompressedSecondaryCache::Found> found = secondary_->Lookup(id, offset);
        if (!found) return nullptr;
        std::shared_ptr<const Block> block;
        try {
            block = std::make_shared<const Block>(std::move(found->contents));
        } catch (const std::exception&) {
            return nullptr;  // can't happen for a block that was cached; read the file then
        }
        Insert(id, offset, block, block->size(), found->high_priority ? CachePriority::kHigh : CachePriority::kLow);
        if (from_secondary != nullptr) *from_secondary = true;
        return block;
    }

private:
    std::shared_ptr<const Block> LookupPrimary(uint64_t id, uint64_t offset) {
        Shard& shard = ShardFor(id, offset);
        std::lock_guard lock(shard.mutex);
        auto it = shard.map.find(Key{id, offset});
        if (it == shard.map.end()) {
            ++shard.misses;
            return nullptr;
        }
        Entry& entry = *it->second;
        if (entry.priority == CachePriority::kHigh) {
            // Back to the front of the high-priority list (it may have been
            // demoted).
            shard.high.splice(shard.high.begin(), entry.in_high ? shard.high : shard.low, it->second);
            if (!entry.in_high) {
                entry.in_high = true;
                shard.high_usage += entry.charge;
            }
            DemoteOverflow(shard);
        } else {
            shard.low.splice(shard.low.begin(), shard.low, it->second);
        }
        ++shard.hits;
        return entry.block;
    }

public:

    // Adds (or replaces) a block, charged `charge` bytes, evicting the least
    // recently used blocks of its shard to stay within capacity. A block
    // larger than a whole shard is not cached.
    void Insert(uint64_t id, uint64_t offset, std::shared_ptr<const Block> block, size_t charge,
                CachePriority priority = CachePriority::kLow) {
        std::vector<Entry> evicted;  // handed to the secondary cache after unlocking
        {
            Shard& shard = ShardFor(id, offset);
            std::lock_guard lock(shard.mutex);
            InsertLocked(shard, id, offset, std::move(block), charge, priority, secondary_ ? &evicted : nullptr);
        }
        for (const Entry& e : evicted) {
            secondary_->Insert(e.key.id, e.key.offset, e.block->data(), e.priority == CachePriority::kHigh);
        }
    }

private:
    struct Entry;
    struct Shard;
    void InsertLocked(Shard& shard, uint64_t id, uint64_t offset, std::shared_ptr<const Block> block, size_t charge,
                      CachePriority priority, std::vector<Entry>* evicted) {
        if (charge > shard.capacity) {
            return;
        }
        const Key key{id, offset};
        if (auto it = shard.map.find(key); it != shard.map.end()) {
            Remove(shard, it->second);
            shard.map.erase(it);
        }
        const bool high = priority == CachePriority::kHigh;
        Entry entry{key, std::move(block), charge, priority, high};
        if (high) {
            shard.high.push_front(std::move(entry));
            shard.map.emplace(key, shard.high.begin());
            shard.high_usage += charge;
        } else {
            shard.low.push_front(std::move(entry));
            shard.map.emplace(key, shard.low.begin());
        }
        shard.usage += charge;
        ++shard.inserts;
        DemoteOverflow(shard);
        while (shard.usage > shard.capacity) {
            // Low-priority blocks go first; the high-priority pool only
            // when nothing else is left.
            std::list<Entry>& from = shard.low.empty() ? shard.high : shard.low;
            auto victim = std::prev(from.end());
            shard.map.erase(victim->key);
            if (evicted != nullptr) evicted->push_back(*victim);
            Remove(shard, victim);
            ++shard.evictions;
        }
    }

public:

    [[nodiscard]] BlockCacheStats Stats() const {
        BlockCacheStats s;
        s.capacity = capacity_;
        for (const auto& shard : shards_) {
            std::lock_guard lock(shard.mutex);
            s.hits += shard.hits;
            s.misses += shard.misses;
            s.inserts += shard.inserts;
            s.evictions += shard.evictions;
            s.usage += shard.usage;
            s.high_priority_usage += shard.high_usage;
        }
        return s;
    }

private:
    struct Key {
        uint64_t id;
        uint64_t offset;
        bool operator==(const Key&) const = default;
    };
    struct KeyHash {
        size_t operator()(const Key& k) const noexcept {
            // 64-bit mix of both halves (splitmix64 finalizer).
            uint64_t x = k.id * 0x9E3779B97F4A7C15ULL ^ k.offset;
            x ^= x >> 30;
            x *= 0xBF58476D1CE4E5B9ULL;
            x ^= x >> 27;
            x *= 0x94D049BB133111EBULL;
            x ^= x >> 31;
            return static_cast<size_t>(x);
        }
    };
    struct Entry {
        Key key;
        std::shared_ptr<const Block> block;
        size_t charge;
        CachePriority priority;
        bool in_high;  // lives in Shard::high and is charged to its pool
    };
    struct Shard {
        mutable std::mutex mutex;
        // Front = most recently used. Demoted high-priority blocks live in
        // `low` until their next hit.
        std::list<Entry> high;
        std::list<Entry> low;
        std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> map;
        size_t capacity = 0;
        size_t high_capacity = 0;
        size_t usage = 0;
        size_t high_usage = 0;
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t inserts = 0;
        uint64_t evictions = 0;
    };

    // Unlinks an entry (its map slot is the caller's).
    static void Remove(Shard& shard, std::list<Entry>::iterator it) {
        shard.usage -= it->charge;
        if (it->in_high) {
            shard.high_usage -= it->charge;
            shard.high.erase(it);
        } else {
            shard.low.erase(it);
        }
    }

    // Moves the least recently used high-priority blocks past the pool's
    // share to the front of the low-priority list.
    static void DemoteOverflow(Shard& shard) {
        while (shard.high_usage > shard.high_capacity && !shard.high.empty()) {
            auto it = std::prev(shard.high.end());
            it->in_high = false;
            shard.high_usage -= it->charge;
            shard.low.splice(shard.low.begin(), shard.high, it);
        }
    }

    Shard& ShardFor(uint64_t id, uint64_t offset) {
        // Top bits pick the shard; the map buckets use the low bits.
        return shards_[(KeyHash{}(Key{id, offset}) >> 32) % kNumShards];
    }

    const size_t capacity_;
    const std::shared_ptr<CompressedSecondaryCache> secondary_;
    std::atomic<uint64_t> next_id_{0};
    Shard shards_[kNumShards];
};

}  // namespace sstable
