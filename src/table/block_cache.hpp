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

#include "table/block.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace sstable {

struct BlockCacheStats {
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t inserts = 0;
    uint64_t evictions = 0;
    size_t usage = 0;     // bytes currently charged
    size_t capacity = 0;  // bytes
};

class BlockCache {
public:
    static constexpr size_t kNumShards = 16;

    explicit BlockCache(size_t capacity_bytes) : capacity_(capacity_bytes) {
        const size_t per_shard = (capacity_bytes + kNumShards - 1) / kNumShards;
        for (auto& shard : shards_) shard.capacity = per_shard;
    }

    BlockCache(const BlockCache&) = delete;
    BlockCache& operator=(const BlockCache&) = delete;

    // A fresh id for a table's keys.
    uint64_t NewId() { return next_id_.fetch_add(1, std::memory_order_relaxed) + 1; }

    // The cached block, or nullptr. A hit makes it the most recently used.
    std::shared_ptr<const Block> Lookup(uint64_t id, uint64_t offset) {
        Shard& shard = ShardFor(id, offset);
        std::lock_guard lock(shard.mutex);
        auto it = shard.map.find(Key{id, offset});
        if (it == shard.map.end()) {
            ++shard.misses;
            return nullptr;
        }
        shard.lru.splice(shard.lru.begin(), shard.lru, it->second);  // move to front
        ++shard.hits;
        return it->second->block;
    }

    // Adds (or replaces) a block, charged `charge` bytes, evicting the least
    // recently used blocks of its shard to stay within capacity. A block
    // larger than a whole shard is not cached.
    void Insert(uint64_t id, uint64_t offset, std::shared_ptr<const Block> block, size_t charge) {
        Shard& shard = ShardFor(id, offset);
        std::lock_guard lock(shard.mutex);
        if (charge > shard.capacity) {
            return;
        }
        const Key key{id, offset};
        if (auto it = shard.map.find(key); it != shard.map.end()) {
            shard.usage -= it->second->charge;
            shard.lru.erase(it->second);
            shard.map.erase(it);
        }
        shard.lru.push_front(Entry{key, std::move(block), charge});
        shard.map.emplace(key, shard.lru.begin());
        shard.usage += charge;
        ++shard.inserts;
        while (shard.usage > shard.capacity) {
            Entry& victim = shard.lru.back();
            shard.usage -= victim.charge;
            shard.map.erase(victim.key);
            shard.lru.pop_back();
            ++shard.evictions;
        }
    }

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
    };
    struct Shard {
        mutable std::mutex mutex;
        std::list<Entry> lru;  // front = most recently used
        std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> map;
        size_t capacity = 0;
        size_t usage = 0;
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t inserts = 0;
        uint64_t evictions = 0;
    };

    Shard& ShardFor(uint64_t id, uint64_t offset) {
        // Top bits pick the shard; the map buckets use the low bits.
        return shards_[(KeyHash{}(Key{id, offset}) >> 32) % kNumShards];
    }

    const size_t capacity_;
    std::atomic<uint64_t> next_id_{0};
    Shard shards_[kNumShards];
};

}  // namespace sstable
