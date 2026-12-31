#pragma once

// Second tier for the block cache: blocks the BlockCache evicts are kept
// here compressed, so the same memory holds several times more of them.
// A BlockCache miss looks here before reading the file; a hit decompresses
// the block and puts it back into the BlockCache. The compressed copy stays
// here (until it ages out), so evicting the block again costs no second
// compression: compressing is the expensive half (snappy compresses about
// three times slower than it decompresses).
//
// Worth it when the working set is somewhat larger than the BlockCache and
// reads come from a slow device or the OS page cache is small: a hit costs a
// decompression (snappy: a few microseconds for a 4 KiB block) instead of a
// file read, checksum and decompression of the table's own codec. Blocks
// that don't shrink by an eighth are stored as they are.
//
// Same layout as the BlockCache: shards, each an LRU list behind a mutex,
// keyed by (table cache id, block offset). Capacity counts the stored bytes
// plus a fixed overhead per entry.

#include "table/compression.hpp"
#include "table/format.hpp"

#include <cstddef>
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace sstable {

struct SecondaryCacheStats {
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t inserts = 0;
    uint64_t evictions = 0;
    uint64_t refreshes = 0;    // evicted again while still here: not compressed again
    size_t usage = 0;          // bytes charged (stored bytes + overhead)
    size_t capacity = 0;
    size_t uncompressed_bytes = 0;  // what the stored blocks hold decompressed
};

class CompressedSecondaryCache {
public:
    // Charged per entry on top of its bytes (list node, map slot, key).
    static constexpr size_t kEntryOverhead = 96;

    // `compression`: the codec blocks are stored with; must be available in
    // this build (kNone keeps them as they are, which only makes sense to
    // test or measure).
    explicit CompressedSecondaryCache(size_t capacity_bytes, CompressionType compression = DefaultCompression())
        : capacity_(capacity_bytes), compression_(compression) {
        if (!CompressionSupported(compression)) {
            throw std::invalid_argument("CompressedSecondaryCache: codec not available in this build");
        }
        for (auto& shard : shards_) shard.capacity = (capacity_bytes + kNumShards - 1) / kNumShards;
    }
    CompressedSecondaryCache(const CompressedSecondaryCache&) = delete;
    CompressedSecondaryCache& operator=(const CompressedSecondaryCache&) = delete;

    [[nodiscard]] CompressionType compression() const noexcept { return compression_; }

    // Stores a block's contents (compressed outside the shard's lock). A
    // block it already holds (blocks never change under their key) just
    // becomes the most recent again: no second compression.
    void Insert(uint64_t id, uint64_t offset, std::string_view contents, bool high_priority) {
        {
            Shard& shard = ShardFor(id, offset);
            std::lock_guard lock(shard.mutex);
            if (auto it = shard.map.find(Key{id, offset}); it != shard.map.end()) {
                shard.lru.splice(shard.lru.begin(), shard.lru, it->second);
                ++shard.refreshes;
                return;
            }
        }
        std::string stored;
        bool compressed = false;
        if (compression_ != CompressionType::kNone && Compress(compression_, contents, 1, stored) &&
            stored.size() < contents.size() - contents.size() / 8) {
            compressed = true;
        } else {
            stored.assign(contents);
        }
        const size_t charge = stored.size() + kEntryOverhead;
        Shard& shard = ShardFor(id, offset);
        std::lock_guard lock(shard.mutex);
        if (charge > shard.capacity) return;
        const Key key{id, offset};
        if (auto it = shard.map.find(key); it != shard.map.end()) {
            Unlink(shard, it->second);
            shard.map.erase(it);
        }
        shard.lru.push_front(Entry{key, std::move(stored), contents.size(), charge, compressed, high_priority});
        shard.map.emplace(key, shard.lru.begin());
        shard.usage += charge;
        shard.uncompressed += contents.size();
        ++shard.inserts;
        while (shard.usage > shard.capacity) {
            auto victim = std::prev(shard.lru.end());
            shard.map.erase(victim->key);
            Unlink(shard, victim);
            ++shard.evictions;
        }
    }

    struct Found {
        std::string contents;  // decompressed
        bool high_priority = false;
    };
    // The block's contents (decompressed), or nullopt. The compressed copy
    // stays: when the block cache evicts the block again, Insert finds it
    // and skips compressing it a second time.
    std::optional<Found> Lookup(uint64_t id, uint64_t offset) {
        std::string stored;
        bool compressed = false;
        Found found;
        {
            Shard& shard = ShardFor(id, offset);
            std::lock_guard lock(shard.mutex);
            auto it = shard.map.find(Key{id, offset});
            if (it == shard.map.end()) {
                ++shard.misses;
                return std::nullopt;
            }
            ++shard.hits;
            const Entry& entry = *it->second;
            found.high_priority = entry.high_priority;
            compressed = entry.compressed;
            if (compressed) {
                stored = entry.stored;  // decompressed outside the lock
            } else {
                found.contents = entry.stored;
            }
        }
        if (compressed) found.contents = Uncompress(compression_, stored);
        return found;
    }

    [[nodiscard]] SecondaryCacheStats Stats() const {
        SecondaryCacheStats s;
        s.capacity = capacity_;
        for (const auto& shard : shards_) {
            std::lock_guard lock(shard.mutex);
            s.hits += shard.hits;
            s.misses += shard.misses;
            s.inserts += shard.inserts;
            s.evictions += shard.evictions;
            s.refreshes += shard.refreshes;
            s.usage += shard.usage;
            s.uncompressed_bytes += shard.uncompressed;
        }
        return s;
    }

private:
    static constexpr size_t kNumShards = 16;
    struct Key {
        uint64_t id = 0;
        uint64_t offset = 0;
        bool operator==(const Key&) const = default;
    };
    struct KeyHash {
        size_t operator()(const Key& k) const noexcept {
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
        std::string stored;
        size_t uncompressed = 0;
        size_t charge = 0;
        bool compressed = false;
        bool high_priority = false;
    };
    struct Shard {
        mutable std::mutex mutex;
        std::list<Entry> lru;  // front = most recently inserted
        std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> map;
        size_t capacity = 0;
        size_t usage = 0;
        size_t uncompressed = 0;
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t inserts = 0;
        uint64_t evictions = 0;
        uint64_t refreshes = 0;
    };
    static void Unlink(Shard& shard, std::list<Entry>::iterator it) {
        shard.usage -= it->charge;
        shard.uncompressed -= it->uncompressed;
        shard.lru.erase(it);
    }
    Shard& ShardFor(uint64_t id, uint64_t offset) { return shards_[(KeyHash{}(Key{id, offset}) >> 32) % kNumShards]; }

    const size_t capacity_;
    const CompressionType compression_;
    Shard shards_[kNumShards];
};

}  // namespace sstable
