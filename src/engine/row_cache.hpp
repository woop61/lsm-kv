#pragma once

// Row cache (Options::row_cache): what one table holds for one user key.
//
// A point lookup that reaches a table normally probes its filter, then
// finds and reads a data block (through the block cache, which keeps the
// decompressed block) and searches it. The row cache skips all of that for
// keys looked up again: per (database, table file, user key) it keeps every
// version of the key in the table, or that there is none. Tables never
// change, so an entry never goes stale; one whose table is gone just ages
// out. Every version is kept, not only the newest, so the entry serves
// lookups at any snapshot.
//
// Sharded LRU, capacity in bytes (keys, values and a fixed overhead per
// entry), like sstable::BlockCache. One cache may be shared by several
// databases: each takes its own id from NewId().

#include "engine/coding.hpp"
#include "engine/internal_key.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

struct RowCacheStats {
    uint64_t hits = 0;
    uint64_t misses = 0;
    uint64_t inserts = 0;
    uint64_t evictions = 0;
    size_t usage = 0;
    size_t capacity = 0;
};

class RowCache {
public:
    static constexpr size_t kNumShards = 16;
    static constexpr size_t kEntryOverhead = 96;  // list node, map slot, strings

    explicit RowCache(size_t capacity_bytes) : capacity_(capacity_bytes) {
        for (auto& shard : shards_) shard.capacity = (capacity_bytes + kNumShards - 1) / kNumShards;
    }
    RowCache(const RowCache&) = delete;
    RowCache& operator=(const RowCache&) = delete;

    uint64_t NewId() { return next_id_.fetch_add(1, std::memory_order_relaxed) + 1; }

    static std::string MakeKey(uint64_t db_id, uint64_t file_number, std::string_view user_key) {
        std::string key;
        key.reserve(16 + user_key.size());
        coding::PutFixed64(key, db_id);
        coding::PutFixed64(key, file_number);
        key.append(user_key);
        return key;
    }

    // The cached versions (see Encode), or nullptr.
    std::shared_ptr<const std::string> Lookup(const std::string& key) {
        Shard& shard = ShardFor(key);
        std::lock_guard lock(shard.mutex);
        auto it = shard.map.find(key);
        if (it == shard.map.end()) {
            ++shard.misses;
            return nullptr;
        }
        shard.lru.splice(shard.lru.begin(), shard.lru, it->second);
        ++shard.hits;
        return it->second->value;
    }

    void Insert(const std::string& key, std::string value) {
        const size_t charge = key.size() + value.size() + kEntryOverhead;
        Shard& shard = ShardFor(key);
        std::lock_guard lock(shard.mutex);
        if (charge > shard.capacity) return;
        if (auto it = shard.map.find(key); it != shard.map.end()) {
            shard.usage -= it->second->charge;
            const auto node = it->second;
            shard.map.erase(it);
            shard.lru.erase(node);
        }
        shard.lru.push_front(Entry{key, std::make_shared<const std::string>(std::move(value)), charge});
        shard.map.emplace(shard.lru.front().key, shard.lru.begin());
        shard.usage += charge;
        ++shard.inserts;
        while (shard.usage > shard.capacity) {
            auto victim = std::prev(shard.lru.end());
            shard.usage -= victim->charge;
            shard.map.erase(victim->key);
            shard.lru.erase(victim);
            ++shard.evictions;
        }
    }

    [[nodiscard]] RowCacheStats Stats() const {
        RowCacheStats s;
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

    // Versions of a key, newest first: per version type (1 byte), sequence
    // (fixed64), varint32 value length, value. Empty: the table has none.
    static void AppendVersion(std::string& out, ValueType type, SequenceNumber seq, std::string_view value) {
        out.push_back(static_cast<char>(type));
        coding::PutFixed64(out, seq);
        coding::PutVarint32(out, static_cast<uint32_t>(value.size()));
        out.append(value);
    }
    // Calls fn(type, seq, value) for each version until it returns true.
    template <typename Fn>
    static bool ForEachVersion(std::string_view encoded, Fn&& fn) {
        while (!encoded.empty()) {
            const auto type = static_cast<ValueType>(static_cast<uint8_t>(encoded[0]));
            const SequenceNumber seq = coding::DecodeFixed64(encoded.data() + 1);
            encoded.remove_prefix(9);
            const auto len = coding::GetVarint32(encoded);
            const std::string_view value = encoded.substr(0, *len);
            encoded.remove_prefix(*len);
            if (fn(type, seq, value)) return true;
        }
        return false;
    }

private:
    struct Entry {
        std::string key;
        std::shared_ptr<const std::string> value;
        size_t charge;
    };
    struct Shard {
        mutable std::mutex mutex;
        std::list<Entry> lru;  // front = most recently used
        std::unordered_map<std::string_view, std::list<Entry>::iterator> map;  // keys point into lru
        size_t capacity = 0;
        size_t usage = 0;
        uint64_t hits = 0, misses = 0, inserts = 0, evictions = 0;
    };
    Shard& ShardFor(const std::string& key) {
        return shards_[std::hash<std::string>{}(key) % kNumShards];
    }

    const size_t capacity_;
    std::atomic<uint64_t> next_id_{0};
    std::array<Shard, kNumShards> shards_;
};
