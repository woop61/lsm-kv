#pragma once

// Cache of open SSTables, bounded by a number of tables (= file
// descriptors), so a large database does not run into the process limit on
// open files (RLIMIT_NOFILE).
//
// A live table is opened when first needed and stays open until the cache
// is full; then the least recently used table is closed. The next read of a
// closed table opens it again (one open + footer/index/filter read). Values
// are shared_ptrs: a table evicted while an iterator or a lookup still uses
// it stays open until that reader lets go, so the limit is soft by however
// many tables readers hold at that moment.
//
// Each table number keeps the block-cache id it got the first time it was
// opened, so blocks cached before an eviction still hit after a reopen.

#include "table/flush.hpp"
#include "table/format.hpp"
#include "table/table.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

struct TableCacheStats {
    uint64_t hits = 0;        // lookups that found the table open
    uint64_t opens = 0;       // tables opened (first use or after eviction)
    uint64_t evictions = 0;   // tables closed to stay within capacity
    size_t open_tables = 0;   // tables the cache holds open right now
    size_t capacity = 0;
};

class TableCache {
public:
    TableCache(std::filesystem::path dir, sstable::Options options, size_t capacity)
        : dir_(std::move(dir)), options_(std::move(options)), capacity_(capacity == 0 ? 1 : capacity) {}

    TableCache(const TableCache&) = delete;
    TableCache& operator=(const TableCache&) = delete;

    // The open table `number`, opening it if needed. Throws what
    // sstable::Table::Open throws (I/O error, corruption).
    // `path`: where the file is, if not dir/NNNNNN.sst.
    std::shared_ptr<const sstable::Table> Get(uint64_t number, const std::filesystem::path& path = {}) {
        uint64_t cache_id = 0;
        {
            std::lock_guard lock(mutex_);
            if (auto it = map_.find(number); it != map_.end()) {
                lru_.splice(lru_.begin(), lru_, it->second);
                ++hits_;
                return it->second->table;
            }
            if (auto it = cache_ids_.find(number); it != cache_ids_.end()) cache_id = it->second;
        }

        // Open without the lock: a slow disk must not block hits on other tables.
        std::shared_ptr<const sstable::Table> table =
                sstable::Table::Open(path.empty() ? sstable::TableFileName(dir_, number) : path, options_, cache_id);

        std::lock_guard lock(mutex_);
        ++opens_;
        cache_ids_.emplace(number, table->CacheId());
        if (auto it = map_.find(number); it != map_.end()) {
            // Another thread opened it meanwhile; use theirs, close ours.
            lru_.splice(lru_.begin(), lru_, it->second);
            return it->second->table;
        }
        lru_.push_front(Entry{number, table});
        map_.emplace(number, lru_.begin());
        while (lru_.size() > capacity_) {
            map_.erase(lru_.back().number);
            lru_.pop_back();
            ++evictions_;
        }
        return table;
    }

    // Forgets table `number` (its file is being deleted). Readers that hold
    // it keep it open until they let go.
    void Evict(uint64_t number) {
        std::lock_guard lock(mutex_);
        if (auto it = map_.find(number); it != map_.end()) {
            lru_.erase(it->second);
            map_.erase(it);
        }
        cache_ids_.erase(number);
    }

    [[nodiscard]] bool IsOpen(uint64_t number) const {
        std::lock_guard lock(mutex_);
        return map_.contains(number);
    }

    // Index and filter bytes the open tables hold in memory (see
    // sstable::Table::PinnedMetadataBytes).
    [[nodiscard]] uint64_t PinnedMetadataBytes() const {
        std::lock_guard lock(mutex_);
        uint64_t bytes = 0;
        for (const Entry& e : lru_) bytes += e.table->PinnedMetadataBytes();
        return bytes;
    }

    [[nodiscard]] TableCacheStats Stats() const {
        std::lock_guard lock(mutex_);
        return TableCacheStats{hits_, opens_, evictions_, lru_.size(), capacity_};
    }

    [[nodiscard]] const sstable::Options& options() const noexcept { return options_; }

private:
    struct Entry {
        uint64_t number;
        std::shared_ptr<const sstable::Table> table;
    };

    const std::filesystem::path dir_;
    const sstable::Options options_;
    const size_t capacity_;

    mutable std::mutex mutex_;
    std::list<Entry> lru_;  // front = most recently used
    std::unordered_map<uint64_t, std::list<Entry>::iterator> map_;
    std::unordered_map<uint64_t, uint64_t> cache_ids_;  // live tables seen so far
    uint64_t hits_ = 0;
    uint64_t opens_ = 0;
    uint64_t evictions_ = 0;
};
