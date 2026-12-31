#pragma once

// Per-thread counters of what this thread's operations did (PerfContext).
//
//   SetPerfLevel(PerfLevel::kEnableCount);
//   GetPerfContext()->Reset();
//   db->Get({}, "key");
//   std::puts(GetPerfContext()->ToString().c_str());
//
// Off by default (PerfLevel::kDisabled), when counting costs one
// thread-local load per event. Counts accumulate until Reset(). Work done
// on other threads (background flushes and compactions, other writers'
// group commits) counts on those threads, not on the caller's.

#include <cstdint>
#include <string>

enum class PerfLevel { kDisabled, kEnableCount };

struct PerfContext {
    // Point lookups (Get, MultiGet, GetEntity, GetMergeOperands).
    uint64_t memtables_searched = 0;      // memtables whose skiplist was searched
    uint64_t memtable_bloom_skips = 0;    // memtables skipped by their Bloom filter
    uint64_t tables_probed = 0;           // tables a lookup reached (after level key ranges)
    uint64_t filter_checks = 0;           // table filter probes
    uint64_t filter_useful = 0;           // ...that ruled the key out
    uint64_t row_cache_hits = 0;
    uint64_t row_cache_misses = 0;
    // Blocks (lookups and iterators).
    uint64_t block_cache_hits = 0;        // data, index and filter partitions
    uint64_t block_cache_misses = 0;
    uint64_t secondary_cache_hits = 0;    // misses above that the compressed tier had
    uint64_t block_reads = 0;             // blocks read from table files
    uint64_t block_read_bytes = 0;        // bytes read from table files for them
    uint64_t block_memo_hits = 0;         // MultiGet keys served from the block the previous key used
    // Iterators.
    uint64_t internal_keys_skipped = 0;   // versions stepped over: newer than the snapshot, or older than the shown one
    uint64_t tombstones_skipped = 0;      // point tombstones and range-deleted entries stepped over

    void Reset() { *this = PerfContext{}; }
    [[nodiscard]] std::string ToString() const {
        std::string s;
        auto add = [&s](const char* name, uint64_t v) {
            if (v == 0) return;
            if (!s.empty()) s += ", ";
            s += name;
            s += " = ";
            s += std::to_string(v);
        };
        add("memtables_searched", memtables_searched);
        add("memtable_bloom_skips", memtable_bloom_skips);
        add("tables_probed", tables_probed);
        add("filter_checks", filter_checks);
        add("filter_useful", filter_useful);
        add("row_cache_hits", row_cache_hits);
        add("row_cache_misses", row_cache_misses);
        add("block_cache_hits", block_cache_hits);
        add("block_cache_misses", block_cache_misses);
        add("secondary_cache_hits", secondary_cache_hits);
        add("block_reads", block_reads);
        add("block_read_bytes", block_read_bytes);
        add("block_memo_hits", block_memo_hits);
        add("internal_keys_skipped", internal_keys_skipped);
        add("tombstones_skipped", tombstones_skipped);
        return s;
    }
};

namespace perf_detail {
inline thread_local PerfLevel level = PerfLevel::kDisabled;
inline thread_local PerfContext context;
}  // namespace perf_detail

inline void SetPerfLevel(PerfLevel level) noexcept { perf_detail::level = level; }
[[nodiscard]] inline PerfLevel GetPerfLevel() noexcept { return perf_detail::level; }
// This thread's counters.
[[nodiscard]] inline PerfContext* GetPerfContext() noexcept { return &perf_detail::context; }

// Adds `n` to a counter if this thread counts.
inline void PerfCount(uint64_t PerfContext::*counter, uint64_t n = 1) noexcept {
    if (perf_detail::level != PerfLevel::kDisabled) perf_detail::context.*counter += n;
}
