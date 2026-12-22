#pragma once

// Column families: named, independent keyspaces inside one database.
//
// Every column family has its own memtables, its own LSM tree (levels of
// tables) and its own compaction settings, merge operator and compaction
// filter. They share the WAL, the sequence counter (so snapshots and
// WriteBatches span all of them), the background threads, the table and
// block caches and the MANIFEST.
//
// The "default" column family (id 0) always exists and is what the DB
// methods without a column family argument use.
//
//   auto* users = db->CreateColumnFamily("users", {});
//   WriteBatch batch;
//   batch.Put(users, "alice", "...");
//   batch.Put("index:alice", "users");     // default column family
//   db->Write({}, batch);                  // atomic across both
//   db->Get({}, users, "alice");
//
// A memtable is frozen when it is full; that starts a new WAL for every
// column family, but only the full one is flushed. A WAL is deleted once
// every column family has flushed the data it holds (each column family
// remembers the oldest WAL it still needs: its "log number"). A column
// family that is written rarely would keep old WALs alive, so once the live
// WALs exceed Options::max_total_wal_size the column families holding the
// oldest one are flushed.

#include "engine/compaction_filter.hpp"
#include "engine/merge_operator.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

inline constexpr uint32_t kDefaultColumnFamilyId = 0;
inline constexpr std::string_view kDefaultColumnFamilyName = "default";

// How a column family's tables are compacted.
enum class CompactionStyle {
    // Levels of geometrically growing size (see CompactionOptions); each
    // level is one sorted run split into many small tables, and data moves
    // down one level at a time. Lowest space and read amplification.
    kLevel,
    // Universal (tiered): every L0 table and every non-empty deeper level is
    // a "sorted run"; compaction merges a few whole runs of similar size
    // into one. Writes each byte fewer times than leveled compaction, at the
    // cost of more runs to read and up to max_size_amplification_percent of
    // extra space. See UniversalCompactionOptions.
    kUniversal,
    // FIFO: tables stay in level 0 and are never merged; once they add up to
    // more than FifoCompactionOptions::max_table_files_size, or are older
    // than its ttl_seconds, the oldest are deleted. For data that is only
    // useful while it is recent (logs, metrics, caches): writes cost one
    // flush, and the oldest data disappears without any rewriting. Reads
    // check every table that may hold the key, so keep the table count
    // modest (large write buffers) and use bloom filters.
    kFifo,
};

// Settings for CompactionStyle::kFifo.
//
// Age order: level-0 tables newest first by sequence number. Tables left in
// deeper levels (a column family switched from another style) count as
// older than every L0 table, the deepest level oldest, and are dropped
// first.
struct FifoCompactionOptions {
    // Delete the oldest tables while the column family's tables add up to
    // more than this. Must be > 0.
    uint64_t max_table_files_size = 1ull << 30;
    // Also delete tables created more than this many seconds ago (0: no age
    // limit). A table's creation time is recorded in the manifest when it is
    // written (Options::now_seconds); tables written before that was
    // recorded, or rebuilt by DB::Repair, have none and only the size limit
    // applies to them. Checked after flushes, on CompactRange, and every
    // Options::periodic_work_interval while the DB is idle.
    uint64_t ttl_seconds = 0;
    // Merge small level-0 tables so reads don't probe hundreds of them:
    // once at least level0_file_num_compaction_trigger tables are smaller
    // than target_file_size, the newest consecutive small tables are merged
    // (until their sizes add up to target_file_size) into level 0. Only
    // when nothing has to be deleted. A merged table keeps the oldest
    // creation time of its inputs, so the TTL may drop newer data a little
    // early, never late.
    bool allow_compaction = false;
};

// Settings for CompactionStyle::kUniversal. The sorted runs are taken
// newest first (L0 tables newest first, then levels 1, 2, ...). Nothing
// happens while there are fewer than level0_file_num_compaction_trigger
// runs. Then, in order:
//   1. Space: if the runs other than the oldest add up to at least
//      max_size_amplification_percent of the oldest, everything is merged
//      into the last level.
//   2. Size ratio: the newest window of runs where each next (older) run is
//      at most (100 + size_ratio)% of the window so far, with at least
//      min_merge_width and at most max_merge_width runs, is merged.
//   3. Run count: otherwise the adjacent runs with the fewest bytes are
//      merged, as many as it takes for fewer than
//      level0_file_num_compaction_trigger runs to remain.
// The output goes to the level right above the next older run (or level 0
// if that run is an L0 table, or the last level if the oldest run is
// merged); it is never above the oldest input run.
//
// The trigger bounds read amplification, and it must leave room: the newest
// run absorbs one flush at a time once every slot holds a much bigger run,
// so with a data set hundreds of times the write buffer a trigger of 8 or
// more writes far less than 4 (see docs/BENCHMARKS.md).
struct UniversalCompactionOptions {
    int size_ratio = 1;
    int min_merge_width = 2;
    int max_merge_width = 1 << 20;
    int max_size_amplification_percent = 200;
};

class ColumnFamilyData;

// A column family of an open DB. Owned by the DB and valid until the DB is
// closed, even after the column family is dropped (it then throws on use).
class ColumnFamilyHandle {
public:
    [[nodiscard]] uint32_t id() const noexcept { return id_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }

    ColumnFamilyHandle(const ColumnFamilyHandle&) = delete;
    ColumnFamilyHandle& operator=(const ColumnFamilyHandle&) = delete;

private:
    friend class ColumnFamilyData;
    ColumnFamilyHandle(uint32_t id, std::string name, ColumnFamilyData* cfd)
        : id_(id), name_(std::move(name)), cfd_(cfd) {}

    uint32_t id_;
    std::string name_;

public:
    // For the DB: the state behind the handle.
    [[nodiscard]] ColumnFamilyData* data() const noexcept { return cfd_; }

private:
    ColumnFamilyData* cfd_;
};
