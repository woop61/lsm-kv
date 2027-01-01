#pragma once

// EventListener: callbacks for what the database does in the background,
// for metrics, alerts and logs (Options::listeners).
//
// Callbacks run on the thread that did the work (a background thread, or
// the writer that hit a stall), possibly with some of the DB's internal
// locks held. So they must be quick, must not throw, and must not call
// back into the database, except for reads (Get, GetProperty and the
// statistics getters). In particular never write, Flush, compact, or close
// the DB from a callback: that can deadlock.

#include "engine/internal_key.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

struct FlushJobInfo {
    std::string column_family;   // its name
    uint64_t table_number = 0;   // 0 if the memtable flushed to nothing
    uint64_t file_size = 0;
    uint64_t entries = 0;
    uint64_t wal_number = 0;     // the oldest WAL the memtable's data was in
    std::chrono::microseconds duration{0};
};

struct CompactionJobInfo {
    std::string column_family;   // its name
    bool universal = false;      // a universal-style compaction (whole sorted runs)
    int level = 0;
    int output_level = 0;
    bool trivial_move = false;   // a table relabelled to the next level, no I/O
    bool deletion = false;       // FIFO: input_tables deleted, nothing written
    bool manual = false;         // CompactRange / CompactLevel
    std::vector<uint64_t> input_tables;
    std::vector<uint64_t> output_tables;
    uint64_t bytes_read = 0;
    uint64_t bytes_written = 0;
    uint64_t entries_dropped = 0;
    size_t subcompactions = 0;   // key ranges it ran as in parallel (1: whole; 0: trivial move)
    std::chrono::microseconds duration{0};
};

enum class WriteStallCondition {
    kNormal,   // writes go through
    kDelayed,  // each write is slowed down (level-0 slowdown trigger)
    kStopped,  // writes wait for a flush or compaction
};

inline const char* WriteStallConditionName(WriteStallCondition c) {
    switch (c) {
        case WriteStallCondition::kNormal:
            return "normal";
        case WriteStallCondition::kDelayed:
            return "delayed";
        case WriteStallCondition::kStopped:
            return "stopped";
    }
    return "?";
}

class EventListener {
public:
    virtual ~EventListener() = default;

    // A memtable is now a table (committed to the manifest).
    virtual void OnFlushCompleted(const FlushJobInfo& /*info*/) {}
    // A compaction committed.
    virtual void OnCompactionCompleted(const CompactionJobInfo& /*info*/) {}
    // A background flush or compaction failed (it is retried) or a write
    // stalled because of one. `read_only` is true once the failure made the
    // database read-only (see DB::IsReadOnly).
    virtual void OnBackgroundError(const std::string& /*what*/, bool /*read_only*/) {}
    // The database became read-only after a failed WAL or manifest write.
    virtual void OnReadOnly(const std::string& /*reason*/) {}
    // DB::Resume() (called by the application or automatically) made the
    // database writable again after it became read-only for `reason`.
    virtual void OnResumed(const std::string& /*reason*/) {}
    // Writers went from one stall condition to another.
    virtual void OnWriteStallChanged(WriteStallCondition /*from*/, WriteStallCondition /*to*/) {}
    // IngestExternalFiles() committed.
    virtual void OnExternalFilesIngested(const std::vector<uint64_t>& /*tables*/, SequenceNumber /*sequence*/) {}
};
