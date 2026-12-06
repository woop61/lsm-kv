#pragma once

#include "engine/compaction.hpp"
#include "engine/db_iterator.hpp"
#include "engine/internal_key.hpp"
#include "engine/manifest.hpp"
#include "engine/memtable.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "table/format.hpp"
#include "table/table.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

struct Options {
    // Create the database directory if it does not exist.
    bool create_if_missing = true;
    // Fail Open() if a database already exists in the directory.
    bool error_if_exists = false;
    // Once the active memtable reaches this many (approximate) bytes, it is
    // frozen into an immutable memtable and a new WAL file is started.
    size_t write_buffer_size = 4 * 1024 * 1024;
    // Once the MANIFEST grows past this size, the next edit is written to a
    // fresh manifest that starts with a snapshot of the current state.
    uint64_t max_manifest_file_size = 64 * 1024 * 1024;
    // Block size, bloom filter, checksum and fsync settings for SSTables.
    sstable::Options table_options{};
    // Level sizes, L0 trigger and output file size for compaction.
    CompactionOptions compaction{};
    // Don't compact after flushes / on Open(). CompactRange() still works.
    bool disable_auto_compactions = false;

    // Testing only. Called with the name of each step of the flush and
    // recovery protocols (see db.cpp, "FaultPoint"). Throwing from it
    // simulates a crash right before that step: the step and everything
    // after it does not happen. Leave empty in production.
    std::function<void(std::string_view point)> fault_injection_hook;
};

struct WriteOptions {
    // fdatasync() the WAL before the write returns. Without it a write
    // survives a process crash but may be lost on an OS crash / power loss.
    bool sync = false;
};

struct ReadOptions {
    // Read the state as of this sequence number. Defaults to the latest.
    //
    // Use the sequence() of a Snapshot from DB::GetSnapshot(): compaction
    // keeps every version a live Snapshot can see. A bare sequence number
    // that no Snapshot protects may read data that compaction has already
    // merged away (older versions dropped).
    std::optional<SequenceNumber> snapshot;

    // Iterators only: key range [lower_bound, upper_bound). Keys outside are
    // never returned, scans stop at the bounds, and tables entirely outside
    // the range are not read.
    std::optional<std::string> lower_bound;
    std::optional<std::string> upper_bound;
};

// A consistent point-in-time view, see DB::GetSnapshot().
class Snapshot {
public:
    explicit Snapshot(SequenceNumber sequence) : sequence_(sequence) {}
    [[nodiscard]] SequenceNumber sequence() const noexcept { return sequence_; }

private:
    SequenceNumber sequence_;
};

// Counters since Open(), for tests and metrics.
struct CompactionStats {
    uint64_t compactions = 0;       // merge compactions (files rewritten)
    uint64_t trivial_moves = 0;     // tables moved to the next level as-is
    uint64_t failed = 0;            // automatic compactions that threw (retried later)
    uint64_t bytes_read = 0;
    uint64_t bytes_written = 0;
    uint64_t entries_dropped = 0;   // shadowed versions + obsolete tombstones
};

// Thrown when writes are rejected because an earlier WAL write failed and
// the log may now contain a partial record.
class DbWriteError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Embedded key-value store (LSM tree).
//
// Files in the database directory (one counter numbers WALs, tables and
// manifests):
//   NNNNNN.log      write-ahead log of one memtable
//   NNNNNN.sst      immutable sorted table; its level is in the manifest
//   MANIFEST-NNNNNN log of VersionEdits: live tables, oldest live WAL,
//                   next file number, last sequence
//   CURRENT         name of the live manifest
//   LOCK            flock()ed while the DB is open
//
// Write path: WAL append -> active memtable. A full memtable is frozen
// (new WAL started) and flushed: SSTable written atomically, a VersionEdit
// adding it and advancing the log number is synced to the manifest, then
// the table becomes readable and the WAL is deleted.
//
// Read path: active memtable, immutable memtables newest first, then the
// current Version: L0 tables newest first, then one table per deeper level.
// The first entry found wins; a tombstone ends the search.
//
// Compaction (see compaction.hpp): after a flush, while a level is over
// budget (L0: too many tables; L1+: too many bytes), its tables are merged
// with the overlapping tables of the next level into new tables there.
// Versions nobody can see are dropped, respecting live Snapshots. Commit
// protocol: write + sync outputs, append {delete inputs, add outputs} to the
// manifest, install the new Version, delete the input files. Runs in the
// writing thread for now, with only writer_mutex_ held for its I/O.
//
// Open(): read CURRENT and the manifest, open the live tables, replay WALs
// that the manifest still needs, flush them to tables, write a fresh
// manifest, switch CURRENT, delete files nobody references.
//
// Range scans: NewIterator() merges memtables and tables into one sorted
// view, see db_iterator.hpp.
//
// Thread-safe: concurrent readers; writers (and flushes) are serialized and
// do their file I/O without blocking readers. Readers hold mutex_ only to
// take references to the memtables and the Version, then read lock-free.
//
// I/O failures throw std::system_error. Damaged WAL data that recovery can't
// skip throws WalCorruptionError, a damaged manifest or a missing table
// throws ManifestCorruptionError. After a failed WAL or manifest write the
// DB rejects further writes with DbWriteError (reads keep working).
class DB {
public:
    static std::unique_ptr<DB> Open(const Options& options, const std::filesystem::path& dir);

    ~DB();
    DB(const DB&) = delete;
    DB& operator=(const DB&) = delete;

    void Put(const WriteOptions& options, std::string_view key, std::string_view value);
    void Delete(const WriteOptions& options, std::string_view key);

    // Returns the value, or std::nullopt if the key does not exist or was deleted.
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, std::string_view key) const;

    // Iterator over the whole database (or the bounds in `options`) as of
    // options.snapshot, or the latest write if unset. The view is fixed at
    // creation: later writes, flushes and compactions don't affect it. It
    // pins the memtables and tables it reads, so don't keep iterators
    // around longer than needed. May be used while other threads write; a
    // single iterator is not thread-safe. It holds no reference to the DB
    // object and may outlive it.
    [[nodiscard]] std::unique_ptr<DBIterator> NewIterator(const ReadOptions& options) const;

    // Pins the current state: compaction keeps every version this snapshot
    // can see until the returned pointer (and all copies) are gone. Read
    // with ReadOptions{.snapshot = s->sequence()}.
    [[nodiscard]] std::shared_ptr<const Snapshot> GetSnapshot();

    // Flushes the memtables, then compacts every table that overlaps the
    // user-key range [begin, end] (nullopt = unbounded) down level by level
    // until the range lives in the deepest non-empty level, and rewrites the
    // older tables of that level in place. With no live snapshots this
    // removes every overwritten version and tombstone in the range.
    void CompactRange(std::optional<std::string_view> begin, std::optional<std::string_view> end);

    // Merges every table of `level` (0 .. kNumLevels - 2) with the
    // overlapping tables of `level + 1`, as one compaction, regardless of
    // level budgets. Memtables are not flushed. For tests and tools.
    void CompactLevel(int level);

    // Sequence number of the most recent write (0 for an empty database).
    [[nodiscard]] SequenceNumber LastSequence() const;

    // Freeze the active memtable (no-op if it is empty) without flushing it.
    // It stays readable and its WAL is kept until the next flush.
    void SwitchMemTable();

    // Freeze the active memtable and flush every immutable memtable to an
    // SSTable. When it returns, all data written so far is in tables and
    // only the (empty) current WAL remains.
    void Flush();

    // Introspection, mainly for tests and metrics.
    [[nodiscard]] size_t NumImmutableMemTables() const;
    [[nodiscard]] size_t ActiveMemTableUsage() const;
    [[nodiscard]] uint64_t CurrentLogNumber() const;
    [[nodiscard]] size_t NumTableFiles() const;
    // Live table numbers: level 0 newest first, then each deeper level in
    // key order.
    [[nodiscard]] std::vector<uint64_t> TableFileNumbers() const;
    [[nodiscard]] size_t NumFilesAtLevel(int level) const;
    [[nodiscard]] uint64_t BytesAtLevel(int level) const;
    // Live table infos (with levels), same order as TableFileNumbers().
    [[nodiscard]] std::vector<TableFileInfo> LiveTableInfos() const;
    // Files per level, e.g. "1 0 3" (trailing empty levels omitted).
    [[nodiscard]] std::string LevelSummary() const;
    [[nodiscard]] CompactionStats GetCompactionStats() const;
    [[nodiscard]] size_t NumLiveSnapshots() const;
    [[nodiscard]] uint64_t ManifestFileNumber() const;

    static std::filesystem::path LogFileName(const std::filesystem::path& dir, uint64_t number);

private:
    struct ImmutableMemTable {
        std::shared_ptr<const MemTable> mem;
        uint64_t log_number;
    };

    DB(Options options, std::filesystem::path dir);

    void Recover();
    void Write(const WriteOptions& options, ValueType type, std::string_view key, std::string_view value);

    // The *Locked helpers require writer_mutex_.
    void ThrowIfWriteFailedLocked() const;
    void SwitchMemTableLocked();
    void FlushImmutableMemTablesLocked();
    void LogAndApplyLocked(const VersionEdit& edit);
    void WriteNewManifestLocked(const manifest::VersionState& state);
    void DeleteObsoleteFiles();
    FileRef OpenTable(const TableFileInfo& info) const;
    // Runs compactions until every level is within budget. Failures other
    // than a failed manifest write are counted and swallowed: compaction is
    // maintenance, a failed one is retried after the next flush.
    void MaybeCompactLocked();
    void CompactLocked(const Compaction& c);
    std::vector<SequenceNumber> LiveSnapshotSequences() const;
    void FaultPoint(std::string_view point) const;
    void LockDirectory();

    const Options options_;
    const std::filesystem::path dir_;
    int lock_fd_{-1};

    // Lock order: writer_mutex_, then mutex_.
    //
    // writer_mutex_ serializes everything that changes the database: writes,
    // memtable switches, flushes. Those do their file I/O holding only this
    // mutex, so readers are not blocked by a flush.
    std::mutex writer_mutex_;
    // Guards the state readers see. Writers hold it exclusively only for the
    // short in-memory updates (memtable insert, swaps, installing a table).
    mutable std::shared_mutex mutex_;

    // Read by readers (mutex_), modified by writers (writer_mutex_ + mutex_).
    // The active memtable. Readers take a reference and read it without a
    // lock (the skip list supports one writer + lock-free readers); the
    // pointer itself changes only under mutex_.
    std::shared_ptr<MemTable> mem_ = std::make_shared<MemTable>();
    std::deque<ImmutableMemTable> imm_;  // oldest first
    std::shared_ptr<const Version> current_ = std::make_shared<Version>();
    uint64_t log_number_{0};             // number of the current WAL
    SequenceNumber last_sequence_{0};
    uint64_t manifest_number_{0};

    // Writer-only state (writer_mutex_).
    std::optional<WalWriter> wal_;
    std::optional<manifest::Writer> manifest_;
    manifest::VersionState version_;     // what the manifest says right now
    uint64_t next_file_number_{1};
    bool write_failed_{false};
    mutable bool simulated_crash_{false};  // a fault_injection_hook threw
    CompactPointers compact_pointers_{};
    CompactionStats stats_{};  // written under writer_mutex_ + mutex_

    // Sequence numbers of live snapshots (with repeats). Shared with the
    // Snapshot handles, so releasing one after the DB is gone is harmless.
    struct SnapshotRegistry {
        std::mutex mutex;
        std::multiset<SequenceNumber> sequences;
    };
    std::shared_ptr<SnapshotRegistry> snapshots_ = std::make_shared<SnapshotRegistry>();
};
