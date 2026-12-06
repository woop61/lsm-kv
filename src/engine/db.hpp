#pragma once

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
    std::optional<SequenceNumber> snapshot;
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
//   NNNNNN.sst      immutable sorted table (level 0, newest = highest number)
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
// Read path: active memtable, immutable memtables newest first, then
// SSTables newest first. The first entry found wins; a tombstone ends the
// search.
//
// Open(): read CURRENT and the manifest, open the live tables, replay WALs
// that the manifest still needs, flush them to tables, write a fresh
// manifest, switch CURRENT, delete files nobody references.
//
// Thread-safe: concurrent readers; writers (and flushes) are serialized and
// do their file I/O without blocking readers.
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
    // Live table numbers, newest first.
    [[nodiscard]] std::vector<uint64_t> TableFileNumbers() const;
    [[nodiscard]] uint64_t ManifestFileNumber() const;

    static std::filesystem::path LogFileName(const std::filesystem::path& dir, uint64_t number);

private:
    struct ImmutableMemTable {
        std::shared_ptr<const MemTable> mem;
        uint64_t log_number;
    };
    struct LiveTable {
        TableFileInfo info;
        std::shared_ptr<const sstable::Table> table;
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
    std::shared_ptr<const sstable::Table> OpenTable(const TableFileInfo& info) const;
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
    MemTable mem_;
    std::deque<ImmutableMemTable> imm_;  // oldest first
    std::vector<LiveTable> tables_;      // newest first
    uint64_t log_number_{0};             // number of the current WAL
    SequenceNumber last_sequence_{0};
    uint64_t manifest_number_{0};

    // Writer-only state (writer_mutex_).
    std::optional<WalWriter> wal_;
    std::optional<manifest::Writer> manifest_;
    manifest::VersionState version_;     // what the manifest says right now
    uint64_t next_file_number_{1};
    bool write_failed_{false};
};
