#pragma once

#include "engine/internal_key.hpp"
#include "engine/memtable.hpp"
#include "engine/wal_writer.hpp"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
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

// Thrown when on-disk data is damaged in a way recovery cannot skip over.
class CorruptionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Thrown when writes are rejected because an earlier WAL write failed and
// the log may now contain a partial record.
class DbWriteError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Embedded key-value store (LSM write path: WAL + memtables).
//
// - One sequence number counter for the whole DB. Every Put/Delete gets the
//   next number; it is recovered from the WAL on Open().
// - Writes go to the WAL first, then to the active memtable.
// - When the active memtable is full it becomes immutable and a new
//   memtable + WAL file are started. Immutable memtables stay readable until
//   a flush to SSTables exists (not implemented yet), so their WAL files are
//   kept.
// - Thread-safe: concurrent readers, writers serialized.
//
// I/O failures throw std::system_error; see also CorruptionError and
// DbWriteError.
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

    // Freeze the active memtable now (no-op if it is empty).
    void SwitchMemTable();

    // Introspection, mainly for tests and metrics.
    [[nodiscard]] size_t NumImmutableMemTables() const;
    [[nodiscard]] size_t ActiveMemTableUsage() const;
    [[nodiscard]] uint64_t CurrentLogNumber() const;

    static std::filesystem::path LogFileName(const std::filesystem::path& dir, uint64_t number);

private:
    struct ImmutableMemTable {
        MemTable mem;
        uint64_t log_number;
    };

    DB(Options options, std::filesystem::path dir);

    void Recover();
    void Write(const WriteOptions& options, ValueType type, std::string_view key, std::string_view value);
    void SwitchMemTableLocked();
    void NewLogFileLocked();
    void LockDirectory();

    const Options options_;
    const std::filesystem::path dir_;
    int lock_fd_{-1};

    mutable std::shared_mutex mutex_;
    MemTable mem_;
    std::vector<ImmutableMemTable> imm_;  // oldest first
    std::optional<WalWriter> wal_;
    uint64_t log_number_{0};
    SequenceNumber last_sequence_{0};
    bool write_failed_{false};
};
