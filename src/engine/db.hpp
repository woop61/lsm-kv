#pragma once

#include "engine/compaction.hpp"
#include "engine/compaction_filter.hpp"
#include "engine/file_util.hpp"
#include "engine/histogram.hpp"
#include "engine/listener.hpp"
#include "engine/db_iterator.hpp"
#include "engine/internal_key.hpp"
#include "engine/logger.hpp"
#include "engine/manifest.hpp"
#include "engine/memtable.hpp"
#include "engine/merge_operator.hpp"
#include "engine/table_cache.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "engine/write_batch.hpp"
#include "table/format.hpp"
#include "table/prefix_extractor.hpp"
#include "table/table.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <thread>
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
    // Block size, bloom filter, compression, checksum and fsync settings for
    // SSTables. table_options.block_cache, when set, is used as is (several
    // DBs may share one cache); otherwise Open() creates a cache of
    // block_cache_size bytes.
    sstable::Options table_options{};
    // Size of the cache of uncompressed data blocks Open() creates when
    // table_options.block_cache is null. 0 disables the cache.
    size_t block_cache_size = 8 * 1024 * 1024;
    // Upper bound on the files the DB keeps open. Tables are opened on
    // demand and the least recently used one is closed once more than
    // max_open_files - 10 are open (the 10 cover the WAL, the manifest, the
    // LOG and files being written). At least 1 table always stays open.
    // Keep it below the process limit (ulimit -n).
    int max_open_files = 1000;
    // Prefix bloom filters and prefix seeks (see table/prefix_extractor.hpp
    // and ReadOptions::prefix_same_as_start). Copied into table_options
    // unless that already has one. Tables written before an extractor was
    // set (or with another one) keep working; they just can't be skipped
    // by prefix.
    std::shared_ptr<const sstable::PrefixExtractor> prefix_extractor;

    // Combines merge operands (DB::Merge) with the value they apply to, on
    // reads and in compaction. Required for DB::Merge; keep the same one
    // for a database that holds merge operands. See engine/merge_operator.hpp.
    std::shared_ptr<const MergeOperator> merge_operator;

    // Called by compaction for the newest value of each key no snapshot can
    // see; may drop or rewrite it. See engine/compaction_filter.hpp.
    std::shared_ptr<const CompactionFilter> compaction_filter;

    // Caps the disk bandwidth of compaction: every input block it reads from
    // disk and every byte it writes is charged here. Flushes, WAL writes and
    // user reads are never charged. May be shared by several DBs (one
    // budget for the disk) and retuned at any time with SetBytesPerSecond.
    // See table/rate_limiter.hpp.
    std::shared_ptr<sstable::RateLimiter> rate_limiter;

    // Level sizes, L0 trigger and output file size for compaction.
    CompactionOptions compaction{};
    // Don't compact after flushes / on Open(). CompactRange() still works.
    // Also disables the L0 write stall triggers below.
    bool disable_auto_compactions = false;

    // Flush and compact in a background thread. Writes then only append to
    // the WAL and the memtable, and wait only when the background thread
    // falls behind (see the stall triggers). When false, a write that fills
    // the memtable flushes and compacts in the writing thread.
    bool use_background_thread = true;
    // How many compactions may run at the same time (background-thread
    // mode). Each runs on its own thread, on tables and key ranges no other
    // running compaction touches; one more thread does only flushes, so a
    // long compaction never holds up a flush. Merge operators, compaction
    // filters and rate limiters are then called from several threads at
    // once (they already have to be thread-safe). Must be >= 1.
    int max_background_compactions = 2;
    // Writes stop while this many memtables are waiting to be flushed.
    size_t max_immutable_memtables = 2;
    // Each write is delayed by 1 ms once level 0 has this many tables...
    int level0_slowdown_writes_trigger = 8;
    // ...and writes stop until compaction brings it below this many.
    int level0_stop_writes_trigger = 12;

    // Where the DB logs what it does (recovery, flushes, compactions,
    // stalls, errors). Null (the default): a FileLogger on <dir>/LOG, with
    // the previous LOG renamed to LOG.old. Pass a NullLogger to log nothing.
    std::shared_ptr<Logger> info_log;

    // Extra verification, at some cost:
    //   * Open() reads every block of every live table and checks its
    //     checksum and key order (time proportional to the database size);
    //   * every table written by a flush or compaction is read back and
    //     verified the same way before it is committed.
    // Corruption found at Open() fails the Open; in a new table it fails
    // that flush or compaction (the DB stays as it was). Block checksums on
    // ordinary reads are controlled by table_options.verify_checksums
    // (default on).
    bool paranoid_checks = false;

    // Called on flushes, compactions, background errors, write stalls and
    // ingestion. See engine/listener.hpp for what a callback may do.
    std::vector<std::shared_ptr<EventListener>> listeners;

    // Keep latency histograms of Get, MultiGet, Write, flushes and
    // compactions (DB::GetLatency, GetProperty("kv.latency")). Costs two
    // clock reads per call.
    bool enable_latency_stats = true;

    // Testing only. Called with the name of each step of the flush and
    // recovery protocols (see db.cpp, "FaultPoint"). Throwing from it
    // simulates a crash right before that step: the step and everything
    // after it does not happen, and the DB accepts no more writes once the
    // crash hit background work. Throwing std::system_error instead injects
    // an I/O error at that step, handled exactly like a real one. May be
    // called from the background thread. Leave empty in production.
    std::function<void(std::string_view point)> fault_injection_hook;
};

struct WriteOptions {
    // fdatasync() the WAL before the write returns. Without it a write
    // survives a process crash but may be lost on an OS crash / power loss.
    bool sync = false;
    // Skip the WAL: the write goes only to the memtable, so it is lost if
    // the process crashes, or the DB is closed, before the memtable is
    // flushed (closing doesn't flush; call Flush() first to keep it). Faster
    // for bulk loads that can be redone from the source. Ignores `sync`.
    // Atomicity and ordering are unchanged.
    bool disable_wal = false;
};

// The options that may change while the DB is open (DB::SetOptions); same
// meaning as the fields of Options with the same names.
struct MutableOptions {
    size_t write_buffer_size = 0;
    size_t max_immutable_memtables = 0;
    int level0_slowdown_writes_trigger = 0;
    int level0_stop_writes_trigger = 0;
    bool disable_auto_compactions = false;
    int max_background_compactions = 0;
    CompactionOptions compaction{};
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

    // Keep the data blocks this read loads in the block cache. Turn off for
    // one-off bulk scans so they don't evict the blocks that hot reads use.
    // Blocks already cached are used either way.
    bool fill_cache = true;

    // Iterators only, with Options::prefix_extractor set: a Seek (or
    // SeekForPrev) to a key in the extractor's domain confines the iterator
    // to keys with that key's prefix, and tables whose bloom filter lacks
    // the prefix are skipped without reading them. SeekToFirst/SeekToLast
    // iterate in total order as usual.
    bool prefix_same_as_start = false;
};

// A consistent point-in-time view, see DB::GetSnapshot().
class Snapshot {
public:
    explicit Snapshot(SequenceNumber sequence) : sequence_(sequence) {}
    [[nodiscard]] SequenceNumber sequence() const noexcept { return sequence_; }

private:
    SequenceNumber sequence_;
};

// What DB::GetLatency reports on.
enum class LatencyType {
    kGet,         // DB::Get
    kMultiGet,    // DB::MultiGet (per call)
    kWrite,       // Put / Delete / Merge / DeleteRange / Write, queueing and stalls included
    kFlush,       // one memtable flush
    kCompaction,  // one compaction (trivial moves included)
};
inline constexpr size_t kNumLatencyTypes = 5;

// Write stalls since Open() (background-thread mode only).
struct WriteStallStats {
    uint64_t slowdowns = 0;          // writes delayed 1 ms (L0 slowdown trigger)
    uint64_t stops = 0;              // waits for a flush or compaction
    uint64_t stall_micros = 0;       // total time spent in both
    uint64_t background_errors = 0;  // background rounds that failed
};

// Write path counters since Open().
struct WriteStats {
    uint64_t writes = 0;        // Put / Delete / Write calls that succeeded
    uint64_t updates = 0;       // keys written (a batch counts each update)
    uint64_t groups = 0;        // WAL records written: one per commit group
    uint64_t wal_syncs = 0;     // fdatasync calls on the WAL by writers
    uint64_t wal_bytes = 0;     // payload bytes of updates appended to the WAL
};

// Counters since Open(), for tests and metrics.
struct CompactionStats {
    uint64_t compactions = 0;       // merge compactions (files rewritten)
    uint64_t trivial_moves = 0;     // tables moved to the next level as-is
    uint64_t failed = 0;            // automatic compactions that threw (retried later)
    uint64_t bytes_read = 0;
    uint64_t bytes_written = 0;
    uint64_t entries_dropped = 0;   // shadowed versions + obsolete tombstones (+ merged operands)
    uint64_t entries_filtered = 0;  // values the compaction filter removed or changed
};

// What DB::CreateCheckpoint() wrote.
struct CheckpointInfo {
    SequenceNumber sequence = 0;  // every write up to this one is in the checkpoint
    size_t table_files = 0;
    size_t linked_table_files = 0;  // hard-linked; the rest were copied
    size_t wal_files = 0;
    uint64_t wal_bytes = 0;
};

// Thrown when writes are rejected because an earlier WAL write failed and
// the log may now contain a partial record.
// DB::IngestExternalFiles().
struct IngestExternalFileOptions {
    // Remove the input files once they are safely in the database.
    bool delete_input_files = false;
};

struct IngestInfo {
    SequenceNumber sequence = 0;  // the sequence number every ingested entry got
    std::vector<uint64_t> table_numbers;  // the new tables, in input order
    std::vector<int> levels;               // and the level each one went to
    uint64_t entries = 0;
    uint64_t bytes = 0;
};

// DB::Repair().
struct RepairInfo {
    size_t tables_read = 0;                  // tables whose data was kept
    std::vector<std::filesystem::path> lost; // damaged files, moved to <dir>/lost/
    size_t logs_replayed = 0;
    uint64_t log_records = 0;
    uint64_t entries = 0;                    // entries in the rebuilt tables
    size_t tables_written = 0;
    SequenceNumber last_sequence = 0;
};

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
// manifest, install the new Version, delete the input files. Runs on the
// background threads (see below); the merge itself holds no lock, so
// flushes, writers, readers and other compactions keep going.
//
// Open(): read CURRENT and the manifest, open the live tables, replay WALs
// that the manifest still needs, flush them to tables, write a fresh
// manifest, switch CURRENT, delete files nobody references.
//
// Range scans: NewIterator() merges memtables and tables into one sorted
// view, see db_iterator.hpp.
//
// Background work: with Options::use_background_thread (default), a full
// memtable is frozen and handed to a pool of 1 + max_background_compactions
// background threads. Flushes come first and never wait for a compaction
// (one thread is always left for them); up to max_background_compactions
// compactions run at once on tables and key ranges that don't overlap (see
// CompactionsInProgress). Writers stall only when this falls behind: too
// many memtables waiting, or too many L0 tables (slowdown, then stop).
//
// Thread-safe: concurrent readers and writers; background work runs in
// parallel with them. Writers queue up; the one at the head of the queue
// (the leader) commits its own batch together with the batches queued
// behind it (group commit): one WAL record, at most one fdatasync, one
// memtable update for the whole group. Each write still gets its own
// consecutive sequence numbers and is atomic on its own. Readers hold mutex_ only to
// take references to the memtables and the Version, then read lock-free.
//
// I/O failures throw std::system_error. Damaged WAL data that recovery can't
// skip throws WalCorruptionError, a damaged manifest or a missing table
// throws ManifestCorruptionError. After a failed WAL or manifest write the
// DB rejects further writes with DbWriteError (reads keep working).
class Transaction;

class DB {
public:
    static std::unique_ptr<DB> Open(const Options& options, const std::filesystem::path& dir);

    ~DB();
    DB(const DB&) = delete;
    DB& operator=(const DB&) = delete;

    void Put(const WriteOptions& options, std::string_view key, std::string_view value);
    void Delete(const WriteOptions& options, std::string_view key);

    // Stores `operand` as a merge operand for `key` without reading it:
    // reads return Options::merge_operator's FullMerge of the key's value
    // (or no value) with every operand written since, oldest first.
    // Throws std::logic_error if no merge operator is configured.
    void Merge(const WriteOptions& options, std::string_view key, std::string_view operand);

    // Deletes every key in [begin, end) with one range tombstone: O(1) to
    // write whatever the number of keys. Reads (Get, iterators) stop seeing
    // the keys at once; compaction drops the covered data and, once nothing
    // below can hold keys of the range, the tombstone itself. Throws
    // std::invalid_argument if begin > end; begin == end is a no-op.
    void DeleteRange(const WriteOptions& options, std::string_view begin, std::string_view end);

    // Applies every update in `batch` atomically: readers see all of them or
    // none, and after a crash recovery replays all of them or none. An empty
    // batch is a no-op. Throws std::invalid_argument for a batch too large
    // for one WAL record (256 MiB).
    void Write(const WriteOptions& options, const WriteBatch& batch);

    // Returns the value, or std::nullopt if the key does not exist or was deleted.
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, std::string_view key) const;

    // Get() for several keys at once, from one consistent view (one
    // snapshot, even without options.snapshot): result[i] is keys[i]'s
    // value. Takes the DB's locks once and visits the keys in sorted order,
    // so keys that share data blocks read each block once (through the
    // block cache). Duplicate keys are fine.
    [[nodiscard]] std::vector<std::optional<std::string>> MultiGet(const ReadOptions& options,
                                                                   const std::vector<std::string_view>& keys) const;

    // Iterator over the whole database (or the bounds in `options`) as of
    // options.snapshot, or the latest write if unset. The view is fixed at
    // creation: later writes, flushes and compactions don't affect it. It
    // pins the memtables and tables it reads, so don't keep iterators
    // around longer than needed. May be used while other threads write; a
    // single iterator is not thread-safe. It holds no reference to the DB
    // object and may outlive it.
    [[nodiscard]] std::unique_ptr<DBIterator> NewIterator(const ReadOptions& options) const;

    // Bulk load: adds tables built by SstFileWriter (engine/sst_file_writer.hpp)
    // to the database, as one atomic step. All their entries get one new
    // sequence number, newer than every write before the call, so they
    // override existing values (a later write overrides them as usual).
    // Snapshots taken before don't see them.
    //
    // The files must not overlap each other. Each is rewritten once into
    // the database directory (to stamp the sequence number) and placed in
    // the deepest level where nothing overlaps it, so it usually needs no
    // further compaction. Memtables are flushed first, and writes wait
    // while the files are copied and committed; running compactions finish
    // first. Throws std::invalid_argument for files that are not valid
    // SstFileWriter output (and ingests nothing).
    IngestInfo IngestExternalFiles(const std::vector<std::filesystem::path>& files,
                                   const IngestExternalFileOptions& options = {});

    // Approximate bytes on disk used by the user keys in each [begin, end)
    // range (nullopt = unbounded), from the tables' index blocks; data
    // still in memtables is not counted.
    [[nodiscard]] std::vector<uint64_t> GetApproximateSizes(
            const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& ranges) const;

    // Deletes a database: every file the DB owns in `dir` (tables, WALs,
    // manifests, CURRENT, LOG, LOCK), then `dir` itself if nothing else is
    // left in it. Fails if the database is open. A missing `dir` is fine.
    static void Destroy(const std::filesystem::path& dir);

    // Rebuilds a database whose manifest is lost or damaged (Open() throws
    // ManifestCorruptionError) from whatever tables and WALs are left:
    //   * every table that reads back cleanly is kept; a damaged one is
    //     moved to <dir>/lost/ (its data is lost);
    //   * every WAL is replayed up to its first bad record;
    //   * everything is merged into fresh tables in level 1 (newest version
    //     of each key wins, tombstones and range deletes applied, merge
    //     operands combined with options.merge_operator), described by a new
    //     manifest. Old tables and WALs are deleted after that commits.
    // The database must not be open. Writes that were only in a damaged
    // table or after a bad WAL record are lost; everything else is kept.
    static RepairInfo Repair(const std::filesystem::path& dir, const Options& options = {});

    // Starts an optimistic transaction (see engine/transaction.hpp): its
    // writes are buffered and read back by its own reads, and Commit()
    // applies them atomically unless a key it wrote or read with
    // GetForUpdate() changed since the transaction began (then it throws
    // TransactionConflict). The transaction must not outlive the DB.
    [[nodiscard]] std::unique_ptr<Transaction> BeginTransaction(const WriteOptions& options = {});

    // The current values of the options that can change at runtime, and
    // changing them. SetOptions validates everything first (throwing
    // std::invalid_argument and changing nothing on a bad value), then
    // applies it: new limits apply to the next write, new compaction
    // settings to the next compaction picked, and raising
    // max_background_compactions starts more threads. Thread-safe.
    [[nodiscard]] MutableOptions GetMutableOptions() const;
    void SetOptions(const MutableOptions& options);

    // The options the DB was opened with (block cache and similar filled
    // in). The fields in MutableOptions show their values at Open().
    [[nodiscard]] const Options& GetOptions() const noexcept { return options_; }

    // Pins the current state: compaction keeps every version this snapshot
    // can see until the returned pointer (and all copies) are gone. Read
    // with ReadOptions{.snapshot = s->sequence()}.
    [[nodiscard]] std::shared_ptr<const Snapshot> GetSnapshot();

    // Writes a consistent, openable copy of the database into `dir`, which
    // must not exist yet (its parent must). The checkpoint holds every write
    // acknowledged before the call; open it with DB::Open like any database.
    //
    // Tables are immutable, so they are hard-linked when `dir` is on the
    // same filesystem (no extra space until the DB compacts them away) and
    // copied otherwise. The live WALs are copied, and a fresh manifest is
    // written that lists exactly the tables of the current version.
    //
    // Writers are blocked while the WALs are synced and copied (at most a
    // few memtables' worth of data) and the manifest is written; the table
    // links are made afterwards, with writes flowing. Flushes and
    // compactions keep running; only their commits wait for the copy.
    // The checkpoint appears atomically: it is built in `dir`.tmp and
    // renamed. Throws (leaving nothing behind) on failure.
    CheckpointInfo CreateCheckpoint(const std::filesystem::path& dir);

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
    // It stays readable and its WAL is kept until the next flush (which, with
    // a background thread, may come at any time).
    void SwitchMemTable();

    // Freeze the active memtable and flush every immutable memtable to an
    // SSTable, in the calling thread. When it returns, all data written
    // before the call is in tables. Compactions the new tables need run in
    // the background (or, without a background thread, before returning).
    void Flush();

    // Blocks until the background thread has nothing left to do (all
    // memtables flushed, every level within budget). Rethrows the error of a
    // failed background round. No-op without a background thread.
    void WaitForBackgroundWork();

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
    [[nodiscard]] WriteStallStats GetWriteStallStats() const;
    // Block cache counters (all zero without a cache). A cache shared by
    // several DBs reports their combined use.
    [[nodiscard]] sstable::BlockCacheStats GetBlockCacheStats() const;
    // True once a failed WAL or manifest write (or WAL sync) made the DB
    // read-only. Reads keep working; every write, Flush() and compaction
    // throws DbWriteError. Close the DB, fix the cause (e.g. free disk
    // space), and reopen: recovery replays the WAL up to the last complete
    // record, so every write that returned successfully is kept.
    [[nodiscard]] bool IsReadOnly() const;
    // Why the DB became read-only (empty while it is writable).
    [[nodiscard]] std::string ReadOnlyReason() const;

    // Text about the DB's state, or nullopt for an unknown name:
    //   "kv.stats"                       everything below plus counters, as a report
    //   "kv.levels"                      files and bytes per level
    //   "kv.sstables"                    every live table: level, number, size, key range
    //   "kv.num-files-at-level<N>"       number of tables in level N
    //   "kv.approximate-memory-usage"    bytes in memtables + block cache
    //   "kv.last-sequence"               sequence number of the latest write
    //   "kv.read-only"                   "0", or "1: <reason>"
    //   "kv.latency"                     latency percentiles per operation
    [[nodiscard]] std::optional<std::string> GetProperty(std::string_view name) const;

    // Reads every block of every live table, verifying checksums and key
    // order (see Options::paranoid_checks). Throws sstable::CorruptionError
    // naming the first damaged table, or std::system_error on an I/O error.
    void VerifyChecksums() const;

    [[nodiscard]] TableCacheStats GetTableCacheStats() const;
    [[nodiscard]] WriteStats GetWriteStats() const;
    // Latency distribution since Open() (all zero with
    // Options::enable_latency_stats off).
    [[nodiscard]] HistogramData GetLatency(LatencyType type) const;
    [[nodiscard]] size_t NumLiveSnapshots() const;
    [[nodiscard]] uint64_t ManifestFileNumber() const;

    static std::filesystem::path LogFileName(const std::filesystem::path& dir, uint64_t number);

private:
    struct ImmutableMemTable {
        std::shared_ptr<const MemTable> mem;
        uint64_t log_number;
    };

    DB(Options options, std::filesystem::path dir);

    // What a read sees: memtables (newest first) and the Version, at a
    // fixed sequence number.
    struct ReadView {
        SequenceNumber snapshot = 0;
        std::vector<std::shared_ptr<const MemTable>> memtables;
        std::shared_ptr<const Version> version;
    };
    ReadView GetReadView(const ReadOptions& options) const;
    std::optional<std::string> LookupKey(const ReadView& view, std::string_view key, bool fill_cache) const;

    friend class Transaction;

    // A writer waiting in writers_ (lives on the writer's stack).
    struct PendingWrite {
        PendingWrite(const WriteBatch* b, bool s, bool no_wal, const std::function<void()>* v)
            : batch(b), sync(s && !no_wal), disable_wal(no_wal), validate(v) {}
        const WriteBatch* batch;
        bool sync;
        bool disable_wal;
        // Run by the leader, with writer_mutex_ held, right before the batch
        // is logged; throwing fails this write only. A write with one never
        // rides in another writer's group (see CommitGroupLocked).
        const std::function<void()>* validate;
        bool done = false;
        std::exception_ptr error;
        std::condition_variable cv;
    };

    void Recover();
    void WriteImpl(const WriteOptions& options, const WriteBatch& batch, const std::function<void()>* validate);
    // Sequence number of the newest write that affects `key` (a point
    // version or a covering range tombstone), 0 if none. Exact as long as a
    // snapshot older than that write is live (compaction keeps it then).
    [[nodiscard]] SequenceNumber NewestSequenceForKey(std::string_view key) const;
    // Leader side of group commit: requires writer_mutex_; `self` is at the
    // head of writers_. Returns the writers committed with it (self first).
    std::vector<PendingWrite*> CommitGroupLocked(PendingWrite* self);

    // The *Locked helpers require writer_mutex_.
    void ThrowIfWriteFailedLocked() const;
    // Makes the DB read-only (first reason wins) and wakes stalled writers.
    void MarkReadOnly(const std::string& why);
    void MakeRoomForWrite();
    void RecordStall(uint64_t WriteStallStats::*counter, std::chrono::steady_clock::time_point start);
    void StartBackgroundThread();
    void StopBackgroundThread();
    void ScheduleBackgroundWork();
    void BackgroundLoop();
    // One unit of background work: a flush pass or one compaction. Returns
    // false if there was nothing it could do.
    bool BackgroundWorkUnit();
    bool ShuttingDown() const;
    // Runs one automatic compaction (work_mutex_ held through `work`; it is
    // released during the merge). Failures other than a failed manifest
    // write are counted and return false.
    bool CompactOrCount(std::unique_lock<std::mutex>& work, const Compaction& c);
    void SwitchMemTableLocked();
    // Requires flush_mutex_ (takes work_mutex_ for each commit).
    void FlushImmutableMemTablesLocked();
    void LogAndApplyLocked(const VersionEdit& edit);
    void WriteNewManifestLocked(const manifest::VersionState& state);
    void DeleteObsoleteFiles();
    FileRef OpenTable(const TableFileInfo& info) const;
    // Runs compactions until every level is within budget (in the calling
    // thread: synchronous mode and recovery). Failures other than a failed
    // manifest write are counted and swallowed: compaction is maintenance, a
    // failed one is retried after the next flush.
    void MaybeCompact();
    // Runs `c`: registers it in compactions_, merges with work_mutex_
    // released, then commits with it held again. `work` must own
    // work_mutex_, and `c` must not conflict with a running compaction.
    void RunCompactionLocked(std::unique_lock<std::mutex>& work, const Compaction& c, bool manual = false);
    // Manual compactions (CompactRange, CompactLevel) run alone: this stops
    // automatic ones from starting and waits for the running ones.
    class ManualCompactionGuard;
    class ForegroundWork;
    std::vector<SequenceNumber> LiveSnapshotSequences() const;
    void FaultPoint(std::string_view point) const;
    // Calls fn(listener) for each listener, ignoring exceptions.
    template <typename Fn>
    void Notify(Fn&& fn) const {
        for (const auto& l : options_.listeners) {
            try {
                fn(*l);
            } catch (...) {
            }
        }
    }
    void SetStallCondition(WriteStallCondition c);  // requires writer_mutex_
    void RecordLatency(LatencyType type, std::chrono::steady_clock::time_point start) const {
        if (options_.enable_latency_stats) {
            latency_[static_cast<size_t>(type)].AddDuration(std::chrono::steady_clock::now() - start);
        }
    }
    void LockDirectory();
    void OpenInfoLog();
    [[nodiscard]] Logger* log() const noexcept { return logger_.get(); }

    const Options options_;
    const std::filesystem::path dir_;
    // Open tables, at most max_open_files - 10 (see Options).
    const std::shared_ptr<TableCache> table_cache_;
    std::shared_ptr<Logger> logger_;  // set by Open() before anything else runs
    std::unique_ptr<fileutil::FileLock> dir_lock_;  // LOCK, held while open

    // Lock order: manual_mutex_, writer_mutex_, flush_mutex_, work_mutex_,
    // then mutex_.
    //
    // manual_mutex_ serializes manual compactions (CompactRange, CompactLevel).
    // Code holding it never takes writer_mutex_: a writer stopped on L0 holds
    // that lock while it waits for the manual compaction.
    std::mutex manual_mutex_;
    // writer_mutex_ serializes writers: WAL appends, memtable inserts,
    // memtable switches. Held by user threads only.
    std::mutex writer_mutex_;
    // flush_mutex_ serializes flushes (they must commit oldest memtable
    // first). Held for a whole flush pass, including its file I/O.
    std::mutex flush_mutex_;
    // work_mutex_ guards the manifest and what goes with it (version_,
    // compact_pointers_, compactions_). Held only to pick a compaction and
    // to commit a flush or compaction, never during a merge or table write.
    std::mutex work_mutex_;
    // Signalled (with work_mutex_) when a compaction finishes.
    std::condition_variable work_cv_;
    // mutex_ guards the state readers see, plus the background-thread flags.
    // Held exclusively only for short in-memory updates.
    mutable std::shared_mutex mutex_;
    // Signalled (with mutex_) whenever background work makes progress or
    // its state changes: stalled writers, the background thread and
    // WaitForBackgroundWork() wait on it.
    std::condition_variable_any state_changed_;

    // Read by readers (mutex_). mem_, imm_ (push), log_number_ and
    // last_sequence_ change under writer_mutex_ + mutex_; current_ under
    // work_mutex_ + mutex_; imm_ (pop) under flush_mutex_ + work_mutex_ +
    // mutex_.
    std::shared_ptr<MemTable> mem_ = std::make_shared<MemTable>();
    std::deque<ImmutableMemTable> imm_;  // oldest first
    std::shared_ptr<const Version> current_ = std::make_shared<Version>();
    uint64_t log_number_{0};             // number of the current WAL
    SequenceNumber last_sequence_{0};
    uint64_t manifest_number_{0};

    // Options changeable at runtime. mutable_mutex_ is a leaf lock (also
    // serializes SetOptions).
    mutable std::mutex mutable_mutex_;
    MutableOptions mutable_;
    [[nodiscard]] MutableOptions Mutable() const {
        std::lock_guard lock(mutable_mutex_);
        return mutable_;
    }

    // Writer-only state (writer_mutex_).
    std::optional<WalWriter> wal_;
    WriteStallCondition stall_condition_ = WriteStallCondition::kNormal;
    WriteStats write_stats_{};  // also read under mutex_ (written with both held)

    // Queue of writers for group commit. queue_mutex_ is a leaf lock: it is
    // taken after writer_mutex_ (never before) and nothing is acquired while
    // holding it.
    std::mutex queue_mutex_;
    std::deque<PendingWrite*> writers_;

    // Work state (work_mutex_).
    std::optional<manifest::Writer> manifest_;
    manifest::VersionState version_;     // what the manifest says right now
    CompactPointers compact_pointers_{};
    CompactionsInProgress compactions_;  // running compactions
    int manual_compactions_ = 0;         // > 0: no automatic compaction starts
    // Set by a failed automatic compaction: none starts again until the next
    // flush (or a stalled writer's retry), so a compaction that keeps
    // failing isn't retried in a tight loop. Read under work_mutex_.
    std::atomic<bool> compactions_paused_{false};

    // Shared by writers (WAL numbers) and work (table/manifest numbers).
    std::atomic<uint64_t> next_file_number_{1};
    // Set by a failed WAL or manifest write: the DB becomes read-only.
    std::atomic<bool> write_failed_{false};
    mutable std::mutex read_only_mutex_;  // leaf lock
    std::string read_only_reason_;
    mutable std::atomic<bool> simulated_crash_{false};  // a fault_injection_hook threw

    // Background thread state (mutex_).
    std::vector<std::thread> bg_threads_;
    // Set when there may be work to do; a thread that wakes up clears it.
    // Every thread that starts or finishes a unit of work sets it again
    // (more may now be possible), so the pool is idle once it is false and
    // no thread is active.
    bool bg_work_requested_{false};
    int bg_active_{0};  // threads doing (or looking for) work
    // Foreground flushes and manual compactions in progress: a stopped
    // writer waits for them like for background work (ForegroundWork).
    int foreground_work_{0};
    bool shutting_down_{false};
    std::exception_ptr bg_error_;       // last failed background round
    CompactionStats stats_{};
    WriteStallStats stall_stats_{};
    mutable std::array<Histogram, kNumLatencyTypes> latency_;  // lock-free

    // Sequence numbers of live snapshots (with repeats). Shared with the
    // Snapshot handles, so releasing one after the DB is gone is harmless.
    struct SnapshotRegistry {
        std::mutex mutex;
        std::multiset<SequenceNumber> sequences;
    };
    std::shared_ptr<SnapshotRegistry> snapshots_ = std::make_shared<SnapshotRegistry>();
};
