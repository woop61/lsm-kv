#pragma once

#include "engine/blob.hpp"
#include "engine/column_family.hpp"
#include "engine/compaction.hpp"
#include "engine/compaction_filter.hpp"
#include "engine/file_util.hpp"
#include "engine/histogram.hpp"
#include "engine/listener.hpp"
#include "engine/write_buffer_manager.hpp"
#include "engine/sst_file_manager.hpp"
#include "engine/db_iterator.hpp"
#include "engine/internal_key.hpp"
#include "engine/logger.hpp"
#include "engine/manifest.hpp"
#include "engine/memtable.hpp"
#include "engine/merge_operator.hpp"
#include "engine/table_cache.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "engine/wide_columns.hpp"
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
#include <map>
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

// Settings of one column family (see engine/column_family.hpp). The
// default column family takes these from the fields of Options with the
// same names (unless DB::Open gets a descriptor for it).
struct ColumnFamilyOptions {
    // Memtable size at which this column family's memtable is frozen and
    // flushed.
    size_t write_buffer_size = 4 * 1024 * 1024;
    // See Options::memtable_bloom_size_ratio.
    double memtable_bloom_size_ratio = 0;
    // Level sizes, triggers, output file size, compaction style.
    CompactionOptions compaction{};
    // Don't compact automatically (CompactRange still works). Also lifts
    // the L0 write stall triggers for this column family.
    bool disable_auto_compactions = false;
    // See Options::merge_operator / Options::compaction_filter.
    std::shared_ptr<const MergeOperator> merge_operator;
    std::shared_ptr<const CompactionFilter> compaction_filter;
    // Key-value separation for large values (see engine/blob.hpp).
    BlobOptions blob{};
};

struct ColumnFamilyDescriptor {
    std::string name;
    ColumnFamilyOptions options;
};

// A directory for tables of deeper levels (Options::db_paths).
struct Options;

struct DbPath {
    std::filesystem::path path;
    // Tables written to this level or deeper go here (unless a later path
    // starts at a level they also reach). 1 .. kNumLevels - 1.
    int from_level = 1;
};

struct Options {
    // Order of the keys (table/comparator.hpp): bytewise by default;
    // sstable::ReverseBytewiseComparator() or your own. Every column family
    // uses it. Fixed for the life of the database: its name is recorded,
    // and opening with another one fails. Must outlive the DB.
    const sstable::Comparator* comparator = sstable::BytewiseComparator();
    // Create the database directory if it does not exist.
    bool create_if_missing = true;
    // Fail Open() if a database already exists in the directory.
    bool error_if_exists = false;
    // Once the active memtable reaches this many (approximate) bytes, it is
    // frozen into an immutable memtable and a new WAL file is started.
    size_t write_buffer_size = 4 * 1024 * 1024;
    // Gives each memtable a Bloom filter of write_buffer_size times this
    // many bytes (capped at 0.25; 0 = none) over its keys, so point lookups
    // (Get, MultiGet, GetEntity, GetMergeOperands) skip the memtable search
    // for keys it doesn't hold: 0.02 is about 16 bits per key for 100-byte
    // entries. Its bytes count towards the memtable's size. Iterators don't
    // use it.
    double memtable_bloom_size_ratio = 0;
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
    // Share of that cache reserved for index and filter partitions (tables
    // written with table_options.index_partition_size): data blocks can't
    // evict them while they fit in it. Unused when no table is partitioned.
    double block_cache_high_priority_ratio = 0.5;
    // Second tier for that cache (table/secondary_cache.hpp): blocks it
    // evicts are kept here compressed with secondary_cache_compression, and
    // a miss there is looked up here before the file is read. 0: none.
    // Ignored when table_options.block_cache is set (give that cache its
    // own CompressedSecondaryCache).
    size_t secondary_cache_size = 0;
    sstable::CompressionType secondary_cache_compression = sstable::DefaultCompression();
    // Column families (see engine/column_family.hpp). DB::Open with
    // descriptors creates the ones it names that don't exist yet if this is
    // set, and throws otherwise.
    bool create_missing_column_families = false;
    // Once the live WALs add up to more than this many bytes, the column
    // families that still need the oldest one are flushed so it can be
    // deleted (only matters with several column families: one that is
    // rarely written keeps every WAL since its last flush alive). 0: four
    // times the sum of the column families' write_buffer_size.
    uint64_t max_total_wal_size = 0;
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

    // Key-value separation for the default column family: values of at
    // least blob.min_blob_size bytes go to blob files and the tables keep a
    // small index to them, so compactions move the index instead of the
    // value. See engine/blob.hpp.
    BlobOptions blob{};

    // Caps the disk bandwidth of compaction: every input block it reads from
    // disk and every byte it writes is charged here. Flushes, WAL writes and
    // user reads are never charged. May be shared by several DBs (one
    // budget for the disk) and retuned at any time with SetBytesPerSecond.
    // See table/rate_limiter.hpp.
    std::shared_ptr<sstable::RateLimiter> rate_limiter;

    // Compactions read each input table front to back: read this many bytes
    // at a time from each instead of one data block per read. Every input
    // table being merged holds a buffer this big while the compaction runs.
    // 0 (the default): automatic readahead, like a scan (see
    // ReadOptions::readahead_size). On local disks the operating system
    // already reads ahead of sequential reads, and a fixed size measured no
    // faster (docs/BENCHMARKS.md); set 1-2 MiB on storage where each read
    // is a round trip (network block devices).
    size_t compaction_readahead_size = 0;

    // Compress WAL records with this codec (zstd level from
    // table_options.zstd_level). Each record is compressed on its own, on
    // the write path: kSnappy costs little; kZstd shrinks a little more for
    // noticeably more CPU per write (see docs/BENCHMARKS.md). Records that don't shrink by 1/8 are
    // written as they are. It applies to WALs created from now on; a WAL
    // mixing both kinds reads fine. Builds that predate it, or lack the
    // codec, can't read such a WAL (Open fails rather than skip records).
    sstable::CompressionType wal_compression = sstable::CompressionType::kNone;
    // Keep WAL files this many seconds after the data in them is flushed,
    // in dir/archive/, so that GetUpdatesSince() can still read them. 0
    // deletes them at once. The clock is Options::now_seconds; files found
    // in the archive at Open start their time again.
    uint64_t wal_ttl_seconds = 0;
    // Tiered storage: tables of the upper levels stay in the database
    // directory, those of from_level and deeper go to each path (e.g. the
    // last levels on a large, slow disk). Paths are tried deepest first;
    // from_level must increase along the list. Flushes, compactions and
    // ingestion write each table where its level belongs, and a table that
    // moves to a level of another path is rewritten (not moved in place).
    // The manifest records each table's path (older builds can't read it);
    // a table missing from its recorded path is looked for in the others,
    // so paths can be reordered or a tier merged back by moving files.
    // The WAL, manifest, blob files and checkpoints stay in the database
    // directory. Destroy(dir, options) removes the tables in these paths.
    // Each path must belong to this database alone: Open deletes tables in
    // it that the manifest doesn't list.
    std::vector<DbPath> db_paths;
    // Cache of point lookup results per table (engine/row_cache.hpp): Get,
    // MultiGet, GetEntity and GetMergeOperands of keys looked up before skip
    // the table's filter, index and data block. Null: none. May be shared
    // between databases. ReadOptions::fill_cache = false reads it but
    // doesn't add to it. With timestamps an entry serves one read
    // timestamp of a key (reads of the present share one; each past time
    // has its own).
    std::shared_ptr<RowCache> row_cache;
    // One memory budget for the memtables of all column families
    // (engine/write_buffer_manager.hpp); share it to cover several
    // databases. Past the budget a writer freezes its database's largest
    // memtable, and with allow_stall writes wait for flushes to free memory.
    // Each column family's write_buffer_size still applies. Null: none,
    // unless db_write_buffer_size is set.
    std::shared_ptr<WriteBufferManager> write_buffer_manager;
    // Disk space limit for the table and blob files, and paced deletion of
    // the ones no longer needed (engine/sst_file_manager.hpp); share it to
    // cover several databases. Null: no limit, files deleted at once.
    std::shared_ptr<SstFileManager> sst_file_manager;
    // Shorthand for a WriteBufferManager of this many bytes used by this
    // database alone (ignored when write_buffer_manager is set). 0: none.
    size_t db_write_buffer_size = 0;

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
    // Splits one large compaction into up to this many key ranges that run
    // on threads of their own (subcompactions), so a big L0 -> L1 or
    // universal merge, which no other compaction can run beside, still uses
    // several cores. A range gets at least two output files' worth of input.
    // Output to level 0 is never split. 1 turns it off. Must be in [1, 64].
    int max_subcompactions = 1;
    // Background threads wake at least this often to look for work that the
    // passing of time alone creates (FIFO compaction's TTL) when nothing else
    // wakes them. 0: only when writes, flushes or compactions do.
    std::chrono::milliseconds periodic_work_interval{std::chrono::seconds(60)};
    // Automatic recovery: once a failed WAL or manifest write (or WAL sync)
    // makes the database read-only, a thread of its own calls Resume() up to
    // this many times, waiting auto_resume_interval before the first try and
    // twice as long before each next one (at most 32x). Worth turning on when
    // such errors can clear up by themselves: a full disk that something
    // else frees, a network volume that comes back. 0 (the default): the
    // database stays read-only until Resume() or a reopen.
    int max_auto_resume_attempts = 0;
    std::chrono::milliseconds auto_resume_interval{std::chrono::seconds(1)};
    // Wall clock in Unix seconds, for table creation times (FIFO TTL).
    // Defaults to std::chrono::system_clock; tests may substitute their own.
    std::function<uint64_t()> now_seconds;
    // Writes stop while this many memtables are waiting to be flushed.
    size_t max_immutable_memtables = 2;
    // Each write is delayed by 1 ms once level 0 has this many tables...
    int level0_slowdown_writes_trigger = 8;
    // ...and writes stop until compaction brings it below this many.
    // Universal-style column families count sorted runs instead of L0
    // tables; FIFO ones and those without automatic compactions never stall
    // on these (see WriteStallCount in compaction.hpp).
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

    // Record a CRC32C of every new table file in the manifest (computed
    // while the file is written, so it costs no extra read). VerifyChecksums()
    // and BackupEngine then also compare each whole file against it, which
    // catches what per-block checksums cannot: a truncated, extended or
    // swapped file whose blocks are each intact. Tables written while it was
    // off have no recorded checksum and are checked block by block only.
    // Once a table with a checksum is in the manifest, builds older than
    // this option can no longer open the database.
    bool file_checksums = false;

    // Called on flushes, compactions, background errors, write stalls and
    // ingestion. See engine/listener.hpp for what a callback may do.
    std::vector<std::shared_ptr<EventListener>> listeners;

    // Keep latency histograms of Get, MultiGet, Write, flushes and
    // compactions (DB::GetLatency, GetProperty("kv.latency")). Costs two
    // clock reads per call.
    bool enable_latency_stats = true;

    // The default column family's settings, from the fields above.
    [[nodiscard]] ColumnFamilyOptions DefaultColumnFamilyOptions() const {
        ColumnFamilyOptions cf;
        cf.write_buffer_size = write_buffer_size;
        cf.memtable_bloom_size_ratio = memtable_bloom_size_ratio;
        cf.compaction = compaction;
        cf.disable_auto_compactions = disable_auto_compactions;
        cf.merge_operator = merge_operator;
        cf.compaction_filter = compaction_filter;
        cf.blob = blob;
        return cf;
    }

    // Testing only. Called with the name of each step of the flush and
    // recovery protocols (see db.cpp, "FaultPoint"). Throwing from it
    // simulates a crash right before that step: the step and everything
    // after it does not happen, and the DB accepts no more writes once the
    // crash hit background work. Throwing std::system_error instead injects
    // an I/O error at that step, handled exactly like a real one. May be
    // called from the background thread. Leave empty in production.
    std::function<void(std::string_view point)> fault_injection_hook;
};

// What DB::LoadLatestOptions read from a database's OPTIONS file
// (engine/options_file.hpp).
struct LoadedOptions {
    Options options;                                    // database-wide and default column family settings
    std::vector<ColumnFamilyDescriptor> column_families;  // the others
    std::vector<std::string> unknown_keys;              // written by a newer build; ignored
    std::filesystem::path file;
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

// The settings of a column family that may change while the DB is open
// (DB::SetColumnFamilyOptions); same meaning as in ColumnFamilyOptions.
struct MutableColumnFamilyOptions {
    size_t write_buffer_size = 0;
    bool disable_auto_compactions = false;
    CompactionOptions compaction{};
    BlobOptions blob{};
};

// The options that may change while the DB is open (DB::SetOptions); same
// meaning as the fields of Options with the same names. write_buffer_size,
// disable_auto_compactions and compaction are the default column family's.
struct MutableOptions {
    size_t write_buffer_size = 0;
    size_t max_immutable_memtables = 0;
    int level0_slowdown_writes_trigger = 0;
    int level0_stop_writes_trigger = 0;
    bool disable_auto_compactions = false;
    int max_background_compactions = 0;
    int max_subcompactions = 1;
    CompactionOptions compaction{};
    BlobOptions blob{};
};

struct ReadOptions {
    // Read the state as of this sequence number. Defaults to the latest.
    //
    // Use the sequence() of a Snapshot from DB::GetSnapshot(): compaction
    // keeps every version a live Snapshot can see. A bare sequence number
    // that no Snapshot protects may read data that compaction has already
    // merged away (older versions dropped).
    std::optional<SequenceNumber> snapshot;

    // User-defined timestamps (a comparator with a timestamp size, see
    // sstable::BytewiseComparatorWithU64Ts): read each key as it was at this
    // timestamp, i.e. its version with the largest timestamp <= this one.
    // Unset: the newest version. Throws std::invalid_argument on a database
    // without timestamps, and below the column family's
    // compaction.full_history_ts_low.
    std::optional<uint64_t> timestamp;

    // Iterators only: key range [lower_bound, upper_bound). Keys outside are
    // never returned, scans stop at the bounds, and tables entirely outside
    // the range are not read.
    std::optional<std::string> lower_bound;
    std::optional<std::string> upper_bound;

    // Keep the data blocks this read loads in the block cache. Turn off for
    // one-off bulk scans so they don't evict the blocks that hot reads use.
    // Blocks already cached are used either way.
    bool fill_cache = true;

    // Iterators only: read at least this many bytes at a time from each
    // table file while scanning, instead of one data block per read. 0
    // (the default) reads ahead automatically once an iterator reads blocks
    // back to back (see TableOptions max_auto_readahead_size). Worth
    // setting to a few hundred KiB for long scans on disks where each read
    // is expensive (network or spinning storage).
    size_t readahead_size = 0;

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

// One table of a column family (DB::GetLiveTables).
struct LiveTableInfo {
    uint64_t number = 0;
    int level = 0;
    uint64_t file_size = 0;
    uint64_t num_entries = 0;
    std::string smallest_key;  // user keys
    std::string largest_key;
    SequenceNumber max_sequence = 0;
    std::filesystem::path path;  // where the file is (see Options::db_paths)
};

// Write path counters since Open().
struct WriteStats {
    uint64_t writes = 0;        // Put / Delete / Write calls that succeeded
    uint64_t updates = 0;       // keys written (a batch counts each update)
    uint64_t groups = 0;        // WAL records written: one per commit group
    uint64_t wal_syncs = 0;     // fdatasync calls on the WAL by writers
    uint64_t wal_bytes = 0;     // payload bytes of updates appended to the WAL
    uint64_t wal_file_bytes = 0;  // bytes writers appended to WAL files (after wal_compression)
};

// Counters since Open(), for tests and metrics.
struct CompactionStats {
    uint64_t compactions = 0;       // merge compactions (files rewritten)
    uint64_t trivial_moves = 0;     // tables moved to the next level as-is
    uint64_t fifo_deletions = 0;    // FIFO compactions (tables deleted, nothing written)
    uint64_t tables_deleted = 0;    // tables those deleted
    uint64_t tables_deleted_in_range = 0;  // tables DeleteFilesInRange() dropped
    uint64_t failed = 0;            // automatic compactions that threw (retried later)
    uint64_t bytes_read = 0;
    uint64_t bytes_written = 0;
    uint64_t entries_dropped = 0;   // shadowed versions + obsolete tombstones (+ merged operands)
    uint64_t entries_filtered = 0;  // values the compaction filter removed or changed
    uint64_t blob_bytes_written = 0;  // part of bytes_written that went to blob files
    uint64_t blobs_relocated = 0;     // values moved out of old blob files (garbage collection)
    uint64_t blob_gc_compactions = 0;  // compactions picked by blob.gc_force_threshold
    uint64_t grandparent_cuts = 0;  // outputs cut early (max_grandparent_overlap_bytes)
    uint64_t compactions_capped = 0;  // picks cut down by max_compaction_bytes
};

// What DB::CreateCheckpoint() wrote.
struct CheckpointInfo {
    SequenceNumber sequence = 0;  // every write up to this one is in the checkpoint
    size_t table_files = 0;
    size_t linked_table_files = 0;  // hard-linked; the rest were copied
    size_t blob_files = 0;          // linked or copied like the tables
    size_t wal_files = 0;
    uint64_t wal_bytes = 0;
    // Table file number -> recorded whole-file CRC32 (Options::file_checksums),
    // for the tables that have one.
    std::map<uint64_t, uint32_t> table_checksums;
};

// Thrown when writes are rejected because an earlier WAL write failed and
// the log may now contain a partial record.
// DB::IngestExternalFiles().
struct IngestExternalFileOptions {
    // Remove the input files once they are safely in the database.
    bool delete_input_files = false;
};

// DB::DeleteFilesInRange().
struct DeleteFilesInfo {
    std::vector<uint64_t> table_numbers;  // the tables dropped
    uint64_t entries = 0;
    uint64_t bytes = 0;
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
// One update read back from the WAL (DB::GetUpdatesSince). `type` is what
// was written: kTypeValue, kTypeDeletion, kTypeSingleDeletion, kTypeMerge,
// kTypeWideColumnEntity (value = encoded columns, see DecodeWideColumns) or
// kTypeRangeDeletion (key = begin, value = end).
struct WalUpdate {
    SequenceNumber sequence = 0;
    uint32_t column_family = 0;  // ColumnFamilyHandle::id()
    ValueType type = ValueType::kTypeValue;
    std::string key;
    std::string value;
    bool operator==(const WalUpdate&) const = default;
};

// GetUpdatesSince(): the updates asked for are no longer in any WAL.
class WalUpdatesUnavailable : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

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
class DB;

// How a DB was opened: DB::Open, DB::OpenForReadOnly or DB::OpenAsSecondary.
enum class OpenMode { kReadWrite, kReadOnly, kSecondary };

// The state of one column family (see engine/column_family.hpp). Internal
// to the DB; which lock guards what is described at DB::mutex_.
class ColumnFamilyData {
public:
    struct ImmutableMemTable {
        std::shared_ptr<const MemTable> mem;
        // Oldest WAL that may hold this memtable's data (a memtable spans
        // every WAL from the one that was current when it became active).
        uint64_t log_number;
    };

    ColumnFamilyData(const DB* owner, uint32_t cf_id, const std::string& cf_name, ColumnFamilyOptions cf_options,
                     const sstable::Options& base_table_options)
        : db(owner),
          id(cf_id),
          name(cf_name),
          options(std::move(cf_options)),
          table_options(base_table_options),
          handle(cf_id, cf_name, this) {
        table_options.column_family_id = cf_id;
        table_options.column_family_name = cf_name;
        mutable_options.write_buffer_size = this->options.write_buffer_size;
        mem = NewMemTable(this->options.write_buffer_size);
        mutable_options.disable_auto_compactions = this->options.disable_auto_compactions;
        mutable_options.compaction = this->options.compaction;
        mutable_options.blob = this->options.blob;
    }
    ColumnFamilyData(const ColumnFamilyData&) = delete;
    ColumnFamilyData& operator=(const ColumnFamilyData&) = delete;

    const DB* const db;
    const uint32_t id;
    const std::string name;
    const ColumnFamilyOptions options;     // merge operator and compaction filter come from here
    sstable::Options table_options;        // the DB's, tagged with this column family
    ColumnFamilyHandle handle;

    // DB::mutable_mutex_.
    MutableColumnFamilyOptions mutable_options;

    // An empty memtable for a write buffer of `write_buffer_size`.
    [[nodiscard]] std::shared_ptr<MemTable> NewMemTable(size_t write_buffer_size) const {
        const double ratio = std::min(options.memtable_bloom_size_ratio, 0.25);
        return std::make_shared<MemTable>(
                ratio > 0 ? static_cast<size_t>(static_cast<double>(write_buffer_size) * ratio) : 0, cmp());
    }
    // The user-key order (Options::comparator; the same for every column family).
    [[nodiscard]] const sstable::Comparator* cmp() const noexcept { return table_options.comparator; }

    // Read state (DB::mutex_; see there for which other locks writers hold).
    std::shared_ptr<MemTable> mem;  // set by the constructor
    std::deque<ImmutableMemTable> imm;  // oldest first
    std::shared_ptr<const Version> current = std::make_shared<Version>();
    // Oldest WAL that may hold data of `mem`.
    uint64_t mem_log_number = 0;

    // Compaction state (DB::work_mutex_).
    CompactPointers compact_pointers{};
    CompactionsInProgress compactions;

    // Set (under every DB lock) when dropped; never cleared.
    std::atomic<bool> dropped{false};
};

class DB {
public:
    // Opens (or creates) the database with every column family it has. The
    // default column family uses the settings in `options`; the others use
    // them too (DefaultColumnFamilyOptions()), so pass descriptors (below)
    // for column families that need their own merge operator, compaction
    // filter or compaction settings.
    static std::unique_ptr<DB> Open(const Options& options, const std::filesystem::path& dir);
    // The same, with settings per column family: each descriptor names a
    // column family (a descriptor named "default" overrides the default
    // column family's settings from `options`). Column families that don't
    // exist are created if options.create_missing_column_families, and
    // Open throws std::invalid_argument otherwise. Existing column families
    // without a descriptor are opened with DefaultColumnFamilyOptions().
    static std::unique_ptr<DB> Open(const Options& options, const std::filesystem::path& dir,
                                    const std::vector<ColumnFamilyDescriptor>& column_families);
    // Names of the column families of the (closed or open) database in
    // `dir`, "default" first. Reads the manifest only.
    static std::vector<std::string> ListColumnFamilies(const std::filesystem::path& dir);

    // The settings the database last ran with, from the OPTIONS file it
    // writes when it opens and whenever its options change or a column
    // family comes or goes (the newest OPTIONS-NNNNNN in `dir`). Objects
    // (merge operator, compaction filter, caches, listeners, ...) and
    // db_paths are not stored: set them again before opening with these.
    // Throws if there is none or it can't be parsed.
    static LoadedOptions LoadLatestOptions(const std::filesystem::path& dir);

    // Read-only and secondary instances. Neither takes the directory lock
    // nor writes, renames or deletes any file (not even LOG: logging goes to
    // options.info_log, or nowhere), so they can run next to a primary
    // opened with Open(), in this process or another one. Every write,
    // Flush, compaction, ingest, checkpoint and column family change throws
    // DbWriteError; IsReadOnly() is true. The database must exist, and so
    // must every column family a descriptor names.
    //
    // OpenForReadOnly loads the database once: the tables the manifest
    // lists, plus the WALs replayed into memtables (a torn WAL tail is
    // skipped, not truncated). It is meant for a database that is closed or
    // whose primary doesn't change it; on a live primary, use a secondary.
    static std::unique_ptr<DB> OpenForReadOnly(const Options& options, const std::filesystem::path& dir,
                                               const std::vector<ColumnFamilyDescriptor>& column_families = {});
    // OpenAsSecondary follows a live primary: TryCatchUpWithPrimary() reads
    // the primary's current manifest and WALs again and switches readers to
    // that state. Between catch-ups it shows the state of the last one.
    // Tables stay open from the moment a catch-up sees them, so files the
    // primary deletes after a compaction keep working for iterators and
    // reads that still use them. Column families the primary creates appear
    // (GetColumnFamily) after a catch-up; dropped ones throw like dropped
    // handles. Snapshots on a secondary are only stable until the next
    // catch-up (the primary doesn't know about them and may compact away
    // what they see); iterators keep their state for as long as they live.
    static std::unique_ptr<DB> OpenAsSecondary(const Options& options, const std::filesystem::path& primary_dir,
                                               const std::vector<ColumnFamilyDescriptor>& column_families = {});
    // Secondary only (std::logic_error otherwise). Starts over if the
    // primary deleted a file or moved on to newer WALs while they were read
    // (up to 100 attempts); throws the last error if every attempt fails,
    // keeping the previous state. Each attempt reads the whole current
    // manifest twice and replays every WAL the primary still needs.
    void TryCatchUpWithPrimary();
    [[nodiscard]] OpenMode mode() const noexcept { return mode_; }

    ~DB();
    DB(const DB&) = delete;
    DB& operator=(const DB&) = delete;

    // Column families (see engine/column_family.hpp). Handles belong to the
    // DB and stay valid until it is closed.
    //
    // CreateColumnFamily adds an empty column family (durable when it
    // returns); throws std::invalid_argument if the name is taken or empty.
    // DropColumnFamily removes one and all of its data; the handle then
    // throws std::invalid_argument on use. The default one can't be dropped.
    ColumnFamilyHandle* CreateColumnFamily(const std::string& name, const ColumnFamilyOptions& options);
    void DropColumnFamily(ColumnFamilyHandle* column_family);
    [[nodiscard]] ColumnFamilyHandle* DefaultColumnFamily() const;
    // nullptr if there is no such (live) column family.
    [[nodiscard]] ColumnFamilyHandle* GetColumnFamily(std::string_view name) const;
    // Every live column family, by id ("default" first).
    [[nodiscard]] std::vector<ColumnFamilyHandle*> GetColumnFamilies() const;

    // The methods below without a column family argument work on the
    // default column family; the overloads with one take nullptr for it.

    void Put(const WriteOptions& options, std::string_view key, std::string_view value);
    void Delete(const WriteOptions& options, std::string_view key);

    // User-defined timestamps (Options::comparator with a timestamp size,
    // e.g. sstable::BytewiseComparatorWithU64Ts()): writes of `key` as of
    // timestamp `ts`; ReadOptions::timestamp reads as of a time. A Delete
    // hides the key from reads at or after its timestamp; a Merge operand
    // applies on top of the version below it. For each key, timestamps must
    // not decrease from one write to the next (a later write with an older
    // timestamp may be hidden by an earlier one with a newer timestamp).
    // With timestamps the writes without one, SingleDelete and
    // DeleteFilesInRange throw
    // std::invalid_argument; batches must hold only keys with timestamps
    // (WriteBatch::Put and friends taking a timestamp). Transactions take a
    // read and a commit timestamp (engine/transaction.hpp).
    void Put(const WriteOptions& options, std::string_view key, uint64_t ts, std::string_view value);
    void Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
             std::string_view value);
    void Delete(const WriteOptions& options, std::string_view key, uint64_t ts);
    // Hides every version with a timestamp <= ts of the keys in [begin, end)
    // from reads at ts or later; reads at earlier times still see them. Like
    // any write, ts must not be below a timestamp the keys already have.
    void DeleteRange(const WriteOptions& options, std::string_view begin, std::string_view end, uint64_t ts);
    void DeleteRange(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view begin,
                     std::string_view end, uint64_t ts);
    void Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts);
    void Merge(const WriteOptions& options, std::string_view key, uint64_t ts, std::string_view operand);
    void Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
               std::string_view operand);
    void Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
             std::string_view value);
    void Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key);
    // Deletes `key` like Delete, for keys used in strict put / delete
    // cycles: queue entries, index entries, anything inserted once and
    // removed once. The contract: the key is never written with Delete,
    // DeleteRange or Merge, and gets at most one Put between SingleDeletes
    // (Put, SingleDelete, Put, SingleDelete, ... is fine). In return, the
    // tombstone and the put it deletes vanish together in the first
    // compaction that sees both in one snapshot stripe, even with older
    // data below, where a Delete would have to travel on to the last level;
    // scans over recently emptied ranges stop paying for tombstones early.
    // Reads treat it exactly like Delete. If the contract is broken, an
    // older version of the key may reappear. Older builds can't read a WAL
    // or table that holds a SingleDelete.
    void SingleDelete(const WriteOptions& options, std::string_view key);
    void SingleDelete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key);
    void Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
               std::string_view operand);
    void DeleteRange(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view begin,
                     std::string_view end);
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                 std::string_view key) const;
    [[nodiscard]] std::vector<std::optional<std::string>> MultiGet(const ReadOptions& options,
                                                                   ColumnFamilyHandle* column_family,
                                                                   const std::vector<std::string_view>& keys) const;
    [[nodiscard]] std::unique_ptr<DBIterator> NewIterator(const ReadOptions& options,
                                                          ColumnFamilyHandle* column_family) const;

    // Wide-column entities (engine/wide_columns.hpp): `columns` (any order,
    // unique names; "" is the default column) replace the key's value as one
    // entry. Get(), MultiGet() and iterators' value() return the default
    // column (empty if there is none); GetEntity() and iterators' columns()
    // return every column, and a plain value as one default column. A Merge
    // on an entity applies to its default column, and the result is a plain
    // value. Compaction filters don't see entities. Transactions don't
    // support PutEntity yet. Older builds can't read a WAL or table that
    // holds an entity. Throws std::invalid_argument on duplicate names.
    void PutEntity(const WriteOptions& options, std::string_view key, const WideColumns& columns);
    void PutEntity(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                   const WideColumns& columns);
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options, std::string_view key) const;
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                       std::string_view key) const;

    // A key's merge operands as stored, oldest first, and the value they
    // apply to, without merging them (no merge operator needed): for
    // operands that are expensive to merge, or to merge them yourself.
    // nullopt if the key has neither (absent or deleted). `base` is the
    // newest value under the operands (an entity's default column), or
    // nullopt if they apply to "no value".
    struct MergeOperands {
        std::optional<std::string> base;
        std::vector<std::string> operands;  // oldest first
    };
    [[nodiscard]] std::optional<MergeOperands> GetMergeOperands(const ReadOptions& options, std::string_view key) const;
    [[nodiscard]] std::optional<MergeOperands> GetMergeOperands(const ReadOptions& options,
                                                                ColumnFamilyHandle* column_family,
                                                                std::string_view key) const;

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

    // Two-phase commit, the WAL side of TransactionDB's Prepare (see
    // engine/transaction_db.hpp); applications use TransactionDB.
    //   kPrepare: logs `batch` under `name` (unique among prepared
    //     transactions) without applying it.
    //   kCommit: applies `batch` (what was prepared) and ends `name`'s
    //     prepared state, in one WAL record.
    //   kRollback: ends `name`'s prepared state; `batch` is ignored.
    // The WAL is required (no disable_wal). Prepared transactions survive a
    // crash: TakeRecoveredTransactions() hands them over after Open.
    enum class TwoPhaseOp : uint8_t { kPrepare, kCommit, kRollback };
    void WriteTwoPhase(const WriteOptions& options, TwoPhaseOp op, std::string_view name, const WriteBatch& batch);
    struct RecoveredTransaction {
        std::string name;
        WriteBatch batch;
    };
    // The transactions that were prepared, and neither committed nor rolled
    // back, when the database was last closed or crashed, oldest first.
    // Once: later calls return nothing. They stay prepared (their WAL
    // records are kept) until committed or rolled back with WriteTwoPhase.
    [[nodiscard]] std::vector<RecoveredTransaction> TakeRecoveredTransactions();
    [[nodiscard]] size_t NumPreparedTransactions() const;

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
    // object and may outlive it (but can't Refresh() after the DB closes,
    // and must not Refresh() while it is closing). Without
    // ReadOptions::snapshot, DBIterator::Refresh() moves it to the newest
    // data.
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
    IngestInfo IngestExternalFiles(ColumnFamilyHandle* column_family, const std::vector<std::filesystem::path>& files,
                                   const IngestExternalFileOptions& options = {});

    // Approximate bytes on disk used by the user keys in each [begin, end)
    // range (nullopt = unbounded), from the tables' index blocks; data
    // still in memtables is not counted.
    [[nodiscard]] std::vector<uint64_t> GetApproximateSizes(
            const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& ranges) const;
    [[nodiscard]] std::vector<uint64_t> GetApproximateSizes(
            ColumnFamilyHandle* column_family,
            const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& ranges) const;

    // Deletes a database: every file the DB owns in `dir` (tables, WALs,
    // manifests, CURRENT, LOG, LOCK), then `dir` itself if nothing else is
    // left in it. Fails if the database is open. A missing `dir` is fine.
    static void Destroy(const std::filesystem::path& dir);
    // Also removes this database's tables from options.db_paths.
    static void Destroy(const std::filesystem::path& dir, const Options& options);

    // Rebuilds a database whose manifest is lost or damaged (Open() throws
    // ManifestCorruptionError) from whatever tables and WALs are left:
    //   * every table that reads back cleanly is kept; a damaged one is
    //     moved to <dir>/lost/ (its data is lost);
    //   * every WAL is replayed up to its first bad record;
    //   * everything is merged into fresh tables in level 1 (newest version
    //     of each key wins, tombstones and range deletes applied, merge
    //     operands combined with options.merge_operator), described by a new
    //     manifest. Old tables and WALs are deleted after that commits.
    //   * each column family is rebuilt on its own (tables record which one
    //     they belong to); `column_families` supplies merge operators for
    //     the ones that need one (by name; the rest use `options`). A column
    //     family whose name is lost with its tables (only WAL data survives)
    //     comes back as "lost_<id>".
    // The database must not be open. Writes that were only in a damaged
    // table or after a bad WAL record are lost; everything else is kept.
    static RepairInfo Repair(const std::filesystem::path& dir, const Options& options = {},
                             const std::vector<ColumnFamilyDescriptor>& column_families = {});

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
    // The same for one column family's settings.
    [[nodiscard]] MutableColumnFamilyOptions GetColumnFamilyOptions(ColumnFamilyHandle* column_family) const;
    void SetColumnFamilyOptions(ColumnFamilyHandle* column_family, const MutableColumnFamilyOptions& options);

    // The options the DB was opened with (block cache and similar filled
    // in). The fields in MutableOptions show their values at Open().
    [[nodiscard]] const Options& GetOptions() const noexcept { return options_; }
    // A column family's merge operator (null if none; null handle: the
    // default column family's).
    [[nodiscard]] std::shared_ptr<const MergeOperator> MergeOperatorOf(ColumnFamilyHandle* column_family) const;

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
    //
    // Universal compaction style: merges every sorted run of the column
    // family into the last level (the whole column family, whatever the
    // range).
    void CompactRange(std::optional<std::string_view> begin, std::optional<std::string_view> end);

    void CompactRange(ColumnFamilyHandle* column_family, std::optional<std::string_view> begin,
                      std::optional<std::string_view> end);

    // Deletes the user keys in [begin, end) and gives back their space at
    // once: drops the tables of levels 1 and up whose keys all lie in the
    // range, without reading or rewriting them, in one manifest edit.
    // Tables that only overlap the range, level 0 tables, and the memtables
    // keep their data until compactions reach it.
    //
    // With `delete_range` (the default) it first writes DeleteRange(begin,
    // end), synced, so the whole range reads as deleted from then on, also
    // after a crash; tables newer than that tombstone are kept, so it can't
    // drop the tombstone itself.
    // Without it, it only drops tables: keys in the range that also live in
    // tables it keeps (a level 0 table, a table that sticks out of the
    // range, an older version deeper down) can come back with an older
    // value, and keys in the dropped tables that a range tombstone there
    // hid come back. Neither mode keeps what a snapshot taken before the
    // call reads in the range: the dropped tables are gone for every
    // reader that starts afterwards (iterators already open still see
    // them). Universal and FIFO compaction keep most tables in level 0,
    // which this never drops.
    DeleteFilesInfo DeleteFilesInRange(std::string_view begin, std::string_view end, bool delete_range = true);
    DeleteFilesInfo DeleteFilesInRange(ColumnFamilyHandle* column_family, std::string_view begin,
                                       std::string_view end, bool delete_range = true);

    // Merges every table of `level` (0 .. kNumLevels - 2) with the
    // overlapping tables of `level + 1`, as one compaction, regardless of
    // level budgets. Memtables are not flushed. For tests and tools.
    void CompactLevel(int level, ColumnFamilyHandle* column_family = nullptr);

    // The tables of a column family, by level (level 0 newest first, other
    // levels in key order).
    [[nodiscard]] std::vector<LiveTableInfo> GetLiveTables(ColumnFamilyHandle* column_family = nullptr) const;

    // Compacts the named tables (numbers from GetLiveTables) into
    // `output_level`, as one compaction, and returns the tables it wrote
    // there (the moved table itself when one table just changes level).
    // The inputs may lie in two levels: the shallowest one and
    // output_level. What keeps reads correct is added:
    //   - level 0 inputs take every level 0 table overlapping them;
    //   - the tables of output_level that overlap the inputs are merged in;
    //   - with output_level equal to the inputs' level (>= 1), the tables
    //     between them are rewritten too (a level's tables can't overlap).
    // Throws std::invalid_argument when a table is not live in the column
    // family, an input lies below output_level or in a third level, a level
    // between the inputs and output_level holds keys in their range (compact
    // into that level instead), level 0 is the output of level 0 inputs, or
    // the column family uses FIFO style. Memtables are not flushed.
    std::vector<uint64_t> CompactFiles(const std::vector<uint64_t>& file_numbers, int output_level,
                                       ColumnFamilyHandle* column_family = nullptr);

    // Sequence number of the most recent write (0 for an empty database).
    [[nodiscard]] SequenceNumber LastSequence() const;

    // Change feed: the committed updates with sequence numbers >= `since`
    // (0 counts as 1), oldest first, up to `max_updates` of them, read from
    // the WAL files (live and archived, see Options::wal_ttl_seconds). An
    // empty result means none newer than LastSequence() at the call. Read on
    // with since = last returned sequence + 1. Updates of every column
    // family come in one stream; a write batch's updates have consecutive
    // sequence numbers. Prepared transactions show up when they commit.
    // Writes with WriteOptions::disable_wal and ingested files never show
    // up: their sequence numbers are skipped. Throws WalUpdatesUnavailable
    // if `since` is older than every update still in a WAL (start again from
    // a checkpoint or a full scan), and WalCorruptionError for a damaged
    // WAL. Safe while other threads write. Each call reads the WAL file it
    // starts in from its beginning, so read in pages of thousands.
    [[nodiscard]] std::vector<WalUpdate> GetUpdatesSince(SequenceNumber since, size_t max_updates = 4096) const;

    // Freeze the active memtable (no-op if it is empty) without flushing it.
    // It stays readable and its WAL is kept until the next flush (which, with
    // a background thread, may come at any time).
    void SwitchMemTable();

    // Freeze the active memtables and flush every immutable memtable (of
    // every column family) to an SSTable, in the calling thread. When it
    // returns, all data written before the call is in tables. Compactions the new tables need run in
    // the background (or, without a background thread, before returning).
    void Flush();

    // Blocks until the background thread has nothing left to do (all
    // memtables flushed, every level within budget). Rethrows the error of a
    // failed background round. No-op without a background thread.
    void WaitForBackgroundWork();

    // Introspection, mainly for tests and metrics. `column_family` null =
    // the default one.
    [[nodiscard]] size_t NumImmutableMemTables(ColumnFamilyHandle* column_family = nullptr) const;
    [[nodiscard]] size_t ActiveMemTableUsage(ColumnFamilyHandle* column_family = nullptr) const;
    [[nodiscard]] uint64_t CurrentLogNumber() const;
    // Oldest WAL still needed (by any column family).
    [[nodiscard]] uint64_t MinLogNumber() const;
    [[nodiscard]] size_t NumTableFiles(ColumnFamilyHandle* column_family = nullptr) const;
    // Live table numbers: level 0 newest first, then each deeper level in
    // key order.
    [[nodiscard]] std::vector<uint64_t> TableFileNumbers(ColumnFamilyHandle* column_family = nullptr) const;
    [[nodiscard]] size_t NumFilesAtLevel(int level, ColumnFamilyHandle* column_family = nullptr) const;
    [[nodiscard]] uint64_t BytesAtLevel(int level, ColumnFamilyHandle* column_family = nullptr) const;
    // Live table infos (with levels), same order as TableFileNumbers().
    [[nodiscard]] std::vector<TableFileInfo> LiveTableInfos(ColumnFamilyHandle* column_family = nullptr) const;
    // Files per level, e.g. "1 0 3" (trailing empty levels omitted).
    [[nodiscard]] std::string LevelSummary(ColumnFamilyHandle* column_family = nullptr) const;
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

    // Makes a read-only database writable again without closing it, once
    // the cause (say, a full disk) is fixed: writes a fresh manifest, moves
    // writes to a new WAL, and flushes every memtable, so every write that
    // returned successfully is in a table before new writes are accepted (the
    // old WALs are no longer needed and go). Also clears a failed background
    // flush or compaction (see WaitForBackgroundWork) and lets background
    // work run again. No-op on a healthy database. Throws the error that
    // stopped it (the database then stays, or becomes again, read-only), or
    // DbWriteError when the database can't resume: opened read-only or as a
    // secondary, or stopped by a simulated crash. Options::
    // max_auto_resume_attempts calls this automatically.
    void Resume();
    // Why the DB became read-only (empty while it is writable).
    [[nodiscard]] std::string ReadOnlyReason() const;

    // Text about the DB's state, or nullopt for an unknown name:
    //   "kv.stats"                       everything below plus counters, as a report
    //   "kv.levels"                      files and bytes per level
    //   "kv.sstables"                    every live table: level, number, size, key range
    //   "kv.num-files-at-level<N>"       number of tables in level N
    //   "kv.approximate-memory-usage"    bytes in memtables + block cache
    //   "kv.estimate-table-readers-mem"  index + filter bytes pinned by open tables
    //   "kv.base-level"                  level that level 0 compacts into (leveled style)
    //   "kv.last-sequence"               sequence number of the latest write
    //   "kv.total-sst-size"              bytes of the column family's live tables
    //   "kv.num-blob-files"              blob files the column family's tables use
    //   "kv.total-blob-file-size"        their bytes
    //   "kv.blob-garbage-size"           record bytes in them no live table points to
    //   "kv.read-only"                   "0", or "1: <reason>"
    //   "kv.latency"                     latency percentiles per operation
    //   "kv.column-families"             names of the column families, one per line
    // The level properties (num-files-at-level, levels, sstables) describe
    // the default column family; the overload takes another. "kv.stats"
    // covers every column family.
    [[nodiscard]] std::optional<std::string> GetProperty(std::string_view name) const;
    [[nodiscard]] std::optional<std::string> GetProperty(ColumnFamilyHandle* column_family,
                                                         std::string_view name) const;

    // Reads every block of every live table, verifying checksums and key
    // order (see Options::paranoid_checks), and compares each table that has
    // a recorded whole-file checksum (Options::file_checksums) against it. Throws sstable::CorruptionError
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
    using CfdRef = std::shared_ptr<ColumnFamilyData>;

    DB(Options options, std::filesystem::path dir);

    // The column family behind a handle (null: the default one). Throws
    // std::invalid_argument for a dropped one or another DB's.
    [[nodiscard]] ColumnFamilyData* Cfd(const ColumnFamilyHandle* handle) const;
    // Live column families, by id (takes mutex_).
    [[nodiscard]] std::vector<CfdRef> LiveColumnFamilies() const;
    // Creates the in-memory state of a column family that the manifest has
    // (Recover, CreateColumnFamily). Requires writer_mutex_ and work_mutex_.
    CfdRef AddColumnFamilyLocked(uint32_t id, const std::string& name, const ColumnFamilyOptions& options);
    [[nodiscard]] ColumnFamilyOptions OptionsFor(const std::string& name) const;

    // What a read sees: memtables (newest first) and the Version, at a
    // fixed sequence number.
    struct ReadView {
        SequenceNumber snapshot = 0;
        std::vector<std::shared_ptr<const MemTable>> memtables;
        std::shared_ptr<const Version> version;
        // User-defined timestamps: the read timestamp, encoded; a lookup
        // key is the user's key plus this. Empty without timestamps.
        std::string ts_suffix;
        [[nodiscard]] std::string LookupKeyFor(std::string_view key) const {
            std::string out(key);
            out += ts_suffix;
            return out;
        }
    };
    ReadView GetReadView(const ReadOptions& options, const ColumnFamilyData& cfd) const;
    // The order of the keys applications pass in: cmp_, or with timestamps
    // the order of keys without them (bytewise, see
    // sstable::BytewiseComparatorWithU64Ts).
    // Throws std::invalid_argument for a write with (`with`) or without a
    // timestamp that doesn't match the comparator.
    void RequireTimestamps(bool with, const char* what) const;
    [[nodiscard]] const sstable::Comparator* KeyComparator() const noexcept {
        return sstable::TimestampSize(cmp_) > 0 ? sstable::BytewiseComparator() : cmp_;
    }
    std::optional<std::string> LookupKey(const ColumnFamilyData& cfd, const ReadView& view, std::string_view key,
                                         bool fill_cache, LookupMemo* memo = nullptr) const;
    // Feeds `state` from every source of `view` and finalizes it.
    void RunLookup(const ReadView& view, LookupState& state, bool fill_cache, LookupMemo* memo = nullptr) const;
    // Whether new tables of `cfd` record their deletion count (takes mutable_mutex_).
    bool CountsDeletions(const ColumnFamilyData& cfd) const;

    friend class Transaction;
    friend class PessimisticTransaction;

    // A writer waiting in writers_ (lives on the writer's stack).
    struct PendingWrite {
        PendingWrite(const WriteBatch* b, bool s, bool no_wal, const std::function<void()>* v)
            : batch(b), sync(s && !no_wal), disable_wal(no_wal), validate(v) {}
        struct TwoPhase {
            TwoPhaseOp op;
            std::string_view name;
        };
        const WriteBatch* batch;
        bool sync;
        bool disable_wal;
        // Run by the leader, with writer_mutex_ held, right before the batch
        // is logged; throwing fails this write only. A write with one never
        // rides in another writer's group (see CommitGroupLocked).
        const std::function<void()>* validate;
        // Set for WriteTwoPhase: always its own group.
        const TwoPhase* two_phase = nullptr;
        bool done = false;
        std::exception_ptr error;
        std::condition_variable cv;
    };

    void Recover();
    // Read-only and secondary instances (see OpenForReadOnly).
    struct LoadedState;
    static std::unique_ptr<DB> OpenWithoutWriting(const Options& options, const std::filesystem::path& dir,
                                                  const std::vector<ColumnFamilyDescriptor>& column_families,
                                                  OpenMode mode);
    [[nodiscard]] LoadedState LoadState(const std::map<uint64_t, FileRef>& open_tables) const;
    void InstallState(LoadedState& state);
    void ThrowIfNotWritable() const;
    void WriteImpl(const WriteOptions& options, const WriteBatch& batch, const std::function<void()>* validate,
                   const PendingWrite::TwoPhase* two_phase = nullptr);
    // Logs the prepared transactions into a new WAL (each WAL starts with
    // them, so the live WALs always hold every prepare). writer_mutex_.
    void LogPreparedLocked(WalWriter& wal);
    std::vector<PendingWrite*> CommitTwoPhaseLocked(PendingWrite* self);
    // Sequence number of the newest write that affects `key` (a point
    // version or a covering range tombstone), 0 if none. Exact as long as a
    // snapshot older than that write is live (compaction keeps it then).
    // Throws TransactionConflict if `key` has a version newer than
    // `snapshot`, or (with timestamps) one with a timestamp after `max_ts`.
    // Defined in transaction.cpp.
    void CheckTransactionKey(const ColumnFamilyData& cfd, const std::string& key, SequenceNumber snapshot,
                             std::optional<uint64_t> max_ts) const;
    // With timestamps `key` has none, and only versions with a timestamp
    // <= max_ts count.
    [[nodiscard]] SequenceNumber NewestSequenceForKey(const ColumnFamilyData& cfd, std::string_view key,
                                                      uint64_t max_ts = UINT64_MAX) const;
    // Leader side of group commit: requires writer_mutex_; `self` is at the
    // head of writers_. Returns the writers committed with it (self first).
    std::vector<PendingWrite*> CommitGroupLocked(PendingWrite* self);

    // The *Locked helpers require writer_mutex_.
    void ThrowIfWriteFailedLocked() const;
    // Makes the DB read-only (first reason wins) and wakes stalled writers.
    void MarkReadOnly(const std::string& why);
    void AutoResumeLoop();
    void StopAutoResume();
    void MakeRoomForWrite();
    // Tells wbm_ what this database's memtables hold. Writer side (reads
    // the active memtables' counters); takes mutex_ shared.
    void ReportBufferUsageLocked();
    // Bytes held by frozen memtables of all column families. mutex_.
    size_t ImmutableBufferBytesLocked() const;
    void RecordStall(uint64_t WriteStallStats::*counter, std::chrono::steady_clock::time_point start);
    void StartBackgroundThread();
    void StopBackgroundThread();
    void ScheduleBackgroundWork();
    void BackgroundLoop(bool periodic);
    [[nodiscard]] uint64_t NowSeconds() const;
    // cfd.table_options with the codec for a table written to `level`.
    [[nodiscard]] sstable::Options TableOptionsForLevel(const ColumnFamilyData& cfd, int level, bool bottommost) const;
    // Turns a trivial move into a rewrite when the table's codec differs
    // from the one its new level uses.
    void MarkRecompress(const ColumnFamilyData& cfd, const Version& version, Compaction& c) const;
    // One unit of background work: a flush pass or one compaction. Returns
    // false if there was nothing it could do.
    bool BackgroundWorkUnit();
    bool ShuttingDown() const;
    // Runs one automatic compaction (work_mutex_ held through `work`; it is
    // released during the merge). Failures other than a failed manifest
    // write are counted and return false.
    bool CompactOrCount(std::unique_lock<std::mutex>& work, ColumnFamilyData& cfd, const Compaction& c);
    // Freezes the active memtable of each column family in `cfds` (null:
    // all) that has data, starting a new WAL. Requires writer_mutex_.
    // force_new_wal: open a new WAL even if every memtable is empty, and
    // don't sync the old one (Resume(): it is flushed from memory instead).
    void SwitchMemTablesLocked(const std::vector<ColumnFamilyData*>* cfds = nullptr, bool force_new_wal = false);
    // Requires flush_mutex_ (takes work_mutex_ for each commit). Flushes
    // every immutable memtable of every column family.
    void FlushImmutableMemTablesLocked();
    // Flushes the oldest immutable memtable of `cfd`; false if it has none.
    bool FlushOldestMemTableLocked(ColumnFamilyData& cfd);
    // Deletes the WALs older than `min_log` (closed ones, see old_wal_bytes_).
    void DeleteObsoleteWals(uint64_t min_log);
    // Deletes a WAL that recovery no longer needs, or with wal_ttl_seconds
    // moves it into the archive. PurgeWalArchive() deletes archived WALs
    // older than the TTL.
    void RetireWal(uint64_t number);
    void PurgeWalArchive();
    [[nodiscard]] std::filesystem::path WalArchiveDir() const { return dir_ / "archive"; }
    // Log numbers of every live column family (the oldest WAL it may still
    // need), as of now; `flushed` gets `flushed_log` instead.
    void AddLogNumbersLocked(VersionEdit& edit, const ColumnFamilyData* flushed, uint64_t flushed_log) const;
    // Picks a compaction any column family needs that doesn't conflict with
    // running ones. Requires work_mutex_.
    std::optional<std::pair<ColumnFamilyData*, Compaction>> PickCompactionLocked();
    void LogAndApplyLocked(const VersionEdit& edit);
    void WriteNewManifestLocked(const manifest::VersionState& state);
    void DeleteObsoleteFiles();
    FileRef OpenTable(const TableFileInfo& info) const;
    // Options::db_paths: the path id of tables written to `level`, the
    // directory of a path id, and where table `info` is (its recorded path,
    // else wherever it is found; the recorded one if nowhere).
    [[nodiscard]] uint32_t PathIdForLevel(int level) const;
    [[nodiscard]] const std::filesystem::path& TableDir(uint32_t path_id) const;
    [[nodiscard]] std::filesystem::path FindTableFile(const TableFileInfo& info) const;
    // Blob files (engine/blob.hpp): the shared BlobFile of each blob file a
    // table references (created on first use); the value an index points
    // to; what a flush or compaction of `cfd` needs to write blob files.
    [[nodiscard]] std::vector<BlobFileRef> BlobFilesFor(const TableFileInfo& info) const;
    // `ts_size` > 0: only the keys without their timestamps are compared
    // (user_key may also have none).
    [[nodiscard]] std::string ResolveBlob(std::string_view user_key, std::string_view index,
                                          size_t ts_size = 0) const;
    [[nodiscard]] BlobSettings BlobSettingsFor(const ColumnFamilyData& cfd, const Version* gc_base);
    // Runs compactions until every level is within budget (in the calling
    // thread: synchronous mode and recovery). Failures other than a failed
    // manifest write are counted and swallowed: compaction is maintenance, a
    // failed one is retried after the next flush.
    void MaybeCompact();
    // Runs `c`: registers it in compactions_, merges with work_mutex_
    // released, then commits with it held again. `work` must own
    // work_mutex_, and `c` must not conflict with a running compaction.
    void RunCompactionLocked(std::unique_lock<std::mutex>& work, ColumnFamilyData& cfd, const Compaction& c,
                             bool manual = false);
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
    std::vector<ColumnFamilyDescriptor> descriptors_;  // from Open (fixed afterwards)
    // Open tables, at most max_open_files - 10 (see Options).
    const std::shared_ptr<TableCache> table_cache_;
    // Whether a BlobFile no table references any more is unlinked: only in
    // a writable DB, from the end of Open until it closes or turns read-only.
    const std::shared_ptr<std::atomic<bool>> blob_may_delete_ = std::make_shared<std::atomic<bool>>(false);
    mutable std::mutex blob_mutex_;  // leaf lock: blob_registry_
    mutable std::map<uint64_t, std::weak_ptr<const BlobFile>> blob_registry_;
    // Points at this DB until it closes; iterators' Refresh() checks it.
    std::shared_ptr<const DB* const> alive_ = std::make_shared<const DB* const>(this);
    // With timestamps, readers resolve values under the key with another
    // timestamp (a lookup's read timestamp) or none (iterators).
    const LookupState::BlobResolver blob_resolver_ = [this](std::string_view key, std::string_view index) {
        return ResolveBlob(key, index, sstable::TimestampSize(cmp_));
    };
    std::shared_ptr<Logger> logger_;  // set by Open() before anything else runs
    std::unique_ptr<fileutil::FileLock> dir_lock_;  // LOCK, held while open (Open() only)
    OpenMode mode_ = OpenMode::kReadWrite;           // fixed by the Open* function
    // Secondary: serializes catch-ups; the tables the last one opened.
    std::mutex catch_up_mutex_;
    std::map<uint64_t, FileRef> secondary_tables_;

    // Lock order: manual_mutex_, writer_mutex_, flush_mutex_, work_mutex_,
    // then mutex_.
    //
    // manual_mutex_ serializes manual compactions (CompactRange, CompactLevel).
    // Code holding it never takes writer_mutex_: a writer stopped on L0 holds
    // that lock while it waits for the manual compaction.
    std::mutex manual_mutex_;
    // writer_mutex_ serializes writers: WAL appends, memtable inserts,
    // memtable switches. Held by user threads only.
    mutable std::mutex writer_mutex_;
    // flush_mutex_ serializes flushes (they must commit oldest memtable
    // first). Held for a whole flush pass, including its file I/O.
    std::mutex flush_mutex_;
    // work_mutex_ guards the manifest and what goes with it (version_, each
    // column family's compact_pointers and compactions). Held only to pick
    // a compaction and to commit a flush or compaction, never during a
    // merge or table write.
    mutable std::mutex work_mutex_;
    // Signalled (with work_mutex_) when a compaction finishes.
    std::condition_variable work_cv_;
    // mutex_ guards the state readers see, plus the background-thread flags.
    // Held exclusively only for short in-memory updates.
    mutable std::shared_mutex mutex_;
    // Signalled (with mutex_) whenever background work makes progress or
    // its state changes: stalled writers, the background thread and
    // WaitForBackgroundWork() wait on it.
    std::condition_variable_any state_changed_;

    // Read by readers (mutex_). A column family's mem, imm (push),
    // mem_log_number, and log_number_ and last_sequence_ change under
    // writer_mutex_ + mutex_; its current under work_mutex_ + mutex_; its
    // imm (pop) under flush_mutex_ + work_mutex_ + mutex_.
    //
    // cfs_ (the live column families) changes under writer_mutex_ +
    // work_mutex_ + mutex_ (+ flush_mutex_ to drop one), so holding any of
    // writer_mutex_, work_mutex_ or mutex_ is enough to read it.
    std::map<uint32_t, CfdRef> cfs_;
    std::vector<CfdRef> all_cfs_;  // every one ever opened, for the handles (mutex_)
    ColumnFamilyData* default_cf_ = nullptr;
    uint64_t log_number_{0};             // number of the current WAL
    SequenceNumber last_sequence_{0};
    uint64_t manifest_number_{0};
    // Sizes of the WALs before the current one that are still on disk
    // (max_total_wal_size). mutex_.
    std::map<uint64_t, uint64_t> old_wal_bytes_;

    // Options changeable at runtime. mutable_mutex_ is a leaf lock (also
    // serializes SetOptions).
    mutable std::mutex mutable_mutex_;

    // Leaf lock: held while WAL files are retired, purged, or listed and
    // opened by GetUpdatesSince, so a reader never misses a file moving.
    // Options::row_cache with this database's id in it (cache null: none).
    const RowCacheRef row_cache_ref_{options_.row_cache.get(), options_.row_cache ? options_.row_cache->NewId() : 0};
    mutable std::mutex wal_archive_mutex_;
    std::map<uint64_t, uint64_t> wal_archive_;
    // Options::write_buffer_manager, or this database's own one for
    // db_write_buffer_size (null: none).
    const std::shared_ptr<WriteBufferManager> wbm_ =
            options_.write_buffer_manager ? options_.write_buffer_manager
            : options_.db_write_buffer_size > 0 ? std::make_shared<WriteBufferManager>(options_.db_write_buffer_size)
                                                : nullptr;  // archived WAL -> NowSeconds() when archived
    mutable std::map<uint64_t, SequenceNumber> wal_first_seq_;  // WAL -> its first update's sequence
    const std::shared_ptr<SstFileManager> sfm_ = options_.sst_file_manager;
    const sstable::Comparator* const cmp_ = options_.table_options.comparator;
    std::map<uint64_t, uint64_t> blob_file_sizes_;  // live blob file -> size, for sfm_ (work_mutex_)
    void ReportSpaceLocked();  // requires work_mutex_ (or recovery)
    // Writes OPTIONS-N with the current settings and removes older ones.
    // Advisory: a failure is logged, not thrown.
    void WriteOptionsFile() noexcept;
    ColumnFamilyHandle* CreateColumnFamilyLocked(const std::string& name, const ColumnFamilyOptions& options);
    void DropColumnFamilyLocked(ColumnFamilyHandle* column_family);
    std::mutex options_file_mutex_;  // leaf lock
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

    // Prepared two-phase commit transactions by name, oldest first by
    // insertion (writer_mutex_), and those recovered at Open not yet taken.
    std::vector<std::pair<std::string, WriteBatch>> prepared_;
    std::vector<RecoveredTransaction> recovered_transactions_;

    // Work state (work_mutex_).
    std::optional<manifest::Writer> manifest_;
    manifest::VersionState version_;     // what the manifest says right now
    size_t running_compactions_ = 0;     // in every column family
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
    // Automatic Resume() (Options::max_auto_resume_attempts): one thread,
    // started the first time the database becomes read-only.
    std::mutex resume_mutex_;  // leaf lock
    std::condition_variable resume_cv_;
    std::thread resume_thread_;
    bool resume_pending_{false};   // became read-only; the thread should start trying
    bool resume_active_{false};    // the thread is in its retry loop
    bool resume_stop_{false};
    uint64_t resumes_{0};          // successful Resume() calls (read_only_mutex_)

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
    // Bumped by a stalled writer's retry; a unit that started before it
    // doesn't report its failure as bg_error_.
    uint64_t bg_epoch_ = 0;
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
