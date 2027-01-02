# lsm-kv

An embedded key-value store for C++20, built as a log-structured merge tree
(LSM tree). Keys and values are arbitrary byte strings, kept in key order.

- **Durable writes.** Every write goes to a checksummed write-ahead log
  (WAL) first. With `sync = true`, a write survives power loss. WAL records
  can be compressed with Snappy or zstd.
- **Atomic batches and group commit.** A `WriteBatch` applies many updates
  at once, all or nothing. When several threads write at the same time,
  their writes share one WAL append and one `fdatasync`.
- **Snapshots and range scans.** Iterators go forward and backward, can be
  bounded to a key range, and see a fixed point-in-time view.
- **Column families.** Separate keyspaces in one database, each with its
  own memtable, levels and compaction settings, sharing one WAL. A batch
  that spans several families is still atomic, and families can be created
  and dropped while the database is open.
- **Leveled, universal or FIFO compaction on a thread pool.** Leveled keeps
  reads and space tight; universal (size-tiered) writes each byte fewer
  times; FIFO deletes the oldest tables past a size or age limit (logs,
  metrics), optionally merging small tables so reads stay fast. Leveled
  style can size its levels from the bottom up, so obsolete data takes at
  most ~10% of the space however large the database grows, and can rewrite
  tables past a given age so deletes and TTLs reach data nobody compacts.
  The style is chosen per column family and can change at runtime. Flushes never wait behind a compaction, several
  compactions run at once on key ranges that don't overlap, and one large
  compaction can be split into subcompactions that run in parallel. Writes
  slow down, then stop, only when all of that falls behind.
- **Key-value separation for large values.** Values above a size threshold
  go to blob files, and the tables keep a small pointer, so compactions move
  pointers instead of rewriting the values. Compactions relocate the live
  values out of the oldest blob files, and out of any blob file that is
  mostly garbage (the manifest tracks how much of each is still live); a
  blob file is deleted as soon as no table points into it.
- **Optimistic and pessimistic transactions.** Read your own uncommitted
  writes (point reads and iterators), then commit atomically. Optimistic
  transactions fail cleanly at commit if another writer changed a key you
  wrote or read with `GetForUpdate`; a `TransactionDB` locks keys as they
  are written instead, with lock timeouts and deadlock detection, and
  supports two-phase commit: a prepared transaction is durable in the WAL,
  survives a crash with its locks, and is committed or rolled back after
  recovery, so the store can take part in a distributed transaction.
- **Read-only and secondary instances.** Any number of processes can open a
  database read-only next to the writer; a secondary instance follows the
  writer's flushes and compactions with `TryCatchUpWithPrimary`.
- **Bulk loading.** `SstFileWriter` builds sorted tables outside the
  database; `IngestExternalFiles` adds them in one atomic step, straight
  into the deepest level they fit in.
- **Change feed.** `GetUpdatesSince(sequence)` reads every committed update
  from that point on back out of the WAL, for replication and change
  capture; `wal_ttl_seconds` keeps flushed WALs around long enough to read.
- **Bloom or ribbon filters, a block cache, a row cache, and a cap on open files.**
  Ribbon filters reach the same false positive rate as Bloom filters in
  about 25% less space. Optional Snappy or zstd block compression, chosen
  per level (fast codecs up top, zstd in the last level where most data
  lives), with optional zstd dictionaries trained per table that shrink
  small, similar values by another ~20%. Prefix
  filters let prefix seeks skip tables that don't have the prefix. Large
  tables can split their index and filter into partitions read on demand
  through the block cache, so open tables pin only a small top-level index;
  the cache keeps a high-priority share for those partitions, so data
  blocks don't push them out. Scans and compactions read ahead in larger
  chunks once they read a table front to back.
- **Wide columns.** `PutEntity` stores several named columns under one key
  as one entry; `GetEntity` and iterators return them, and plain reads see
  the default column, so plain values and entities mix freely. Transactions,
  `SstFileWriter` and compaction filters (`FilterEntity`) handle them too.
- **Range deletes, single deletes, batched reads and merges.** `SingleDelete`
  is for keys that are put once and deleted once (queues, index entries): the
  tombstone and its put vanish together in the first compaction that sees
  both, so scans don't keep stepping over tombstones. `DeleteRange` removes a key
  range with one tombstone; `DeleteFilesInRange` also gives the space back
  at once by dropping the tables inside the range. `MultiGet` reads many keys from one consistent
  view. `Merge` does read-modify-write (counters, appends) without reading
  first.
- **Compaction hooks and throttling.** A compaction filter can drop or
  rewrite values as compaction passes them; a TTL filter is included. A rate
  limiter caps compaction's disk bandwidth.
- **Checkpoints and incremental backups.** `CreateCheckpoint` makes an
  openable copy with hard links. `BackupEngine` keeps verified, deduplicated
  backups and restores them.
- **Custom key order.** `Options::comparator` sets how keys sort, for
  reads, scans, range deletes, compaction and everything else. Bytewise is
  the default, a reverse-bytewise order is built in, and you can write your
  own. The order's name is stored in the manifest and in each table, so
  opening the database with another order fails instead of returning wrong
  answers.
- **User-defined timestamps.** With `sstable::BytewiseComparatorWithU64Ts()`
  every write carries a 64-bit timestamp (`Put(key, ts, value)`, `Delete`,
  `Merge`, batches) and `ReadOptions::timestamp` reads the database as it
  was at that time: `Get`, `MultiGet` and iterators (which report each
  entry's `timestamp()`). Compaction keeps all history until
  `compaction.full_history_ts_low` says which of it may go.
  `DeleteRange(begin, end, ts)` hides older versions from reads at `ts` or
  later; transactions (optimistic and `TransactionDB`, two-phase commit
  included) read as of `SetReadTimestamp` and commit every write at
  `SetCommitTimestamp`, and fail on a version newer than the read time.
  Blob files and the row cache work too. Timestamps of one key must not
  decrease from write to write. SingleDelete and DeleteFilesInRange refuse
  timestamps (`std::invalid_argument`).
- **Tiered storage.** `db_paths` keeps the upper levels in the database
  directory and the deeper ones on other disks; every table is written where
  its level belongs.
- **Memory budgets.** A `WriteBufferManager` caps the memtables of all
  column families, and of several databases when shared; a
  `CompressedSecondaryCache` keeps blocks the block cache evicts, compressed.
- **Operations.** `DB::Repair` rebuilds a database whose manifest is lost,
  `kv_tool` inspects and administers one from the shell, event listeners
  and latency histograms (p50/p99) feed monitoring, and the main tuning
  options can change while the database is open.
- **Linux, macOS and Windows.** POSIX I/O, plus a Win32 layer for Windows
  (MSVC). All three are tested in CI.
- **Crash safety you can check.** Every block is checksummed, and the
  manifest can also record a checksum of each whole table, which
  verification and backups compare, so a table that is intact but not the
  right one (swapped, restored from elsewhere) is caught too. Recovery handles a torn WAL tail. A failed
  disk write makes the DB read-only instead of corrupting it. All of this is
  covered by fault-injection, SIGKILL crash, stress and fuzz tests.

## Quick start

```cpp
#include "engine/db.hpp"

Options options;                                  // create_if_missing = true
std::unique_ptr<DB> db = DB::Open(options, "/var/lib/myapp/db");

db->Put(WriteOptions{}, "user:1", "alice");
db->Put(WriteOptions{.sync = true}, "user:2", "bob");    // durable on return

WriteBatch batch;                                 // all or nothing
batch.Put("user:3", "carol");
batch.Delete("user:1");
db->Write(WriteOptions{}, batch);

std::optional<std::string> v = db->Get(ReadOptions{}, "user:2");   // "bob"

ReadOptions range;
range.lower_bound = "user:";                      // [lower, upper)
range.upper_bound = "user;";
auto it = db->NewIterator(range);
for (it->SeekToFirst(); it->Valid(); it->Next()) {
    std::cout << it->key() << " = " << it->value() << "\n";
}
```

[`examples/basic.cpp`](examples/basic.cpp) is a complete program, including
snapshots and `GetProperty("kv.stats")`.

## Building

You need CMake 3.20 or newer and a C++20 compiler: GCC 12+, Clang 16+ (or
Apple clang 15+), or MSVC 2022. It runs on Linux, macOS and other POSIX
systems, and on Windows 10 or later.

On Windows, build with the Visual Studio generator
(`cmake -S . -B build -A x64`, then `cmake --build build --config Release`).
Directory fsyncs are no-ops there, since NTFS journals its metadata, and the
SIGKILL crash test is skipped.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build -j            # GoogleTest is fetched automatically
```

| Option | Default | Meaning |
|---|---|---|
| `KVSTORE_WITH_SNAPPY`, `KVSTORE_WITH_ZSTD` | `AUTO` | Block compression codecs. `AUTO` uses one if it is installed, `ON` requires it, `OFF` never uses it. |
| `KVSTORE_BUILD_TESTS` | top-level only | The GoogleTest suite (`unit_tests`, plus a short `db_stress` run). |
| `KVSTORE_BUILD_TOOLS` | top-level only | `db_bench`, `db_stress`, `example_basic`. |
| `KVSTORE_INSTALL` | `ON` | Install rules and a CMake package. |
| `ENABLE_ASAN`, `ENABLE_TSAN` | `OFF` | Build everything with AddressSanitizer + UBSan, or with ThreadSanitizer. |
| `KVSTORE_BUILD_FUZZERS` | `OFF` | libFuzzer targets (needs Clang). See [Testing](#testing). |

### Using it from another CMake project

Install it, then use `find_package`:

```sh
cmake --install build --prefix /opt/kvstore
```

```cmake
find_package(kvstore 0.2 REQUIRED)        # with -DCMAKE_PREFIX_PATH=/opt/kvstore
target_link_libraries(myapp PRIVATE kvstore::kvstore)
```

Or vendor it. Tests and tools are then off by default:

```cmake
add_subdirectory(third_party/lsm-kv)      # or FetchContent
target_link_libraries(myapp PRIVATE kvstore::kvstore)
```

Headers are included as `"engine/db.hpp"`. The library is static, and links
Snappy and zstd if it was built with them. [`examples/consumer`](examples/consumer)
is a minimal `find_package` project, and CI builds it.

## API overview

All of it is in [`src/engine/db.hpp`](src/engine/db.hpp), which documents
every option and method.

| Call | What it does |
|---|---|
| `DB::Open(options, dir)` | Opens or creates a database. Recovers from the WAL and manifest after a crash. Holds an exclusive lock on `dir/LOCK` (`flock`, or `LockFileEx` on Windows). |
| `DB::Open(options, dir, descriptors)` | Same, with per-column-family options (`ColumnFamilyDescriptor{name, options}`); with `create_missing_column_families` it creates the ones that don't exist. `DB::ListColumnFamilies(dir)` names them without opening. |
| `CreateColumnFamily(name, options)` / `DropColumnFamily(handle)` | Add an empty column family, or remove one and all its data, while the database is open. `GetColumnFamily(name)` and `DefaultColumnFamily()` return handles; every read, write, iterator, compaction and property call has an overload that takes one. |
| `Put` / `Delete` / `Write(batch)` | Writes. `WriteOptions::sync` waits for `fdatasync`. |
| `DeleteRange(begin, end)` | Deletes every key in `[begin, end)` with one range tombstone, whatever the range's size. |
| `DeleteFilesInRange(begin, end)` | Same, then drops every level 1+ table that lies inside the range in one manifest edit, without reading it. `delete_range = false` only drops tables (older values in kept tables can show again; see `db.hpp`). |
| `Merge(key, operand)` | Stores an operand. Readers and compaction combine operands through `Options::merge_operator`. See [`merge_operator.hpp`](src/engine/merge_operator.hpp). `GetMergeOperands(key)` returns the operands as stored (oldest first) and the value under them, without merging. |
| `SingleDelete(key)` | Delete for keys that are only ever put and deleted, one put per delete: the tombstone and its put vanish together in the first compaction that sees both. See `db.hpp` for the contract. |
| `PutEntity(key, columns)` / `GetEntity(key)` | Wide-column entities: several named columns under one key, written and read as one entry. `Get` and iterators' `value()` return the default column (`""`), iterators' `columns()` all of them. See [`wide_columns.hpp`](src/engine/wide_columns.hpp). |
| `Get(read_options, key)` | Point lookup. Returns `std::nullopt` if the key is missing or deleted. |
| `MultiGet(read_options, keys)` | Many lookups from one consistent view, in one call. Keys are looked up in sorted order, and a key that falls into the data block its predecessor used reuses it (22% faster for batches of neighbouring keys). |
| `GetUpdatesSince(sequence, max)` | Change feed: committed updates (any column family, with type, key and value) from `sequence` on, oldest first, read from the WAL files. Call again from the last sequence + 1. Throws `WalUpdatesUnavailable` once the WALs holding them are gone (see `wal_ttl_seconds`). |
| `NewIterator(read_options)` | Ordered iterator: `Seek`, `SeekForPrev`, `Next`, `Prev`, optional `[lower_bound, upper_bound)`. `Refresh()` moves it to the newest data in place (not for snapshot iterators). |
| `GetSnapshot()` | Pins a consistent view. Read it with `ReadOptions::snapshot = s->sequence()`. |
| `BeginTransaction()` | Optimistic transaction: `Get`, `GetForUpdate`, `Put`, `Delete`, `Merge`, `NewIterator`, `Commit`, `Rollback`. See [`transaction.hpp`](src/engine/transaction.hpp). |
| `TransactionDB::Open(options, txn_db_options, dir)` | Pessimistic transactions: each write or `GetForUpdate` locks its key until commit or rollback. A lock waits up to `lock_timeout` (`TransactionLockTimeout`), and a wait that would close a cycle throws `TransactionDeadlock` at once. Savepoints, snapshots (`set_snapshot` turns a write after a concurrent change into `TransactionConflict`), column families. Two-phase commit: `SetName`, `Prepare`, then `Commit` or `Rollback`; after a crash, `GetPreparedTransactionNames` and `ResumePreparedTransaction` pick prepared transactions up again, locks included. See [`transaction_db.hpp`](src/engine/transaction_db.hpp). |
| `DB::OpenForReadOnly(options, dir)` | Opens without the lock and without writing anything, next to a running writer if there is one. Sees the tables and WALs as they were at open. |
| `DB::OpenAsSecondary(options, primary_dir)`, `TryCatchUpWithPrimary()` | A read-only instance that catches up with the writer on request: it re-reads the manifest and replays the newer WAL records, keeping the tables it reads open even after the writer deletes them. |
| `IngestExternalFiles(files)` | Adds tables written by [`SstFileWriter`](src/engine/sst_file_writer.hpp), atomically, newer than every earlier write. |
| `GetApproximateSizes(ranges)` | Disk bytes used by each key range, from the table indexes. |
| `SetPerfLevel(PerfLevel::kEnableCount)`, `GetPerfContext()` | Per-thread counters of what this thread's calls did: memtables searched or skipped by their filter, tables probed, filter checks and useful negatives, row cache, block cache and block-reuse hits, blocks and bytes read, and entries iterators stepped over. See [`perf_context.hpp`](src/engine/perf_context.hpp). |
| `SetOptions(m)`, `GetMutableOptions()` | Change the write buffer size, stall triggers, compaction budgets and parallelism while open. `SetColumnFamilyOptions(cf, m)` does the same for one column family, including its compaction style. |
| `DB::Repair(dir)`, `DB::Destroy(dir)` | Rebuild a lost or damaged manifest from the tables and WALs; delete a database. |
| `Flush()`, `CompactRange(begin, end)` | Manual flush and compaction. |
| `GetLiveTables()`, `CompactFiles(numbers, output_level)` | List a column family's tables (number, level, size, key range, path), and compact the ones you name into a level, as one compaction. CompactFiles adds what reads need (older overlapping level 0 tables, the output level's overlapping tables) and refuses what would break them, such as skipping a level that holds keys in the range. |
| `CreateCheckpoint(dir)` | Writes an openable copy of the DB: tables are hard-linked, the WALs copied. Writers pause only while the WALs are copied. |
| `BackupEngine` | Incremental backups in a directory: `CreateNewBackup`, `VerifyBackup`, `RestoreDBFromBackup`, `PurgeOldBackups`. See [`backup_engine.hpp`](src/engine/backup_engine.hpp). |
| `GetProperty(name)` | `"kv.stats"`, `"kv.levels"`, `"kv.sstables"`, `"kv.latency"`, `"kv.num-files-at-level<N>"`, `"kv.total-sst-size"`, `"kv.num-blob-files"`, `"kv.total-blob-file-size"`, `"kv.blob-garbage-size"`, `"kv.approximate-memory-usage"`, `"kv.cur-size-all-mem-tables"`, `"kv.estimate-table-readers-mem"`, `"kv.base-level"`, `"kv.read-only"`, ... |
| `GetLatency(type)` | p50/p95/p99/p99.9 of `Get`, `MultiGet`, writes, flushes and compactions. |
| `VerifyChecksums()` | Reads every block of every table and checks it. |
| `IsReadOnly()`, `ReadOnlyReason()`, `Resume()` | See [errors](#errors-and-durability). |
| `DB::LoadLatestOptions(dir)` | The options the database last ran with, from its `OPTIONS` file: database-wide, default and per-column-family settings, ready to pass to `Open`. |

### Important options

| Option | Default | Notes |
|---|---|---|
| `comparator` | bytewise | The key order: `sstable::ReverseBytewiseComparator()`, or your own subclass of [`sstable::Comparator`](src/table/comparator.hpp) (it must return 0 only for identical keys, and outlive the DB). Fixed for the life of the database: opening it with another comparator, or ingesting a table written with another one, throws `std::invalid_argument`. Not combinable with `prefix_extractor`. Older builds can't read a manifest that names a non-bytewise order. |
| `compaction.full_history_ts_low` | 0 (keep all) | With timestamps: for each key, compaction keeps the versions at or above this timestamp plus the newest one below it (once every snapshot can see that one), and reads below it throw. Only ever raise it. |
| `write_buffer_size` | 4 MiB | Memtable size. Larger means fewer, bigger flushes. |
| `memtable_bloom_size_ratio` | 0 (off) | Gives each memtable a Bloom filter of this share of `write_buffer_size` (0.02 is about 16 bits per key at 100-byte entries), so point lookups skip memtables that don't hold the key: 8x faster lookups of missing keys in a full memtable, 22% faster random reads over tables. Per column family. |
| `block_cache_size` | 8 MiB | Cache of uncompressed data blocks. Several DBs can share one through `table_options.block_cache`. |
| `block_cache_high_priority_ratio` | 0.5 | Share of the cache that index and filter partitions keep against data blocks (only partitioned tables use it). |
| `wal_compression` | `kNone` | Compress WAL records: `kSnappy` costs little and cut the WAL by ~40% in the benchmarks; `kZstd` saves a bit more for more CPU per write. Older builds, and builds without the codec, can't read such a WAL. |
| `max_open_files` | 1000 | At most `max_open_files - 10` tables stay open. Keep it under `ulimit -n`. |
| `table_options.compression` | Snappy if built in | `kNone`, `kSnappy` or `kZstd`, per block. |
| `compaction.compression_per_level` / `compaction.bottommost_compression` | empty / unset | Codec by level: entry *i* for level *i* (the last entry for deeper levels), and a separate codec for the deepest level with data. With dynamic level sizing, Snappy above and zstd at the bottom wrote 14% faster than zstd everywhere for 2% more space, and took 29% less space than Snappy everywhere. Tables moved down without a rewrite are rewritten when the codec differs. |
| `table_options.zstd_dict_bytes` | 0 (off) | zstd only: train a dictionary of this size (16 KiB is a good start) from each table's first `zstd_max_train_bytes` of blocks (default 10x the dictionary) and compress every block with it. Cut the tables by 19% for 150-byte JSON values, and by 4% for random ones. Older builds can't read such tables. |
| `write_buffer_manager` | none | `std::make_shared<WriteBufferManager>(bytes, allow_stall)`: one budget for the memtables of all column families, shareable between databases. Past 7/8 of it a writer freezes its database's largest memtable; with `allow_stall`, writes wait while the total is over budget and flushes are under way. `db_write_buffer_size` is the shorthand for one database. |
| `sst_file_manager` | none | `std::make_shared<SstFileManager>(opts)`: a space limit for tables and blob files (`max_allowed_space`) and paced deletion (`delete_rate_bytes_per_sec`), shareable between databases; see [errors](#errors-and-durability). |
| `max_auto_resume_attempts` / `auto_resume_interval` | 0 (off) / 1 s | Call `Resume()` automatically after a failed WAL or manifest write made the DB read-only. |
| `secondary_cache_size` | 0 | A compressed second tier for the block cache (`secondary_cache_compression`, the build's default codec). Pays off only when table reads are expensive (slow or network disks, a small OS page cache): with the files in the page cache, splitting one memory budget between the two tiers was slower than one plain cache (see BENCHMARKS). |
| `row_cache` | none | `std::make_shared<RowCache>(bytes)`: caches each table's versions of keys that point lookups read, so repeated reads skip the filter, index and data block. A hot set read 2.3x faster than from a block cache that held every block. May be shared between databases. |
| `db_paths` | none | `{{"/hdd/db", 3}}`: tables of level 3 and deeper go to `/hdd/db` (the rest stay in the database directory). Each path belongs to one database. Older builds can't read a manifest that uses it. |
| `wal_ttl_seconds` | 0 | Keep WALs this long after their data is flushed, in `archive/`, for `GetUpdatesSince`. |
| `table_options.data_block_hash_index` | false | Data blocks get a hash index from user key to restart run (about 1.3 bytes per key), so point lookups skip the binary search: 4-5% faster cached random reads at 4 KiB blocks, less with larger blocks. Older builds can't read such tables. |
| `table_options.bloom_bits_per_key` | 10 | About 1% false positives. 0 turns filters off. |
| `table_options.index_partition_size` | 0 (off) | Split each table's index into partitions of about this many bytes (4096 is a good start), and with `partition_filters` (default on) its filter too. Open tables then keep only a top-level index in memory; partitions go through the block cache. Older builds can't read such tables. |
| `table_options.filter_type` | `kBloom` | `kRibbon`: the false positive rate of a Bloom filter with `bloom_bits_per_key` in about 25% less space, for more CPU while building tables. Both kinds are read whatever this says. |
| `compaction.*` | | Style (`kLevel`, `kUniversal` or `kFifo`), L0 trigger (in universal style: the most sorted runs), level size budget and multiplier, target file size, `universal.*` (size ratio, merge width, size amplification limit) and `fifo.*` (`max_table_files_size`, `ttl_seconds`, `allow_compaction` to merge small level-0 tables); see [`column_family.hpp`](src/engine/column_family.hpp). |
| `compaction.level_compaction_dynamic_level_bytes` | off | Leveled style: budget the levels from the last one up (each level 1/multiplier of the one below), and compact level 0 straight into the first level in use. About 90% of the data then sits in the last level; in the benchmark, 3M random overwrites took 240 MB on disk instead of 328 MB. Can be switched either way at any time. Recommended for new databases. |
| `compaction.priority` | `kRoundRobin` | Leveled style: which table of an over-budget level to compact. `kMinOverlappingRatio` takes the one that overlaps the least data in the next level relative to its size: compactions wrote 12-25% fewer bytes and random writes ran 8-16% faster in the benchmarks. Recommended for new databases; can change at any time. |
| `compaction.deletion_trigger_ratio` | 0 (off) | Leveled style: compact a table above the last level once this share of its entries (and at least `deletion_trigger_min_entries`, 1024) are point tombstones, even if no level is over budget. Gets tombstones of mass deletes down to where they are dropped; on a queue that shares its key range with other data, head lookups got 4x faster. While on, tables record their tombstone count in the manifest (older builds can't read it). |
| `compaction.periodic_compaction_seconds` | 0 (off) | Leveled style: rewrite tables written longer ago than this, so tombstones, compaction filters (TTL) and blob GC reach data in levels nobody compacts. While on, compaction outputs record their write time in the manifest (older builds can't read such a manifest). |
| `ReadOptions::readahead_size` / `compaction_readahead_size` | 0 (automatic) | Bytes read at a time while scanning a table. Automatic readahead starts after two back-to-back block reads, at 8 KiB doubling up to `table_options.max_auto_readahead_size` (256 KiB, 0 = off). On local disks the OS already reads ahead; set 1-2 MiB on network block storage. |
| `max_subcompactions` | 1 | Split one large compaction into up to this many key ranges compacted in parallel. |
| `compaction.max_grandparent_overlap_bytes` | 10 × `target_file_size` | Leveled style: a compaction output is cut once it overlaps this many bytes of the level below its own, and a table that would overlap more is rewritten (cut) instead of moved down as is, so no table later drags a huge slice of the next level into its compaction. Random inserts wrote 13% fewer compaction bytes and ran 8% faster. `UINT64_MAX` turns it off. |
| `compaction.max_compaction_bytes` | 25 × `target_file_size` | Leveled style: a level 0 compaction whose tables plus overlaps exceed this takes only the oldest level 0 tables that fit (at least one). Bounds how long one compaction holds its inputs and disk space; set it too low and level 0 is compacted in many small pieces that rewrite level 1 each time (see BENCHMARKS). |
| `compaction.max_concurrent_compactions` | 0 (no limit) | Per column family: at most this many of its compactions run at once, leaving the other threads to other families. |
| `blob.*` | off | Key-value separation, per column family: `enable`, `min_blob_size` (4 KiB), `blob_file_size` (256 MiB), `compression`, `gc_age_cutoff` (0.25: compactions relocate the values of the oldest quarter of blob files), `gc_force_threshold` (1 = off: a blob file whose garbage reaches this fraction has its tables compacted ahead of need). See [`blob.hpp`](src/engine/blob.hpp). |
| `max_total_wal_size` | 4 × the write buffers | Once the WALs add up to more, the column families that keep the oldest one alive are flushed, so a rarely written family doesn't pin old WALs forever. |
| `level0_slowdown_writes_trigger` / `level0_stop_writes_trigger` | 8 / 12 | Write throttling when L0 piles up. Universal families count sorted runs, so set these above their compaction trigger; FIFO families never stall on them. |
| `periodic_work_interval` | 60 s | How often an idle background thread checks for time-based work (FIFO TTL, periodic compaction). |
| `info_log` | `dir/LOG` | Human-readable event log. The previous run's log is kept as `LOG.old`. Pass a `NullLogger` to turn it off. |
| `paranoid_checks` | off | Verify every table on `Open`, and read back every new table before it is committed. |
| `file_checksums` | off | Record a CRC32C of every new table in the manifest; `VerifyChecksums` and backups then compare whole files too. No measurable write cost; a full verify took ~10% longer. Once a table has one, older builds can't read the manifest. |
| `prefix_extractor` | none | E.g. `sstable::NewFixedPrefixExtractor(8)`. Adds key prefixes to the bloom filters. With `ReadOptions::prefix_same_as_start`, a seek stays within the target's prefix and skips tables without it. |
| `merge_operator` | none | Needed for `Merge`. `UInt64AddOperator` and `StringAppendOperator` are included. |
| `compaction_filter` | none | Sees the newest value of each key that no snapshot can see, and may keep, drop or rewrite it. `TtlCompactionFilter` drops expired values (see [`compaction_filter.hpp`](src/engine/compaction_filter.hpp)). |
| `max_background_compactions` | 2 | Compactions that may run at once (each on its own thread, plus one thread for flushes). |
| `listeners` | none | [`EventListener`](src/engine/listener.hpp)s called on flushes, compactions, background errors, write stalls and ingestion. |
| `enable_latency_stats` | on | Latency histograms (two clock reads per call). |
| `WriteOptions::disable_wal` | off | Skip the WAL for a write: faster, but lost on a crash or close until the memtable is flushed. |
| `rate_limiter` | none | `std::make_shared<sstable::RateLimiter>(bytes_per_sec)`. Charged for compaction reads and writes only. Adjustable at runtime, and can be shared between DBs. Pass `auto_tuned = true` (third argument) to make the rate a ceiling: the limiter then moves between 1/20 of it and all of it, by how often compaction runs the bucket dry. |

## Errors and durability

Errors are reported as exceptions:

- `std::system_error` for I/O failures, with the errno as its code (for
  example `ENOSPC`).
- `WalCorruptionError` or `ManifestCorruptionError` when recovery finds
  damage it can't safely skip.
- `sstable::CorruptionError` for a bad table block.
- `std::invalid_argument` for bad arguments, such as a batch larger than 256 MiB.
- `DbWriteError` for writes rejected because the DB is read-only.

What survives a crash:

| Write | Process crash | OS crash / power loss |
|---|---|---|
| `sync = false` | kept | may be lost, but the WAL stays consistent |
| `sync = true` | kept | kept |

**Read-only mode.** If a WAL append, a WAL `fdatasync` or a manifest write
fails, the log may now end in half a record, or the kernel may have dropped
unsynced pages, so a retry could falsely succeed. The DB therefore stops
accepting writes: `IsReadOnly()` becomes true and later writes throw
`DbWriteError`. Reads keep working. To recover, fix the cause (for example,
free disk space) and call `Resume()`, or close the DB and reopen it:

- `Resume()` continues in a fresh manifest and a fresh WAL and flushes every
  memtable, so every write that returned successfully is in a table before
  new writes are accepted. If the cause is still there it throws, and the
  DB stays read-only (`ReadOnlyReason()` says why, and that the resume
  failed). It is refused on a DB opened read-only or as a secondary.
- With `max_auto_resume_attempts` set, the DB calls `Resume()` itself, first
  after `auto_resume_interval`, then at doubling intervals (at most 32x),
  and listeners get `OnResumed`. Turn it on where such errors clear by
  themselves: a disk that something else frees, a network volume that
  comes back.
- Reopening replays the WAL up to its last complete record: every write
  that returned successfully is still there.

A failed flush or compaction (for example, disk full while writing a table)
does **not** make the DB read-only. The partial file is removed, and the
work is retried. If flushes keep failing, writers stall and then throw
`DbWriteError("write stalled: ...")` instead of hanging.

**Disk space limit.** An `SstFileManager` (`Options::sst_file_manager`,
shareable between databases) caps the bytes of live tables and blob files:
at the limit, flushes fail with `ENOSPC` before writing (the DB stays
writable, as with a failed flush above), and a compaction whose output
could not fit (its input size plus `compaction_buffer_size`) does not start.
The limit is soft: WALs, manifests and tables only old iterators still read
are not counted, so leave the disk some headroom. The same manager can pace
deletions: with `delete_rate_bytes_per_sec`, tables and blob files the DB no
longer needs are renamed to `*.trash` and deleted by the manager's thread at
that rate, big files cut down a chunk (`delete_chunk_bytes`) at a time, so a
large compaction doesn't free gigabytes in one burst of I/O. Past
`max_trash_ratio` of the live bytes waiting, files go at once.

## On-disk layout

| File | Contents |
|---|---|
| `NNNNNN.log` | WAL shared by every column family's memtable. CRC32-framed records; a batch is one record, and its updates of non-default families carry the family's id. Two-phase commit adds named prepare, commit and rollback records, and `wal_compression` adds compressed records (older builds can't read a WAL that has either). |
| `NNNNNN.sst` | Sorted table: data blocks, index, then meta blocks found through a metaindex (bloom filter, range tombstones, zstd dictionary, properties such as the codec, the prefix extractor's name and a non-bytewise comparator's name), and a footer. Each block is checksummed; data blocks may be compressed (with the table's dictionary, if it has one). Format v3 tables have a partitioned index (and filter) under a top-level index; v1 tables (no metaindex) are still read. |
| `NNNNNN.blob` | Blob file: large values, each record checksummed and optionally compressed, with its key. Tables point into it; it is deleted once no table does. |
| `MANIFEST-NNNNNN` | Log of version edits: column families, live tables per family and level (with creation time, blob references and, while periodic compaction and file checksums are on, write time and whole-file checksum), the oldest WAL each family still needs, sequence, and the comparator's name unless it is bytewise. |
| `<db_paths>/NNNNNN.sst` | With `db_paths`: the tables of the levels that path holds. The manifest records each table's path. |
| `archive/NNNNNN.log` | With `wal_ttl_seconds`: WALs whose data is flushed, kept for `GetUpdatesSince` until the TTL passes. |
| `CURRENT` | Name of the live manifest, replaced atomically. |
| `OPTIONS-NNNNNN` | The settings the DB runs with, as `key=value` text per section (`[DBOptions]`, `[CFOptions "name"]`). Rewritten at open and whenever options change or a column family comes or goes; `DB::LoadLatestOptions(dir)` reads it back (objects such as the merge operator or caches are not stored). |
| `*.trash` | With paced deletion (`SstFileManager`): a file waiting to be deleted. Removed on the next open if the process ended first. |
| `LOCK`, `LOG`, `LOG.old` | Process lock, info log. |

The format comments are at the top of
[`wal_format.hpp`](src/engine/wal_format.hpp),
[`format.hpp`](src/table/format.hpp) and
[`manifest.hpp`](src/engine/manifest.hpp).

## Command-line tool

`kv_tool` works on a database directory or on single files. The read
commands (`get`, `scan`, `stats`, `verify`, `approximate_size`) open the
database read-only and work while another process has it open; the others
take the lock, so the database must be closed:

```sh
./build/kv_tool scan /var/lib/myapp/db --from=user: --to=user\; --limit=10
./build/kv_tool get /var/lib/myapp/db user:1
./build/kv_tool stats /var/lib/myapp/db            # levels, tables, latency, cache
./build/kv_tool manifest_dump /var/lib/myapp/db    # which tables are live, per level
./build/kv_tool sst_dump /var/lib/myapp/db/000042.sst --verify
./build/kv_tool repair /var/lib/myapp/db           # after "MANIFEST ... is corrupt"
./build/kv_tool prepared_transactions /var/lib/myapp/db         # 2PC transactions left prepared
./build/kv_tool commit_prepared /var/lib/myapp/db xid-42        # or rollback_prepared
./build/kv_tool delete_files_in_range /var/lib/myapp/db --from=log:2025 --to=log:2026
./build/kv_tool live_tables /var/lib/myapp/db      # level, number, size, key range, path
./build/kv_tool options /var/lib/myapp/db          # the settings it last ran with
./build/kv_tool compact_files /var/lib/myapp/db 41 42 --level=3
./build/kv_tool get /var/lib/myapp/db user:1 --perf # also prints what the lookup touched
```

`kv_tool --help` lists the rest: `put`, `delete`, `verify`, `compact`,
`approximate_size`, `wal_dump` (which also shows two-phase commit records),
`destroy`, and `list_column_families`,
`create_column_family`, `drop_column_family`. Commands that read or write
data take `--cf=NAME` to work on a column family other than the default.

## Testing

```sh
ctest --test-dir build -j                          # everything (about 770 tests)
./build/unit_tests --gtest_filter='DiskError*'     # one area
```

What the suite covers:

- **Unit tests** for every component: skip list, WAL, blocks, tables,
  manifest, compaction, iterators, caches.
- **Fault injection.**
  - `Options::fault_injection_hook` simulates a crash at each step of
    flush, compaction and recovery.
  - `io::SetFaultHook` ([`posix_io.hpp`](src/engine/posix_io.hpp)) fails
    real syscalls (open, read, write, fsync, rename, truncate) with any
    errno, including short writes.
  - `tests/test_disk_errors.cpp` checks every file type, plus a randomized
    soak that checks no acknowledged write is ever lost.
- **Crash test.** `tests/test_crash.cpp` SIGKILLs a writer process at random
  points and checks the recovered state against the writes it acknowledged.
  Every write also goes, in the same batch, to a second column family with
  a smaller memtable, universal compaction and blob files with a 16-byte
  threshold; after each crash the two must match exactly.
- **Stress.** `db_stress` runs concurrent puts, deletes, range deletes,
  reads, MultiGets, scans, snapshots, transactions and compactions against
  an exact model, with reopens. Shared counters incremented by racing
  transactions must add up exactly. It spreads the work over three column
  families (one of them universal, one storing values in blob files with
  relocation GC), writes atomic batches across them, and
  creates and drops scratch column families while the other threads write.
  One seed in seven keeps its keys in reverse order. `--mode=timestamps` (and one
  seed in nine) writes with timestamps from a shared clock (puts, merges,
  deletes, range deletes, batches and transactions, some seeds with blob
  files or the row cache) and checks reads at random past times, with the
  history cutoff rising under them.
- **Concurrency.** Parallel compactions are checked with gated background
  threads (a flush completes while a compaction is stuck; three
  compactions run at once), and with concurrent writers against a model.
  New concurrency code is run under TSan in several parallel processes,
  next to a TSan `db_stress`, before it is merged.
- **Model tests.** Randomized operation sequences (including merges, range
  deletes, snapshots, flushes, compactions and reopens) are checked against
  an in-memory model in `test_delete_range.cpp` and `test_merge.cpp`, and
  under reverse and custom key orders in `test_comparator.cpp`, and with
  timestamps (reads at random past times, with the history cutoff and
  concurrent writers) in `test_timestamps.cpp`.
- **Fuzzing.** [`fuzz/fuzz_targets.hpp`](fuzz/fuzz_targets.hpp) fuzzes the
  WAL, SSTable, block and manifest parsers.
  - Every build runs them on thousands of deterministic mutations
    (`FuzzRegression*` tests) and replays the crash inputs saved in
    `fuzz/corpus/`.
  - With Clang, you can run them under libFuzzer:

    ```sh
    CC=clang CXX=clang++ cmake -S . -B build-fuzz -DKVSTORE_BUILD_FUZZERS=ON
    cmake --build build-fuzz -j
    ./build-fuzz/fuzz_make_seed_corpus corpus
    ./build-fuzz/fuzz_table -max_total_time=300 corpus/table
    ```

CI runs on every pull request:

- the suite under ASan+UBSan and under TSan, with Snappy and zstd;
- the suite on macOS (Apple clang, ASan) and Windows (MSVC);
- a Release build without codecs, a longer stress run and the benchmark;
- each fuzzer for a short run;
- an install plus `find_package` consumer build.

## Benchmarks

```sh
./build/db_bench --num=1000000
./build/db_bench --benchmarks=fillrandom --sync=true --threads=8    # group commit at work
```

`db_bench --help` lists the workloads: `fillseq`, `fillrandom`, `overwrite`,
`readrandom`, `readseq`, `readreverse` and `seekrandom`. Others cover the newer
features: `multireadrandom`, `prefixscan` and `prefixmiss` (with
`--prefix_len`), `mergerandom`, `readwhilecompacting` (with
`--compaction_rate`), `ingest` (bulk load through `SstFileWriter`) and
`txnrandom` (optimistic transactions), `readmissing` (absent keys: what
the filters answer). `--compaction_style=fifo` (with
`--fifo_allow_compaction`), `--max_subcompactions`, `--column_families`,
`--enable_blob_files` (with `--blob_gc_force_threshold`) and
`--filter_type=ribbon` select the newer engine modes; `--bottommost_compression`,
`--zstd_dict_bytes`, `--file_checksums` and `--value_kind=json` (compressible
records) the compression and checksum options; `--compaction_pri` and
`--rate_limiter_auto_tuned` and `--deletion_trigger_ratio` the compaction settings,
`--memtable_bloom_size_ratio` the memtable filter, `--row_cache_size`,
`--data_block_hash_index` and `--block_size` the read path (`readhot` reads
a fixed random 1% of the keys). `queue` pushes and pops
a FIFO queue (`--queue_window`, `--single_delete`, `--queue_background` for
other data below it) and reports how long finding its head takes.

[docs/BENCHMARKS.md](docs/BENCHMARKS.md) has measured numbers and what they
mean: MultiGet, prefix bloom filters (seeks to absent prefixes are 4.5x
faster), merge throughput, how accurately the compaction rate limiter
holds its rate, the three compaction styles side by side, what
subcompactions do to a full compaction, blob files for 4 KiB values and
their garbage collection settings, ribbon against Bloom filters, FIFO
with and without merging, compression per level and with dictionaries,
compaction priority, SingleDelete and deletion-triggered compaction on a
queue, the auto-tuned rate limiter, memtable Bloom filters, the row cache
and the data block hash index.

## License

MIT. See [LICENSE](LICENSE).
