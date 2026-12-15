#include "engine/db.hpp"
#include "engine/db_files.hpp"
#include "engine/file_util.hpp"
#include "engine/posix_io.hpp"
#include "table/compression.hpp"

#include <algorithm>
#include <cassert>
#include <cstdarg>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <chrono>
#include <mutex>
#include <thread>
#include <system_error>
#include <utility>

#include <fcntl.h>

namespace {

using namespace dbfiles;

void SyncDirectory(const std::filesystem::path& dir) {
    if (io::SyncDirectory(dir) < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to fsync directory: " + dir.string());
    }
}

// Reject oversized records before touching the WAL, so a bad argument is
// never mistaken for a WAL failure.
void CheckSizes(std::string_view key, std::string_view value) {
    constexpr size_t kMaxData = wal::kMaxPayloadSize - wal::kMinPayloadSize;
    if (key.size() > kMaxData || value.size() > kMaxData - key.size()) {
        throw std::invalid_argument("key + value exceed the maximum WAL record size");
    }
}

// what() of the exception being handled, for messages.
std::string DescribeCurrentException() {
    try {
        throw;
    } catch (const std::exception& e) {
        return e.what();
    } catch (...) {
        return "unknown error";
    }
}

std::string FormatBytes(uint64_t bytes) {
    char buf[32];
    if (bytes >= (uint64_t{1} << 30)) {
        std::snprintf(buf, sizeof(buf), "%.2f GiB", static_cast<double>(bytes) / static_cast<double>(1 << 30));
    } else if (bytes >= (uint64_t{1} << 20)) {
        std::snprintf(buf, sizeof(buf), "%.2f MiB", static_cast<double>(bytes) / static_cast<double>(1 << 20));
    } else if (bytes >= 1024) {
        std::snprintf(buf, sizeof(buf), "%.2f KiB", static_cast<double>(bytes) / 1024.0);
    } else {
        std::snprintf(buf, sizeof(buf), "%llu B", static_cast<unsigned long long>(bytes));
    }
    return buf;
}

// A batch must fit in one WAL record (with room for the batch header).
void CheckBatchSize(size_t encoded_size) {
    if (encoded_size > wal::kMaxPayloadSize - wal::kBatchHeaderSize) {
        throw std::invalid_argument("write batch exceeds the maximum WAL record size");
    }
}

}  // namespace

std::filesystem::path DB::LogFileName(const std::filesystem::path& dir, uint64_t number) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%06llu.log", static_cast<unsigned long long>(number));
    return dir / buf;
}

namespace {
// Options with the block cache filled in, so every table this DB opens
// (on Open, after flushes and compactions) shares one cache.
Options WithBlockCache(Options options) {
    if (!options.table_options.block_cache && options.block_cache_size > 0) {
        options.table_options.block_cache = std::make_shared<sstable::BlockCache>(options.block_cache_size);
    }
    if (!options.table_options.prefix_extractor) {
        options.table_options.prefix_extractor = options.prefix_extractor;
    }
    // Flushes use table_options: the limiter only belongs to compaction.
    if (!options.rate_limiter) options.rate_limiter = options.table_options.rate_limiter;
    options.table_options.rate_limiter.reset();
    return options;
}

// Tables the cache may keep open: max_open_files minus the files that are
// not tables (see Options::max_open_files).
size_t TableCacheCapacity(int max_open_files) {
    constexpr int kNonTableFiles = 10;
    return static_cast<size_t>(std::max(max_open_files - kNonTableFiles, 1));
}
}  // namespace

namespace {
MutableOptions MutablePart(const Options& o) {
    MutableOptions m;
    m.write_buffer_size = o.write_buffer_size;
    m.max_immutable_memtables = o.max_immutable_memtables;
    m.level0_slowdown_writes_trigger = o.level0_slowdown_writes_trigger;
    m.level0_stop_writes_trigger = o.level0_stop_writes_trigger;
    m.disable_auto_compactions = o.disable_auto_compactions;
    m.max_background_compactions = o.max_background_compactions;
    m.compaction = o.compaction;
    return m;
}

void ValidateMutable(const MutableOptions& m) {
    auto require = [](bool ok, const char* what) {
        if (!ok) throw std::invalid_argument(what);
    };
    require(m.write_buffer_size > 0, "write_buffer_size must be > 0");
    require(m.max_immutable_memtables >= 1, "max_immutable_memtables must be >= 1");
    require(m.max_background_compactions >= 1, "max_background_compactions must be >= 1");
    require(m.max_background_compactions <= 64, "max_background_compactions must be <= 64");
    require(m.level0_slowdown_writes_trigger >= 1 && m.level0_stop_writes_trigger >= 1,
            "level-0 write triggers must be >= 1");
    require(m.compaction.level0_file_num_compaction_trigger >= 1, "level0_file_num_compaction_trigger must be >= 1");
    require(m.compaction.max_bytes_for_level_base > 0, "max_bytes_for_level_base must be > 0");
    require(m.compaction.level_size_multiplier >= 1, "level_size_multiplier must be >= 1");
    require(m.compaction.target_file_size > 0, "target_file_size must be > 0");
}
}  // namespace

DB::DB(Options options, std::filesystem::path dir)
        : options_(WithBlockCache(std::move(options))),
          dir_(std::move(dir)),
          table_cache_(std::make_shared<TableCache>(dir_, options_.table_options,
                                                    TableCacheCapacity(options_.max_open_files))),
          mutable_(MutablePart(options_)) {}

MutableOptions DB::GetMutableOptions() const {
    return Mutable();
}

void DB::SetOptions(const MutableOptions& options) {
    ValidateMutable(options);
    {
        std::lock_guard lock(mutable_mutex_);
        mutable_ = options;
        // More compaction slots need more threads (one stays for flushes).
        if (options_.use_background_thread && !bg_threads_.empty()) {
            while (bg_threads_.size() < static_cast<size_t>(1 + options.max_background_compactions)) {
                bg_threads_.emplace_back([this] { BackgroundLoop(); });
            }
        }
    }
    Logf(log(),
         "SetOptions: write_buffer_size=%zu max_immutable_memtables=%zu l0_slowdown=%d l0_stop=%d "
         "disable_auto_compactions=%d max_background_compactions=%d l0_trigger=%d level_base=%llu multiplier=%d "
         "target_file_size=%llu",
         options.write_buffer_size, options.max_immutable_memtables, options.level0_slowdown_writes_trigger,
         options.level0_stop_writes_trigger, options.disable_auto_compactions ? 1 : 0,
         options.max_background_compactions, options.compaction.level0_file_num_compaction_trigger,
         static_cast<unsigned long long>(options.compaction.max_bytes_for_level_base),
         options.compaction.level_size_multiplier,
         static_cast<unsigned long long>(options.compaction.target_file_size));
    {
        std::unique_lock lock(mutex_);  // writers stalled on the old limits re-check
    }
    state_changed_.notify_all();
    ScheduleBackgroundWork();  // new budgets may call for compactions
}


DB::~DB() {
    StopBackgroundThread();
    Logf(log(), "Closing database");
    std::lock_guard writer(writer_mutex_);
    if (wal_ && !write_failed_) {
        try {
            wal_->Sync();
        } catch (...) {
            // Destructors must not throw; unsynced data is at the same risk
            // as with sync=false writes.
        }
    }
    wal_.reset();
    manifest_.reset();
    dir_lock_.reset();
}

std::unique_ptr<DB> DB::Open(const Options& options, const std::filesystem::path& dir) {
    ValidateMutable(MutablePart(options));
    if (options.max_open_files <= 0) {
        throw std::invalid_argument("max_open_files must be > 0");
    }

    if (!sstable::CompressionSupported(options.table_options.compression)) {
        throw std::invalid_argument(std::string("compression '") +
                                    sstable::CompressionName(options.table_options.compression) +
                                    "' is not available in this build");
    }

    const bool existed = std::filesystem::exists(dir / kLockFileName) ||
                         std::filesystem::exists(dir / manifest::kCurrentFileName);
    if (existed && options.error_if_exists) {
        throw std::runtime_error("database already exists: " + dir.string());
    }
    if (!std::filesystem::exists(dir)) {
        if (!options.create_if_missing) {
            throw std::runtime_error("database does not exist: " + dir.string());
        }
        std::filesystem::create_directories(dir);
    } else if (!std::filesystem::is_directory(dir)) {
        throw std::runtime_error("not a directory: " + dir.string());
    }

    std::unique_ptr<DB> db(new DB(options, dir));
    db->LockDirectory();
    db->OpenInfoLog();
    Logf(db->log(),
         "Opening %s: write_buffer_size=%zu max_open_files=%d block_cache_size=%zu compression=%s "
         "background_thread=%d paranoid_checks=%d",
         dir.string().c_str(), options.write_buffer_size, options.max_open_files, options.block_cache_size,
         sstable::CompressionName(options.table_options.compression), options.use_background_thread ? 1 : 0,
         options.paranoid_checks ? 1 : 0);
    try {
        db->Recover();
    } catch (const std::exception& e) {
        Logf(db->log(), "Open failed: %s", e.what());
        throw;
    }
    db->StartBackgroundThread();
    return db;
}

void DB::LockDirectory() {
    const auto path = dir_ / kLockFileName;
    try {
        dir_lock_ = std::make_unique<fileutil::FileLock>(path);
    } catch (const fileutil::FileLockBusy& e) {
        throw std::system_error(e.code(),
                                "Database is already open by another process or DB instance: " + dir_.string());
    }
}

// Only once the directory is locked: two processes must not clobber one LOG.
void DB::OpenInfoLog() {
    if (options_.info_log) {
        logger_ = options_.info_log;
        return;
    }
    std::error_code ec;
    const auto path = dir_ / "LOG";
    if (std::filesystem::exists(path, ec)) {
        std::filesystem::rename(path, dir_ / "LOG.old", ec);  // best effort
    }
    try {
        logger_ = std::make_shared<FileLogger>(path);
    } catch (const std::exception&) {
        logger_ = std::make_shared<NullLogger>();  // logging must never stop the DB
    }
}

void DB::FaultPoint(std::string_view point) const {
    if (options_.fault_injection_hook) {
        try {
            options_.fault_injection_hook(point);
        } catch (const std::system_error&) {
            throw;  // an injected I/O error: handled like a real one
        } catch (...) {
            // The "process" is dead from here on: nothing may swallow this,
            // and nothing may write after it.
            simulated_crash_ = true;
            throw;
        }
    }
}

FileRef DB::OpenTable(const TableFileInfo& info) const {
    const auto path = sstable::TableFileName(dir_, info.number);
    std::error_code ec;
    const auto size = std::filesystem::file_size(path, ec);
    if (ec) {
        throw ManifestCorruptionError("live table " + path.string() + " is missing: " + ec.message());
    }
    if (size != info.file_size) {
        throw ManifestCorruptionError("live table " + path.string() + " has size " + std::to_string(size) +
                                      ", manifest says " + std::to_string(info.file_size));
    }
    // Open it now (through the cache): a table that can't be read must fail
    // here, before anything refers to it, not on some later read.
    (void)table_cache_->Get(info.number);
    return std::make_shared<const FileMeta>(
            FileMeta{info, nullptr, table_cache_, std::make_shared<TableFileLifetime>(path, info.number, table_cache_)});
}

// Recovery, in order:
//   1. CURRENT -> manifest -> VersionState (live tables, log number, next
//      file number, last sequence). A brand-new DB first gets an empty
//      manifest + CURRENT, so every later step sees the same layout.
//   2. Open every live table (missing / wrong size = corruption).
//   3. Replay WALs with number >= log_number, oldest first, and flush each
//      one to a new table. Older WALs are already in tables.
//   4. Start a new WAL, write a new manifest (snapshot of the state with
//      log_number = new WAL), switch CURRENT. This is the commit point:
//      before it the old manifest + old WALs are still authoritative.
//   5. Delete everything the new state does not reference.
void DB::Recover() {
    std::lock_guard writer(writer_mutex_);

    // Never reuse a number of a file that exists, whatever the manifest says
    // (e.g. a WAL created right before a crash).
    uint64_t max_seen = 0;
    bool has_tables = false;
    std::vector<uint64_t> logs;
    for (const auto& [parsed, path] : ListDbFiles(dir_)) {
        max_seen = std::max(max_seen, parsed.number);
        if (parsed.type == FileType::kLog) {
            logs.push_back(parsed.number);
        }
        has_tables |= parsed.type == FileType::kTable;
    }
    std::sort(logs.begin(), logs.end());

    // Step 1.
    std::optional<std::string> current = manifest::ReadCurrentFile(dir_);
    if (!current) {
        if (has_tables) {
            // Tables without CURRENT: the manifest that described them is
            // gone, and guessing which tables are live could resurrect
            // deleted data. Refuse instead.
            throw ManifestCorruptionError("CURRENT is missing but the directory has tables: " + dir_.string());
        }
        // New database (or one created before manifests existed: its WALs
        // are all >= log_number 0 and get replayed below).
        manifest::VersionState initial;
        initial.next_file_number = max_seen + 2;
        const uint64_t number = max_seen + 1;
        {
            manifest::Writer writer_file(manifest::ManifestFileName(dir_, number));
            writer_file.AddRecord(initial.Snapshot());
        }
        SyncDirectory(dir_);
        manifest::SetCurrentFile(dir_, number);
        current = manifest::ManifestBaseName(number);
        max_seen = number;
    }
    const manifest::ReadResult read = manifest::ReadManifest(dir_ / *current);
    version_ = read.state;
    next_file_number_ = std::max({version_.next_file_number, max_seen + 1, uint64_t{1}});
    SequenceNumber last_sequence = version_.last_sequence;

    // Step 2.
    std::vector<FileRef> tables;
    for (const auto& [number, info] : version_.files) {
        tables.push_back(OpenTable(info));
        if (options_.paranoid_checks) {
            tables.back()->table()->VerifyChecksums();
        }
        last_sequence = std::max(last_sequence, info.max_sequence);
    }
    Logf(log(), "Recovery: manifest %s lists %zu tables, log number %llu, last sequence %llu%s", current->c_str(),
         tables.size(), static_cast<unsigned long long>(version_.log_number),
         static_cast<unsigned long long>(version_.last_sequence),
         options_.paranoid_checks ? " (all tables verified)" : "");

    // Step 3.
    manifest::VersionState next = version_;
    std::vector<uint64_t> live_logs;
    for (uint64_t number : logs) {
        if (number >= version_.log_number) {
            live_logs.push_back(number);
        }
    }
    for (size_t i = 0; i < live_logs.size(); ++i) {
        const uint64_t number = live_logs[i];
        const auto path = LogFileName(dir_, number);
        const bool newest = (i + 1 == live_logs.size());

        // Newest log: a torn tail is what a crash mid-append looks like, so
        // it is trimmed. Older logs were complete when we moved past them, so
        // any bad byte there (torn or corrupt) means lost data.
        WalRecoveryOptions recovery;
        recovery.mode = WalRecoveryMode::kTolerateTornTail;
        recovery.truncate_invalid_tail = newest;

        MemTable mem;
        const WalRecoveryResult result = RecoverMemTable(path, mem, recovery);
        Logf(log(), "Recovery: replayed WAL #%llu: %llu records, %llu bytes dropped%s",
             static_cast<unsigned long long>(number), static_cast<unsigned long long>(result.records_applied),
             static_cast<unsigned long long>(result.dropped_bytes),
             result.stop_status == WalReadStatus::kEof ? "" : (" (" + result.error + ")").c_str());
        if (!newest && result.stop_status != WalReadStatus::kEof) {
            throw WalCorruptionError("WAL " + path.string() + " ends early at offset " +
                                         std::to_string(result.valid_bytes) + ": " + result.error,
                                     result.valid_bytes);
        }
        last_sequence = std::max(last_sequence, result.max_sequence);

        if (auto meta = sstable::FlushMemTable(mem, dir_, next_file_number_++, options_.table_options)) {
            const TableFileInfo info = TableFileInfo::FromMeta(*meta);
            tables.push_back(OpenTable(info));
            VersionEdit add;
            add.AddFile(info);
            next.Apply(add);
        }
        FaultPoint("recover:after_log_flushed");
    }

    // Check the level invariants before committing anything.
    auto version = std::make_shared<Version>();
    for (FileRef& f : tables) version->levels[static_cast<size_t>(f->info.level)].push_back(std::move(f));
    version->SortAndCheck();

    // Step 4.
    const uint64_t new_log = next_file_number_++;
    wal_.emplace(LogFileName(dir_, new_log));
    SyncDirectory(dir_);
    next.log_number = new_log;
    next.last_sequence = last_sequence;
    WriteNewManifestLocked(next);  // allocates the manifest number, switches CURRENT
    version_ = std::move(next);

    {
        std::unique_lock lock(mutex_);
        current_ = std::move(version);
        log_number_ = new_log;
        last_sequence_ = last_sequence;
    }

    Logf(log(), "Recovery done: %zu tables (%s), new WAL #%llu, last sequence %llu", current_->TotalFiles(),
         LevelSummary().c_str(), static_cast<unsigned long long>(new_log),
         static_cast<unsigned long long>(last_sequence));

    // Step 5.
    FaultPoint("recover:before_delete_obsolete");
    DeleteObsoleteFiles();

    // Recovery may have added several L0 tables. With a background thread
    // Open() schedules the work instead of doing it here.
    if (!options_.use_background_thread) {
        MaybeCompact();
    }
}

// Writes `state` as the first record of a brand-new manifest and makes it
// the live one. The old manifest stays valid until CURRENT is switched.
void DB::WriteNewManifestLocked(const manifest::VersionState& state) {
    const uint64_t number = next_file_number_++;
    manifest::VersionState snapshot = state;
    snapshot.next_file_number = next_file_number_;

    std::optional<manifest::Writer> writer_file;
    writer_file.emplace(manifest::ManifestFileName(dir_, number));
    writer_file->AddRecord(snapshot.Snapshot());
    SyncDirectory(dir_);
    FaultPoint("manifest:before_set_current");
    manifest::SetCurrentFile(dir_, number);

    manifest_ = std::move(writer_file);
    uint64_t old_number = 0;
    {
        std::unique_lock lock(mutex_);
        old_number = std::exchange(manifest_number_, number);
    }
    if (old_number != 0) {
        std::error_code ec;
        std::filesystem::remove(manifest::ManifestFileName(dir_, old_number), ec);
    }
}

// Commits `edit`: durable in the manifest first, then applied in memory.
void DB::LogAndApplyLocked(const VersionEdit& edit) {
    manifest::VersionState next = version_;
    next.Apply(edit);
    try {
        FaultPoint("manifest:write");  // models a failed manifest append
        if (manifest_->size() >= options_.max_manifest_file_size) {
            WriteNewManifestLocked(next);
        } else {
            manifest_->AddRecord(edit);
        }
    } catch (...) {
        // The manifest may end in a partial record; appending after it
        // would hide every later edit from recovery. Stop writing.
        MarkReadOnly("manifest write failed: " + DescribeCurrentException());
        throw;
    }
    version_ = std::move(next);
}

// Deletes files that the current version does not need. Only files the DB
// recognizes by name are touched. Failures are ignored: a leftover file is
// harmless and is retried on the next Open().
void DB::DeleteObsoleteFiles() {
    for (const auto& [parsed, path] : ListDbFiles(dir_)) {
        bool keep = true;
        switch (parsed.type) {
            case FileType::kLog:
                keep = parsed.number >= version_.log_number;
                break;
            case FileType::kTable:
                keep = version_.files.contains(parsed.number);
                break;
            case FileType::kManifest:
                keep = parsed.number == manifest_number_;
                break;
            case FileType::kTableTemp:
            case FileType::kCurrentTemp:
                keep = false;
                break;
            case FileType::kCurrent:
            case FileType::kLock:
                break;
        }
        if (!keep) {
            std::error_code ec;
            std::filesystem::remove(path, ec);
        }
    }
}

CheckpointInfo DB::CreateCheckpoint(const std::filesystem::path& target) {
    if (std::filesystem::exists(target)) {
        throw std::invalid_argument("checkpoint directory already exists: " + target.string());
    }
    std::filesystem::path tmp = target;
    tmp += ".tmp";
    std::filesystem::remove_all(tmp);
    std::filesystem::create_directory(tmp);
    try {
        CheckpointInfo info;
        manifest::VersionState state;
        std::shared_ptr<const Version> pinned;  // keeps the tables on disk until linked
        {
            std::lock_guard writer(writer_mutex_);
            std::lock_guard work(work_mutex_);
            ThrowIfWriteFailedLocked();
            if (wal_) {
                try {
                    wal_->Sync();
                } catch (...) {
                    MarkReadOnly("WAL sync failed: " + DescribeCurrentException());
                    throw;
                }
            }
            state = version_;
            {
                std::shared_lock lock(mutex_);
                pinned = current_;
                info.sequence = last_sequence_;
            }
            // Every WAL the manifest still needs (immutable memtables' and
            // the active one). No writer and no flush can run: their sizes
            // are final for this checkpoint.
            for (const auto& [parsed, path] : ListDbFiles(dir_)) {
                if (parsed.type != FileType::kLog || parsed.number < state.log_number) continue;
                info.wal_bytes += fileutil::CopyFile(path, tmp / path.filename()).bytes;
                ++info.wal_files;
            }
            const uint64_t manifest_number = next_file_number_++;
            state.next_file_number = next_file_number_.load();
            state.last_sequence = std::max(state.last_sequence, info.sequence);
            {
                manifest::Writer writer_file(manifest::ManifestFileName(tmp, manifest_number));
                writer_file.AddRecord(state.Snapshot());
            }
            manifest::SetCurrentFile(tmp, manifest_number);
        }
        for (const auto& [number, table] : state.files) {
            const auto from = sstable::TableFileName(dir_, number);
            if (fileutil::LinkOrCopyFile(from, tmp / from.filename())) ++info.linked_table_files;
            ++info.table_files;
        }
        fileutil::SyncDirectory(tmp);
        io::Rename(tmp, target);
        fileutil::SyncDirectory(target.parent_path().empty() ? std::filesystem::path(".") : target.parent_path());
        Logf(log(), "Checkpoint %s: sequence %llu, %zu tables (%zu linked), %zu WALs (%s)", target.string().c_str(),
             static_cast<unsigned long long>(info.sequence), info.table_files, info.linked_table_files,
             info.wal_files, FormatBytes(info.wal_bytes).c_str());
        return info;
    } catch (...) {
        std::error_code ec;
        std::filesystem::remove_all(tmp, ec);
        throw;
    }
}

void DB::ThrowIfWriteFailedLocked() const {
    if (write_failed_.load()) {
        throw DbWriteError("database is read-only: " + ReadOnlyReason());
    }
}

void DB::MarkReadOnly(const std::string& why) {
    bool first = false;
    {
        std::lock_guard lock(read_only_mutex_);
        if (read_only_reason_.empty()) {
            read_only_reason_ = why;  // keep the first cause
            first = true;
            Logf(log(), "Database is now read-only: %s", why.c_str());
        }
    }
    write_failed_ = true;
    state_changed_.notify_all();
    if (first) Notify([&](EventListener& l) { l.OnReadOnly(why); });
}

void DB::SetStallCondition(WriteStallCondition c) {
    if (c == stall_condition_) return;
    const WriteStallCondition from = std::exchange(stall_condition_, c);
    Notify([&](EventListener& l) { l.OnWriteStallChanged(from, c); });
}

bool DB::IsReadOnly() const {
    return write_failed_.load();
}

std::string DB::ReadOnlyReason() const {
    std::lock_guard lock(read_only_mutex_);
    return read_only_reason_;
}

// Requires writer_mutex_.
void DB::SwitchMemTableLocked() {
    if (mem_->Empty()) {
        return;
    }
    // Open the new log first: if that fails, nothing has changed.
    const uint64_t new_number = next_file_number_++;
    WalWriter writer(LogFileName(dir_, new_number));
    SyncDirectory(dir_);  // make the new file's directory entry durable
    if (wal_) {
        try {
            wal_->Sync();
        } catch (...) {
            // A failed fdatasync may have dropped the WAL's dirty pages, and
            // a retry would report success without them: the WAL can no
            // longer be trusted to hold acknowledged writes. The memtable
            // still has them; stop writing so nothing depends on that WAL.
            MarkReadOnly("WAL sync failed: " + DescribeCurrentException());
            throw;
        }
    }

    size_t frozen_bytes = 0;
    size_t waiting = 0;
    {
        // Readers that already hold the old memtable keep reading it.
        std::unique_lock lock(mutex_);
        frozen_bytes = mem_->ApproximateMemoryUsage();
        imm_.push_back(ImmutableMemTable{std::exchange(mem_, std::make_shared<MemTable>()), log_number_});
        log_number_ = new_number;
        waiting = imm_.size();
    }
    wal_.emplace(std::move(writer));
    Logf(log(), "Memtable frozen (%zu bytes, %zu waiting to flush), new WAL #%llu", frozen_bytes, waiting,
         static_cast<unsigned long long>(new_number));
}

// Flushes immutable memtables oldest first. Requires flush_mutex_; writers,
// readers and compactions keep going meanwhile (writers only append to
// imm_). Per memtable:
//   1. write the table (tmp file + fsync + rename + dir fsync)
//   2. append {add table, log_number = WAL of the next memtable} to the
//      manifest and fsync it                         <- commit point
//   3. publish the table to readers, drop the memtable
//   4. delete the memtable's WAL
// A crash before 2 leaves an orphan table (deleted on Open) and the WAL
// still replays; a crash after 2 leaves an obsolete WAL (deleted on Open).
void DB::FlushImmutableMemTablesLocked() {
    for (;;) {
        ImmutableMemTable imm;
        uint64_t next_log = 0;
        SequenceNumber last_sequence = 0;
        {
            std::shared_lock lock(mutex_);
            if (imm_.empty()) {
                return;
            }
            imm = imm_.front();
            // WALs older than the next memtable's (or the active one's) are
            // fully covered by tables once this flush commits.
            next_log = imm_.size() > 1 ? imm_[1].log_number : log_number_;
            last_sequence = last_sequence_;
        }

        // Step 1. Readers keep using the memtable concurrently; it is
        // immutable, so iterating it here without mutex_ is safe.
        const auto start = std::chrono::steady_clock::now();
        const uint64_t number = next_file_number_++;
        FileRef table;
        VersionEdit edit;
        std::optional<sstable::FileMetaData> meta;
        try {
            meta = sstable::FlushMemTable(*imm.mem, dir_, number, options_.table_options);
            FaultPoint("flush:after_table_written");
            if (meta) {
                table = OpenTable(TableFileInfo::FromMeta(*meta, 0));
                if (options_.paranoid_checks) {
                    table->table()->VerifyChecksums();
                }
                edit.AddFile(table->info);
            }
        } catch (...) {
            Logf(log(), "Flush of WAL #%llu failed: %s", static_cast<unsigned long long>(imm.log_number),
                 DescribeCurrentException().c_str());
            if (meta && !simulated_crash_) {  // a simulated crash leaves its files behind, like a real one
                std::error_code ec;
                std::filesystem::remove(meta->path, ec);  // never committed
            }
            throw;
        }
        edit.log_number = next_log;
        edit.next_file_number = next_file_number_.load();
        edit.last_sequence = last_sequence;

        {
            std::lock_guard work(work_mutex_);
            // Step 2.
            LogAndApplyLocked(edit);

            // Step 3. From here on the manifest says the table is live, so
            // the in-memory state must follow even if a test hook "crashes".
            std::unique_lock lock(mutex_);
            if (table) {
                current_ = current_->Apply({}, {table});
            }
            imm_.pop_front();
        }
        compactions_paused_ = false;  // a failed compaction may be retried now
        state_changed_.notify_all();  // stalled writers may continue

        RecordLatency(LatencyType::kFlush, start);
        if (!options_.listeners.empty()) {
            FlushJobInfo job;
            job.table_number = meta ? number : 0;
            job.file_size = meta ? meta->file_size : 0;
            job.entries = meta ? meta->num_entries : 0;
            job.wal_number = imm.log_number;
            job.duration = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                                start);
            Notify([&](EventListener& l) { l.OnFlushCompleted(job); });
        }
        Logf(log(), "Flushed WAL #%llu to table #%llu: %llu entries, %llu bytes, %lld ms",
             static_cast<unsigned long long>(imm.log_number), static_cast<unsigned long long>(number),
             static_cast<unsigned long long>(meta ? meta->num_entries : 0),
             static_cast<unsigned long long>(meta ? meta->file_size : 0),
             static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                            std::chrono::steady_clock::now() - start)
                                            .count()));

        // Step 4.
        FaultPoint("flush:before_log_delete");
        std::error_code ec;
        std::filesystem::remove(LogFileName(dir_, imm.log_number), ec);
    }
}

void DB::SwitchMemTable() {
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    SwitchMemTableLocked();
}

// Counts foreground work (a user flush, a manual compaction) that can unblock
// a writer stopped in MakeRoomForWrite(), so the writer waits for it instead
// of deciding that nothing is in progress and failing the write.
class DB::ForegroundWork {
public:
    explicit ForegroundWork(DB& db) : db_(db) {
        std::unique_lock lock(db_.mutex_);
        ++db_.foreground_work_;
    }
    ~ForegroundWork() {
        {
            std::unique_lock lock(db_.mutex_);
            --db_.foreground_work_;
        }
        db_.state_changed_.notify_all();
    }
    ForegroundWork(const ForegroundWork&) = delete;
    ForegroundWork& operator=(const ForegroundWork&) = delete;

private:
    DB& db_;
};

void DB::Flush() {
    {
        std::lock_guard writer(writer_mutex_);
        ThrowIfWriteFailedLocked();
        SwitchMemTableLocked();
    }
    // Flush in this thread, so a failure reaches the caller. If a
    // background thread is flushing right now, this waits for it and then
    // finds less (or nothing) to do. Running compactions don't hold it up.
    {
        ForegroundWork fg(*this);
        std::lock_guard flush(flush_mutex_);
        ThrowIfWriteFailedLocked();
        FlushImmutableMemTablesLocked();
    }
    if (!options_.use_background_thread) {
        MaybeCompact();
    }
    {
        std::unique_lock lock(mutex_);
        bg_error_ = nullptr;  // the flush that failed has now succeeded
    }
    ScheduleBackgroundWork();  // compactions the new tables may need
}

// Makes sure the active memtable has room, stalling or slowing the writer
// down while background work catches up. Requires writer_mutex_ (and so
// runs for one writer at a time).
void DB::MakeRoomForWrite() {
    bool slowed_down = false;
    bool retried = false;
    for (;;) {
        ThrowIfWriteFailedLocked();
        const MutableOptions mo = Mutable();
        size_t num_imm = 0;
        size_t num_l0 = 0;
        {
            std::shared_lock lock(mutex_);
            num_imm = imm_.size();
            num_l0 = current_->NumFiles(0);
        }

        if (!options_.use_background_thread) {
            // Synchronous mode: do the work right here.
            if (mem_->ApproximateMemoryUsage() < mo.write_buffer_size) {
                return;
            }
            SwitchMemTableLocked();
            {
                std::lock_guard flush(flush_mutex_);
                // If the flush fails (e.g. disk full) the write is not
                // applied; the memtables stay in memory with their WALs and
                // the flush is retried on the next switch.
                FlushImmutableMemTablesLocked();
            }
            MaybeCompact();
            return;
        }

        // Without automatic compactions nothing would ever shrink L0, so the
        // L0 triggers don't apply.
        const bool l0_limits = !mo.disable_auto_compactions;
        if (l0_limits && !slowed_down && num_l0 >= static_cast<size_t>(mo.level0_slowdown_writes_trigger)) {
            // Close to the hard limit: delay each write a little instead of
            // stopping all writes for a long time later. Once per write.
            slowed_down = true;
            SetStallCondition(WriteStallCondition::kDelayed);
            const auto start = std::chrono::steady_clock::now();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            RecordStall(&WriteStallStats::slowdowns, start);
            continue;
        }
        if (mem_->ApproximateMemoryUsage() < mo.write_buffer_size) {
            if (!slowed_down) SetStallCondition(WriteStallCondition::kNormal);
            return;
        }
        const bool too_many_imm = num_imm >= mo.max_immutable_memtables;
        const bool too_many_l0 = l0_limits && num_l0 >= static_cast<size_t>(mo.level0_stop_writes_trigger);
        if (!too_many_imm && !too_many_l0) {
            SwitchMemTableLocked();
            ScheduleBackgroundWork();
            if (!slowed_down) SetStallCondition(WriteStallCondition::kNormal);
            return;
        }
        SetStallCondition(WriteStallCondition::kStopped);

        // Stop: wait for the background thread to flush or compact.
        if (!retried) {
            Logf(log(), "Stalling writes: %s (%zu memtables waiting, %zu L0 tables)",
                 too_many_imm ? "too many memtables waiting to flush" : "too many L0 tables", num_imm, num_l0);
        }
        std::unique_lock lock(mutex_);
        if (bg_error_ || (!bg_work_requested_ && bg_active_ == 0 && foreground_work_ == 0)) {
            // Nothing in progress will unblock this write: background work
            // failed (bg_error_), or finished without making room (e.g. a
            // compaction keeps failing on a damaged table). Retry it once
            // for this write, then give up instead of hanging forever.
            if (retried) {
                std::string why = "background work made no progress";
                if (bg_error_) {
                    try {
                        std::rethrow_exception(bg_error_);
                    } catch (const std::exception& e) {
                        why = std::string("background work failed: ") + e.what();
                    } catch (...) {
                        why = "background work failed";
                    }
                }
                throw DbWriteError("write stalled: " + why);
            }
            retried = true;
            bg_error_ = nullptr;
            compactions_paused_ = false;  // retry a failed compaction too
            bg_work_requested_ = true;
            state_changed_.notify_all();
        }
        const auto start = std::chrono::steady_clock::now();
        state_changed_.wait(lock, [&] {
            return write_failed_.load() || shutting_down_ || bg_error_ != nullptr || imm_.size() < num_imm ||
                   current_->NumFiles(0) < num_l0 ||
                   (!bg_work_requested_ && bg_active_ == 0 && foreground_work_ == 0);
        });
        if (imm_.size() < num_imm || current_->NumFiles(0) < num_l0) {
            retried = false;  // progress: a later stall may retry again
        }
        lock.unlock();
        RecordStall(&WriteStallStats::stops, start);
    }
}

void DB::RecordStall(uint64_t WriteStallStats::*counter, std::chrono::steady_clock::time_point start) {
    const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
    std::unique_lock lock(mutex_);
    ++(stall_stats_.*counter);
    stall_stats_.stall_micros += static_cast<uint64_t>(micros.count());
}

void DB::Write(const WriteOptions& options, const WriteBatch& batch) {
    WriteImpl(options, batch, nullptr);
}

namespace {
// Runs `fn` when the scope ends, also on a throw.
template <typename Fn>
struct ScopeExit {
    Fn fn;
    ~ScopeExit() { fn(); }
};
template <typename Fn>
ScopeExit(Fn) -> ScopeExit<Fn>;
}  // namespace

void DB::WriteImpl(const WriteOptions& options, const WriteBatch& batch, const std::function<void()>* validate) {
    if (batch.Empty()) {
        return;
    }
    CheckBatchSize(batch.ApproximateSize());
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kWrite, start); }};

    PendingWrite self(&batch, options.sync, options.disable_wal, validate);
    std::unique_lock queue(queue_mutex_);
    writers_.push_back(&self);
    self.cv.wait(queue, [&] { return self.done || writers_.front() == &self; });
    if (self.done) {
        // A leader committed this write as part of its group.
        if (self.error) std::rethrow_exception(self.error);
        return;
    }
    queue.unlock();

    // This writer leads: it commits its batch and those queued behind it.
    std::vector<PendingWrite*> group{&self};
    std::exception_ptr error;
    {
        std::lock_guard writer(writer_mutex_);
        try {
            group = CommitGroupLocked(&self);
        } catch (...) {
            error = std::current_exception();
        }
    }

    queue.lock();
    for (PendingWrite* w : group) {
        assert(writers_.front() == w);
        writers_.pop_front();
        if (w != &self) {
            w->error = error;
            w->done = true;
            w->cv.notify_one();
        }
    }
    if (!writers_.empty()) {
        writers_.front()->cv.notify_one();  // the next leader
    }
    queue.unlock();
    if (error) std::rethrow_exception(error);
}

std::vector<DB::PendingWrite*> DB::CommitGroupLocked(PendingWrite* self) {
    MakeRoomForWrite();  // may throw: then only `self` fails
    if (self->validate != nullptr) {
        // No write can commit until this one is logged: what the check sees
        // is still true when the batch gets its sequence numbers.
        (*self->validate)();  // may throw: then only `self` fails
    }

    // Take the writers queued behind this one, up to a size limit so one
    // small write never waits for a huge group. A sync write can't ride on
    // a non-sync leader: the leader would not fsync for it. A write with a
    // check must lead its own group (its check fails only itself).
    std::vector<PendingWrite*> group{self};
    size_t group_bytes = self->batch->ApproximateSize();
    const size_t max_bytes = group_bytes <= (128 << 10) ? group_bytes + (128 << 10) : (1 << 20);
    {
        std::lock_guard queue(queue_mutex_);
        for (size_t i = 1; i < writers_.size(); ++i) {
            PendingWrite* w = writers_[i];
            if (w->sync && !self->sync) break;
            if (w->validate != nullptr) break;
            if (w->disable_wal != self->disable_wal) break;  // a group is logged as one record, or not at all
            group_bytes += w->batch->ApproximateSize();
            if (group_bytes > max_bytes) break;
            group.push_back(w);
        }
    }

    const WriteBatch* combined = self->batch;
    WriteBatch merged;
    if (group.size() > 1) {
        for (PendingWrite* w : group) merged.Append(*w->batch);
        combined = &merged;
    }

    SequenceNumber first = 0;
    {
        std::shared_lock lock(mutex_);
        first = last_sequence_ + 1;
    }
    if (combined->Count() - 1 > kMaxSequenceNumber - first) {
        throw std::overflow_error("sequence numbers exhausted");
    }
    try {
        if (!self->disable_wal) {
            FaultPoint("write:wal_append");  // an injected error here is a failed WAL append
            wal_->AddBatch(first, *combined);
            if (self->sync) {
                wal_->Sync();
            }
        }
    } catch (...) {
        // The log may now end in a partial record (or, after a failed
        // fdatasync, the kernel may have dropped the dirty pages: retrying
        // the sync would falsely report success). Appending after it would
        // make later records unrecoverable. Stop accepting writes.
        MarkReadOnly("WAL write failed: " + DescribeCurrentException());
        throw;
    }

    // Readers find the entries lock-free once they are linked in, but ignore
    // them until last_sequence_ (read under mutex_) covers them, so the whole
    // group becomes visible at once.
    std::unique_lock lock(mutex_);
    SequenceNumber seq = first;
    combined->ForEach([&](ValueType type, std::string_view key, std::string_view value) {
        mem_->Add(seq++, type, key, value);
    });
    last_sequence_ = seq - 1;
    write_stats_.writes += group.size();
    write_stats_.updates += combined->Count();
    write_stats_.groups += self->disable_wal ? 0 : 1;
    write_stats_.wal_syncs += self->sync ? 1 : 0;
    write_stats_.wal_bytes += self->disable_wal ? 0 : combined->ApproximateSize();
    return group;
}

WriteStats DB::GetWriteStats() const {
    std::shared_lock lock(mutex_);
    return write_stats_;
}

// ---------------------------------------------------------------------------
// Background thread
// ---------------------------------------------------------------------------

void DB::StartBackgroundThread() {
    if (!options_.use_background_thread) {
        return;
    }
    // One thread more than compactions may run: it is always free to flush.
    const int threads = 1 + options_.max_background_compactions;
    for (int i = 0; i < threads; ++i) {
        bg_threads_.emplace_back([this] { BackgroundLoop(); });
    }
    ScheduleBackgroundWork();  // compactions recovery may have made necessary
}

void DB::StopBackgroundThread() {
    if (bg_threads_.empty()) {
        return;
    }
    {
        std::unique_lock lock(mutex_);
        shutting_down_ = true;
    }
    state_changed_.notify_all();
    for (std::thread& t : bg_threads_) t.join();
    bg_threads_.clear();
}

void DB::ScheduleBackgroundWork() {
    if (!options_.use_background_thread) {
        return;
    }
    {
        std::unique_lock lock(mutex_);
        bg_work_requested_ = true;
    }
    state_changed_.notify_all();
}

void DB::WaitForBackgroundWork() {
    std::unique_lock lock(mutex_);
    state_changed_.wait(lock, [&] { return (!bg_work_requested_ && bg_active_ == 0) || shutting_down_; });
    if (bg_error_) {
        std::rethrow_exception(bg_error_);
    }
}

bool DB::ShuttingDown() const {
    std::shared_lock lock(mutex_);
    return shutting_down_;
}

void DB::BackgroundLoop() {
    for (;;) {
        {
            std::unique_lock lock(mutex_);
            state_changed_.wait(lock, [&] { return bg_work_requested_ || shutting_down_; });
            if (shutting_down_) {
                return;
            }
            bg_work_requested_ = false;
            ++bg_active_;
        }
        bool did_work = false;
        std::exception_ptr error;
        try {
            did_work = BackgroundWorkUnit();
        } catch (const CompactionAborted&) {
            // Shutting down.
        } catch (...) {
            if (simulated_crash_) {
                MarkReadOnly("simulated crash in background work");  // the "process" died
            }
            error = std::current_exception();
        }
        if (error) {
            try {
                std::rethrow_exception(error);
            } catch (...) {
                const std::string what = DescribeCurrentException();
                Logf(log(), "Background work failed: %s", what.c_str());
                Notify([&](EventListener& l) { l.OnBackgroundError(what, IsReadOnly()); });
            }
        }
        {
            std::unique_lock lock(mutex_);
            --bg_active_;
            if (did_work) {
                bg_work_requested_ = true;  // that may have made more work possible
            }
            if (error) {
                // Stays until a flush succeeds; stalled writers and
                // WaitForBackgroundWork() report it.
                // Moved, not copied: this thread must hold no reference to
                // the exception once it lets go of mutex_ (the refcount is
                // invisible to TSan, and a stalled writer may be reading it).
                bg_error_ = std::move(error);
                ++stall_stats_.background_errors;
            }
        }
        state_changed_.notify_all();
    }
}

// One unit: flush every immutable memtable if no other thread is flushing,
// otherwise start one compaction if one is needed and doesn't conflict with
// those running. Flushes go first: they unblock writers, compactions only
// keep reads fast. Before starting a unit, the thread asks for another
// thread to look for work too, so independent units run in parallel.
bool DB::BackgroundWorkUnit() {
    if (write_failed_.load() || simulated_crash_ || ShuttingDown()) {
        return false;
    }
    {
        std::unique_lock flush(flush_mutex_, std::try_to_lock);
        if (flush.owns_lock()) {
            bool has_imm = false;
            {
                std::shared_lock lock(mutex_);
                has_imm = !imm_.empty();
            }
            if (has_imm) {
                ScheduleBackgroundWork();
                FlushImmutableMemTablesLocked();
                {
                    std::unique_lock lock(mutex_);
                    bg_error_ = nullptr;  // every memtable is flushed
                }
                state_changed_.notify_all();
                return true;
            }
        }
    }
    const MutableOptions mo = Mutable();
    if (mo.disable_auto_compactions) {
        return false;
    }
    std::unique_lock work(work_mutex_);
    if (manual_compactions_ > 0 || compactions_paused_ ||
        compactions_.size() >= static_cast<size_t>(mo.max_background_compactions)) {
        return false;
    }
    std::optional<Compaction> c = PickCompaction(*current_, mo.compaction, compact_pointers_, &compactions_);
    if (!c) {
        return false;
    }
    ScheduleBackgroundWork();
    return CompactOrCount(work, *c);
}

void DB::Put(const WriteOptions& options, std::string_view key, std::string_view value) {
    CheckSizes(key, value);
    WriteBatch batch;
    batch.Put(key, value);
    Write(options, batch);
}

void DB::Delete(const WriteOptions& options, std::string_view key) {
    CheckSizes(key, {});
    WriteBatch batch;
    batch.Delete(key);
    Write(options, batch);
}

void DB::Merge(const WriteOptions& options, std::string_view key, std::string_view operand) {
    if (!options_.merge_operator) throw std::logic_error("DB::Merge needs Options::merge_operator");
    CheckSizes(key, operand);
    WriteBatch batch;
    batch.Merge(key, operand);
    Write(options, batch);
}

void DB::DeleteRange(const WriteOptions& options, std::string_view begin, std::string_view end) {
    CheckSizes(begin, end);
    if (begin > end) throw std::invalid_argument("DeleteRange: begin > end");
    if (begin == end) return;
    WriteBatch batch;
    batch.DeleteRange(begin, end);
    Write(options, batch);
}

// Takes references under mutex_; reads then go on without it: memtables are
// safe for lock-free readers and the Version is immutable, so a slow table
// read never holds up a writer.
DB::ReadView DB::GetReadView(const ReadOptions& options) const {
    ReadView view;
    std::shared_lock lock(mutex_);
    view.snapshot = options.snapshot.value_or(last_sequence_);
    view.memtables.reserve(1 + imm_.size());
    view.memtables.push_back(mem_);
    for (auto it = imm_.rbegin(); it != imm_.rend(); ++it) view.memtables.push_back(it->mem);
    view.version = current_;
    return view;
}

std::optional<std::string> DB::LookupKey(const ReadView& view, std::string_view key, bool fill_cache) const {
    LookupState state(key, view.snapshot, options_.merge_operator.get());
    for (const auto& mem : view.memtables) {
        state.AddCoveringTombstone(mem->MaxCoveringTombstone(key, view.snapshot));
        mem->ForEachVersion(key, view.snapshot, [&](ValueType type, SequenceNumber seq, std::string_view value) {
            return state.AddVersion(type, seq, value);
        });
        if (state.EndSource()) return state.Result();
    }
    view.version->Lookup(state, fill_cache);
    state.Finalize();
    return state.Result();
}

SequenceNumber DB::NewestSequenceForKey(std::string_view key) const {
    const ReadView view = GetReadView(ReadOptions{});
    SequenceNumber newest = 0;
    for (const auto& mem : view.memtables) {
        newest = std::max(newest, mem->MaxCoveringTombstone(key, view.snapshot));
        const bool found = mem->ForEachVersion(key, view.snapshot, [&](ValueType, SequenceNumber seq, std::string_view) {
            newest = std::max(newest, seq);
            return true;
        });
        if (found) return newest;  // older sources only hold older entries
    }
    return std::max(newest, view.version->NewestSequence(key));
}

std::optional<std::string> DB::Get(const ReadOptions& options, std::string_view key) const {
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kGet, start); }};
    return LookupKey(GetReadView(options), key, options.fill_cache);
}

HistogramData DB::GetLatency(LatencyType type) const {
    return latency_.at(static_cast<size_t>(type)).Snapshot();
}

std::vector<std::optional<std::string>> DB::MultiGet(const ReadOptions& options,
                                                     const std::vector<std::string_view>& keys) const {
    std::vector<std::optional<std::string>> out(keys.size());
    if (keys.empty()) return out;
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kMultiGet, start); }};
    const ReadView view = GetReadView(options);
    std::vector<size_t> order(keys.size());
    for (size_t i = 0; i < order.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) { return keys[a] < keys[b]; });
    for (size_t n = 0; n < order.size(); ++n) {
        const size_t i = order[n];
        if (n > 0 && keys[order[n - 1]] == keys[i]) {
            out[i] = out[order[n - 1]];
            continue;
        }
        out[i] = LookupKey(view, keys[i], options.fill_cache);
    }
    return out;
}

std::unique_ptr<DBIterator> DB::NewIterator(const ReadOptions& options) const {
    ReadView view = GetReadView(options);
    return NewDBIterator(view.memtables, view.version, view.snapshot, options.lower_bound, options.upper_bound,
                         options.fill_cache, options_.table_options.prefix_extractor, options.prefix_same_as_start,
                         options_.merge_operator);
}

SequenceNumber DB::LastSequence() const {
    std::shared_lock lock(mutex_);
    return last_sequence_;
}

size_t DB::NumImmutableMemTables() const {
    std::shared_lock lock(mutex_);
    return imm_.size();
}

size_t DB::ActiveMemTableUsage() const {
    std::shared_lock lock(mutex_);
    return mem_->ApproximateMemoryUsage();
}

uint64_t DB::CurrentLogNumber() const {
    std::shared_lock lock(mutex_);
    return log_number_;
}

size_t DB::NumTableFiles() const {
    std::shared_lock lock(mutex_);
    return current_->TotalFiles();
}

std::vector<uint64_t> DB::TableFileNumbers() const {
    std::vector<uint64_t> out;
    for (const auto& info : LiveTableInfos()) out.push_back(info.number);
    return out;
}

std::vector<TableFileInfo> DB::LiveTableInfos() const {
    std::shared_lock lock(mutex_);
    std::vector<TableFileInfo> out;
    for (const auto& level : current_->levels) {
        for (const FileRef& f : level) out.push_back(f->info);
    }
    return out;
}

size_t DB::NumFilesAtLevel(int level) const {
    if (level < 0 || level >= kNumLevels) throw std::out_of_range("level");
    std::shared_lock lock(mutex_);
    return current_->NumFiles(level);
}

uint64_t DB::BytesAtLevel(int level) const {
    if (level < 0 || level >= kNumLevels) throw std::out_of_range("level");
    std::shared_lock lock(mutex_);
    return current_->LevelBytes(level);
}

std::string DB::LevelSummary() const {
    std::shared_lock lock(mutex_);
    const int max_level = std::max(0, current_->MaxLevelWithFiles());
    std::string out;
    for (int level = 0; level <= max_level; ++level) {
        if (level > 0) out += ' ';
        out += std::to_string(current_->NumFiles(level));
    }
    return out;
}

TableCacheStats DB::GetTableCacheStats() const {
    return table_cache_->Stats();
}

sstable::BlockCacheStats DB::GetBlockCacheStats() const {
    // options_ is fixed after construction, and the cache locks itself.
    if (!options_.table_options.block_cache) return {};
    return options_.table_options.block_cache->Stats();
}

WriteStallStats DB::GetWriteStallStats() const {
    std::shared_lock lock(mutex_);
    return stall_stats_;
}

CompactionStats DB::GetCompactionStats() const {
    std::shared_lock lock(mutex_);
    return stats_;
}

size_t DB::NumLiveSnapshots() const {
    std::lock_guard lock(snapshots_->mutex);
    return snapshots_->sequences.size();
}

std::shared_ptr<const Snapshot> DB::GetSnapshot() {
    // A compaction that started before this registration doesn't know the
    // snapshot, which is fine: every entry it reads was written at or
    // before last_sequence_, so this snapshot sees the same newest version
    // of each key as the latest state does, which is what it keeps.
    std::shared_lock lock(mutex_);
    const SequenceNumber seq = last_sequence_;
    std::shared_ptr<SnapshotRegistry> registry = snapshots_;
    {
        std::lock_guard guard(registry->mutex);
        registry->sequences.insert(seq);
    }
    return std::shared_ptr<const Snapshot>(new Snapshot(seq), [registry](const Snapshot* s) {
        {
            std::lock_guard guard(registry->mutex);
            registry->sequences.erase(registry->sequences.find(s->sequence()));
        }
        delete s;
    });
}

std::vector<SequenceNumber> DB::LiveSnapshotSequences() const {
    std::lock_guard lock(snapshots_->mutex);
    // Distinct values are enough: the drop rules only care where the
    // boundaries are.
    std::vector<SequenceNumber> out;
    for (SequenceNumber s : snapshots_->sequences) {
        if (out.empty() || out.back() != s) out.push_back(s);
    }
    return out;
}

void DB::MaybeCompact() {
    if (Mutable().disable_auto_compactions) {
        return;
    }
    std::unique_lock work(work_mutex_);
    // Each compaction moves data down and out of an over-budget level, so
    // this terminates; the cap only guards against a bug spinning forever.
    for (int i = 0; i < 1000; ++i) {
        if (manual_compactions_ > 0 || compactions_paused_) {
            return;
        }
        std::optional<Compaction> c =
                PickCompaction(*current_, Mutable().compaction, compact_pointers_, &compactions_);
        if (!c || !CompactOrCount(work, *c)) {
            return;
        }
    }
}

bool DB::CompactOrCount(std::unique_lock<std::mutex>& work, const Compaction& c) {
    try {
        RunCompactionLocked(work, c);
        return true;
    } catch (const CompactionAborted&) {
        throw;
    } catch (...) {
        if (write_failed_.load() || simulated_crash_) {
            throw;  // manifest is unusable: the caller must hear about it
        }
        const std::string what = DescribeCurrentException();
        Logf(log(), "Compaction L%d -> L%d failed (will retry after the next flush): %s", c.level, c.output_level,
             what.c_str());
        Notify([&](EventListener& l) { l.OnBackgroundError("compaction failed: " + what, false); });
        // Don't pick it again right away (it would likely fail the same
        // way, over and over): wait for the next flush.
        compactions_paused_ = true;
        std::unique_lock lock(mutex_);
        ++stats_.failed;
        return false;
    }
}

// One compaction:
//   1. merge the inputs into new tables (each written atomically)
//   2. append {delete inputs, add outputs} to the manifest  <- commit point
//   3. install the new Version for readers
//   4. delete the input files
// Step 1 runs without work_mutex_: other compactions and flushes may commit
// meanwhile. compactions_ keeps the inputs and the key range to itself
// until step 3, so the edit still applies to whatever Version is current
// then (and is checked against it before it is committed).
// A crash before 2 leaves orphan outputs (deleted on Open) and the inputs
// still live; after 2, leftover inputs are deleted on Open. Readers that
// still use the old Version keep the input tables open, which on POSIX keeps
// their data readable after the unlink.
void DB::RunCompactionLocked(std::unique_lock<std::mutex>& work, const Compaction& c, bool manual) {
    const auto start = std::chrono::steady_clock::now();
    VersionEdit edit;
    std::vector<FileRef> added;
    CompactionResult result;

    // Releases the inputs (with work_mutex_ held) however this ends.
    compactions_.Add(c);
    struct Release {
        DB& db;
        std::unique_lock<std::mutex>& work;
        const Compaction& c;
        ~Release() {
            if (!work.owns_lock()) work.lock();
            db.compactions_.Remove(c);
            db.work_cv_.notify_all();
        }
    } release{*this, work, c};

    if (c.IsTrivialMove()) {
        TableFileInfo moved = c.inputs[0][0]->info;
        edit.DeleteFile(moved.number);
        moved.level = c.output_level;
        edit.AddFile(moved);
        const FileMeta& source = *c.inputs[0][0];
        added.push_back(std::make_shared<const FileMeta>(
                FileMeta{moved, source.pinned_table, source.table_cache, source.lifetime}));
    } else {
        // Step 1.
        const std::shared_ptr<const Version> base = current_;
        std::vector<SequenceNumber> snapshots = LiveSnapshotSequences();
        work.unlock();
        result = RunCompaction(c, *base, std::move(snapshots), dir_, options_.table_options,
                               Mutable().compaction.target_file_size, [this] { return next_file_number_++; },
                               [this] { return ShuttingDown(); },
                               CompactionHooks{options_.merge_operator.get(), options_.compaction_filter.get(),
                                               options_.rate_limiter});
        FaultPoint("compaction:after_tables_written");
        try {
            for (const auto& which : c.inputs) {
                for (const FileRef& f : which) edit.DeleteFile(f->info.number);
            }
            for (const auto& meta : result.outputs) {
                added.push_back(OpenTable(TableFileInfo::FromMeta(meta, c.output_level)));
                if (options_.paranoid_checks) {
                    added.back()->table()->VerifyChecksums();
                }
                edit.AddFile(added.back()->info);
            }
            work.lock();
            // Validate before committing: the new version must keep the
            // level invariants.
            (void)current_->Apply(edit.deleted_files, added);
        } catch (...) {
            for (const auto& meta : result.outputs) {
                std::error_code ec;
                std::filesystem::remove(meta.path, ec);
            }
            throw;
        }
    }
    edit.next_file_number = next_file_number_.load();

    // Step 2. (On failure the outputs become orphans, removed on Open.)
    LogAndApplyLocked(edit);

    // Step 3.
    {
        std::unique_lock lock(mutex_);
        current_ = current_->Apply(edit.deleted_files, added);
        if (c.IsTrivialMove()) {
            ++stats_.trivial_moves;
        } else {
            ++stats_.compactions;
            stats_.bytes_read += c.InputBytes();
            stats_.bytes_written += result.bytes_written;
            stats_.entries_dropped += result.entries_dropped;
            stats_.entries_filtered += result.entries_filtered;
        }
    }
    state_changed_.notify_all();  // writers stalled on L0 may continue

    if (c.IsTrivialMove()) {
        Logf(log(), "Moved table #%llu (%llu bytes) from L%d to L%d",
             static_cast<unsigned long long>(c.inputs[0][0]->info.number),
             static_cast<unsigned long long>(c.inputs[0][0]->info.file_size), c.level, c.output_level);
    } else {
        Logf(log(), "Compacted %zu@L%d + %zu@L%d -> %zu@L%d: %llu bytes read, %llu written, %llu entries dropped",
             c.inputs[0].size(), c.level, c.inputs[1].size(), c.output_level, result.outputs.size(), c.output_level,
             static_cast<unsigned long long>(c.InputBytes()), static_cast<unsigned long long>(result.bytes_written),
             static_cast<unsigned long long>(result.entries_dropped));
    }

    // Step 4. Readers of older Versions may still need the inputs, so each
    // file is unlinked when the last of them lets go (see TableFileLifetime).
    if (!c.IsTrivialMove()) {
        FaultPoint("compaction:before_delete_inputs");
        for (const auto& which : c.inputs) {
            for (const FileRef& f : which) {
                if (f->lifetime) f->lifetime->MarkObsolete();
            }
        }
    }

    RecordLatency(LatencyType::kCompaction, start);
    if (!options_.listeners.empty()) {
        CompactionJobInfo job;
        job.level = c.level;
        job.output_level = c.output_level;
        job.trivial_move = c.IsTrivialMove();
        job.manual = manual;
        for (const auto& which : c.inputs) {
            for (const FileRef& f : which) job.input_tables.push_back(f->info.number);
        }
        for (const FileRef& f : added) job.output_tables.push_back(f->info.number);
        job.bytes_read = c.IsTrivialMove() ? 0 : c.InputBytes();
        job.bytes_written = result.bytes_written;
        job.entries_dropped = result.entries_dropped;
        job.duration =
                std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
        work.unlock();  // listeners run without the manifest lock
        Notify([&](EventListener& l) { l.OnCompactionCompleted(job); });
        work.lock();
    }
}

// Pauses automatic compactions and waits for the running ones, so a manual
// compaction sees (and changes) the levels alone.
// Pauses automatic compactions and waits for running ones to finish.
// While it is held, no automatic compaction can unblock a writer stopped on
// too many L0 tables, and that writer holds writer_mutex_. So code holding
// it must either not take writer_mutex_, or take writer_mutex_ first (then
// no writer can be stopped): IngestExternalFiles does the latter and passes
// serialize=false, since it may not take manual_mutex_ after writer_mutex_.
class DB::ManualCompactionGuard {
public:
    explicit ManualCompactionGuard(DB& db, bool serialize = true) : db_(db), work_(db) {
        if (serialize) manual_ = std::unique_lock(db.manual_mutex_);
        std::unique_lock work(db_.work_mutex_);
        ++db_.manual_compactions_;
        db_.work_cv_.wait(work, [&] { return db_.compactions_.empty(); });
    }
    ~ManualCompactionGuard() {
        {
            std::lock_guard work(db_.work_mutex_);
            --db_.manual_compactions_;
        }
        db_.ScheduleBackgroundWork();  // automatic compactions may resume
    }
    ManualCompactionGuard(const ManualCompactionGuard&) = delete;
    ManualCompactionGuard& operator=(const ManualCompactionGuard&) = delete;

private:
    DB& db_;
    ForegroundWork work_;  // destroyed after the pause is lifted
    std::unique_lock<std::mutex> manual_;
};

namespace {

// The deepest level an ingested table with user keys [smallest, largest]
// can go to: it holds the newest data for its range, so no level above it
// may hold any of the range. Level 0 if an L0 table overlaps it (it then
// becomes the newest L0 table, which lookups check first).
int PickIngestLevel(const Version& version, std::string_view smallest, std::string_view largest) {
    if (!version.Overlapping(0, smallest, largest).empty()) return 0;
    int level = 0;
    for (int l = 1; l < kNumLevels; ++l) {
        if (!version.Overlapping(l, smallest, largest).empty()) break;
        level = l;
    }
    return level;
}

}  // namespace

IngestInfo DB::IngestExternalFiles(const std::vector<std::filesystem::path>& files,
                                   const IngestExternalFileOptions& ingest_options) {
    IngestInfo info;
    if (files.empty()) return info;

    // 1. Check every input before touching the database.
    struct Input {
        std::filesystem::path path;
        std::shared_ptr<const sstable::Table> table;
        std::string smallest;
        std::string largest;
        uint64_t entries = 0;
        size_t position = 0;  // in `files`
    };
    sstable::Options read_options = options_.table_options;
    read_options.block_cache = nullptr;
    read_options.rate_limiter = nullptr;
    std::vector<Input> inputs;
    for (size_t i = 0; i < files.size(); ++i) {
        Input in;
        in.path = files[i];
        in.position = i;
        try {
            in.table = sstable::Table::Open(files[i], read_options);
        } catch (const sstable::CorruptionError& e) {
            throw std::invalid_argument("cannot ingest " + files[i].string() + ": " + e.what());
        }
        if (const auto& t = in.table->RangeTombstones(); t && !t->empty()) {
            throw std::invalid_argument("cannot ingest " + files[i].string() + ": it has range tombstones");
        }
        sstable::Table::Iterator it(in.table.get(), /*fill_cache=*/false);
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            const sstable::ParsedInternalKey k = sstable::ParseInternalKey(it.key());
            if (k.sequence != 0 || (k.type != ValueType::kTypeValue && k.type != ValueType::kTypeDeletion)) {
                throw std::invalid_argument("cannot ingest " + files[i].string() +
                                            ": not an SstFileWriter file (sequence numbers or entry types)");
            }
            if (in.entries == 0) in.smallest.assign(k.user_key);
            in.largest.assign(k.user_key);
            ++in.entries;
        }
        if (in.entries == 0) throw std::invalid_argument("cannot ingest " + files[i].string() + ": it is empty");
        inputs.push_back(std::move(in));
    }
    std::vector<size_t> order(inputs.size());
    for (size_t i = 0; i < order.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) { return inputs[a].smallest < inputs[b].smallest; });
    for (size_t i = 1; i < order.size(); ++i) {
        if (inputs[order[i - 1]].largest >= inputs[order[i]].smallest) {
            throw std::invalid_argument("cannot ingest overlapping files: " + inputs[order[i - 1]].path.string() +
                                        " and " + inputs[order[i]].path.string());
        }
    }

    // 2. Exclusive access: no compaction runs, no write commits, and the
    // memtables are empty (they are read before the tables, so they must
    // not hold older versions of the ingested keys).
    const auto start = std::chrono::steady_clock::now();
    std::lock_guard writer(writer_mutex_);
    ManualCompactionGuard manual(*this, /*serialize=*/false);
    ThrowIfWriteFailedLocked();
    SwitchMemTableLocked();
    {
        std::lock_guard flush(flush_mutex_);
        FlushImmutableMemTablesLocked();
    }
    SequenceNumber sequence = 0;
    {
        std::shared_lock lock(mutex_);
        sequence = last_sequence_ + 1;
    }
    if (sequence > kMaxSequenceNumber) throw std::overflow_error("sequence numbers exhausted");

    // 3. Copy each file in with the new sequence number, then commit them
    // together: one manifest edit adds every table and the sequence.
    std::vector<sstable::FileMetaData> written;
    bool committed = false;
    try {
        for (const Input& in : inputs) {
            sstable::TableFileWriter out(dir_, next_file_number_++, options_.table_options);
            sstable::Table::Iterator it(in.table.get(), /*fill_cache=*/false);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                const sstable::ParsedInternalKey k = sstable::ParseInternalKey(it.key());
                out.Add(sstable::EncodeInternalKey(k.user_key, sequence, k.type), it.value());
            }
            written.push_back(out.Finish());
        }
        FaultPoint("ingest:after_tables_written");

        std::lock_guard work(work_mutex_);
        VersionEdit edit;
        std::vector<FileRef> added;
        for (size_t i = 0; i < inputs.size(); ++i) {
            const int level = PickIngestLevel(*current_, inputs[i].smallest, inputs[i].largest);
            added.push_back(OpenTable(TableFileInfo::FromMeta(written[i], level)));
            edit.AddFile(added.back()->info);
        }
        (void)current_->Apply({}, added);  // check the level invariants before committing
        edit.last_sequence = sequence;
        edit.next_file_number = next_file_number_.load();
        LogAndApplyLocked(edit);
        committed = true;
        {
            std::unique_lock lock(mutex_);
            current_ = current_->Apply({}, added);
            last_sequence_ = sequence;
        }
        for (size_t i = 0; i < inputs.size(); ++i) {
            info.table_numbers.push_back(added[i]->info.number);
            info.levels.push_back(added[i]->info.level);
            info.entries += inputs[i].entries;
            info.bytes += added[i]->info.file_size;
        }
    } catch (...) {
        if (!committed && !simulated_crash_) {
            for (const auto& meta : written) {
                std::error_code ec;
                std::filesystem::remove(meta.path, ec);
            }
        }
        throw;
    }
    info.sequence = sequence;
    // Report in input order.
    {
        IngestInfo ordered = info;
        for (size_t i = 0; i < inputs.size(); ++i) {
            ordered.table_numbers[inputs[i].position] = info.table_numbers[i];
            ordered.levels[inputs[i].position] = info.levels[i];
        }
        info = std::move(ordered);
    }
    state_changed_.notify_all();
    Logf(log(), "Ingested %zu files: %llu entries, %s, sequence %llu, %lld ms", inputs.size(),
         static_cast<unsigned long long>(info.entries), FormatBytes(info.bytes).c_str(),
         static_cast<unsigned long long>(sequence),
         static_cast<long long>(
                 std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start)
                         .count()));
    Notify([&](EventListener& l) { l.OnExternalFilesIngested(info.table_numbers, sequence); });
    if (ingest_options.delete_input_files) {
        for (const Input& in : inputs) {
            std::error_code ec;
            std::filesystem::remove(in.path, ec);
        }
    }
    return info;
}

std::vector<uint64_t> DB::GetApproximateSizes(
        const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& ranges) const {
    std::shared_ptr<const Version> version;
    {
        std::shared_lock lock(mutex_);
        version = current_;
    }
    std::vector<uint64_t> out;
    out.reserve(ranges.size());
    for (const auto& [begin, end] : ranges) {
        uint64_t total = 0;
        if (begin && end && *begin >= *end) {
            out.push_back(0);
            continue;
        }
        for (const auto& level : version->levels) {
            for (const FileRef& f : level) {
                if (end && f->smallest_user_key() >= *end) continue;
                if (begin && f->EndsBefore(*begin)) continue;
                const bool starts_inside = !begin || f->smallest_user_key() >= *begin;
                const bool ends_inside = !end || f->largest_user_key() < *end;
                if (starts_inside && ends_inside) {
                    total += f->info.file_size;
                    continue;
                }
                const std::shared_ptr<const sstable::Table> table = f->table();
                const uint64_t from =
                        starts_inside ? 0
                                      : table->ApproximateOffsetOf(
                                                sstable::EncodeInternalKey(*begin, kMaxSequenceNumber, kValueTypeForSeek));
                const uint64_t to =
                        ends_inside ? f->info.file_size
                                    : table->ApproximateOffsetOf(
                                              sstable::EncodeInternalKey(*end, kMaxSequenceNumber, kValueTypeForSeek));
                if (to > from) total += to - from;
            }
        }
        out.push_back(total);
    }
    return out;
}

void DB::CompactLevel(int level) {
    if (level < 0 || level >= kNumLevels - 1) throw std::out_of_range("level");
    ManualCompactionGuard manual(*this);
    std::unique_lock work(work_mutex_);
    ThrowIfWriteFailedLocked();
    const auto& files = current_->levels[static_cast<size_t>(level)];
    if (files.empty()) {
        return;
    }
    RunCompactionLocked(work, SetupCompaction(*current_, level, files), /*manual=*/true);
}

void DB::CompactRange(std::optional<std::string_view> begin, std::optional<std::string_view> end) {
    // Switch and flush before pausing automatic compactions: the writer lock
    // may be held by a writer stopped on too many L0 tables, which only an
    // automatic compaction can unblock at that point.
    {
        std::lock_guard writer(writer_mutex_);
        ThrowIfWriteFailedLocked();
        SwitchMemTableLocked();
    }
    {
        ForegroundWork fg(*this);
        std::lock_guard flush(flush_mutex_);
        ThrowIfWriteFailedLocked();
        FlushImmutableMemTablesLocked();
    }
    ManualCompactionGuard manual(*this);
    std::unique_lock work(work_mutex_);
    ThrowIfWriteFailedLocked();

    // Push the range down one level at a time. Levels below the deepest
    // non-empty one have nothing to merge with, so the range stops there.
    // Level 0 always goes at least to level 1 (L0 tables overlap each other,
    // L1 tables don't).
    const uint64_t first_new_file = next_file_number_;
    const int max_level = std::max(1, current_->MaxLevelWithFiles());
    for (int level = 0; level < max_level; ++level) {
        std::vector<FileRef> inputs = current_->Overlapping(level, begin, end);
        if (inputs.empty()) {
            continue;
        }
        const Compaction c = SetupCompaction(*current_, level, std::move(inputs));
        RunCompactionLocked(work, c, /*manual=*/true);
    }

    // The deepest level has nothing below to merge into, so the loop above
    // never rewrites tables that were already there. Rewrite them in place
    // to drop what live snapshots no longer need. Tables this call just
    // wrote are already clean.
    std::vector<FileRef> bottom = current_->Overlapping(max_level, begin, end);
    const bool has_old = std::any_of(bottom.begin(), bottom.end(),
                                     [&](const FileRef& f) { return f->info.number < first_new_file; });
    if (has_old) {
        RunCompactionLocked(work, SetupInPlaceCompaction(max_level, std::move(bottom)), /*manual=*/true);
    }
}

uint64_t DB::ManifestFileNumber() const {
    std::shared_lock lock(mutex_);
    return manifest_number_;
}

// ---------------------------------------------------------------------------
// Properties and verification
// ---------------------------------------------------------------------------

namespace {


#if defined(__GNUC__) || defined(__clang__)
std::string Printf(const char* format, ...) __attribute__((format(printf, 1, 2)));
#endif
std::string Printf(const char* format, ...) {
    char buf[512];
    va_list args;
    va_start(args, format);
    const int n = std::vsnprintf(buf, sizeof(buf), format, args);
    va_end(args);
    return n < 0 ? std::string() : std::string(buf, std::min(static_cast<size_t>(n), sizeof(buf) - 1));
}

}  // namespace

std::optional<std::string> DB::GetProperty(std::string_view name) const {
    constexpr std::string_view kPrefix = "kv.";
    if (!name.starts_with(kPrefix)) return std::nullopt;
    const std::string_view what = name.substr(kPrefix.size());

    std::shared_ptr<const Version> version;
    size_t mem_usage = 0;
    size_t imm_count = 0;
    size_t imm_usage = 0;
    SequenceNumber last_sequence = 0;
    CompactionStats compaction;
    WriteStallStats stalls;
    WriteStats writes;
    {
        std::shared_lock lock(mutex_);
        version = current_;
        mem_usage = mem_->ApproximateMemoryUsage();
        imm_count = imm_.size();
        for (const auto& imm : imm_) imm_usage += imm.mem->ApproximateMemoryUsage();
        last_sequence = last_sequence_;
        compaction = stats_;
        stalls = stall_stats_;
        writes = write_stats_;
    }
    const sstable::BlockCacheStats cache = GetBlockCacheStats();

    constexpr std::string_view kFilesAtLevel = "num-files-at-level";
    if (what.starts_with(kFilesAtLevel)) {
        const auto level = ParseNumber(what.substr(kFilesAtLevel.size()));
        if (!level || *level >= static_cast<uint64_t>(kNumLevels)) return std::nullopt;
        return std::to_string(version->NumFiles(static_cast<int>(*level)));
    }
    if (what == "approximate-memory-usage") {
        return std::to_string(mem_usage + imm_usage + cache.usage);
    }
    if (what == "last-sequence") {
        return std::to_string(last_sequence);
    }
    if (what == "latency") {
        std::string out;
        static constexpr const char* kNames[] = {"get", "multiget", "write", "flush", "compaction"};
        for (size_t i = 0; i < kNumLatencyTypes; ++i) {
            out += Printf("%-10s %s\n", kNames[i], latency_[i].Snapshot().ToString().c_str());
        }
        return out;
    }
    if (what == "read-only") {
        return IsReadOnly() ? "1: " + ReadOnlyReason() : std::string("0");
    }

    auto levels = [&] {
        std::string out = "Level  Files        Size\n";
        for (int level = 0; level < kNumLevels; ++level) {
            if (level > 0 && level > version->MaxLevelWithFiles()) break;
            out += Printf("L%-5d %5zu %11s\n", level, version->NumFiles(level),
                          FormatBytes(version->LevelBytes(level)).c_str());
        }
        return out;
    };
    if (what == "levels") return levels();
    if (what == "sstables") {
        std::string out;
        for (int level = 0; level < kNumLevels; ++level) {
            if (version->NumFiles(level) == 0) continue;
            out += Printf("--- level %d ---\n", level);
            for (const FileRef& f : version->levels[static_cast<size_t>(level)]) {
                out += Printf("#%06llu %10s  entries %-8llu ['%s' .. '%s']\n",
                              static_cast<unsigned long long>(f->info.number), FormatBytes(f->info.file_size).c_str(),
                              static_cast<unsigned long long>(f->info.num_entries),
                              std::string(f->smallest_user_key()).c_str(), std::string(f->largest_user_key()).c_str());
            }
        }
        return out;
    }
    if (what == "stats") {
        const TableCacheStats tables = table_cache_->Stats();
        std::string out = "** kvstore stats **\n";
        out += levels();
        out += Printf("Memtables: active %s, %zu waiting to flush (%s)\n", FormatBytes(mem_usage).c_str(), imm_count,
                      FormatBytes(imm_usage).c_str());
        out += Printf("Last sequence: %llu, live snapshots: %zu\n", static_cast<unsigned long long>(last_sequence),
                      NumLiveSnapshots());
        out += Printf("Writes: %llu calls, %llu keys, %llu WAL records (%.2f writes/group), %llu WAL syncs, %s\n",
                      static_cast<unsigned long long>(writes.writes), static_cast<unsigned long long>(writes.updates),
                      static_cast<unsigned long long>(writes.groups),
                      writes.groups ? static_cast<double>(writes.writes) / static_cast<double>(writes.groups) : 0.0,
                      static_cast<unsigned long long>(writes.wal_syncs), FormatBytes(writes.wal_bytes).c_str());
        out += Printf("Stalls: %llu slowdowns, %llu stops, %.3f s total, %llu background errors\n",
                      static_cast<unsigned long long>(stalls.slowdowns), static_cast<unsigned long long>(stalls.stops),
                      static_cast<double>(stalls.stall_micros) / 1e6,
                      static_cast<unsigned long long>(stalls.background_errors));
        out += Printf("Compactions: %llu merges, %llu trivial moves, %llu failed; read %s, wrote %s, "
                      "dropped %llu entries\n",
                      static_cast<unsigned long long>(compaction.compactions),
                      static_cast<unsigned long long>(compaction.trivial_moves),
                      static_cast<unsigned long long>(compaction.failed), FormatBytes(compaction.bytes_read).c_str(),
                      FormatBytes(compaction.bytes_written).c_str(),
                      static_cast<unsigned long long>(compaction.entries_dropped));
        if (options_.rate_limiter) {
            const auto rl = options_.rate_limiter->GetStats();
            out += Printf("Rate limiter: %s/s, %s charged, %llu of %llu requests waited (%.3f s)\n",
                          FormatBytes(options_.rate_limiter->GetBytesPerSecond()).c_str(),
                          FormatBytes(rl.bytes).c_str(), static_cast<unsigned long long>(rl.waits),
                          static_cast<unsigned long long>(rl.requests),
                          std::chrono::duration<double>(rl.wait_time).count());
        }
        const uint64_t lookups = cache.hits + cache.misses;
        out += Printf("Block cache: %s / %s, hit rate %.1f%% (%llu hits, %llu misses), %llu evictions\n",
                      FormatBytes(cache.usage).c_str(), FormatBytes(cache.capacity).c_str(),
                      lookups ? 100.0 * static_cast<double>(cache.hits) / static_cast<double>(lookups) : 0.0,
                      static_cast<unsigned long long>(cache.hits), static_cast<unsigned long long>(cache.misses),
                      static_cast<unsigned long long>(cache.evictions));
        out += Printf("Table cache: %zu / %zu open, %llu hits, %llu opens, %llu evictions\n", tables.open_tables,
                      tables.capacity, static_cast<unsigned long long>(tables.hits),
                      static_cast<unsigned long long>(tables.opens), static_cast<unsigned long long>(tables.evictions));
        out += "Latency:\n" + *GetProperty("kv.latency");
        out += IsReadOnly() ? "State: READ-ONLY (" + ReadOnlyReason() + ")\n" : std::string("State: writable\n");
        return out;
    }
    return std::nullopt;
}

void DB::VerifyChecksums() const {
    std::shared_ptr<const Version> version;
    {
        std::shared_lock lock(mutex_);
        version = current_;
    }
    for (const auto& level : version->levels) {
        for (const FileRef& f : level) {
            f->table()->VerifyChecksums();
        }
    }
}
