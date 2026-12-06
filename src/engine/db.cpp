#include "engine/db.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <mutex>
#include <system_error>
#include <utility>

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace {

constexpr std::string_view kLockFileName = "LOCK";
constexpr std::string_view kLogSuffix = ".log";

void SyncDirectory(const std::filesystem::path& dir) {
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to open directory: " + dir.string());
    }
    const int rc = ::fsync(fd);
    const int err = errno;
    ::close(fd);
    if (rc < 0) {
        throw std::system_error(err, std::generic_category(), "Failed to fsync directory: " + dir.string());
    }
}

enum class FileType { kLog, kTable, kTableTemp, kManifest, kCurrent, kCurrentTemp, kLock };

struct ParsedFileName {
    FileType type;
    uint64_t number{0};
};

std::optional<uint64_t> ParseNumber(std::string_view digits) {
    if (digits.empty()) {
        return std::nullopt;
    }
    uint64_t number = 0;
    auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), number);
    if (ec != std::errc{} || ptr != digits.data() + digits.size()) {
        return std::nullopt;
    }
    return number;
}

// Recognizes the files the DB owns. Anything else in the directory is left
// alone.
std::optional<ParsedFileName> ParseFileName(std::string_view name) {
    if (name == kLockFileName) return ParsedFileName{FileType::kLock};
    if (name == manifest::kCurrentFileName) return ParsedFileName{FileType::kCurrent};
    if (name == "CURRENT.tmp") return ParsedFileName{FileType::kCurrentTemp};
    if (auto n = manifest::ParseManifestName(name)) return ParsedFileName{FileType::kManifest, *n};
    auto with_suffix = [&](std::string_view suffix, FileType type) -> std::optional<ParsedFileName> {
        if (!name.ends_with(suffix)) return std::nullopt;
        if (auto n = ParseNumber(name.substr(0, name.size() - suffix.size()))) {
            return ParsedFileName{type, *n};
        }
        return std::nullopt;
    };
    if (auto f = with_suffix(kLogSuffix, FileType::kLog)) return f;
    if (auto f = with_suffix(".sst", FileType::kTable)) return f;
    if (auto f = with_suffix(".sst.tmp", FileType::kTableTemp)) return f;
    return std::nullopt;
}

std::vector<std::pair<ParsedFileName, std::filesystem::path>> ListDbFiles(const std::filesystem::path& dir) {
    std::vector<std::pair<ParsedFileName, std::filesystem::path>> out;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        if (auto parsed = ParseFileName(entry.path().filename().string())) {
            out.emplace_back(*parsed, entry.path());
        }
    }
    return out;
}

// Result of a lookup in one memtable or table: nullopt = not there, keep
// looking in older data; otherwise the final answer (nullopt inside = deleted).
template <typename R>
std::optional<std::optional<std::string>> Resolve(R&& r) {
    if (!r.found) {
        return std::nullopt;
    }
    if (r.is_deleted) {
        return std::optional<std::string>{};
    }
    return std::optional<std::string>{std::move(r.value)};
}

// Reject oversized records before touching the WAL, so a bad argument is
// never mistaken for a WAL failure.
void CheckSizes(std::string_view key, std::string_view value) {
    constexpr size_t kMaxData = wal::kMaxPayloadSize - wal::kMinPayloadSize;
    if (key.size() > kMaxData || value.size() > kMaxData - key.size()) {
        throw std::invalid_argument("key + value exceed the maximum WAL record size");
    }
}

}  // namespace

std::filesystem::path DB::LogFileName(const std::filesystem::path& dir, uint64_t number) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%06llu.log", static_cast<unsigned long long>(number));
    return dir / buf;
}

DB::DB(Options options, std::filesystem::path dir)
        : options_(options), dir_(std::move(dir)) {}

DB::~DB() {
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
    if (lock_fd_ >= 0) {
        ::flock(lock_fd_, LOCK_UN);
        ::close(lock_fd_);
    }
}

std::unique_ptr<DB> DB::Open(const Options& options, const std::filesystem::path& dir) {
    if (options.write_buffer_size == 0) {
        throw std::invalid_argument("write_buffer_size must be > 0");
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
    db->Recover();
    return db;
}

void DB::LockDirectory() {
    const auto path = dir_ / kLockFileName;
    lock_fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lock_fd_ < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to open lock file: " + path.string());
    }
    if (::flock(lock_fd_, LOCK_EX | LOCK_NB) < 0) {
        const int err = errno;
        ::close(lock_fd_);
        lock_fd_ = -1;
        throw std::system_error(err, std::generic_category(),
                                "Database is already open by another process or DB instance: " + dir_.string());
    }
}

void DB::FaultPoint(std::string_view point) const {
    if (options_.fault_injection_hook) {
        options_.fault_injection_hook(point);
    }
}

std::shared_ptr<const sstable::Table> DB::OpenTable(const TableFileInfo& info) const {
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
    return sstable::Table::Open(path, options_.table_options);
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
    std::vector<LiveTable> tables;
    for (const auto& [number, info] : version_.files) {
        tables.push_back(LiveTable{info, OpenTable(info)});
        last_sequence = std::max(last_sequence, info.max_sequence);
    }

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
        if (!newest && result.stop_status != WalReadStatus::kEof) {
            throw WalCorruptionError("WAL " + path.string() + " ends early at offset " +
                                         std::to_string(result.valid_bytes) + ": " + result.error,
                                     result.valid_bytes);
        }
        last_sequence = std::max(last_sequence, result.max_sequence);

        if (auto meta = sstable::FlushMemTable(mem, dir_, next_file_number_++, options_.table_options)) {
            const TableFileInfo info = TableFileInfo::FromMeta(*meta);
            tables.push_back(LiveTable{info, OpenTable(info)});
            VersionEdit add;
            add.AddFile(info);
            next.Apply(add);
        }
        FaultPoint("recover:after_log_flushed");
    }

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
        std::sort(tables.begin(), tables.end(),
                  [](const LiveTable& a, const LiveTable& b) { return a.info.number > b.info.number; });
        tables_ = std::move(tables);
        log_number_ = new_log;
        last_sequence_ = last_sequence;
    }

    // Step 5.
    FaultPoint("recover:before_delete_obsolete");
    DeleteObsoleteFiles();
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
        write_failed_ = true;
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

void DB::ThrowIfWriteFailedLocked() const {
    if (write_failed_) {
        throw DbWriteError("database is read-only after an earlier WAL or manifest write failure");
    }
}

void DB::SwitchMemTableLocked() {
    if (mem_.Empty()) {
        return;
    }
    // Open the new log first: if that fails, nothing has changed.
    const uint64_t new_number = next_file_number_++;
    WalWriter writer(LogFileName(dir_, new_number));
    SyncDirectory(dir_);  // make the new file's directory entry durable
    if (wal_) {
        wal_->Sync();
    }

    auto frozen = std::make_shared<MemTable>();
    {
        std::unique_lock lock(mutex_);
        *frozen = std::move(mem_);
        mem_ = MemTable();
        imm_.push_back(ImmutableMemTable{std::move(frozen), log_number_});
        log_number_ = new_number;
    }
    wal_.emplace(std::move(writer));
}

// Flushes immutable memtables oldest first. Per memtable:
//   1. write the table (tmp file + fsync + rename + dir fsync)
//   2. append {add table, log_number = WAL of the next memtable} to the
//      manifest and fsync it                         <- commit point
//   3. publish the table to readers, drop the memtable
//   4. delete the memtable's WAL
// A crash before 2 leaves an orphan table (deleted on Open) and the WAL
// still replays; a crash after 2 leaves an obsolete WAL (deleted on Open).
void DB::FlushImmutableMemTablesLocked() {
    while (!imm_.empty()) {
        const ImmutableMemTable& imm = imm_.front();

        // Step 1. Readers keep using the memtable concurrently; it is
        // immutable, so iterating it here without mutex_ is safe.
        const uint64_t number = next_file_number_++;
        const auto meta = sstable::FlushMemTable(*imm.mem, dir_, number, options_.table_options);
        FaultPoint("flush:after_table_written");

        std::optional<LiveTable> table;
        VersionEdit edit;
        if (meta) {
            table.emplace(LiveTable{TableFileInfo::FromMeta(*meta), nullptr});
            table->table = OpenTable(table->info);
            edit.AddFile(table->info);
        }
        edit.log_number = imm_.size() > 1 ? imm_[1].log_number : log_number_;
        edit.next_file_number = next_file_number_;
        edit.last_sequence = last_sequence_;

        // Step 2.
        LogAndApplyLocked(edit);

        // Step 3. From here on the manifest says the table is live, so the
        // in-memory state must follow even if a test hook "crashes".
        const uint64_t obsolete_log = imm.log_number;
        {
            std::unique_lock lock(mutex_);
            if (table) {
                tables_.insert(tables_.begin(), std::move(*table));
            }
            imm_.pop_front();
        }

        // Step 4.
        FaultPoint("flush:before_log_delete");
        std::error_code ec;
        std::filesystem::remove(LogFileName(dir_, obsolete_log), ec);
    }
}

void DB::SwitchMemTable() {
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    SwitchMemTableLocked();
}

void DB::Flush() {
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    SwitchMemTableLocked();
    FlushImmutableMemTablesLocked();
}

void DB::Write(const WriteOptions& options, ValueType type, std::string_view key, std::string_view value) {
    CheckSizes(key, value);

    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();

    if (mem_.ApproximateMemoryUsage() >= options_.write_buffer_size) {
        SwitchMemTableLocked();
        // Synchronous flush. If it fails (e.g. disk full) the write is not
        // applied; the memtables stay in memory with their WALs and the
        // flush is retried on the next switch.
        FlushImmutableMemTablesLocked();
    }

    const SequenceNumber seq = last_sequence_ + 1;
    try {
        wal_->AddRecord(seq, type, key, value);
        if (options.sync) {
            wal_->Sync();
        }
    } catch (...) {
        // The log may now end in a partial record; appending after it would
        // make later records unrecoverable. Stop accepting writes.
        write_failed_ = true;
        throw;
    }

    std::unique_lock lock(mutex_);
    mem_.Add(seq, type, key, value);
    last_sequence_ = seq;
}

void DB::Put(const WriteOptions& options, std::string_view key, std::string_view value) {
    Write(options, ValueType::kTypeValue, key, value);
}

void DB::Delete(const WriteOptions& options, std::string_view key) {
    Write(options, ValueType::kTypeDeletion, key, {});
}

std::optional<std::string> DB::Get(const ReadOptions& options, std::string_view key) const {
    std::shared_lock lock(mutex_);
    const SequenceNumber snapshot = options.snapshot.value_or(last_sequence_);

    if (auto r = Resolve(mem_.Get(key, snapshot))) {
        return std::move(*r);
    }
    for (auto it = imm_.rbegin(); it != imm_.rend(); ++it) {
        if (auto r = Resolve(it->mem->Get(key, snapshot))) {
            return std::move(*r);
        }
    }
    // Level-0 tables may overlap, so every table whose key range covers
    // `key` is a candidate, newest first.
    for (const LiveTable& t : tables_) {
        if (key < t.info.smallest.user_key() || key > t.info.largest.user_key()) {
            continue;
        }
        if (auto r = Resolve(t.table->Get(key, snapshot))) {
            return std::move(*r);
        }
    }
    return std::nullopt;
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
    return mem_.ApproximateMemoryUsage();
}

uint64_t DB::CurrentLogNumber() const {
    std::shared_lock lock(mutex_);
    return log_number_;
}

size_t DB::NumTableFiles() const {
    std::shared_lock lock(mutex_);
    return tables_.size();
}

std::vector<uint64_t> DB::TableFileNumbers() const {
    std::shared_lock lock(mutex_);
    std::vector<uint64_t> out;
    out.reserve(tables_.size());
    for (const auto& t : tables_) out.push_back(t.info.number);
    return out;
}

uint64_t DB::ManifestFileNumber() const {
    std::shared_lock lock(mutex_);
    return manifest_number_;
}
