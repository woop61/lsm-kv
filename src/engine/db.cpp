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

// Parses "000123.log" -> 123.
std::optional<uint64_t> ParseLogNumber(const std::string& name) {
    if (name.size() <= kLogSuffix.size() || !name.ends_with(kLogSuffix)) {
        return std::nullopt;
    }
    const char* first = name.data();
    const char* last = name.data() + name.size() - kLogSuffix.size();
    uint64_t number = 0;
    auto [ptr, ec] = std::from_chars(first, last, number);
    if (ec != std::errc{} || ptr != last) {
        return std::nullopt;
    }
    return number;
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
    if (wal_ && !write_failed_) {
        try {
            wal_->Sync();
        } catch (...) {
            // Destructors must not throw; unsynced data is at the same risk
            // as with sync=false writes.
        }
    }
    wal_.reset();
    if (lock_fd_ >= 0) {
        ::flock(lock_fd_, LOCK_UN);
        ::close(lock_fd_);
    }
}

std::unique_ptr<DB> DB::Open(const Options& options, const std::filesystem::path& dir) {
    if (options.write_buffer_size == 0) {
        throw std::invalid_argument("write_buffer_size must be > 0");
    }

    const bool existed = std::filesystem::exists(dir / kLockFileName);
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

void DB::Recover() {
    std::vector<uint64_t> logs;
    for (const auto& entry : std::filesystem::directory_iterator(dir_)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        if (auto number = ParseLogNumber(entry.path().filename().string())) {
            logs.push_back(*number);
        }
    }
    std::sort(logs.begin(), logs.end());

    for (size_t i = 0; i < logs.size(); ++i) {
        const uint64_t number = logs[i];
        const auto path = LogFileName(dir_, number);
        const bool newest = (i + 1 == logs.size());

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
        last_sequence_ = std::max(last_sequence_, result.max_sequence);

        if (mem.Empty()) {
            std::filesystem::remove(path);
        } else {
            imm_.push_back(ImmutableMemTable{std::move(mem), number});
        }
        log_number_ = std::max(log_number_, number);
    }

    std::unique_lock lock(mutex_);
    NewLogFileLocked();
}

void DB::NewLogFileLocked() {
    const uint64_t new_number = log_number_ + 1;
    WalWriter writer(LogFileName(dir_, new_number));
    SyncDirectory(dir_);  // make the new file's directory entry durable
    if (wal_) {
        wal_->Sync();
    }
    wal_.emplace(std::move(writer));
    log_number_ = new_number;
}

void DB::SwitchMemTableLocked() {
    if (mem_.Empty()) {
        return;
    }
    // Open the new log first: if that fails, nothing has changed.
    const uint64_t frozen_log = log_number_;
    NewLogFileLocked();
    imm_.push_back(ImmutableMemTable{std::move(mem_), frozen_log});
    mem_ = MemTable();
}

void DB::SwitchMemTable() {
    std::unique_lock lock(mutex_);
    if (write_failed_) {
        throw DbWriteError("database is read-only after an earlier WAL write failure");
    }
    SwitchMemTableLocked();
}

void DB::Write(const WriteOptions& options, ValueType type, std::string_view key, std::string_view value) {
    CheckSizes(key, value);

    std::unique_lock lock(mutex_);
    if (write_failed_) {
        throw DbWriteError("database is read-only after an earlier WAL write failure");
    }

    if (mem_.ApproximateMemoryUsage() >= options_.write_buffer_size) {
        SwitchMemTableLocked();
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

    auto resolve = [](MemTable::GetResult&& r) -> std::optional<std::optional<std::string>> {
        if (!r.found) {
            return std::nullopt;  // keep looking in older tables
        }
        if (r.is_deleted) {
            return std::optional<std::string>{};
        }
        return std::optional<std::string>{std::move(r.value)};
    };

    if (auto r = resolve(mem_.Get(key, snapshot))) {
        return std::move(*r);
    }
    for (auto it = imm_.rbegin(); it != imm_.rend(); ++it) {
        if (auto r = resolve(it->mem.Get(key, snapshot))) {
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
