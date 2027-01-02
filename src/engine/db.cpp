#include "engine/db.hpp"
#include "engine/options_file.hpp"
#include "engine/db_files.hpp"
#include "engine/file_util.hpp"
#include "engine/posix_io.hpp"
#include "table/compression.hpp"

#include <algorithm>
#include <sstream>
#include <fstream>
#include <set>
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
        options.table_options.block_cache = std::make_shared<sstable::BlockCache>(
                options.block_cache_size, options.block_cache_high_priority_ratio,
                options.secondary_cache_size > 0
                        ? std::make_shared<sstable::CompressedSecondaryCache>(options.secondary_cache_size,
                                                                              options.secondary_cache_compression)
                        : nullptr);
    }
    if (!options.table_options.prefix_extractor) {
        options.table_options.prefix_extractor = options.prefix_extractor;
    }
    if (options.comparator == nullptr) options.comparator = sstable::BytewiseComparator();
    options.table_options.comparator = options.comparator;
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
    m.max_subcompactions = o.max_subcompactions;
    m.compaction = o.compaction;
    m.blob = o.blob;
    return m;
}

void Require(bool ok, const char* what) {
    if (!ok) throw std::invalid_argument(what);
}

void ValidateColumnFamily(const MutableColumnFamilyOptions& m) {
    Require(m.write_buffer_size > 0, "write_buffer_size must be > 0");
    Require(m.compaction.level0_file_num_compaction_trigger >= 1, "level0_file_num_compaction_trigger must be >= 1");
    Require(m.compaction.max_bytes_for_level_base > 0, "max_bytes_for_level_base must be > 0");
    Require(m.compaction.level_size_multiplier >= 1, "level_size_multiplier must be >= 1");
    Require(m.compaction.target_file_size > 0, "target_file_size must be > 0");
    for (sstable::CompressionType codec : m.compaction.compression_per_level) {
        Require(sstable::CompressionSupported(codec), "compression_per_level names a codec this build lacks");
    }
    Require(!m.compaction.bottommost_compression || sstable::CompressionSupported(*m.compaction.bottommost_compression),
            "bottommost_compression names a codec this build lacks");
    const UniversalCompactionOptions& u = m.compaction.universal;
    Require(u.size_ratio >= 0, "universal size_ratio must be >= 0");
    Require(u.min_merge_width >= 2 && u.max_merge_width >= u.min_merge_width,
            "universal merge widths must satisfy 2 <= min_merge_width <= max_merge_width");
    Require(u.max_size_amplification_percent >= 0, "universal max_size_amplification_percent must be >= 0");
    Require(m.compaction.fifo.max_table_files_size > 0, "fifo max_table_files_size must be > 0");
    Require(m.compaction.max_concurrent_compactions >= 0, "max_concurrent_compactions must be >= 0");
    Require(m.blob.blob_file_size > 0, "blob_file_size must be > 0");
    Require(m.blob.gc_age_cutoff >= 0 && m.blob.gc_age_cutoff <= 1, "blob gc_age_cutoff must be in [0, 1]");
    Require(m.blob.gc_force_threshold >= 0 && m.blob.gc_force_threshold <= 1,
            "blob gc_force_threshold must be in [0, 1]");
    Require(sstable::CompressionSupported(m.blob.compression), "blob compression is not available in this build");
}

const char* StyleName(CompactionStyle style) {
    switch (style) {
        case CompactionStyle::kLevel:
            return "level";
        case CompactionStyle::kUniversal:
            return "universal";
        case CompactionStyle::kFifo:
            return "fifo";
    }
    return "?";
}

size_t StallCount(const Version& version, const MutableColumnFamilyOptions& cm) {
    return WriteStallCount(version, cm.compaction, !cm.disable_auto_compactions);
}

MutableColumnFamilyOptions ColumnFamilyPart(const MutableOptions& m) {
    return MutableColumnFamilyOptions{m.write_buffer_size, m.disable_auto_compactions, m.compaction, m.blob};
}

MutableColumnFamilyOptions ColumnFamilyPart(const ColumnFamilyOptions& o) {
    return MutableColumnFamilyOptions{o.write_buffer_size, o.disable_auto_compactions, o.compaction, o.blob};
}

void ValidateMutable(const MutableOptions& m) {
    ValidateColumnFamily(ColumnFamilyPart(m));
    Require(m.max_immutable_memtables >= 1, "max_immutable_memtables must be >= 1");
    Require(m.max_background_compactions >= 1, "max_background_compactions must be >= 1");
    Require(m.max_background_compactions <= 64, "max_background_compactions must be <= 64");
    Require(m.max_subcompactions >= 1 && m.max_subcompactions <= 64, "max_subcompactions must be in [1, 64]");
    Require(m.level0_slowdown_writes_trigger >= 1 && m.level0_stop_writes_trigger >= 1,
            "level-0 write triggers must be >= 1");
}

void ValidateColumnFamilyName(const std::string& name) {
    Require(!name.empty(), "column family name must not be empty");
    Require(name.size() <= 255, "column family name too long");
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

bool DB::CountsDeletions(const ColumnFamilyData& cfd) const {
    std::lock_guard lock(mutable_mutex_);
    return cfd.mutable_options.compaction.deletion_trigger_ratio > 0;
}

MutableColumnFamilyOptions DB::GetColumnFamilyOptions(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData* cfd = Cfd(column_family);
    std::lock_guard lock(mutable_mutex_);
    return cfd->mutable_options;
}

void DB::SetColumnFamilyOptions(ColumnFamilyHandle* column_family, const MutableColumnFamilyOptions& options) {
    ValidateColumnFamily(options);
    ColumnFamilyData* cfd = Cfd(column_family);
    {
        std::lock_guard lock(mutable_mutex_);
        if (options.compaction.full_history_ts_low < cfd->mutable_options.compaction.full_history_ts_low) {
            throw std::invalid_argument("full_history_ts_low can't decrease: older history may be gone");
        }
        cfd->mutable_options = options;
        if (cfd == default_cf_) {
            mutable_.write_buffer_size = options.write_buffer_size;
            mutable_.disable_auto_compactions = options.disable_auto_compactions;
            mutable_.compaction = options.compaction;
            mutable_.blob = options.blob;
        }
    }
    Logf(log(), "SetColumnFamilyOptions(%s): write_buffer_size=%zu disable_auto_compactions=%d style=%s",
         cfd->name.c_str(), options.write_buffer_size, options.disable_auto_compactions ? 1 : 0,
         StyleName(options.compaction.style));
    {
        std::unique_lock lock(mutex_);  // writers stalled on the old limits re-check
    }
    state_changed_.notify_all();
    ScheduleBackgroundWork();
    WriteOptionsFile();
}

void DB::SetOptions(const MutableOptions& options) {
    ValidateMutable(options);
    {
        std::lock_guard lock(mutable_mutex_);
        if (options.compaction.full_history_ts_low < default_cf_->mutable_options.compaction.full_history_ts_low) {
            throw std::invalid_argument("full_history_ts_low can't decrease: older history may be gone");
        }
        mutable_ = options;
        default_cf_->mutable_options = ColumnFamilyPart(options);
        // More compaction slots need more threads (one stays for flushes).
        if (options_.use_background_thread && !bg_threads_.empty()) {
            while (bg_threads_.size() < static_cast<size_t>(1 + options.max_background_compactions)) {
                bg_threads_.emplace_back([this] { BackgroundLoop(/*periodic=*/false); });
            }
        }
    }
    Logf(log(),
         "SetOptions: write_buffer_size=%zu max_immutable_memtables=%zu l0_slowdown=%d l0_stop=%d "
         "disable_auto_compactions=%d max_background_compactions=%d max_subcompactions=%d l0_trigger=%d "
         "level_base=%llu multiplier=%d target_file_size=%llu dynamic_level_bytes=%d periodic_compaction=%llus",
         options.write_buffer_size, options.max_immutable_memtables, options.level0_slowdown_writes_trigger,
         options.level0_stop_writes_trigger, options.disable_auto_compactions ? 1 : 0,
         options.max_background_compactions, options.max_subcompactions,
         options.compaction.level0_file_num_compaction_trigger,
         static_cast<unsigned long long>(options.compaction.max_bytes_for_level_base),
         options.compaction.level_size_multiplier,
         static_cast<unsigned long long>(options.compaction.target_file_size),
         options.compaction.level_compaction_dynamic_level_bytes ? 1 : 0,
         static_cast<unsigned long long>(options.compaction.periodic_compaction_seconds));
    {
        std::unique_lock lock(mutex_);  // writers stalled on the old limits re-check
    }
    state_changed_.notify_all();
    ScheduleBackgroundWork();  // new budgets may call for compactions
    WriteOptionsFile();
}

void DB::WriteOptionsFile() noexcept {
    if (mode_ != OpenMode::kReadWrite) return;
    try {
        Options db = options_;
        std::vector<ColumnFamilyDescriptor> families;
        std::vector<CfdRef> others;
        {
            std::shared_lock cfs(mutex_);
            for (const auto& [id, cfd] : cfs_) {
                if (cfd.get() != default_cf_) others.push_back(cfd);
            }
        }
        {
            std::lock_guard lock(mutable_mutex_);  // a leaf: nothing else is taken under it
            db.write_buffer_size = mutable_.write_buffer_size;
            db.max_immutable_memtables = mutable_.max_immutable_memtables;
            db.level0_slowdown_writes_trigger = mutable_.level0_slowdown_writes_trigger;
            db.level0_stop_writes_trigger = mutable_.level0_stop_writes_trigger;
            db.disable_auto_compactions = mutable_.disable_auto_compactions;
            db.max_background_compactions = mutable_.max_background_compactions;
            db.max_subcompactions = mutable_.max_subcompactions;
            db.compaction = mutable_.compaction;
            db.blob = mutable_.blob;
            for (const CfdRef& cfd : others) {
                ColumnFamilyOptions o = cfd->options;
                o.write_buffer_size = cfd->mutable_options.write_buffer_size;
                o.disable_auto_compactions = cfd->mutable_options.disable_auto_compactions;
                o.compaction = cfd->mutable_options.compaction;
                o.blob = cfd->mutable_options.blob;
                families.push_back({cfd->name, std::move(o)});
            }
        }
        const std::string text = options_file::Serialize(db, families);
        std::lock_guard lock(options_file_mutex_);
        const uint64_t number = next_file_number_++;
        char name[32];
        std::snprintf(name, sizeof(name), "OPTIONS-%06llu", static_cast<unsigned long long>(number));
        const auto path = dir_ / name;
        auto tmp = path;
        tmp += ".tmp";
        {
            std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
            out << text;
            out.close();
            if (!out) throw std::runtime_error("cannot write " + tmp.string());
        }
        std::filesystem::rename(tmp, path);
        std::vector<std::filesystem::path> older;
        std::error_code ec;
        for (const auto& entry : std::filesystem::directory_iterator(dir_, ec)) {
            const std::string file = entry.path().filename().string();
            if (file.starts_with("OPTIONS-") && entry.path() != path) older.push_back(entry.path());
        }
        for (const auto& old : older) std::filesystem::remove(old, ec);
    } catch (const std::exception& e) {
        Logf(log(), "Could not write the options file: %s", e.what());
    }
}

LoadedOptions DB::LoadLatestOptions(const std::filesystem::path& dir) {
    std::filesystem::path newest;
    uint64_t newest_number = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        const std::string file = entry.path().filename().string();
        if (!file.starts_with("OPTIONS-") || file.ends_with(".tmp")) continue;
        uint64_t number = 0;
        const auto [p, ec] = std::from_chars(file.data() + 8, file.data() + file.size(), number);
        if (ec != std::errc() || p != file.data() + file.size()) continue;
        if (newest.empty() || number > newest_number) {
            newest = entry.path();
            newest_number = number;
        }
    }
    if (newest.empty()) throw std::runtime_error("no OPTIONS file in " + dir.string());
    std::ifstream in(newest, std::ios::binary);
    std::stringstream text;
    text << in.rdbuf();
    if (!in && !in.eof()) throw std::runtime_error("cannot read " + newest.string());
    LoadedOptions loaded = options_file::Parse(text.str());
    loaded.file = newest;
    return loaded;
}


DB::~DB() {
    alive_.reset();  // iterators can no longer refresh
    StopAutoResume();  // before anything it may use goes
    StopBackgroundThread();
    if (wbm_) wbm_->Unregister(this);
    if (sfm_) sfm_->Unregister(this);
    *blob_may_delete_ = false;  // the versions are torn down, not the data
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
    return Open(options, dir, {});
}

std::vector<std::string> DB::ListColumnFamilies(const std::filesystem::path& dir) {
    const std::optional<std::string> current = manifest::ReadCurrentFile(dir);
    if (!current) throw std::runtime_error("no database in " + dir.string());
    const manifest::ReadResult read = manifest::ReadManifest(dir / *current);
    std::vector<std::string> names{std::string(kDefaultColumnFamilyName)};
    for (const auto& [id, cf] : read.state.column_families) names.push_back(cf.name);
    return names;
}

namespace {
void ValidateOpen(const Options& options, const std::vector<ColumnFamilyDescriptor>& column_families) {
    ValidateMutable(MutablePart(options));
    int previous = 0;
    for (const DbPath& p : options.db_paths) {
        Require(!p.path.empty(), "db_paths entries need a path");
        Require(p.from_level > previous && p.from_level < VersionEdit::kNumLevels,
                "db_paths from_level must increase and lie in [1, kNumLevels - 1]");
        previous = p.from_level;
    }
    std::set<std::string> names;
    for (const auto& d : column_families) {
        ValidateColumnFamilyName(d.name);
        ValidateColumnFamily(ColumnFamilyPart(d.options));
        if (!names.insert(d.name).second) {
            throw std::invalid_argument("column family '" + d.name + "' described twice");
        }
    }
    if (options.max_open_files <= 0) {
        throw std::invalid_argument("max_open_files must be > 0");
    }
    if (options.comparator != nullptr && !options.comparator->IsBytewise() &&
        (options.prefix_extractor || options.table_options.prefix_extractor)) {
        // Keys sharing a prefix are one run only in the bytewise order.
        throw std::invalid_argument("prefix_extractor needs the bytewise comparator");
    }
    if (!sstable::CompressionSupported(options.table_options.compression)) {
        throw std::invalid_argument(std::string("compression '") +
                                    sstable::CompressionName(options.table_options.compression) +
                                    "' is not available in this build");
    }
    if (!sstable::CompressionSupported(options.wal_compression)) {
        throw std::invalid_argument(std::string("wal_compression '") +
                                    sstable::CompressionName(options.wal_compression) +
                                    "' is not available in this build");
    }
}
}  // namespace

std::unique_ptr<DB> DB::Open(const Options& options, const std::filesystem::path& dir,
                             const std::vector<ColumnFamilyDescriptor>& column_families) {
    ValidateOpen(options, column_families);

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
    for (const DbPath& p : options.db_paths) std::filesystem::create_directories(p.path);

    std::unique_ptr<DB> db(new DB(options, dir));
    db->descriptors_ = column_families;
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
    *db->blob_may_delete_ = true;  // from now on, unreferenced blob files go
    db->WriteOptionsFile();
    db->StartBackgroundThread();
    return db;
}

// ---------------------------------------------------------------------------
// Read-only and secondary instances
// ---------------------------------------------------------------------------

std::unique_ptr<DB> DB::OpenForReadOnly(const Options& options, const std::filesystem::path& dir,
                                        const std::vector<ColumnFamilyDescriptor>& column_families) {
    return OpenWithoutWriting(options, dir, column_families, OpenMode::kReadOnly);
}

std::unique_ptr<DB> DB::OpenAsSecondary(const Options& options, const std::filesystem::path& primary_dir,
                                        const std::vector<ColumnFamilyDescriptor>& column_families) {
    return OpenWithoutWriting(options, primary_dir, column_families, OpenMode::kSecondary);
}

namespace {
// A secondary's open or catch-up races the primary (files deleted, the
// oldest needed WAL moving on); each attempt is short, so a busy primary
// gets many.
constexpr int kSecondaryAttempts = 100;
}  // namespace

// What one pass over the manifest and WALs found (LoadState), ready to be
// installed (InstallState).
struct DB::LoadedState {
    manifest::VersionState state;
    std::map<uint32_t, std::shared_ptr<Version>> versions;
    std::map<uint32_t, std::shared_ptr<MemTable>> mems;
    std::map<uint64_t, FileRef> tables;  // by number
    SequenceNumber last_sequence = 0;
    std::string manifest_name;
    size_t wals = 0;
    uint64_t wal_records = 0;
};

std::unique_ptr<DB> DB::OpenWithoutWriting(const Options& options, const std::filesystem::path& dir,
                                           const std::vector<ColumnFamilyDescriptor>& column_families,
                                           OpenMode mode) {
    ValidateOpen(options, column_families);
    if (!manifest::ReadCurrentFile(dir)) {
        throw std::runtime_error("no database in " + dir.string());
    }
    std::unique_ptr<DB> db(new DB(options, dir));
    db->mode_ = mode;
    db->descriptors_ = column_families;
    // Never touch the primary's LOG.
    db->logger_ = options.info_log ? options.info_log : std::make_shared<NullLogger>();
    const char* what = mode == OpenMode::kReadOnly ? "read-only" : "secondary";
    Logf(db->log(), "Opening %s as a %s instance", dir.string().c_str(), what);

    std::lock_guard catch_up(db->catch_up_mutex_);
    LoadedState state;
    for (int attempt = 0;; ++attempt) {
        try {
            state = db->LoadState({});
            break;
        } catch (const std::exception& e) {
            // A secondary may race the primary deleting a file; a read-only
            // instance of a database nobody changes has nothing to retry.
            if (mode == OpenMode::kReadOnly || attempt >= kSecondaryAttempts) throw;
            Logf(db->log(), "Secondary open: retrying after %s", e.what());
        }
    }
    for (const auto& d : column_families) {
        bool exists = d.name == kDefaultColumnFamilyName;
        for (const auto& [id, cf] : state.state.column_families) exists |= cf.name == d.name;
        if (!exists) {
            throw std::invalid_argument("column family '" + d.name + "' does not exist (a " + std::string(what) +
                                        " instance can't create it)");
        }
    }
    db->InstallState(state);
    return db;
}

// Reads the manifest CURRENT names and every WAL it still needs, without
// writing anything. Tables already in `open_tables` are reused; a
// secondary opens the others itself and keeps them open (pinned), so the
// primary deleting them doesn't matter; a read-only instance opens them
// through the table cache.
DB::LoadedState DB::LoadState(const std::map<uint64_t, FileRef>& open_tables) const {
    LoadedState s;
    const std::optional<std::string> current = manifest::ReadCurrentFile(dir_);
    if (!current) throw std::runtime_error("no database in " + dir_.string());
    s.manifest_name = *current;
    const manifest::ReadResult read = manifest::ReadManifest(dir_ / *current);  // a torn tail is skipped
    s.state = read.state;
    s.state.CheckComparator(cmp_);
    SequenceNumber last = s.state.last_sequence;

    s.versions[kDefaultColumnFamilyId] = std::make_shared<Version>();
    for (const auto& [id, cf] : s.state.column_families) s.versions[id] = std::make_shared<Version>();
    for (const auto& [number, info] : s.state.files) {
        FileRef f;
        if (auto it = open_tables.find(number); it != open_tables.end() && it->second->info == info) {
            f = it->second;
        } else if (mode_ == OpenMode::kSecondary) {
            std::shared_ptr<const sstable::Table> table =
                    sstable::Table::Open(FindTableFile(info), options_.table_options);
            f = std::make_shared<const FileMeta>(FileMeta{.info = info, .pinned_table = std::move(table), .blob_files = BlobFilesFor(info), .cmp = cmp_});
        } else {
            f = OpenTable(info);  // never marked obsolete here, so never deleted
        }
        s.versions.at(info.column_family)->levels[static_cast<size_t>(info.level)].push_back(f);
        s.tables[number] = std::move(f);
        last = std::max(last, info.max_sequence);
    }
    for (auto& [id, version] : s.versions) version->SortAndCheck();

    std::vector<uint64_t> logs;
    for (const auto& [parsed, path] : ListDbFiles(dir_)) {
        if (parsed.type == FileType::kLog && parsed.number >= s.state.MinLogNumber()) logs.push_back(parsed.number);
    }
    std::sort(logs.begin(), logs.end());
    for (size_t i = 0; i < logs.size(); ++i) {
        const uint64_t number = logs[i];
        WalRecoveryOptions recovery;
        recovery.mode = WalRecoveryMode::kTolerateTornTail;
        recovery.truncate_invalid_tail = false;  // never write: the primary may be appending to it
        const WalRecoveryResult result = RecoverWal(
                LogFileName(dir_, number),
                [&](const WalRecord& r) {
                    if (!s.state.HasColumnFamily(r.column_family) || number < s.state.LogNumberOf(r.column_family)) {
                        return;
                    }
                    auto& mem = s.mems[r.column_family];
                    if (!mem) {
                        auto cfd = cfs_.find(r.column_family);
                        mem = cfd != cfs_.end() ? cfd->second->NewMemTable(cfd->second->options.write_buffer_size)
                                                : std::make_shared<MemTable>();
                    }
                    mem->Add(r.sequence, r.type, r.key, r.value);
                },
                recovery);
        if (i + 1 < logs.size() && result.stop_status != WalReadStatus::kEof) {
            throw WalCorruptionError("WAL " + LogFileName(dir_, number).string() + " ends early at offset " +
                                             std::to_string(result.valid_bytes) + ": " + result.error,
                                     result.valid_bytes);
        }
        last = std::max(last, result.max_sequence);
        ++s.wals;
        s.wal_records += result.records_applied;
    }
    // The primary deletes a WAL only after its manifest moves the oldest
    // needed WAL past it. If that didn't move while we read, every WAL we
    // needed was still there when we listed them; otherwise one may have
    // gone between reading the manifest and listing the WALs, and its data
    // would be missing from both. Then the caller starts over.
    if (mode_ == OpenMode::kSecondary) {
        const std::optional<std::string> again = manifest::ReadCurrentFile(dir_);
        if (!again || manifest::ReadManifest(dir_ / *again).state.MinLogNumber() != s.state.MinLogNumber()) {
            throw std::runtime_error("the primary moved on to newer WALs while they were read");
        }
    }
    s.last_sequence = last;
    return s;
}

// Switches readers to `s`. Column families the primary created get
// handles; dropped ones are marked dropped (their handles stay valid and
// throw).
void DB::InstallState(LoadedState& s) {
    std::lock_guard writer(writer_mutex_);
    std::lock_guard work(work_mutex_);
    for (const auto& [id, cf] : s.state.column_families) {
        if (!cfs_.contains(id)) AddColumnFamilyLocked(id, cf.name, OptionsFor(cf.name));
    }
    if (!cfs_.contains(kDefaultColumnFamilyId)) {
        AddColumnFamilyLocked(kDefaultColumnFamilyId, std::string(kDefaultColumnFamilyName),
                              OptionsFor(std::string(kDefaultColumnFamilyName)));
    }
    std::unique_lock lock(mutex_);
    for (auto it = cfs_.begin(); it != cfs_.end();) {
        if (!s.state.HasColumnFamily(it->first)) {
            it->second->dropped = true;
            it = cfs_.erase(it);
        } else {
            ++it;
        }
    }
    for (auto& [id, cfd] : cfs_) {
        cfd->current = s.versions.at(id);
        auto mem = s.mems.find(id);
        cfd->mem = mem != s.mems.end() ? mem->second : cfd->NewMemTable(cfd->options.write_buffer_size);
        cfd->imm.clear();
    }
    version_ = s.state;
    last_sequence_ = std::max(last_sequence_, s.last_sequence);
    secondary_tables_ = s.tables;
    Logf(log(), "Loaded manifest %s: %zu column families, %zu tables, %zu WALs (%llu records), last sequence %llu",
         s.manifest_name.c_str(), cfs_.size(), s.tables.size(), s.wals,
         static_cast<unsigned long long>(s.wal_records), static_cast<unsigned long long>(s.last_sequence));
}

void DB::TryCatchUpWithPrimary() {
    if (mode_ != OpenMode::kSecondary) {
        throw std::logic_error("TryCatchUpWithPrimary on a database not opened with OpenAsSecondary");
    }
    std::lock_guard catch_up(catch_up_mutex_);
    for (int attempt = 0;; ++attempt) {
        try {
            LoadedState state = LoadState(secondary_tables_);
            InstallState(state);
            return;
        } catch (const std::exception& e) {
            if (attempt >= kSecondaryAttempts) throw;
            Logf(log(), "Catch-up: retrying after %s", e.what());
        }
    }
}

void DB::ThrowIfNotWritable() const {
    if (mode_ != OpenMode::kReadWrite) {
        throw DbWriteError(std::string("database was opened ") +
                           (mode_ == OpenMode::kReadOnly ? "read-only" : "as a secondary"));
    }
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
            *blob_may_delete_ = false;  // a dead process deletes nothing either
            throw;
        }
    }
}

uint32_t DB::PathIdForLevel(int level) const {
    for (size_t i = options_.db_paths.size(); i > 0; --i) {
        if (level >= options_.db_paths[i - 1].from_level) return static_cast<uint32_t>(i);
    }
    return 0;
}

const std::filesystem::path& DB::TableDir(uint32_t path_id) const {
    if (path_id == 0 || path_id > options_.db_paths.size()) return dir_;  // an unknown path: look here first
    return options_.db_paths[path_id - 1].path;
}

std::filesystem::path DB::FindTableFile(const TableFileInfo& info) const {
    const auto recorded = sstable::TableFileName(TableDir(info.path_id), info.number);
    std::error_code ec;
    if (std::filesystem::exists(recorded, ec)) return recorded;
    for (uint32_t id = 0; id <= options_.db_paths.size(); ++id) {
        auto candidate = sstable::TableFileName(TableDir(id), info.number);
        if (std::filesystem::exists(candidate, ec)) return candidate;
    }
    return recorded;
}

FileRef DB::OpenTable(const TableFileInfo& info) const {
    const auto path = FindTableFile(info);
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
    (void)table_cache_->Get(info.number, path);
    return std::make_shared<const FileMeta>(FileMeta{info, nullptr, table_cache_,
                                                     std::make_shared<TableFileLifetime>(path, info.number, table_cache_, sfm_),
                                                     BlobFilesFor(info), path, cmp_});
}

std::vector<BlobFileRef> DB::BlobFilesFor(const TableFileInfo& info) const {
    std::vector<BlobFileRef> out;
    if (info.blob_files.empty()) return out;
    std::lock_guard lock(blob_mutex_);
    for (uint64_t number : info.blob_files) {
        std::weak_ptr<const BlobFile>& slot = blob_registry_[number];
        BlobFileRef file = slot.lock();
        if (!file) {
            const auto path = blob::BlobFileName(dir_, number);
            if (!std::filesystem::exists(path)) {
                throw ManifestCorruptionError("table " + std::to_string(info.number) + " references missing blob file " +
                                              path.string());
            }
            file = std::make_shared<const BlobFile>(path, number, blob_may_delete_, sfm_);
            // A secondary keeps them open: its primary may delete them.
            if (mode_ == OpenMode::kSecondary) file->Pin();
            slot = file;
        }
        out.push_back(std::move(file));
    }
    std::erase_if(blob_registry_, [](const auto& entry) { return entry.second.expired(); });
    return out;
}

std::string DB::ResolveBlob(std::string_view user_key, std::string_view index, size_t ts_size) const {
    const blob::BlobIndex b = blob::BlobIndex::Decode(index);
    BlobFileRef file;
    {
        std::lock_guard lock(blob_mutex_);
        if (auto it = blob_registry_.find(b.file_number); it != blob_registry_.end()) file = it->second.lock();
    }
    // Every reader holds a Version, whose tables hold their blob files.
    if (!file) throw sstable::CorruptionError("blob file " + std::to_string(b.file_number) + " is not live");
    return file->Get(b, user_key, ts_size);
}

BlobSettings DB::BlobSettingsFor(const ColumnFamilyData& cfd, const Version* gc_base) {
    BlobSettings s;
    {
        std::lock_guard lock(mutable_mutex_);
        s.options = cfd.mutable_options.blob;
    }
    s.dir = dir_;
    s.sync = options_.table_options.sync;
    s.new_file_number = [this] { return next_file_number_++; };
    s.resolve = blob_resolver_;
    s.rate_limiter = options_.rate_limiter.get();
    if (gc_base != nullptr && s.options.gc_age_cutoff > 0) {
        // The oldest gc_age_cutoff of the column family's live blob files.
        std::set<uint64_t> live;
        for (const auto& level : gc_base->levels) {
            for (const FileRef& f : level) live.insert(f->info.blob_files.begin(), f->info.blob_files.end());
        }
        if (!live.empty()) {
            const auto n = static_cast<size_t>(s.options.gc_age_cutoff * static_cast<double>(live.size()));
            if (n > 0) s.relocate_below = *std::next(live.begin(), static_cast<std::ptrdiff_t>(std::min(n, live.size()) - 1)) + 1;
        }
    }
    return s;
}

DB::CfdRef DB::AddColumnFamilyLocked(uint32_t id, const std::string& name, const ColumnFamilyOptions& options) {
    auto cfd = std::make_shared<ColumnFamilyData>(this, id, name, options, options_.table_options);
    cfd->mem_log_number = log_number_;  // it has no data in older WALs
    {
        std::unique_lock lock(mutex_);
        cfs_[id] = cfd;
        all_cfs_.push_back(cfd);
        if (id == kDefaultColumnFamilyId) default_cf_ = cfd.get();
    }
    const MutableOptions mo = Mutable();
    if (options.compaction.style == CompactionStyle::kUniversal &&
        mo.level0_slowdown_writes_trigger <= options.compaction.level0_file_num_compaction_trigger) {
        // Universal families may rest at `trigger` sorted runs, and the
        // write triggers count runs: every write would be slowed down.
        Logf(log(), "Warning: column family '%s' is universal with level0_file_num_compaction_trigger=%d but "
                    "level0_slowdown_writes_trigger=%d; set the write triggers above the compaction trigger",
             name.c_str(), options.compaction.level0_file_num_compaction_trigger, mo.level0_slowdown_writes_trigger);
    }
    return cfd;
}

ColumnFamilyOptions DB::OptionsFor(const std::string& name) const {
    for (const auto& d : descriptors_) {
        if (d.name == name) return d.options;
    }
    return options_.DefaultColumnFamilyOptions();
}

ColumnFamilyData* DB::Cfd(const ColumnFamilyHandle* handle) const {
    if (handle == nullptr) return default_cf_;
    ColumnFamilyData* cfd = handle->data();
    if (cfd == nullptr || cfd->db != this) {
        throw std::invalid_argument("column family handle of another database");
    }
    if (cfd->dropped.load()) {
        throw std::invalid_argument("column family '" + cfd->name + "' was dropped");
    }
    return cfd;
}

std::vector<DB::CfdRef> DB::LiveColumnFamilies() const {
    std::shared_lock lock(mutex_);
    std::vector<CfdRef> out;
    out.reserve(cfs_.size());
    for (const auto& [id, cfd] : cfs_) out.push_back(cfd);
    return out;
}

// Recovery, in order:
//   1. CURRENT -> manifest -> VersionState (column families, live tables,
//      log numbers, next file number, last sequence). A brand-new DB first
//      gets an empty manifest + CURRENT, so every later step sees the same
//      layout.
//   2. Open every live table (missing / wrong size = corruption).
//   3. Replay WALs with number >= the smallest log number, oldest first:
//      a record goes to its column family's memtable unless that column
//      family was dropped or already has it in a table (the WAL is older
//      than the column family's log number). Each WAL's memtables are
//      flushed to new tables.
//   4. Start a new WAL, write a new manifest (snapshot of the state with
//      every log number = new WAL, plus column families the descriptors
//      ask to create), switch CURRENT. This is the commit point: before it
//      the old manifest + old WALs are still authoritative.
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
        initial.comparator = manifest::VersionState::RecordedName(cmp_);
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
    read.state.CheckComparator(cmp_);
    std::unique_lock work(work_mutex_);
    version_ = read.state;
    next_file_number_ = std::max({version_.next_file_number, max_seen + 1, uint64_t{1}});
    SequenceNumber last_sequence = version_.last_sequence;

    // Column families: the ones the manifest has, plus the ones the
    // descriptors ask for (created in the new manifest, step 4).
    manifest::VersionState next = version_;
    AddColumnFamilyLocked(kDefaultColumnFamilyId, std::string(kDefaultColumnFamilyName),
                          OptionsFor(std::string(kDefaultColumnFamilyName)));
    for (const auto& [id, cf] : version_.column_families) AddColumnFamilyLocked(id, cf.name, OptionsFor(cf.name));
    for (const auto& d : descriptors_) {
        if (d.name == kDefaultColumnFamilyName) continue;
        bool exists = false;
        for (const auto& [id, cf] : version_.column_families) exists |= cf.name == d.name;
        if (exists) continue;
        if (!options_.create_missing_column_families) {
            throw std::invalid_argument("column family '" + d.name +
                                        "' does not exist (set create_missing_column_families)");
        }
        VersionEdit add;
        const uint32_t id = next.max_column_family + 1;
        add.added_column_families.emplace(id, d.name);
        add.max_column_family = id;
        next.Apply(add);
        AddColumnFamilyLocked(id, d.name, d.options);
        Logf(log(), "Recovery: creating column family '%s' (#%u)", d.name.c_str(), id);
    }

    // Step 2.
    std::map<uint32_t, std::vector<FileRef>> tables;
    size_t num_tables = 0;
    for (const auto& [number, info] : version_.files) {
        tables[info.column_family].push_back(OpenTable(info));
        if (options_.paranoid_checks) {
            tables[info.column_family].back()->table()->VerifyChecksums();
        }
        last_sequence = std::max(last_sequence, info.max_sequence);
        ++num_tables;
    }
    Logf(log(), "Recovery: manifest %s lists %zu column families, %zu tables, log number %llu, last sequence %llu%s",
         current->c_str(), cfs_.size(), num_tables, static_cast<unsigned long long>(version_.MinLogNumber()),
         static_cast<unsigned long long>(version_.last_sequence),
         options_.paranoid_checks ? " (all tables verified)" : "");

    // Step 3. Two-phase commit transactions still prepared, oldest first.
    std::vector<std::pair<std::string, WriteBatch>> prepared;
    std::vector<uint64_t> live_logs;
    for (uint64_t number : logs) {
        if (number >= version_.MinLogNumber()) {
            live_logs.push_back(number);
        }
    }
    // Empty logs at the end hold nothing: a log opened by a switch or a
    // recovery that then failed (or crashed) before anything reached it.
    // The log before them is still the last one written to.
    size_t last_written = live_logs.empty() ? 0 : live_logs.size() - 1;
    while (last_written > 0) {
        std::error_code ec;
        const auto size = std::filesystem::file_size(LogFileName(dir_, live_logs[last_written]), ec);
        if (ec || size != 0) break;
        --last_written;
    }
    for (size_t i = 0; i < live_logs.size(); ++i) {
        const uint64_t number = live_logs[i];
        const auto path = LogFileName(dir_, number);
        const bool newest = i >= last_written;

        // Newest log: a torn tail is what a crash mid-append looks like, so
        // it is trimmed. Older logs were complete when we moved past them, so
        // any bad byte there (torn or corrupt) means lost data.
        WalRecoveryOptions recovery;
        recovery.mode = WalRecoveryMode::kTolerateTornTail;
        recovery.truncate_invalid_tail = newest;

        std::map<uint32_t, MemTable> mems;
        uint64_t skipped = 0;
        const std::function<void(const WalRecord&)> markers = [&](const WalRecord& r) {
            auto it = std::find_if(prepared.begin(), prepared.end(), [&](const auto& p) { return p.first == r.name; });
            if (r.kind == WalRecordKind::kPrepare) {
                // Each WAL starts with the prepares still pending: the same
                // one may come again.
                if (it == prepared.end()) prepared.emplace_back(r.name, WriteBatch::FromRep(r.value));
            } else if (it != prepared.end()) {
                prepared.erase(it);  // committed (its writes are data records) or rolled back
            }
        };
        const WalRecoveryResult result = RecoverWal(
                path,
                [&](const WalRecord& r) {
                    // Dropped column family, or this WAL's data of it is
                    // already in a table.
                    if (!cfs_.contains(r.column_family) || number < version_.LogNumberOf(r.column_family)) {
                        ++skipped;
                        return;
                    }
                    mems.try_emplace(r.column_family, 0, cmp_).first->second.Add(r.sequence, r.type, r.key, r.value);
                },
                recovery, &markers);
        Logf(log(), "Recovery: replayed WAL #%llu: %llu records (%llu skipped), %llu bytes dropped%s",
             static_cast<unsigned long long>(number), static_cast<unsigned long long>(result.records_applied),
             static_cast<unsigned long long>(skipped), static_cast<unsigned long long>(result.dropped_bytes),
             result.stop_status == WalReadStatus::kEof ? "" : (" (" + result.error + ")").c_str());
        if (!newest && result.stop_status != WalReadStatus::kEof) {
            throw WalCorruptionError("WAL " + path.string() + " ends early at offset " +
                                         std::to_string(result.valid_bytes) + ": " + result.error,
                                     result.valid_bytes);
        }
        last_sequence = std::max(last_sequence, result.max_sequence);

        for (auto& [cf, mem] : mems) {
            const ColumnFamilyData& cfd = *cfs_.at(cf);
            const BlobSettings blob_settings = BlobSettingsFor(cfd, nullptr);
            BlobSeparator blobs(blob_settings.options.enable ? &blob_settings : nullptr);
            if (auto meta = sstable::FlushMemTable(mem, TableDir(PathIdForLevel(0)), next_file_number_++, TableOptionsForLevel(cfd, 0, false),
                                                   [&](std::string_view key, ValueType& type, std::string& value) {
                                                       blobs.Process(key, type, value);
                                                   })) {
                blobs.Finish();
                TableFileInfo info = TableFileInfo::FromMeta(*meta, 0, cf, NowSeconds());
                info.path_id = PathIdForLevel(0);
                if (options_.file_checksums) info.file_checksum = meta->file_checksum;
                if (CountsDeletions(cfd)) info.num_deletions = meta->num_deletions;
                {
                    BlobTableRefs refs = blobs.TakeTableRefs();
                    info.blob_files = std::move(refs.files);
                    info.blob_bytes = std::move(refs.bytes);
                }
                tables[cf].push_back(OpenTable(info));
                (void)blobs.Release();
                VersionEdit add;
                add.AddFile(info);
                next.Apply(add);
            }
        }
        FaultPoint("recover:after_log_flushed");
    }

    // Check the level invariants before committing anything.
    std::map<uint32_t, std::shared_ptr<Version>> versions;
    for (const auto& [id, cfd] : cfs_) {
        auto version = std::make_shared<Version>();
        for (FileRef& f : tables[id]) version->levels[static_cast<size_t>(f->info.level)].push_back(std::move(f));
        version->SortAndCheck();
        versions[id] = std::move(version);
    }

    // Step 4.
    const uint64_t new_log = next_file_number_++;
    wal_.emplace(LogFileName(dir_, new_log), options_.wal_compression, options_.table_options.zstd_level);
    {
        // The old WALs go once the manifest moves past them: the prepared
        // transactions continue in the new one (writer_mutex_ is held).
        prepared_ = std::move(prepared);
        for (const auto& [name, batch] : prepared_) recovered_transactions_.push_back({name, batch});
        LogPreparedLocked(*wal_);
    }
    SyncDirectory(dir_);
    for (const auto& [id, cf] : next.column_families) next.column_families[id].log_number = new_log;
    next.log_number = new_log;
    next.last_sequence = last_sequence;
    WriteNewManifestLocked(next);  // allocates the manifest number, switches CURRENT
    version_ = std::move(next);
    ReportSpaceLocked();

    {
        std::unique_lock lock(mutex_);
        for (auto& [id, cfd] : cfs_) {
            cfd->current = versions.at(id);
            cfd->mem_log_number = new_log;
        }
        log_number_ = new_log;
        last_sequence_ = last_sequence;
    }
    work.unlock();

    Logf(log(), "Recovery done: %zu tables (%s), new WAL #%llu, last sequence %llu", default_cf_->current->TotalFiles(),
         LevelSummary().c_str(), static_cast<unsigned long long>(new_log),
         static_cast<unsigned long long>(last_sequence));

    // Step 5.
    FaultPoint("recover:before_delete_obsolete");
    DeleteObsoleteFiles();
    // Memory now matches the manifest: blob files the recovery compactions
    // below stop using may go. (Should Open still fail, ~DB switches this
    // off again before the versions are torn down.)
    *blob_may_delete_ = true;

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
    ReportSpaceLocked();
}

void DB::ReportSpaceLocked() {
    if (!sfm_) return;
    uint64_t bytes = 0;
    std::set<uint64_t> blobs;
    for (const auto& [number, info] : version_.files) {
        bytes += info.file_size;
        blobs.insert(info.blob_files.begin(), info.blob_files.end());
    }
    std::erase_if(blob_file_sizes_, [&](const auto& e) { return !blobs.contains(e.first); });
    for (uint64_t number : blobs) {
        auto it = blob_file_sizes_.find(number);
        if (it == blob_file_sizes_.end()) {
            std::error_code ec;
            const uint64_t size = std::filesystem::file_size(blob::BlobFileName(dir_, number), ec);
            it = blob_file_sizes_.emplace(number, ec ? 0 : size).first;  // finished blob files don't change
        }
        bytes += it->second;
    }
    sfm_->Report(this, bytes);
}

// Deletes files that the current version does not need. Only files the DB
// recognizes by name are touched. Failures are ignored: a leftover file is
// harmless and is retried on the next Open().
void DB::DeleteObsoleteFiles() {
    {
        // WALs archived before this Open (Options::wal_ttl_seconds).
        std::lock_guard lock(wal_archive_mutex_);
        std::error_code ec;
        if (std::filesystem::is_directory(WalArchiveDir(), ec)) {
            const uint64_t now = NowSeconds();
            for (const auto& [parsed, path] : ListDbFiles(WalArchiveDir())) {
                if (parsed.type == FileType::kLog) wal_archive_.try_emplace(parsed.number, now);
            }
        }
    }
    PurgeWalArchive();
    std::set<uint64_t> live_blobs;
    for (const auto& [number, info] : version_.files) live_blobs.insert(info.blob_files.begin(), info.blob_files.end());
    for (const auto& [parsed, path] : ListDbFiles(dir_)) {
        bool keep = true;
        switch (parsed.type) {
            case FileType::kBlob:
                keep = live_blobs.contains(parsed.number);
                break;
            case FileType::kLog:
                keep = parsed.number >= version_.MinLogNumber();
                if (!keep) {
                    RetireWal(parsed.number);
                    keep = true;  // done
                }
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
            if (sfm_ && (parsed.type == FileType::kTable || parsed.type == FileType::kBlob)) {
                sfm_->Remove(path);  // maybe paced
            } else {
                std::error_code ec;
                std::filesystem::remove(path, ec);
            }
        }
    }
    std::vector<std::filesystem::path> dirs{dir_};
    for (const DbPath& p : options_.db_paths) {
        std::error_code ec;
        if (!std::filesystem::is_directory(p.path, ec)) continue;
        dirs.push_back(p.path);
        for (const auto& [parsed, path] : ListDbFiles(p.path)) {
            const bool table = parsed.type == FileType::kTable && !version_.files.contains(parsed.number);
            if (table && sfm_) {
                sfm_->Remove(path);
            } else if (table || parsed.type == FileType::kTableTemp) {
                std::filesystem::remove(path, ec);
            }
        }
    }
    // Paced deletions the last process left unfinished (SstFileManager).
    for (const auto& d : dirs) {
        std::vector<std::filesystem::path> trash;
        std::error_code ec;
        for (const auto& entry : std::filesystem::directory_iterator(d, ec)) {
            if (entry.path().extension() == ".trash") trash.push_back(entry.path());
        }
        for (const auto& t : trash) {
            if (sfm_) {
                sfm_->DeleteTrash(t);
            } else {
                std::filesystem::remove(t, ec);
            }
        }
    }
}

CheckpointInfo DB::CreateCheckpoint(const std::filesystem::path& target) {
    ThrowIfNotWritable();  // it switches the WAL and may flush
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
        std::vector<std::shared_ptr<const Version>> pinned;  // keeps the tables on disk until linked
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
                for (const auto& [id, cfd] : cfs_) pinned.push_back(cfd->current);
                info.sequence = last_sequence_;
            }
            // Every WAL the manifest still needs (immutable memtables' and
            // the active one). No writer and no flush can run: their sizes
            // are final for this checkpoint.
            for (const auto& [parsed, path] : ListDbFiles(dir_)) {
                if (parsed.type != FileType::kLog || parsed.number < state.MinLogNumber()) continue;
                info.wal_bytes += fileutil::CopyFile(path, tmp / path.filename()).bytes;
                ++info.wal_files;
            }
            const uint64_t manifest_number = next_file_number_++;
            state.next_file_number = next_file_number_.load();
            // The checkpoint holds every table in its own directory.
            for (auto& [number, table] : state.files) table.path_id = 0;
            state.last_sequence = std::max(state.last_sequence, info.sequence);
            {
                manifest::Writer writer_file(manifest::ManifestFileName(tmp, manifest_number));
                writer_file.AddRecord(state.Snapshot());
            }
            manifest::SetCurrentFile(tmp, manifest_number);
        }
        std::set<uint64_t> blob_numbers;
        for (const auto& [number, table] : state.files) {
            const auto from = FindTableFile(table);
            if (fileutil::LinkOrCopyFile(from, tmp / from.filename())) ++info.linked_table_files;
            ++info.table_files;
            if (table.file_checksum) info.table_checksums.emplace(number, *table.file_checksum);
            blob_numbers.insert(table.blob_files.begin(), table.blob_files.end());
        }
        // Blob files are immutable like tables (and pinned by the same
        // versions), so they are linked the same way.
        for (uint64_t number : blob_numbers) {
            const auto from = blob::BlobFileName(dir_, number);
            (void)fileutil::LinkOrCopyFile(from, tmp / from.filename());
            ++info.blob_files;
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
    ThrowIfNotWritable();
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
    *blob_may_delete_ = false;  // the manifest may not match memory any more
    state_changed_.notify_all();
    if (first) Notify([&](EventListener& l) { l.OnReadOnly(why); });
    if (first && options_.max_auto_resume_attempts > 0 && mode_ == OpenMode::kReadWrite && !simulated_crash_) {
        std::lock_guard lock(resume_mutex_);
        if (!resume_active_ && !resume_stop_) {
            resume_pending_ = true;
            if (!resume_thread_.joinable()) resume_thread_ = std::thread([this] { AutoResumeLoop(); });
            resume_cv_.notify_all();
        }
    }
}

void DB::AutoResumeLoop() {
    std::unique_lock lock(resume_mutex_);
    for (;;) {
        resume_cv_.wait(lock, [&] { return resume_stop_ || resume_pending_; });
        if (resume_stop_) return;
        resume_pending_ = false;
        resume_active_ = true;
        auto delay = options_.auto_resume_interval;
        for (int attempt = 1; attempt <= options_.max_auto_resume_attempts; ++attempt) {
            if (resume_cv_.wait_for(lock, delay, [&] { return resume_stop_; })) {
                resume_active_ = false;
                return;
            }
            lock.unlock();
            bool ok = false;
            try {
                Resume();
                ok = true;
            } catch (...) {
                Logf(log(), "Automatic resume %d of %d failed: %s", attempt, options_.max_auto_resume_attempts,
                     DescribeCurrentException().c_str());
            }
            lock.lock();
            if (ok || simulated_crash_) break;
            delay = std::min(delay * 2, options_.auto_resume_interval * 32);
        }
        resume_active_ = false;
    }
}

void DB::StopAutoResume() {
    {
        std::lock_guard lock(resume_mutex_);
        resume_stop_ = true;
    }
    resume_cv_.notify_all();
    if (resume_thread_.joinable()) resume_thread_.join();
}

void DB::SetStallCondition(WriteStallCondition c) {
    if (c == stall_condition_) return;
    const WriteStallCondition from = std::exchange(stall_condition_, c);
    Notify([&](EventListener& l) { l.OnWriteStallChanged(from, c); });
}

bool DB::IsReadOnly() const {
    return mode_ != OpenMode::kReadWrite || write_failed_.load();
}

std::string DB::ReadOnlyReason() const {
    if (mode_ == OpenMode::kReadOnly) return "opened read-only";
    if (mode_ == OpenMode::kSecondary) return "opened as a secondary";
    std::lock_guard lock(read_only_mutex_);
    return read_only_reason_;
}

// Requires writer_mutex_.
void DB::SwitchMemTablesLocked(const std::vector<ColumnFamilyData*>* which, bool force_new_wal) {
    std::vector<ColumnFamilyData*> freeze;
    std::vector<ColumnFamilyData*> all;
    for (const auto& [id, cfd] : cfs_) all.push_back(cfd.get());  // writer_mutex_ is enough to read cfs_
    for (ColumnFamilyData* cfd : which != nullptr ? *which : all) {
        if (!cfd->mem->Empty()) freeze.push_back(cfd);  // the writer side owns Empty()
    }
    if (freeze.empty() && !force_new_wal) {
        return;
    }
    // Open the new log first: if that fails, nothing has changed.
    const uint64_t new_number = next_file_number_++;
    WalWriter writer(LogFileName(dir_, new_number), options_.wal_compression, options_.table_options.zstd_level);
    try {
        LogPreparedLocked(writer);
    } catch (...) {
        // A stray WAL with stale prepares would outrank the current one at
        // recovery: it must not stay.
        writer.Close();
        std::error_code ec;
        std::filesystem::remove(LogFileName(dir_, new_number), ec);
        throw;
    }
    SyncDirectory(dir_);  // make the new file's directory entry durable
    if (wal_ && !force_new_wal) {
        try {
            wal_->Sync();
        } catch (...) {
            // A failed fdatasync may have dropped the WAL's dirty pages, and
            // a retry would report success without them: the WAL can no
            // longer be trusted to hold acknowledged writes. The memtable
            // still has them; stop writing so nothing depends on that WAL.
            MarkReadOnly("WAL sync failed: " + DescribeCurrentException());
            // The new log stays empty; a torn tail the failed sync left in
            // the old one must still read as the newest log's at recovery
            // (which also skips empty logs, should this remove not happen).
            writer.Close();
            std::error_code ec;
            std::filesystem::remove(LogFileName(dir_, new_number), ec);
            throw;
        }
    }

    size_t frozen_bytes = 0;
    size_t waiting = 0;
    std::vector<std::shared_ptr<MemTable>> fresh;  // allocated outside mutex_
    {
        std::lock_guard lock(mutable_mutex_);
        for (ColumnFamilyData* cfd : freeze) fresh.push_back(cfd->NewMemTable(cfd->mutable_options.write_buffer_size));
    }
    {
        // Readers that already hold the old memtable keep reading it.
        std::unique_lock lock(mutex_);
        size_t next = 0;
        for (ColumnFamilyData* cfd : freeze) {
            frozen_bytes += cfd->mem->ApproximateMemoryUsage();
            cfd->imm.push_back(ColumnFamilyData::ImmutableMemTable{std::exchange(cfd->mem, std::move(fresh[next++])),
                                                                   cfd->mem_log_number});
            waiting = std::max(waiting, cfd->imm.size());
        }
        // A column family with an empty memtable has nothing in the WALs
        // since its memtable became active (older data is in its immutable
        // memtables or tables): from now on it needs only the new WAL.
        for (ColumnFamilyData* cfd : all) {
            if (cfd->mem->Empty()) cfd->mem_log_number = new_number;
        }
        old_wal_bytes_[log_number_] = wal_ ? wal_->size() : 0;
        log_number_ = new_number;
    }
    wal_.emplace(std::move(writer));
    Logf(log(), "Memtable frozen (%zu column families, %zu bytes, up to %zu waiting to flush), new WAL #%llu",
         freeze.size(), frozen_bytes, waiting, static_cast<unsigned long long>(new_number));
    ReportBufferUsageLocked();
}

size_t DB::ImmutableBufferBytesLocked() const {
    size_t bytes = 0;
    for (const auto& [id, cfd] : cfs_) {
        for (const auto& imm : cfd->imm) bytes += imm.mem->ApproximateMemoryUsage();
    }
    return bytes;
}

void DB::ReportBufferUsageLocked() {
    if (!wbm_) return;
    size_t active = 0;
    for (const auto& [id, cfd] : cfs_) active += cfd->mem->ApproximateMemoryUsage();
    std::shared_lock lock(mutex_);
    wbm_->Report(this, active, ImmutableBufferBytesLocked());
}

// Requires work_mutex_.
void DB::AddLogNumbersLocked(VersionEdit& edit, const ColumnFamilyData* flushed, uint64_t flushed_log) const {
    std::shared_lock lock(mutex_);
    for (const auto& [id, cfd] : cfs_) {
        // The oldest WAL that may hold data this column family has only in
        // memory. Reading it a little early is safe: it only grows.
        uint64_t n = 0;
        if (cfd.get() == flushed) {
            n = flushed_log;
        } else {
            n = cfd->imm.empty() ? cfd->mem_log_number : cfd->imm.front().log_number;
        }
        const uint64_t recorded = version_.LogNumberOf(id);
        if (n > recorded) edit.SetLogNumber(id, n);
    }
}

// Flushes immutable memtables (of every column family), oldest WAL first.
// Requires flush_mutex_; writers, readers and compactions keep going
// meanwhile (writers only append to the imm lists).
void DB::FlushImmutableMemTablesLocked() {
    for (;;) {
        CfdRef oldest;
        {
            std::shared_lock lock(mutex_);
            for (const auto& [id, cfd] : cfs_) {
                if (cfd->imm.empty()) continue;
                if (!oldest || cfd->imm.front().log_number < oldest->imm.front().log_number) oldest = cfd;
            }
        }
        if (!oldest) return;
        if (sfm_) sfm_->CheckRoomForFlush();
        FlushOldestMemTableLocked(*oldest);
    }
}

// One memtable of one column family:
//   1. write the table (tmp file + fsync + rename + dir fsync)
//   2. append {add table, the column families' new log numbers (the oldest
//      WAL their in-memory data needs)} to the manifest and fsync it
//                                                    <- commit point
//   3. publish the table to readers, drop the memtable
//   4. delete the WALs no column family needs any more
// A crash before 2 leaves an orphan table (deleted on Open) and the WAL
// still replays; a crash after 2 leaves obsolete WALs (deleted on Open).
bool DB::FlushOldestMemTableLocked(ColumnFamilyData& cfd) {
    ColumnFamilyData::ImmutableMemTable imm;
    uint64_t next_log = 0;
    SequenceNumber last_sequence = 0;
    {
        std::shared_lock lock(mutex_);
        if (cfd.imm.empty()) {
            return false;
        }
        imm = cfd.imm.front();
        // The column family's remaining data is in WALs from the next
        // memtable's (or the active one's) on.
        next_log = cfd.imm.size() > 1 ? cfd.imm[1].log_number : cfd.mem_log_number;
        last_sequence = last_sequence_;
    }

    // Step 1. Readers keep using the memtable concurrently; it is
    // immutable, so iterating it here without mutex_ is safe.
    const auto start = std::chrono::steady_clock::now();
    const uint64_t number = next_file_number_++;
    FileRef table;
    VersionEdit edit;
    std::optional<sstable::FileMetaData> meta;
    const BlobSettings blob_settings = BlobSettingsFor(cfd, nullptr);
    BlobSeparator blobs(blob_settings.options.enable ? &blob_settings : nullptr);
    try {
        meta = sstable::FlushMemTable(*imm.mem, TableDir(PathIdForLevel(0)), number, TableOptionsForLevel(cfd, 0, false),
                                      [&](std::string_view key, ValueType& type, std::string& value) {
                                          blobs.Process(key, type, value);
                                      });
        blobs.Finish();  // durable before the table that points into it
        FaultPoint("flush:after_table_written");
        if (meta) {
            TableFileInfo info = TableFileInfo::FromMeta(*meta, 0, cfd.id, NowSeconds());
            info.path_id = PathIdForLevel(0);
            if (options_.file_checksums) info.file_checksum = meta->file_checksum;
            if (CountsDeletions(cfd)) info.num_deletions = meta->num_deletions;
            {
                BlobTableRefs refs = blobs.TakeTableRefs();
                info.blob_files = std::move(refs.files);
                info.blob_bytes = std::move(refs.bytes);
            }
            table = OpenTable(info);
            (void)blobs.Release();  // the table's BlobFiles own them now
            if (options_.paranoid_checks) {
                table->table()->VerifyChecksums();
            }
            edit.AddFile(table->info);
        }
    } catch (...) {
        Logf(log(), "Flush of column family '%s' (WAL #%llu) failed: %s", cfd.name.c_str(),
             static_cast<unsigned long long>(imm.log_number), DescribeCurrentException().c_str());
        if (meta && !simulated_crash_) {  // a simulated crash leaves its files behind, like a real one
            std::error_code ec;
            std::filesystem::remove(meta->path, ec);  // never committed
        }
        throw;
    }
    edit.next_file_number = next_file_number_.load();
    edit.last_sequence = last_sequence;

    uint64_t min_log = 0;
    {
        std::lock_guard work(work_mutex_);
        AddLogNumbersLocked(edit, &cfd, next_log);
        // Step 2.
        LogAndApplyLocked(edit);

        // Step 3. From here on the manifest says the table is live, so
        // the in-memory state must follow even if a test hook "crashes".
        std::unique_lock lock(mutex_);
        if (table) {
            cfd.current = cfd.current->Apply({}, {table});
        }
        cfd.imm.pop_front();
        min_log = version_.MinLogNumber();
        if (wbm_) wbm_->ReportImmutable(this, ImmutableBufferBytesLocked());
    }
    compactions_paused_ = false;  // a failed compaction may be retried now
    state_changed_.notify_all();  // stalled writers may continue

    RecordLatency(LatencyType::kFlush, start);
    if (!options_.listeners.empty()) {
        FlushJobInfo job;
        job.column_family = cfd.name;
        job.table_number = meta ? number : 0;
        job.file_size = meta ? meta->file_size : 0;
        job.entries = meta ? meta->num_entries : 0;
        job.wal_number = imm.log_number;
        job.duration = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                            start);
        Notify([&](EventListener& l) { l.OnFlushCompleted(job); });
    }
    Logf(log(), "Flushed WAL #%llu on of column family '%s' to table #%llu: %llu entries, %llu bytes, %lld ms",
         static_cast<unsigned long long>(imm.log_number), cfd.name.c_str(), static_cast<unsigned long long>(number),
         static_cast<unsigned long long>(meta ? meta->num_entries : 0),
         static_cast<unsigned long long>(meta ? meta->file_size : 0),
         static_cast<long long>(
                 std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start)
                         .count()));

    // Step 4.
    FaultPoint("flush:before_log_delete");
    DeleteObsoleteWals(min_log);
    return true;
}

void DB::DeleteObsoleteWals(uint64_t min_log) {
    std::vector<uint64_t> obsolete;
    {
        std::unique_lock lock(mutex_);
        for (auto it = old_wal_bytes_.begin(); it != old_wal_bytes_.end() && it->first < min_log;) {
            obsolete.push_back(it->first);
            it = old_wal_bytes_.erase(it);
        }
    }
    for (uint64_t log : obsolete) RetireWal(log);
}

void DB::RetireWal(uint64_t number) {
    std::error_code ec;
    if (options_.wal_ttl_seconds == 0) {
        std::lock_guard lock(wal_archive_mutex_);
        std::filesystem::remove(LogFileName(dir_, number), ec);
        return;
    }
    {
        std::lock_guard lock(wal_archive_mutex_);
        std::filesystem::create_directories(WalArchiveDir(), ec);
        std::filesystem::rename(LogFileName(dir_, number), LogFileName(WalArchiveDir(), number), ec);
        if (ec) {
            std::filesystem::remove(LogFileName(dir_, number), ec);  // as without an archive
        } else {
            wal_archive_[number] = NowSeconds();
        }
    }
    PurgeWalArchive();
}

void DB::PurgeWalArchive() {
    const uint64_t now = NowSeconds();
    std::lock_guard lock(wal_archive_mutex_);
    for (auto it = wal_archive_.begin(); it != wal_archive_.end();) {
        if (options_.wal_ttl_seconds == 0 || now >= it->second + options_.wal_ttl_seconds) {
            std::error_code ec;
            std::filesystem::remove(LogFileName(WalArchiveDir(), it->first), ec);
            it = wal_archive_.erase(it);
        } else {
            ++it;
        }
    }
}

std::vector<WalUpdate> DB::GetUpdatesSince(SequenceNumber since, size_t max_updates) const {
    since = std::max<SequenceNumber>(since, 1);
    const SequenceNumber last = LastSequence();
    std::vector<WalUpdate> out;
    if (since > last || max_updates == 0) return out;

    struct Source {
        std::filesystem::path path;
        std::unique_ptr<WalReader> reader;
    };
    auto next_update = [](Source& s, WalRecord& r) {
        for (;;) {
            const WalReadStatus status = s.reader->ReadRecord(r);
            if (status == WalReadStatus::kOk) {
                if (r.kind == WalRecordKind::kData) return true;
                continue;  // two-phase commit markers
            }
            if (status == WalReadStatus::kCorruption) {
                throw WalCorruptionError("WAL corruption in " + s.path.string() + " at offset " +
                                                 std::to_string(s.reader->ValidBytes()) + ": " + s.reader->Error(),
                                         s.reader->ValidBytes());
            }
            return false;  // the end, or a record still being written
        }
    };

    // Open the WALs, archived and live, from the last one that begins at or
    // before `since` on. An open file stays readable when it is renamed or
    // deleted afterwards. The first sequence of each file is remembered:
    // it never changes once the file has an update.
    std::vector<Source> sources;
    {
        std::lock_guard lock(wal_archive_mutex_);
        std::map<uint64_t, std::filesystem::path> files;
        for (const std::filesystem::path& d : {WalArchiveDir(), dir_}) {
            std::error_code ec;
            if (!std::filesystem::is_directory(d, ec)) continue;
            for (const auto& [parsed, path] : ListDbFiles(d)) {
                if (parsed.type == FileType::kLog) files[parsed.number] = path;
            }
        }
        std::erase_if(wal_first_seq_, [&](const auto& e) { return !files.contains(e.first); });
        std::vector<std::pair<uint64_t, SequenceNumber>> firsts;  // files with an update, oldest first
        for (const auto& [number, path] : files) {
            auto known = wal_first_seq_.find(number);
            if (known == wal_first_seq_.end()) {
                Source probe{path, nullptr};
                try {
                    probe.reader = std::make_unique<WalReader>(path);
                } catch (const std::system_error&) {
                    continue;  // deleted since it was listed (a secondary's primary): obsolete
                }
                WalRecord r;
                if (!next_update(probe, r)) continue;  // no update yet
                known = wal_first_seq_.emplace(number, r.sequence).first;
            }
            firsts.emplace_back(number, known->second);
        }
        if (firsts.empty() || since < firsts.front().second) {
            throw WalUpdatesUnavailable(
                    "updates since sequence " + std::to_string(since) + " are no longer in the WAL" +
                    (firsts.empty() ? std::string()
                                    : " (the oldest left is " + std::to_string(firsts.front().second) + ")"));
        }
        size_t start = 0;
        while (start + 1 < firsts.size() && firsts[start + 1].second <= since) ++start;
        for (auto it = files.find(firsts[start].first); it != files.end(); ++it) {
            try {
                sources.push_back(Source{it->second, std::make_unique<WalReader>(it->second)});
            } catch (const std::system_error&) {
            }
        }
    }
    for (Source& s : sources) {
        WalRecord r;
        while (next_update(s, r)) {
            if (r.sequence > last) return out;  // written after the call began
            if (r.sequence >= since) {
                out.push_back(WalUpdate{r.sequence, r.column_family, r.type, std::move(r.key), std::move(r.value)});
                if (out.size() >= max_updates) return out;
            }
        }
    }
    return out;
}

void DB::SwitchMemTable() {
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    SwitchMemTablesLocked();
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
        SwitchMemTablesLocked();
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

// Makes sure every column family's active memtable has room, stalling or
// slowing the writer down while background work catches up. Requires
// writer_mutex_ (and so runs for one writer at a time). The L0 and
// memtable limits are checked for every column family, whichever ones this
// write touches: a column family that falls behind stops all writes (they
// share the WAL and the background threads).
void DB::MakeRoomForWrite() {
    bool slowed_down = false;
    bool retried = false;
    bool budget_stalled = false;
    for (;;) {
        ThrowIfWriteFailedLocked();
        const MutableOptions mo = Mutable();
        std::vector<std::pair<ColumnFamilyData*, MutableColumnFamilyOptions>> cfs;
        {
            std::lock_guard lock(mutable_mutex_);
            for (const auto& [id, cfd] : cfs_) cfs.emplace_back(cfd.get(), cfd->mutable_options);
        }
        // The writer side owns the active memtables' size counters.
        std::vector<ColumnFamilyData*> full;
        uint64_t buffer_budget = 0;
        for (const auto& [cfd, cm] : cfs) {
            if (cfd->mem->ApproximateMemoryUsage() >= cm.write_buffer_size) full.push_back(cfd);
            buffer_budget += cm.write_buffer_size;
        }
        size_t num_imm = 0;          // waiting memtables, all column families
        size_t num_l0 = 0;           // highest StallCount of any column family
        bool full_has_too_many_imm = false;
        uint64_t wal_bytes = wal_ ? wal_->size() : 0;
        std::vector<ColumnFamilyData*> holding_oldest_wal;
        bool budget_stall = false;
        {
            std::shared_lock lock(mutex_);
            if (wbm_) {
                // The shared memtable budget: report, then freeze the
                // largest active memtable that can still be frozen.
                size_t active = 0;
                for (const auto& [cfd, cm] : cfs) active += cfd->mem->ApproximateMemoryUsage();
                wbm_->Report(this, active, ImmutableBufferBytesLocked());
                if (full.empty() && wbm_->ShouldFlush()) {
                    ColumnFamilyData* largest = nullptr;
                    for (const auto& [cfd, cm] : cfs) {
                        if (cfd->mem->Empty() || cfd->imm.size() >= mo.max_immutable_memtables) continue;
                        if (largest == nullptr ||
                            cfd->mem->ApproximateMemoryUsage() > largest->mem->ApproximateMemoryUsage()) {
                            largest = cfd;
                        }
                    }
                    if (largest != nullptr) {
                        full.push_back(largest);
                        wbm_->CountFlushTriggered();
                    }
                }
                // Stall only while background work is healthy; otherwise
                // the usual stop logic below reports the failure.
                budget_stall = options_.use_background_thread && !bg_error_ && wbm_->ShouldStall();
            }
            for (const auto& [cfd, cm] : cfs) {
                num_imm += cfd->imm.size();
                num_l0 = std::max(num_l0, StallCount(*cfd->current, cm));
                if (cfd->imm.size() >= mo.max_immutable_memtables &&
                    std::find(full.begin(), full.end(), cfd) != full.end()) {
                    full_has_too_many_imm = true;
                }
            }
            for (const auto& [number, bytes] : old_wal_bytes_) wal_bytes += bytes;
            // Too much WAL: freeze the memtables that keep the oldest WAL
            // alive, so their flush lets it go.
            const uint64_t wal_limit =
                    options_.max_total_wal_size > 0 ? options_.max_total_wal_size : 4 * buffer_budget;
            if (cfs.size() > 1 && wal_bytes > wal_limit && !old_wal_bytes_.empty()) {
                const uint64_t oldest = old_wal_bytes_.begin()->first;
                for (const auto& [cfd, cm] : cfs) {
                    if (cfd->imm.empty() && cfd->mem_log_number <= oldest && !cfd->mem->Empty() &&
                        std::find(full.begin(), full.end(), cfd) == full.end()) {
                        holding_oldest_wal.push_back(cfd);
                    }
                }
            }
        }

        if (!options_.use_background_thread) {
            // Synchronous mode: do the work right here.
            if (full.empty() && holding_oldest_wal.empty()) {
                return;
            }
            full.insert(full.end(), holding_oldest_wal.begin(), holding_oldest_wal.end());
            SwitchMemTablesLocked(&full);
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

        if (budget_stall && full.empty()) {
            // Over the shared budget with flushes under way: wait for them
            // to free memory (any registered database's flush counts).
            if (!budget_stalled) {
                Logf(log(), "Stalling writes: memtables of all databases hold %zu of %zu budgeted bytes",
                     wbm_->memory_usage(), wbm_->buffer_size());
                SetStallCondition(WriteStallCondition::kStopped);
            }
            ScheduleBackgroundWork();
            const auto start = std::chrono::steady_clock::now();
            wbm_->WaitWhileStalled(std::chrono::milliseconds(10), /*count=*/!budget_stalled);
            RecordStall(budget_stalled ? nullptr : &WriteStallStats::stops, start);
            budget_stalled = true;
            continue;
        }
        if (!slowed_down && num_l0 >= static_cast<size_t>(mo.level0_slowdown_writes_trigger)) {
            // Close to the hard limit: delay each write a little instead of
            // stopping all writes for a long time later. Once per write.
            slowed_down = true;
            SetStallCondition(WriteStallCondition::kDelayed);
            const auto start = std::chrono::steady_clock::now();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            RecordStall(&WriteStallStats::slowdowns, start);
            continue;
        }
        if (full.empty()) {
            if (!holding_oldest_wal.empty()) {
                Logf(log(), "Live WALs reached %llu bytes: freezing %zu column families that hold the oldest one",
                     static_cast<unsigned long long>(wal_bytes), holding_oldest_wal.size());
                SwitchMemTablesLocked(&holding_oldest_wal);
                ScheduleBackgroundWork();
            }
            if (!slowed_down) SetStallCondition(WriteStallCondition::kNormal);
            return;
        }
        const bool too_many_imm = full_has_too_many_imm;
        const bool too_many_l0 = num_l0 >= static_cast<size_t>(mo.level0_stop_writes_trigger);
        if (!too_many_imm && !too_many_l0) {
            full.insert(full.end(), holding_oldest_wal.begin(), holding_oldest_wal.end());
            SwitchMemTablesLocked(&full);
            ScheduleBackgroundWork();
            if (!slowed_down) SetStallCondition(WriteStallCondition::kNormal);
            return;
        }
        SetStallCondition(WriteStallCondition::kStopped);

        // Stop: wait for the background threads to flush or compact.
        if (!retried) {
            Logf(log(), "Stalling writes: %s (%zu memtables waiting, %zu L0 tables or sorted runs)",
                 too_many_imm ? "too many memtables waiting to flush" : "too many L0 tables", num_imm, num_l0);
        }
        // Progress: fewer memtables waiting, or the fullest L0 shrank.
        auto counts = [&] {
            size_t imm = 0;
            size_t l0 = 0;
            for (const auto& [cfd, cm] : cfs) {
                imm += cfd->imm.size();
                l0 = std::max(l0, StallCount(*cfd->current, cm));
            }
            return std::pair{imm, l0};
        };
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
            ++bg_epoch_;  // failures of units that started before this don't count
            compactions_paused_ = false;  // retry a failed compaction too
            bg_work_requested_ = true;
            state_changed_.notify_all();
        }
        const auto start = std::chrono::steady_clock::now();
        // (No column family can be dropped meanwhile: that takes writer_mutex_.)
        state_changed_.wait(lock, [&] {
            const auto [imm, l0] = counts();
            return write_failed_.load() || shutting_down_ || bg_error_ != nullptr || imm < num_imm || l0 < num_l0 ||
                   (!bg_work_requested_ && bg_active_ == 0 && foreground_work_ == 0);
        });
        const auto [imm_now, l0_now] = counts();
        if (imm_now < num_imm || l0_now < num_l0) {
            retried = false;  // progress: a later stall may retry again
        }
        lock.unlock();
        RecordStall(&WriteStallStats::stops, start);
    }
}

void DB::RecordStall(uint64_t WriteStallStats::*counter, std::chrono::steady_clock::time_point start) {
    const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start);
    std::unique_lock lock(mutex_);
    if (counter != nullptr) ++(stall_stats_.*counter);
    stall_stats_.stall_micros += static_cast<uint64_t>(micros.count());
}

void DB::Write(const WriteOptions& options, const WriteBatch& batch) {
    if (const size_t ts_size = sstable::TimestampSize(cmp_); ts_size > 0) {
        batch.ForEach([&](uint32_t, ValueType type, std::string_view key, std::string_view value) {
            if (type == ValueType::kTypeSingleDeletion) {
                throw std::invalid_argument("SingleDelete doesn't support user-defined timestamps");
            }
            if (key.size() < ts_size) throw std::invalid_argument("a key without a timestamp in a batch");
            if (type == ValueType::kTypeRangeDeletion) {
                // begin|ts -> end|max (WriteBatch::DeleteRange with a timestamp).
                if (value.size() < ts_size || sstable::DecodeTimestamp(value.substr(value.size() - ts_size)) != UINT64_MAX) {
                    throw std::invalid_argument("a DeleteRange with timestamps must end at the maximum timestamp "
                                                "(use WriteBatch::DeleteRange with a timestamp)");
                }
                if (sstable::StripTimestamp(key, ts_size) > sstable::StripTimestamp(value, ts_size)) {
                    throw std::invalid_argument("DeleteRange: begin > end");
                }
            }
        });
    }
    WriteImpl(options, batch, nullptr);
}

void DB::RequireTimestamps(bool with, const char* what) const {
    const bool has = sstable::TimestampSize(cmp_) > 0;
    if (with && !has) throw std::invalid_argument(std::string(what) + " with a timestamp needs a comparator with timestamps");
    if (!with && has) throw std::invalid_argument(std::string(what) + " needs a timestamp: the comparator has them");
}

void DB::Put(const WriteOptions& options, std::string_view key, uint64_t ts, std::string_view value) {
    Put(options, nullptr, key, ts, value);
}

void DB::Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
             std::string_view value) {
    RequireTimestamps(true, "Put");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(key, value);
    WriteBatch batch;
    batch.Put(&cfd->handle, key, ts, value);
    WriteImpl(options, batch, nullptr);
}

void DB::Delete(const WriteOptions& options, std::string_view key, uint64_t ts) {
    Delete(options, nullptr, key, ts);
}

void DB::Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts) {
    RequireTimestamps(true, "Delete");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(key, {});
    WriteBatch batch;
    batch.Delete(&cfd->handle, key, ts);
    WriteImpl(options, batch, nullptr);
}

void DB::Merge(const WriteOptions& options, std::string_view key, uint64_t ts, std::string_view operand) {
    Merge(options, nullptr, key, ts, operand);
}

void DB::Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
               std::string_view operand) {
    RequireTimestamps(true, "Merge");
    const ColumnFamilyData* cfd = Cfd(column_family);
    if (!cfd->options.merge_operator) {
        throw std::logic_error("DB::Merge needs a merge operator (column family '" + cfd->name + "')");
    }
    CheckSizes(key, operand);
    WriteBatch batch;
    batch.Merge(&cfd->handle, key, ts, operand);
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

void DB::WriteTwoPhase(const WriteOptions& options, TwoPhaseOp op, std::string_view name, const WriteBatch& batch) {
    if (options.disable_wal) throw std::invalid_argument("two-phase commit needs the WAL (disable_wal is set)");
    if (name.empty()) throw std::invalid_argument("two-phase commit needs a transaction name");
    const PendingWrite::TwoPhase two_phase{op, name};
    static const WriteBatch kEmpty;
    WriteImpl(options, op == TwoPhaseOp::kRollback ? kEmpty : batch, nullptr, &two_phase);
}

std::vector<DB::RecoveredTransaction> DB::TakeRecoveredTransactions() {
    std::lock_guard writer(writer_mutex_);
    return std::exchange(recovered_transactions_, {});
}

size_t DB::NumPreparedTransactions() const {
    std::lock_guard writer(writer_mutex_);
    return prepared_.size();
}

void DB::LogPreparedLocked(WalWriter& wal) {
    if (prepared_.empty()) return;
    for (const auto& [name, batch] : prepared_) wal.AddNamedBatch(wal::kPrepareRecordType, 0, name, batch);
    wal.Sync();
}

void DB::WriteImpl(const WriteOptions& options, const WriteBatch& batch, const std::function<void()>* validate,
                   const PendingWrite::TwoPhase* two_phase) {
    ThrowIfNotWritable();
    if (batch.Empty() && two_phase == nullptr) {
        return;
    }
    CheckBatchSize(batch.ApproximateSize());
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kWrite, start); }};

    PendingWrite self(&batch, options.sync, options.disable_wal, validate);
    self.two_phase = two_phase;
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

namespace {
// Whether every column family `batch` writes to is live (cfs_ readable).
template <typename Map>
bool HasColumnFamilies(const Map& cfs, const WriteBatch& batch) {
    for (uint32_t id : batch.ColumnFamilies()) {
        if (!cfs.contains(id)) return false;
    }
    return true;
}
}  // namespace

std::vector<DB::PendingWrite*> DB::CommitGroupLocked(PendingWrite* self) {
    if (!HasColumnFamilies(cfs_, *self->batch)) {
        throw std::invalid_argument("write batch updates a column family that does not exist (dropped?)");
    }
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
    if (self->two_phase != nullptr) return CommitTwoPhaseLocked(self);
    {
        std::lock_guard queue(queue_mutex_);
        for (size_t i = 1; i < writers_.size(); ++i) {
            PendingWrite* w = writers_[i];
            if (w->sync && !self->sync) break;
            if (w->validate != nullptr || w->two_phase != nullptr) break;
            if (w->disable_wal != self->disable_wal) break;  // a group is logged as one record, or not at all
            if (!HasColumnFamilies(cfs_, *w->batch)) break;  // it fails on its own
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
    uint64_t wal_file_bytes = 0;
    try {
        if (!self->disable_wal) {
            FaultPoint("write:wal_append");  // an injected error here is a failed WAL append
            const uint64_t wal_before = wal_->size();
            wal_->AddBatch(first, *combined);
            wal_file_bytes = wal_->size() - wal_before;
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
    ColumnFamilyData* cfd = default_cf_;
    combined->ForEach([&](uint32_t cf, ValueType type, std::string_view key, std::string_view value) {
        if (cf != cfd->id) cfd = cfs_.at(cf).get();
        cfd->mem->Add(seq++, type, key, value);
    });
    last_sequence_ = seq - 1;
    write_stats_.writes += group.size();
    write_stats_.updates += combined->Count();
    write_stats_.groups += self->disable_wal ? 0 : 1;
    write_stats_.wal_syncs += self->sync ? 1 : 0;
    write_stats_.wal_bytes += self->disable_wal ? 0 : combined->ApproximateSize();
    write_stats_.wal_file_bytes += wal_file_bytes;
    return group;
}

// A two-phase commit write (WriteTwoPhase), always alone in its group.
std::vector<DB::PendingWrite*> DB::CommitTwoPhaseLocked(PendingWrite* self) {
    const PendingWrite::TwoPhase& tp = *self->two_phase;
    const WriteBatch& batch = *self->batch;
    auto it = std::find_if(prepared_.begin(), prepared_.end(), [&](const auto& p) { return p.first == tp.name; });
    if (tp.op == TwoPhaseOp::kPrepare && it != prepared_.end()) {
        throw std::invalid_argument("a transaction named '" + std::string(tp.name) + "' is already prepared");
    }
    if (tp.op != TwoPhaseOp::kPrepare && it == prepared_.end()) {
        throw std::logic_error("no prepared transaction named '" + std::string(tp.name) + "'");
    }
    SequenceNumber first = 0;
    if (tp.op == TwoPhaseOp::kCommit) {
        std::shared_lock lock(mutex_);
        first = last_sequence_ + 1;
    }
    if (!batch.Empty() && batch.Count() - 1 > kMaxSequenceNumber - first) {
        throw std::overflow_error("sequence numbers exhausted");
    }
    const uint8_t type = tp.op == TwoPhaseOp::kPrepare  ? wal::kPrepareRecordType
                         : tp.op == TwoPhaseOp::kCommit ? wal::kCommitRecordType
                                                        : wal::kRollbackRecordType;
    const uint64_t wal_before = wal_->size();
    try {
        FaultPoint("write:wal_append");
        wal_->AddNamedBatch(type, tp.op == TwoPhaseOp::kCommit && !batch.Empty() ? first : 0, tp.name, batch);
        if (self->sync) wal_->Sync();
    } catch (...) {
        MarkReadOnly("WAL write failed: " + DescribeCurrentException());
        throw;
    }
    if (tp.op == TwoPhaseOp::kPrepare) {
        prepared_.emplace_back(std::string(tp.name), batch);
    } else {
        prepared_.erase(it);
    }
    std::unique_lock lock(mutex_);
    if (tp.op == TwoPhaseOp::kCommit && !batch.Empty()) {
        SequenceNumber seq = first;
        ColumnFamilyData* cfd = default_cf_;
        batch.ForEach([&](uint32_t cf, ValueType vt, std::string_view key, std::string_view value) {
            if (cf != cfd->id) cfd = cfs_.at(cf).get();
            cfd->mem->Add(seq++, vt, key, value);
        });
        last_sequence_ = seq - 1;
        write_stats_.updates += batch.Count();
    }
    write_stats_.writes += 1;
    write_stats_.groups += 1;
    write_stats_.wal_syncs += self->sync ? 1 : 0;
    write_stats_.wal_bytes += batch.ApproximateSize();
    write_stats_.wal_file_bytes += wal_->size() - wal_before;
    return {self};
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
        bg_threads_.emplace_back([this, i] { BackgroundLoop(/*periodic=*/i == 0); });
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

void DB::MarkRecompress(const ColumnFamilyData& cfd, const Version& version, Compaction& c) const {
    if (!c.IsTrivialMove()) return;
    if (c.inputs[0][0]->info.path_id != PathIdForLevel(c.output_level)) {
        c.recompress = true;  // its level lives in another path (Options::db_paths): rewrite it there
        return;
    }
    if (c.output_level > 0 && c.output_level + 1 < kNumLevels) {
        // Moved as is, a table that overlaps too much of the level below
        // would drag all of it into its next compaction: rewrite it, cut
        // into pieces (max_grandparent_overlap_bytes).
        uint64_t limit = 0;
        {
            std::lock_guard lock(mutable_mutex_);
            const CompactionOptions& co = cfd.mutable_options.compaction;
            limit = co.max_grandparent_overlap_bytes != 0 ? co.max_grandparent_overlap_bytes : 10 * co.target_file_size;
        }
        const FileMeta& f = *c.inputs[0][0];
        uint64_t overlap = 0;
        for (const FileRef& g : version.Overlapping(c.output_level + 1, f.smallest_user_key(), f.largest_user_key())) {
            overlap += g->info.file_size;
        }
        if (limit != UINT64_MAX && overlap > limit) {
            c.recompress = true;
            return;
        }
    }
    {
        // Only when levels use different codecs: a plain change of
        // table_options.compression doesn't rewrite old tables.
        std::lock_guard lock(mutable_mutex_);
        const CompactionOptions& co = cfd.mutable_options.compaction;
        if (co.compression_per_level.empty() && !co.bottommost_compression) return;
    }
    const bool bottommost = c.output_level >= version.MaxLevelWithFiles();
    const sstable::Options target = TableOptionsForLevel(cfd, c.output_level, bottommost);
    const auto table = c.inputs[0][0]->table();
    const auto& props = table->Properties();
    auto codec = props.find(sstable::kPropCompression);
    // Tables from builds that didn't record their codec are left as they
    // are (moved), rather than rewriting every one of them.
    if (codec != props.end() && codec->second != sstable::CompressionName(target.compression)) {
        c.recompress = true;
    }
}

sstable::Options DB::TableOptionsForLevel(const ColumnFamilyData& cfd, int level, bool bottommost) const {
    sstable::Options out = cfd.table_options;
    std::lock_guard lock(mutable_mutex_);
    out.compression = CompressionForLevel(cfd.mutable_options.compaction, out.compression, level, bottommost);
    return out;
}

uint64_t DB::NowSeconds() const {
    if (options_.now_seconds) return options_.now_seconds();
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                         std::chrono::system_clock::now().time_since_epoch())
                                         .count());
}

bool DB::ShuttingDown() const {
    std::shared_lock lock(mutex_);
    return shutting_down_;
}

void DB::BackgroundLoop(bool periodic) {
    const auto interval = options_.periodic_work_interval;
    for (;;) {
        uint64_t epoch = 0;
        {
            std::unique_lock lock(mutex_);
            auto ready = [&] { return bg_work_requested_ || shutting_down_; };
            if (periodic && interval.count() > 0) {
                // One thread also wakes on a timer: FIFO TTLs expire with no
                // write to notice them.
                if (!state_changed_.wait_for(lock, interval, ready)) bg_work_requested_ = true;
            } else {
                state_changed_.wait(lock, ready);
            }
            if (shutting_down_) {
                return;
            }
            bg_work_requested_ = false;
            ++bg_active_;
            epoch = bg_epoch_;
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
                // WaitForBackgroundWork() report it. Not if a stalled writer
                // asked for a retry after this unit started: the failure is
                // older than the retry, which must get its own chance.
                // Moved, not copied: this thread must hold no reference to
                // the exception once it lets go of mutex_ (the refcount is
                // invisible to TSan, and a stalled writer may be reading it).
                if (epoch == bg_epoch_) {
                    bg_error_ = std::move(error);
                } else {
                    error = nullptr;
                    bg_work_requested_ = true;  // run the retry
                }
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
    if (options_.wal_ttl_seconds > 0) PurgeWalArchive();
    {
        std::unique_lock flush(flush_mutex_, std::try_to_lock);
        if (flush.owns_lock()) {
            bool has_imm = false;
            {
                std::shared_lock lock(mutex_);
                for (const auto& [id, cfd] : cfs_) has_imm |= !cfd->imm.empty();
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
    std::unique_lock work(work_mutex_);
    if (manual_compactions_ > 0 || compactions_paused_ ||
        running_compactions_ >= static_cast<size_t>(mo.max_background_compactions)) {
        return false;
    }
    auto picked = PickCompactionLocked();
    if (!picked) {
        return false;
    }
    ScheduleBackgroundWork();
    return CompactOrCount(work, *picked->first, picked->second);
}

// The most urgent compaction of any column family: column families are
// tried in order of their most urgent level's score (universal style:
// whether it needs one at all), and each picks what doesn't conflict with
// its own running compactions.
std::optional<std::pair<ColumnFamilyData*, Compaction>> DB::PickCompactionLocked() {
    std::vector<std::pair<ColumnFamilyData*, MutableColumnFamilyOptions>> cfs;
    {
        std::lock_guard lock(mutable_mutex_);
        for (const auto& [id, cfd] : cfs_) {
            if (!cfd->mutable_options.disable_auto_compactions) cfs.emplace_back(cfd.get(), cfd->mutable_options);
        }
    }
    std::vector<std::tuple<double, ColumnFamilyData*, const MutableColumnFamilyOptions*>> ranked;
    for (const auto& [cfd, cm] : cfs) {
        std::shared_ptr<const Version> version;
        {
            std::shared_lock lock(mutex_);
            version = cfd->current;
        }
        double score = 0;
        if (cm.compaction.style == CompactionStyle::kUniversal) {
            score = static_cast<double>(SortedRuns(*version).size()) /
                    static_cast<double>(std::max(2, cm.compaction.level0_file_num_compaction_trigger));
        } else if (cm.compaction.style == CompactionStyle::kFifo) {
            uint64_t bytes = 0;
            for (int level = 0; level < kNumLevels; ++level) bytes += version->LevelBytes(level);
            score = static_cast<double>(bytes) / static_cast<double>(cm.compaction.fifo.max_table_files_size);
        } else {
            for (int level = 0; level < kNumLevels - 1; ++level) {
                score = std::max(score, LevelScore(*version, cm.compaction, level, &cfd->compactions));
            }
        }
        ranked.emplace_back(score, cfd, &cm);
    }
    std::stable_sort(ranked.begin(), ranked.end(),
                     [](const auto& a, const auto& b) { return std::get<0>(a) > std::get<0>(b); });
    for (const auto& [score, cfd, cm] : ranked) {
        const int limit = cm->compaction.max_concurrent_compactions;
        if (limit > 0 && cfd->compactions.size() >= static_cast<size_t>(limit)) continue;
        std::shared_ptr<const Version> version;
        {
            std::shared_lock lock(mutex_);
            version = cfd->current;
        }
        std::optional<Compaction> c;
        if (cm->compaction.style == CompactionStyle::kUniversal) {
            c = PickUniversalCompaction(*version, cm->compaction, &cfd->compactions);
        } else if (cm->compaction.style == CompactionStyle::kFifo) {
            c = PickFifoCompaction(*version, cm->compaction, NowSeconds(), &cfd->compactions);
        } else {
            c = PickCompaction(*version, cm->compaction, cfd->compact_pointers, &cfd->compactions);
            // Nothing is over budget: rewrite what is past its age.
            if (!c && cm->compaction.periodic_compaction_seconds > 0) {
                c = PickPeriodicCompaction(*version, cm->compaction, NowSeconds(), &cfd->compactions);
            }
            // Or move down tables that are mostly tombstones.
            if (!c && cm->compaction.deletion_trigger_ratio > 0) {
                c = PickDeletionTriggeredCompaction(*version, cm->compaction, &cfd->compactions);
            }
        }
        // Nothing is due: collect blob files that are mostly garbage.
        const bool universal = cm->compaction.style == CompactionStyle::kUniversal;
        if (!c && cm->compaction.style != CompactionStyle::kFifo && cm->blob.gc_force_threshold < 1.0 &&
            (!universal || cfd->compactions.empty())) {
            c = PickBlobGcCompaction(*version, cm->blob.gc_force_threshold, universal, &cfd->compactions);
        }
        if (c) {
            c->column_family = cfd->id;
            MarkRecompress(*cfd, *version, *c);
            return std::pair{cfd, std::move(*c)};
        }
    }
    return std::nullopt;
}

void DB::Put(const WriteOptions& options, std::string_view key, std::string_view value) {
    Put(options, nullptr, key, value);
}

void DB::Delete(const WriteOptions& options, std::string_view key) {
    Delete(options, nullptr, key);
}

void DB::SingleDelete(const WriteOptions& options, std::string_view key) {
    SingleDelete(options, nullptr, key);
}

void DB::SingleDelete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key) {
    RequireTimestamps(false, "SingleDelete");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(key, {});
    WriteBatch batch;
    batch.SingleDelete(&cfd->handle, key);
    Write(options, batch);
}

void DB::Merge(const WriteOptions& options, std::string_view key, std::string_view operand) {
    Merge(options, nullptr, key, operand);
}

void DB::DeleteRange(const WriteOptions& options, std::string_view begin, std::string_view end) {
    DeleteRange(options, nullptr, begin, end);
}

void DB::Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
             std::string_view value) {
    RequireTimestamps(false, "Put");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(key, value);
    WriteBatch batch;
    batch.Put(&cfd->handle, key, value);
    Write(options, batch);
}

void DB::Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key) {
    RequireTimestamps(false, "Delete");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(key, {});
    WriteBatch batch;
    batch.Delete(&cfd->handle, key);
    Write(options, batch);
}

void DB::Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
               std::string_view operand) {
    RequireTimestamps(false, "Merge");
    const ColumnFamilyData* cfd = Cfd(column_family);
    if (!cfd->options.merge_operator) {
        throw std::logic_error("DB::Merge needs a merge operator (column family '" + cfd->name + "')");
    }
    CheckSizes(key, operand);
    WriteBatch batch;
    batch.Merge(&cfd->handle, key, operand);
    Write(options, batch);
}

void DB::DeleteRange(const WriteOptions& options, std::string_view begin, std::string_view end, uint64_t ts) {
    DeleteRange(options, nullptr, begin, end, ts);
}

void DB::DeleteRange(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view begin,
                     std::string_view end, uint64_t ts) {
    RequireTimestamps(true, "DeleteRange");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(begin, end);
    if (begin > end) throw std::invalid_argument("DeleteRange: begin > end");  // keys order bytewise
    if (begin == end) return;
    WriteBatch batch;
    batch.DeleteRange(&cfd->handle, begin, end, ts);
    WriteImpl(options, batch, nullptr);
}

void DB::DeleteRange(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view begin,
                     std::string_view end) {
    RequireTimestamps(false, "DeleteRange");
    const ColumnFamilyData* cfd = Cfd(column_family);
    CheckSizes(begin, end);
    if (sstable::CompareUserKeys(cmp_, begin, end) > 0) throw std::invalid_argument("DeleteRange: begin > end");
    if (begin == end) return;
    WriteBatch batch;
    batch.DeleteRange(&cfd->handle, begin, end);
    Write(options, batch);
}

// Takes references under mutex_; reads then go on without it: memtables are
// safe for lock-free readers and the Version is immutable, so a slow table
// read never holds up a writer.
DB::ReadView DB::GetReadView(const ReadOptions& options, const ColumnFamilyData& cfd) const {
    ReadView view;
    if (const size_t ts_size = sstable::TimestampSize(cmp_); ts_size > 0) {
        const uint64_t ts = options.timestamp.value_or(UINT64_MAX);
        uint64_t low = 0;
        {
            std::lock_guard lock(mutable_mutex_);
            low = cfd.mutable_options.compaction.full_history_ts_low;
        }
        if (ts < low) {
            throw std::invalid_argument("read timestamp " + std::to_string(ts) + " is below full_history_ts_low " +
                                        std::to_string(low) + ": that history may be gone");
        }
        view.ts_suffix = sstable::EncodeTimestamp(ts);
    } else if (options.timestamp) {
        throw std::invalid_argument("ReadOptions::timestamp needs a comparator with timestamps");
    }
    std::shared_lock lock(mutex_);
    view.snapshot = options.snapshot.value_or(last_sequence_);
    view.memtables.reserve(1 + cfd.imm.size());
    view.memtables.push_back(cfd.mem);
    for (auto it = cfd.imm.rbegin(); it != cfd.imm.rend(); ++it) view.memtables.push_back(it->mem);
    view.version = cfd.current;
    return view;
}

std::optional<std::string> DB::LookupKey(const ColumnFamilyData& cfd, const ReadView& view, std::string_view key,
                                         bool fill_cache, LookupMemo* memo) const {
    const std::string lookup_key = view.ts_suffix.empty() ? std::string() : view.LookupKeyFor(key);
    LookupState state(view.ts_suffix.empty() ? key : std::string_view(lookup_key), view.snapshot,
                      cfd.options.merge_operator.get(), &blob_resolver_);
    RunLookup(view, state, fill_cache, memo);
    return state.Result();
}

void DB::RunLookup(const ReadView& view, LookupState& state, bool fill_cache, LookupMemo* memo) const {
    const std::string_view key = state.key();
    for (const auto& mem : view.memtables) {
        state.AddCoveringTombstone(mem->MaxCoveringTombstone(key, view.snapshot));
        mem->ForEachVersion(key, view.snapshot, [&](ValueType type, SequenceNumber seq, std::string_view value) {
            return state.AddVersion(type, seq, value);
        });
        if (state.EndSource()) return;
    }
    view.version->Lookup(state, fill_cache, row_cache_ref_.cache != nullptr ? &row_cache_ref_ : nullptr, memo);
    state.Finalize();
}

void DB::PutEntity(const WriteOptions& options, std::string_view key, const WideColumns& columns) {
    PutEntity(options, nullptr, key, columns);
}

void DB::PutEntity(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                   const WideColumns& columns) {
    RequireTimestamps(false, "PutEntity");
    const ColumnFamilyData* cfd = Cfd(column_family);
    WriteBatch batch;
    batch.PutEntity(&cfd->handle, key, columns);
    CheckSizes(key, {});
    Write(options, batch);
}

std::optional<WideColumns> DB::GetEntity(const ReadOptions& options, std::string_view key) const {
    return GetEntity(options, nullptr, key);
}

std::optional<WideColumns> DB::GetEntity(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                         std::string_view key) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kGet, start); }};
    const ReadView view = GetReadView(options, cfd);
    const std::string lookup_key = view.LookupKeyFor(key);
    LookupState state(lookup_key, view.snapshot, cfd.options.merge_operator.get(), &blob_resolver_);
    RunLookup(view, state, options.fill_cache);
    if (state.Entity()) return DecodeWideColumns(*state.Entity());
    if (auto value = state.Result()) return WideColumns{{kDefaultWideColumnName, std::move(*value)}};
    return std::nullopt;
}

std::optional<DB::MergeOperands> DB::GetMergeOperands(const ReadOptions& options, std::string_view key) const {
    return GetMergeOperands(options, nullptr, key);
}

std::optional<DB::MergeOperands> DB::GetMergeOperands(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                      std::string_view key) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    const ReadView view = GetReadView(options, cfd);
    const std::string lookup_key = view.LookupKeyFor(key);
    LookupState state(lookup_key, view.snapshot, nullptr, &blob_resolver_);
    state.KeepOperands();
    RunLookup(view, state, options.fill_cache);
    if (!state.Found()) return std::nullopt;
    return MergeOperands{state.Result(), state.Operands()};
}

SequenceNumber DB::NewestSequenceForKey(const ColumnFamilyData& cfd, std::string_view key, uint64_t max_ts) const {
    const ReadView view = GetReadView(ReadOptions{}, cfd);
    // With timestamps: the versions of `key` at or below max_ts, i.e. the
    // internal keys from key|max_ts down to key|0.
    const bool ts = sstable::TimestampSize(cmp_) > 0;
    const std::string first = ts ? WriteBatch::WithTimestamp(key, max_ts) : std::string(key);
    const std::string last = ts ? WriteBatch::WithTimestamp(key, 0) : std::string(key);
    SequenceNumber newest = 0;
    for (const auto& mem : view.memtables) {
        newest = std::max(newest, mem->MaxCoveringTombstone(first, view.snapshot));
        const bool found = mem->ForEachVersion(first, view.snapshot, [&](ValueType, SequenceNumber seq, std::string_view) {
            newest = std::max(newest, seq);
            return true;
        });
        if (found) return newest;  // older sources only hold older entries
    }
    return std::max(newest, view.version->NewestSequence(first, last, true));
}

std::optional<std::string> DB::Get(const ReadOptions& options, std::string_view key) const {
    return Get(options, nullptr, key);
}

std::optional<std::string> DB::Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                   std::string_view key) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kGet, start); }};
    return LookupKey(cfd, GetReadView(options, cfd), key, options.fill_cache);
}

HistogramData DB::GetLatency(LatencyType type) const {
    return latency_.at(static_cast<size_t>(type)).Snapshot();
}

std::vector<std::optional<std::string>> DB::MultiGet(const ReadOptions& options,
                                                     const std::vector<std::string_view>& keys) const {
    return MultiGet(options, nullptr, keys);
}

std::vector<std::optional<std::string>> DB::MultiGet(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                     const std::vector<std::string_view>& keys) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::vector<std::optional<std::string>> out(keys.size());
    if (keys.empty()) return out;
    const auto start = std::chrono::steady_clock::now();
    ScopeExit record{[&] { RecordLatency(LatencyType::kMultiGet, start); }};
    const ReadView view = GetReadView(options, cfd);
    std::vector<size_t> order(keys.size());
    for (size_t i = 0; i < order.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(),
              [&](size_t a, size_t b) { return sstable::CompareUserKeys(KeyComparator(), keys[a], keys[b]) < 0; });
    LookupMemo memo;  // in key order, neighbours often share a data block
    for (size_t n = 0; n < order.size(); ++n) {
        const size_t i = order[n];
        if (n > 0 && keys[order[n - 1]] == keys[i]) {
            out[i] = out[order[n - 1]];
            continue;
        }
        out[i] = LookupKey(cfd, view, keys[i], options.fill_cache, &memo);
    }
    return out;
}

std::unique_ptr<DBIterator> DB::NewIterator(const ReadOptions& options) const {
    return NewIterator(options, nullptr);
}

std::unique_ptr<DBIterator> DB::NewIterator(const ReadOptions& options, ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    ReadView view = GetReadView(options, cfd);
    auto it = NewDBIterator(view.memtables, view.version, view.snapshot, options.lower_bound, options.upper_bound,
                            cmp_, options.fill_cache, options_.table_options.prefix_extractor, options.prefix_same_as_start,
                            cfd.options.merge_operator,
                            &blob_resolver_,
                            options.readahead_size, options.timestamp);
    if (!options.snapshot) {
        it->SetRefresher([alive = std::weak_ptr<const DB* const>(alive_), options, column_family] {
            const auto db = alive.lock();
            if (!db) throw std::logic_error("DBIterator::Refresh after its DB was closed");
            return (*db)->NewIterator(options, column_family);
        });
    }
    return it;
}

SequenceNumber DB::LastSequence() const {
    std::shared_lock lock(mutex_);
    return last_sequence_;
}

size_t DB::NumImmutableMemTables(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    return cfd.imm.size();
}

size_t DB::ActiveMemTableUsage(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    return cfd.mem->ApproximateMemoryUsage();
}

uint64_t DB::CurrentLogNumber() const {
    std::shared_lock lock(mutex_);
    return log_number_;
}

uint64_t DB::MinLogNumber() const {
    std::lock_guard work(work_mutex_);
    return version_.MinLogNumber();
}

size_t DB::NumTableFiles(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    return cfd.current->TotalFiles();
}

std::vector<uint64_t> DB::TableFileNumbers(ColumnFamilyHandle* column_family) const {
    std::vector<uint64_t> out;
    for (const auto& info : LiveTableInfos(column_family)) out.push_back(info.number);
    return out;
}

std::vector<TableFileInfo> DB::LiveTableInfos(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    std::vector<TableFileInfo> out;
    for (const auto& level : cfd.current->levels) {
        for (const FileRef& f : level) out.push_back(f->info);
    }
    return out;
}

size_t DB::NumFilesAtLevel(int level, ColumnFamilyHandle* column_family) const {
    if (level < 0 || level >= kNumLevels) throw std::out_of_range("level");
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    return cfd.current->NumFiles(level);
}

uint64_t DB::BytesAtLevel(int level, ColumnFamilyHandle* column_family) const {
    if (level < 0 || level >= kNumLevels) throw std::out_of_range("level");
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    return cfd.current->LevelBytes(level);
}

std::string DB::LevelSummary(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_lock lock(mutex_);
    const int max_level = std::max(0, cfd.current->MaxLevelWithFiles());
    std::string out;
    for (int level = 0; level <= max_level; ++level) {
        if (level > 0) out += ' ';
        out += std::to_string(cfd.current->NumFiles(level));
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
    std::unique_lock work(work_mutex_);
    // Each compaction moves data down and out of an over-budget level, so
    // this terminates; the cap only guards against a bug spinning forever.
    for (int i = 0; i < 1000; ++i) {
        if (manual_compactions_ > 0 || compactions_paused_) {
            return;
        }
        auto picked = PickCompactionLocked();
        if (!picked || !CompactOrCount(work, *picked->first, picked->second)) {
            return;
        }
    }
}

bool DB::CompactOrCount(std::unique_lock<std::mutex>& work, ColumnFamilyData& cfd, const Compaction& c) {
    try {
        RunCompactionLocked(work, cfd, c);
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
void DB::RunCompactionLocked(std::unique_lock<std::mutex>& work, ColumnFamilyData& cfd, const Compaction& c,
                             bool manual) {
    const auto start = std::chrono::steady_clock::now();
    VersionEdit edit;
    std::vector<FileRef> added;
    CompactionResult result;
    std::vector<std::string> subcompactions;  // split points, if it ran in pieces

    // Releases the inputs (with work_mutex_ held) however this ends.
    cfd.compactions.Add(c);
    ++running_compactions_;
    struct Release {
        DB& db;
        ColumnFamilyData& cfd;
        std::unique_lock<std::mutex>& work;
        const Compaction& c;
        ~Release() {
            if (!work.owns_lock()) work.lock();
            cfd.compactions.Remove(c);
            --db.running_compactions_;
            db.work_cv_.notify_all();
        }
    } release{*this, cfd, work, c};

    // Outputs are written before the inputs go: room for up to their size.
    if (sfm_ && !c.deletion && !c.IsTrivialMove()) sfm_->CheckRoomForCompaction(c.InputBytes());

    if (c.deletion) {
        // FIFO: the tables just leave the version.
        for (const FileRef& f : c.inputs[0]) edit.DeleteFile(f->info.number);
    } else if (c.IsTrivialMove()) {
        TableFileInfo moved = c.inputs[0][0]->info;
        edit.DeleteFile(moved.number);
        moved.level = c.output_level;
        edit.AddFile(moved);
        const FileMeta& source = *c.inputs[0][0];
        added.push_back(std::make_shared<const FileMeta>(
                FileMeta{moved, source.pinned_table, source.table_cache, source.lifetime, source.blob_files,
                         source.file_path, source.cmp}));
    } else {
        // Step 1.
        const std::shared_ptr<const Version> base = cfd.current;
        std::vector<SequenceNumber> snapshots = LiveSnapshotSequences();
        uint64_t target_file_size = 0;
        uint64_t max_grandparent_overlap = 0;
        int max_subcompactions = 1;
        bool record_write_time = false;
        std::optional<uint64_t> full_history_ts_low;
        {
            std::lock_guard lock(mutable_mutex_);
            if (const uint64_t low = cfd.mutable_options.compaction.full_history_ts_low; low > 0) {
                full_history_ts_low = low;
            }
            target_file_size = cfd.mutable_options.compaction.target_file_size;
            const uint64_t limit = cfd.mutable_options.compaction.max_grandparent_overlap_bytes;
            max_grandparent_overlap = limit == UINT64_MAX ? 0 : limit != 0 ? limit : 10 * target_file_size;
            record_write_time = cfd.mutable_options.compaction.periodic_compaction_seconds > 0;
            max_subcompactions = mutable_.max_subcompactions;
        }
        BlobSettings blob_settings = BlobSettingsFor(cfd, base.get());
        blob_settings.relocate_files = c.blob_gc_files;
        work.unlock();
        subcompactions = SubcompactionBoundaries(c, static_cast<size_t>(max_subcompactions), target_file_size);
        // Nothing below the output: the bottommost codec applies.
        const bool bottommost = c.output_level > 0 && c.output_level >= base->MaxLevelWithFiles();
        result = RunSubcompactions(c, *base, snapshots, TableDir(PathIdForLevel(c.output_level)),
                                   TableOptionsForLevel(cfd, c.output_level, bottommost),
                                   target_file_size,
                                   [this] { return next_file_number_++; }, [this] { return ShuttingDown(); },
                                   CompactionHooks{cfd.options.merge_operator.get(),
                                                   cfd.options.compaction_filter.get(), options_.rate_limiter,
                                                   &blob_settings, options_.compaction_readahead_size,
                                                   max_grandparent_overlap, full_history_ts_low},
                                   subcompactions);
        FaultPoint("compaction:after_tables_written");
        try {
            for (const auto& which : c.inputs) {
                for (const FileRef& f : which) edit.DeleteFile(f->info.number);
            }
            // Outputs hold data as old as the oldest input (for FIFO's TTL
            // after a change of style).
            uint64_t creation_time = 0;
            for (const auto& which : c.inputs) {
                for (const FileRef& f : which) {
                    if (f->info.creation_time != 0 && (creation_time == 0 || f->info.creation_time < creation_time)) {
                        creation_time = f->info.creation_time;
                    }
                }
            }
            const uint64_t now = NowSeconds();
            if (creation_time == 0) creation_time = now;
            for (size_t i = 0; i < result.outputs.size(); ++i) {
                const auto& meta = result.outputs[i];
                TableFileInfo out = TableFileInfo::FromMeta(meta, c.output_level, cfd.id, creation_time);
                out.path_id = PathIdForLevel(c.output_level);
                if (record_write_time && now != creation_time) out.write_time = now;
                if (options_.file_checksums) out.file_checksum = meta.file_checksum;
                if (CountsDeletions(cfd)) out.num_deletions = meta.num_deletions;
                out.blob_files = result.output_blob_refs.at(i).files;
                out.blob_bytes = result.output_blob_refs.at(i).bytes;
                added.push_back(OpenTable(out));
                if (options_.paranoid_checks) {
                    added.back()->table()->VerifyChecksums();
                }
                edit.AddFile(added.back()->info);
            }
            work.lock();
            // Validate before committing: the new version must keep the
            // level invariants.
            (void)cfd.current->Apply(edit.deleted_files, added);
        } catch (...) {
            for (const auto& meta : result.outputs) {
                std::error_code ec;
                std::filesystem::remove(meta.path, ec);
            }
            for (const auto& b : result.blob_outputs) {
                std::error_code ec;
                std::filesystem::remove(blob::BlobFileName(dir_, b.number), ec);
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
        cfd.current = cfd.current->Apply(edit.deleted_files, added);
        if (c.deletion) {
            ++stats_.fifo_deletions;
            stats_.tables_deleted += c.inputs[0].size();
        } else if (c.IsTrivialMove()) {
            ++stats_.trivial_moves;
        } else {
            ++stats_.compactions;
            stats_.bytes_read += c.InputBytes();
            stats_.bytes_written += result.bytes_written + result.blob_bytes_written;
            stats_.blob_bytes_written += result.blob_bytes_written;
            if (!c.blob_gc_files.empty()) ++stats_.blob_gc_compactions;
            stats_.blobs_relocated += result.blobs_relocated;
            stats_.entries_dropped += result.entries_dropped;
            stats_.grandparent_cuts += result.grandparent_cuts;
            if (c.capped) ++stats_.compactions_capped;
            stats_.entries_filtered += result.entries_filtered;
        }
    }
    state_changed_.notify_all();  // writers stalled on L0 may continue

    if (c.deletion) {
        Logf(log(), "[%s] FIFO: deleted %zu tables (%llu bytes), the oldest past the size or age limit",
             cfd.name.c_str(), c.inputs[0].size(), static_cast<unsigned long long>(c.InputBytes()));
    } else if (c.IsTrivialMove()) {
        Logf(log(), "[%s] Moved table #%llu (%llu bytes) from L%d to L%d", cfd.name.c_str(),
             static_cast<unsigned long long>(c.inputs[0][0]->info.number),
             static_cast<unsigned long long>(c.inputs[0][0]->info.file_size), c.level, c.output_level);
    } else {
        Logf(log(), "[%s] %sCompacted %zu@L%d + %zu@L%d -> %zu@L%d: %llu bytes read, %llu written, %llu entries dropped%s",
             cfd.name.c_str(), c.universal ? "Universal: " : "", c.inputs[0].size(), c.level, c.inputs[1].size(),
             c.output_level, result.outputs.size(), c.output_level,
             static_cast<unsigned long long>(c.InputBytes()), static_cast<unsigned long long>(result.bytes_written),
             static_cast<unsigned long long>(result.entries_dropped),
             subcompactions.empty() ? "" : (" (" + std::to_string(subcompactions.size() + 1) + " subcompactions)").c_str());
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
        job.column_family = cfd.name;
        job.universal = c.universal;
        job.level = c.level;
        job.output_level = c.output_level;
        job.trivial_move = c.IsTrivialMove();
        job.deletion = c.deletion;
        job.manual = manual;
        for (const auto& which : c.inputs) {
            for (const FileRef& f : which) job.input_tables.push_back(f->info.number);
        }
        for (const FileRef& f : added) job.output_tables.push_back(f->info.number);
        job.bytes_read = c.IsTrivialMove() || c.deletion ? 0 : c.InputBytes();
        job.bytes_written = result.bytes_written + result.blob_bytes_written;
        job.entries_dropped = result.entries_dropped;
        job.subcompactions = c.IsTrivialMove() || c.deletion ? 0 : subcompactions.size() + 1;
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
        db_.work_cv_.wait(work, [&] { return db_.running_compactions_ == 0; });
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

void DB::Resume() {
    ThrowIfNotWritable();
    if (simulated_crash_) throw DbWriteError("cannot resume after a simulated crash: reopen the database");
    // Writers first (no writer can then be stopped on level 0 while
    // automatic compactions are paused), as in IngestExternalFiles.
    std::lock_guard manual(manual_mutex_);
    std::unique_lock writer(writer_mutex_);
    ManualCompactionGuard guard(*this, /*serialize=*/false);  // running compactions finish first
    std::lock_guard flush(flush_mutex_);
    const bool was_read_only = write_failed_.load();
    std::string reason;
    if (was_read_only) {
        // Stays read-only (write_failed_) until this succeeds: writers wait
        // on writer_mutex_ meanwhile, and IsReadOnly() tells the truth.
        {
            std::lock_guard lock(read_only_mutex_);
            reason = read_only_reason_;
        }
        // The first cause, without what earlier failed resumes added.
        reason = reason.substr(0, reason.find(" (resume failed: "));
        Logf(log(), "Resume: recovering from: %s", reason.c_str());
        try {
            FaultPoint("resume:start");
            // The manifest may end in a partial record: continue in a new
            // one. It holds what memory holds (edits that failed were never
            // applied), so blob files may be deleted again.
            {
                std::lock_guard work(work_mutex_);
                WriteNewManifestLocked(version_);
                *blob_may_delete_ = true;
            }
            // The WAL may end in a partial record, or have lost pages to a
            // failed sync: leave it. The memtables hold every write that
            // returned successfully; once they are in tables, no live column
            // family needs the old WALs.
            SwitchMemTablesLocked(nullptr, /*force_new_wal=*/true);
            FlushImmutableMemTablesLocked();
        } catch (...) {
            const std::string why = reason + " (resume failed: " + DescribeCurrentException() + ")";
            *blob_may_delete_ = false;
            {
                std::lock_guard lock(read_only_mutex_);
                read_only_reason_ = why;
            }
            Logf(log(), "Database is still read-only: %s", why.c_str());
            throw;
        }
        {
            std::lock_guard lock(read_only_mutex_);
            read_only_reason_.clear();
        }
        write_failed_ = false;
    }
    {
        std::unique_lock lock(mutex_);
        bg_error_ = nullptr;
        ++bg_epoch_;  // failures of units that started before this don't count
    }
    compactions_paused_ = false;
    if (was_read_only) {
        {
            std::lock_guard lock(read_only_mutex_);
            ++resumes_;
        }
        Logf(log(), "Resume: database is writable again, new WAL #%llu", static_cast<unsigned long long>(log_number_));
        Notify([&](EventListener& l) { l.OnResumed(reason); });
    }
    writer.unlock();
    DeleteObsoleteFiles();
    if (!options_.use_background_thread) {
        MaybeCompact();
    }
    ScheduleBackgroundWork();
}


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
    return IngestExternalFiles(nullptr, files, ingest_options);
}

IngestInfo DB::IngestExternalFiles(ColumnFamilyHandle* column_family, const std::vector<std::filesystem::path>& files,
                                   const IngestExternalFileOptions& ingest_options) {
    ThrowIfNotWritable();
    ColumnFamilyData& cfd = *Cfd(column_family);
    IngestInfo info;
    if (files.empty()) return info;
    CompactionStyle ingest_style = CompactionStyle::kLevel;
    {
        std::lock_guard lock(mutable_mutex_);
        ingest_style = cfd.mutable_options.compaction.style;
    }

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
            if (k.sequence != 0 || (k.type != ValueType::kTypeValue && k.type != ValueType::kTypeDeletion &&
                                     k.type != ValueType::kTypeWideColumnEntity)) {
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
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return sstable::CompareUserKeys(cmp_, inputs[a].smallest, inputs[b].smallest) < 0;
    });
    for (size_t i = 1; i < order.size(); ++i) {
        if (sstable::CompareUserKeys(cmp_, inputs[order[i - 1]].largest, inputs[order[i]].smallest) >= 0) {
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
    (void)Cfd(&cfd.handle);  // not dropped meanwhile
    {
        std::vector<ColumnFamilyData*> one{&cfd};
        SwitchMemTablesLocked(&one);
    }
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
            sstable::TableFileWriter out(dir_, next_file_number_++, cfd.table_options);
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
            // FIFO keeps every table in L0, where the age order holds.
            const int level = ingest_style == CompactionStyle::kFifo
                                      ? 0
                                      : PickIngestLevel(*cfd.current, inputs[i].smallest, inputs[i].largest);
            TableFileInfo table = TableFileInfo::FromMeta(written[i], level, cfd.id, NowSeconds());
            table.path_id = PathIdForLevel(level);
            if (table.path_id != 0) {
                // Written into the database directory before its level was known.
                const auto from = sstable::TableFileName(dir_, table.number);
                const auto to = sstable::TableFileName(TableDir(table.path_id), table.number);
                fileutil::LinkOrCopyFile(from, to);
                SyncDirectory(TableDir(table.path_id));
                std::error_code ec;
                std::filesystem::remove(from, ec);
            }
            if (options_.file_checksums) table.file_checksum = written[i].file_checksum;
            if (CountsDeletions(cfd)) table.num_deletions = written[i].num_deletions;
            added.push_back(OpenTable(table));
            edit.AddFile(added.back()->info);
        }
        (void)cfd.current->Apply({}, added);  // check the level invariants before committing
        edit.last_sequence = sequence;
        edit.next_file_number = next_file_number_.load();
        LogAndApplyLocked(edit);
        committed = true;
        {
            std::unique_lock lock(mutex_);
            cfd.current = cfd.current->Apply({}, added);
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

DeleteFilesInfo DB::DeleteFilesInRange(std::string_view begin, std::string_view end, bool delete_range) {
    return DeleteFilesInRange(nullptr, begin, end, delete_range);
}

DeleteFilesInfo DB::DeleteFilesInRange(ColumnFamilyHandle* column_family, std::string_view begin,
                                       std::string_view end, bool delete_range) {
    RequireTimestamps(false, "DeleteFilesInRange");
    ThrowIfNotWritable();
    ColumnFamilyData& cfd = *Cfd(column_family);
    CheckSizes(begin, end);
    if (sstable::CompareUserKeys(cmp_, begin, end) > 0) throw std::invalid_argument("DeleteFilesInRange: begin > end");
    DeleteFilesInfo info;
    if (begin == end) return info;

    // Only tables with nothing newer than `newest` may go. The tombstone
    // gets a sequence above it, so a table it has reached (flushed and
    // compacted meanwhile) stays.
    SequenceNumber newest = kMaxSequenceNumber;
    if (delete_range) {
        newest = LastSequence();
        // Synced: once the manifest no longer lists the dropped tables, a
        // crash must not lose the tombstone, or their keys would come back
        // with older values (or vanish without a trace in the WAL).
        WriteOptions synced;
        synced.sync = true;
        DeleteRange(synced, &cfd.handle, begin, end);
        FaultPoint("delete_files_in_range:after_delete_range");
    }

    const auto start = std::chrono::steady_clock::now();
    // No compaction may hold the tables while they are dropped. This takes
    // no writer_mutex_ afterwards (see ManualCompactionGuard).
    ManualCompactionGuard manual(*this);
    std::unique_lock work(work_mutex_);
    ThrowIfWriteFailedLocked();
    (void)Cfd(&cfd.handle);  // not dropped meanwhile

    VersionEdit edit;
    std::vector<FileRef> dropped;
    for (int level = 1; level < kNumLevels; ++level) {
        for (const FileRef& f : cfd.current->levels[level]) {
            const std::string_view smallest = f->info.smallest.user_key();
            const std::string_view largest = f->info.largest.user_key();
            // A largest key that is a range tombstone's sentinel is
            // exclusive: the table ends just before it.
            const int vs_end = sstable::CompareUserKeys(cmp_, largest, end);
            const bool below_end = vs_end < 0 || (vs_end == 0 && f->largest_is_exclusive());
            if (sstable::CompareUserKeys(cmp_, smallest, begin) >= 0 && below_end && f->info.max_sequence <= newest) {
                edit.DeleteFile(f->info.number);
                dropped.push_back(f);
            }
        }
    }
    if (dropped.empty()) return info;
    edit.next_file_number = next_file_number_.load();
    FaultPoint("delete_files_in_range:before_commit");
    LogAndApplyLocked(edit);
    {
        std::unique_lock lock(mutex_);
        cfd.current = cfd.current->Apply(edit.deleted_files, {});
        stats_.tables_deleted_in_range += dropped.size();
    }
    // Readers of older Versions may still need them; each file goes when
    // the last one lets go.
    for (const FileRef& f : dropped) {
        if (f->lifetime) f->lifetime->MarkObsolete();
        info.table_numbers.push_back(f->info.number);
        info.entries += f->info.num_entries;
        info.bytes += f->info.file_size;
    }
    state_changed_.notify_all();
    Logf(log(), "[%s] DeleteFilesInRange dropped %zu tables (%s, %llu entries) in %lld ms", cfd.name.c_str(),
         dropped.size(), FormatBytes(info.bytes).c_str(), static_cast<unsigned long long>(info.entries),
         static_cast<long long>(
                 std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start)
                         .count()));
    return info;
}

std::vector<uint64_t> DB::GetApproximateSizes(
        const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& ranges) const {
    return GetApproximateSizes(nullptr, ranges);
}

std::vector<uint64_t> DB::GetApproximateSizes(
        ColumnFamilyHandle* column_family,
        const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>>& given) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    // With timestamps a bound key stands for all its versions: the range
    // runs from the newest version of begin to the newest version of end.
    std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>> ranges = given;
    if (const size_t ts_size = sstable::TimestampSize(cmp_); ts_size > 0) {
        for (auto& [begin, end] : ranges) {
            if (begin) begin->append(ts_size, '\xff');
            if (end) end->append(ts_size, '\xff');
        }
    }
    std::shared_ptr<const Version> version;
    {
        std::shared_lock lock(mutex_);
        version = cfd.current;
    }
    std::vector<uint64_t> out;
    out.reserve(ranges.size());
    for (const auto& [begin, end] : ranges) {
        uint64_t total = 0;
        if (begin && end && sstable::CompareUserKeys(cmp_, *begin, *end) >= 0) {
            out.push_back(0);
            continue;
        }
        for (const auto& level : version->levels) {
            for (const FileRef& f : level) {
                if (end && f->StartsAtOrAfter(*end)) continue;
                if (begin && f->EndsBefore(*begin)) continue;
                const bool starts_inside = !begin || f->StartsAtOrAfter(*begin);
                const bool ends_inside = !end || sstable::CompareUserKeys(cmp_, f->largest_user_key(), *end) < 0;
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

void DB::CompactLevel(int level, ColumnFamilyHandle* column_family) {
    if (level < 0 || level >= kNumLevels - 1) throw std::out_of_range("level");
    ColumnFamilyData& cfd = *Cfd(column_family);
    ManualCompactionGuard manual(*this);
    std::unique_lock work(work_mutex_);
    ThrowIfWriteFailedLocked();
    (void)Cfd(&cfd.handle);  // not dropped meanwhile
    const auto& files = cfd.current->levels[static_cast<size_t>(level)];
    if (files.empty()) {
        return;
    }
    CompactionOptions co;
    {
        std::lock_guard lock(mutable_mutex_);
        co = cfd.mutable_options.compaction;
    }
    const int base_level = co.style == CompactionStyle::kLevel ? ComputeLevelTargets(*cfd.current, co).base_level : 1;
    Compaction c = SetupCompaction(*cfd.current, level, files, base_level);
    c.column_family = cfd.id;
    MarkRecompress(cfd, *cfd.current, c);
    RunCompactionLocked(work, cfd, c, /*manual=*/true);
}

std::vector<LiveTableInfo> DB::GetLiveTables(ColumnFamilyHandle* column_family) const {
    const ColumnFamilyData& cfd = *Cfd(column_family);
    std::shared_ptr<const Version> version;
    {
        std::shared_lock lock(mutex_);
        version = cfd.current;
    }
    std::vector<LiveTableInfo> out;
    for (int level = 0; level < kNumLevels; ++level) {
        for (const FileRef& f : version->levels[static_cast<size_t>(level)]) {
            LiveTableInfo t;
            t.number = f->info.number;
            t.level = level;
            t.file_size = f->info.file_size;
            t.num_entries = f->info.num_entries;
            t.smallest_key = std::string(f->smallest_user_key());
            t.largest_key = std::string(f->largest_user_key());
            t.max_sequence = f->info.max_sequence;
            t.path = f->file_path.empty() ? sstable::TableFileName(dir_, f->info.number) : f->file_path;
            out.push_back(std::move(t));
        }
    }
    return out;
}

std::vector<uint64_t> DB::CompactFiles(const std::vector<uint64_t>& file_numbers, int output_level,
                                       ColumnFamilyHandle* column_family) {
    if (file_numbers.empty()) throw std::invalid_argument("CompactFiles: no tables named");
    if (output_level < 0 || output_level >= kNumLevels) throw std::invalid_argument("CompactFiles: bad output_level");
    ColumnFamilyData& cfd = *Cfd(column_family);
    ManualCompactionGuard manual(*this);
    std::unique_lock work(work_mutex_);
    ThrowIfWriteFailedLocked();
    (void)Cfd(&cfd.handle);  // not dropped meanwhile
    CompactionStyle style = CompactionStyle::kLevel;
    {
        std::lock_guard lock(mutable_mutex_);
        style = cfd.mutable_options.compaction.style;
    }
    if (style == CompactionStyle::kFifo) throw std::invalid_argument("CompactFiles: FIFO column families never merge");

    const Version& version = *cfd.current;
    const std::set<uint64_t> wanted(file_numbers.begin(), file_numbers.end());
    std::array<std::vector<FileRef>, kNumLevels> named;
    size_t found = 0;
    for (int level = 0; level < kNumLevels; ++level) {
        for (const FileRef& f : version.levels[static_cast<size_t>(level)]) {
            if (wanted.contains(f->info.number)) {
                named[static_cast<size_t>(level)].push_back(f);
                ++found;
            }
        }
    }
    if (found != wanted.size()) {
        for (uint64_t n : wanted) {
            bool live = false;
            for (const auto& level : named) {
                for (const FileRef& f : level) live = live || f->info.number == n;
            }
            if (!live) throw std::invalid_argument(Printf("CompactFiles: table #%llu is not live in column family '%s'",
                                                          static_cast<unsigned long long>(n), cfd.name.c_str()));
        }
    }
    int in_level = 0;
    while (named[static_cast<size_t>(in_level)].empty()) ++in_level;
    int deepest = kNumLevels - 1;
    while (named[static_cast<size_t>(deepest)].empty()) --deepest;
    if (deepest > output_level) {
        throw std::invalid_argument(Printf("CompactFiles: an input is in level %d, below output level %d", deepest,
                                           output_level));
    }
    for (int level = in_level + 1; level < output_level; ++level) {
        if (!named[static_cast<size_t>(level)].empty()) {
            throw std::invalid_argument(Printf("CompactFiles: inputs in levels %d, %d and %d: only the shallowest "
                                               "level and the output level may hold inputs",
                                               in_level, level, output_level));
        }
    }
    if (in_level == 0 && output_level == 0) {
        throw std::invalid_argument("CompactFiles: level 0 tables can't be compacted into level 0");
    }

    Compaction c;
    c.column_family = cfd.id;
    c.level = in_level;
    c.output_level = output_level;
    std::vector<FileRef> top = named[static_cast<size_t>(in_level)];
    if (in_level == 0) {
        // Level 0 tables overlap: an older one left behind would sit above
        // the newer data written below it.
        for (;;) {
            const auto [smallest, largest] = KeyRange(top);
            auto widened = version.Overlapping(0, smallest, largest);
            if (widened.size() == top.size()) break;
            top = std::move(widened);
        }
    }
    if (output_level == in_level) {
        const auto [smallest, largest] = KeyRange(top);
        c.inputs[0] = version.Overlapping(in_level, smallest, largest);
    } else {
        std::vector<FileRef> all = top;
        const auto& below = named[static_cast<size_t>(output_level)];
        all.insert(all.end(), below.begin(), below.end());
        const auto [smallest, largest] = KeyRange(all);
        for (int level = in_level + 1; level < output_level; ++level) {
            if (!version.Overlapping(level, smallest, largest).empty()) {
                throw std::invalid_argument(Printf("CompactFiles: level %d holds keys in the inputs' range ['%s' .. "
                                                   "'%s']: compact into level %d instead",
                                                   level, smallest.c_str(), largest.c_str(), level));
            }
        }
        c.inputs[0] = std::move(top);
        c.inputs[1] = version.Overlapping(output_level, smallest, largest);
    }
    MarkRecompress(cfd, version, c);
    std::set<uint64_t> inputs;
    for (const auto& which : c.inputs) {
        for (const FileRef& f : which) inputs.insert(f->info.number);
    }
    const uint64_t first_new_file = next_file_number_;
    Logf(log(), "CompactFiles(%s): %zu tables from level %d into level %d", cfd.name.c_str(), inputs.size(), in_level,
         output_level);
    RunCompactionLocked(work, cfd, c, /*manual=*/true);

    std::vector<uint64_t> out;
    std::shared_lock lock(mutex_);
    for (const FileRef& f : cfd.current->levels[static_cast<size_t>(output_level)]) {
        if (f->info.number >= first_new_file || (c.IsTrivialMove() && inputs.contains(f->info.number))) {
            out.push_back(f->info.number);
        }
    }
    return out;
}

void DB::CompactRange(std::optional<std::string_view> begin, std::optional<std::string_view> end) {
    CompactRange(nullptr, begin, end);
}

void DB::CompactRange(ColumnFamilyHandle* column_family, std::optional<std::string_view> begin,
                      std::optional<std::string_view> end) {
    ColumnFamilyData& cfd = *Cfd(column_family);
    // With timestamps a bound key stands for all its versions.
    std::string begin_versions;
    std::string end_versions;
    if (const size_t ts_size = sstable::TimestampSize(cmp_); ts_size > 0) {
        if (begin) begin = begin_versions = std::string(*begin) + std::string(ts_size, '\xff');
        if (end) end = end_versions = std::string(*end) + std::string(ts_size, '\0');
    }
    // Switch and flush before pausing automatic compactions: the writer lock
    // may be held by a writer stopped on too many L0 tables, which only an
    // automatic compaction can unblock at that point.
    {
        std::lock_guard writer(writer_mutex_);
        ThrowIfWriteFailedLocked();
        std::vector<ColumnFamilyData*> one{&cfd};
        SwitchMemTablesLocked(&one);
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
    (void)Cfd(&cfd.handle);  // not dropped meanwhile (dropping takes manual_mutex_)
    CompactionStyle style = CompactionStyle::kLevel;
    {
        std::lock_guard lock(mutable_mutex_);
        style = cfd.mutable_options.compaction.style;
    }
    auto run = [&](Compaction c) {
        c.column_family = cfd.id;
        RunCompactionLocked(work, cfd, c, /*manual=*/true);
    };
    const uint64_t first_new_file = next_file_number_;

    int max_level = 0;
    if (style == CompactionStyle::kFifo) {
        // Nothing is ever merged: only drop what is past the limits now.
        CompactionOptions co;
        {
            std::lock_guard lock(mutable_mutex_);
            co = cfd.mutable_options.compaction;
        }
        if (std::optional<Compaction> c = PickFifoCompaction(*cfd.current, co, NowSeconds())) run(std::move(*c));
        return;  // and no in-place rewrite either
    } else if (style == CompactionStyle::kUniversal) {
        // Everything into one sorted run in the last level.
        if (std::optional<Compaction> c = UniversalFullCompaction(*cfd.current)) run(std::move(*c));
        max_level = kNumLevels - 1;
        begin = end = std::nullopt;
    } else {
        // Push the range down one level at a time. Levels below the deepest
        // non-empty one have nothing to merge with, so the range stops
        // there. Level 0 always goes at least to level 1 (L0 tables overlap
        // each other, L1 tables don't).
        // With dynamic level sizing, level 0 goes to the base level.
        CompactionOptions co;
        {
            std::lock_guard lock(mutable_mutex_);
            co = cfd.mutable_options.compaction;
        }
        const int base_level = ComputeLevelTargets(*cfd.current, co).base_level;
        max_level = std::max(1, cfd.current->MaxLevelWithFiles());
        for (int level = 0; level < max_level; ++level) {
            std::vector<FileRef> inputs = cfd.current->Overlapping(level, begin, end);
            if (inputs.empty()) {
                continue;
            }
            Compaction c = SetupCompaction(*cfd.current, level, std::move(inputs), base_level);
            MarkRecompress(cfd, *cfd.current, c);
            max_level = std::max(max_level, c.output_level);
            run(std::move(c));
        }
    }

    // The deepest level has nothing below to merge into, so the loop above
    // never rewrites tables that were already there. Rewrite them in place
    // to drop what live snapshots no longer need. Tables this call just
    // wrote are already clean.
    std::vector<FileRef> bottom = cfd.current->Overlapping(max_level, begin, end);
    const bool has_old = std::any_of(bottom.begin(), bottom.end(),
                                     [&](const FileRef& f) { return f->info.number < first_new_file; });
    if (has_old) {
        run(SetupInPlaceCompaction(max_level, std::move(bottom)));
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



}  // namespace

std::optional<std::string> DB::GetProperty(std::string_view name) const {
    return GetProperty(nullptr, name);
}

std::optional<std::string> DB::GetProperty(ColumnFamilyHandle* column_family, std::string_view name) const {
    constexpr std::string_view kPrefix = "kv.";
    if (!name.starts_with(kPrefix)) return std::nullopt;
    const std::string_view what = name.substr(kPrefix.size());
    const ColumnFamilyData& cfd = *Cfd(column_family);

    std::shared_ptr<const Version> version;
    std::vector<std::pair<std::string, std::shared_ptr<const Version>>> all_versions;
    size_t mem_usage = 0;
    size_t imm_count = 0;
    size_t imm_usage = 0;
    SequenceNumber last_sequence = 0;
    CompactionStats compaction;
    WriteStallStats stalls;
    WriteStats writes;
    {
        std::shared_lock lock(mutex_);
        version = cfd.current;
        for (const auto& [id, c] : cfs_) {
            all_versions.emplace_back(c->name, c->current);
            mem_usage += c->mem->ApproximateMemoryUsage();
            imm_count += c->imm.size();
            for (const auto& imm : c->imm) imm_usage += imm.mem->ApproximateMemoryUsage();
        }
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
    if (what == "cur-size-all-mem-tables") return std::to_string(mem_usage + imm_usage);
    if (what == "approximate-memory-usage") {
        return std::to_string(mem_usage + imm_usage + cache.usage);
    }
    if (what == "estimate-table-readers-mem") {
        return std::to_string(table_cache_->PinnedMetadataBytes());
    }
    if (what == "base-level") {
        // Leveled style: the level that level 0 compacts into (1 unless
        // level_compaction_dynamic_level_bytes is on).
        CompactionOptions co;
        {
            std::lock_guard lock(mutable_mutex_);
            co = cfd.mutable_options.compaction;
        }
        if (co.style != CompactionStyle::kLevel) return std::string("1");
        return std::to_string(ComputeLevelTargets(*version, co).base_level);
    }
    if (what == "last-sequence") {
        return std::to_string(last_sequence);
    }
    if (what == "num-blob-files" || what == "total-blob-file-size") {
        std::map<uint64_t, BlobFileRef> blobs;
        for (const auto& level : version->levels) {
            for (const FileRef& f : level) {
                for (const BlobFileRef& b : f->blob_files) blobs.emplace(b->number(), b);
            }
        }
        if (what == "num-blob-files") return std::to_string(blobs.size());
        uint64_t bytes = 0;
        for (const auto& [number, b] : blobs) {
            std::error_code ec;
            const auto size = std::filesystem::file_size(b->path(), ec);
            if (!ec) bytes += size;
        }
        return std::to_string(bytes);
    }
    if (what == "blob-garbage-size") {
        // Record bytes no live table points to, over the blob files whose
        // tables all recorded their bytes.
        double bytes = 0;
        std::map<uint64_t, uint64_t> totals;
        for (const auto& level : version->levels) {
            for (const FileRef& f : level) {
                for (size_t i = 0; i < f->blob_files.size(); ++i) {
                    totals.emplace(f->blob_files[i]->number(), f->blob_files[i]->RecordBytes());
                }
            }
        }
        for (const auto& [number, ratio] : BlobGarbageRatios(*version)) {
            bytes += ratio * static_cast<double>(totals[number]);
        }
        return std::to_string(static_cast<uint64_t>(std::llround(bytes)));
    }
    if (what == "total-sst-size") {
        uint64_t bytes = 0;
        for (int level = 0; level < kNumLevels; ++level) bytes += version->LevelBytes(level);
        return std::to_string(bytes);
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
    if (what == "column-families") {
        std::string out;
        for (const auto& [cf_name, v] : all_versions) out += cf_name + "\n";
        return out;
    }

    auto levels_of = [&](const Version& v) {
        std::string out = "Level  Files        Size\n";
        for (int level = 0; level < kNumLevels; ++level) {
            if (level > 0 && level > v.MaxLevelWithFiles()) break;
            out += Printf("L%-5d %5zu %11s\n", level, v.NumFiles(level), FormatBytes(v.LevelBytes(level)).c_str());
        }
        return out;
    };
    auto levels = [&] { return levels_of(*version); };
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
        if (all_versions.size() == 1) {
            out += levels();
        } else {
            for (const auto& [cf_name, v] : all_versions) out += "Column family '" + cf_name + "':\n" + levels_of(*v);
        }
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
                      "dropped %llu entries, %llu outputs cut at the level below, %llu picks capped\n",
                      static_cast<unsigned long long>(compaction.compactions),
                      static_cast<unsigned long long>(compaction.trivial_moves),
                      static_cast<unsigned long long>(compaction.failed), FormatBytes(compaction.bytes_read).c_str(),
                      FormatBytes(compaction.bytes_written).c_str(),
                      static_cast<unsigned long long>(compaction.entries_dropped),
                      static_cast<unsigned long long>(compaction.grandparent_cuts),
                      static_cast<unsigned long long>(compaction.compactions_capped));
        if (compaction.blob_bytes_written > 0 || compaction.blobs_relocated > 0) {
            out += Printf("Blob files: compactions wrote %s to blob files, relocated %llu values, %llu forced GC "
                          "compactions\n",
                          FormatBytes(compaction.blob_bytes_written).c_str(),
                          static_cast<unsigned long long>(compaction.blobs_relocated),
                          static_cast<unsigned long long>(compaction.blob_gc_compactions));
        }
        if (compaction.tables_deleted_in_range > 0) {
            out += Printf("DeleteFilesInRange: %llu tables dropped\n",
                          static_cast<unsigned long long>(compaction.tables_deleted_in_range));
        }
        if (compaction.fifo_deletions > 0) {
            out += Printf("FIFO: %llu deletions, %llu tables deleted\n",
                          static_cast<unsigned long long>(compaction.fifo_deletions),
                          static_cast<unsigned long long>(compaction.tables_deleted));
        }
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
        if (options_.table_options.block_cache && options_.table_options.block_cache->secondary()) {
            const sstable::SecondaryCacheStats sc = options_.table_options.block_cache->secondary()->Stats();
            out += Printf("Secondary cache: %s / %s (%s decompressed), %llu hits, %llu misses, %llu evictions\n",
                          FormatBytes(sc.usage).c_str(), FormatBytes(sc.capacity).c_str(),
                          FormatBytes(sc.uncompressed_bytes).c_str(), static_cast<unsigned long long>(sc.hits),
                          static_cast<unsigned long long>(sc.misses), static_cast<unsigned long long>(sc.evictions));
        }
        out += Printf("Table cache: %zu / %zu open, %llu hits, %llu opens, %llu evictions\n", tables.open_tables,
                      tables.capacity, static_cast<unsigned long long>(tables.hits),
                      static_cast<unsigned long long>(tables.opens), static_cast<unsigned long long>(tables.evictions));
        out += "Latency:\n" + *GetProperty("kv.latency");
        out += IsReadOnly() ? "State: READ-ONLY (" + ReadOnlyReason() + ")\n" : std::string("State: writable\n");
        {
            std::lock_guard lock(read_only_mutex_);
            if (resumes_ > 0) out += "Resumed after errors: " + std::to_string(resumes_) + " times\n";
        }
        return out;
    }
    return std::nullopt;
}

void DB::VerifyChecksums() const {
    std::vector<std::shared_ptr<const Version>> versions;
    {
        std::shared_lock lock(mutex_);
        for (const auto& [id, cfd] : cfs_) versions.push_back(cfd->current);
    }
    std::map<uint64_t, BlobFileRef> blobs;
    for (const auto& version : versions) {
        for (const auto& level : version->levels) {
            for (const FileRef& f : level) {
                f->table()->VerifyChecksums();
                if (f->info.file_checksum) {
                    const auto path = FindTableFile(f->info);
                    const auto sum = fileutil::FileChecksum(path);
                    if (sum.bytes != f->info.file_size || sum.crc32c != *f->info.file_checksum) {
                        throw sstable::CorruptionError(path.string() + ": file checksum mismatch (" +
                                                       std::to_string(sum.bytes) + " bytes, expected " +
                                                       std::to_string(f->info.file_size) + ")");
                    }
                }
                for (const BlobFileRef& b : f->blob_files) blobs.emplace(b->number(), b);
            }
        }
    }
    // Every record of every live blob file (the versions keep them on disk).
    for (const auto& [number, file] : blobs) {
        (void)blob::ForEachRecord(file->path(), [](uint64_t, const blob::ParsedRecord&) {});
    }
}

// ---------------------------------------------------------------------------
// Column families
// ---------------------------------------------------------------------------

std::shared_ptr<const MergeOperator> DB::MergeOperatorOf(ColumnFamilyHandle* column_family) const {
    return Cfd(column_family)->options.merge_operator;
}

ColumnFamilyHandle* DB::DefaultColumnFamily() const {
    return &default_cf_->handle;
}

ColumnFamilyHandle* DB::GetColumnFamily(std::string_view name) const {
    std::shared_lock lock(mutex_);
    for (const auto& [id, cfd] : cfs_) {
        if (cfd->name == name) return &cfd->handle;
    }
    return nullptr;
}

std::vector<ColumnFamilyHandle*> DB::GetColumnFamilies() const {
    std::vector<ColumnFamilyHandle*> out;
    for (const CfdRef& cfd : LiveColumnFamilies()) out.push_back(&cfd->handle);
    return out;
}

// A new column family is empty: it needs no WAL older than the current one
// (its log number), and it is durable once the manifest edit is.
ColumnFamilyHandle* DB::CreateColumnFamily(const std::string& name, const ColumnFamilyOptions& options) {
    ColumnFamilyHandle* handle = CreateColumnFamilyLocked(name, options);
    WriteOptionsFile();
    return handle;
}

ColumnFamilyHandle* DB::CreateColumnFamilyLocked(const std::string& name, const ColumnFamilyOptions& options) {
    ValidateColumnFamilyName(name);
    ValidateColumnFamily(ColumnFamilyPart(options));
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    std::lock_guard work(work_mutex_);
    for (const auto& [id, cfd] : cfs_) {
        if (cfd->name == name) throw std::invalid_argument("column family '" + name + "' already exists");
    }
    const uint32_t id = version_.max_column_family + 1;
    VersionEdit edit;
    edit.added_column_families.emplace(id, name);
    edit.max_column_family = id;
    edit.SetLogNumber(id, log_number_);
    edit.next_file_number = next_file_number_.load();
    LogAndApplyLocked(edit);
    const CfdRef cfd = AddColumnFamilyLocked(id, name, options);
    Logf(log(), "Created column family '%s' (#%u), %s compaction", name.c_str(), id,
         StyleName(options.compaction.style));
    return &cfd->handle;
}

// Dropping commits one manifest edit that removes the column family and
// all its tables; the files go once no reader (iterator, snapshot read)
// still uses them. Its WAL data is skipped by recovery from then on.
void DB::DropColumnFamily(ColumnFamilyHandle* column_family) {
    DropColumnFamilyLocked(column_family);
    WriteOptionsFile();
}

void DB::DropColumnFamilyLocked(ColumnFamilyHandle* column_family) {
    ColumnFamilyData* cfd = Cfd(column_family);
    if (cfd->id == kDefaultColumnFamilyId) {
        throw std::invalid_argument("the default column family can't be dropped");
    }
    // Every lock: no manual compaction, writer, flush or compaction may be
    // working on it. (The pause comes after the writer lock, so a writer
    // stopped on L0 can't hold it up.)
    std::lock_guard manual(manual_mutex_);
    std::lock_guard writer(writer_mutex_);
    ThrowIfWriteFailedLocked();
    std::lock_guard flush(flush_mutex_);
    ManualCompactionGuard pause(*this, /*serialize=*/false);
    (void)Cfd(column_family);  // not dropped meanwhile by another thread
    std::shared_ptr<const Version> old;
    uint64_t min_log = 0;
    {
        std::lock_guard work(work_mutex_);
        VersionEdit edit;
        edit.dropped_column_families.insert(cfd->id);
        edit.next_file_number = next_file_number_.load();
        LogAndApplyLocked(edit);
        std::unique_lock lock(mutex_);
        cfd->dropped = true;
        cfs_.erase(cfd->id);
        old = std::exchange(cfd->current, std::make_shared<Version>());
        cfd->mem = std::make_shared<MemTable>();
        cfd->imm.clear();
        min_log = version_.MinLogNumber();
    }
    size_t tables = 0;
    for (const auto& level : old->levels) {
        for (const FileRef& f : level) {
            if (f->lifetime) f->lifetime->MarkObsolete();
            ++tables;
        }
    }
    Logf(log(), "Dropped column family '%s' (#%u, %zu tables)", cfd->name.c_str(), cfd->id, tables);
    DeleteObsoleteWals(min_log);
    state_changed_.notify_all();
}
