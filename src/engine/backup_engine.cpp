#include "engine/backup_engine.hpp"

#include "engine/crc32.hpp"
#include "engine/posix_io.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <map>
#include <set>
#include <sstream>
#include <system_error>

#include <fcntl.h>

namespace fs = std::filesystem;

namespace {

constexpr std::string_view kMetaHeader = "kvstore-backup-v1";

std::optional<uint64_t> ParseU64(std::string_view s, int base = 10) {
    if (s.empty()) return std::nullopt;
    uint64_t v = 0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), v, base);
    if (ec != std::errc{} || ptr != s.data() + s.size()) return std::nullopt;
    return v;
}

// Immutable files that backups share: tables and blob files.
// "000012.sst" -> 12; "000013.blob" -> 13.
std::string_view SharedExtension(std::string_view name) {
    for (std::string_view ext : {std::string_view(".sst"), std::string_view(".blob")}) {
        if (name.ends_with(ext)) return ext;
    }
    return {};
}

std::optional<uint64_t> TableNumber(std::string_view name) {
    const std::string_view ext = SharedExtension(name);
    if (ext.empty()) return std::nullopt;
    return ParseU64(name.substr(0, name.size() - ext.size()));
}

std::string SharedName(uint64_t number, uint32_t crc, uint64_t size, std::string_view ext) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%06llu_%s_%llu", static_cast<unsigned long long>(number),
                  fileutil::Hex32(crc).c_str(), static_cast<unsigned long long>(size));
    return std::string(buf) + std::string(ext);
}

void WriteWholeFile(const fs::path& path, std::string_view data, bool sync) {
    fileutil::Fd fd(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    size_t done = 0;
    while (done < data.size()) {
        const ssize_t n = io::Write(fd.get(), data.data() + done, data.size() - done, path);
        if (n < 0) {
            if (errno == EINTR) continue;
            fileutil::ThrowErrno(errno, "Failed to write " + path.string());
        }
        done += static_cast<size_t>(n);
    }
    if (sync && io::Fsync(fd.get(), path) < 0) fileutil::ThrowErrno(errno, "Failed to fsync " + path.string());
}

std::string ReadWholeFile(const fs::path& path) {
    fileutil::Fd fd(path, O_RDONLY | O_CLOEXEC);
    std::string out;
    char buf[64 * 1024];
    while (true) {
        const ssize_t n = io::Read(fd.get(), buf, sizeof(buf), path);
        if (n < 0) {
            if (errno == EINTR) continue;
            fileutil::ThrowErrno(errno, "Failed to read " + path.string());
        }
        if (n == 0) break;
        out.append(buf, static_cast<size_t>(n));
    }
    return out;
}

void RemoveAllQuietly(const fs::path& p) {
    std::error_code ec;
    fs::remove_all(p, ec);
}

}  // namespace

std::unique_ptr<BackupEngine> BackupEngine::Open(const fs::path& backup_dir, BackupEngineOptions options) {
    fs::create_directories(backup_dir / "meta");
    fs::create_directories(backup_dir / "shared");
    fs::create_directories(backup_dir / "private");
    std::unique_ptr<BackupEngine> engine(new BackupEngine(backup_dir, options));
    try {
        engine->lock_ = std::make_unique<fileutil::FileLock>(backup_dir / "LOCK");
    } catch (const fileutil::FileLockBusy& e) {
        throw std::system_error(e.code(), "Backup directory is in use by another BackupEngine: " +
                                                  backup_dir.string());
    }
    std::lock_guard lock(engine->mutex_);
    engine->GarbageCollectLocked();
    return engine;
}

BackupEngine::BackupEngine(fs::path dir, BackupEngineOptions options) : dir_(std::move(dir)), options_(options) {}

BackupEngine::~BackupEngine() = default;

fs::path BackupEngine::MetaPath(uint32_t id) const { return dir_ / "meta" / std::to_string(id); }
fs::path BackupEngine::PrivateDir(uint32_t id) const { return dir_ / "private" / std::to_string(id); }

void BackupEngine::SyncDir(const fs::path& dir) const {
    if (options_.sync) fileutil::SyncDirectory(dir);
}

std::vector<uint32_t> BackupEngine::BackupIdsLocked() const {
    std::vector<uint32_t> ids;
    for (const auto& entry : fs::directory_iterator(dir_ / "meta")) {
        if (!entry.is_regular_file()) continue;
        if (auto id = ParseU64(entry.path().filename().string()); id && *id > 0 && *id <= UINT32_MAX) {
            ids.push_back(static_cast<uint32_t>(*id));
        }
    }
    std::sort(ids.begin(), ids.end());
    return ids;
}

BackupEngine::Meta BackupEngine::ReadMetaLocked(uint32_t id) const {
    const fs::path path = MetaPath(id);
    if (!fs::exists(path)) throw std::out_of_range("no backup with id " + std::to_string(id));
    const std::string text = ReadWholeFile(path);
    auto corrupt = [&](const std::string& why) {
        return BackupCorruptionError("backup " + std::to_string(id) + ": bad meta file (" + why + ")");
    };
    // Trailer: "end <crc>\n" over everything before it.
    const size_t end_pos = text.rfind("end ");
    if (end_pos == std::string::npos || text.empty() || text.back() != '\n') throw corrupt("no trailer");
    const auto stored_crc = ParseU64(std::string_view(text).substr(end_pos + 4, text.size() - end_pos - 5), 16);
    if (!stored_crc || *stored_crc != crc32::Checksum(text.data(), end_pos)) throw corrupt("checksum mismatch");

    Meta meta;
    std::istringstream in(text.substr(0, end_pos));
    std::string line;
    if (!std::getline(in, line) || line != kMetaHeader) throw corrupt("bad header");
    while (std::getline(in, line)) {
        std::istringstream fields(line);
        std::string tag;
        fields >> tag;
        if (tag == "id" || tag == "timestamp" || tag == "sequence") {
            std::string v;
            fields >> v;
            const auto n = ParseU64(v);
            if (!n) throw corrupt("bad " + tag);
            if (tag == "id") meta.info.id = static_cast<uint32_t>(*n);
            if (tag == "timestamp") meta.info.timestamp = static_cast<int64_t>(*n);
            if (tag == "sequence") meta.info.sequence = *n;
        } else if (tag == "file") {
            FileEntry f;
            std::string size, crc;
            fields >> f.db_name >> f.stored_path >> size >> crc;
            const auto s = ParseU64(size);
            const auto c = ParseU64(crc, 16);
            if (f.db_name.empty() || f.stored_path.empty() || !s || !c || f.db_name.find('/') != std::string::npos ||
                f.stored_path.find("..") != std::string::npos) {
                throw corrupt("bad file line");
            }
            f.size = *s;
            f.crc = static_cast<uint32_t>(*c);
            meta.info.size += f.size;
            ++meta.info.num_files;
            meta.files.push_back(std::move(f));
        } else {
            throw corrupt("unknown line '" + tag + "'");
        }
    }
    if (meta.info.id != id) throw corrupt("id mismatch");
    return meta;
}

void BackupEngine::WriteMetaLocked(const Meta& meta) {
    std::string text(kMetaHeader);
    text += "\nid " + std::to_string(meta.info.id);
    text += "\ntimestamp " + std::to_string(meta.info.timestamp);
    text += "\nsequence " + std::to_string(meta.info.sequence) + "\n";
    for (const FileEntry& f : meta.files) {
        text += "file " + f.db_name + " " + f.stored_path + " " + std::to_string(f.size) + " " +
                fileutil::Hex32(f.crc) + "\n";
    }
    const uint32_t crc = crc32::Checksum(text.data(), text.size());
    text += "end " + fileutil::Hex32(crc) + "\n";
    const fs::path final_path = MetaPath(meta.info.id);
    fs::path tmp = final_path;
    tmp += ".tmp";
    WriteWholeFile(tmp, text, options_.sync);
    io::Rename(tmp, final_path);
    SyncDir(dir_ / "meta");
}

BackupStats BackupEngine::CreateNewBackup(DB& db) {
    std::lock_guard lock(mutex_);
    const auto ids = BackupIdsLocked();
    const uint32_t id = ids.empty() ? 1 : ids.back() + 1;
    // The checkpoint lands inside the backup dir: on the same filesystem as
    // the DB its tables are hard links (free), otherwise copies.
    const fs::path staging = dir_ / ("tmp-" + std::to_string(id));
    RemoveAllQuietly(staging);
    BackupStats stats;
    try {
        const CheckpointInfo cp = db.CreateCheckpoint(staging);
        Meta meta;
        meta.info.id = id;
        meta.info.sequence = cp.sequence;
        meta.info.timestamp = std::chrono::duration_cast<std::chrono::seconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();

        // Existing shared tables by (number, size) -> names.
        std::multimap<std::pair<uint64_t, uint64_t>, std::string> shared;
        for (const auto& entry : fs::directory_iterator(dir_ / "shared")) {
            const std::string name = entry.path().filename().string();
            const std::string_view ext = SharedExtension(name);
            if (ext.empty()) continue;
            const auto first = name.find('_');
            const auto last = name.rfind('_');
            if (first == std::string::npos || first == last) continue;
            const auto number = ParseU64(std::string_view(name).substr(0, first));
            const auto size = ParseU64(std::string_view(name).substr(last + 1, name.size() - last - 1 - ext.size()));
            if (number && size) shared.emplace(std::make_pair(*number, *size), name);
        }

        std::vector<fs::path> private_files;
        for (const auto& entry : fs::directory_iterator(staging)) {
            const fs::path& path = entry.path();
            const std::string name = path.filename().string();
            const auto number = TableNumber(name);
            if (!number) {
                private_files.push_back(path);
                continue;
            }
            const uint64_t size = fs::file_size(path);
            const auto sum = fileutil::FileChecksum(path);
            if (auto it = cp.table_checksums.find(*number); it != cp.table_checksums.end() && it->second != sum.crc32c) {
                throw BackupCorruptionError("table " + name +
                                            " does not match the checksum the database recorded for it");
            }
            const std::string shared_name = SharedName(*number, sum.crc, sum.bytes, SharedExtension(name));
            bool have = false;
            auto [lo, hi] = shared.equal_range({*number, size});
            for (auto it = lo; it != hi; ++it) have |= it->second == shared_name;
            if (have) {
                ++stats.tables_reused;
            } else {
                fs::path tmp = dir_ / "shared" / shared_name;
                tmp += ".tmp";
                const auto copied = fileutil::CopyFile(path, tmp, UINT64_MAX, options_.sync);
                if (copied.crc != sum.crc || copied.bytes != sum.bytes) {
                    throw std::runtime_error("table " + name + " changed while being backed up");
                }
                io::Rename(tmp, dir_ / "shared" / shared_name);
                ++stats.tables_copied;
                stats.bytes_copied += copied.bytes;
            }
            meta.files.push_back(FileEntry{name, "shared/" + shared_name, sum.bytes, sum.crc});
            fs::remove(path);  // the checkpoint's link (or copy)
        }
        SyncDir(dir_ / "shared");

        // The rest of the checkpoint is this backup's private part. Its WALs
        // and manifest are fresh copies made by the checkpoint.
        const fs::path private_dir = PrivateDir(id);
        RemoveAllQuietly(private_dir);
        for (const fs::path& path : private_files) {
            const auto sum = fileutil::FileChecksum(path);
            if (options_.sync) fileutil::SyncFile(path);
            const std::string name = path.filename().string();
            meta.files.push_back(FileEntry{name, "private/" + std::to_string(id) + "/" + name, sum.bytes, sum.crc});
            stats.bytes_copied += sum.bytes;
        }
        SyncDir(staging);
        io::Rename(staging, private_dir);
        SyncDir(dir_ / "private");

        for (const FileEntry& f : meta.files) {
            meta.info.size += f.size;
            ++meta.info.num_files;
        }
        WriteMetaLocked(meta);  // commit point
        stats.info = meta.info;
        return stats;
    } catch (...) {
        RemoveAllQuietly(staging);
        RemoveAllQuietly(PrivateDir(id));
        throw;
    }
}

std::vector<BackupInfo> BackupEngine::GetBackupInfo() const {
    std::lock_guard lock(mutex_);
    std::vector<BackupInfo> out;
    for (uint32_t id : BackupIdsLocked()) out.push_back(ReadMetaLocked(id).info);
    return out;
}

void BackupEngine::VerifyBackup(uint32_t id) const {
    std::lock_guard lock(mutex_);
    const Meta meta = ReadMetaLocked(id);
    for (const FileEntry& f : meta.files) {
        const fs::path path = dir_ / f.stored_path;
        std::error_code ec;
        const auto size = fs::file_size(path, ec);
        if (ec) throw BackupCorruptionError("backup " + std::to_string(id) + ": missing " + f.stored_path);
        if (size != f.size) {
            throw BackupCorruptionError("backup " + std::to_string(id) + ": " + f.stored_path + " has " +
                                        std::to_string(size) + " bytes, expected " + std::to_string(f.size));
        }
        if (fileutil::FileChecksum(path).crc != f.crc) {
            throw BackupCorruptionError("backup " + std::to_string(id) + ": checksum mismatch in " + f.stored_path);
        }
    }
}

void BackupEngine::RestoreDBFromBackup(uint32_t id, const fs::path& db_dir) const {
    std::lock_guard lock(mutex_);
    const Meta meta = ReadMetaLocked(id);
    if (fs::exists(db_dir) && !(fs::is_directory(db_dir) && fs::is_empty(db_dir))) {
        throw std::invalid_argument("restore target exists and is not an empty directory: " + db_dir.string());
    }
    fs::path tmp = db_dir;
    tmp += ".restore-tmp";
    RemoveAllQuietly(tmp);
    fs::create_directories(tmp);
    try {
        for (const FileEntry& f : meta.files) {
            const fs::path from = dir_ / f.stored_path;
            if (!fs::exists(from)) {
                throw BackupCorruptionError("backup " + std::to_string(id) + ": missing " + f.stored_path);
            }
            const auto copied = fileutil::CopyFile(from, tmp / f.db_name, UINT64_MAX, options_.sync);
            if (copied.bytes != f.size || copied.crc != f.crc) {
                throw BackupCorruptionError("backup " + std::to_string(id) + ": " + f.stored_path +
                                            " does not match its checksum");
            }
        }
        SyncDir(tmp);
        if (fs::exists(db_dir)) fs::remove(db_dir);  // the empty directory
        io::Rename(tmp, db_dir);
        const fs::path parent = db_dir.parent_path();
        SyncDir(parent.empty() ? fs::path(".") : parent);
    } catch (...) {
        RemoveAllQuietly(tmp);
        throw;
    }
}

void BackupEngine::RestoreDBFromLatestBackup(const fs::path& db_dir) const {
    uint32_t latest = 0;
    {
        std::lock_guard lock(mutex_);
        const auto ids = BackupIdsLocked();
        if (ids.empty()) throw std::out_of_range("no backups in " + dir_.string());
        latest = ids.back();
    }
    RestoreDBFromBackup(latest, db_dir);
}

void BackupEngine::DeleteBackupLocked(uint32_t id) {
    const fs::path meta = MetaPath(id);
    if (!fs::exists(meta)) throw std::out_of_range("no backup with id " + std::to_string(id));
    fs::remove(meta);  // the backup is gone from here on
    SyncDir(dir_ / "meta");
}

void BackupEngine::DeleteBackup(uint32_t id) {
    std::lock_guard lock(mutex_);
    DeleteBackupLocked(id);
    GarbageCollectLocked();
}

void BackupEngine::PurgeOldBackups(size_t num_backups_to_keep) {
    std::lock_guard lock(mutex_);
    const auto ids = BackupIdsLocked();
    if (ids.size() <= num_backups_to_keep) return;
    for (size_t i = 0; i + num_backups_to_keep < ids.size(); ++i) DeleteBackupLocked(ids[i]);
    GarbageCollectLocked();
}

size_t BackupEngine::GarbageCollect() {
    std::lock_guard lock(mutex_);
    return GarbageCollectLocked();
}

size_t BackupEngine::GarbageCollectLocked() {
    std::set<std::string> referenced;
    std::set<std::string> live_private;
    for (uint32_t id : BackupIdsLocked()) {
        live_private.insert(std::to_string(id));
        try {
            for (const FileEntry& f : ReadMetaLocked(id).files) referenced.insert(f.stored_path);
        } catch (const BackupCorruptionError&) {
            // Keep everything a damaged backup might use; VerifyBackup reports it.
            return 0;
        }
    }
    std::vector<fs::path> garbage;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        if (entry.path().filename().string().starts_with("tmp-")) garbage.push_back(entry.path());
    }
    for (const auto& entry : fs::directory_iterator(dir_ / "meta")) {
        if (entry.path().extension() == ".tmp") garbage.push_back(entry.path());
    }
    for (const auto& entry : fs::directory_iterator(dir_ / "private")) {
        if (!live_private.contains(entry.path().filename().string())) garbage.push_back(entry.path());
    }
    for (const auto& entry : fs::directory_iterator(dir_ / "shared")) {
        if (!referenced.contains("shared/" + entry.path().filename().string())) garbage.push_back(entry.path());
    }
    size_t removed = 0;
    for (const fs::path& p : garbage) {
        std::error_code ec;
        const auto n = fs::remove_all(p, ec);
        if (!ec) removed += static_cast<size_t>(n);
    }
    return removed;
}
