#pragma once

// MANIFEST files and the CURRENT pointer.
//
// A MANIFEST-NNNNNN file is a log of VersionEdits. Records use the same
// framing as the WAL:
//
//   crc32 (4) | length (4) | payload (length bytes)
//
// with the CRC covering the length bytes and the payload. Every append is
// fdatasync'ed before the edit is applied in memory, so an edit is either
// committed (complete record on disk) or never happened.
//
// CURRENT is a one-line text file with the name of the live manifest. It is
// replaced atomically (write CURRENT.tmp, fsync, rename, fsync directory),
// so switching to a new manifest is a single atomic step.

#include "engine/coding.hpp"
#include "engine/posix_io.hpp"
#include "engine/crc32.hpp"
#include "engine/version_edit.hpp"
#include "table/comparator.hpp"

#include <cerrno>
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <fcntl.h>

namespace manifest {

inline constexpr size_t kHeaderSize = 8;
// A single edit never gets near this; anything larger is corruption.
inline constexpr uint32_t kMaxRecordSize = 64u * 1024u * 1024u;
inline constexpr std::string_view kCurrentFileName = "CURRENT";
inline constexpr std::string_view kManifestPrefix = "MANIFEST-";

inline std::string ManifestBaseName(uint64_t number) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "MANIFEST-%06llu", static_cast<unsigned long long>(number));
    return buf;
}

inline std::filesystem::path ManifestFileName(const std::filesystem::path& dir, uint64_t number) {
    return dir / ManifestBaseName(number);
}

// "MANIFEST-000012" -> 12.
inline std::optional<uint64_t> ParseManifestName(std::string_view name) {
    if (!name.starts_with(kManifestPrefix) || name.size() == kManifestPrefix.size()) {
        return std::nullopt;
    }
    name.remove_prefix(kManifestPrefix.size());
    uint64_t number = 0;
    auto [ptr, ec] = std::from_chars(name.data(), name.data() + name.size(), number);
    if (ec != std::errc{} || ptr != name.data() + name.size()) {
        return std::nullopt;
    }
    return number;
}

namespace detail {

[[noreturn]] inline void ThrowErrno(int err, const std::string& what) {
    throw std::system_error(err, std::generic_category(), what);
}

inline void WriteAll(int fd, const char* data, size_t n, const std::filesystem::path& path) {
    while (n > 0) {
        const ssize_t w = io::Write(fd, data, n, path);
        if (w < 0) {
            if (errno == EINTR) continue;
            ThrowErrno(errno, "write failed: " + path.string());
        }
        data += w;
        n -= static_cast<size_t>(w);
    }
}

inline void SyncDir(const std::filesystem::path& dir) {
    if (io::SyncDirectory(dir) < 0) ThrowErrno(errno, "Failed to fsync directory: " + dir.string());
}

} // namespace detail

// Appends framed records to a manifest file. Not thread-safe.
class Writer {
public:
    // Creates (truncates) the file.
    explicit Writer(std::filesystem::path path) : path_(std::move(path)) {
        fd_ = io::Open(path_, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC, 0644);
        if (fd_ < 0) detail::ThrowErrno(errno, "Failed to create manifest: " + path_.string());
    }
    ~Writer() {
        if (fd_ >= 0) io::Close(fd_);
    }
    Writer(const Writer&) = delete;
    Writer& operator=(const Writer&) = delete;
    Writer(Writer&& other) noexcept
        : path_(std::move(other.path_)), fd_(std::exchange(other.fd_, -1)), size_(other.size_) {}
    Writer& operator=(Writer&& other) noexcept {
        if (this != &other) {
            if (fd_ >= 0) io::Close(fd_);
            path_ = std::move(other.path_);
            fd_ = std::exchange(other.fd_, -1);
            size_ = other.size_;
        }
        return *this;
    }

    // Appends one edit and makes it durable before returning.
    void AddRecord(const VersionEdit& edit) { AddRawRecord(edit.Encode()); }

    void AddRawRecord(std::string_view payload) {
        if (payload.size() > kMaxRecordSize) {
            throw std::length_error("manifest record too large");
        }
        std::string buf;
        buf.reserve(kHeaderSize + payload.size());
        buf.resize(4);
        coding::PutFixed32(buf, static_cast<uint32_t>(payload.size()));
        buf.append(payload);
        coding::EncodeFixed32(buf.data(), crc32::Checksum(buf.data() + 4, buf.size() - 4));
        detail::WriteAll(fd_, buf.data(), buf.size(), path_);
        if (io::Fdatasync(fd_, path_) < 0) {
            detail::ThrowErrno(errno, "fdatasync failed: " + path_.string());
        }
        size_ += buf.size();
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
    [[nodiscard]] uint64_t size() const noexcept { return size_; }

private:
    std::filesystem::path path_;
    int fd_ = -1;
    uint64_t size_ = 0;
};

// Result of folding every edit of a manifest together.
struct VersionState {
    // A column family other than the default one.
    struct ColumnFamily {
        std::string name;
        uint64_t log_number = 0;
        bool operator==(const ColumnFamily&) const = default;
    };

    uint64_t log_number = 0;  // the default column family's
    uint64_t next_file_number = 0;
    SequenceNumber last_sequence = 0;
    std::map<uint64_t, TableFileInfo> files;  // live tables (all column families) by file number
    std::map<uint32_t, ColumnFamily> column_families;  // live ones other than the default
    uint32_t max_column_family = 0;
    // Options::comparator's name; empty = the bytewise one (never recorded).
    std::string comparator;

    // WALs older than this hold nothing that isn't in a table.
    [[nodiscard]] uint64_t MinLogNumber() const {
        uint64_t n = log_number;
        for (const auto& [id, cf] : column_families) n = std::min(n, cf.log_number);
        return n;
    }
    [[nodiscard]] uint64_t LogNumberOf(uint32_t column_family) const {
        if (column_family == 0) return log_number;
        auto it = column_families.find(column_family);
        return it == column_families.end() ? 0 : it->second.log_number;
    }
    [[nodiscard]] bool HasColumnFamily(uint32_t id) const { return id == 0 || column_families.contains(id); }

    // What `comparator` holds for `cmp`: nothing for the bytewise order.
    static std::string RecordedName(const sstable::Comparator* cmp) {
        const std::string_view name = cmp->Name();
        return name == sstable::BytewiseComparator()->Name() ? std::string() : std::string(name);
    }
    // Throws std::invalid_argument unless the database was created with
    // `cmp`'s key order: its tables are sorted by it.
    void CheckComparator(const sstable::Comparator* cmp) const {
        if (comparator == RecordedName(cmp)) return;
        const std::string recorded = comparator.empty() ? std::string(sstable::BytewiseComparator()->Name()) : comparator;
        throw std::invalid_argument("the database was created with comparator " + recorded + ", not " +
                                    std::string(cmp->Name()));
    }

    // Applies `edit` on top of this state. Throws ManifestCorruptionError if
    // the edit is inconsistent with the state.
    void Apply(const VersionEdit& edit) {
        if (edit.log_number) log_number = *edit.log_number;
        if (edit.next_file_number) next_file_number = *edit.next_file_number;
        if (edit.last_sequence) last_sequence = *edit.last_sequence;
        if (edit.max_column_family) max_column_family = std::max(max_column_family, *edit.max_column_family);
        if (edit.comparator) {
            if (!comparator.empty() && comparator != *edit.comparator) {
                throw ManifestCorruptionError("comparator changes from " + comparator + " to " + *edit.comparator);
            }
            comparator = *edit.comparator;
        }
        for (const auto& [id, name] : edit.added_column_families) {
            if (HasColumnFamily(id)) {
                throw ManifestCorruptionError("column family " + std::to_string(id) + " added twice");
            }
            column_families.emplace(id, ColumnFamily{name, 0});
            max_column_family = std::max(max_column_family, id);
        }
        for (const auto& [id, number] : edit.column_family_log_numbers) {
            auto it = column_families.find(id);
            if (it == column_families.end()) {
                throw ManifestCorruptionError("log number for unknown column family " + std::to_string(id));
            }
            it->second.log_number = number;
        }
        for (uint64_t number : edit.deleted_files) {
            if (files.erase(number) == 0) {
                throw ManifestCorruptionError("deleting unknown table " + std::to_string(number));
            }
        }
        for (const auto& f : edit.new_files) {
            if (!HasColumnFamily(f.column_family)) {
                throw ManifestCorruptionError("table " + std::to_string(f.number) + " of unknown column family " +
                                              std::to_string(f.column_family));
            }
            if (!files.emplace(f.number, f).second) {
                throw ManifestCorruptionError("table " + std::to_string(f.number) + " added twice");
            }
        }
        for (uint32_t id : edit.dropped_column_families) {
            if (column_families.erase(id) == 0) {
                throw ManifestCorruptionError("dropping unknown column family " + std::to_string(id));
            }
            std::erase_if(files, [&](const auto& entry) { return entry.second.column_family == id; });
        }
    }

    // An edit that recreates this state from scratch (first record of a
    // freshly written manifest).
    [[nodiscard]] VersionEdit Snapshot() const {
        VersionEdit edit;
        edit.log_number = log_number;
        edit.next_file_number = next_file_number;
        edit.last_sequence = last_sequence;
        if (max_column_family > 0) edit.max_column_family = max_column_family;
        if (!comparator.empty()) edit.comparator = comparator;
        for (const auto& [id, cf] : column_families) {
            edit.added_column_families.emplace(id, cf.name);
            edit.column_family_log_numbers.emplace(id, cf.log_number);
        }
        for (const auto& [number, f] : files) edit.AddFile(f);
        return edit;
    }
};

struct ReadResult {
    VersionState state;
    size_t edits = 0;
    // True if the file ends in a partial record (crash during an append).
    // That edit was never acknowledged, so it is ignored.
    bool torn_tail = false;
};

// Reads and replays a whole manifest. A torn final record is tolerated; a
// checksum mismatch, a malformed edit, or a manifest without the required
// fields throws ManifestCorruptionError.
inline ReadResult ReadManifest(const std::filesystem::path& path) {
    const int fd = io::Open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) detail::ThrowErrno(errno, "Failed to open manifest: " + path.string());
    std::string data;
    {
        char buf[64 * 1024];
        for (;;) {
            const ssize_t r = io::Read(fd, buf, sizeof(buf), path);
            if (r < 0) {
                if (errno == EINTR) continue;
                const int err = errno;
                io::Close(fd);
                detail::ThrowErrno(err, "Failed to read manifest: " + path.string());
            }
            if (r == 0) break;
            data.append(buf, static_cast<size_t>(r));
        }
        io::Close(fd);
    }

    ReadResult result;
    bool have_log = false, have_next = false, have_seq = false;
    std::string_view rest = data;
    while (!rest.empty()) {
        if (rest.size() < kHeaderSize) {
            result.torn_tail = true;
            break;
        }
        const uint32_t expected = coding::DecodeFixed32(rest.data());
        const uint32_t length = coding::DecodeFixed32(rest.data() + 4);
        if (length > kMaxRecordSize) {
            throw ManifestCorruptionError("invalid record length in " + path.string());
        }
        if (rest.size() - kHeaderSize < length) {
            result.torn_tail = true;
            break;
        }
        if (crc32::Checksum(rest.data() + 4, 4 + size_t{length}) != expected) {
            throw ManifestCorruptionError("checksum mismatch in " + path.string());
        }
        const VersionEdit edit = VersionEdit::Decode(rest.substr(kHeaderSize, length));
        have_log |= edit.log_number.has_value();
        have_next |= edit.next_file_number.has_value();
        have_seq |= edit.last_sequence.has_value();
        result.state.Apply(edit);
        ++result.edits;
        rest.remove_prefix(kHeaderSize + length);
    }
    if (!have_log || !have_next || !have_seq) {
        throw ManifestCorruptionError("manifest is missing required fields: " + path.string());
    }
    return result;
}

// Returns the manifest file name stored in CURRENT, or std::nullopt if there
// is no CURRENT file. Throws ManifestCorruptionError if it is malformed.
inline std::optional<std::string> ReadCurrentFile(const std::filesystem::path& dir) {
    const auto path = dir / kCurrentFileName;
    const int fd = io::Open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT) return std::nullopt;
        detail::ThrowErrno(errno, "Failed to open " + path.string());
    }
    std::string content;
    char buf[256];
    for (;;) {
        const ssize_t r = io::Read(fd, buf, sizeof(buf), path);
        if (r < 0) {
            if (errno == EINTR) continue;
            const int err = errno;
            io::Close(fd);
            detail::ThrowErrno(err, "Failed to read " + path.string());
        }
        if (r == 0) break;
        content.append(buf, static_cast<size_t>(r));
        if (content.size() > 1024) break;
    }
    io::Close(fd);
    if (content.empty() || content.back() != '\n') {
        throw ManifestCorruptionError("CURRENT file is malformed");
    }
    content.pop_back();
    if (!ParseManifestName(content)) {
        throw ManifestCorruptionError("CURRENT does not name a manifest: " + content);
    }
    return content;
}

// Atomically points CURRENT at MANIFEST-<number>.
inline void SetCurrentFile(const std::filesystem::path& dir, uint64_t manifest_number) {
    const auto tmp = dir / "CURRENT.tmp";
    const std::string content = ManifestBaseName(manifest_number) + "\n";
    const int fd = io::Open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) detail::ThrowErrno(errno, "Failed to create " + tmp.string());
    try {
        detail::WriteAll(fd, content.data(), content.size(), tmp);
        if (io::Fsync(fd, tmp) < 0) detail::ThrowErrno(errno, "fsync failed: " + tmp.string());
    } catch (...) {
        io::Close(fd);
        std::error_code ec;
        std::filesystem::remove(tmp, ec);
        throw;
    }
    io::Close(fd);
    io::Rename(tmp, dir / kCurrentFileName);
    detail::SyncDir(dir);
}

} // namespace manifest
