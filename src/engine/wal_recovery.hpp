#pragma once

#include "engine/memtable.hpp"
#include "engine/posix_io.hpp"
#include "engine/wal_reader.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <stdexcept>
#include <string>
#include <system_error>

#include <fcntl.h>

enum class WalRecoveryMode {
    // A torn record at the very end of the log (crash mid-append) is expected
    // and dropped. A checksum/format failure is treated as real data loss and
    // RecoverMemTable throws WalCorruptionError.
    kTolerateTornTail,
    // Replay every record up to the first bad one, whatever the reason, and
    // drop the rest. Never throws for log contents.
    kPointInTime,
};

struct WalRecoveryOptions {
    WalRecoveryMode mode{WalRecoveryMode::kTolerateTornTail};
    // Truncate the file to the last good record so that a writer reopening
    // the log in append mode doesn't write new records after garbage.
    bool truncate_invalid_tail{true};
};

struct WalRecoveryResult {
    uint64_t records_applied{0};
    SequenceNumber max_sequence{0};
    WalReadStatus stop_status{WalReadStatus::kEof};  // kEof, kTornTail or kCorruption
    uint64_t valid_bytes{0};     // length of the good prefix of the log
    uint64_t dropped_bytes{0};   // bytes past valid_bytes that were not replayed
    bool truncated{false};
    std::string error;
};

class WalCorruptionError : public std::runtime_error {
public:
    WalCorruptionError(const std::string& what, uint64_t offset)
        : std::runtime_error(what), offset_(offset) {}

    [[nodiscard]] uint64_t offset() const noexcept { return offset_; }

private:
    uint64_t offset_;
};

namespace wal_detail {

inline void TruncateAndSync(const std::filesystem::path& path, uint64_t size) {
    const int fd = io::Open(path, O_WRONLY | O_CLOEXEC);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to open WAL for truncation: " + path.string());
    }
    if (io::Ftruncate(fd, size, path) < 0 || io::Fsync(fd, path) < 0) {
        const int err = errno;
        io::Close(fd);
        throw std::system_error(err, std::generic_category(), "Failed to truncate WAL: " + path.string());
    }
    io::Close(fd);
}

} // namespace wal_detail

// Replays a WAL: calls apply(record) for every good record, in order. A
// missing file is a fresh database and yields an empty result.
// result.max_sequence is the highest sequence in the log (of any column
// family); the DB continues its global sequence counter from there.
//
// Two-phase commit markers (WalRecordKind other than kData) go to `markers`
// if given, else are skipped; they don't count in records_applied or
// max_sequence. A commit's updates are data records like any batch's.
template <typename Apply>
inline WalRecoveryResult RecoverWal(const std::filesystem::path& path, Apply&& apply,
                                    const WalRecoveryOptions& options = {},
                                    const std::function<void(const WalRecord&)>* markers = nullptr) {
    WalRecoveryResult result;

    std::error_code ec;
    if (!std::filesystem::exists(path, ec)) {
        if (ec) {
            throw std::system_error(ec, "Failed to stat WAL file: " + path.string());
        }
        return result;
    }
    const uint64_t file_size = std::filesystem::file_size(path);

    WalReader reader(path);
    WalRecord record;
    WalReadStatus status;
    while ((status = reader.ReadRecord(record)) == WalReadStatus::kOk) {
        if (record.kind != WalRecordKind::kData) {
            if (markers != nullptr) (*markers)(static_cast<const WalRecord&>(record));
            continue;
        }
        apply(static_cast<const WalRecord&>(record));
        result.max_sequence = std::max(result.max_sequence, record.sequence);
        ++result.records_applied;
    }

    result.stop_status = status;
    result.valid_bytes = reader.ValidBytes();
    result.dropped_bytes = file_size - result.valid_bytes;
    result.error = reader.Error();

    if (status == WalReadStatus::kCorruption && options.mode == WalRecoveryMode::kTolerateTornTail) {
        // Leave the file untouched so it can be inspected or recovered with
        // kPointInTime explicitly.
        throw WalCorruptionError("WAL corruption in " + path.string() + " at offset " +
                                     std::to_string(result.valid_bytes) + ": " + result.error,
                                 result.valid_bytes);
    }

    if (options.truncate_invalid_tail && result.dropped_bytes > 0) {
        wal_detail::TruncateAndSync(path, result.valid_bytes);
        result.truncated = true;
    }

    return result;
}

// Replays the default column family's records of a WAL into `memtable`
// (records of other column families are skipped, but still count in
// result.max_sequence and records_applied).
inline WalRecoveryResult RecoverMemTable(const std::filesystem::path& path,
                                         MemTable& memtable,
                                         const WalRecoveryOptions& options = {}) {
    return RecoverWal(
            path,
            [&](const WalRecord& r) {
                if (r.column_family == 0) memtable.Add(r.sequence, r.type, r.key, r.value);
            },
            options);
}
