#pragma once

#include "engine/coding.hpp"
#include "engine/crc32.hpp"
#include "engine/internal_key.hpp"
#include "engine/posix_io.hpp"
#include "engine/wal_format.hpp"
#include "table/compression.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include <fcntl.h>

// What a WAL record is: an update to replay, or a two-phase commit marker
// (wal_format.hpp). Markers carry the transaction's name; a prepare marker
// also carries its writes (`value` = WriteBatch entries, `count` of them).
enum class WalRecordKind : uint8_t { kData, kPrepare, kCommit, kRollback };

struct WalRecord {
    WalRecordKind kind{WalRecordKind::kData};
    std::string name;    // markers only
    uint32_t count{0};   // prepare markers only
    uint32_t column_family{0};  // see engine/column_family.hpp
    ValueType type{ValueType::kTypeValue};
    SequenceNumber sequence{0};
    std::string key;
    std::string value;
};

enum class WalReadStatus {
    kOk,          // a record was decoded into the output argument
    kEof,         // clean end of file, the last record ended exactly at EOF
    kTornTail,    // the file ends in the middle of a record (crash during append)
    kCorruption,  // a complete record failed its checksum or could not be decoded
};

// Sequentially reads records written by WalWriter.
//
// Once ReadRecord returns anything other than kOk the reader stays at that
// status: a WAL has no resync markers, so nothing after a bad record can be
// trusted. ValidBytes() is the offset just past the last good record, which
// is the length the file can be truncated to.
//
// A batch record is checked and decoded as a whole, then handed out one
// update per ReadRecord() call. ValidBytes() already counts the whole batch
// once its first update has been returned.
class WalReader {
public:
    explicit WalReader(const std::filesystem::path& path) : path_(path), fd_(-1) {
        fd_ = io::Open(path, O_RDONLY | O_CLOEXEC);
        if (fd_ < 0) {
            throw std::system_error(errno, std::generic_category(),
                                    "Failed to open WAL file for reading: " + path.string());
        }
    }

    ~WalReader() {
        if (fd_ >= 0) {
            io::Close(fd_);
        }
    }

    WalReader(const WalReader&) = delete;
    WalReader& operator=(const WalReader&) = delete;

    WalReader(WalReader&& other) noexcept
        : path_(std::move(other.path_)),
          fd_(std::exchange(other.fd_, -1)),
          valid_bytes_(other.valid_bytes_),
          final_status_(other.final_status_),
          error_(std::move(other.error_)),
          scratch_(std::move(other.scratch_)),
          pending_(std::move(other.pending_)) {}

    WalReader& operator=(WalReader&&) = delete;

    WalReadStatus ReadRecord(WalRecord& record) {
        if (!pending_.empty()) {
            record = std::move(pending_.front());
            pending_.pop_front();
            return WalReadStatus::kOk;
        }
        if (final_status_ != WalReadStatus::kOk) {
            return final_status_;
        }

        char header[wal::kHeaderSize];
        const size_t header_read = ReadFull(header, sizeof(header));
        if (header_read == 0) {
            return Finish(WalReadStatus::kEof, {});
        }
        if (header_read < sizeof(header)) {
            return Finish(WalReadStatus::kTornTail, "truncated record header");
        }

        const uint32_t expected_crc = coding::DecodeFixed32(header);
        uint32_t payload_len = coding::DecodeFixed32(header + wal::kChecksumSize);

        if (payload_len < wal::kMinPayloadSize || payload_len > wal::kMaxPayloadSize) {
            // The length field is covered by the CRC, but we can't check the
            // CRC without the payload, and an absurd length would make us read
            // (or allocate) garbage. Reject it up front.
            return Finish(WalReadStatus::kCorruption, "invalid record length " + std::to_string(payload_len));
        }

        // scratch_ = length bytes + payload, exactly the range the CRC covers.
        scratch_.resize(wal::kLengthSize + payload_len);
        std::memcpy(scratch_.data(), header + wal::kChecksumSize, wal::kLengthSize);
        const size_t payload_read = ReadFull(scratch_.data() + wal::kLengthSize, payload_len);
        if (payload_read < payload_len) {
            return Finish(WalReadStatus::kTornTail, "truncated record payload");
        }

        const uint32_t actual_crc = crc32::Checksum(scratch_.data(), scratch_.size());
        if (actual_crc != expected_crc) {
            return Finish(WalReadStatus::kCorruption, "checksum mismatch");
        }

        const char* payload = scratch_.data() + wal::kLengthSize;
        const uint32_t stored_len = payload_len;
        if (static_cast<uint8_t>(payload[0]) == wal::kCompressedRecordType) {
            // Intact (the CRC matched), so a problem from here on is not a
            // torn write.
            std::string error;
            if (!Decompress(payload, payload_len, inflated_, error)) {
                return Finish(WalReadStatus::kCorruption, error);
            }
            payload = inflated_.data();
            payload_len = static_cast<uint32_t>(inflated_.size());
        }
        const auto record_type = static_cast<uint8_t>(payload[0]);
        if (record_type == wal::kPrepareRecordType || record_type == wal::kCommitRecordType ||
            record_type == wal::kRollbackRecordType) {
            if (!DecodeNamed(payload, payload_len, pending_)) {
                pending_.clear();
                return Finish(WalReadStatus::kCorruption, "malformed two-phase commit record");
            }
            record = std::move(pending_.front());
            pending_.pop_front();
        } else if (record_type == wal::kBatchRecordType) {
            if (!DecodeBatch(payload, payload_len, pending_)) {
                pending_.clear();
                return Finish(WalReadStatus::kCorruption, "malformed batch record");
            }
            record = std::move(pending_.front());
            pending_.pop_front();
        } else if (!DecodePayload(payload, payload_len, record)) {
            return Finish(WalReadStatus::kCorruption, "malformed record payload");
        }

        valid_bytes_ += wal::kHeaderSize + stored_len;
        return WalReadStatus::kOk;
    }

    // Offset just past the last record that was read successfully.
    [[nodiscard]] uint64_t ValidBytes() const noexcept { return valid_bytes_; }

    // Human-readable reason for kTornTail / kCorruption, empty otherwise.
    [[nodiscard]] const std::string& Error() const noexcept { return error_; }

private:
    WalReadStatus Finish(WalReadStatus status, std::string error) {
        final_status_ = status;
        error_ = std::move(error);
        return status;
    }

    // Reads up to n bytes, retrying on EINTR and short reads. Returns fewer
    // than n only at EOF.
    size_t ReadFull(char* dst, size_t n) {
        size_t total = 0;
        while (total < n) {
            const ssize_t r = io::Read(fd_, dst + total, n - total, path_);
            if (r < 0) {
                if (errno == EINTR) {
                    continue;
                }
                throw std::system_error(errno, std::generic_category(), "System read failed on WAL file");
            }
            if (r == 0) {
                break;
            }
            total += static_cast<size_t>(r);
        }
        return total;
    }

    // A compressed record's payload -> the payload it holds. Throws if the
    // codec is missing from this build: recovery must stop there, not treat
    // the rest of the WAL as a torn tail and drop it.
    static bool Decompress(const char* data, size_t size, std::string& out, std::string& error) {
        if (size < wal::kCompressedHeaderSize) {
            error = "compressed record too short";
            return false;
        }
        const auto codec = static_cast<uint8_t>(data[1]);
        const uint32_t raw_len = coding::DecodeFixed32(data + 2);
        if (codec == 0 || codec > static_cast<uint8_t>(sstable::CompressionType::kZstd) ||
            raw_len < wal::kMinPayloadSize || raw_len > wal::kMaxPayloadSize) {
            error = "malformed compressed record header";
            return false;
        }
        const auto type = static_cast<sstable::CompressionType>(codec);
        if (!sstable::CompressionSupported(type)) {
            throw std::runtime_error(std::string("WAL record is compressed with ") + sstable::CompressionName(type) +
                                     ", which this build does not have");
        }
        try {
            out = sstable::Uncompress(type, std::string_view(data + wal::kCompressedHeaderSize,
                                                             size - wal::kCompressedHeaderSize));
        } catch (const sstable::CorruptionError& e) {
            error = std::string("compressed record does not decode: ") + e.what();
            return false;
        }
        if (out.size() != raw_len || static_cast<uint8_t>(out[0]) == wal::kCompressedRecordType) {
            error = "compressed record has the wrong contents";
            return false;
        }
        return true;
    }

    static bool DecodePayload(const char* data, size_t size, WalRecord& record) {
        const char* const end = data + size;
        const char* p = data;

        const auto raw_type = static_cast<uint8_t>(*p++);
        if (!IsKnownValueType(raw_type)) {
            return false;
        }

        const SequenceNumber seq = coding::DecodeFixed64(p);
        p += 8;

        const uint32_t key_len = coding::DecodeFixed32(p);
        p += 4;
        if (static_cast<size_t>(end - p) < static_cast<size_t>(key_len) + 4) {
            return false;
        }
        const char* key_ptr = p;
        p += key_len;

        const uint32_t val_len = coding::DecodeFixed32(p);
        p += 4;
        if (static_cast<size_t>(end - p) != val_len) {
            return false;  // must consume the payload exactly
        }

        record.kind = WalRecordKind::kData;
        record.name.clear();
        record.count = 0;
        record.column_family = 0;  // plain records are always the default column family
        record.type = static_cast<ValueType>(raw_type);
        record.sequence = seq;
        record.key.assign(key_ptr, key_len);
        record.value.assign(p, val_len);
        return true;
    }

    // Decodes a whole batch record into `out` (nothing is trusted unless the
    // entire payload parses and holds exactly `count` entries).
    static bool DecodeBatch(const char* data, size_t size, std::deque<WalRecord>& out) {
        if (size < wal::kBatchHeaderSize) return false;
        const char* const end = data + size;
        const char* p = data + 1;
        const SequenceNumber first = coding::DecodeFixed64(p);
        p += 8;
        const uint32_t count = coding::DecodeFixed32(p);
        p += 4;
        // Each entry takes at least 9 bytes: rejects absurd counts before
        // allocating anything.
        if (count == 0) return false;
        return DecodeEntries(p, end, first, count, out);
    }

    // A named (two-phase commit) record: a prepare marker holding its
    // entries, or a commit's entries followed by its marker, or a rollback
    // marker.
    static bool DecodeNamed(const char* data, size_t size, std::deque<WalRecord>& out) {
        if (size < wal::kNamedHeaderSize) return false;
        const char* const end = data + size;
        const auto type = static_cast<uint8_t>(data[0]);
        const char* p = data + 1;
        const SequenceNumber first = coding::DecodeFixed64(p);
        p += 8;
        const uint32_t name_len = coding::DecodeFixed32(p);
        p += 4;
        if (static_cast<size_t>(end - p) < static_cast<size_t>(name_len) + 4) return false;
        std::string name(p, name_len);
        p += name_len;
        const uint32_t count = coding::DecodeFixed32(p);
        p += 4;
        std::deque<WalRecord> records;
        if (count > 0) {
            // Prepared writes have no sequence yet: decode them at 1 to check them.
            if (!DecodeEntries(p, end, type == wal::kCommitRecordType ? first : 1, count, records)) return false;
        } else if (p != end) {
            return false;
        }
        WalRecord marker;
        marker.name = std::move(name);
        if (type == wal::kPrepareRecordType) {
            if (first != 0) return false;
            marker.kind = WalRecordKind::kPrepare;
            marker.count = count;
            marker.value.assign(p, static_cast<size_t>(end - p));
            records.clear();
        } else if (type == wal::kCommitRecordType) {
            marker.kind = WalRecordKind::kCommit;
        } else {
            if (first != 0 || count != 0) return false;
            marker.kind = WalRecordKind::kRollback;
        }
        records.push_back(std::move(marker));
        out = std::move(records);
        return true;
    }

    static bool DecodeEntries(const char* p, const char* end, SequenceNumber first, uint32_t count,
                              std::deque<WalRecord>& out) {
        if (count == 0 || count > static_cast<size_t>(end - p) / 9) return false;
        if (first > kMaxSequenceNumber || count - 1 > kMaxSequenceNumber - first) return false;

        std::deque<WalRecord> records;
        for (uint32_t i = 0; i < count; ++i) {
            if (end - p < 9) return false;
            auto raw_type = static_cast<uint8_t>(*p++);
            uint32_t column_family = 0;
            if ((raw_type & 0x80) != 0) {  // kColumnFamilyEntryFlag (write_batch.hpp)
                raw_type = static_cast<uint8_t>(raw_type & 0x7F);
                if (end - p < 12) return false;
                column_family = coding::DecodeFixed32(p);
                p += 4;
                if (column_family == 0) return false;  // the default one is never tagged
            }
            if (!IsKnownValueType(raw_type)) return false;
            const uint32_t key_len = coding::DecodeFixed32(p);
            p += 4;
            if (static_cast<size_t>(end - p) < static_cast<size_t>(key_len) + 4) return false;
            const char* key_ptr = p;
            p += key_len;
            const uint32_t val_len = coding::DecodeFixed32(p);
            p += 4;
            if (static_cast<size_t>(end - p) < val_len) return false;
            WalRecord r;
            r.column_family = column_family;
            r.type = static_cast<ValueType>(raw_type);
            r.sequence = first + i;
            r.key.assign(key_ptr, key_len);
            r.value.assign(p, val_len);
            p += val_len;
            records.push_back(std::move(r));
        }
        if (p != end) return false;  // must consume the payload exactly
        out = std::move(records);
        return true;
    }

    std::filesystem::path path_;
    int fd_;
    uint64_t valid_bytes_{0};
    WalReadStatus final_status_{WalReadStatus::kOk};
    std::string error_;
    std::string scratch_;
    std::string inflated_;  // a compressed record's payload
    std::deque<WalRecord> pending_;  // rest of the current batch
};
