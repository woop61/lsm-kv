#pragma once

#include "engine/coding.hpp"
#include "engine/crc32.hpp"
#include "engine/internal_key.hpp"
#include "engine/posix_io.hpp"
#include "engine/wal_format.hpp"
#include "engine/write_batch.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <fcntl.h>

class WalWriter {
public:
    explicit WalWriter(const std::filesystem::path& path) : path_(path), fd_(-1) {
        fd_ = io::Open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd_ < 0) {
            throw std::system_error(errno, std::generic_category(),
                                    "Failed to open WAL file: " + path.string());
        }
    }

    ~WalWriter() {
        Close();
    }

    WalWriter(const WalWriter&) = delete;
    WalWriter& operator=(const WalWriter&) = delete;

    WalWriter(WalWriter&& other) noexcept
        : path_(std::move(other.path_)), fd_(std::exchange(other.fd_, -1)), size_(other.size_) {}

    WalWriter& operator=(WalWriter&& other) noexcept {
        if (this != &other) {
            Close();
            path_ = std::move(other.path_);
            fd_ = std::exchange(other.fd_, -1);
            size_ = other.size_;
        }
        return *this;
    }

    // Serializes one record into a single buffer and appends it with one
    // write loop. See wal_format.hpp for the layout.
    void AddRecord(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value) {
        if (fd_ < 0) {
            throw std::logic_error("WalWriter::AddRecord on a closed WAL");
        }
        const size_t payload_size = wal::kMinPayloadSize + key.size() + value.size();
        if (payload_size > wal::kMaxPayloadSize) {
            throw std::length_error("WAL record exceeds maximum payload size");
        }
        const auto payload_len = static_cast<uint32_t>(payload_size);

        std::string buffer;
        buffer.reserve(wal::kHeaderSize + payload_size);
        buffer.resize(wal::kChecksumSize);           // CRC placeholder
        coding::PutFixed32(buffer, payload_len);     // length

        buffer.push_back(static_cast<char>(static_cast<uint8_t>(type)));
        coding::PutFixed64(buffer, seq);
        coding::PutFixed32(buffer, static_cast<uint32_t>(key.size()));
        buffer.append(key);
        coding::PutFixed32(buffer, static_cast<uint32_t>(value.size()));
        buffer.append(value);

        // CRC covers length + payload.
        const uint32_t checksum = crc32::Checksum(buffer.data() + wal::kChecksumSize,
                                                  wal::kLengthSize + payload_size);
        coding::EncodeFixed32(buffer.data(), checksum);

        WriteAll(buffer.data(), buffer.size());
    }

    // Appends every update of `batch` as one batch record; update i gets
    // sequence first_sequence + i. A batch of one update is written as a
    // plain record (same meaning, older format).
    void AddBatch(SequenceNumber first_sequence, const WriteBatch& batch) {
        if (fd_ < 0) {
            throw std::logic_error("WalWriter::AddBatch on a closed WAL");
        }
        if (batch.Empty()) {
            throw std::invalid_argument("WalWriter::AddBatch with an empty batch");
        }
        if (batch.Count() == 1 && batch.ColumnFamilies().empty()) {
            batch.ForEach([&](uint32_t, ValueType type, std::string_view key, std::string_view value) {
                AddRecord(first_sequence, type, key, value);
            });
            return;
        }
        const size_t payload_size = wal::kBatchHeaderSize + batch.ApproximateSize();
        if (payload_size > wal::kMaxPayloadSize || batch.Count() > UINT32_MAX) {
            throw std::length_error("WAL batch record exceeds maximum payload size");
        }
        std::string buffer;
        buffer.reserve(wal::kHeaderSize + payload_size);
        buffer.resize(wal::kChecksumSize);
        coding::PutFixed32(buffer, static_cast<uint32_t>(payload_size));
        buffer.push_back(static_cast<char>(wal::kBatchRecordType));
        coding::PutFixed64(buffer, first_sequence);
        coding::PutFixed32(buffer, static_cast<uint32_t>(batch.Count()));
        buffer.append(batch.Rep());
        const uint32_t checksum = crc32::Checksum(buffer.data() + wal::kChecksumSize,
                                                  wal::kLengthSize + payload_size);
        coding::EncodeFixed32(buffer.data(), checksum);
        WriteAll(buffer.data(), buffer.size());
    }

    // Appends a two-phase commit record (wal_format.hpp): `type` is one of
    // kPrepareRecordType, kCommitRecordType, kRollbackRecordType. `batch`
    // may be empty.
    void AddNamedBatch(uint8_t type, SequenceNumber first_sequence, std::string_view name, const WriteBatch& batch) {
        if (fd_ < 0) {
            throw std::logic_error("WalWriter::AddNamedBatch on a closed WAL");
        }
        const size_t payload_size = wal::kNamedHeaderSize + name.size() + batch.Rep().size();
        if (payload_size > wal::kMaxPayloadSize || batch.Count() > UINT32_MAX) {
            throw std::length_error("WAL named batch record exceeds maximum payload size");
        }
        std::string buffer;
        buffer.reserve(wal::kHeaderSize + payload_size);
        buffer.resize(wal::kChecksumSize);
        coding::PutFixed32(buffer, static_cast<uint32_t>(payload_size));
        buffer.push_back(static_cast<char>(type));
        coding::PutFixed64(buffer, first_sequence);
        coding::PutFixed32(buffer, static_cast<uint32_t>(name.size()));
        buffer.append(name);
        coding::PutFixed32(buffer, static_cast<uint32_t>(batch.Count()));
        buffer.append(batch.Rep());
        const uint32_t checksum = crc32::Checksum(buffer.data() + wal::kChecksumSize,
                                                  wal::kLengthSize + payload_size);
        coding::EncodeFixed32(buffer.data(), checksum);
        WriteAll(buffer.data(), buffer.size());
    }

    void Sync() {
        if (fd_ >= 0) {
            if (io::Fdatasync(fd_, path_) < 0) {
                throw std::system_error(errno, std::generic_category(), "Failed to fdatasync WAL file");
            }
        }
    }

    void Close() noexcept {
        if (fd_ >= 0) {
            io::Close(fd_);
            fd_ = -1;
        }
    }

private:
    void WriteAll(const char* data, size_t total_bytes) {
        size_t bytes_written = 0;

        while (bytes_written < total_bytes) {
            ssize_t result = io::Write(fd_, data + bytes_written, total_bytes - bytes_written, path_);
            if (result < 0) {
                if (errno == EINTR) {
                    continue;
                }
                throw std::system_error(errno, std::generic_category(), "System write failed on WAL file");
            }
            bytes_written += static_cast<size_t>(result);
            size_ += static_cast<uint64_t>(result);
        }
    }

    std::filesystem::path path_;
    int fd_;
    uint64_t size_ = 0;  // bytes this writer appended

public:
    // Bytes appended through this writer (the file's size if it was new).
    [[nodiscard]] uint64_t size() const noexcept { return size_; }
};
