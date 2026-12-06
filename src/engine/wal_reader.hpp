#pragma once

#include "engine/crc32.hpp"
#include "engine/internal_key.hpp"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

// Reads records written by WalWriter.
//
// Record layout (little-endian, host order):
//   [crc32 : u32][payload_len : u32][payload]
//   payload = [type : u8][seq : u64][key_len : u32][key][val_len : u32][val]
//
// Reading stops at the first record that is truncated or fails its checksum.
// A torn record at the end of the newest log is normal after a crash; the
// caller decides whether a bad record elsewhere is fatal.
class WalReader {
public:
    struct Record {
        ValueType type;
        SequenceNumber seq;
        std::string key;
        std::string value;
    };

    enum class EndState {
        kClean,      // every byte of the file was consumed by valid records
        kTruncated,  // file ends in the middle of a record
        kCorrupted,  // checksum mismatch or malformed payload
    };

    explicit WalReader(const std::filesystem::path& path) { data_ = ReadFile(path); }

    // Returns false when there are no more valid records; see end_state().
    bool ReadRecord(Record& out) {
        if (offset_ == data_.size()) {
            end_state_ = EndState::kClean;
            return false;
        }
        if (data_.size() - offset_ < kHeaderSize) {
            end_state_ = EndState::kTruncated;
            return false;
        }

        uint32_t crc = 0;
        uint32_t payload_len = 0;
        std::memcpy(&crc, data_.data() + offset_, sizeof(crc));
        std::memcpy(&payload_len, data_.data() + offset_ + 4, sizeof(payload_len));

        if (data_.size() - offset_ - kHeaderSize < payload_len) {
            end_state_ = EndState::kTruncated;
            return false;
        }

        const char* payload = data_.data() + offset_ + kHeaderSize;
        if (crc32::Checksum(payload, payload_len) != crc || !ParsePayload(payload, payload_len, out)) {
            end_state_ = EndState::kCorrupted;
            return false;
        }

        offset_ += kHeaderSize + payload_len;
        return true;
    }

    [[nodiscard]] EndState end_state() const noexcept { return end_state_; }
    // Bytes consumed by valid records so far.
    [[nodiscard]] size_t valid_bytes() const noexcept { return offset_; }

private:
    static constexpr size_t kHeaderSize = 8;

    static bool ParsePayload(const char* p, size_t len, Record& out) {
        constexpr size_t kFixed = 1 + sizeof(SequenceNumber) + 4 + 4;
        if (len < kFixed) {
            return false;
        }
        const uint8_t raw_type = static_cast<uint8_t>(p[0]);
        if (raw_type != static_cast<uint8_t>(ValueType::kTypeValue) &&
            raw_type != static_cast<uint8_t>(ValueType::kTypeDeletion)) {
            return false;
        }
        size_t pos = 1;
        SequenceNumber seq = 0;
        std::memcpy(&seq, p + pos, sizeof(seq));
        pos += sizeof(seq);

        uint32_t key_len = 0;
        std::memcpy(&key_len, p + pos, sizeof(key_len));
        pos += sizeof(key_len);
        if (len - pos < static_cast<size_t>(key_len) + 4) {
            return false;
        }
        std::string_view key(p + pos, key_len);
        pos += key_len;

        uint32_t val_len = 0;
        std::memcpy(&val_len, p + pos, sizeof(val_len));
        pos += sizeof(val_len);
        if (len - pos != val_len) {
            return false;
        }
        std::string_view value(p + pos, val_len);

        out.type = static_cast<ValueType>(raw_type);
        out.seq = seq;
        out.key.assign(key);
        out.value.assign(value);
        return true;
    }

    static std::vector<char> ReadFile(const std::filesystem::path& path) {
        const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            throw std::system_error(errno, std::generic_category(),
                                    "Failed to open WAL file for reading: " + path.string());
        }
        std::vector<char> buf;
        char chunk[64 * 1024];
        while (true) {
            const ssize_t n = ::read(fd, chunk, sizeof(chunk));
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                const int err = errno;
                ::close(fd);
                throw std::system_error(err, std::generic_category(),
                                        "Failed to read WAL file: " + path.string());
            }
            if (n == 0) {
                break;
            }
            buf.insert(buf.end(), chunk, chunk + n);
        }
        ::close(fd);
        return buf;
    }

    std::vector<char> data_;
    size_t offset_{0};
    EndState end_state_{EndState::kClean};
};
