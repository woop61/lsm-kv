#pragma once

#include "engine/internal_key.hpp"
#include "engine/crc32.hpp"

#include <cerrno>
#include <cstring>
#include <string_view>
#include <vector>
#include <filesystem>
#include <system_error>
#include <cstdint>
#include <utility>

#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

class WalWriter {
public:
    explicit WalWriter(const std::filesystem::path& path) : fd_(-1) {
        fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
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

    WalWriter(WalWriter&& other) noexcept : fd_(other.fd_) {
            other.fd_ = -1;
    }

    WalWriter& operator=(WalWriter&& other) noexcept {
        if (this != &other) {
            Close();
            fd_ = other.fd_;
            other.fd_ = -1;
        }
        return *this;
    }

    void AddRecord(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value) {
        const uint32_t key_len = static_cast<uint32_t>(key.size());
        const uint32_t val_len = static_cast<uint32_t>(value.size());
        const uint32_t payload_len = static_cast<uint32_t>(
                1 + sizeof(SequenceNumber) + sizeof(key_len) + key_len + sizeof(val_len) + val_len
        );
        std::vector<char> buffer;
        buffer.reserve(8 + payload_len); // 8 byte Header (CRC + Len) + Payload
        buffer.resize(8);

        // 1. Payload
        const auto raw_type = static_cast<uint8_t>(type);
        buffer.push_back(static_cast<char>(raw_type));

        AppendBytes(buffer, &seq, sizeof(seq));
        AppendBytes(buffer, &key_len, sizeof(key_len));
        buffer.insert(buffer.end(), key.begin(), key.end());

        AppendBytes(buffer, &val_len, sizeof(val_len));
        buffer.insert(buffer.end(), value.begin(), value.end());

        // 2. Calculating CRC
        const void* payload_ptr = buffer.data() + 8;
        const uint32_t checksum = crc32::Checksum(payload_ptr, payload_len);

        // 3. Header
        std::memcpy(buffer.data(), &checksum, sizeof(checksum));
        std::memcpy(buffer.data() + 4, &payload_len, sizeof(payload_len));

        WriteAll(buffer.data(), buffer.size());
    }

    void Sync() {
        if (fd_ >= 0) {
            if (::fdatasync(fd_) < 0) {
                throw std::system_error(errno, std::generic_category(), "Failed to fdatasync WAL file");
            }
        }
    }

    void Close() noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

private:
    static void AppendBytes(std::vector<char>& dest, const void* src, size_t size) {
        const auto* byte_src = static_cast<const char*>(src);
        dest.insert(dest.end(), byte_src, byte_src + size);
    }

    void WriteAll(const void* data, size_t total_bytes) {
        const auto* ptr = static_cast<const char*>(data);
        size_t bytes_written = 0;

        while (bytes_written < total_bytes) {
            ssize_t result = ::write(fd_, ptr + bytes_written, total_bytes - bytes_written);
            if (result < 0) {
                if (errno == EINTR) {
                    continue;
                }
                throw std::system_error(errno, std::generic_category(), "System write failed on WAL file");
            }
            bytes_written += static_cast<size_t>(result);
        }
    }

    int fd_;
};
