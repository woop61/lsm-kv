#pragma once

// Thin RAII wrappers over POSIX file descriptors used by the SSTable code.

#include "engine/posix_io.hpp"
#include "table/rate_limiter.hpp"
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>

#include <fcntl.h>

namespace sstable {

namespace detail {

[[noreturn]] inline void ThrowErrno(const std::string& what) {
    throw std::system_error(errno, std::generic_category(), what);
}

} // namespace detail

// Sequential, append-only writer.
class WritableFile {
public:
    // `limiter`, when set, is charged for every byte appended.
    explicit WritableFile(const std::filesystem::path& path, RateLimiter* limiter = nullptr)
        : path_(path), limiter_(limiter) {
        fd_ = io::Open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd_ < 0) {
            detail::ThrowErrno("Failed to create file: " + path.string());
        }
    }

    ~WritableFile() { Close(); }

    WritableFile(const WritableFile&) = delete;
    WritableFile& operator=(const WritableFile&) = delete;

    void Append(std::string_view data) {
        if (limiter_ != nullptr) limiter_->Request(data.size());
        const char* ptr = data.data();
        size_t left = data.size();
        while (left > 0) {
            const ssize_t n = io::Write(fd_, ptr, left, path_);
            if (n < 0) {
                if (errno == EINTR) continue;
                detail::ThrowErrno("Write failed: " + path_.string());
            }
            ptr += n;
            left -= static_cast<size_t>(n);
        }
    }

    void Sync() {
        if (io::Fsync(fd_, path_) < 0) {
            detail::ThrowErrno("fsync failed: " + path_.string());
        }
    }

    void Close() noexcept {
        if (fd_ >= 0) {
            io::Close(fd_);
            fd_ = -1;
        }
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    RateLimiter* limiter_ = nullptr;
    int fd_ = -1;
};

// Positional reader; safe for concurrent use from multiple threads.
class RandomAccessFile {
public:
    explicit RandomAccessFile(const std::filesystem::path& path) : path_(path) {
        fd_ = io::Open(path, O_RDONLY | O_CLOEXEC);
        if (fd_ < 0) {
            detail::ThrowErrno("Failed to open file: " + path.string());
        }
        const int64_t size = io::FileSize(fd_);
        if (size < 0) {
            const int saved = errno;
            io::Close(fd_);
            errno = saved;
            detail::ThrowErrno("fstat failed: " + path.string());
        }
        size_ = static_cast<uint64_t>(size);
    }

    ~RandomAccessFile() {
        if (fd_ >= 0) io::Close(fd_);
    }

    RandomAccessFile(const RandomAccessFile&) = delete;
    RandomAccessFile& operator=(const RandomAccessFile&) = delete;

    // Reads exactly `n` bytes at `offset`; throws on short read.
    [[nodiscard]] std::string Read(uint64_t offset, size_t n) const {
        reads_.fetch_add(1, std::memory_order_relaxed);
        std::string result(n, '\0');
        size_t done = 0;
        while (done < n) {
            const ssize_t r = io::PRead(fd_, result.data() + done, n - done,
                                        offset + done, path_);
            if (r < 0) {
                if (errno == EINTR) continue;
                detail::ThrowErrno("pread failed: " + path_.string());
            }
            if (r == 0) {
                throw std::runtime_error("unexpected end of file: " + path_.string());
            }
            done += static_cast<size_t>(r);
        }
        return result;
    }

    [[nodiscard]] uint64_t size() const noexcept { return size_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
    // Read() calls so far (each one is one or more pread calls).
    [[nodiscard]] uint64_t read_count() const noexcept { return reads_.load(std::memory_order_relaxed); }

private:
    std::filesystem::path path_;
    int fd_ = -1;
    uint64_t size_ = 0;
    mutable std::atomic<uint64_t> reads_{0};
};

// fsync a directory so that a newly created / renamed entry is durable.
inline void SyncDirectory(const std::filesystem::path& dir) {
    if (io::SyncDirectory(dir) < 0) {
        detail::ThrowErrno("fsync failed on directory: " + dir.string());
    }
}

} // namespace sstable
