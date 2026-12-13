#pragma once

// Thin RAII wrappers over POSIX file descriptors used by the SSTable code.

#include "engine/posix_io.hpp"
#include "table/rate_limiter.hpp"
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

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
            ::close(fd_);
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
        struct stat st {};
        if (::fstat(fd_, &st) < 0) {
            const int saved = errno;
            ::close(fd_);
            errno = saved;
            detail::ThrowErrno("fstat failed: " + path.string());
        }
        size_ = static_cast<uint64_t>(st.st_size);
    }

    ~RandomAccessFile() {
        if (fd_ >= 0) ::close(fd_);
    }

    RandomAccessFile(const RandomAccessFile&) = delete;
    RandomAccessFile& operator=(const RandomAccessFile&) = delete;

    // Reads exactly `n` bytes at `offset`; throws on short read.
    [[nodiscard]] std::string Read(uint64_t offset, size_t n) const {
        std::string result(n, '\0');
        size_t done = 0;
        while (done < n) {
            const ssize_t r = io::PRead(fd_, result.data() + done, n - done,
                                        static_cast<off_t>(offset + done), path_);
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

private:
    std::filesystem::path path_;
    int fd_ = -1;
    uint64_t size_ = 0;
};

// fsync a directory so that a newly created / renamed entry is durable.
inline void SyncDirectory(const std::filesystem::path& dir) {
    const int fd = io::Open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        detail::ThrowErrno("Failed to open directory: " + dir.string());
    }
    if (io::Fsync(fd, dir) < 0) {
        const int saved = errno;
        ::close(fd);
        errno = saved;
        detail::ThrowErrno("fsync failed on directory: " + dir.string());
    }
    ::close(fd);
}

} // namespace sstable
