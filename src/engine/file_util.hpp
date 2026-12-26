#pragma once

// Whole-file helpers shared by checkpoints and the backup engine: copy (all
// or a prefix, with a running CRC), hard-link with a copy fallback, CRC of
// a file, fsync of a file or directory. All I/O goes through io:: (so the
// fault-injection hook sees it).

#include "engine/crc32.hpp"
#include "engine/crc32c.hpp"
#include "engine/posix_io.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <string>
#include <system_error>
#include <vector>

#include <fcntl.h>
#ifdef _WIN32
#include <windows.h>
#else
#include <sys/file.h>
#include <unistd.h>
#endif

namespace fileutil {

[[noreturn]] inline void ThrowErrno(int err, const std::string& what) {
    throw std::system_error(err, std::generic_category(), what);
}

// RAII file descriptor.
class Fd {
public:
    Fd(const std::filesystem::path& path, int flags, mode_t mode = 0) : fd_(io::Open(path, flags, mode)) {
        if (fd_ < 0) ThrowErrno(errno, "Failed to open " + path.string());
    }
    ~Fd() { io::Close(fd_); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    [[nodiscard]] int get() const noexcept { return fd_; }

private:
    int fd_;
};

// fsync a directory so that entries created or renamed in it are durable.
// (Windows has no directory fsync; NTFS metadata is journaled.)
inline void SyncDirectory(const std::filesystem::path& dir) {
    if (io::SyncDirectory(dir) < 0) ThrowErrno(errno, "Failed to fsync directory: " + dir.string());
}

inline void SyncFile(const std::filesystem::path& path) {
    Fd fd(path, O_WRONLY | O_CLOEXEC);  // Windows can only flush a writable handle
    if (io::Fsync(fd.get(), path) < 0) ThrowErrno(errno, "Failed to fsync " + path.string());
}

struct CopyResult {
    uint64_t bytes = 0;
    uint32_t crc = 0;  // CRC32 (IEEE) of the bytes copied
    uint32_t crc32c = 0;  // only FileChecksum() fills this in
};

// Copies the first `limit` bytes of `from` (all of it by default) into a new
// file `to` (truncated if it exists), optionally fsyncing it. Throws if
// `from` is shorter than a given limit.
inline CopyResult CopyFile(const std::filesystem::path& from, const std::filesystem::path& to,
                           uint64_t limit = std::numeric_limits<uint64_t>::max(), bool sync = true) {
    Fd in(from, O_RDONLY | O_CLOEXEC);
    Fd out(to, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    std::vector<char> buf(256 * 1024);
    CopyResult result;
    while (result.bytes < limit) {
        const size_t want = static_cast<size_t>(std::min<uint64_t>(buf.size(), limit - result.bytes));
        const ssize_t n = io::Read(in.get(), buf.data(), want, from);
        if (n < 0) {
            if (errno == EINTR) continue;
            ThrowErrno(errno, "Failed to read " + from.string());
        }
        if (n == 0) {
            if (limit != std::numeric_limits<uint64_t>::max()) {
                throw std::runtime_error("unexpected end of file: " + from.string());
            }
            break;
        }
        result.crc = crc32::Extend(result.crc, buf.data(), static_cast<size_t>(n));
        size_t done = 0;
        while (done < static_cast<size_t>(n)) {
            const ssize_t w = io::Write(out.get(), buf.data() + done, static_cast<size_t>(n) - done, to);
            if (w < 0) {
                if (errno == EINTR) continue;
                ThrowErrno(errno, "Failed to write " + to.string());
            }
            done += static_cast<size_t>(w);
        }
        result.bytes += static_cast<uint64_t>(n);
    }
    if (sync && io::Fsync(out.get(), to) < 0) ThrowErrno(errno, "Failed to fsync " + to.string());
    return result;
}

// CRC32 (as CopyFile computes it), CRC32C (as table builders compute it for
// Options::file_checksums: see engine/crc32c.hpp) and size of a whole file.
inline CopyResult FileChecksum(const std::filesystem::path& path) {
    Fd in(path, O_RDONLY | O_CLOEXEC);
    std::vector<char> buf(256 * 1024);
    CopyResult result;
    while (true) {
        const ssize_t n = io::Read(in.get(), buf.data(), buf.size(), path);
        if (n < 0) {
            if (errno == EINTR) continue;
            ThrowErrno(errno, "Failed to read " + path.string());
        }
        if (n == 0) break;
        result.crc = crc32::Extend(result.crc, buf.data(), static_cast<size_t>(n));
        result.crc32c = crc32c::Extend(result.crc32c, buf.data(), static_cast<size_t>(n));
        result.bytes += static_cast<uint64_t>(n);
    }
    return result;
}

// Hard-links `from` as `to`; if the filesystem can't (another device, no
// hard links), copies it instead. Returns true if it linked. Only for files
// that are never modified (tables): a link shares the data.
inline bool LinkOrCopyFile(const std::filesystem::path& from, const std::filesystem::path& to, bool sync = true) {
    std::error_code ec;
    std::filesystem::create_hard_link(from, to, ec);
    if (!ec) return true;
    if (ec == std::errc::no_such_file_or_directory || ec == std::errc::file_exists) {
        throw std::filesystem::filesystem_error("create_hard_link", from, to, ec);
    }
    CopyFile(from, to, std::numeric_limits<uint64_t>::max(), sync);
    return false;
}

// Thrown by FileLock when someone else holds the lock.
class FileLockBusy : public std::system_error {
public:
    using std::system_error::system_error;
};

// Exclusive advisory lock on a file (created if missing), held for the
// object's lifetime: flock() on POSIX, LockFileEx() on Windows. Throws
// std::system_error if another holder has it (in this process or another).
class FileLock {
public:
    explicit FileLock(const std::filesystem::path& path) {
#ifdef _WIN32
        handle_ = ::CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
                                nullptr, OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (handle_ == INVALID_HANDLE_VALUE) {
            throw std::system_error(static_cast<int>(::GetLastError()), std::system_category(),
                                    "Failed to open lock file: " + path.string());
        }
        OVERLAPPED ov{};
        if (!::LockFileEx(handle_, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ov)) {
            const auto err = ::GetLastError();
            ::CloseHandle(handle_);
            throw FileLockBusy(static_cast<int>(err), std::system_category(), "already locked: " + path.string());
        }
#else
        fd_ = io::Open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (fd_ < 0) ThrowErrno(errno, "Failed to open lock file: " + path.string());
        if (::flock(fd_, LOCK_EX | LOCK_NB) < 0) {
            const int err = errno;
            ::close(fd_);
            throw FileLockBusy(err, std::generic_category(), "already locked: " + path.string());
        }
#endif
    }
    ~FileLock() {
#ifdef _WIN32
        OVERLAPPED ov{};
        ::UnlockFileEx(handle_, 0, 1, 0, &ov);
        ::CloseHandle(handle_);
#else
        ::flock(fd_, LOCK_UN);
        ::close(fd_);
#endif
    }
    FileLock(const FileLock&) = delete;
    FileLock& operator=(const FileLock&) = delete;

private:
#ifdef _WIN32
    HANDLE handle_;
#else
    int fd_;
#endif
};

inline std::string Hex32(uint32_t v) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string s(8, '0');
    for (int i = 7; i >= 0; --i, v >>= 4) s[static_cast<size_t>(i)] = kDigits[v & 0xF];
    return s;
}

}  // namespace fileutil
