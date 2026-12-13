#pragma once

// Thin wrappers over the POSIX calls the engine uses for file data (open,
// read, write, fsync, rename, truncate), with an optional process-wide fault
// hook so tests can make any of them fail the way a real disk does: ENOSPC
// on a write (optionally after writing part of the buffer), EIO on a read
// or an fsync, EACCES on an open...
//
// Each wrapper behaves exactly like the call it wraps (same return value,
// errno set on failure) and costs one relaxed atomic load when no hook is
// installed. Every file the DB reads or writes goes through here: WAL,
// SSTables, manifest, CURRENT and directory fsyncs.

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <system_error>
#include <utility>

#include <fcntl.h>
#include <sys/types.h>
#include <unistd.h>

namespace io {

enum class Op {
    kOpen,      // open() of a file or directory
    kRead,      // read() / pread()
    kWrite,     // write()
    kSync,      // fsync() / fdatasync() of a file or directory
    kRename,    // rename()
    kTruncate,  // ftruncate()
};

inline const char* OpName(Op op) {
    switch (op) {
        case Op::kOpen: return "open";
        case Op::kRead: return "read";
        case Op::kWrite: return "write";
        case Op::kSync: return "sync";
        case Op::kRename: return "rename";
        case Op::kTruncate: return "truncate";
    }
    return "?";
}

// What the hook wants to happen to one call.
struct Fault {
    int error = 0;         // errno to fail the call with; 0 = let it run
    // kWrite only: write the first half of the buffer, then fail (a disk
    // that fills up in the middle of a write).
    bool partial = false;

    explicit operator bool() const noexcept { return error != 0; }
};

// Called before every wrapped call with the operation and the file's path.
using FaultHook = std::function<Fault(Op, const std::filesystem::path&)>;

namespace detail {
inline std::mutex hook_mutex;
inline std::shared_ptr<const FaultHook> hook;
inline std::atomic<bool> hook_set{false};
}  // namespace detail

// Installs (or, with an empty function, removes) the process-wide fault
// hook. Testing only. The hook may be called concurrently from any thread
// that does I/O, including the DB's background thread.
inline void SetFaultHook(FaultHook hook) {
    std::lock_guard lock(detail::hook_mutex);
    detail::hook = hook ? std::make_shared<const FaultHook>(std::move(hook)) : nullptr;
    detail::hook_set.store(detail::hook != nullptr, std::memory_order_release);
}

inline Fault CheckFault(Op op, const std::filesystem::path& path) {
    if (!detail::hook_set.load(std::memory_order_acquire)) return {};
    std::shared_ptr<const FaultHook> hook;
    {
        std::lock_guard lock(detail::hook_mutex);
        hook = detail::hook;
    }
    return hook ? (*hook)(op, path) : Fault{};
}

// Installs a hook for the lifetime of the object (tests).
class ScopedFaultHook {
public:
    explicit ScopedFaultHook(FaultHook hook) { SetFaultHook(std::move(hook)); }
    ~ScopedFaultHook() { SetFaultHook(nullptr); }
    ScopedFaultHook(const ScopedFaultHook&) = delete;
    ScopedFaultHook& operator=(const ScopedFaultHook&) = delete;
};

inline int Open(const std::filesystem::path& path, int flags, mode_t mode = 0) {
    if (const Fault f = CheckFault(Op::kOpen, path)) {
        errno = f.error;
        return -1;
    }
    return ::open(path.c_str(), flags, mode);
}

inline ssize_t Write(int fd, const void* data, size_t n, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kWrite, path)) {
        if (f.partial && n > 1) {
            (void)!::write(fd, data, n / 2);
        }
        errno = f.error;
        return -1;
    }
    return ::write(fd, data, n);
}

inline ssize_t Read(int fd, void* buf, size_t n, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kRead, path)) {
        errno = f.error;
        return -1;
    }
    return ::read(fd, buf, n);
}

inline ssize_t PRead(int fd, void* buf, size_t n, off_t offset, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kRead, path)) {
        errno = f.error;
        return -1;
    }
    return ::pread(fd, buf, n, offset);
}

inline int Fsync(int fd, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kSync, path)) {
        errno = f.error;
        return -1;
    }
    return ::fsync(fd);
}

inline int Fdatasync(int fd, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kSync, path)) {
        errno = f.error;
        return -1;
    }
    return ::fdatasync(fd);
}

inline int Ftruncate(int fd, off_t size, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kTruncate, path)) {
        errno = f.error;
        return -1;
    }
    return ::ftruncate(fd, size);
}

inline int Close(int fd) noexcept { return fd >= 0 ? ::close(fd) : 0; }

// Throws std::filesystem::filesystem_error (a std::system_error) on failure.
inline void Rename(const std::filesystem::path& from, const std::filesystem::path& to) {
    if (const Fault f = CheckFault(Op::kRename, from)) {
        throw std::filesystem::filesystem_error("rename", from, to, std::error_code(f.error, std::generic_category()));
    }
    std::filesystem::rename(from, to);
}

}  // namespace io
