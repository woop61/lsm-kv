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

#include <algorithm>
#include <atomic>
#include <climits>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <vector>
#include <mutex>
#include <system_error>
#include <utility>

#include <cstdint>
#include <limits>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>

#ifdef _WIN32
// Windows: files are opened with CreateFileW and FILE_SHARE_DELETE (so, as on
// POSIX, a file can be renamed over or deleted while open), then wrapped in
// a CRT descriptor; pread is ReadFile with an OVERLAPPED offset, fsync is
// FlushFileBuffers, directories need no fsync.
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <io.h>
#include <windows.h>
#ifdef _MSC_VER
using ssize_t = std::ptrdiff_t;
using mode_t = int;
#endif
#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif
#else
#include <unistd.h>
#endif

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

#ifdef _WIN32
namespace win {
inline int ErrnoFromWin32(DWORD err) {
    switch (err) {
        case ERROR_FILE_NOT_FOUND:
        case ERROR_PATH_NOT_FOUND: return ENOENT;
        case ERROR_ACCESS_DENIED:
        case ERROR_SHARING_VIOLATION: return EACCES;
        case ERROR_FILE_EXISTS:
        case ERROR_ALREADY_EXISTS: return EEXIST;
        case ERROR_DISK_FULL:
        case ERROR_HANDLE_DISK_FULL: return ENOSPC;
        case ERROR_HANDLE_EOF: return 0;
        default: return EIO;
    }
}
inline HANDLE Handle(int fd) { return reinterpret_cast<HANDLE>(::_get_osfhandle(fd)); }

// Renames `from` to `to` with POSIX semantics: an existing `to` is replaced
// even while another handle (opened with FILE_SHARE_DELETE) has it open, and
// its name is free at once. MoveFileEx, which std::filesystem::rename uses,
// fails with ERROR_ACCESS_DENIED there: the replaced file keeps its name until
// its last handle closes. That broke a primary renaming CURRENT while a
// secondary was reading it. Returns true when it is done, with `error` set
// on failure; false when POSIX renames are not supported here (before Windows
// 10 1709, or not NTFS) or the source can't be opened.
inline bool PosixRename(const std::filesystem::path& from, const std::filesystem::path& to, DWORD& error) {
    // FILE_RENAME_INFO as declared for FileRenameInfoEx (its first member is
    // a union of BOOLEAN ReplaceIfExists and DWORD Flags); spelled out here
    // so older SDKs and _WIN32_WINNT settings compile it too.
    struct RenameInfoEx {
        DWORD flags;
        HANDLE root_directory;
        DWORD file_name_length;  // bytes, without the terminator
        WCHAR file_name[1];
    };
    constexpr auto kFileRenameInfoEx = static_cast<FILE_INFO_BY_HANDLE_CLASS>(22);
    constexpr DWORD kReplaceIfExists = 0x1;
    constexpr DWORD kPosixSemantics = 0x2;

    std::error_code ec;
    std::wstring target = std::filesystem::absolute(to, ec).lexically_normal().make_preferred().wstring();
    if (ec) return false;
    if (target.rfind(L"\\\\?\\", 0) != 0) {
        target = target.rfind(L"\\\\", 0) == 0 ? L"\\\\?\\UNC\\" + target.substr(2) : L"\\\\?\\" + target;
    }
    const HANDLE h = ::CreateFileW(from.c_str(), DELETE | SYNCHRONIZE,
                                   FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
                                   FILE_FLAG_BACKUP_SEMANTICS, nullptr);  // backup semantics: directories too
    if (h == INVALID_HANDLE_VALUE) {
        error = ::GetLastError();
        return false;
    }
    const size_t name_bytes = target.size() * sizeof(WCHAR);
    const size_t size = offsetof(RenameInfoEx, file_name) + name_bytes + sizeof(WCHAR);
    static_assert(alignof(RenameInfoEx) <= alignof(std::uint64_t));
    std::vector<std::uint64_t> buffer((size + sizeof(std::uint64_t) - 1) / sizeof(std::uint64_t));
    auto* info = reinterpret_cast<RenameInfoEx*>(buffer.data());
    info->flags = kReplaceIfExists | kPosixSemantics;
    info->root_directory = nullptr;
    info->file_name_length = static_cast<DWORD>(name_bytes);
    std::memcpy(info->file_name, target.c_str(), name_bytes + sizeof(WCHAR));
    const BOOL ok = ::SetFileInformationByHandle(h, kFileRenameInfoEx, info, static_cast<DWORD>(size));
    error = ok ? ERROR_SUCCESS : ::GetLastError();
    ::CloseHandle(h);
    if (ok) return true;
    // Not supported by this Windows version or file system: the caller
    // reports MoveFileEx's error.
    return error != ERROR_INVALID_PARAMETER && error != ERROR_NOT_SUPPORTED &&
           error != ERROR_INVALID_FUNCTION;
}
}  // namespace win
#endif

inline int Open(const std::filesystem::path& path, int flags, mode_t mode = 0) {
    if (const Fault f = CheckFault(Op::kOpen, path)) {
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    (void)mode;
    DWORD access = 0;
    switch (flags & (_O_RDONLY | _O_WRONLY | _O_RDWR)) {
        case _O_WRONLY: access = GENERIC_WRITE; break;
        case _O_RDWR: access = GENERIC_READ | GENERIC_WRITE; break;
        default: access = GENERIC_READ; break;
    }
    DWORD disposition = OPEN_EXISTING;
    if ((flags & _O_CREAT) && (flags & _O_TRUNC)) {
        disposition = CREATE_ALWAYS;
    } else if (flags & _O_CREAT) {
        disposition = OPEN_ALWAYS;
    } else if (flags & _O_TRUNC) {
        disposition = TRUNCATE_EXISTING;
    }
    const HANDLE h = ::CreateFileW(path.c_str(), access, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                   nullptr, disposition, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) {
        errno = win::ErrnoFromWin32(::GetLastError());
        return -1;
    }
    int crt_flags = _O_BINARY;
    if (flags & _O_APPEND) crt_flags |= _O_APPEND;
    if ((flags & (_O_WRONLY | _O_RDWR)) == 0) crt_flags |= _O_RDONLY;
    const int fd = ::_open_osfhandle(reinterpret_cast<intptr_t>(h), crt_flags);
    if (fd < 0) {
        ::CloseHandle(h);
        errno = EMFILE;
    }
    return fd;
#else
    return ::open(path.c_str(), flags, mode);
#endif
}

inline int Close(int fd) noexcept {
    if (fd < 0) return 0;
#ifdef _WIN32
    return ::_close(fd);
#else
    return ::close(fd);
#endif
}

inline ssize_t Write(int fd, const void* data, size_t n, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kWrite, path)) {
        if (f.partial && n > 1) {
#ifdef _WIN32
            (void)::_write(fd, data, static_cast<unsigned>(std::min<size_t>(n / 2, INT_MAX)));
#else
            (void)!::write(fd, data, n / 2);
#endif
        }
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    return ::_write(fd, data, static_cast<unsigned>(std::min<size_t>(n, 1u << 30)));
#else
    return ::write(fd, data, n);
#endif
}

inline ssize_t Read(int fd, void* buf, size_t n, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kRead, path)) {
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    return ::_read(fd, buf, static_cast<unsigned>(std::min<size_t>(n, 1u << 30)));
#else
    return ::read(fd, buf, n);
#endif
}

inline ssize_t PRead(int fd, void* buf, size_t n, uint64_t offset, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kRead, path)) {
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    OVERLAPPED ov{};
    ov.Offset = static_cast<DWORD>(offset & 0xFFFFFFFFu);
    ov.OffsetHigh = static_cast<DWORD>(offset >> 32);
    DWORD got = 0;
    if (!::ReadFile(win::Handle(fd), buf, static_cast<DWORD>(std::min<size_t>(n, 1u << 30)), &got, &ov)) {
        const DWORD err = ::GetLastError();
        if (err == ERROR_HANDLE_EOF) return 0;
        errno = win::ErrnoFromWin32(err);
        return -1;
    }
    return static_cast<ssize_t>(got);
#else
    return ::pread(fd, buf, n, static_cast<off_t>(offset));
#endif
}

inline int Fsync(int fd, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kSync, path)) {
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    return ::_commit(fd);
#else
    return ::fsync(fd);
#endif
}

// Data-only sync where the platform has it (Linux); a full fsync elsewhere.
inline int Fdatasync(int fd, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kSync, path)) {
        errno = f.error;
        return -1;
    }
#if defined(_WIN32)
    return ::_commit(fd);
#elif defined(__APPLE__)
    return ::fsync(fd);
#else
    return ::fdatasync(fd);
#endif
}

inline int Ftruncate(int fd, uint64_t size, const std::filesystem::path& path) {
    if (const Fault f = CheckFault(Op::kTruncate, path)) {
        errno = f.error;
        return -1;
    }
#ifdef _WIN32
    const errno_t err = ::_chsize_s(fd, static_cast<long long>(size));
    if (err != 0) {
        errno = err;
        return -1;
    }
    return 0;
#else
    return ::ftruncate(fd, static_cast<off_t>(size));
#endif
}

// Size of an open file, or -1 (errno set).
inline int64_t FileSize(int fd) {
#ifdef _WIN32
    LARGE_INTEGER size{};
    if (!::GetFileSizeEx(win::Handle(fd), &size)) {
        errno = win::ErrnoFromWin32(::GetLastError());
        return -1;
    }
    return static_cast<int64_t>(size.QuadPart);
#else
    struct stat st {};
    if (::fstat(fd, &st) < 0) return -1;
    return static_cast<int64_t>(st.st_size);
#endif
}

// fsync a directory, so entries created or renamed in it are durable.
// Returns 0 or -1 (errno set). No-op on Windows (NTFS journals metadata and
// directories can't be fsynced).
inline int SyncDirectory(const std::filesystem::path& dir) {
#ifdef _WIN32
    (void)dir;
    return 0;
#else
    const int fd = Open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return -1;
    const int rc = Fsync(fd, dir);
    const int err = errno;
    ::close(fd);
    errno = err;
    return rc;
#endif
}

// Id of this process (for unique temporary names).
inline long ProcessId() {
#ifdef _WIN32
    return static_cast<long>(::GetCurrentProcessId());
#else
    return static_cast<long>(::getpid());
#endif
}

// Throws std::filesystem::filesystem_error (a std::system_error) on failure.
inline void Rename(const std::filesystem::path& from, const std::filesystem::path& to) {
    if (const Fault f = CheckFault(Op::kRename, from)) {
        throw std::filesystem::filesystem_error("rename", from, to, std::error_code(f.error, std::generic_category()));
    }
#ifdef _WIN32
    // MoveFileEx first (the common case, and what every Windows supports);
    // only when it is refused, typically because a reader holds `to` open,
    // retry with POSIX semantics.
    std::error_code ec;
    std::filesystem::rename(from, to, ec);
    if (!ec) return;
    if (ec == std::errc::permission_denied || ec.value() == ERROR_ACCESS_DENIED ||
        ec.value() == ERROR_SHARING_VIOLATION) {
        DWORD error = ERROR_SUCCESS;
        if (win::PosixRename(from, to, error)) {
            if (error == ERROR_SUCCESS) return;
            ec = std::error_code(static_cast<int>(error), std::system_category());
        }
    }
    throw std::filesystem::filesystem_error("rename", from, to, ec);
#else
    std::filesystem::rename(from, to);
#endif
}

}  // namespace io
