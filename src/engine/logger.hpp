#pragma once

// Info log: a human-readable record of what the DB did and why (recovery,
// memtable switches, flushes, compactions, stalls, errors), one timestamped
// line per event. By default each DB writes <dir>/LOG and keeps the
// previous run's log as LOG.old. Lines are flushed to the OS as they are
// written but never fsync'ed: the log is for people, not for recovery.

#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>

class Logger {
public:
    virtual ~Logger() = default;
    // One complete message, without a trailing newline. Must be thread-safe.
    virtual void Log(std::string_view message) = 0;
};

// Drops everything. Set Options::info_log to one to turn logging off.
class NullLogger final : public Logger {
public:
    void Log(std::string_view) override {}
};

// Appends "2026-12-12T18:57:38.123456 <thread> message" lines to a file.
class FileLogger final : public Logger {
public:
    // Opens `path` for appending; throws std::system_error on failure.
    explicit FileLogger(const std::filesystem::path& path) {
#if defined(__linux__)
        file_ = std::fopen(path.string().c_str(), "ae");  // e = O_CLOEXEC
#else
        file_ = std::fopen(path.string().c_str(), "a");
#endif
        if (file_ == nullptr) {
            throw std::system_error(errno, std::generic_category(), "Failed to open info log " + path.string());
        }
    }
    ~FileLogger() override {
        if (file_ != nullptr) std::fclose(file_);
    }
    FileLogger(const FileLogger&) = delete;
    FileLogger& operator=(const FileLogger&) = delete;

    void Log(std::string_view message) override {
        const auto now = std::chrono::system_clock::now();
        const std::time_t secs = std::chrono::system_clock::to_time_t(now);
        const auto micros =
                std::chrono::duration_cast<std::chrono::microseconds>(now.time_since_epoch()).count() % 1000000;
        std::tm tm{};
#ifdef _WIN32
        ::localtime_s(&tm, &secs);
#else
        ::localtime_r(&secs, &tm);
#endif
        char stamp[64];
        std::snprintf(stamp, sizeof(stamp), "%04d-%02d-%02dT%02d:%02d:%02d.%06lld %zx ", tm.tm_year + 1900,
                      tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, static_cast<long long>(micros),
                      std::hash<std::thread::id>{}(std::this_thread::get_id()) & 0xffffff);
        std::lock_guard lock(mutex_);
        std::fputs(stamp, file_);
        std::fwrite(message.data(), 1, message.size(), file_);
        std::fputc('\n', file_);
        std::fflush(file_);
    }

private:
    std::mutex mutex_;
    std::FILE* file_ = nullptr;
};

// printf-style logging to an optional logger.
#if defined(__GNUC__) || defined(__clang__)
__attribute__((format(printf, 2, 3)))
#endif
inline void Logf(Logger* logger, const char* format, ...) {
    if (logger == nullptr) return;
    char stack_buf[512];
    va_list args;
    va_start(args, format);
    va_list copy;
    va_copy(copy, args);
    const int n = std::vsnprintf(stack_buf, sizeof(stack_buf), format, args);
    va_end(args);
    if (n < 0) {
        va_end(copy);
        return;
    }
    if (static_cast<size_t>(n) < sizeof(stack_buf)) {
        va_end(copy);
        logger->Log(std::string_view(stack_buf, static_cast<size_t>(n)));
        return;
    }
    std::string big(static_cast<size_t>(n) + 1, '\0');
    std::vsnprintf(big.data(), big.size(), format, copy);
    va_end(copy);
    big.resize(static_cast<size_t>(n));
    logger->Log(big);
}
