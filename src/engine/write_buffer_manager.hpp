#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <stdexcept>

// One memory budget for the memtables of several column families and, when
// shared through Options::write_buffer_manager, of several databases.
//
// Each database reports what its memtables hold: the active (mutable) ones
// and the frozen ones waiting to be flushed. A writer whose database sees
// ShouldFlush() freezes its largest active memtable, so the flush brings the
// total back down. The rule follows the usual one:
//   - the active memtables of all databases exceed 7/8 of the budget, or
//   - the total exceeds the budget and at least half of it is active
//     (freezing more is pointless while most of it is already being flushed).
// With allow_stall, writers also wait while the total exceeds the budget and
// some database has frozen memtables whose flush will free memory.
//
// Thread-safe; a database unregisters when it closes.
class WriteBufferManager {
public:
    explicit WriteBufferManager(size_t buffer_size, bool allow_stall = false)
        : buffer_size_(buffer_size), allow_stall_(allow_stall) {
        if (buffer_size == 0) throw std::invalid_argument("WriteBufferManager: buffer_size must be > 0");
    }
    WriteBufferManager(const WriteBufferManager&) = delete;
    WriteBufferManager& operator=(const WriteBufferManager&) = delete;

    [[nodiscard]] size_t buffer_size() const noexcept { return buffer_size_; }
    [[nodiscard]] bool allow_stall() const noexcept { return allow_stall_; }

    // Bytes held by the memtables of every registered database.
    [[nodiscard]] size_t memory_usage() const {
        std::lock_guard lock(mutex_);
        return mutable_ + immutable_;
    }
    [[nodiscard]] size_t mutable_memory_usage() const {
        std::lock_guard lock(mutex_);
        return mutable_;
    }

    [[nodiscard]] bool ShouldFlush() const {
        std::lock_guard lock(mutex_);
        return ShouldFlushLocked();
    }

    // How many times a writer froze a memtable because of this budget, and
    // how many writes stalled on it.
    [[nodiscard]] uint64_t flushes_triggered() const {
        std::lock_guard lock(mutex_);
        return flushes_triggered_;
    }
    [[nodiscard]] uint64_t stalls() const {
        std::lock_guard lock(mutex_);
        return stalls_;
    }

    // --- Used by the databases. `owner` identifies a reporting database.

    void Report(const void* owner, size_t mutable_bytes, size_t immutable_bytes) {
        {
            std::lock_guard lock(mutex_);
            Usage& u = usage_[owner];
            mutable_ = mutable_ - u.mutable_bytes + mutable_bytes;
            immutable_ = immutable_ - u.immutable_bytes + immutable_bytes;
            u = {mutable_bytes, immutable_bytes};
        }
        changed_.notify_all();
    }
    // After a flush: only the frozen memtables changed.
    void ReportImmutable(const void* owner, size_t immutable_bytes) {
        {
            std::lock_guard lock(mutex_);
            auto it = usage_.find(owner);
            if (it == usage_.end()) return;
            immutable_ = immutable_ - it->second.immutable_bytes + immutable_bytes;
            it->second.immutable_bytes = immutable_bytes;
        }
        changed_.notify_all();
    }
    void Unregister(const void* owner) {
        {
            std::lock_guard lock(mutex_);
            auto it = usage_.find(owner);
            if (it == usage_.end()) return;
            mutable_ -= it->second.mutable_bytes;
            immutable_ -= it->second.immutable_bytes;
            usage_.erase(it);
        }
        changed_.notify_all();
    }
    void CountFlushTriggered() {
        std::lock_guard lock(mutex_);
        ++flushes_triggered_;
    }

    // With allow_stall: whether a write has to wait (the budget is exceeded
    // and some flush in progress will free memory).
    [[nodiscard]] bool ShouldStall() const {
        if (!allow_stall_) return false;
        std::lock_guard lock(mutex_);
        return ShouldStallLocked();
    }
    // Waits until ShouldStall() turns false or `timeout` passes (the caller
    // re-checks its own database's state in between). Returns whether it is
    // still stalled.
    bool WaitWhileStalled(std::chrono::milliseconds timeout, bool count) {
        std::unique_lock lock(mutex_);
        if (count) ++stalls_;
        changed_.wait_for(lock, timeout, [&] { return !ShouldStallLocked(); });
        return ShouldStallLocked();
    }

private:
    struct Usage {
        size_t mutable_bytes = 0;
        size_t immutable_bytes = 0;
    };
    bool ShouldFlushLocked() const {
        if (mutable_ > buffer_size_ - buffer_size_ / 8) return true;
        return mutable_ + immutable_ >= buffer_size_ && mutable_ >= buffer_size_ / 2;
    }
    bool ShouldStallLocked() const { return allow_stall_ && mutable_ + immutable_ >= buffer_size_ && immutable_ > 0; }

    const size_t buffer_size_;
    const bool allow_stall_;
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::map<const void*, Usage> usage_;
    size_t mutable_ = 0;
    size_t immutable_ = 0;
    uint64_t flushes_triggered_ = 0;
    uint64_t stalls_ = 0;
};
