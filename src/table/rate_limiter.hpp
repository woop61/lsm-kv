#pragma once

// Token-bucket limiter for background I/O.
//
// Compaction rewrites every byte many times over the life of a database; left
// alone it reads and writes as fast as the disk allows, and foreground reads
// and WAL writes queue behind it. A RateLimiter caps how many bytes per
// second the work charged to it may move.
//
// The bucket holds at most one refill period's worth of bytes (the burst),
// and refills continuously at bytes_per_second. Request(n) takes n bytes,
// waiting until they are there; a request larger than the burst is taken in
// burst-sized pieces, so a big request is slowed, never refused. Waiters are
// served in arrival order: a large request can't be starved by small ones.
//
// The rate can be changed at any time (SetBytesPerSecond); waiters see the
// new rate at once. A rate of 0 means unlimited.
//
// Thread-safe. In the DB, compaction charges every SSTable block it reads
// from disk (cache hits are free) and every byte it writes; flushes and
// foreground reads are never charged, since slowing them would only stall
// writers.

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>

namespace sstable {

class RateLimiter {
public:
    using Clock = std::chrono::steady_clock;

    struct Stats {
        uint64_t bytes = 0;            // bytes granted in total
        uint64_t requests = 0;         // Request() calls
        uint64_t waits = 0;            // Request() calls that had to wait
        std::chrono::nanoseconds wait_time{0};  // total time spent waiting
    };

    // `refill_period`: the bucket holds bytes_per_second * refill_period
    // bytes at most, i.e. how much I/O may go out in one burst after an idle
    // period. Smaller periods give smoother I/O at slightly higher overhead.
    explicit RateLimiter(uint64_t bytes_per_second,
                         std::chrono::microseconds refill_period = std::chrono::milliseconds(100))
        : rate_(bytes_per_second), refill_period_(refill_period), last_refill_(Clock::now()) {
        available_ = static_cast<double>(Burst());
    }

    RateLimiter(const RateLimiter&) = delete;
    RateLimiter& operator=(const RateLimiter&) = delete;

    // Blocks until `bytes` may go out.
    void Request(uint64_t bytes) {
        std::unique_lock lock(mutex_);
        ++stats_.requests;
        stats_.bytes += bytes;
        if (rate_ == 0 && queue_.empty()) return;
        const uint64_t ticket = next_ticket_++;
        queue_.push_back(ticket);
        bool waited = false;
        const auto start = Clock::now();
        uint64_t left = bytes;
        while (true) {
            if (queue_.front() == ticket) {
                if (rate_ == 0) break;
                Refill(Clock::now());
                const uint64_t piece = std::min<uint64_t>(left, Burst());
                if (available_ >= static_cast<double>(piece)) {
                    available_ -= static_cast<double>(piece);
                    left -= piece;
                    if (left == 0) break;
                    continue;
                }
                // Sleep until the piece has refilled (or the rate changes).
                const double missing = static_cast<double>(piece) - available_;
                const auto need = std::chrono::duration<double>(missing / static_cast<double>(rate_));
                waited = true;
                cv_.wait_for(lock, std::chrono::duration_cast<std::chrono::nanoseconds>(need) +
                                       std::chrono::microseconds(50));
            } else {
                waited = true;
                cv_.wait(lock);
            }
        }
        queue_.pop_front();
        if (waited) {
            ++stats_.waits;
            stats_.wait_time += std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start);
        }
        cv_.notify_all();
    }

    // Changes the rate; 0 = unlimited. Takes effect for current waiters too.
    void SetBytesPerSecond(uint64_t bytes_per_second) {
        {
            std::lock_guard lock(mutex_);
            Refill(Clock::now());
            rate_ = bytes_per_second;
            available_ = std::min(available_, static_cast<double>(Burst()));
        }
        cv_.notify_all();
    }

    [[nodiscard]] uint64_t GetBytesPerSecond() const {
        std::lock_guard lock(mutex_);
        return rate_;
    }

    [[nodiscard]] Stats GetStats() const {
        std::lock_guard lock(mutex_);
        return stats_;
    }

private:
    // Bucket capacity; at least 1 byte so progress is always possible.
    uint64_t Burst() const {
        const auto b = static_cast<uint64_t>(static_cast<double>(rate_) *
                                             std::chrono::duration<double>(refill_period_).count());
        return std::max<uint64_t>(b, 1);
    }

    void Refill(Clock::time_point now) {
        if (now > last_refill_) {
            const double secs = std::chrono::duration<double>(now - last_refill_).count();
            available_ = std::min(static_cast<double>(Burst()), available_ + secs * static_cast<double>(rate_));
            last_refill_ = now;
        }
    }

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    uint64_t rate_;
    std::chrono::microseconds refill_period_;
    Clock::time_point last_refill_;
    double available_ = 0;
    std::deque<uint64_t> queue_;  // tickets of waiting requests, oldest first
    uint64_t next_ticket_ = 0;
    Stats stats_;
};

}  // namespace sstable
