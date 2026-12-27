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
// Auto-tuning (auto_tuned = true): bytes_per_second becomes the ceiling, and
// the limiter adjusts the actual rate between 1/20 of it and all of it. Every
// tune interval (10 refill periods, 1 s by default) it looks at how many of
// those periods ran the bucket dry (a request had to wait for bytes): in 90%
// or more, the work needs more bandwidth and the rate goes up by a fifth; in
// under half, the rate goes down by a sixth. The cap then follows the load:
// compaction bursts get bandwidth up to the ceiling, while a steady trickle
// keeps a low rate that leaves the disk to foreground I/O when a burst hits.
// Tuning happens inside Request(), so an idle limiter costs nothing; the
// first requests after an idle stretch see a lower rate and raise it again.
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
        uint64_t rate_increases = 0;   // auto-tuning steps up
        uint64_t rate_decreases = 0;   // auto-tuning steps down
    };

    // The auto-tuning step: the next rate for `rate`, under ceiling
    // `max_rate`, after a tune interval in which `drained_fraction` of the
    // refill periods ran the bucket dry. Stays in [max_rate / 20, max_rate].
    static uint64_t TunedRate(uint64_t rate, uint64_t max_rate, double drained_fraction) {
        const uint64_t floor = std::max<uint64_t>(max_rate / 20, 1);
        double next = static_cast<double>(rate);
        if (drained_fraction >= 0.9) {
            next *= 1.2;
        } else if (drained_fraction < 0.5) {
            next /= 1.2;
        }
        return std::clamp<uint64_t>(static_cast<uint64_t>(next), floor, std::max(max_rate, floor));
    }

    // `refill_period`: the bucket holds bytes_per_second * refill_period
    // bytes at most, i.e. how much I/O may go out in one burst after an idle
    // period. Smaller periods give smoother I/O at slightly higher overhead.
    // `auto_tuned`: treat bytes_per_second as a ceiling and tune the rate
    // below it (see the header comment); it starts at half the ceiling.
    explicit RateLimiter(uint64_t bytes_per_second,
                         std::chrono::microseconds refill_period = std::chrono::milliseconds(100),
                         bool auto_tuned = false)
        : rate_(auto_tuned ? std::max<uint64_t>(bytes_per_second / 2, 1) : bytes_per_second),
          max_rate_(bytes_per_second),
          auto_tuned_(auto_tuned && bytes_per_second > 0),
          refill_period_(refill_period),
          last_refill_(Clock::now()),
          tune_start_(last_refill_) {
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
                const auto wait_begin = Clock::now();
                cv_.wait_for(lock, std::chrono::duration_cast<std::chrono::nanoseconds>(need) +
                                       std::chrono::microseconds(50));
                // Every refill period this wait overlapped ran dry (however
                // coarse the system's sleeps are).
                MarkDrained(wait_begin, Clock::now());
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
    // When auto-tuned, changes the ceiling (0 ends auto-tuning: unlimited),
    // and the current rate if it is above the new ceiling.
    void SetBytesPerSecond(uint64_t bytes_per_second) {
        {
            std::lock_guard lock(mutex_);
            Refill(Clock::now());
            max_rate_ = bytes_per_second;
            if (!auto_tuned_ || bytes_per_second == 0) {
                rate_ = bytes_per_second;
                auto_tuned_ = false;
            } else {
                rate_ = std::clamp<uint64_t>(rate_, std::max<uint64_t>(bytes_per_second / 20, 1), bytes_per_second);
            }
            available_ = std::min(available_, static_cast<double>(Burst()));
        }
        cv_.notify_all();
    }

    // The rate in force now (when auto-tuned: the tuned rate).
    [[nodiscard]] uint64_t GetBytesPerSecond() const {
        std::lock_guard lock(mutex_);
        return rate_;
    }

    // The configured rate: the ceiling when auto-tuned.
    [[nodiscard]] uint64_t GetMaxBytesPerSecond() const {
        std::lock_guard lock(mutex_);
        return max_rate_;
    }

    [[nodiscard]] bool IsAutoTuned() const {
        std::lock_guard lock(mutex_);
        return auto_tuned_;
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

    // Index of the refill period `t` falls in, counted from tune_start_
    // (0 for anything before it).
    uint64_t PeriodOf(Clock::time_point t) const {
        if (t <= tune_start_) return 0;
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(t - tune_start_).count() /
                                     std::max<int64_t>(refill_period_.count(), 1));
    }

    // Counts the periods [begin, end] touch as drained, each once.
    void MarkDrained(Clock::time_point begin, Clock::time_point end) {
        if (!auto_tuned_) return;
        uint64_t first = PeriodOf(begin);
        const uint64_t last = PeriodOf(end);
        if (any_drained_) first = std::max(first, last_drained_period_ + 1);
        if (first > last) return;
        drained_periods_ += last - first + 1;
        last_drained_period_ = last;
        any_drained_ = true;
    }

    void Tune(Clock::time_point now) {
        if (!auto_tuned_) return;
        constexpr uint64_t kTunePeriods = 10;
        const uint64_t elapsed = PeriodOf(now);
        if (elapsed < kTunePeriods) return;
        const double drained =
                std::min(1.0, static_cast<double>(drained_periods_) / static_cast<double>(elapsed));
        const uint64_t next = TunedRate(rate_, max_rate_, drained);
        if (next > rate_) ++stats_.rate_increases;
        if (next < rate_) ++stats_.rate_decreases;
        rate_ = next;
        available_ = std::min(available_, static_cast<double>(Burst()));
        tune_start_ = now;
        drained_periods_ = 0;
        any_drained_ = false;
    }

    void Refill(Clock::time_point now) {
        Tune(now);
        if (now > last_refill_) {
            const double secs = std::chrono::duration<double>(now - last_refill_).count();
            available_ = std::min(static_cast<double>(Burst()), available_ + secs * static_cast<double>(rate_));
            last_refill_ = now;
        }
    }

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    uint64_t rate_;
    uint64_t max_rate_;
    bool auto_tuned_;
    std::chrono::microseconds refill_period_;
    Clock::time_point last_refill_;
    // Auto-tuning: the current tune interval began at tune_start_; this
    // many of its refill periods ran the bucket dry.
    Clock::time_point tune_start_;
    uint64_t drained_periods_ = 0;
    uint64_t last_drained_period_ = 0;
    bool any_drained_ = false;
    double available_ = 0;
    std::deque<uint64_t> queue_;  // tickets of waiting requests, oldest first
    uint64_t next_ticket_ = 0;
    Stats stats_;
};

}  // namespace sstable
