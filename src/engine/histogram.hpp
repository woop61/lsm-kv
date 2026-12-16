#pragma once

// A lock-free latency histogram: many threads Add() at once, readers take
// a Snapshot() for count, mean, min, max and percentiles.
//
// Values (nanoseconds) go into ~120 buckets whose bounds grow by 25% each,
// from 1 ns to ~1000 s, so a percentile is exact to within its bucket's
// width (< 25%) and interpolated inside it.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <string>

struct HistogramData {
    uint64_t count = 0;
    double mean = 0;  // nanoseconds, like the rest
    uint64_t min = 0;
    uint64_t max = 0;
    double p50 = 0;
    double p95 = 0;
    double p99 = 0;
    double p999 = 0;

    // "count 123  mean 1.2 us  p50 1.0 us  p99 4.5 us  max 80 us"
    [[nodiscard]] std::string ToString() const {
        if (count == 0) return "count 0";
        char buf[256];
        std::snprintf(buf, sizeof(buf), "count %llu  mean %s  p50 %s  p95 %s  p99 %s  p99.9 %s  max %s",
                      static_cast<unsigned long long>(count), Format(mean).c_str(), Format(p50).c_str(),
                      Format(p95).c_str(), Format(p99).c_str(), Format(p999).c_str(),
                      Format(static_cast<double>(max)).c_str());
        return buf;
    }

    static std::string Format(double nanos) {
        char buf[32];
        if (nanos >= 1e9) {
            std::snprintf(buf, sizeof(buf), "%.2f s", nanos / 1e9);
        } else if (nanos >= 1e6) {
            std::snprintf(buf, sizeof(buf), "%.2f ms", nanos / 1e6);
        } else if (nanos >= 1e3) {
            std::snprintf(buf, sizeof(buf), "%.1f us", nanos / 1e3);
        } else {
            std::snprintf(buf, sizeof(buf), "%.0f ns", nanos);
        }
        return buf;
    }
};

class Histogram {
public:
    static constexpr size_t kNumBuckets = 125;

    Histogram() { Clear(); }

    void Add(uint64_t value) noexcept {
        const auto& bounds = Bounds();
        const size_t b = static_cast<size_t>(std::upper_bound(bounds.begin(), bounds.end(), value) - bounds.begin());
        buckets_[std::min(b, kNumBuckets - 1)].fetch_add(1, std::memory_order_relaxed);
        count_.fetch_add(1, std::memory_order_relaxed);
        sum_.fetch_add(value, std::memory_order_relaxed);
        uint64_t cur = min_.load(std::memory_order_relaxed);
        while (value < cur && !min_.compare_exchange_weak(cur, value, std::memory_order_relaxed)) {
        }
        cur = max_.load(std::memory_order_relaxed);
        while (value > cur && !max_.compare_exchange_weak(cur, value, std::memory_order_relaxed)) {
        }
    }

    void AddDuration(std::chrono::steady_clock::duration d) noexcept {
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
        Add(ns > 0 ? static_cast<uint64_t>(ns) : 0);
    }

    void Clear() noexcept {
        for (auto& b : buckets_) b.store(0, std::memory_order_relaxed);
        count_ = 0;
        sum_ = 0;
        min_ = std::numeric_limits<uint64_t>::max();
        max_ = 0;
    }

    // Consistent enough for monitoring: concurrent Add()s may be partly
    // counted.
    [[nodiscard]] HistogramData Snapshot() const {
        HistogramData d;
        std::array<uint64_t, kNumBuckets> counts{};
        uint64_t total = 0;
        for (size_t i = 0; i < kNumBuckets; ++i) {
            counts[i] = buckets_[i].load(std::memory_order_relaxed);
            total += counts[i];
        }
        d.count = total;
        if (total == 0) return d;
        d.mean = static_cast<double>(sum_.load(std::memory_order_relaxed)) /
                 static_cast<double>(std::max<uint64_t>(count_.load(std::memory_order_relaxed), 1));
        d.min = min_.load(std::memory_order_relaxed);
        d.max = max_.load(std::memory_order_relaxed);
        if (d.min > d.max) d.min = d.max;
        d.p50 = Percentile(counts, total, 0.50, d);
        d.p95 = Percentile(counts, total, 0.95, d);
        d.p99 = Percentile(counts, total, 0.99, d);
        d.p999 = Percentile(counts, total, 0.999, d);
        return d;
    }

private:
    // Upper bounds (exclusive) of buckets 0 .. kNumBuckets - 2; the last
    // bucket takes everything larger.
    static const std::array<uint64_t, kNumBuckets - 1>& Bounds() {
        static const std::array<uint64_t, kNumBuckets - 1> bounds = [] {
            std::array<uint64_t, kNumBuckets - 1> b{};
            double v = 1;
            for (auto& x : b) {
                x = static_cast<uint64_t>(v);
                v = std::max(v + 1, v * 1.25);
            }
            return b;
        }();
        return bounds;
    }

    static double Percentile(const std::array<uint64_t, kNumBuckets>& counts, uint64_t total, double p,
                             const HistogramData& d) {
        const double threshold = static_cast<double>(total) * p;
        double seen = 0;
        const auto& bounds = Bounds();
        for (size_t i = 0; i < kNumBuckets; ++i) {
            const double in_bucket = static_cast<double>(counts[i]);
            if (seen + in_bucket >= threshold && in_bucket > 0) {
                const double lo = i == 0 ? 0.0 : static_cast<double>(bounds[i - 1]);
                const double hi = i < bounds.size() ? static_cast<double>(bounds[i]) : static_cast<double>(d.max);
                const double v = lo + (hi - lo) * (threshold - seen) / in_bucket;
                return std::clamp(v, static_cast<double>(d.min), static_cast<double>(d.max));
            }
            seen += in_bucket;
        }
        return static_cast<double>(d.max);
    }

    std::array<std::atomic<uint64_t>, kNumBuckets> buckets_;
    std::atomic<uint64_t> count_;
    std::atomic<uint64_t> sum_;
    std::atomic<uint64_t> min_;
    std::atomic<uint64_t> max_;
};
