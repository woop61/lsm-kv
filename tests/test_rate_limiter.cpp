// Tests for sstable::RateLimiter and the DB's compaction rate limiting.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/rate_limiter.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using sstable::RateLimiter;
using namespace std::chrono_literals;

namespace {

double SecondsSince(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}

}  // namespace

TEST(RateLimiterTest, ZeroRateIsUnlimited) {
    RateLimiter limiter(0);
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < 1000; ++i) limiter.Request(1 << 20);
    EXPECT_LT(SecondsSince(start), 1.0);
    const auto stats = limiter.GetStats();
    EXPECT_EQ(stats.requests, 1000u);
    EXPECT_EQ(stats.bytes, 1000ull << 20);
    EXPECT_EQ(stats.waits, 0u);
}

TEST(RateLimiterTest, HoldsTheRate) {
    // 1 MB/s with a 10 ms bucket: 300 KB takes about 0.29 s.
    RateLimiter limiter(1 << 20, 10ms);
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < 75; ++i) limiter.Request(4096);
    const double secs = SecondsSince(start);
    EXPECT_GE(secs, 0.25);
    EXPECT_LT(secs, 5.0);
    EXPECT_GT(limiter.GetStats().waits, 0u);
    EXPECT_GT(limiter.GetStats().wait_time, 100ms);
}

TEST(RateLimiterTest, RequestLargerThanTheBurstIsSplit) {
    // Burst is 10 KB; one 100 KB request goes out in pieces at 1 MB/s.
    RateLimiter limiter(1 << 20, 10ms);
    const auto start = std::chrono::steady_clock::now();
    limiter.Request(100 * 1024);
    const double secs = SecondsSince(start);
    EXPECT_GE(secs, 0.07);
    EXPECT_LT(secs, 5.0);
}

TEST(RateLimiterTest, ThreadsShareOneBudget) {
    // 4 threads x 100 KB at 2 MB/s: about 0.2 s in total, not 0.05.
    RateLimiter limiter(2 << 20, 10ms);
    const auto start = std::chrono::steady_clock::now();
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 25; ++i) limiter.Request(4096);
        });
    }
    for (auto& t : threads) t.join();
    const double secs = SecondsSince(start);
    EXPECT_GE(secs, 0.17);
    EXPECT_LT(secs, 5.0);
    EXPECT_EQ(limiter.GetStats().requests, 100u);
}

TEST(RateLimiterTest, RaisingTheRateWakesWaiters) {
    // At 1 KB/s this request would take ~100 s.
    RateLimiter limiter(1024, 10ms);
    std::atomic<bool> done{false};
    std::thread t([&] {
        limiter.Request(100 * 1024);
        done = true;
    });
    std::this_thread::sleep_for(50ms);
    EXPECT_FALSE(done.load());
    const auto start = std::chrono::steady_clock::now();
    limiter.SetBytesPerSecond(100 << 20);
    t.join();
    EXPECT_LT(SecondsSince(start), 2.0);
    EXPECT_EQ(limiter.GetBytesPerSecond(), 100u << 20);
}

TEST(RateLimiterTest, SettingZeroReleasesEveryWaiter) {
    RateLimiter limiter(1024, 10ms);
    std::vector<std::thread> threads;
    for (int i = 0; i < 3; ++i) threads.emplace_back([&] { limiter.Request(1 << 20); });
    std::this_thread::sleep_for(50ms);
    const auto start = std::chrono::steady_clock::now();
    limiter.SetBytesPerSecond(0);
    for (auto& t : threads) t.join();
    EXPECT_LT(SecondsSince(start), 2.0);
}

// ---------------------------------------------------------------------------
// DB integration
// ---------------------------------------------------------------------------

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%06d", i);
    return buf;
}

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 32 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.target_file_size = 16 * 1024;
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    o.block_cache_size = 0;  // every compaction read goes to disk
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

void Fill(DB& db, int n, size_t value_size) {
    for (int i = 0; i < n; ++i) db.Put({}, Key(i), std::string(value_size, static_cast<char>('a' + i % 26)));
}

}  // namespace

TEST(RateLimiterTest, TunedRateStepsWithinItsBounds) {
    const uint64_t max = 100'000'000;
    EXPECT_EQ(RateLimiter::TunedRate(10'000'000, max, 1.0), 12'000'000u);
    EXPECT_EQ(RateLimiter::TunedRate(10'000'000, max, 0.9), 12'000'000u);
    EXPECT_EQ(RateLimiter::TunedRate(10'000'000, max, 0.7), 10'000'000u);  // in between: unchanged
    EXPECT_EQ(RateLimiter::TunedRate(12'000'000, max, 0.2), 10'000'000u);
    EXPECT_EQ(RateLimiter::TunedRate(95'000'000, max, 1.0), max);         // capped at the ceiling
    EXPECT_EQ(RateLimiter::TunedRate(5'000'000, max, 0.0), 5'000'000u);    // and at 1/20 of it
}

// Constant demand at the ceiling drains every period: the rate climbs from
// half the ceiling to all of it. Counted in tuning steps, not wall time.
TEST(RateLimiterTest, AutoTuningRisesUnderConstantDemand) {
    RateLimiter limiter(50'000'000, 20ms, /*auto_tuned=*/true);
    EXPECT_TRUE(limiter.IsAutoTuned());
    EXPECT_EQ(limiter.GetMaxBytesPerSecond(), 50'000'000u);
    EXPECT_EQ(limiter.GetBytesPerSecond(), 25'000'000u);
    for (int i = 0; i < 200'000 && limiter.GetBytesPerSecond() < 50'000'000u; ++i) limiter.Request(64 * 1024);
    EXPECT_EQ(limiter.GetBytesPerSecond(), 50'000'000u);
    EXPECT_GE(limiter.GetStats().rate_increases, 3u);
}

// A trickle far below the rate never drains the bucket: the rate falls to
// the floor (1/20 of the ceiling).
TEST(RateLimiterTest, AutoTuningFallsUnderLightDemand) {
    RateLimiter limiter(1'000'000'000, 1ms, /*auto_tuned=*/true);
    for (int i = 0; i < 100'000 && limiter.GetBytesPerSecond() > 50'000'000u; ++i) {
        limiter.Request(100);
        std::this_thread::sleep_for(2ms);
    }
    EXPECT_EQ(limiter.GetBytesPerSecond(), 50'000'000u);
    EXPECT_GE(limiter.GetStats().rate_decreases, 3u);
    EXPECT_EQ(limiter.GetStats().rate_increases, 0u);
}

TEST(RateLimiterTest, SettingTheCeilingOfATunedLimiter) {
    RateLimiter limiter(100'000'000, 100ms, /*auto_tuned=*/true);
    limiter.SetBytesPerSecond(20'000'000);  // below the tuned rate: the rate follows
    EXPECT_EQ(limiter.GetMaxBytesPerSecond(), 20'000'000u);
    EXPECT_EQ(limiter.GetBytesPerSecond(), 20'000'000u);
    EXPECT_TRUE(limiter.IsAutoTuned());
    limiter.SetBytesPerSecond(0);  // unlimited ends tuning
    EXPECT_FALSE(limiter.IsAutoTuned());
    EXPECT_EQ(limiter.GetBytesPerSecond(), 0u);
    limiter.Request(1 << 30);  // no wait
}

TEST(DbRateLimiterTest, FlushesAreNotCharged) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.rate_limiter = std::make_shared<RateLimiter>(1ull << 30);
    auto db = DB::Open(o, dir.path());
    Fill(*db, 2000, 100);
    db->Flush();
    EXPECT_GT(db->NumFilesAtLevel(0), 0);
    EXPECT_EQ(o.rate_limiter->GetStats().bytes, 0u);
}

TEST(DbRateLimiterTest, CompactionReadsAndWritesAreCharged) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.rate_limiter = std::make_shared<RateLimiter>(1ull << 30);
    auto db = DB::Open(o, dir.path());
    for (int round = 0; round < 3; ++round) {
        Fill(*db, 1000, 100);
        db->Flush();
    }
    db->CompactRange(std::nullopt, std::nullopt);
    const CompactionStats cs = db->GetCompactionStats();
    ASSERT_GT(cs.bytes_written, 0u);
    // Every output byte, plus the input data blocks (index/filter blocks
    // are read when a table opens and aren't charged).
    const uint64_t charged = o.rate_limiter->GetStats().bytes;
    EXPECT_GE(charged, cs.bytes_written + cs.bytes_read / 2);
    EXPECT_LE(charged, cs.bytes_written + cs.bytes_read);
    for (int i = 0; i < 1000; i += 97) EXPECT_TRUE(db->Get({}, Key(i)).has_value());
    EXPECT_NE(db->GetProperty("kv.stats")->find("Rate limiter:"), std::string::npos);
}

TEST(DbRateLimiterTest, LimiterInTableOptionsOnlyAppliesToCompaction) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    auto limiter = std::make_shared<RateLimiter>(1ull << 30);
    o.table_options.rate_limiter = limiter;
    auto db = DB::Open(o, dir.path());
    Fill(*db, 2000, 100);
    db->Flush();
    EXPECT_EQ(limiter->GetStats().bytes, 0u);
    Fill(*db, 2000, 100);
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_GT(limiter->GetStats().bytes, 0u);
}

TEST(DbRateLimiterTest, CompactionIsSlowedToTheRate) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    // Fill and flush unlimited, then throttle to 1 MB/s for the compaction.
    o.rate_limiter = std::make_shared<RateLimiter>(0, 10ms);
    auto db = DB::Open(o, dir.path());
    for (int round = 0; round < 2; ++round) {
        Fill(*db, 1500, 100);
        db->Flush();
    }
    o.rate_limiter->SetBytesPerSecond(1 << 20);
    const auto start = std::chrono::steady_clock::now();
    db->CompactRange(std::nullopt, std::nullopt);
    const double secs = SecondsSince(start);
    const CompactionStats cs = db->GetCompactionStats();
    const double expected = static_cast<double>(cs.bytes_written + cs.bytes_read / 2) / (1 << 20);
    ASSERT_GT(expected, 0.3);
    EXPECT_GE(secs, expected * 0.8);
    EXPECT_GT(o.rate_limiter->GetStats().waits, 0u);
    for (int i = 0; i < 1500; i += 101) EXPECT_TRUE(db->Get({}, Key(i)).has_value());
}

TEST(DbRateLimiterTest, ForegroundReadsAreNeverCharged) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.rate_limiter = std::make_shared<RateLimiter>(1ull << 30);
    auto db = DB::Open(o, dir.path());
    Fill(*db, 2000, 100);
    db->Flush();
    for (int i = 0; i < 2000; ++i) ASSERT_TRUE(db->Get({}, Key(i)).has_value());
    auto it = db->NewIterator({});
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, 2000u);
    EXPECT_EQ(o.rate_limiter->GetStats().bytes, 0u);
}
