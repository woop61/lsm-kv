// Event listeners and latency histograms.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <system_error>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

namespace {

class RecordingListener : public EventListener {
public:
    void OnFlushCompleted(const FlushJobInfo& info) override {
        std::lock_guard lock(mu);
        flushes.push_back(info);
    }
    void OnCompactionCompleted(const CompactionJobInfo& info) override {
        std::lock_guard lock(mu);
        compactions.push_back(info);
    }
    void OnBackgroundError(const std::string& what, bool db_read_only) override {
        std::lock_guard lock(mu);
        errors.emplace_back(what, db_read_only);
    }
    void OnReadOnly(const std::string& reason) override {
        std::lock_guard lock(mu);
        read_only.push_back(reason);
    }
    void OnWriteStallChanged(WriteStallCondition from, WriteStallCondition to) override {
        std::lock_guard lock(mu);
        stalls.emplace_back(from, to);
    }
    void OnExternalFilesIngested(const std::vector<uint64_t>& tables, SequenceNumber) override {
        std::lock_guard lock(mu);
        ingested += tables.size();
    }

    std::mutex mu;
    std::vector<FlushJobInfo> flushes;
    std::vector<CompactionJobInfo> compactions;
    std::vector<std::pair<std::string, bool>> errors;
    std::vector<std::string> read_only;
    std::vector<std::pair<WriteStallCondition, WriteStallCondition>> stalls;
    size_t ingested = 0;
};

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 8 * 1024;
    o.table_options.sync = false;
    o.compaction.level0_file_num_compaction_trigger = 2;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    o.compaction.target_file_size = 8 * 1024;
    return o;
}

std::string Value(int i) { return std::to_string(i) + std::string(100, 'v'); }

}  // namespace

TEST(HistogramTest, PercentilesAreWithinABucket) {
    Histogram h;
    EXPECT_EQ(h.Snapshot().count, 0u);
    EXPECT_EQ(h.Snapshot().ToString(), "count 0");
    for (uint64_t v = 1; v <= 1000; ++v) h.Add(v * 1000);  // 1 us .. 1 ms
    const HistogramData d = h.Snapshot();
    EXPECT_EQ(d.count, 1000u);
    EXPECT_EQ(d.min, 1000u);
    EXPECT_EQ(d.max, 1000000u);
    EXPECT_NEAR(d.mean, 500500.0, 1.0);
    EXPECT_NEAR(d.p50, 500000.0, 500000.0 * 0.25);
    EXPECT_NEAR(d.p99, 990000.0, 990000.0 * 0.25);
    EXPECT_LE(d.p999, static_cast<double>(d.max));
    EXPECT_NE(d.ToString().find("p99"), std::string::npos);
    h.Clear();
    EXPECT_EQ(h.Snapshot().count, 0u);
}

TEST(HistogramTest, ConcurrentAdds) {
    Histogram h;
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&] {
            for (uint64_t i = 0; i < 10000; ++i) h.Add(i);
        });
    }
    for (auto& t : threads) t.join();
    const HistogramData d = h.Snapshot();
    EXPECT_EQ(d.count, 40000u);
    EXPECT_EQ(d.min, 0u);
    EXPECT_EQ(d.max, 9999u);
}

class ListenerTest : public ::testing::Test {
protected:
    ScopedTempDir tmp_;
    std::shared_ptr<RecordingListener> listener_ = std::make_shared<RecordingListener>();
};

TEST_F(ListenerTest, FlushesAndCompactionsAreReported) {
    Options o = SmallOptions();
    o.listeners.push_back(listener_);
    auto db = DB::Open(o, tmp_.path());
    for (int i = 0; i < 3000; ++i) db->Put({}, "k" + std::to_string(i), Value(i));
    db->Flush();
    db->WaitForBackgroundWork();
    db->CompactRange(std::nullopt, std::nullopt);

    std::lock_guard lock(listener_->mu);
    ASSERT_GT(listener_->flushes.size(), 3u);
    uint64_t flushed_entries = 0;
    for (const auto& f : listener_->flushes) {
        flushed_entries += f.entries;
        EXPECT_GT(f.table_number, f.wal_number);
    }
    EXPECT_EQ(flushed_entries, 3000u);
    ASSERT_FALSE(listener_->compactions.empty());
    bool automatic = false;
    bool manual = false;
    for (const auto& c : listener_->compactions) {
        EXPECT_FALSE(c.input_tables.empty());
        EXPECT_EQ(c.output_level, c.level == c.output_level ? c.level : c.level + 1);
        if (!c.trivial_move) {
            EXPECT_GT(c.bytes_read, 0u);
            EXPECT_FALSE(c.output_tables.empty());
        }
        automatic |= !c.manual;
        manual |= c.manual;
    }
    EXPECT_TRUE(automatic);
    EXPECT_TRUE(manual);
    // The compaction count matches the DB's own counters.
    const CompactionStats stats = db->GetCompactionStats();
    EXPECT_EQ(listener_->compactions.size(), stats.compactions + stats.trivial_moves);
    EXPECT_TRUE(listener_->errors.empty());
}

TEST_F(ListenerTest, WriteStallTransitions) {
    Options o = SmallOptions();
    o.listeners.push_back(listener_);
    o.max_immutable_memtables = 1;
    std::mutex mu;
    std::condition_variable cv;
    bool open = false;
    o.fault_injection_hook = [&](std::string_view p) {
        if (p != "flush:after_table_written") return;
        std::unique_lock lock(mu);
        cv.wait(lock, [&] { return open; });
    };
    auto db = DB::Open(o, tmp_.path());
    std::thread writer([&] {
        for (int i = 0; i < 400; ++i) db->Put({}, "k" + std::to_string(i), Value(i));
    });
    // The writer fills a second memtable while the first can't flush.
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard lock(listener_->mu);
            if (!listener_->stalls.empty()) break;
        }
        std::this_thread::sleep_for(1ms);
    }
    {
        std::lock_guard lock(mu);
        open = true;
    }
    cv.notify_all();
    writer.join();
    db->Put({}, "after", "x");
    db->WaitForBackgroundWork();
    std::lock_guard lock(listener_->mu);
    ASSERT_GE(listener_->stalls.size(), 2u);
    EXPECT_EQ(listener_->stalls.front(), std::make_pair(WriteStallCondition::kNormal, WriteStallCondition::kStopped));
    EXPECT_EQ(listener_->stalls.back().second, WriteStallCondition::kNormal);
}

TEST_F(ListenerTest, ErrorsAndReadOnlyAreReported) {
    Options o = SmallOptions();
    o.listeners.push_back(listener_);
    std::atomic<int> compaction_failures{1};
    std::atomic<bool> fail_manifest{false};
    o.fault_injection_hook = [&](std::string_view p) {
        if (p == "compaction:after_tables_written" && compaction_failures.fetch_sub(1) > 0) {
            throw std::system_error(EIO, std::generic_category(), "injected compaction error");
        }
        if (p == "manifest:write" && fail_manifest) {
            throw std::system_error(ENOSPC, std::generic_category(), "injected manifest error");
        }
    };
    auto db = DB::Open(o, tmp_.path());
    for (int i = 0; i < 3000; ++i) db->Put({}, "k" + std::to_string(i), Value(i));
    db->Flush();
    db->WaitForBackgroundWork();
    {
        std::lock_guard lock(listener_->mu);
        ASSERT_FALSE(listener_->errors.empty());
        EXPECT_NE(listener_->errors[0].first.find("injected compaction error"), std::string::npos);
        EXPECT_FALSE(listener_->errors[0].second);
        EXPECT_TRUE(listener_->read_only.empty());
    }
    fail_manifest = true;
    db->Put({}, "x", "y");
    EXPECT_THROW(db->Flush(), std::system_error);
    EXPECT_TRUE(db->IsReadOnly());
    std::lock_guard lock(listener_->mu);
    ASSERT_EQ(listener_->read_only.size(), 1u);
    EXPECT_NE(listener_->read_only[0].find("injected manifest error"), std::string::npos);
}

TEST_F(ListenerTest, AThrowingListenerIsIgnored) {
    struct Thrower : EventListener {
        void OnFlushCompleted(const FlushJobInfo&) override { throw std::runtime_error("boom"); }
    };
    Options o = SmallOptions();
    o.listeners.push_back(std::make_shared<Thrower>());
    o.listeners.push_back(listener_);
    auto db = DB::Open(o, tmp_.path());
    db->Put({}, "a", "1");
    EXPECT_NO_THROW(db->Flush());
    std::lock_guard lock(listener_->mu);
    EXPECT_EQ(listener_->flushes.size(), 1u);  // the next listener still ran
}

TEST_F(ListenerTest, LatencyHistograms) {
    auto db = DB::Open(SmallOptions(), tmp_.path());
    for (int i = 0; i < 500; ++i) db->Put({}, "k" + std::to_string(i), Value(i));
    for (int i = 0; i < 300; ++i) (void)db->Get({}, "k" + std::to_string(i));
    (void)db->MultiGet({}, {"k1", "k2"});
    db->Flush();
    db->WaitForBackgroundWork();
    EXPECT_EQ(db->GetLatency(LatencyType::kWrite).count, 500u);
    EXPECT_EQ(db->GetLatency(LatencyType::kGet).count, 300u);
    EXPECT_EQ(db->GetLatency(LatencyType::kMultiGet).count, 1u);
    EXPECT_GT(db->GetLatency(LatencyType::kFlush).count, 0u);
    const HistogramData get = db->GetLatency(LatencyType::kGet);
    EXPECT_GT(get.p50, 0.0);
    EXPECT_LE(get.p50, get.p99);
    const std::string text = *db->GetProperty("kv.latency");
    EXPECT_NE(text.find("get"), std::string::npos);
    EXPECT_NE(text.find("p99"), std::string::npos);
    EXPECT_NE(db->GetProperty("kv.stats")->find("Latency:"), std::string::npos);

    db.reset();
    Options off = SmallOptions();
    off.enable_latency_stats = false;
    db = DB::Open(off, tmp_.path());
    (void)db->Get({}, "k1");
    EXPECT_EQ(db->GetLatency(LatencyType::kGet).count, 0u);
}
