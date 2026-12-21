// Parallel background work: flushes that never wait for a compaction,
// several compactions at once, manual compactions next to automatic ones,
// and a model check of the result under concurrent writers.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

// Blocks the threads that Pass() it until Open(); counts how many are inside
// at once.
class CountingGate {
public:
    void Pass() {
        std::unique_lock lock(mu_);
        ++inside_;
        max_inside_ = std::max(max_inside_, inside_);
        cv_.notify_all();
        cv_.wait(lock, [&] { return open_; });
        --inside_;
    }
    void Open() {
        std::lock_guard lock(mu_);
        open_ = true;
        cv_.notify_all();
    }
    bool WaitForInside(int n, std::chrono::milliseconds timeout = 20s) {
        std::unique_lock lock(mu_);
        return cv_.wait_for(lock, timeout, [&] { return inside_ >= n; });
    }
    int max_inside() {
        std::lock_guard lock(mu_);
        return max_inside_;
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool open_ = false;
    int inside_ = 0;
    int max_inside_ = 0;
};

template <typename Pred>
bool Eventually(Pred pred, std::chrono::milliseconds timeout = 20s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(1ms);
    }
    return pred();
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}
std::string Value(int i, int round = 0) { return "v" + std::to_string(round) + "-" + std::to_string(i) + std::string(80, 'x'); }

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 8 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.compaction.target_file_size = 8 * 1024;
    o.compaction.level0_file_num_compaction_trigger = 2;
    o.level0_slowdown_writes_trigger = 1000;  // the tests watch progress, not stalls
    o.level0_stop_writes_trigger = 1000;
    return o;
}

class ParallelCompactionTest : public ::testing::Test {
protected:
    ~ParallelCompactionTest() override {
        gate_.Open();
        db_.reset();
    }
    const fs::path& dir() const { return tmp_.path(); }

    ScopedTempDir tmp_;
    CountingGate gate_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(ParallelCompactionTest, OptionIsValidated) {
    Options o = SmallOptions();
    o.max_background_compactions = 0;
    EXPECT_THROW(DB::Open(o, dir()), std::invalid_argument);
}

// The old single background thread flushed and compacted in turn, so a long
// compaction held up every flush, and writers stalled behind it.
TEST_F(ParallelCompactionTest, FlushesKeepGoingWhileACompactionIsStuck) {
    Options o = SmallOptions();
    o.max_background_compactions = 1;
    o.fault_injection_hook = [this](std::string_view p) {
        if (p == "compaction:after_tables_written") gate_.Pass();
    };
    db_ = DB::Open(o, dir());
    int i = 0;
    // Two flushes reach the L0 trigger and start a compaction.
    while (!gate_.WaitForInside(1, 1ms)) {
        db_->Put({}, Key(i), Value(i));
        ++i;
        ASSERT_LT(i, 100000);
    }
    const size_t l0_before = db_->NumFilesAtLevel(0);
    // Fill several more memtables: each one is flushed although the only
    // compaction slot is taken and the compaction can't finish.
    for (int round = 0; round < 4; ++round) {
        const uint64_t log = db_->CurrentLogNumber();
        while (db_->CurrentLogNumber() == log) {
            db_->Put({}, Key(i), Value(i));
            ++i;
        }
        ASSERT_TRUE(Eventually([&] { return db_->NumImmutableMemTables() == 0; })) << "round " << round;
    }
    EXPECT_GE(db_->NumFilesAtLevel(0), l0_before + 4);
    EXPECT_EQ(db_->GetCompactionStats().compactions, 0u);  // still stuck
    EXPECT_EQ(db_->GetWriteStallStats().stops, 0u);

    // A user Flush() doesn't wait for it either.
    db_->Put({}, "last", "x");
    db_->Flush();
    EXPECT_EQ(db_->Get({}, "last"), "x");

    gate_.Open();
    db_->WaitForBackgroundWork();
    for (int j = 0; j < i; ++j) ASSERT_EQ(db_->Get({}, Key(j)), Value(j)) << j;
}

// Builds L1 and L2 with overlapping tables across the whole key space and an
// L1 far over budget, so several L1 -> L2 compactions are needed, each on
// its own key range.
void BuildTwoLevels(const fs::path& dir, int keys) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    auto db = DB::Open(o, dir);
    for (int i = 0; i < keys; ++i) db->Put({}, Key(i), Value(i, 0));
    db->CompactRange(std::nullopt, std::nullopt);  // -> L1
    db->CompactLevel(1);                           // -> L2
    for (int i = 0; i < keys; ++i) db->Put({}, Key(i), Value(i, 1));
    db->Flush();
    db->CompactLevel(0);  // -> L1, overlapping L2
    ASSERT_EQ(db->NumFilesAtLevel(0), 0u);
    ASSERT_GT(db->NumFilesAtLevel(1), 4u);
    ASSERT_GT(db->NumFilesAtLevel(2), 4u);
}

TEST_F(ParallelCompactionTest, SeveralCompactionsRunAtOnce) {
    constexpr int kKeys = 4000;
    BuildTwoLevels(dir(), kKeys);
    Options o = SmallOptions();
    o.max_background_compactions = 3;
    o.compaction.max_bytes_for_level_base = 8 * 1024;  // L1 is now far over budget
    o.compaction.level_size_multiplier = 100;          // but L2 is not
    o.fault_injection_hook = [this](std::string_view p) {
        if (p == "compaction:after_tables_written") gate_.Pass();
    };
    db_ = DB::Open(o, dir());
    ASSERT_TRUE(gate_.WaitForInside(3)) << "max inside: " << gate_.max_inside();
    // Never more than the limit.
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(gate_.max_inside(), 3);
    // Readers and writers are unaffected meanwhile.
    db_->Put({}, Key(0), "new");
    EXPECT_EQ(db_->Get({}, Key(0)), "new");
    EXPECT_EQ(db_->Get({}, Key(kKeys - 1)), Value(kKeys - 1, 1));

    gate_.Open();
    db_->WaitForBackgroundWork();
    EXPECT_GE(db_->GetCompactionStats().compactions, 3u);
    EXPECT_LE(db_->BytesAtLevel(1), o.compaction.max_bytes_for_level_base);
    EXPECT_EQ(db_->Get({}, Key(0)), "new");
    for (int i = 1; i < kKeys; ++i) ASSERT_EQ(db_->Get({}, Key(i)), Value(i, 1)) << i;

    // The manifest agrees with what was installed.
    db_.reset();
    o.fault_injection_hook = nullptr;
    db_ = DB::Open(o, dir());
    for (int i = 1; i < kKeys; ++i) ASSERT_EQ(db_->Get({}, Key(i)), Value(i, 1)) << i;
}

// The same backlog as above, but the column family may run only so many
// compactions at once; the free slots stay for other column families.
TEST_F(ParallelCompactionTest, PerColumnFamilyLimitLeavesSlotsForOthers) {
    constexpr int kKeys = 4000;
    BuildTwoLevels(dir(), kKeys);
    Options o = SmallOptions();
    o.max_background_compactions = 3;
    o.compaction.max_bytes_for_level_base = 8 * 1024;
    o.compaction.level_size_multiplier = 100;
    o.compaction.max_concurrent_compactions = 2;
    o.fault_injection_hook = [this](std::string_view p) {
        if (p == "compaction:after_tables_written") gate_.Pass();
    };
    db_ = DB::Open(o, dir());
    ASSERT_TRUE(gate_.WaitForInside(2)) << "max inside: " << gate_.max_inside();
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(gate_.max_inside(), 2);  // the default family has more to do, but no third slot

    // Another column family gets the third slot.
    ColumnFamilyOptions cold = o.DefaultColumnFamilyOptions();
    cold.compaction.max_concurrent_compactions = 0;
    ColumnFamilyHandle* cf = db_->CreateColumnFamily("cold", cold);
    int i = 0;
    while (!gate_.WaitForInside(3, 1ms)) {
        db_->Put({}, cf, Key(i), Value(i));
        ++i;
        ASSERT_LT(i, 200000);
    }
    EXPECT_EQ(gate_.max_inside(), 3);

    gate_.Open();
    db_->WaitForBackgroundWork();
    for (int k = 0; k < kKeys; ++k) ASSERT_EQ(db_->Get({}, Key(k)), Value(k, 1)) << k;
    for (int k = 0; k < i; ++k) ASSERT_EQ(db_->Get({}, cf, Key(k)), Value(k)) << k;

    // A limit can also be set (and lifted) at runtime.
    MutableColumnFamilyOptions m = db_->GetColumnFamilyOptions(cf);
    m.compaction.max_concurrent_compactions = -1;
    EXPECT_THROW(db_->SetColumnFamilyOptions(cf, m), std::invalid_argument);
    m.compaction.max_concurrent_compactions = 1;
    db_->SetColumnFamilyOptions(cf, m);
    EXPECT_EQ(db_->GetColumnFamilyOptions(cf).compaction.max_concurrent_compactions, 1);
}

TEST_F(ParallelCompactionTest, ManualCompactionWaitsForRunningOnesAndPausesTheRest) {
    constexpr int kKeys = 4000;
    BuildTwoLevels(dir(), kKeys);
    Options o = SmallOptions();
    o.max_background_compactions = 2;
    o.compaction.max_bytes_for_level_base = 8 * 1024;
    o.compaction.level_size_multiplier = 100;
    std::atomic<bool> manual_started{false};
    o.fault_injection_hook = [&](std::string_view p) {
        if (p != "compaction:after_tables_written") return;
        if (!manual_started) gate_.Pass();
    };
    db_ = DB::Open(o, dir());
    ASSERT_TRUE(gate_.WaitForInside(2));

    std::atomic<bool> manual_done{false};
    std::thread manual([&] {
        db_->CompactRange(std::nullopt, std::nullopt);
        manual_done = true;
    });
    std::this_thread::sleep_for(100ms);
    EXPECT_FALSE(manual_done.load());  // waits for the two stuck compactions
    manual_started = true;
    gate_.Open();
    manual.join();
    EXPECT_TRUE(manual_done.load());
    // Everything ends up in one level, as CompactRange promises.
    db_->WaitForBackgroundWork();
    int nonempty = 0;
    for (int level = 0; level < kNumLevels; ++level) nonempty += db_->NumFilesAtLevel(level) > 0 ? 1 : 0;
    EXPECT_EQ(nonempty, 1);
    for (int i = 0; i < kKeys; ++i) ASSERT_EQ(db_->Get({}, Key(i)), Value(i, 1)) << i;
}

// Concurrent writers (puts, deletes, range deletes) against many background
// threads, with snapshots taken along the way; at the end every key, every
// snapshot and a reopened copy must match a model.
TEST_F(ParallelCompactionTest, ModelCheckUnderConcurrentWriters) {
    Options o = SmallOptions();
    o.max_background_compactions = 4;
    o.compaction.max_bytes_for_level_base = 16 * 1024;
    o.compaction.level0_file_num_compaction_trigger = 2;
    o.level0_slowdown_writes_trigger = 8;
    o.level0_stop_writes_trigger = 16;
    db_ = DB::Open(o, dir());

    constexpr int kThreads = 4;
    constexpr int kKeysPerThread = 600;
    constexpr int kOps = 6000;
    // Each thread owns a disjoint key range, so its own model is exact.
    std::vector<std::map<std::string, std::string>> models(kThreads);
    struct Snap {
        std::shared_ptr<const Snapshot> snapshot;
        std::map<std::string, std::string> model;
        int thread;
    };
    std::mutex snaps_mu;
    std::vector<Snap> snaps;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t + 1));
            auto& model = models[static_cast<size_t>(t)];
            auto key = [&](int i) { return "t" + std::to_string(t) + "-" + Key(i); };
            for (int op = 0; op < kOps; ++op) {
                const int i = static_cast<int>(rng() % kKeysPerThread);
                const auto kind = static_cast<unsigned>(rng() % 100);
                if (kind < 75) {
                    const std::string v = Value(i, op);
                    db_->Put({}, key(i), v);
                    model[key(i)] = v;
                } else if (kind < 90) {
                    db_->Delete({}, key(i));
                    model.erase(key(i));
                } else if (kind < 93) {
                    const int j = std::min(kKeysPerThread, i + 1 + static_cast<int>(rng() % 20));
                    db_->DeleteRange({}, key(i), key(j));
                    model.erase(model.lower_bound(key(i)), model.lower_bound(key(j)));
                } else if (kind < 94) {
                    // A snapshot of this thread's range: its own writes are
                    // ordered, other threads don't touch the range.
                    Snap s{db_->GetSnapshot(), model, t};
                    std::lock_guard lock(snaps_mu);
                    snaps.push_back(std::move(s));
                } else {
                    const auto got = db_->Get({}, key(i));
                    const auto it = model.find(key(i));
                    ASSERT_EQ(got, it == model.end() ? std::nullopt : std::optional<std::string>(it->second));
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    db_->WaitForBackgroundWork();
    EXPECT_GT(db_->GetCompactionStats().compactions, 0u);

    auto check = [&](const ReadOptions& ro, const std::map<std::string, std::string>& model, int t) {
        const std::string prefix = "t" + std::to_string(t) + "-";
        ReadOptions bounded = ro;
        bounded.lower_bound = prefix;
        bounded.upper_bound = "t" + std::to_string(t) + ".";
        auto it = db_->NewIterator(bounded);
        auto m = model.begin();
        for (it->SeekToFirst(); it->Valid(); it->Next(), ++m) {
            ASSERT_NE(m, model.end()) << "extra key " << it->key();
            ASSERT_EQ(it->key(), m->first);
            ASSERT_EQ(it->value(), m->second);
        }
        ASSERT_EQ(m, model.end()) << "missing key " << m->first;
    };
    for (int t = 0; t < kThreads; ++t) check({}, models[static_cast<size_t>(t)], t);
    for (const Snap& s : snaps) {
        ReadOptions ro;
        ro.snapshot = s.snapshot->sequence();
        check(ro, s.model, s.thread);
    }
    // Compact everything with the snapshots gone, then reopen.
    snaps.clear();
    db_->CompactRange(std::nullopt, std::nullopt);
    db_.reset();
    db_ = DB::Open(o, dir());
    for (int t = 0; t < kThreads; ++t) check({}, models[static_cast<size_t>(t)], t);
}

// A manual compaction pauses automatic ones. A writer stopped on too many L0
// tables must wait for the manual compaction (which empties L0) instead of
// deciding that no background work is in progress and failing the write.
// The manual compaction must also not wait for that writer's lock while it
// holds automatic compactions off.
TEST_F(ParallelCompactionTest, WritersStoppedOnL0WaitForManualCompactions) {
    Options o = SmallOptions();
    o.level0_slowdown_writes_trigger = 3;
    o.level0_stop_writes_trigger = 4;
    db_ = DB::Open(o, dir());
    std::atomic<bool> stop{false};
    std::atomic<int> errors{0};
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            for (int i = 0; !stop.load(); ++i) {
                try {
                    db_->Put({}, Key(t * 1000000 + i), Value(i));
                } catch (const std::exception& e) {
                    if (errors.fetch_add(1) == 0) ADD_FAILURE() << e.what();
                    return;
                }
            }
        });
    }
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    int manual = 0;
    while (std::chrono::steady_clock::now() < deadline && errors.load() == 0) {
        db_->CompactRange(std::nullopt, std::nullopt);
        ++manual;
    }
    stop = true;
    for (auto& w : writers) w.join();
    EXPECT_EQ(errors.load(), 0);
    EXPECT_GT(manual, 0);
}
