// Background flush and compaction: writes that don't wait for I/O, write
// stalls, background errors and crashes, shutdown, and many threads at once.
//
// Background work is paused with a Gate in the fault-injection hook: the
// background thread blocks at a named step until the test opens the gate.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace std::chrono_literals;

namespace {

struct SimulatedCrash : std::runtime_error {
    SimulatedCrash() : std::runtime_error("simulated crash") {}
};

// Blocks threads that Pass() it until Open() is called.
class Gate {
public:
    void Pass() {
        std::unique_lock lock(mu_);
        ++waiting_;
        cv_.notify_all();
        cv_.wait(lock, [&] { return open_; });
        --waiting_;
    }
    void Open() {
        std::lock_guard lock(mu_);
        open_ = true;
        cv_.notify_all();
    }
    // Waits until some thread is blocked in Pass().
    bool WaitForWaiter(std::chrono::milliseconds timeout = 10s) {
        std::unique_lock lock(mu_);
        return cv_.wait_for(lock, timeout, [&] { return waiting_ > 0; });
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool open_ = false;
    int waiting_ = 0;
};

// Polls `pred` until true or timeout.
template <typename Pred>
bool Eventually(Pred pred, std::chrono::milliseconds timeout = 10s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(1ms);
    }
    return pred();
}

Options BgOptions() {
    Options o;
    o.write_buffer_size = 4 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.compaction.target_file_size = 16 * 1024;
    o.use_background_thread = true;
    return o;
}

std::string Value(int i) { return "value-" + std::to_string(i) + std::string(100, 'x'); }

class DBBackgroundTest : public ::testing::Test {
protected:
    ~DBBackgroundTest() override {
        // Never leave the background thread blocked on a gate.
        flush_gate_.Open();
        compaction_gate_.Open();
        db_.reset();
    }

    const fs::path& dir() const { return tmp_.path(); }
    void Open(Options o) { db_ = DB::Open(o, dir()); }
    void Close() { db_.reset(); }

    // Hook: block at the first flush / compaction step until the gate opens.
    std::function<void(std::string_view)> GatedHook(bool gate_flush, bool gate_compaction) {
        return [this, gate_flush, gate_compaction](std::string_view p) {
            if (gate_flush && p == "flush:after_table_written") flush_gate_.Pass();
            if (gate_compaction && p == "compaction:after_tables_written") compaction_gate_.Pass();
        };
    }

    std::optional<std::string> Get(std::string_view k) { return db_->Get({}, k); }

    ScopedTempDir tmp_;
    Gate flush_gate_;
    Gate compaction_gate_;
    std::unique_ptr<DB> db_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Writes and background flushes
// ---------------------------------------------------------------------------

TEST_F(DBBackgroundTest, WritesDoNotWaitForTheFlush) {
    Options o = BgOptions();
    o.fault_injection_hook = GatedHook(true, false);
    Open(o);
    int i = 0;
    while (db_->NumImmutableMemTables() == 0) {
        db_->Put({}, "key" + std::to_string(i), Value(i));
        ++i;
    }
    ASSERT_TRUE(flush_gate_.WaitForWaiter());  // the flush is stuck...
    // ...but writes keep going into the new memtable, and everything reads.
    const int written = i;
    for (int j = 0; j < 10; ++j, ++i) db_->Put({}, "key" + std::to_string(i), Value(i));
    EXPECT_EQ(db_->NumImmutableMemTables(), 1u);
    EXPECT_EQ(db_->NumTableFiles(), 0u);
    for (int j = 0; j < i; ++j) ASSERT_EQ(Get("key" + std::to_string(j)), Value(j));
    EXPECT_GT(written, 0);

    flush_gate_.Open();
    db_->WaitForBackgroundWork();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_GT(db_->NumTableFiles(), 0u);
    for (int j = 0; j < i; ++j) ASSERT_EQ(Get("key" + std::to_string(j)), Value(j));
    EXPECT_EQ(db_->GetWriteStallStats().stops, 0u);
}

TEST_F(DBBackgroundTest, StallsWhenTooManyMemTablesWaitForFlush) {
    Options o = BgOptions();
    o.max_immutable_memtables = 2;
    o.fault_injection_hook = GatedHook(true, false);
    Open(o);

    std::atomic<int> progress{0};
    std::atomic<bool> finished{false};
    std::thread writer([&] {
        for (int i = 0; i < 300; ++i) {
            db_->Put({}, "key" + std::to_string(i), Value(i));
            progress = i + 1;
        }
        finished = true;
    });
    // The writer fills memtables until two are waiting and the active one
    // is full too, then stops.
    ASSERT_TRUE(Eventually([&] {
        return db_->NumImmutableMemTables() == 2 && db_->ActiveMemTableUsage() >= o.write_buffer_size;
    }));
    const int stuck_at = progress.load();
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(progress.load(), stuck_at) << "writer should be stalled";
    EXPECT_FALSE(finished.load());
    EXPECT_LE(db_->NumImmutableMemTables(), 2u);

    flush_gate_.Open();
    writer.join();
    EXPECT_TRUE(finished.load());
    const WriteStallStats stalls = db_->GetWriteStallStats();
    EXPECT_GT(stalls.stops, 0u);
    EXPECT_GT(stalls.stall_micros, 50'000u);
    db_->WaitForBackgroundWork();
    for (int i = 0; i < 300; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
}

TEST_F(DBBackgroundTest, LevelZeroSlowdownAndStop) {
    Options o = BgOptions();
    o.max_immutable_memtables = 100;  // only L0 limits matter here
    o.compaction.level0_file_num_compaction_trigger = 2;
    o.level0_slowdown_writes_trigger = 3;
    o.level0_stop_writes_trigger = 5;
    o.fault_injection_hook = GatedHook(true, true);
    Open(o);

    // Pile up memtables while flushing is blocked (L0 is still empty, so
    // writes neither slow down nor stop).
    int i = 0;
    while (db_->NumImmutableMemTables() < 7) {
        db_->Put({}, "key" + std::to_string(i), Value(i));
        ++i;
    }
    EXPECT_EQ(db_->GetWriteStallStats().slowdowns, 0u);
    // Let flushes through: the background threads flush all of them (L0
    // grows to 7) while the first compaction, which can start as soon as
    // L0 reaches the trigger, blocks.
    flush_gate_.Open();
    ASSERT_TRUE(compaction_gate_.WaitForWaiter());
    ASSERT_TRUE(Eventually([&] { return db_->NumFilesAtLevel(0) >= 5u; }));

    std::atomic<int> progress{0};
    std::atomic<bool> finished{false};
    std::thread writer([&] {
        for (int j = 0; j < 200; ++j) {
            db_->Put({}, "more" + std::to_string(j), Value(j));
            progress = j + 1;
        }
        finished = true;
    });
    // Each write is slowed down, and once the memtable is full the writer
    // stops: L0 is over the stop trigger.
    ASSERT_TRUE(Eventually([&] { return db_->GetWriteStallStats().slowdowns > 0; }));
    ASSERT_TRUE(Eventually([&] { return db_->ActiveMemTableUsage() >= o.write_buffer_size; }));
    // The write that filled the memtable may not have bumped `progress` yet
    // (it was seen in the memtable first); give it time to return.
    std::this_thread::sleep_for(50ms);
    const int stuck_at = progress.load();
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(progress.load(), stuck_at) << "writer should be stopped";
    EXPECT_FALSE(finished.load());

    compaction_gate_.Open();
    writer.join();
    const WriteStallStats stalls = db_->GetWriteStallStats();
    EXPECT_GT(stalls.stops, 0u);
    EXPECT_GT(stalls.slowdowns, 0u);
    db_->WaitForBackgroundWork();
    EXPECT_LT(db_->NumFilesAtLevel(0), 2u);
    for (int j = 0; j < i; ++j) ASSERT_EQ(Get("key" + std::to_string(j)), Value(j));
    for (int j = 0; j < 200; ++j) ASSERT_EQ(Get("more" + std::to_string(j)), Value(j));
}

TEST_F(DBBackgroundTest, DisabledAutoCompactionsNeverStallOnLevelZero) {
    Options o = BgOptions();
    o.disable_auto_compactions = true;
    o.level0_slowdown_writes_trigger = 1;
    o.level0_stop_writes_trigger = 2;
    Open(o);
    for (int i = 0; i < 2000; ++i) db_->Put({}, "key" + std::to_string(i), Value(i));
    db_->WaitForBackgroundWork();
    EXPECT_GT(db_->NumFilesAtLevel(0), 5u);
    EXPECT_EQ(db_->GetWriteStallStats().slowdowns, 0u);
}

TEST_F(DBBackgroundTest, FlushRunsInTheCallerAndCompactionFollowsInBackground) {
    Options o = BgOptions();
    o.compaction.level0_file_num_compaction_trigger = 2;
    Open(o);
    db_->Put({}, "a", "1");
    db_->Flush();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    db_->Put({}, "b", "2");
    db_->Flush();
    db_->WaitForBackgroundWork();
    EXPECT_EQ(db_->NumFilesAtLevel(0), 0u);
    EXPECT_EQ(db_->NumFilesAtLevel(1), 1u);
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
}

TEST_F(DBBackgroundTest, WaitForBackgroundWorkLeavesEveryLevelWithinBudget) {
    Options o = BgOptions();
    Open(o);
    std::mt19937 rng(4);
    for (int i = 0; i < 20000; ++i) db_->Put({}, "key" + std::to_string(rng() % 5000), Value(i));
    db_->WaitForBackgroundWork();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_LT(db_->NumFilesAtLevel(0), static_cast<size_t>(o.compaction.level0_file_num_compaction_trigger));
    for (int level = 1; level < kNumLevels - 1; ++level) {
        EXPECT_LE(db_->BytesAtLevel(level), MaxBytesForLevel(o.compaction, level)) << db_->LevelSummary();
    }
    EXPECT_GT(db_->GetCompactionStats().compactions, 0u);
}

// ---------------------------------------------------------------------------
// Background errors
// ---------------------------------------------------------------------------

TEST_F(DBBackgroundTest, TransientFlushErrorIsRetried) {
    Options o = BgOptions();
    auto failures = std::make_shared<std::atomic<int>>(1);
    o.fault_injection_hook = [failures](std::string_view p) {
        if (p == "flush:after_table_written" && failures->fetch_sub(1) > 0) {
            throw std::system_error(ENOSPC, std::generic_category(), "injected: disk full");
        }
    };
    Open(o);
    for (int i = 0; i < 1000; ++i) db_->Put({}, "key" + std::to_string(i), Value(i));
    // The failed round is retried by the next memtable switch or stall.
    db_->Flush();
    db_->WaitForBackgroundWork();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(db_->GetWriteStallStats().background_errors, 1u);
    for (int i = 0; i < 1000; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
    Close();
    Open(BgOptions());
    for (int i = 0; i < 1000; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
}

TEST_F(DBBackgroundTest, PersistentFlushErrorFailsStalledWritesInsteadOfHanging) {
    Options o = BgOptions();
    auto failing = std::make_shared<std::atomic<bool>>(true);
    o.fault_injection_hook = [failing](std::string_view p) {
        if (p == "flush:after_table_written" && failing->load()) {
            throw std::system_error(ENOSPC, std::generic_category(), "injected: disk full");
        }
    };
    Open(o);
    int acked = 0;
    try {
        for (; acked < 100000; ++acked) db_->Put({}, "key" + std::to_string(acked), Value(acked));
        FAIL() << "writes never stalled";
    } catch (const DbWriteError& e) {
        EXPECT_NE(std::string(e.what()).find("disk full"), std::string::npos) << e.what();
    }
    EXPECT_GT(acked, 0);
    EXPECT_THROW(db_->Flush(), std::system_error);
    EXPECT_THROW(db_->WaitForBackgroundWork(), std::system_error);
    for (int i = 0; i < acked; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));  // still readable

    // The disk "recovers": an explicit flush clears the backlog and writes
    // continue.
    failing->store(false);
    db_->Flush();
    db_->Put({}, "after", "1");
    db_->WaitForBackgroundWork();
    EXPECT_EQ(Get("after"), "1");
    Close();
    Open(BgOptions());
    for (int i = 0; i < acked; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
}

TEST_F(DBBackgroundTest, ManifestErrorInBackgroundMakesDbReadOnly) {
    Options o = BgOptions();
    o.fault_injection_hook = [](std::string_view p) {
        if (p == "manifest:write") throw std::system_error(EIO, std::generic_category(), "injected: EIO");
    };
    Open(o);
    int acked = 0;
    EXPECT_THROW(
            {
                for (; acked < 100000; ++acked) db_->Put({}, "key" + std::to_string(acked), Value(acked));
            },
            DbWriteError);
    EXPECT_THROW(db_->Put({}, "x", "y"), DbWriteError);
    for (int i = 0; i < acked; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
    Close();
    Open(BgOptions());
    for (int i = 0; i < acked; ++i) ASSERT_EQ(Get("key" + std::to_string(i)), Value(i));
    db_->Put({}, "x", "y");
}

// A crash at any step of background work: acknowledged writes survive.
class DBBackgroundCrashTest : public DBBackgroundTest, public ::testing::WithParamInterface<const char*> {};

TEST_P(DBBackgroundCrashTest, AcknowledgedWritesSurvive) {
    Options o = BgOptions();
    o.compaction.level0_file_num_compaction_trigger = 2;
    const std::string point = GetParam();
    auto count = std::make_shared<std::atomic<int>>(0);
    o.fault_injection_hook = [point, count](std::string_view p) {
        if (p == point && count->fetch_add(1) == 2) throw SimulatedCrash();
    };
    Open(o);
    std::map<std::string, std::string> acked;
    std::mt19937 rng(7);
    try {
        for (int i = 0; i < 20000; ++i) {
            const std::string key = "key" + std::to_string(rng() % 3000);
            db_->Put({}, key, Value(i));
            acked[key] = Value(i);
        }
    } catch (const DbWriteError&) {
        // the "process" died in the background
    }
    ASSERT_GE(count->load(), 3) << "crash point never reached";
    Close();
    Options plain = BgOptions();
    Open(plain);
    for (const auto& [k, v] : acked) ASSERT_EQ(Get(k), v) << k;
    db_->WaitForBackgroundWork();
    for (const auto& [k, v] : acked) ASSERT_EQ(Get(k), v) << k;
}

INSTANTIATE_TEST_SUITE_P(Points, DBBackgroundCrashTest,
                         ::testing::Values("flush:after_table_written", "manifest:write", "flush:before_log_delete",
                                           "compaction:after_tables_written", "compaction:before_delete_inputs"));

// ---------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------

TEST_F(DBBackgroundTest, CloseWhileBackgroundWorkIsPendingIsClean) {
    Options build = BgOptions();
    build.use_background_thread = false;
    build.disable_auto_compactions = true;
    build.write_buffer_size = 64 * 1024;  // a few dozen L0 tables
    Open(build);
    std::mt19937 rng(8);
    std::map<std::string, std::string> model;
    for (int i = 0; i < 30000; ++i) {
        const std::string key = "key" + std::to_string(rng() % 8000);
        db_->Put({}, key, Value(i));
        model[key] = Value(i);
    }
    ASSERT_GT(db_->NumFilesAtLevel(0), 10u);
    // Reopen with background compaction: lots of work is scheduled at once,
    // and the DB is closed right away (compaction is aborted midway).
    for (int round = 0; round < 3; ++round) {
        Close();
        Open(BgOptions());
    }
    Close();
    Options check = BgOptions();
    Open(check);
    db_->WaitForBackgroundWork();
    for (const auto& [k, v] : model) ASSERT_EQ(Get(k), v) << k;
    Close();
    Open(check);  // Open() deletes orphans of the last aborted compaction
    db_->WaitForBackgroundWork();
    const auto live = db_->TableFileNumbers();
    std::set<uint64_t> after;
    for (const auto& e : fs::directory_iterator(dir())) {
        const auto name = e.path().filename().string();
        EXPECT_FALSE(name.ends_with(".tmp")) << name;
        if (name.ends_with(".sst")) after.insert(std::stoull(name));
    }
    EXPECT_EQ(after, std::set<uint64_t>(live.begin(), live.end()));
}

// ---------------------------------------------------------------------------
// Many threads
// ---------------------------------------------------------------------------

TEST_F(DBBackgroundTest, ConcurrentWritersReadersAndIterators) {
    Options o = BgOptions();
    Open(o);
    for (int i = 0; i < 200; ++i) db_->Put({}, "stable" + std::to_string(1000 + i), "s");

    constexpr int kWriters = 4;
    std::vector<std::map<std::string, std::string>> models(kWriters);
    std::atomic<bool> done{false};
    std::atomic<int> bad{0};

    std::vector<std::thread> threads;
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            std::mt19937 rng(static_cast<unsigned>(100 + w));
            auto& model = models[static_cast<size_t>(w)];
            for (int i = 0; i < 6000; ++i) {
                const std::string key = "w" + std::to_string(w) + "-" + std::to_string(rng() % 1500);
                if (rng() % 5 == 0) {
                    db_->Delete({}, key);
                    model.erase(key);
                } else {
                    const std::string v = std::to_string(i) + std::string(rng() % 80, 'v');
                    db_->Put({}, key, v);
                    model[key] = v;
                }
            }
        });
    }
    std::vector<std::thread> readers;
    readers.emplace_back([&] {
        std::mt19937 rng(1);
        while (!done.load()) {
            if (db_->Get({}, "stable" + std::to_string(1000 + rng() % 200)) != "s") bad.fetch_add(1);
        }
    });
    readers.emplace_back([&] {
        while (!done.load()) {
            auto it = db_->NewIterator({});
            std::string prev;
            int stable = 0;
            for (it->SeekToFirst(); it->Valid(); it->Next()) {
                const std::string k(it->key());
                if (!prev.empty() && k <= prev) bad.fetch_add(1);
                if (k.starts_with("stable")) ++stable;
                prev = k;
            }
            if (stable != 200) bad.fetch_add(1);
        }
    });
    readers.emplace_back([&] {
        // Snapshots taken while writing must stay frozen.
        while (!done.load()) {
            auto snap = db_->GetSnapshot();
            ReadOptions ro;
            ro.snapshot = snap->sequence();
            ro.lower_bound = "w0-";
            ro.upper_bound = "w0.";
            auto a = db_->NewIterator(ro);
            std::vector<std::pair<std::string, std::string>> first;
            for (a->SeekToFirst(); a->Valid(); a->Next()) first.emplace_back(a->key(), a->value());
            std::this_thread::sleep_for(2ms);
            auto b = db_->NewIterator(ro);
            size_t n = 0;
            for (b->SeekToFirst(); b->Valid(); b->Next(), ++n) {
                if (n >= first.size() || first[n].first != b->key() || first[n].second != b->value()) {
                    bad.fetch_add(1);
                    break;
                }
            }
            if (n != first.size()) bad.fetch_add(1);
        }
    });
    for (auto& t : threads) t.join();
    done = true;
    for (auto& t : readers) t.join();
    EXPECT_EQ(bad.load(), 0);

    db_->WaitForBackgroundWork();
    auto check = [&] {
        for (int w = 0; w < kWriters; ++w) {
            for (int k = 0; k < 1500; ++k) {
                const std::string key = "w" + std::to_string(w) + "-" + std::to_string(k);
                const auto& model = models[static_cast<size_t>(w)];
                auto it = model.find(key);
                ASSERT_EQ(Get(key), it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << key;
            }
        }
    };
    check();
    EXPECT_GT(db_->GetCompactionStats().compactions, 0u);
    Close();
    Open(o);
    check();
}

TEST_F(DBBackgroundTest, SynchronousModeHasNoBackgroundThread) {
    Options o = BgOptions();
    o.use_background_thread = false;
    o.compaction.level0_file_num_compaction_trigger = 2;
    Open(o);
    for (int i = 0; i < 2000; ++i) db_->Put({}, "key" + std::to_string(i), Value(i));
    // Everything already happened inside Put().
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_LT(db_->NumFilesAtLevel(0), 2u);
    db_->WaitForBackgroundWork();  // no-op
    const WriteStallStats stalls = db_->GetWriteStallStats();
    EXPECT_EQ(stalls.stops + stalls.slowdowns + stalls.background_errors, 0u);
}
