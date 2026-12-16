// WriteOptions::disable_wal and DB::SetOptions.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <thread>

using namespace std::chrono_literals;

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.sync = false;
    return o;
}

std::string Value(int i) { return std::to_string(i) + std::string(100, 'v'); }

class RuntimeOptionsTest : public ::testing::Test {
protected:
    ScopedTempDir tmp_;
};

}  // namespace

TEST_F(RuntimeOptionsTest, WritesWithoutTheWalAreLostOnCrashUnlessFlushed) {
    WriteOptions no_wal;
    no_wal.disable_wal = true;
    Options o = SmallOptions();
    o.write_buffer_size = 1 << 20;  // nothing flushes on its own
    {
        auto db = DB::Open(o, tmp_.path());
        db->Put({}, "logged", "1");
        db->Put(no_wal, "unlogged", "1");
        WriteBatch b;
        b.Put("batch-unlogged", "1");
        db->Write(no_wal, b);
        EXPECT_EQ(db->Get({}, "unlogged"), "1");  // readable right away
        EXPECT_EQ(db->GetWriteStats().groups, 1u);  // one WAL record only
        // Simulate a crash: copy the files as they are, without the clean
        // shutdown (the copy has the WAL but no flushed tables).
        std::filesystem::copy(tmp_.path(), tmp_.path().string() + "-crash");
    }
    {
        auto db = DB::Open(o, tmp_.path().string() + "-crash");
        EXPECT_EQ(db->Get({}, "logged"), "1");
        EXPECT_EQ(db->Get({}, "unlogged"), std::nullopt);
        EXPECT_EQ(db->Get({}, "batch-unlogged"), std::nullopt);
    }
    std::filesystem::remove_all(tmp_.path().string() + "-crash");
    {
        // Flushed, they are as durable as any other write.
        auto db = DB::Open(o, tmp_.path());
        db->Put(no_wal, "unlogged2", "2");
        db->Flush();
        std::filesystem::copy(tmp_.path(), tmp_.path().string() + "-crash2");
    }
    auto db = DB::Open(o, tmp_.path().string() + "-crash2");
    EXPECT_EQ(db->Get({}, "unlogged2"), "2");
    db.reset();
    std::filesystem::remove_all(tmp_.path().string() + "-crash2");
}

TEST_F(RuntimeOptionsTest, MixedWalAndNoWalWritersFromManyThreads) {
    auto db = DB::Open(SmallOptions(), tmp_.path());
    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&, t] {
            WriteOptions wo;
            wo.disable_wal = t % 2 == 0;
            for (int i = 0; i < 500; ++i) db->Put(wo, "t" + std::to_string(t) + "-" + std::to_string(i), Value(i));
        });
    }
    for (auto& th : threads) th.join();
    for (int t = 0; t < 6; ++t) {
        for (int i = 0; i < 500; ++i) {
            ASSERT_EQ(db->Get({}, "t" + std::to_string(t) + "-" + std::to_string(i)), Value(i));
        }
    }
    // Closing doesn't flush: the logged writes all come back from the WAL
    // (the unlogged ones only if a flush happened to take them along).
    db.reset();
    db = DB::Open(SmallOptions(), tmp_.path());
    EXPECT_EQ(db->Get({}, "t1-499"), Value(499));
}

TEST_F(RuntimeOptionsTest, SetOptionsValidatesAndApplies) {
    auto db = DB::Open(SmallOptions(), tmp_.path());
    MutableOptions m = db->GetMutableOptions();
    EXPECT_EQ(m.write_buffer_size, 16u * 1024);
    EXPECT_EQ(m.max_background_compactions, 2);

    MutableOptions bad = m;
    bad.write_buffer_size = 0;
    EXPECT_THROW(db->SetOptions(bad), std::invalid_argument);
    bad = m;
    bad.max_background_compactions = 0;
    EXPECT_THROW(db->SetOptions(bad), std::invalid_argument);
    bad = m;
    bad.compaction.target_file_size = 0;
    EXPECT_THROW(db->SetOptions(bad), std::invalid_argument);
    EXPECT_EQ(db->GetMutableOptions().write_buffer_size, 16u * 1024);  // unchanged

    // A bigger write buffer: fewer memtable switches.
    m.write_buffer_size = 1 << 20;
    db->SetOptions(m);
    const uint64_t log = db->CurrentLogNumber();
    for (int i = 0; i < 2000; ++i) db->Put({}, "k" + std::to_string(i), Value(i));
    EXPECT_EQ(db->CurrentLogNumber(), log);
    // Back to small: the next write switches.
    m.write_buffer_size = 4 * 1024;
    db->SetOptions(m);
    db->Put({}, "x", "y");
    EXPECT_NE(db->CurrentLogNumber(), log);
}

TEST_F(RuntimeOptionsTest, TurningAutoCompactionsBackOnCompacts) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    o.compaction.level0_file_num_compaction_trigger = 2;
    auto db = DB::Open(o, tmp_.path());
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 100; ++i) db->Put({}, "k" + std::to_string(i), Value(round));
        db->Flush();
    }
    db->WaitForBackgroundWork();
    EXPECT_GE(db->NumFilesAtLevel(0), 6u);
    MutableOptions m = db->GetMutableOptions();
    m.disable_auto_compactions = false;
    m.max_background_compactions = 4;  // also grows the thread pool
    db->SetOptions(m);
    db->WaitForBackgroundWork();
    EXPECT_LT(db->NumFilesAtLevel(0), 2u);
    for (int i = 0; i < 100; ++i) ASSERT_EQ(db->Get({}, "k" + std::to_string(i)), Value(5));
}

TEST_F(RuntimeOptionsTest, RaisingTheStopTriggerReleasesStalledWriters) {
    Options o = SmallOptions();
    o.write_buffer_size = 4 * 1024;
    o.level0_slowdown_writes_trigger = 100;
    o.level0_stop_writes_trigger = 2;
    o.compaction.level0_file_num_compaction_trigger = 100;  // never compacts L0
    o.compaction.max_bytes_for_level_base = 1ull << 40;
    auto db = DB::Open(o, tmp_.path());
    std::atomic<int> written{0};
    std::thread writer([&] {
        try {
            for (int i = 0; i < 2000; ++i) {
                db->Put({}, "k" + std::to_string(i), Value(i));
                ++written;
            }
        } catch (const DbWriteError&) {
            // "write stalled: background work made no progress": fine
            // if it happens before the trigger is raised.
        }
    });
    std::this_thread::sleep_for(200ms);
    MutableOptions m = db->GetMutableOptions();
    m.level0_stop_writes_trigger = 1000;
    m.level0_slowdown_writes_trigger = 1000;
    db->SetOptions(m);
    writer.join();
    // After the change, writes go through without a stall.
    for (int i = 0; i < 500; ++i) db->Put({}, "after" + std::to_string(i), Value(i));
    EXPECT_GE(db->NumFilesAtLevel(0), 2u);
}
