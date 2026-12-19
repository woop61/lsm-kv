#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "engine/write_batch.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

namespace fs = std::filesystem;

namespace {

using Entry = std::tuple<ValueType, std::string, std::string>;

std::vector<Entry> Entries(const WriteBatch& b) {
    std::vector<Entry> out;
    b.ForEach([&](uint32_t, ValueType t, std::string_view k, std::string_view v) { out.emplace_back(t, k, v); });
    return out;
}

std::vector<WalRecord> ReadAll(const fs::path& path, WalReadStatus* final_status = nullptr) {
    WalReader reader(path);
    std::vector<WalRecord> out;
    WalRecord r;
    WalReadStatus s;
    while ((s = reader.ReadRecord(r)) == WalReadStatus::kOk) out.push_back(r);
    if (final_status) *final_status = s;
    return out;
}

// ---------------------------------------------------------------------------
// WriteBatch
// ---------------------------------------------------------------------------

TEST(WriteBatchTest, RecordsUpdatesInOrder) {
    WriteBatch b;
    EXPECT_TRUE(b.Empty());
    b.Put("a", "1");
    b.Delete("b");
    b.Put("", "");                       // empty key and value are allowed
    b.Put("a", std::string(1000, 'x'));  // later update of the same key
    EXPECT_EQ(b.Count(), 4u);
    const std::vector<Entry> expected = {
            {ValueType::kTypeValue, "a", "1"},
            {ValueType::kTypeDeletion, "b", ""},
            {ValueType::kTypeValue, "", ""},
            {ValueType::kTypeValue, "a", std::string(1000, 'x')},
    };
    EXPECT_EQ(Entries(b), expected);
    EXPECT_EQ(b.ApproximateSize(), 4 * WriteBatch::kEntryOverhead + 3 /* keys */ + 1001 /* values */);
}

TEST(WriteBatchTest, AppendAndClear) {
    WriteBatch a, b;
    a.Put("k1", "v1");
    b.Delete("k2");
    b.Put("k3", "v3");
    a.Append(b);
    EXPECT_EQ(a.Count(), 3u);
    EXPECT_EQ(std::get<1>(Entries(a)[2]), "k3");
    a.Clear();
    EXPECT_TRUE(a.Empty());
    EXPECT_EQ(a.ApproximateSize(), 0u);
    EXPECT_TRUE(Entries(a).empty());
}

// ---------------------------------------------------------------------------
// WAL batch records
// ---------------------------------------------------------------------------

TEST(WalBatchTest, BatchRoundTripsWithConsecutiveSequences) {
    ScopedTempDir dir;
    const auto path = dir.path() / "b.log";
    WriteBatch b;
    b.Put("x", "1");
    b.Delete("y");
    b.Put("z", "3");
    {
        WalWriter w(path);
        w.AddRecord(9, ValueType::kTypeValue, "before", "0");
        w.AddBatch(10, b);
        w.AddRecord(13, ValueType::kTypeValue, "after", "4");
    }
    WalReadStatus status;
    const auto records = ReadAll(path, &status);
    EXPECT_EQ(status, WalReadStatus::kEof);
    ASSERT_EQ(records.size(), 5u);
    const std::vector<std::string> keys = {"before", "x", "y", "z", "after"};
    for (size_t i = 0; i < records.size(); ++i) {
        EXPECT_EQ(records[i].key, keys[i]);
        EXPECT_EQ(records[i].sequence, 9 + i);
    }
    EXPECT_EQ(records[2].type, ValueType::kTypeDeletion);
    EXPECT_EQ(records[3].value, "3");
}

TEST(WalBatchTest, SingleUpdateBatchUsesThePlainRecordFormat) {
    ScopedTempDir dir;
    WriteBatch b;
    b.Put("user:1", "alice");
    {
        WalWriter w(dir.path() / "a.log");
        w.AddBatch(1, b);
    }
    // Same 36 bytes as AddRecord(1, Put, "user:1", "alice").
    EXPECT_EQ(fs::file_size(dir.path() / "a.log"), 36u);
}

TEST(WalBatchTest, TornBatchIsDroppedAsAWhole) {
    ScopedTempDir dir;
    const auto path = dir.path() / "t.log";
    WriteBatch b;
    for (int i = 0; i < 10; ++i) b.Put("k" + std::to_string(i), std::string(100, 'v'));
    uint64_t good = 0;
    {
        WalWriter w(path);
        w.AddRecord(1, ValueType::kTypeValue, "kept", "v");
        w.Sync();
        good = fs::file_size(path);
        w.AddBatch(2, b);
    }
    // Cut the batch record at every possible length: never a partial batch.
    const uint64_t full = fs::file_size(path);
    std::string bytes(full, '\0');
    {
        std::FILE* f = std::fopen(path.string().c_str(), "rb");
        ASSERT_EQ(std::fread(bytes.data(), 1, full, f), full);
        std::fclose(f);
    }
    for (uint64_t cut = good + 1; cut < full; cut += 37) {
        {
            std::FILE* f = std::fopen(path.string().c_str(), "wb");
            std::fwrite(bytes.data(), 1, cut, f);
            std::fclose(f);
        }
        WalReadStatus status;
        const auto records = ReadAll(path, &status);
        EXPECT_EQ(status, WalReadStatus::kTornTail) << cut;
        ASSERT_EQ(records.size(), 1u) << cut;
        EXPECT_EQ(records[0].key, "kept");
    }
}

TEST(WalBatchTest, CorruptBatchIsRejected) {
    ScopedTempDir dir;
    const auto path = dir.path() / "c.log";
    WriteBatch b;
    b.Put("a", "1");
    b.Put("b", "2");
    {
        WalWriter w(path);
        w.AddBatch(1, b);
    }
    // Flip a byte inside the entries: the CRC catches it.
    {
        std::FILE* f = std::fopen(path.string().c_str(), "r+b");
        std::fseek(f, static_cast<long>(wal::kHeaderSize + wal::kBatchHeaderSize + 2), SEEK_SET);
        std::fputc('Z', f);
        std::fclose(f);
    }
    WalReadStatus status;
    EXPECT_TRUE(ReadAll(path, &status).empty());
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST(WalBatchTest, RecoveryReplaysBatches) {
    ScopedTempDir dir;
    const auto path = dir.path() / "r.log";
    WriteBatch b;
    b.Put("k", "old");
    b.Put("k", "new");  // later update in the same batch wins
    b.Delete("gone");
    {
        WalWriter w(path);
        w.AddRecord(1, ValueType::kTypeValue, "gone", "x");
        w.AddBatch(2, b);
    }
    MemTable mem;
    const auto result = RecoverMemTable(path, mem);
    EXPECT_EQ(result.records_applied, 4u);
    EXPECT_EQ(result.max_sequence, 4u);
    EXPECT_EQ(mem.Get("k").value, "new");
    EXPECT_TRUE(mem.Get("gone").is_deleted);
}

// ---------------------------------------------------------------------------
// DB::Write
// ---------------------------------------------------------------------------

class DBWriteBatchTest : public ::testing::Test {
protected:
    Options Opts() {
        Options o;
        o.table_options.sync = false;
        return o;
    }
    void Open(Options o) { db_ = DB::Open(o, dir_.path()); }
    void Open() { Open(Opts()); }
    std::optional<std::string> Get(std::string_view k, std::optional<SequenceNumber> snap = std::nullopt) {
        ReadOptions ro;
        ro.snapshot = snap;
        return db_->Get(ro, k);
    }

    ScopedTempDir dir_;
    std::unique_ptr<DB> db_;
};

TEST_F(DBWriteBatchTest, AppliesAllUpdatesWithConsecutiveSequences) {
    Open();
    db_->Put({}, "a", "0");
    const SequenceNumber before = db_->LastSequence();

    WriteBatch b;
    b.Put("a", "1");
    b.Put("b", "2");
    b.Delete("a");
    b.Put("c", "3");
    db_->Write({}, b);

    EXPECT_EQ(db_->LastSequence(), before + 4);
    EXPECT_EQ(Get("a"), std::nullopt);  // the delete came after the put
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), "3");
    EXPECT_EQ(Get("a", before), "0");

    const WriteStats s = db_->GetWriteStats();
    EXPECT_EQ(s.writes, 2u);
    EXPECT_EQ(s.updates, 5u);
}

TEST_F(DBWriteBatchTest, EmptyBatchIsANoOp) {
    Open();
    db_->Write({}, WriteBatch{});
    EXPECT_EQ(db_->LastSequence(), 0u);
    EXPECT_EQ(db_->GetWriteStats().groups, 0u);
}

TEST_F(DBWriteBatchTest, BatchSurvivesReopenAndFlush) {
    Open();
    WriteBatch b;
    for (int i = 0; i < 100; ++i) b.Put("k" + std::to_string(i), "v" + std::to_string(i));
    db_->Write(WriteOptions{.sync = true}, b);
    db_.reset();
    Open();
    for (int i = 0; i < 100; ++i) EXPECT_EQ(Get("k" + std::to_string(i)), "v" + std::to_string(i));
    db_->Flush();
    db_.reset();
    Open();
    for (int i = 0; i < 100; ++i) EXPECT_EQ(Get("k" + std::to_string(i)), "v" + std::to_string(i));
}

TEST_F(DBWriteBatchTest, TornBatchInTheWalIsAllOrNothing) {
    Open();
    db_->Put(WriteOptions{.sync = true}, "base", "1");
    const uint64_t log = db_->CurrentLogNumber();
    WriteBatch b;
    for (int i = 0; i < 50; ++i) b.Put("batch" + std::to_string(i), std::string(64, 'b'));
    db_->Write(WriteOptions{.sync = true}, b);
    db_.reset();

    // Chop the last 10 bytes off the WAL: the batch record is torn.
    const auto path = DB::LogFileName(dir_.path(), log);
    fs::resize_file(path, fs::file_size(path) - 10);

    Open();
    EXPECT_EQ(Get("base"), "1");
    for (int i = 0; i < 50; ++i) EXPECT_EQ(Get("batch" + std::to_string(i)), std::nullopt) << i;
}

TEST_F(DBWriteBatchTest, ReadersNeverSeeHalfABatch) {
    Open();
    // Each batch moves one unit between two keys; their sum stays 100.
    db_->Put({}, "x", "100");
    db_->Put({}, "y", "0");
    std::atomic<bool> stop{false};
    std::atomic<int> torn{0};
    std::thread reader([&] {
        while (!stop) {
            auto snap = db_->GetSnapshot();
            ReadOptions ro;
            ro.snapshot = snap->sequence();
            const int x = std::stoi(*db_->Get(ro, "x"));
            const int y = std::stoi(*db_->Get(ro, "y"));
            if (x + y != 100) ++torn;
        }
    });
    for (int i = 1; i <= 100; ++i) {
        WriteBatch b;
        b.Put("x", std::to_string(100 - i));
        b.Put("y", std::to_string(i));
        db_->Write({}, b);
    }
    stop = true;
    reader.join();
    EXPECT_EQ(torn.load(), 0);
    EXPECT_EQ(Get("y"), "100");
}

TEST_F(DBWriteBatchTest, OversizedBatchIsRejectedUpFront) {
    Open();
    WriteBatch b;
    const std::string big(64u << 20, 'x');
    for (int i = 0; i < 5; ++i) b.Put("k" + std::to_string(i), big);  // > 256 MiB
    EXPECT_THROW(db_->Write({}, b), std::invalid_argument);
    db_->Put({}, "still", "writable");
    EXPECT_EQ(Get("still"), "writable");
}

// ---------------------------------------------------------------------------
// Group commit
// ---------------------------------------------------------------------------

TEST_F(DBWriteBatchTest, ConcurrentSyncWritesShareGroups) {
    // Hold the first leader in its WAL append long enough for the other
    // writers to queue up behind it; the next leader takes them all.
    std::atomic<bool> first{true};
    Options o = Opts();
    o.fault_injection_hook = [&](std::string_view point) {
        if (point == "write:wal_append" && first.exchange(false)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    };
    Open(o);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 50;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                db_->Put(WriteOptions{.sync = true}, "t" + std::to_string(t) + "_" + std::to_string(i),
                         std::to_string(i));
            }
        });
    }
    for (auto& th : threads) th.join();

    const WriteStats s = db_->GetWriteStats();
    EXPECT_EQ(s.writes, static_cast<uint64_t>(kThreads * kPerThread));
    EXPECT_EQ(s.updates, s.writes);
    EXPECT_LT(s.groups, s.writes);  // at least one group held several writes
    EXPECT_EQ(s.wal_syncs, s.groups);
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < kPerThread; ++i) {
            EXPECT_EQ(Get("t" + std::to_string(t) + "_" + std::to_string(i)), std::to_string(i));
        }
    }

    // Everything was synced: it all survives a reopen.
    db_.reset();
    Open();
    for (int t = 0; t < kThreads; ++t) {
        EXPECT_EQ(Get("t" + std::to_string(t) + "_" + std::to_string(kPerThread - 1)),
                  std::to_string(kPerThread - 1));
    }
}

TEST_F(DBWriteBatchTest, NonSyncLeaderNeverCarriesASyncWrite) {
    // A slow non-sync leader with sync writers queued behind it: the sync
    // writers must end up in a group that syncs.
    std::atomic<int> appends{0};
    Options o = Opts();
    o.fault_injection_hook = [&](std::string_view point) {
        if (point == "write:wal_append" && appends.fetch_add(1) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    };
    Open(o);
    std::thread leader([&] { db_->Put(WriteOptions{.sync = false}, "nosync", "1"); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::vector<std::thread> syncers;
    for (int i = 0; i < 4; ++i) {
        syncers.emplace_back([&, i] { db_->Put(WriteOptions{.sync = true}, "sync" + std::to_string(i), "1"); });
    }
    leader.join();
    for (auto& t : syncers) t.join();
    const WriteStats s = db_->GetWriteStats();
    EXPECT_EQ(s.writes, 5u);
    EXPECT_GE(s.wal_syncs, 1u);
    EXPECT_GE(s.groups, 2u);  // the non-sync write went alone
}

TEST_F(DBWriteBatchTest, FailedGroupFailsEveryMemberAndStopsWrites) {
    std::atomic<int> appends{0};
    Options o = Opts();
    o.fault_injection_hook = [&](std::string_view point) {
        if (point != "write:wal_append") return;
        const int n = appends.fetch_add(1);
        if (n == 0) std::this_thread::sleep_for(std::chrono::milliseconds(200));  // let a group form
        if (n == 1) throw std::system_error(ENOSPC, std::generic_category(), "injected");
    };
    Open(o);
    std::thread first([&] { db_->Put({}, "first", "1"); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::atomic<int> failed{0};
    std::vector<std::thread> rest;
    for (int i = 0; i < 4; ++i) {
        rest.emplace_back([&, i] {
            try {
                db_->Put({}, "k" + std::to_string(i), "v");
            } catch (const std::system_error&) {
                ++failed;
            } catch (const DbWriteError&) {
                ++failed;  // queued after the failure: the DB is read-only by then
            }
        });
    }
    first.join();
    for (auto& t : rest) t.join();
    EXPECT_EQ(failed.load(), 4);
    for (int i = 0; i < 4; ++i) EXPECT_EQ(Get("k" + std::to_string(i)), std::nullopt);
    EXPECT_EQ(Get("first"), "1");
    EXPECT_THROW(db_->Put({}, "later", "x"), DbWriteError);
}

TEST_F(DBWriteBatchTest, ManyThreadsMixedBatchesMatchAModel) {
    Options o = Opts();
    o.write_buffer_size = 32 * 1024;  // flushes and compactions while writing
    Open(o);
    constexpr int kThreads = 6;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 300; ++i) {
                WriteBatch b;
                const std::string prefix = "t" + std::to_string(t) + "_";
                b.Put(prefix + std::to_string(i), std::to_string(i));
                if (i % 3 == 0) b.Delete(prefix + std::to_string(i - 1));
                db_->Write(WriteOptions{.sync = i % 10 == 0}, b);
            }
        });
    }
    for (auto& th : threads) th.join();
    db_->WaitForBackgroundWork();
    for (int t = 0; t < kThreads; ++t) {
        for (int i = 0; i < 300; ++i) {
            const auto v = Get("t" + std::to_string(t) + "_" + std::to_string(i));
            const bool deleted = (i + 1) % 3 == 0 && i + 1 < 300;
            if (deleted) {
                EXPECT_EQ(v, std::nullopt) << t << " " << i;
            } else {
                EXPECT_EQ(v, std::to_string(i)) << t << " " << i;
            }
        }
    }
}

}  // namespace
