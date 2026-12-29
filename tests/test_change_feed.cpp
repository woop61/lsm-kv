// DB::GetUpdatesSince (the WAL change feed) and Options::wal_ttl_seconds.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/transaction_db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <thread>

namespace fs = std::filesystem;

namespace {

struct Clock {
    std::atomic<uint64_t> now{1000};
};

Options FeedOptions(Clock* clock, uint64_t ttl) {
    Options o;
    o.write_buffer_size = 64 << 10;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.wal_ttl_seconds = ttl;
    o.now_seconds = [clock] { return clock->now.load(); };
    return o;
}

// Every update since `since`, read in pages of `page`.
std::vector<WalUpdate> ReadAll(const DB& db, SequenceNumber since, size_t page = 7) {
    std::vector<WalUpdate> all;
    for (;;) {
        auto got = db.GetUpdatesSince(since, page);
        if (got.empty()) return all;
        for (auto& u : got) {
            if (!all.empty()) EXPECT_GT(u.sequence, all.back().sequence);
            all.push_back(std::move(u));
        }
        since = all.back().sequence + 1;
    }
}

size_t FilesIn(const fs::path& dir) {
    std::error_code ec;
    if (!fs::is_directory(dir, ec)) return 0;
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) n += e.path().extension() == ".log";
    return n;
}

}  // namespace

TEST(ChangeFeedTest, ReturnsEveryKindOfUpdateInOrder) {
    ScopedTempDir dir;
    Clock clock;
    auto db = DB::Open(FeedOptions(&clock, 0), dir.path() / "db");
    ColumnFamilyHandle* other = db->CreateColumnFamily("other", {});
    db->Put({}, "a", "1");                                    // 1
    WriteBatch b;
    b.Put("b", "2");                                          // 2
    b.Delete("a");                                            // 3
    b.Merge(other, "m", "x");                                 // 4
    db->Write({}, b);
    db->SingleDelete({}, "b");                                // 5
    db->DeleteRange({}, "c", "d");                            // 6
    db->PutEntity({}, "e", {{"", "d"}, {"k", "v"}});           // 7
    WriteOptions no_wal;
    no_wal.disable_wal = true;
    db->Put(no_wal, "skipped", "x");                          // 8: never in the WAL
    db->Put({}, "z", "9");                                    // 9

    const auto all = ReadAll(*db, 0);
    ASSERT_EQ(all.size(), 8u);
    EXPECT_EQ(all[0], (WalUpdate{1, 0, ValueType::kTypeValue, "a", "1"}));
    EXPECT_EQ(all[1], (WalUpdate{2, 0, ValueType::kTypeValue, "b", "2"}));
    EXPECT_EQ(all[2], (WalUpdate{3, 0, ValueType::kTypeDeletion, "a", ""}));
    EXPECT_EQ(all[3], (WalUpdate{4, other->id(), ValueType::kTypeMerge, "m", "x"}));
    EXPECT_EQ(all[4].type, ValueType::kTypeSingleDeletion);
    EXPECT_EQ(all[5], (WalUpdate{6, 0, ValueType::kTypeRangeDeletion, "c", "d"}));
    EXPECT_EQ(all[6].type, ValueType::kTypeWideColumnEntity);
    EXPECT_EQ(DecodeWideColumns(all[6].value), (WideColumns{{"", "d"}, {"k", "v"}}));
    EXPECT_EQ(all[7].sequence, 9u);

    EXPECT_EQ(db->GetUpdatesSince(5, 2).size(), 2u);
    EXPECT_EQ(db->GetUpdatesSince(5, 2)[0].sequence, 5u);
    EXPECT_TRUE(db->GetUpdatesSince(10).empty());
    EXPECT_TRUE(db->GetUpdatesSince(3, 0).empty());
}

TEST(ChangeFeedTest, FlushedWalsGoUnlessArchivedAndTheTtlPurgesThem) {
    ScopedTempDir dir;
    Clock clock;
    {
        auto db = DB::Open(FeedOptions(&clock, 0), dir.path() / "plain");
        for (int i = 0; i < 100; ++i) db->Put({}, "k" + std::to_string(i), "v");
        db->Flush();
        db->Put({}, "after", "v");
        EXPECT_THROW((void)db->GetUpdatesSince(1), WalUpdatesUnavailable);
        const auto rest = db->GetUpdatesSince(101);
        ASSERT_EQ(rest.size(), 1u);
        EXPECT_EQ(rest[0].key, "after");
    }

    const fs::path path = dir.path() / "archived";
    {
        auto db = DB::Open(FeedOptions(&clock, 3600), path);
        for (int i = 0; i < 3000; ++i) db->Put({}, "k" + std::to_string(i), std::string(50, 'v'));  // several flushes
        db->Flush();
        EXPECT_GT(FilesIn(path / "archive"), 1u);
        const auto all = ReadAll(*db, 1, 1000);
        ASSERT_EQ(all.size(), 3000u);
        EXPECT_EQ(all.front().sequence, 1u);
        EXPECT_EQ(all.back().key, "k2999");
    }
    {
        clock.now += 100;
        auto db = DB::Open(FeedOptions(&clock, 3600), path);  // archived files keep, their time restarts
        EXPECT_EQ(ReadAll(*db, 1, 1000).size(), 3000u);
        clock.now += 3600;
        db->Put({}, "x", "y");
        db->Flush();  // archives one more and purges the expired ones
        EXPECT_EQ(FilesIn(path / "archive"), 1u);
        EXPECT_THROW((void)db->GetUpdatesSince(1), WalUpdatesUnavailable);
    }
    {
        auto db = DB::Open(FeedOptions(&clock, 0), path);  // TTL off: the archive goes
        EXPECT_EQ(FilesIn(path / "archive"), 0u);
    }
    DB::Destroy(path);
    EXPECT_FALSE(fs::exists(path));
}

TEST(ChangeFeedTest, TwoPhaseCommitShowsAtCommitOnly) {
    ScopedTempDir dir;
    Clock clock;
    auto tdb = TransactionDB::Open(FeedOptions(&clock, 0), {}, dir.path() / "db");
    tdb->Put({}, nullptr, "a", "1");
    auto txn = tdb->BeginTransaction();
    txn->Put("p", "prepared");
    txn->SetName("t");
    txn->Prepare();
    tdb->Put({}, nullptr, "b", "2");
    DB& db = *tdb->GetBaseDB();
    auto before = ReadAll(db, 0);
    ASSERT_EQ(before.size(), 2u);
    EXPECT_EQ(before[1].key, "b");
    txn->Commit();
    auto after = ReadAll(db, before.back().sequence + 1);
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0].key, "p");
}

TEST(ChangeFeedTest, TailingWhileWritingSeesEveryUpdateOnce) {
    ScopedTempDir dir;
    Clock clock;
    Options o = FeedOptions(&clock, 3600);
    o.use_background_thread = true;
    auto db = DB::Open(o, dir.path() / "db");
    constexpr int kWrites = 20000;
    std::thread writer([&] {
        for (int i = 0; i < kWrites; ++i) db->Put({}, "k" + std::to_string(i), std::string(30, 'v'));
    });
    std::vector<std::string> seen;
    SequenceNumber since = 1;
    while (static_cast<int>(seen.size()) < kWrites) {
        auto got = db->GetUpdatesSince(since, 500);
        for (auto& u : got) {
            ASSERT_EQ(u.sequence, since) << "a gap or a repeat";
            ++since;
            seen.push_back(std::move(u.key));
        }
        if (got.empty()) std::this_thread::yield();
    }
    writer.join();
    for (int i = 0; i < kWrites; ++i) ASSERT_EQ(seen[static_cast<size_t>(i)], "k" + std::to_string(i));
}
