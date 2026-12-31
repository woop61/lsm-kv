// WriteBufferManager: one memtable budget across column families and
// databases.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/write_buffer_manager.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <thread>

namespace {

Options BigMemtables() {
    Options o;
    o.write_buffer_size = 64 << 20;  // never full on its own
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

int L0Files(DB& db, ColumnFamilyHandle* cf = nullptr) {
    return std::stoi(*db.GetProperty(cf, "kv.num-files-at-level0"));
}

std::string Value(int i) { return std::string(200, static_cast<char>('a' + i % 26)); }

}  // namespace

TEST(WriteBufferManagerTest, BudgetFreezesTheLargestColumnFamily) {
    ScopedTempDir dir;
    Options o = BigMemtables();
    o.db_write_buffer_size = 256 << 10;
    auto db = DB::Open(o, dir.path() / "db");
    ColumnFamilyOptions big;
    big.write_buffer_size = 64 << 20;
    ColumnFamilyHandle* heavy = db->CreateColumnFamily("heavy", big);
    ColumnFamilyHandle* light = db->CreateColumnFamily("light", big);
    for (int i = 0; i < 4000; ++i) {
        db->Put({}, heavy, "h" + std::to_string(i), Value(i));
        if (i % 20 == 0) db->Put({}, light, "l" + std::to_string(i), Value(i));
    }
    EXPECT_GT(L0Files(*db, heavy), 0) << "the heavy column family is the one frozen";
    EXPECT_EQ(L0Files(*db, light), 0);
    EXPECT_EQ(L0Files(*db), 0);
    for (int i = 0; i < 4000; ++i) ASSERT_EQ(db->Get({}, heavy, "h" + std::to_string(i)), Value(i));

    // The memtables stay within the budget (plus one write).
    const size_t usage = std::stoull(*db->GetProperty("kv.cur-size-all-mem-tables"));
    EXPECT_LE(usage, size_t{256 << 10} + 4096);

    // Without a budget nothing would have been flushed.
    ScopedTempDir dir2;
    auto unbounded = DB::Open(BigMemtables(), dir2.path() / "db");
    for (int i = 0; i < 4000; ++i) unbounded->Put({}, "h" + std::to_string(i), Value(i));
    EXPECT_EQ(L0Files(*unbounded), 0);
}

TEST(WriteBufferManagerTest, SharedBetweenDatabases) {
    auto wbm = std::make_shared<WriteBufferManager>(256 << 10);
    ScopedTempDir dir;
    Options o = BigMemtables();
    o.write_buffer_manager = wbm;
    auto a = DB::Open(o, dir.path() / "a");
    auto b = DB::Open(o, dir.path() / "b");

    // A fills most of the budget without reaching it...
    for (int i = 0; i < 700; ++i) a->Put({}, "a" + std::to_string(i), Value(i));
    EXPECT_EQ(L0Files(*a), 0);
    const size_t a_usage = wbm->memory_usage();
    EXPECT_GT(a_usage, size_t{128 << 10});
    // ...so B's writes push the total over: B freezes its own memtable
    // (the writer's database pays, as nothing can freeze another's).
    for (int i = 0; i < 700 && L0Files(*b) == 0; ++i) b->Put({}, "b" + std::to_string(i), Value(i));
    EXPECT_GT(L0Files(*b), 0);
    EXPECT_GE(wbm->flushes_triggered(), 1u);
    EXPECT_LE(wbm->memory_usage(), size_t{256 << 10} + 4096);

    // Closing a database gives its share back.
    const size_t before = wbm->memory_usage();
    a.reset();
    EXPECT_LT(wbm->memory_usage(), before);
    EXPECT_LE(wbm->memory_usage(), before - a_usage + 4096);
    b.reset();
    EXPECT_EQ(wbm->memory_usage(), 0u);
}

TEST(WriteBufferManagerTest, StallingKeepsConcurrentWritersWithinBudget) {
    auto wbm = std::make_shared<WriteBufferManager>(512 << 10, /*allow_stall=*/true);
    ScopedTempDir dir;
    Options o = BigMemtables();
    o.use_background_thread = true;
    o.max_immutable_memtables = 8;
    o.write_buffer_manager = wbm;
    auto a = DB::Open(o, dir.path() / "a");
    auto b = DB::Open(o, dir.path() / "b");

    std::atomic<bool> done{false};
    std::atomic<size_t> peak{0};
    std::thread watcher([&] {
        while (!done) {
            const size_t u = wbm->memory_usage();
            size_t p = peak.load();
            while (u > p && !peak.compare_exchange_weak(p, u)) {}
            std::this_thread::yield();
        }
    });
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            DB& db = t % 2 == 0 ? *a : *b;
            for (int i = 0; i < 3000; ++i) db.Put({}, std::to_string(t) + "-" + std::to_string(i), Value(i));
        });
    }
    for (auto& w : writers) w.join();
    done = true;
    watcher.join();

    for (int t = 0; t < 4; ++t) {
        DB& db = t % 2 == 0 ? *a : *b;
        for (int i = 0; i < 3000; i += 97) ASSERT_EQ(db.Get({}, std::to_string(t) + "-" + std::to_string(i)), Value(i));
    }
    // Writers freeze at 7/8 and wait at the budget, so frozen memtables
    // can't pile up far beyond it (two writers per database may each add
    // one write after the check).
    EXPECT_LE(peak.load(), size_t{512 << 10} + (64 << 10));
    EXPECT_GE(wbm->flushes_triggered(), 2u);
}

TEST(WriteBufferManagerTest, RejectsAnEmptyBudget) {
    EXPECT_THROW(WriteBufferManager(0), std::invalid_argument);
}
