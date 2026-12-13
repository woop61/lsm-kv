#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/table_cache.hpp"
#include "support/temp_dir.hpp"
#include "table/block_cache.hpp"
#include "table/flush.hpp"

#include <atomic>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

// Writes table `number` in `dir` holding keys prefix0 .. prefix{n-1}.
void WriteTable(const fs::path& dir, uint64_t number, const std::string& prefix, int n,
                const sstable::Options& options) {
    MemTable mem;
    for (int i = 0; i < n; ++i) {
        mem.Add(static_cast<SequenceNumber>(i + 1), ValueType::kTypeValue, prefix + std::to_string(i),
                "value-" + prefix + std::to_string(i));
    }
    ASSERT_TRUE(sstable::FlushMemTable(mem, dir, number, options).has_value());
}

// Open descriptors of this process, where the platform lists them
// (/proc/self/fd on Linux, /dev/fd on macOS); nullopt elsewhere.
std::optional<size_t> OpenFdCount() {
    for (const char* dir : {"/proc/self/fd", "/dev/fd"}) {
        std::error_code ec;
        if (!fs::is_directory(dir, ec)) continue;
        size_t n = 0;
        for ([[maybe_unused]] const auto& e : fs::directory_iterator(dir)) ++n;
        return n;
    }
    return std::nullopt;
}

TEST(OpenTableCacheTest, OpensOnDemandAndEvictsLeastRecentlyUsed) {
    ScopedTempDir dir;
    sstable::Options o;
    o.sync = false;
    for (uint64_t n = 1; n <= 3; ++n) WriteTable(dir.path(), n, "t" + std::to_string(n) + "_", 10, o);

    TableCache cache(dir.path(), o, 2);
    auto t1 = cache.Get(1);
    auto t2 = cache.Get(2);
    EXPECT_EQ(cache.Stats().open_tables, 2u);
    EXPECT_EQ(cache.Get(1), t1);  // hit, and 1 becomes most recently used
    auto t3 = cache.Get(3);       // evicts 2
    EXPECT_TRUE(cache.IsOpen(1));
    EXPECT_FALSE(cache.IsOpen(2));
    EXPECT_TRUE(cache.IsOpen(3));

    const TableCacheStats s = cache.Stats();
    EXPECT_EQ(s.opens, 3u);
    EXPECT_EQ(s.hits, 1u);
    EXPECT_EQ(s.evictions, 1u);
    EXPECT_EQ(s.open_tables, 2u);
    EXPECT_EQ(s.capacity, 2u);

    // The evicted table still works for whoever holds it...
    EXPECT_TRUE(t2->Get("t2_3").found);
    // ...and is reopened on the next Get.
    auto again = cache.Get(2);
    EXPECT_NE(again, t2);
    EXPECT_EQ(again->Get("t2_3").value, "value-t2_3");
}

TEST(OpenTableCacheTest, ReopenedTableKeepsItsBlockCacheId) {
    ScopedTempDir dir;
    sstable::Options o;
    o.sync = false;
    o.block_cache = std::make_shared<sstable::BlockCache>(1 << 20);
    WriteTable(dir.path(), 1, "a", 50, o);
    WriteTable(dir.path(), 2, "b", 50, o);

    TableCache cache(dir.path(), o, 1);
    const uint64_t id = cache.Get(1)->CacheId();
    EXPECT_TRUE(cache.Get(1)->Get("a7").found);
    (void)cache.Get(2);  // evicts 1
    ASSERT_FALSE(cache.IsOpen(1));

    const auto hits_before = o.block_cache->Stats().hits;
    auto reopened = cache.Get(1);
    EXPECT_EQ(reopened->CacheId(), id);
    EXPECT_TRUE(reopened->Get("a7").found);
    EXPECT_GT(o.block_cache->Stats().hits, hits_before);  // block cached before the eviction
}

TEST(OpenTableCacheTest, EvictForgetsTheTable) {
    ScopedTempDir dir;
    sstable::Options o;
    o.sync = false;
    WriteTable(dir.path(), 1, "a", 5, o);
    TableCache cache(dir.path(), o, 4);
    auto held = cache.Get(1);
    cache.Evict(1);
    EXPECT_FALSE(cache.IsOpen(1));
    EXPECT_EQ(cache.Stats().open_tables, 0u);
    EXPECT_TRUE(held->Get("a1").found);
}

TEST(OpenTableCacheTest, MissingTableThrows) {
    ScopedTempDir dir;
    TableCache cache(dir.path(), sstable::Options{}, 4);
    EXPECT_THROW((void)cache.Get(42), std::system_error);
    EXPECT_EQ(cache.Stats().open_tables, 0u);
}

TEST(OpenTableCacheTest, ConcurrentGetsOfTheSameTables) {
    ScopedTempDir dir;
    sstable::Options o;
    o.sync = false;
    for (uint64_t n = 1; n <= 8; ++n) WriteTable(dir.path(), n, "k" + std::to_string(n) + "_", 20, o);
    TableCache cache(dir.path(), o, 3);

    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < 2000; ++i) {
                const uint64_t n = static_cast<uint64_t>((i * 7 + t) % 8 + 1);
                const std::string key = "k" + std::to_string(n) + "_" + std::to_string(i % 20);
                if (cache.Get(n)->Get(key).value != "value-" + key) ++failures;
            }
        });
    }
    for (auto& th : threads) th.join();
    EXPECT_EQ(failures.load(), 0);
    EXPECT_LE(cache.Stats().open_tables, 3u);
}

// ---------------------------------------------------------------------------
// Through the DB
// ---------------------------------------------------------------------------

Options ManyTablesOptions(int max_open_files) {
    Options o;
    o.use_background_thread = false;
    o.disable_auto_compactions = true;  // keep every flushed table around
    o.max_open_files = max_open_files;
    o.table_options.sync = false;
    return o;
}

// 30 tables, each holding 20 keys of its own.
void FillTables(DB& db, std::map<std::string, std::string>& model, int tables = 30) {
    for (int t = 0; t < tables; ++t) {
        for (int i = 0; i < 20; ++i) {
            const std::string key = "t" + std::to_string(100 + t) + "_" + std::to_string(i);
            const std::string value = "v" + std::to_string(t * 1000 + i);
            db.Put(WriteOptions{}, key, value);
            model[key] = value;
        }
        db.Flush();
    }
}

TEST(DBTableCacheTest, ReadsEveryTableWithFewOpenFiles) {
    ScopedTempDir dir;
    auto db = DB::Open(ManyTablesOptions(12), dir.path());  // 2 tables open at most
    std::map<std::string, std::string> model;
    FillTables(*db, model);
    ASSERT_EQ(db->NumTableFiles(), 30u);

    for (int round = 0; round < 2; ++round) {
        for (const auto& [k, v] : model) EXPECT_EQ(db->Get(ReadOptions{}, k), v) << k;
    }
    const TableCacheStats s = db->GetTableCacheStats();
    EXPECT_EQ(s.capacity, 2u);
    EXPECT_LE(s.open_tables, 2u);
    EXPECT_GT(s.evictions, 0u);

    // A full scan visits every table in turn.
    auto it = db->NewIterator(ReadOptions{});
    auto expected = model.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++expected) {
        ASSERT_NE(expected, model.end());
        EXPECT_EQ(it->key(), expected->first);
        EXPECT_EQ(it->value(), expected->second);
    }
    EXPECT_EQ(expected, model.end());
}

TEST(DBTableCacheTest, OpenFileDescriptorsStayBounded) {
    ScopedTempDir dir;
    std::map<std::string, std::string> model;
    {
        auto db = DB::Open(ManyTablesOptions(1000), dir.path());
        FillTables(*db, model, 60);
    }
    const std::optional<size_t> baseline = OpenFdCount();
    if (!baseline) GTEST_SKIP() << "this platform doesn't list open descriptors";
    auto db = DB::Open(ManyTablesOptions(15), dir.path());  // 5 tables
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get(ReadOptions{}, k), v);
    // 5 tables + WAL + manifest + LOCK + LOG (+ slack for the test runner).
    EXPECT_LE(*OpenFdCount(), *baseline + 5 + 4 + 2);
    EXPECT_LE(db->GetTableCacheStats().open_tables, 5u);
}

TEST(DBTableCacheTest, CompactionWithTinyTableCache) {
    ScopedTempDir dir;
    Options o = ManyTablesOptions(11);  // 1 table open
    auto db = DB::Open(o, dir.path());
    std::map<std::string, std::string> model;
    FillTables(*db, model, 12);
    // Overwrite half of the keys so compaction has something to drop.
    for (auto& [k, v] : model) {
        if (k.back() % 2 == 0) {
            v = "new-" + v;
            db->Put(WriteOptions{}, k, v);
        }
    }
    db->CompactRange(std::nullopt, std::nullopt);
    for (const auto& [k, v] : model) EXPECT_EQ(db->Get(ReadOptions{}, k), v) << k;

    // Only live tables are left on disk.
    size_t on_disk = 0;
    for (const auto& e : fs::directory_iterator(dir.path())) on_disk += e.path().extension() == ".sst";
    EXPECT_EQ(on_disk, db->NumTableFiles());

    db.reset();
    db = DB::Open(o, dir.path());
    for (const auto& [k, v] : model) EXPECT_EQ(db->Get(ReadOptions{}, k), v) << k;
}

TEST(DBTableCacheTest, IteratorReopensEvictedTablesOfAnOldVersion) {
    ScopedTempDir dir;
    auto db = DB::Open(ManyTablesOptions(11), dir.path());
    std::map<std::string, std::string> model;
    FillTables(*db, model, 10);
    const auto old_tables = db->TableFileNumbers();

    auto it = db->NewIterator(ReadOptions{});  // pins the 10 old tables
    for (const auto& [k, v] : model) db->Put(WriteOptions{}, k, "replaced");
    db->CompactRange(std::nullopt, std::nullopt);
    // Read new data so the cache evicts every old table.
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get(ReadOptions{}, k), "replaced");

    auto expected = model.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++expected) {
        ASSERT_NE(expected, model.end());
        EXPECT_EQ(it->value(), expected->second);
    }
    EXPECT_EQ(expected, model.end());

    it.reset();
    for (uint64_t n : old_tables) EXPECT_FALSE(fs::exists(sstable::TableFileName(dir.path(), n))) << n;
}

TEST(DBTableCacheTest, ConcurrentReadersWithBackgroundCompaction) {
    ScopedTempDir dir;
    Options o;
    o.max_open_files = 14;  // 4 tables
    o.write_buffer_size = 16 * 1024;
    o.table_options.sync = false;
    o.compaction.level0_file_num_compaction_trigger = 2;
    auto db = DB::Open(o, dir.path());

    std::atomic<bool> stop{false};
    std::atomic<int> errors{0};
    std::thread writer([&] {
        for (int i = 0; i < 20000 && !stop; ++i) {
            db->Put(WriteOptions{}, "key" + std::to_string(i % 2000), "val" + std::to_string(i));
        }
        stop = true;
    });
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&] {
            while (!stop) {
                try {
                    auto it = db->NewIterator(ReadOptions{});
                    std::string last;
                    for (it->SeekToFirst(); it->Valid(); it->Next()) {
                        if (!last.empty() && std::string(it->key()) <= last) ++errors;
                        last = it->key();
                    }
                    (void)db->Get(ReadOptions{}, "key17");
                } catch (...) {
                    ++errors;
                }
            }
        });
    }
    writer.join();
    for (auto& t : readers) t.join();
    db->WaitForBackgroundWork();
    EXPECT_EQ(errors.load(), 0);
    for (int i = 0; i < 2000; ++i) {
        EXPECT_TRUE(db->Get(ReadOptions{}, "key" + std::to_string(i)).has_value());
    }
}

TEST(DBTableCacheTest, RejectsNonPositiveMaxOpenFiles) {
    ScopedTempDir dir;
    Options o;
    o.max_open_files = 0;
    EXPECT_THROW(DB::Open(o, dir.path()), std::invalid_argument);
}

}  // namespace
