// Options::row_cache: per-table point lookup results.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/row_cache.hpp"
#include "support/temp_dir.hpp"

namespace {

Options CachedOptions(std::shared_ptr<RowCache> cache) {
    Options o;
    o.write_buffer_size = 64 << 10;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.row_cache = std::move(cache);
    return o;
}

}  // namespace

TEST(RowCacheTest, LruEvictsAndEncodesVersions) {
    RowCache cache(16 * (RowCache::kEntryOverhead + 40));  // ~1 entry per shard
    std::string v;
    RowCache::AppendVersion(v, ValueType::kTypeMerge, 9, "op");
    RowCache::AppendVersion(v, ValueType::kTypeValue, 3, "base");
    std::vector<std::pair<SequenceNumber, std::string>> seen;
    RowCache::ForEachVersion(v, [&](ValueType, SequenceNumber seq, std::string_view value) {
        seen.emplace_back(seq, std::string(value));
        return false;
    });
    EXPECT_EQ(seen, (std::vector<std::pair<SequenceNumber, std::string>>{{9, "op"}, {3, "base"}}));
    for (int i = 0; i < 1000; ++i) cache.Insert(RowCache::MakeKey(1, 1, "k" + std::to_string(i)), "x");
    const RowCacheStats s = cache.Stats();
    EXPECT_LE(s.usage, s.capacity);
    EXPECT_GT(s.evictions, 900u);
    EXPECT_NE(cache.Lookup(RowCache::MakeKey(1, 1, "k999")), nullptr);
    EXPECT_EQ(cache.Lookup(RowCache::MakeKey(2, 1, "k999")), nullptr);  // another database's
}

TEST(RowCacheTest, ServesEveryLookupKindAtEverySnapshot) {
    ScopedTempDir dir;
    auto cache = std::make_shared<RowCache>(1 << 20);
    auto db = DB::Open(CachedOptions(cache), dir.path() / "db");
    db->Put({}, "a", "1");
    auto snap = db->GetSnapshot();
    db->Put({}, "a", "2");
    db->Merge({}, "m", "x");
    db->Merge({}, "m", "y");
    db->PutEntity({}, "e", {{"", "d"}, {"c", "v"}});
    db->Delete({}, "gone");
    db->Flush();  // one table holding both versions of "a" (the snapshot keeps them)
    ReadOptions at;
    at.snapshot = snap->sequence();
    for (int round = 0; round < 2; ++round) {  // a miss, then hits
        EXPECT_EQ(db->Get({}, "a"), "2");
        EXPECT_EQ(db->Get(at, "a"), "1");
        EXPECT_EQ(db->Get(at, "m"), std::nullopt);
        EXPECT_EQ(db->Get({}, "m"), "x,y");
        EXPECT_EQ(db->GetMergeOperands({}, "m")->operands, (std::vector<std::string>{"x", "y"}));
        EXPECT_EQ(db->GetEntity({}, "e"), (WideColumns{{"", "d"}, {"c", "v"}}));
        EXPECT_EQ(db->Get({}, "gone"), std::nullopt);
        EXPECT_EQ(db->Get({}, "never"), std::nullopt);
        EXPECT_EQ(db->MultiGet({}, {"a", "never"})[0], "2");
    }
    const RowCacheStats s = cache->Stats();
    EXPECT_GT(s.hits, 8u);
    EXPECT_GT(s.inserts, 0u);

    // Newer writes are above the table: the cached entry never hides them.
    db->Put({}, "a", "3");
    EXPECT_EQ(db->Get({}, "a"), "3");
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);  // new tables, new cache keys
    EXPECT_EQ(db->Get({}, "a"), "3");
    EXPECT_EQ(db->Get(at, "a"), "1");
}

TEST(RowCacheTest, FillCacheFalseReadsButDoesNotAdd) {
    ScopedTempDir dir;
    auto cache = std::make_shared<RowCache>(1 << 20);
    auto db = DB::Open(CachedOptions(cache), dir.path() / "db");
    db->Put({}, "a", "1");
    db->Flush();
    ReadOptions no_fill;
    no_fill.fill_cache = false;
    EXPECT_EQ(db->Get(no_fill, "a"), "1");
    EXPECT_EQ(cache->Stats().inserts, 0u);
    EXPECT_EQ(db->Get({}, "a"), "1");
    EXPECT_EQ(cache->Stats().inserts, 1u);
    EXPECT_EQ(db->Get(no_fill, "a"), "1");
    EXPECT_EQ(cache->Stats().hits, 1u);
}

TEST(RowCacheTest, SharedBetweenDatabases) {
    ScopedTempDir dir;
    auto cache = std::make_shared<RowCache>(1 << 20);
    auto one = DB::Open(CachedOptions(cache), dir.path() / "one");
    auto two = DB::Open(CachedOptions(cache), dir.path() / "two");
    one->Put({}, "k", "one");
    two->Put({}, "k", "two");
    one->Flush();
    two->Flush();  // file numbers may coincide; the DB ids keep them apart
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(one->Get({}, "k"), "one");
        EXPECT_EQ(two->Get({}, "k"), "two");
    }
}
