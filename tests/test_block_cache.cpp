// Block cache: the LRU itself, its use by Table, and DB integration.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/block_cache.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using sstable::Block;
using sstable::BlockCache;

namespace {

// A valid block of roughly `approx_size` bytes.
std::shared_ptr<const Block> MakeBlock(size_t approx_size = 100) {
    sstable::BlockBuilder b(16);
    std::string value(approx_size > 40 ? approx_size - 40 : 1, 'v');
    b.Add(sstable::EncodeInternalKey("k", 1, ValueType::kTypeValue), value);
    return std::make_shared<const Block>(std::string(b.Finish()));
}

std::string UserKey(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08d", i);
    return buf;
}

}  // namespace

// ---------------------------------------------------------------------------
// BlockCache
// ---------------------------------------------------------------------------

namespace {

constexpr size_t kShards = BlockCache::kNumShards;

int Survivors(BlockCache& cache, uint64_t id, int n) {
    int alive = 0;
    for (int i = 0; i < n; ++i) alive += cache.Lookup(id, static_cast<uint64_t>(i)) != nullptr ? 1 : 0;
    return alive;
}

}  // namespace

TEST(BlockCachePriorityTest, DataChurnDoesNotEvictHighPriorityBlocks) {
    for (auto priority : {sstable::CachePriority::kHigh, sstable::CachePriority::kLow}) {
        BlockCache cache(kShards * 10000, 0.5);  // 5000 bytes of high-priority pool per shard
        auto block = MakeBlock();
        // 64 x 100 bytes: about 400 per shard, well within each pool.
        for (int i = 0; i < 64; ++i) cache.Insert(1, static_cast<uint64_t>(i), block, 100, priority);
        // A scan of 1 MB of data blocks through a 160 KB cache.
        for (int i = 0; i < 10000; ++i) cache.Insert(2, static_cast<uint64_t>(i), block, 100);
        const int alive = Survivors(cache, 1, 64);
        if (priority == sstable::CachePriority::kHigh) {
            EXPECT_EQ(alive, 64);
            EXPECT_EQ(cache.Stats().high_priority_usage, 6400u);
        } else {
            EXPECT_EQ(alive, 0);
            EXPECT_EQ(cache.Stats().high_priority_usage, 0u);
        }
        EXPECT_LE(cache.Stats().usage, kShards * 10000);
    }
}

TEST(BlockCachePriorityTest, ThePoolIsCappedAndOverflowIsDemoted) {
    BlockCache cache(kShards * 10000, 0.1);  // 1000 bytes of pool per shard
    auto block = MakeBlock();
    for (int i = 0; i < 1600; ++i) cache.Insert(1, static_cast<uint64_t>(i), block, 100, sstable::CachePriority::kHigh);
    EXPECT_LE(cache.Stats().high_priority_usage, kShards * 1000);
    // Hits promote demoted blocks back into the pool, demoting others.
    for (int i = 0; i < 1600; ++i) (void)cache.Lookup(1, static_cast<uint64_t>(i));
    auto s = cache.Stats();
    EXPECT_LE(s.high_priority_usage, kShards * 1000);
    EXPECT_LE(s.usage, kShards * 10000);
    // Data churn takes everything but the pool: ten 100-byte blocks a shard.
    for (int i = 0; i < 10000; ++i) cache.Insert(2, static_cast<uint64_t>(i), block, 100);
    EXPECT_EQ(Survivors(cache, 1, 1600), static_cast<int>(kShards * 10));
}

TEST(BlockCachePriorityTest, ZeroRatioIsAPlainLru) {
    BlockCache cache(kShards * 10000, 0.0);
    auto block = MakeBlock();
    for (int i = 0; i < 64; ++i) cache.Insert(1, static_cast<uint64_t>(i), block, 100, sstable::CachePriority::kHigh);
    EXPECT_EQ(cache.Stats().high_priority_usage, 0u);
    for (int i = 0; i < 10000; ++i) cache.Insert(2, static_cast<uint64_t>(i), block, 100);
    EXPECT_EQ(Survivors(cache, 1, 64), 0);
    EXPECT_THROW(BlockCache(1000, 1.5), std::invalid_argument);
}

TEST(BlockCachePriorityTest, ConcurrentMixedPriorities) {
    BlockCache cache(kShards * 4000, 0.3);
    auto block = MakeBlock();
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            for (int i = 0; i < 20000; ++i) {
                const uint64_t key = rng() % 2000;
                const auto priority = key % 3 == 0 ? sstable::CachePriority::kHigh : sstable::CachePriority::kLow;
                if (rng() % 2) {
                    cache.Insert(1, key, block, 50 + key % 100, priority);
                } else {
                    (void)cache.Lookup(1, key);
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    const auto s = cache.Stats();
    EXPECT_LE(s.usage, kShards * 4000);
    EXPECT_LE(s.high_priority_usage, s.usage);
    EXPECT_LE(s.high_priority_usage, kShards * 1200);
}

TEST(BlockCacheTest, MissThenHit) {
    BlockCache cache(1 << 20);
    EXPECT_EQ(cache.Lookup(1, 0), nullptr);
    auto block = MakeBlock();
    cache.Insert(1, 0, block, block->size());
    EXPECT_EQ(cache.Lookup(1, 0), block);
    EXPECT_EQ(cache.Lookup(1, 4096), nullptr);  // other offset
    EXPECT_EQ(cache.Lookup(2, 0), nullptr);     // other table
    const auto s = cache.Stats();
    EXPECT_EQ(s.hits, 1u);
    EXPECT_EQ(s.misses, 3u);
    EXPECT_EQ(s.inserts, 1u);
    EXPECT_EQ(s.usage, block->size());
    EXPECT_EQ(s.capacity, 1u << 20);
}

TEST(BlockCacheTest, IdsAreUnique) {
    BlockCache cache(1024);
    const uint64_t a = cache.NewId();
    const uint64_t b = cache.NewId();
    EXPECT_NE(a, 0u);
    EXPECT_NE(a, b);
}

TEST(BlockCacheTest, ReinsertReplacesAndRecharges) {
    BlockCache cache(1 << 20);
    auto a = MakeBlock(100);
    auto b = MakeBlock(300);
    cache.Insert(1, 0, a, 100);
    cache.Insert(1, 0, b, 300);
    EXPECT_EQ(cache.Lookup(1, 0), b);
    EXPECT_EQ(cache.Stats().usage, 300u);
}

TEST(BlockCacheTest, EvictsLeastRecentlyUsedWithinCapacity) {
    // Every key of id 7 goes to some shard; use the same (id, offset) shard
    // by inserting many blocks and checking the global invariant instead.
    const size_t capacity = 16 * 1000;  // 1000 bytes per shard
    BlockCache cache(capacity);
    auto block = MakeBlock();
    for (uint64_t off = 0; off < 2000; ++off) {
        cache.Insert(1, off * 4096, block, 100);
        EXPECT_LE(cache.Stats().usage, capacity);
    }
    const auto s = cache.Stats();
    EXPECT_GT(s.evictions, 0u);
    EXPECT_EQ(s.inserts, 2000u);
    EXPECT_EQ(s.usage, (s.inserts - s.evictions) * 100);
    // The newest block is always still there.
    EXPECT_NE(cache.Lookup(1, 1999 * 4096), nullptr);
    // The oldest block is long gone.
    EXPECT_EQ(cache.Lookup(1, 0), nullptr);
}

TEST(BlockCacheTest, LookupRefreshesRecency) {
    // One shard of 300 bytes holds 3 blocks of 100. Find 4 offsets that land
    // in the same shard by probing through the public interface: insert and
    // see which ones evict each other is fragile, so use a tiny cache where
    // every shard holds exactly 3 and only look at blocks we touched.
    BlockCache cache(16 * 300);
    auto block = MakeBlock();
    // Fill far beyond capacity, touching offset 0 after every insert: it
    // stays most recently used in its shard, so it is never evicted.
    cache.Insert(5, 0, block, 100);
    for (uint64_t off = 1; off < 500; ++off) {
        cache.Insert(5, off, block, 100);
        ASSERT_NE(cache.Lookup(5, 0), nullptr) << "evicted after insert " << off;
    }
    EXPECT_GT(cache.Stats().evictions, 0u);
}

TEST(BlockCacheTest, BlockLargerThanShardIsNotCached) {
    BlockCache cache(16 * 100);
    auto block = MakeBlock(500);
    cache.Insert(1, 0, block, 500);
    EXPECT_EQ(cache.Lookup(1, 0), nullptr);
    EXPECT_EQ(cache.Stats().inserts, 0u);
    EXPECT_EQ(cache.Stats().usage, 0u);
}

TEST(BlockCacheTest, EvictedBlockStaysAliveWhileReferenced) {
    BlockCache cache(16 * 100);
    auto held = MakeBlock();
    cache.Insert(1, 0, held, 100);
    std::shared_ptr<const Block> got = cache.Lookup(1, 0);
    ASSERT_NE(got, nullptr);
    held.reset();
    for (uint64_t off = 1; off < 200; ++off) cache.Insert(1, off, MakeBlock(), 100);
    EXPECT_EQ(cache.Lookup(1, 0), nullptr);
    // Still usable: the cache only dropped its own reference.
    auto it = got->NewIterator();
    it.SeekToFirst();
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(sstable::ExtractUserKey(it.key()), "k");
}

TEST(BlockCacheTest, ConcurrentLookupsAndInserts) {
    BlockCache cache(64 * 1024);
    std::vector<std::shared_ptr<const Block>> blocks;
    for (int i = 0; i < 8; ++i) blocks.push_back(MakeBlock(200));
    std::atomic<uint64_t> found{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            for (int i = 0; i < 20000; ++i) {
                const uint64_t off = rng() % 1000;
                if (auto b = cache.Lookup(1, off)) {
                    ASSERT_GE(b->size(), 1u);
                    found.fetch_add(1, std::memory_order_relaxed);
                } else {
                    cache.Insert(1, off, blocks[off % blocks.size()], 200);
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    const auto s = cache.Stats();
    EXPECT_EQ(s.hits, found.load());
    EXPECT_EQ(s.hits + s.misses, 8u * 20000u);
    EXPECT_LE(s.usage, s.capacity);
    // Two threads may miss the same block and both insert it; the second
    // replaces the first, so usage is still a whole number of blocks.
    EXPECT_EQ(s.usage % 200, 0u);
    EXPECT_LE(s.usage, (s.inserts - s.evictions) * 200);
}

// ---------------------------------------------------------------------------
// Table + cache
// ---------------------------------------------------------------------------

class TableCacheTest : public ::testing::Test {
protected:
    fs::path Path(int n) const { return tmp_.path() / ("00000" + std::to_string(n) + ".sst"); }

    void Write(const fs::path& path, int n, sstable::Options o) {
        sstable::TableBuilder builder(path, o);
        for (int i = 0; i < n; ++i) {
            builder.Add(sstable::EncodeInternalKey(UserKey(i), static_cast<SequenceNumber>(i + 1),
                                                   ValueType::kTypeValue),
                        "value" + std::to_string(i) + std::string(50, 'x'));
        }
        builder.Finish();
    }

    sstable::Options CachedOptions(size_t capacity = 1 << 20) {
        sstable::Options o;
        o.block_size = 512;
        o.sync = false;
        o.block_cache = std::make_shared<BlockCache>(capacity);
        return o;
    }

    ScopedTempDir tmp_;
};

TEST_F(TableCacheTest, SecondReadOfABlockHitsTheCache) {
    auto o = CachedOptions();
    Write(Path(1), 1000, o);
    auto table = sstable::Table::Open(Path(1), o);
    auto r = table->Get(UserKey(10));
    ASSERT_TRUE(r.found);
    auto s1 = o.block_cache->Stats();
    EXPECT_EQ(s1.misses, 1u);
    EXPECT_EQ(s1.inserts, 1u);
    r = table->Get(UserKey(11));  // same block
    ASSERT_TRUE(r.found);
    auto s2 = o.block_cache->Stats();
    EXPECT_EQ(s2.hits, 1u);
    EXPECT_EQ(s2.misses, 1u);
}

TEST_F(TableCacheTest, FullScanCachesEveryBlockAndSecondScanOnlyHits) {
    auto o = CachedOptions();
    Write(Path(1), 2000, o);
    auto table = sstable::Table::Open(Path(1), o);
    auto scan = [&] {
        int n = 0;
        auto it = table->NewIterator();
        for (it.SeekToFirst(); it.Valid(); it.Next()) ++n;
        return n;
    };
    EXPECT_EQ(scan(), 2000);
    const auto s1 = o.block_cache->Stats();
    EXPECT_GT(s1.inserts, 10u);
    EXPECT_EQ(s1.hits, 0u);
    EXPECT_EQ(scan(), 2000);
    const auto s2 = o.block_cache->Stats();
    EXPECT_EQ(s2.misses, s1.misses);
    EXPECT_EQ(s2.hits, s1.inserts);
}

TEST_F(TableCacheTest, FillCacheFalseReadsWithoutInserting) {
    auto o = CachedOptions();
    Write(Path(1), 2000, o);
    auto table = sstable::Table::Open(Path(1), o);
    auto it = table->NewIterator(/*fill_cache=*/false);
    int n = 0;
    for (it.SeekToFirst(); it.Valid(); it.Next()) ++n;
    EXPECT_EQ(n, 2000);
    EXPECT_FALSE(table->Get(UserKey(5), kMaxSequenceNumber, false).found == false);
    const auto s = o.block_cache->Stats();
    EXPECT_EQ(s.inserts, 0u);
    EXPECT_EQ(s.usage, 0u);
    // ...but uses blocks already cached.
    ASSERT_TRUE(table->Get(UserKey(5)).found);
    ASSERT_TRUE(table->Get(UserKey(5), kMaxSequenceNumber, false).found);
    EXPECT_EQ(o.block_cache->Stats().hits, 1u);
}

TEST_F(TableCacheTest, TablesSharingACacheNeverSeeEachOthersBlocks) {
    auto o = CachedOptions();
    // Two tables with the same layout (block offsets) but different values.
    {
        sstable::TableBuilder a(Path(1), o);
        sstable::TableBuilder b(Path(2), o);
        for (int i = 0; i < 500; ++i) {
            const auto key = sstable::EncodeInternalKey(UserKey(i), 1, ValueType::kTypeValue);
            a.Add(key, "A" + std::string(30, 'a'));
            b.Add(key, "B" + std::string(30, 'b'));
        }
        a.Finish();
        b.Finish();
    }
    auto ta = sstable::Table::Open(Path(1), o);
    auto tb = sstable::Table::Open(Path(2), o);
    for (int i = 0; i < 500; i += 7) {
        EXPECT_EQ(ta->Get(UserKey(i)).value[0], 'A');
        EXPECT_EQ(tb->Get(UserKey(i)).value[0], 'B');
    }
    // A table reopened under the same file name gets a fresh id too.
    ta.reset();
    fs::copy_file(Path(2), Path(1), fs::copy_options::overwrite_existing);
    auto reopened = sstable::Table::Open(Path(1), o);
    EXPECT_EQ(reopened->Get(UserKey(0)).value[0], 'B');
}

TEST_F(TableCacheTest, TinyCacheStillReturnsCorrectData) {
    auto o = CachedOptions(16 * 600);  // about one block per shard
    Write(Path(1), 3000, o);
    auto table = sstable::Table::Open(Path(1), o);
    std::mt19937 rng(7);
    for (int i = 0; i < 3000; ++i) {
        const int k = static_cast<int>(rng() % 3000);
        auto r = table->Get(UserKey(k));
        ASSERT_TRUE(r.found);
        ASSERT_EQ(r.value, "value" + std::to_string(k) + std::string(50, 'x'));
    }
    const auto s = o.block_cache->Stats();
    EXPECT_GT(s.evictions, 0u);
    EXPECT_LE(s.usage, s.capacity);
}

TEST_F(TableCacheTest, ConcurrentReadersShareTheCache) {
    auto o = CachedOptions(64 * 1024);
    Write(Path(1), 5000, o);
    auto table = sstable::Table::Open(Path(1), o);
    std::vector<std::thread> threads;
    std::atomic<int> errors{0};
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            for (int i = 0; i < 3000; ++i) {
                const int k = static_cast<int>(rng() % 5000);
                if (t % 2 == 0) {
                    auto r = table->Get(UserKey(k));
                    if (!r.found || r.value != "value" + std::to_string(k) + std::string(50, 'x')) ++errors;
                } else {
                    auto it = table->NewIterator();
                    it.Seek(sstable::EncodeInternalKey(UserKey(k), kMaxSequenceNumber, ValueType::kTypeValue));
                    for (int step = 0; step < 20 && it.Valid(); ++step) it.Next();
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    EXPECT_EQ(errors.load(), 0);
    EXPECT_GT(o.block_cache->Stats().hits, 0u);
}

// ---------------------------------------------------------------------------
// DB integration
// ---------------------------------------------------------------------------

namespace {

Options CacheDbOptions() {
    Options o;
    o.write_buffer_size = 32 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.block_cache_size = 1 << 20;
    return o;
}

}  // namespace

TEST(DBBlockCacheTest, ReadsAreServedFromTheCache) {
    ScopedTempDir tmp;
    auto db = DB::Open(CacheDbOptions(), tmp.path());
    for (int i = 0; i < 2000; ++i) db->Put({}, UserKey(i), "v" + std::to_string(i));
    db->Flush();
    EXPECT_EQ(db->GetBlockCacheStats().capacity, 1u << 20);
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 2000; i += 50) ASSERT_EQ(db->Get({}, UserKey(i)), "v" + std::to_string(i));
    }
    const auto s = db->GetBlockCacheStats();
    EXPECT_GT(s.hits, s.misses);
    EXPECT_GT(s.usage, 0u);
}

TEST(DBBlockCacheTest, ZeroSizeDisablesTheCache) {
    ScopedTempDir tmp;
    Options o = CacheDbOptions();
    o.block_cache_size = 0;
    auto db = DB::Open(o, tmp.path());
    for (int i = 0; i < 500; ++i) db->Put({}, UserKey(i), "v");
    db->Flush();
    ASSERT_EQ(db->Get({}, UserKey(3)), "v");
    const auto s = db->GetBlockCacheStats();
    EXPECT_EQ(s.capacity, 0u);
    EXPECT_EQ(s.hits + s.misses, 0u);
}

TEST(DBBlockCacheTest, FillCacheFalseScanLeavesCacheUntouched) {
    ScopedTempDir tmp;
    auto db = DB::Open(CacheDbOptions(), tmp.path());
    for (int i = 0; i < 2000; ++i) db->Put({}, UserKey(i), std::string(40, 'v'));
    db->Flush();
    ReadOptions ro;
    ro.fill_cache = false;
    auto it = db->NewIterator(ro);
    int n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, 2000);
    ASSERT_EQ(db->Get(ro, UserKey(9)), std::string(40, 'v'));
    EXPECT_EQ(db->GetBlockCacheStats().inserts, 0u);
}

TEST(DBBlockCacheTest, CompactionDoesNotFillTheCache) {
    ScopedTempDir tmp;
    Options o = CacheDbOptions();
    o.disable_auto_compactions = true;
    auto db = DB::Open(o, tmp.path());
    for (int f = 0; f < 4; ++f) {
        for (int i = 0; i < 500; ++i) db->Put({}, UserKey(i), "v" + std::to_string(f));
        db->Flush();
    }
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->GetBlockCacheStats().inserts, 0u);
    EXPECT_EQ(db->Get({}, UserKey(42)), "v3");
}

TEST(DBBlockCacheTest, SharedCacheAcrossDatabases) {
    ScopedTempDir tmp1;
    ScopedTempDir tmp2;
    auto cache = std::make_shared<BlockCache>(1 << 20);
    Options o = CacheDbOptions();
    o.table_options.block_cache = cache;
    o.block_cache_size = 0;  // ignored when a cache is given
    auto a = DB::Open(o, tmp1.path());
    auto b = DB::Open(o, tmp2.path());
    for (int i = 0; i < 300; ++i) {
        a->Put({}, UserKey(i), "a");
        b->Put({}, UserKey(i), "b");
    }
    a->Flush();
    b->Flush();
    for (int i = 0; i < 300; i += 3) {
        ASSERT_EQ(a->Get({}, UserKey(i)), "a");
        ASSERT_EQ(b->Get({}, UserKey(i)), "b");
    }
    EXPECT_GT(cache->Stats().inserts, 1u);
    EXPECT_EQ(a->GetBlockCacheStats().inserts, cache->Stats().inserts);
}

TEST(DBBlockCacheTest, CorrectAcrossReopenAndCompactionWithTinyCache) {
    ScopedTempDir tmp;
    Options o = CacheDbOptions();
    o.block_cache_size = 16 * 1500;
    std::map<std::string, std::string> model;
    std::mt19937 rng(99);
    auto db = DB::Open(o, tmp.path());
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 3000; ++i) {
            const std::string k = UserKey(static_cast<int>(rng() % 1500));
            const std::string v = std::to_string(round) + "-" + std::to_string(i);
            db->Put({}, k, v);
            model[k] = v;
        }
        for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
        db.reset();
        db = DB::Open(o, tmp.path());
    }
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
}
