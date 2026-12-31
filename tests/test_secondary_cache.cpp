// CompressedSecondaryCache: the compressed second tier of the block cache.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/perf_context.hpp"
#include "support/temp_dir.hpp"
#include "table/block_cache.hpp"
#include "table/secondary_cache.hpp"

#include <random>

using sstable::Block;
using sstable::BlockBuilder;
using sstable::BlockCache;
using sstable::CachePriority;
using sstable::CompressedSecondaryCache;
using sstable::CompressionType;

namespace {

// A real block of `n` entries; `random` values don't compress.
std::shared_ptr<const Block> MakeBlock(int n, bool random = false, uint64_t seed = 1) {
    BlockBuilder b;
    std::mt19937_64 rng(seed);
    for (int i = 0; i < n; ++i) {
        char key[16];
        std::snprintf(key, sizeof(key), "key%06d", i);
        std::string value(100, 'v');
        if (random) {
            for (char& c : value) c = static_cast<char>(rng());
        }
        // An internal key: user key, then the 8-byte (sequence, type) trailer.
        b.Add(std::string(key) + std::string("\x01\0\0\0\0\0\0\0", 8), value);
    }
    return std::make_shared<const Block>(std::string(b.Finish()));
}

}  // namespace

TEST(SecondaryCacheTest, StoresCompressedAndGivesBlocksBackOnce) {
    CompressedSecondaryCache sc(1 << 20, CompressionType::kNone == sstable::DefaultCompression()
                                                 ? CompressionType::kNone
                                                 : sstable::DefaultCompression());
    const auto block = MakeBlock(40);
    sc.Insert(7, 100, block->data(), /*high_priority=*/false);
    auto stats = sc.Stats();
    EXPECT_EQ(stats.inserts, 1u);
    EXPECT_EQ(stats.uncompressed_bytes, block->size());
    if (sc.compression() != CompressionType::kNone) {
        EXPECT_LT(stats.usage, block->size()) << "repetitive values shrink";
    }
    const auto found = sc.Lookup(7, 100);
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(found->contents, block->data());
    EXPECT_FALSE(found->high_priority);
    EXPECT_TRUE(sc.Lookup(7, 100).has_value()) << "the copy stays";
    EXPECT_FALSE(sc.Lookup(8, 100).has_value());
    stats = sc.Stats();
    EXPECT_EQ(stats.hits, 2u);
    EXPECT_EQ(stats.misses, 1u);
    // Evicted again: no second copy, no second compression.
    const size_t usage = stats.usage;
    sc.Insert(7, 100, block->data(), false);
    EXPECT_EQ(sc.Stats().usage, usage);
    EXPECT_EQ(sc.Stats().refreshes, 1u);
    EXPECT_EQ(sc.Stats().inserts, 1u);

    // Data that doesn't compress is kept as it is.
    const auto noise = MakeBlock(40, /*random=*/true);
    sc.Insert(7, 200, noise->data(), true);
    EXPECT_GE(sc.Stats().usage, usage + noise->size());
    const auto back = sc.Lookup(7, 200);
    ASSERT_TRUE(back.has_value());
    EXPECT_EQ(back->contents, noise->data());
    EXPECT_TRUE(back->high_priority);
}

TEST(SecondaryCacheTest, EvictsTheOldestPastCapacity) {
    CompressedSecondaryCache sc(16 * 2048, CompressionType::kNone);  // 2 KiB per shard
    const auto block = MakeBlock(10);  // ~1.2 KiB stored
    for (uint64_t i = 0; i < 400; ++i) sc.Insert(1, i * 4096, block->data(), false);
    const auto stats = sc.Stats();
    EXPECT_LE(stats.usage, stats.capacity);
    EXPECT_GT(stats.evictions, 300u);
    EXPECT_TRUE(sc.Lookup(1, 399 * 4096).has_value()) << "the newest stays";
}

TEST(SecondaryCacheTest, BlockCacheEvictsIntoItAndPromotesBack) {
    auto sc = std::make_shared<CompressedSecondaryCache>(1 << 20, CompressionType::kNone);
    const auto block = MakeBlock(30);
    BlockCache cache(16 * block->size(), 0.5, sc);  // one block per shard
    for (uint64_t i = 0; i < 64; ++i) cache.Insert(3, i * 8192, MakeBlock(30, false, i), block->size());
    EXPECT_GT(cache.Stats().evictions, 0u);
    EXPECT_EQ(sc->Stats().inserts + sc->Stats().refreshes, cache.Stats().evictions);

    size_t promoted = 0;
    for (uint64_t i = 0; i < 64; ++i) {
        bool from_secondary = false;
        auto got = cache.Lookup(3, i * 8192, &from_secondary);
        ASSERT_NE(got, nullptr) << "every block is in one tier or the other";
        EXPECT_EQ(got->data(), MakeBlock(30, false, i)->data());
        promoted += from_secondary ? 1 : 0;
    }
    EXPECT_GT(promoted, 0u);
    EXPECT_EQ(sc->Stats().hits, promoted);
    EXPECT_EQ(cache.Lookup(4, 0), nullptr);
}

TEST(SecondaryCacheTest, DatabaseReadsHitTheSecondTier) {
    auto run = [](size_t secondary) {
        ScopedTempDir dir;
        Options o;
        o.table_options.sync = false;
        o.use_background_thread = false;
        o.info_log = std::make_shared<NullLogger>();
        o.block_cache_size = 256 << 10;  // 16 KiB per shard: a few 4 KiB blocks each
        o.secondary_cache_size = secondary;
        o.table_options.compression = CompressionType::kNone;  // so the tier's codec is what shrinks blocks
        auto db = DB::Open(o, dir.path() / "db");
        for (int i = 0; i < 10000; ++i) db->Put({}, "key" + std::to_string(100000 + i), std::string(100, 'a' + i % 26));
        db->Flush();
        for (int i = 0; i < 10000; ++i) (void)db->Get({}, "key" + std::to_string(100000 + i));  // warm up
        SetPerfLevel(PerfLevel::kEnableCount);
        GetPerfContext()->Reset();
        for (int i = 0; i < 10000; ++i) {
            EXPECT_EQ(db->Get({}, "key" + std::to_string(100000 + i)), std::string(100, 'a' + i % 26));
        }
        const PerfContext pc = *GetPerfContext();
        SetPerfLevel(PerfLevel::kDisabled);
        if (secondary > 0) {
            EXPECT_NE(db->GetProperty("kv.stats")->find("Secondary cache:"), std::string::npos);
        }
        return pc;
    };
    const PerfContext without = run(0);
    const PerfContext with = run(4 << 20);
    EXPECT_EQ(without.secondary_cache_hits, 0u);
    EXPECT_GT(without.block_reads, 0u);
    if (sstable::DefaultCompression() != CompressionType::kNone) {
        EXPECT_GT(with.secondary_cache_hits, 0u);
        EXPECT_LT(with.block_reads, without.block_reads / 4) << "the second tier holds the ~1.1 MiB of blocks";
    }
}
