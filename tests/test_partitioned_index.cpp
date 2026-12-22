// Partitioned index and filter blocks (format v3): tables read the same
// with and without partitions, only the top-level index stays in memory,
// versions and prefixes that straddle a partition boundary are found, and
// corrupt partitions are caught.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "table/block_cache.hpp"
#include "table/prefix_extractor.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"
#include "support/temp_dir.hpp"

#include <cstdio>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <vector>

using sstable::Table;
using sstable::TableBuilder;
using namespace sstable;

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08d", i);
    return buf;
}

std::string Value(int i) { return "value-" + std::to_string(i) + std::string(40, 'x'); }

sstable::Options SmallBlocks(size_t partition_size, bool partition_filters = true) {
    sstable::Options o;
    o.sync = false;
    o.block_size = 256;
    // Partition boundaries (and so which keys share a filter) must not
    // depend on which codecs the build has.
    o.compression = CompressionType::kNone;
    o.index_partition_size = partition_size;
    o.partition_filters = partition_filters;
    return o;
}

// Keys 0, 2, 4, ... (odd keys are absent), one version each.
std::filesystem::path BuildTable(const std::filesystem::path& path, const sstable::Options& o, int n) {
    TableBuilder b(path, o);
    for (int i = 0; i < n; ++i) b.Add(EncodeInternalKey(Key(2 * i), 1, ValueType::kTypeValue), Value(2 * i));
    b.Finish();
    return path;
}

std::vector<std::string> Scan(const Table& t, bool backward) {
    std::vector<std::string> out;
    auto it = t.NewIterator();
    if (backward) {
        for (it.SeekToLast(); it.Valid(); it.Prev()) out.emplace_back(it.key());
    } else {
        for (it.SeekToFirst(); it.Valid(); it.Next()) out.emplace_back(it.key());
    }
    return out;
}

}  // namespace

TEST(PartitionedIndexTest, ReadsLikeAnUnpartitionedTableWithAFractionOfThePinnedMemory) {
    ScopedTempDir dir;
    constexpr int kN = 20000;
    auto cache = std::make_shared<BlockCache>(64 << 20);
    sstable::Options plain = SmallBlocks(0);
    sstable::Options parted = SmallBlocks(1024);
    plain.block_cache = cache;
    parted.block_cache = cache;
    auto a = Table::Open(BuildTable(dir.path() / "plain.sst", plain, kN), plain);
    auto b = Table::Open(BuildTable(dir.path() / "parted.sst", parted, kN), parted);

    EXPECT_FALSE(a->HasPartitionedIndex());
    ASSERT_TRUE(b->HasPartitionedIndex());
    ASSERT_TRUE(b->HasPartitionedFilter());
    EXPECT_GT(std::stoi(b->Properties().at("kv.index_partitions")), 20);
    // The whole index and filter against a top-level index of a few dozen
    // entries.
    EXPECT_LT(b->PinnedMetadataBytes() * 20, a->PinnedMetadataBytes())
            << b->PinnedMetadataBytes() << " vs " << a->PinnedMetadataBytes();

    EXPECT_EQ(Scan(*a, false), Scan(*b, false));
    EXPECT_EQ(Scan(*a, true), Scan(*b, true));
    EXPECT_EQ(b->VerifyChecksums(), static_cast<uint64_t>(kN));

    int filtered = 0;
    for (int i = 0; i < 2 * kN; ++i) {
        const auto got = b->Get(Key(i));
        if (i % 2 == 0) {
            ASSERT_TRUE(got.found) << i;
            ASSERT_EQ(got.value, Value(i));
        } else {
            ASSERT_FALSE(got.found) << i;
            filtered += b->KeyMayMatch(Key(i)) ? 0 : 1;
        }
    }
    // Bloom filters at 10 bits/key: about 1% false positives.
    EXPECT_GT(filtered, kN * 95 / 100);
    // Past the last partition nothing is probed: always false. (A key
    // before the first one is probed against the first partition's filter,
    // so it can be a false positive like any other absent key.)
    EXPECT_FALSE(b->KeyMayMatch("zzz"));

    std::mt19937 rng(7);
    for (int round = 0; round < 2000; ++round) {
        const std::string target = EncodeInternalKey(Key(static_cast<int>(rng() % (2 * kN + 10))), kMaxSequenceNumber,
                                                     kValueTypeForSeek);
        auto ia = a->NewIterator();
        auto ib = b->NewIterator();
        ia.Seek(target);
        ib.Seek(target);
        ASSERT_EQ(ia.Valid(), ib.Valid());
        if (!ia.Valid()) continue;
        ASSERT_EQ(ia.key(), ib.key());
        ia.Prev();
        ib.Prev();
        ASSERT_EQ(ia.Valid(), ib.Valid());
        if (ia.Valid()) {
            ASSERT_EQ(ia.key(), ib.key());
        }
        ASSERT_EQ(a->ApproximateOffsetOf(target) > 0, b->ApproximateOffsetOf(target) > 0);
    }
}

TEST(PartitionedIndexTest, WorksWithoutABlockCacheAndWithAWholeFilter) {
    ScopedTempDir dir;
    for (bool partition_filters : {true, false}) {
        sstable::Options o = SmallBlocks(512, partition_filters);
        const auto path = dir.path() / ("t" + std::to_string(partition_filters) + ".sst");
        auto t = Table::Open(BuildTable(path, o, 3000), o);
        ASSERT_TRUE(t->HasPartitionedIndex());
        EXPECT_EQ(t->HasPartitionedFilter(), partition_filters);
        for (int i = 0; i < 6000; ++i) ASSERT_EQ(t->Get(Key(i)).found, i % 2 == 0) << i;
        EXPECT_EQ(Scan(*t, false).size(), 3000U);
        EXPECT_EQ(Scan(*t, true).size(), 3000U);
    }
}

TEST(PartitionedIndexTest, VersionsThatStraddleAPartitionBoundaryAreFound) {
    ScopedTempDir dir;
    sstable::Options o = SmallBlocks(64);  // a partition per data block or two
    o.block_size = 64;
    // 50 keys with 40 versions each: every key spans several data blocks and
    // partitions, so its versions start in one partition and go on in the
    // next.
    TableBuilder b(dir.path() / "v.sst", o);
    for (int k = 0; k < 50; ++k) {
        for (int v = 40; v >= 1; --v) {
            b.Add(EncodeInternalKey(Key(k), static_cast<SequenceNumber>(v),
                                    v % 7 == 0 ? ValueType::kTypeDeletion : ValueType::kTypeValue),
                  v % 7 == 0 ? "" : Key(k) + "@" + std::to_string(v));
        }
    }
    b.Finish();
    auto t = Table::Open(dir.path() / "v.sst", o);
    ASSERT_GT(std::stoi(t->Properties().at("kv.index_partitions")), 100);
    for (int k = 0; k < 50; ++k) {
        for (int snap = 1; snap <= 45; ++snap) {
            const auto got = t->Get(Key(k), static_cast<SequenceNumber>(snap));
            const int v = std::min(snap, 40);
            ASSERT_TRUE(got.found) << k << "@" << snap;
            ASSERT_EQ(got.is_deleted, v % 7 == 0) << k << "@" << snap;
            if (!got.is_deleted) {
                ASSERT_EQ(got.value, Key(k) + "@" + std::to_string(v));
            }
            int versions = 0;
            t->ForEachVersion(Key(k), static_cast<SequenceNumber>(snap), true,
                              [&](ValueType, SequenceNumber, std::string_view) { return ++versions, false; });
            ASSERT_EQ(versions, v) << k << "@" << snap;
        }
    }
    EXPECT_FALSE(t->Get(Key(50)).found);
}

TEST(PartitionedIndexTest, PrefixFiltersSpanPartitions) {
    ScopedTempDir dir;
    sstable::Options o = SmallBlocks(128);
    o.prefix_extractor = sstable::NewFixedPrefixExtractor(4);
    o.whole_key_filtering = false;
    // Prefixes "p000".."p199" for even numbers, 30 keys each: every prefix
    // covers several partitions.
    TableBuilder b(dir.path() / "p.sst", o);
    auto prefix = [](int p) {
        char buf[8];
        std::snprintf(buf, sizeof(buf), "p%03d", p);
        return std::string(buf);
    };
    for (int p = 0; p < 200; p += 2) {
        for (int i = 0; i < 30; ++i) {
            char buf[16];
            std::snprintf(buf, sizeof(buf), "%04d", i);
            b.Add(EncodeInternalKey(prefix(p) + buf, 1, ValueType::kTypeValue), std::string(20, 'v'));
        }
    }
    b.Finish();
    auto t = Table::Open(dir.path() / "p.sst", o);
    ASSERT_TRUE(t->HasPartitionedFilter());
    int skipped = 0;
    for (int p = 0; p < 200; ++p) {
        if (p % 2 == 0) {
            ASSERT_TRUE(t->PrefixMayMatch(prefix(p))) << p;
            ASSERT_TRUE(t->Get(prefix(p) + "0029").found) << p;
            ASSERT_TRUE(t->KeyMayMatch(prefix(p) + "0015")) << p;
        } else {
            skipped += t->PrefixMayMatch(prefix(p)) ? 0 : 1;
            ASSERT_FALSE(t->Get(prefix(p) + "0000").found);
        }
    }
    EXPECT_GT(skipped, 90);
    EXPECT_FALSE(t->PrefixMayMatch("zzzz"));
}

TEST(PartitionedIndexTest, CorruptPartitionsAreCaught) {
    ScopedTempDir dir;
    sstable::Options o = SmallBlocks(512);
    const auto path = BuildTable(dir.path() / "c.sst", o, 3000);
    // Partitions sit between the data and the top-level index: corrupt a
    // byte in the middle of that region.
    uint64_t first_partition = 0;
    {
        auto t = Table::Open(path, o);
        first_partition = t->ApproximateOffsetOf(EncodeInternalKey("zzz", kMaxSequenceNumber, kValueTypeForSeek));
    }
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekg(static_cast<std::streamoff>(first_partition + 10));
        char c = 0;
        f.read(&c, 1);
        c = static_cast<char>(c ^ 0x55);
        f.seekp(static_cast<std::streamoff>(first_partition + 10));
        f.write(&c, 1);
    }
    auto t = Table::Open(path, o);  // the top-level index is intact
    EXPECT_THROW(t->VerifyChecksums(), CorruptionError);
    bool threw = false;
    for (int i = 0; i < 6000 && !threw; i += 2) {
        try {
            (void)t->Get(Key(i));
        } catch (const CorruptionError&) {
            threw = true;
        }
    }
    EXPECT_TRUE(threw);
}

TEST(PartitionedIndexTest, DatabaseMixesPartitionedAndPlainTables) {
    ScopedTempDir dir;
    ::Options o;
    o.create_if_missing = true;
    o.table_options.sync = false;
    o.table_options.block_size = 512;
    o.table_options.block_cache = std::make_shared<BlockCache>(8 << 20);
    std::map<std::string, std::string> model;
    auto write = [&](int from, int to, const std::string& tag) {
        auto db = DB::Open(o, dir.path() / "db");
        for (int i = from; i < to; ++i) {
            const std::string v = tag + std::to_string(i);
            db->Put({}, Key(i), v);
            model[Key(i)] = v;
        }
        db->Flush();
        for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    };
    write(0, 4000, "plain");                      // v2 tables
    o.table_options.index_partition_size = 256;
    write(2000, 6000, "parted");                  // v3 tables over v2 ones
    o.table_options.index_partition_size = 0;
    auto db = DB::Open(o, dir.path() / "db");
    db->CompactRange(std::nullopt, std::nullopt);
    const auto plain_pinned = std::stoull(*db->GetProperty("kv.estimate-table-readers-mem"));
    db.reset();
    o.table_options.index_partition_size = 256;
    db = DB::Open(o, dir.path() / "db");
    db->CompactRange(std::nullopt, std::nullopt);  // rewrites everything as v3
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    const auto parted_pinned = std::stoull(*db->GetProperty("kv.estimate-table-readers-mem"));
    EXPECT_GT(plain_pinned, 0U);
    EXPECT_LT(parted_pinned * 5, plain_pinned) << parted_pinned << " vs " << plain_pinned;
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    for (int i = 6000; i < 6500; ++i) ASSERT_EQ(db->Get({}, Key(i)), std::nullopt);
    std::map<std::string, std::string> scanned;
    auto it = db->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) scanned.emplace(std::string(it->key()), std::string(it->value()));
    EXPECT_EQ(scanned, model);
    db.reset();
    o.table_options.index_partition_size = 0;  // and back: v3 tables still read
    db = DB::Open(o, dir.path() / "db");
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
}
