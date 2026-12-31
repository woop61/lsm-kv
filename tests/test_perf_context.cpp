// PerfContext: per-thread counters of what operations did.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/perf_context.hpp"
#include "support/temp_dir.hpp"

#include <thread>

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 64 << 10;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.memtable_bloom_size_ratio = 0.05;
    return o;
}

// Enables counting for the test's thread, and turns it off again.
struct Counting {
    Counting() {
        SetPerfLevel(PerfLevel::kEnableCount);
        GetPerfContext()->Reset();
    }
    ~Counting() { SetPerfLevel(PerfLevel::kDisabled); }
};

}  // namespace

TEST(PerfContextTest, DisabledCountsNothing) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(), dir.path() / "db");
    db->Put({}, "a", "1");
    db->Flush();
    GetPerfContext()->Reset();
    EXPECT_EQ(GetPerfLevel(), PerfLevel::kDisabled);
    (void)db->Get({}, "a");
    EXPECT_EQ(GetPerfContext()->ToString(), "");
}

TEST(PerfContextTest, PointLookupsCountWhatTheyTouch) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(), dir.path() / "db");
    for (int i = 0; i < 100; ++i) db->Put({}, "k" + std::to_string(i), "v");
    db->Flush();
    db->Put({}, "mem", "v");
    Counting counting;
    PerfContext& p = *GetPerfContext();

    EXPECT_EQ(db->Get({}, "mem"), "v");
    EXPECT_EQ(p.memtables_searched, 1u);
    EXPECT_EQ(p.tables_probed, 0u);

    p.Reset();
    EXPECT_EQ(db->Get({}, "k5"), "v");  // the memtable's filter skips it, then one table
    EXPECT_EQ(p.memtable_bloom_skips, 1u);
    EXPECT_EQ(p.tables_probed, 1u);
    EXPECT_EQ(p.filter_checks, 1u);
    EXPECT_EQ(p.filter_useful, 0u);
    EXPECT_EQ(p.block_cache_misses, 1u);
    EXPECT_EQ(p.block_reads, 1u);
    EXPECT_GT(p.block_read_bytes, 0u);
    p.Reset();
    EXPECT_EQ(db->Get({}, "k5"), "v");
    EXPECT_EQ(p.block_cache_hits, 1u);
    EXPECT_EQ(p.block_reads, 0u);

    p.Reset();
    int useful = 0;
    for (int i = 0; i < 50; ++i) {
        EXPECT_EQ(db->Get({}, "zz" + std::to_string(i)), std::nullopt);  // in the table's key range? no: past it
    }
    for (int i = 0; i < 50; ++i) {
        EXPECT_EQ(db->Get({}, "k5x" + std::to_string(i)), std::nullopt);  // inside the range, absent
    }
    useful = static_cast<int>(p.filter_useful);
    EXPECT_EQ(p.filter_checks, 50u);  // the "zz" keys never reach the table
    EXPECT_GE(useful, 45);
    EXPECT_NE(p.ToString().find("filter_useful = "), std::string::npos);
}

TEST(PerfContextTest, IteratorsCountWhatTheySkip) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    auto db = DB::Open(o, dir.path() / "db");
    for (int i = 0; i < 10; ++i) db->Put({}, "k" + std::to_string(i), "old");
    auto snap = db->GetSnapshot();  // keeps the old versions apart
    for (int i = 0; i < 10; ++i) db->Put({}, "k" + std::to_string(i), "new");
    for (int i = 0; i < 5; ++i) db->Delete({}, "k" + std::to_string(i));
    Counting counting;
    PerfContext& p = *GetPerfContext();
    int seen = 0;
    auto it = db->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++seen;
    EXPECT_EQ(seen, 5);
    EXPECT_EQ(p.tombstones_skipped, 5u);
    EXPECT_EQ(p.internal_keys_skipped, 15u);  // 5 x two versions under a tombstone, 5 x one under "new"

    p.Reset();
    seen = 0;
    for (it->SeekToLast(); it->Valid(); it->Prev()) ++seen;
    EXPECT_EQ(seen, 5);
    EXPECT_EQ(p.tombstones_skipped, 5u);

    p.Reset();
    ReadOptions at;
    at.snapshot = snap->sequence();
    auto old = db->NewIterator(at);
    seen = 0;
    for (old->SeekToFirst(); old->Valid(); old->Next()) ++seen;
    EXPECT_EQ(seen, 10);
    EXPECT_EQ(p.internal_keys_skipped, 15u);  // the 15 newer entries
}

TEST(PerfContextTest, CountersArePerThread) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(), dir.path() / "db");
    db->Put({}, "a", "1");
    Counting counting;
    std::thread other([&] {
        // Not enabled on this thread: counts nothing, and not into ours.
        for (int i = 0; i < 10; ++i) (void)db->Get({}, "a");
        EXPECT_EQ(GetPerfContext()->memtables_searched, 0u);
    });
    other.join();
    EXPECT_EQ(GetPerfContext()->memtables_searched, 0u);
    (void)db->Get({}, "a");
    EXPECT_EQ(GetPerfContext()->memtables_searched, 1u);
}

// MultiGet remembers the data block the previous key landed in.
TEST(PerfContextTest, MultiGetReusesBlocksAndMatchesGet) {
    for (bool hash_index : {false, true}) {
        ScopedTempDir dir;
        Options o = SmallOptions();
        o.table_options.data_block_hash_index = hash_index;
        o.table_options.block_size = 1024;
        auto db = DB::Open(o, dir.path() / "db");
        // Keys with many versions (held by a snapshot) span blocks.
        using SnapshotRef = std::shared_ptr<const Snapshot>;
        std::vector<SnapshotRef> snaps;
        for (int round = 0; round < 6; ++round) {
            for (int i = 0; i < 400; i += (round == 0 ? 1 : 7)) {
                db->Put({}, "k" + std::to_string(1000 + i), "r" + std::to_string(round) + std::string(30, 'v'));
            }
            if (round % 2 == 0) snaps.push_back(db->GetSnapshot());
            if (round == 3) db->Delete({}, "k1007");
        }
        db->Flush();
        db->CompactRange(std::nullopt, std::nullopt);

        std::vector<std::string> owned;
        for (int i = -5; i < 410; ++i) owned.push_back("k" + std::to_string(1000 + i));
        owned.push_back("k1003x");  // between keys
        std::vector<std::string_view> keys(owned.begin(), owned.end());
        for (int s = -1; s < 3; ++s) {
            ReadOptions ro;
            if (s >= 0) ro.snapshot = snaps[static_cast<size_t>(s)]->sequence();
            Counting counting;
            const auto got = db->MultiGet(ro, keys);
            const uint64_t memo_hits = GetPerfContext()->block_memo_hits;
            for (size_t i = 0; i < keys.size(); ++i) ASSERT_EQ(got[i], db->Get(ro, keys[i])) << keys[i];
            EXPECT_GT(memo_hits, keys.size() / 2) << "hash index " << hash_index;
        }
    }
}
