// SingleDelete: reads treat it like Delete (memtable, tables, iterators both
// ways, MultiGet, merges, batches, WAL recovery); compaction drops it with
// the put it deletes when nothing else of the key is in the same snapshot
// stripe, even above deeper data, keeps what a snapshot can still see, and
// stays correct for put / delete / put / single-delete sequences.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "support/temp_dir.hpp"
#include "table/table.hpp"

#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%06d", i);
    return buf;
}

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 1 << 20;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

struct TypeCounts {
    uint64_t values = 0, deletions = 0, single_deletions = 0;
};

// Entries by type in every table of the database directory.
TypeCounts CountEntries(const fs::path& dir) {
    TypeCounts out;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() != ".sst") continue;
        sstable::TableIterator it(sstable::Table::Open(entry.path()));
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            switch (sstable::ParseInternalKey(it.key()).type) {
                case ValueType::kTypeValue: ++out.values; break;
                case ValueType::kTypeDeletion: ++out.deletions; break;
                case ValueType::kTypeSingleDeletion: ++out.single_deletions; break;
                default: break;
            }
        }
    }
    return out;
}

std::vector<std::string> Keys(DB& db, bool reverse = false) {
    std::vector<std::string> out;
    auto it = db.NewIterator({});
    if (reverse) {
        for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace_back(it->key());
    } else {
        for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace_back(it->key());
    }
    return out;
}

class SingleDeleteTest : public ::testing::Test {
protected:
    fs::path path() const { return dir_.path() / "db"; }
    ScopedTempDir dir_;
};

using KV = KeyCompactor::KeyVersion;

std::vector<KV> CompactKey(const std::vector<KV>& versions, bool below, std::vector<SequenceNumber> snapshots = {}) {
    EntryDropper dropper(snapshots);
    KeyCompactor kc(dropper, snapshots.size(), CompactionHooks{}, 1);
    return kc.Compact("k", versions, nullptr, [&] { return below; });
}

}  // namespace

TEST(SingleDeleteCompactorTest, CancelsWithItsPutEvenAboveDeeperData) {
    const std::vector<KV> sd_put = {{20, ValueType::kTypeSingleDeletion, ""}, {10, ValueType::kTypeValue, "v"}};
    EXPECT_TRUE(CompactKey(sd_put, /*below=*/true).empty());
    EXPECT_TRUE(CompactKey(sd_put, /*below=*/false).empty());
    // A Delete has to stay while deeper levels may hold the key.
    const std::vector<KV> del_put = {{20, ValueType::kTypeDeletion, ""}, {10, ValueType::kTypeValue, "v"}};
    const auto kept = CompactKey(del_put, true);
    ASSERT_EQ(kept.size(), 1u);
    EXPECT_EQ(kept[0].type, ValueType::kTypeDeletion);
}

TEST(SingleDeleteCompactorTest, SnapshotBetweenKeepsBoth) {
    const std::vector<KV> versions = {{20, ValueType::kTypeSingleDeletion, ""}, {10, ValueType::kTypeValue, "v"}};
    const auto out = CompactKey(versions, true, {15});
    ASSERT_EQ(out.size(), 2u);
    EXPECT_EQ(out[0].type, ValueType::kTypeSingleDeletion);
    EXPECT_EQ(out[1].type, ValueType::kTypeValue);
}

TEST(SingleDeleteCompactorTest, OlderVersionsInTheStripeTurnItIntoADelete) {
    // put, delete, put, single delete: the delete must keep hiding what lies
    // below, so the tombstone stays (as a Delete).
    const std::vector<KV> versions = {{40, ValueType::kTypeSingleDeletion, ""},
                                      {30, ValueType::kTypeValue, "v2"},
                                      {20, ValueType::kTypeDeletion, ""},
                                      {10, ValueType::kTypeValue, "v1"}};
    const auto out = CompactKey(versions, true);
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].type, ValueType::kTypeDeletion);
    EXPECT_EQ(out[0].seq, 40u);
    EXPECT_TRUE(CompactKey(versions, false).empty());  // nothing below: gone
    // Over something that is not a put (here a merge operand) as well.
    const std::vector<KV> over_merge = {{20, ValueType::kTypeSingleDeletion, ""}, {10, ValueType::kTypeMerge, "m"}};
    const auto out2 = CompactKey(over_merge, true);
    ASSERT_EQ(out2.size(), 1u);
    EXPECT_EQ(out2[0].type, ValueType::kTypeDeletion);
}

TEST(SingleDeleteCompactorTest, RepeatedCyclesCancelPairByPair) {
    const std::vector<KV> two_cycles = {{40, ValueType::kTypeSingleDeletion, ""},
                                        {30, ValueType::kTypeValue, "v2"},
                                        {20, ValueType::kTypeSingleDeletion, ""},
                                        {10, ValueType::kTypeValue, "v1"}};
    EXPECT_TRUE(CompactKey(two_cycles, true).empty());
    // The older cycle's put is deeper: its SingleDelete stays to hide it.
    const std::vector<KV> partial(two_cycles.begin(), two_cycles.begin() + 3);
    const auto out = CompactKey(partial, true);
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].type, ValueType::kTypeSingleDeletion);
    EXPECT_EQ(out[0].seq, 20u);
}

TEST(SingleDeleteCompactorTest, APutKeepsThePreviousCyclesTombstoneWhileDataMayBeBelow) {
    const std::vector<KV> versions = {{30, ValueType::kTypeValue, "v2"}, {20, ValueType::kTypeSingleDeletion, ""}};
    const auto out = CompactKey(versions, true);
    ASSERT_EQ(out.size(), 2u);
    EXPECT_EQ(out[0].type, ValueType::kTypeValue);
    EXPECT_EQ(out[1].type, ValueType::kTypeSingleDeletion);
    // Nothing below: the put alone is enough.
    ASSERT_EQ(CompactKey(versions, false).size(), 1u);
    // An ordinary Delete under a put goes as before.
    ASSERT_EQ(CompactKey({{30, ValueType::kTypeValue, "v2"}, {20, ValueType::kTypeDeletion, ""}}, true).size(), 1u);
}

// Found by db_stress: put 1, SD 2, put 3, SD 4 where a newer put (5)
// shadowed put 3 in a compaction, leaving SD 4 over SD 2. Made into a
// Delete, that tombstone was later shadowed by put 7, which then cancelled
// with SD 8, and put 1 (deeper) came back.
TEST(SingleDeleteCompactorTest, SingleDeletesInARowKeepTheOldest) {
    const std::vector<KV> two = {{40, ValueType::kTypeSingleDeletion, ""}, {20, ValueType::kTypeSingleDeletion, ""}};
    const auto out = CompactKey(two, true);
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].type, ValueType::kTypeSingleDeletion);
    EXPECT_EQ(out[0].seq, 20u);
    EXPECT_TRUE(CompactKey(two, false).empty());
    // A put over it keeps it (previous cycle), and it cancels with a put below.
    const auto over = CompactKey({{50, ValueType::kTypeValue, "v"}, out[0]}, true);
    ASSERT_EQ(over.size(), 2u);
    EXPECT_EQ(over[1].type, ValueType::kTypeSingleDeletion);
    EXPECT_TRUE(CompactKey({{40, ValueType::kTypeSingleDeletion, ""},
                            {30, ValueType::kTypeSingleDeletion, ""},
                            {10, ValueType::kTypeValue, "v1"}},
                           true)
                        .empty());
}

TEST(SingleDeleteCompactorTest, AloneItStaysUnlessNothingIsBelow) {
    const std::vector<KV> alone = {{20, ValueType::kTypeSingleDeletion, ""}};
    const auto out = CompactKey(alone, true);
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].type, ValueType::kTypeSingleDeletion);
    EXPECT_TRUE(CompactKey(alone, false).empty());
}

TEST_F(SingleDeleteTest, ReadsSeeItAsADelete) {
    auto db = DB::Open(SmallOptions(), path());
    for (int i = 0; i < 10; ++i) db->Put({}, Key(i), "v" + std::to_string(i));
    db->SingleDelete({}, Key(3));
    WriteBatch batch;
    batch.SingleDelete(Key(5));
    db->Write({}, batch);
    auto check = [&] {
        EXPECT_FALSE(db->Get({}, Key(3)).has_value());
        EXPECT_FALSE(db->Get({}, Key(5)).has_value());
        EXPECT_EQ(db->Get({}, Key(4)), "v4");
        const auto multi = db->MultiGet({}, nullptr, {Key(2), Key(3), Key(5), Key(6)});
        EXPECT_EQ(multi, (std::vector<std::optional<std::string>>{"v2", std::nullopt, std::nullopt, "v6"}));
        std::vector<std::string> expected;
        for (int i = 0; i < 10; ++i) {
            if (i != 3 && i != 5) expected.push_back(Key(i));
        }
        EXPECT_EQ(Keys(*db), expected);
        std::vector<std::string> reversed(expected.rbegin(), expected.rend());
        EXPECT_EQ(Keys(*db, true), reversed);
    };
    check();  // memtable
    db.reset();
    db = DB::Open(SmallOptions(), path());  // WAL recovery
    check();
    db->Flush();  // tables
    check();
    EXPECT_EQ(CountEntries(path()).single_deletions, 2u);
}

TEST_F(SingleDeleteTest, CompactionAboveDeeperDataDropsBothEntries) {
    Options o = SmallOptions();
    auto db = DB::Open(o, path());
    // Even keys in the last level, so every compaction above has data below.
    for (int i = 0; i <= 2000; i += 2) db->Put({}, Key(i), "old");  // spans every odd key
    db->Flush();
    db->CompactLevel(0);
    db->CompactLevel(1);  // in level 2
    // Odd keys written once and single-deleted; a control range Deleted.
    for (int i = 1; i < 2000; i += 2) db->Put({}, Key(i), "queued");
    db->Flush();
    for (int i = 1; i < 1000; i += 2) db->SingleDelete({}, Key(i));
    for (int i = 1001; i < 2000; i += 2) db->Delete({}, Key(i));
    db->Flush();
    db->CompactLevel(0);  // into level 1, with level 2 below
    const TypeCounts counts = CountEntries(path());
    EXPECT_EQ(counts.single_deletions, 0u);
    EXPECT_EQ(counts.deletions, 500u);         // Deletes must stay above deeper data
    EXPECT_EQ(counts.values, 1001u);           // only the even keys; every put met its tombstone
    for (int i = 0; i < 2000; ++i) {
        EXPECT_EQ(db->Get({}, Key(i)), i % 2 == 0 ? std::optional<std::string>("old") : std::nullopt) << i;
    }
}

TEST_F(SingleDeleteTest, SnapshotsKeepWhatTheySee) {
    auto db = DB::Open(SmallOptions(), path());
    db->Put({}, Key(1), "v");
    auto snap = db->GetSnapshot();
    db->SingleDelete({}, Key(1));
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    ReadOptions at_snap;
    at_snap.snapshot = snap->sequence();
    EXPECT_EQ(db->Get(at_snap, nullptr, Key(1)), "v");
    EXPECT_FALSE(db->Get({}, Key(1)).has_value());
    snap.reset();
    db->CompactRange(std::nullopt, std::nullopt);
    const TypeCounts counts = CountEntries(path());
    EXPECT_EQ(counts.values + counts.single_deletions + counts.deletions, 0u);
}

TEST_F(SingleDeleteTest, PutDeletePutSingleDeleteStaysDeleted) {
    auto db = DB::Open(SmallOptions(), path());
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "first");
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);  // the first puts in the last level
    for (int i = 0; i < 100; ++i) db->Delete({}, Key(i));
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "second");
    for (int i = 0; i < 100; ++i) db->SingleDelete({}, Key(i));
    db->Flush();
    db->CompactLevel(0);
    for (int i = 0; i < 100; ++i) EXPECT_FALSE(db->Get({}, Key(i)).has_value()) << i;
    EXPECT_TRUE(Keys(*db).empty());
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_TRUE(Keys(*db).empty());
    const TypeCounts counts = CountEntries(path());
    EXPECT_EQ(counts.values + counts.single_deletions + counts.deletions, 0u);
}

TEST_F(SingleDeleteTest, MergeOperandsAfterASingleDeleteStartFromNothing) {
    Options o = SmallOptions();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    auto db = DB::Open(o, path());
    db->Put({}, Key(1), "a");
    db->SingleDelete({}, Key(1));
    db->Merge({}, Key(1), "b");
    EXPECT_EQ(db->Get({}, Key(1)), "b");
    db->Flush();
    EXPECT_EQ(db->Get({}, Key(1)), "b");
    EXPECT_EQ(Keys(*db), (std::vector<std::string>{Key(1)}));
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get({}, Key(1)), "b");
}

// The older cycle's put stays in a deeper level while the newer cycle is
// compacted above it twice: once as put over the old SingleDelete, once as
// the new SingleDelete over both. The old put must stay hidden.
TEST_F(SingleDeleteTest, AnOlderCyclesPutDeeperDownStaysDeleted) {
    auto db = DB::Open(SmallOptions(), path());
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "cycle1");
    db->Flush();
    db->CompactLevel(0);
    db->CompactLevel(1);  // the first cycle's puts in level 2
    for (int i = 0; i < 100; ++i) db->SingleDelete({}, Key(i));
    db->Flush();
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "cycle2");
    db->Flush();
    db->CompactLevel(0);  // level 1: each second put over the first SingleDelete (two inputs: a rewrite)
    for (int i = 0; i < 100; ++i) EXPECT_EQ(db->Get({}, Key(i)), "cycle2");
    for (int i = 0; i < 100; ++i) db->SingleDelete({}, Key(i));
    db->Flush();
    db->CompactLevel(0);  // the second SingleDelete cancels the second put
    for (int i = 0; i < 100; ++i) EXPECT_FALSE(db->Get({}, Key(i)).has_value()) << i;
    EXPECT_TRUE(Keys(*db).empty());
    EXPECT_EQ(CountEntries(path()).single_deletions, 100u);  // the first cycle's, above its puts
    db->CompactRange(std::nullopt, std::nullopt);
    const TypeCounts counts = CountEntries(path());
    EXPECT_EQ(counts.values + counts.single_deletions + counts.deletions, 0u);
    EXPECT_TRUE(Keys(*db).empty());
}
