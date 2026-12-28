// Deletion-triggered compaction (CompactionOptions::deletion_trigger_ratio):
// tables record their tombstone counts (also through the manifest), the
// picker takes the most tombstone-heavy table above the last level and
// always rewrites it, and in a DB a level full of tombstones over deeper
// data is compacted away without any level being over budget.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/table.hpp"

#include <cstdio>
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

FileRef Fake(uint64_t number, int level, std::string_view lo, std::string_view hi, uint64_t entries,
             uint64_t deletions) {
    TableFileInfo f;
    f.number = number;
    f.file_size = 100;
    f.num_entries = entries;
    f.num_deletions = deletions;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

Options SmallOptions(double ratio) {
    Options o;
    o.write_buffer_size = 1 << 20;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.compaction.deletion_trigger_ratio = ratio;
    o.compaction.deletion_trigger_min_entries = 100;
    return o;
}

uint64_t Tombstones(const fs::path& dir) {
    uint64_t n = 0;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() != ".sst") continue;
        sstable::TableIterator it(sstable::Table::Open(entry.path()));
        for (it.SeekToFirst(); it.Valid(); it.Next()) n += IsPointDeletion(sstable::ParseInternalKey(it.key()).type);
    }
    return n;
}

}  // namespace

TEST(DeletionTriggeredPickTest, TakesTheMostTombstoneHeavyTableAboveTheLastLevel) {
    CompactionOptions o;
    o.deletion_trigger_ratio = 0.5;
    o.deletion_trigger_min_entries = 10;
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "b", 100, 60), Fake(2, 1, "c", "d", 100, 90), Fake(3, 1, "e", "f", 100, 20),
                   Fake(4, 1, "g", "h", 5, 5)};  // too few to bother
    v.levels[2] = {Fake(10, 2, "a", "z", 1000, 900)};  // last level: never
    v.SortAndCheck();
    auto c = PickDeletionTriggeredCompaction(v, o);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->inputs[0][0]->info.number, 2u);
    EXPECT_EQ(c->output_level, 2);
    EXPECT_TRUE(c->deletion_triggered);
    // Even without overlap below it is a rewrite, not a move.
    Version alone;
    alone.levels[1] = {Fake(1, 1, "a", "b", 100, 100)};
    alone.levels[2] = {Fake(10, 2, "x", "z", 1000, 0)};
    alone.SortAndCheck();
    auto c2 = PickDeletionTriggeredCompaction(alone, o);
    ASSERT_TRUE(c2.has_value());
    EXPECT_FALSE(c2->IsTrivialMove());
    // Off, or a busy table: nothing.
    o.deletion_trigger_ratio = 0;
    EXPECT_FALSE(PickDeletionTriggeredCompaction(v, o).has_value());
    o.deletion_trigger_ratio = 0.5;
    CompactionsInProgress busy;
    busy.Add(*c);
    // Table 1 would also compact into table 10, which the first one uses.
    EXPECT_FALSE(PickDeletionTriggeredCompaction(v, o, &busy).has_value());
}

TEST(DeletionTriggeredPickTest, TombstoneCountsRoundTripThroughTheManifest) {
    VersionEdit edit;
    TableFileInfo f;
    f.number = 7;
    f.num_entries = 10;
    f.num_deletions = 4;
    f.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    f.largest = InternalKey("b", 2, ValueType::kTypeValue);
    edit.AddFile(f);
    const VersionEdit decoded = VersionEdit::Decode(edit.Encode());
    ASSERT_EQ(decoded.new_files.size(), 1u);
    EXPECT_EQ(decoded.new_files[0].num_deletions, 4u);
}

// The last level holds data across the whole key range, level 1 a table of
// nothing but tombstones over it. No level is over budget; only the
// tombstone share gets that table compacted, and then its tombstones go.
TEST(DeletionTriggeredDbTest, ALevelOfTombstonesIsCompactedAway) {
    for (const bool on : {false, true}) {
        SCOPED_TRACE(on ? "on" : "off");
        ScopedTempDir dir;
        const fs::path path = dir.path() / "db";
        Options o = SmallOptions(on ? 0.5 : 0);
        o.disable_auto_compactions = true;
        {
            auto db = DB::Open(o, path);
            for (int i = 0; i <= 2000; i += 2) db->Put({}, Key(i), "stays");
            db->Flush();
            db->CompactLevel(0);
            db->CompactLevel(1);  // level 2
            for (int i = 1; i < 2000; i += 2) db->Put({}, Key(i), "goes");
            db->Flush();
            for (int i = 1; i < 2000; i += 2) db->Delete({}, Key(i));
            db->Flush();
            db->CompactLevel(0);  // level 1: 1000 tombstones kept for level 2
            EXPECT_EQ(Tombstones(path), 1000u);
        }
        // Reopen (the counts come back from the manifest) with automatic
        // compactions on, and give the picker a reason to run.
        o.disable_auto_compactions = false;
        auto db = DB::Open(o, path);
        db->Put({}, "z", "x");
        db->Flush();
        db->WaitForBackgroundWork();
        EXPECT_EQ(Tombstones(path), on ? 0u : 1000u);
        for (int i = 0; i < 2000; ++i) {
            EXPECT_EQ(db->Get({}, Key(i)), i % 2 == 0 ? std::optional<std::string>("stays") : std::nullopt) << i;
        }
    }
}
