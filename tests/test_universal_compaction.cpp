// Universal compaction: the picker's three rules (space amplification, size
// ratio, run count) and where their output goes, then the DB end to end:
// a model check with deletes and reopen, snapshots, CompactRange, lower write
// amplification than leveled, and switching style at runtime.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <cstdio>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

FileRef Fake(uint64_t number, int level, std::string_view lo, std::string_view hi, uint64_t size) {
    TableFileInfo f;
    f.number = number;
    f.file_size = size;
    f.max_sequence = number;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

std::vector<uint64_t> Numbers(const std::vector<FileRef>& files) {
    std::vector<uint64_t> out;
    for (const auto& f : files) out.push_back(f->info.number);
    return out;
}

CompactionOptions Universal(int trigger = 4) {
    CompactionOptions o;
    o.style = CompactionStyle::kUniversal;
    o.level0_file_num_compaction_trigger = trigger;
    return o;
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

}  // namespace

// ---------------------------------------------------------------------------
// Picker
// ---------------------------------------------------------------------------

TEST(UniversalPickerTest, SortedRunsAreL0TablesThenNonEmptyLevels) {
    Version v;
    v.levels[0] = {Fake(9, 0, "a", "z", 10), Fake(8, 0, "a", "z", 20)};
    v.levels[3] = {Fake(5, 3, "a", "m", 30), Fake(6, 3, "n", "z", 40)};
    v.levels[6] = {Fake(1, 6, "a", "z", 1000)};
    const auto runs = SortedRuns(v);
    ASSERT_EQ(runs.size(), 4u);
    EXPECT_EQ(runs[0].level, 0);
    EXPECT_EQ(Numbers(runs[0].files), (std::vector<uint64_t>{9}));
    EXPECT_EQ(Numbers(runs[1].files), (std::vector<uint64_t>{8}));
    EXPECT_EQ(runs[2].level, 3);
    EXPECT_EQ(runs[2].bytes, 70u);
    EXPECT_EQ(runs[3].level, 6);
}

TEST(UniversalPickerTest, NothingBelowTheTrigger) {
    Version v;
    v.levels[0] = {Fake(3, 0, "a", "z", 100), Fake(2, 0, "a", "z", 100)};
    v.levels[6] = {Fake(1, 6, "a", "z", 100)};
    EXPECT_FALSE(PickUniversalCompaction(v, Universal(4)));
    EXPECT_TRUE(PickUniversalCompaction(v, Universal(3)));
}

TEST(UniversalPickerTest, SpaceAmplificationMergesEverythingIntoTheLastLevel) {
    Version v;
    v.levels[0] = {Fake(4, 0, "a", "z", 100), Fake(3, 0, "a", "z", 100)};
    v.levels[5] = {Fake(2, 5, "a", "z", 100)};
    v.levels[6] = {Fake(1, 6, "a", "z", 100)};  // 300 newer bytes vs 100: 300% > 200%
    const auto c = PickUniversalCompaction(v, Universal(4));
    ASSERT_TRUE(c);
    EXPECT_TRUE(c->universal);
    EXPECT_EQ(c->level, 0);
    EXPECT_EQ(c->output_level, kNumLevels - 1);
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{4, 3, 2, 1}));
    EXPECT_TRUE(c->inputs[1].empty());
    EXPECT_FALSE(c->IsTrivialMove());
}

TEST(UniversalPickerTest, SizeRatioTakesTheSimilarlySizedNewestRuns) {
    Version v;
    v.levels[0] = {Fake(5, 0, "a", "z", 100), Fake(4, 0, "a", "z", 100), Fake(3, 0, "a", "z", 150)};
    v.levels[4] = {Fake(2, 4, "a", "z", 5000)};
    v.levels[6] = {Fake(1, 6, "a", "z", 100000)};
    const auto c = PickUniversalCompaction(v, Universal(4));
    ASSERT_TRUE(c);
    // 100, +100 (<= 101% of 100), +150 (<= 101% of 200); 5000 is too big.
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{5, 4, 3}));
    EXPECT_EQ(c->output_level, 3);  // right above the next older run (L4)

    UniversalCompactionOptions narrow;
    narrow.max_merge_width = 2;
    CompactionOptions o = Universal(4);
    o.universal = narrow;
    const auto two = PickUniversalCompaction(v, o);
    ASSERT_TRUE(two);
    EXPECT_EQ(Numbers(two->inputs[0]), (std::vector<uint64_t>{5, 4}));
    EXPECT_EQ(two->output_level, 0);  // the next older run is an L0 table: stay in L0
}

TEST(UniversalPickerTest, RunCountMergesTheNewestRunsWhenRatiosDoNotFit) {
    Version v;
    // Each run is much bigger than everything newer: no size-ratio pick.
    v.levels[0] = {Fake(5, 0, "a", "z", 10), Fake(4, 0, "a", "z", 1000)};
    v.levels[3] = {Fake(3, 3, "a", "z", 50000)};
    v.levels[5] = {Fake(2, 5, "a", "z", 900000)};
    v.levels[6] = {Fake(1, 6, "a", "z", 10000000)};
    EXPECT_FALSE(PickUniversalCompaction(v, Universal(5)));  // at the trigger nothing is forced
    const auto c = PickUniversalCompaction(v, Universal(4));
    ASSERT_TRUE(c);
    // 5 runs, trigger 4: merge the cheapest 2 adjacent runs, 4 remain.
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{5, 4}));
    EXPECT_EQ(c->level, 0);
    EXPECT_EQ(c->output_level, 2);  // right above L3
    const auto wide = PickUniversalCompaction(v, Universal(3));
    ASSERT_TRUE(wide);
    EXPECT_EQ(Numbers(wide->inputs[0]), (std::vector<uint64_t>{5, 4, 3}));
    EXPECT_EQ(wide->output_level, 4);  // right above L5, and not above the input L3
}

TEST(UniversalPickerTest, OutputNeverGoesAboveTheOldestInputRun) {
    Version v;
    v.levels[0] = {Fake(4, 0, "a", "z", 10)};
    v.levels[2] = {Fake(3, 2, "a", "z", 1000)};
    v.levels[3] = {Fake(2, 3, "a", "z", 100000)};
    v.levels[6] = {Fake(1, 6, "a", "z", 10000000)};
    const auto c = PickUniversalCompaction(v, Universal(3));
    ASSERT_TRUE(c);
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{4, 3}));
    EXPECT_EQ(c->output_level, 2);  // L3 - 1 == the oldest input's level: rewritten in place
}

TEST(UniversalPickerTest, MinMergeWidthAndBusy) {
    Version v;
    v.levels[0] = {Fake(4, 0, "a", "z", 100), Fake(3, 0, "a", "z", 100)};
    v.levels[5] = {Fake(2, 5, "a", "z", 100000)};
    v.levels[6] = {Fake(1, 6, "a", "z", 10000000)};
    CompactionOptions o = Universal(4);
    o.universal.min_merge_width = 3;  // the ratio pick (2 runs) is too narrow
    EXPECT_FALSE(PickUniversalCompaction(v, o));
    o.level0_file_num_compaction_trigger = 3;  // now the run count forces a merge
    const auto c = PickUniversalCompaction(v, o);
    ASSERT_TRUE(c);
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{4, 3}));

    CompactionsInProgress busy;
    busy.Add(*c);
    EXPECT_FALSE(PickUniversalCompaction(v, o, &busy));  // one at a time per column family
}

TEST(UniversalPickerTest, FullCompaction) {
    Version v;
    EXPECT_FALSE(UniversalFullCompaction(v));
    v.levels[6] = {Fake(1, 6, "a", "z", 100)};
    EXPECT_FALSE(UniversalFullCompaction(v));  // already one run in the last level
    v.levels[0] = {Fake(2, 0, "a", "z", 100)};
    const auto c = UniversalFullCompaction(v);
    ASSERT_TRUE(c);
    EXPECT_EQ(c->output_level, kNumLevels - 1);
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{2, 1}));
}

// ---------------------------------------------------------------------------
// DB
// ---------------------------------------------------------------------------

namespace {

Options UniversalOptions(bool background) {
    Options o;
    o.write_buffer_size = 8 * 1024;
    o.table_options.sync = false;
    o.table_options.block_size = 1024;
    o.compaction.style = CompactionStyle::kUniversal;
    o.compaction.level0_file_num_compaction_trigger = 4;
    o.compaction.target_file_size = 16 * 1024;
    o.use_background_thread = background;
    return o;
}

// Every level below L0 is one sorted run (disjoint, ordered tables) and the
// runs are ordered: the version checks that, and the reads below check the
// data.
void ExpectSameAs(DB& db, const std::map<std::string, std::string>& model, const ReadOptions& ro = {}) {
    std::map<std::string, std::string> seen;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) seen.emplace(std::string(it->key()), std::string(it->value()));
    EXPECT_EQ(seen, model);
}

class UniversalDbTest : public ::testing::TestWithParam<bool> {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }
    ScopedTempDir tmp_;
};

}  // namespace

TEST_P(UniversalDbTest, ModelCheckWithDeletesRangesAndReopen) {
    const Options o = UniversalOptions(GetParam());
    auto db = DB::Open(o, dir());
    std::map<std::string, std::string> model;
    std::mt19937 rng(7);
    uint64_t compactions = 0;
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 6000; ++i) {
            const int k = static_cast<int>(rng() % 2000);
            const auto op = static_cast<unsigned>(rng() % 100);
            if (op < 70) {
                const std::string v = "v" + std::to_string(round) + "_" + std::to_string(i) + std::string(40, 'x');
                db->Put({}, Key(k), v);
                model[Key(k)] = v;
            } else if (op < 97) {
                db->Delete({}, Key(k));
                model.erase(Key(k));
            } else {
                const int end = k + static_cast<int>(rng() % 30);
                db->DeleteRange({}, Key(k), Key(end));
                model.erase(model.lower_bound(Key(k)), model.lower_bound(Key(end)));
            }
        }
        db->WaitForBackgroundWork();
        compactions += db->GetCompactionStats().compactions;  // counted since Open
        ExpectSameAs(*db, model);
        for (int k = 0; k < 2000; k += 37) {
            const auto it = model.find(Key(k));
            EXPECT_EQ(db->Get({}, Key(k)), it == model.end() ? std::nullopt : std::optional(it->second)) << k;
        }
        db.reset();
        db = DB::Open(o, dir());
        ExpectSameAs(*db, model);
    }
    EXPECT_GT(compactions, 0u);
    // Once compactions have caught up, a universal column family holds at
    // most `trigger` runs. (Recovery just flushed the WAL into a new L0
    // run; in background mode its compaction may still be pending.)
    db->WaitForBackgroundWork();
    size_t runs = db->NumFilesAtLevel(0);
    for (int level = 1; level < kNumLevels; ++level) runs += db->NumFilesAtLevel(level) > 0 ? 1 : 0;
    EXPECT_LE(runs, 4u) << db->LevelSummary();
}

TEST_P(UniversalDbTest, SnapshotsSurviveUniversalCompactions) {
    auto db = DB::Open(UniversalOptions(GetParam()), dir());
    std::map<std::string, std::string> model;
    for (int i = 0; i < 1500; ++i) {
        db->Put({}, Key(i), "old" + std::string(50, 'o'));
        model[Key(i)] = "old" + std::string(50, 'o');
    }
    const auto snap = db->GetSnapshot();
    const std::map<std::string, std::string> at_snapshot = model;
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 1500; i += 2) db->Put({}, Key(i), "new" + std::to_string(round) + std::string(50, 'n'));
        for (int i = 1; i < 1500; i += 4) db->Delete({}, Key(i));
    }
    db->WaitForBackgroundWork();
    db->CompactRange(std::nullopt, std::nullopt);
    ReadOptions ro;
    ro.snapshot = snap->sequence();
    ExpectSameAs(*db, at_snapshot, ro);
    EXPECT_EQ(db->Get({}, Key(1)), std::nullopt);
    EXPECT_EQ(db->Get({}, Key(0)), "new3" + std::string(50, 'n'));
}

TEST_P(UniversalDbTest, CompactRangeLeavesOneRunInTheLastLevelAndDropsTombstones) {
    auto db = DB::Open(UniversalOptions(GetParam()), dir());
    for (int i = 0; i < 3000; ++i) db->Put({}, Key(i), std::string(60, 'v'));
    for (int i = 0; i < 3000; i += 2) db->Delete({}, Key(i));
    db->DeleteRange({}, Key(1000), Key(2000));
    db->CompactRange(std::nullopt, std::nullopt);
    for (int level = 0; level + 1 < kNumLevels; ++level) EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << level;
    EXPECT_GT(db->NumFilesAtLevel(kNumLevels - 1), 0u);
    size_t live = 0;
    auto it = db->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++live;
    EXPECT_EQ(live, 1000u);  // odd keys outside [1000, 2000)
    // Like leveled style, a second call rewrites the last level in place
    // (dropping what released snapshots pinned) and leaves one run.
    const auto before = db->GetCompactionStats().compactions;
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->GetCompactionStats().compactions, before + 1);
    for (int level = 0; level + 1 < kNumLevels; ++level) EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << level;
}

INSTANTIATE_TEST_SUITE_P(SyncAndBackground, UniversalDbTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "Background" : "Sync"; });

// Same random-overwrite workload in both styles: universal rewrites each
// byte fewer times.
TEST(UniversalVsLeveledTest, LowerWriteAmplification) {
    auto run = [](CompactionStyle style) {
        ScopedTempDir tmp;
        Options o = UniversalOptions(false);
        o.compaction.style = style;
        o.compaction.max_bytes_for_level_base = 32 * 1024;
        o.compaction.level_size_multiplier = 4;
        // Universal needs room for runs: with only 4 runs and data ~250x the
        // write buffer, the newest run absorbs flushes one at a time.
        o.compaction.level0_file_num_compaction_trigger = 8;
        auto db = DB::Open(o, tmp.path() / "db");
        std::mt19937 rng(3);
        for (int i = 0; i < 40000; ++i) db->Put({}, Key(static_cast<int>(rng() % 20000)), std::string(80, 'x'));
        db->WaitForBackgroundWork();
        const double user = static_cast<double>(db->GetWriteStats().wal_bytes);
        return static_cast<double>(db->GetCompactionStats().bytes_written) / user;
    };
    // Both at once: each is thousands of tiny flushes, slow where file
    // creation is (several minutes on the Windows CI runner).
    double leveled = 0;
    std::thread level_thread([&] { leveled = run(CompactionStyle::kLevel); });
    const double universal = run(CompactionStyle::kUniversal);
    level_thread.join();
    RecordProperty("leveled_compaction_write_amp", std::to_string(leveled));
    RecordProperty("universal_compaction_write_amp", std::to_string(universal));
    EXPECT_LT(universal, leveled) << "leveled " << leveled << " universal " << universal;
}

TEST(UniversalSwitchTest, StyleChangesAtRuntimeAndAcrossReopen) {
    ScopedTempDir tmp;
    Options o = UniversalOptions(true);
    o.compaction.style = CompactionStyle::kLevel;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    auto db = DB::Open(o, tmp.path() / "db");
    std::map<std::string, std::string> model;
    std::mt19937 rng(11);
    auto write = [&](int n, const std::string& tag) {
        for (int i = 0; i < n; ++i) {
            const std::string k = Key(static_cast<int>(rng() % 3000));
            const std::string v = tag + std::to_string(i) + std::string(40, 'y');
            db->Put({}, k, v);
            model[k] = v;
        }
        db->WaitForBackgroundWork();
        ExpectSameAs(*db, model);
    };
    write(8000, "leveled");
    EXPECT_GT(db->NumFilesAtLevel(1) + db->NumFilesAtLevel(2), 0u);

    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(db->DefaultColumnFamily());
    m.compaction.style = CompactionStyle::kUniversal;
    db->SetColumnFamilyOptions(db->DefaultColumnFamily(), m);
    write(8000, "universal");

    m.compaction.style = CompactionStyle::kLevel;
    db->SetColumnFamilyOptions(db->DefaultColumnFamily(), m);
    write(4000, "leveled-again");

    db.reset();
    o.compaction.style = CompactionStyle::kUniversal;  // the style is not stored: reopening may change it
    db = DB::Open(o, tmp.path() / "db");
    ExpectSameAs(*db, model);
    write(4000, "reopened");
}

TEST(UniversalColumnFamilyTest, OneFamilyUniversalNextToALeveledOne) {
    ScopedTempDir tmp;
    Options o = UniversalOptions(true);
    o.compaction.style = CompactionStyle::kLevel;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    auto db = DB::Open(o, tmp.path() / "db");
    ColumnFamilyOptions cfo;
    cfo.write_buffer_size = 8 * 1024;
    cfo.compaction = o.compaction;
    cfo.compaction.style = CompactionStyle::kUniversal;
    ColumnFamilyHandle* u = db->CreateColumnFamily("universal", cfo);
    for (int i = 0; i < 12000; ++i) {
        db->Put({}, Key(i % 4000), std::string(50, 'd'));
        db->Put({}, u, Key(i % 4000), std::string(50, 'u'));
    }
    db->WaitForBackgroundWork();
    const auto info = db->GetCompactionStats();
    EXPECT_GT(info.compactions, 0u);
    for (int i = 0; i < 4000; i += 97) {
        EXPECT_EQ(db->Get({}, Key(i)), std::string(50, 'd'));
        EXPECT_EQ(db->Get({}, u, Key(i)), std::string(50, 'u'));
    }
    db->CompactRange(u, std::nullopt, std::nullopt);
    for (int level = 0; level + 1 < kNumLevels; ++level) EXPECT_EQ(db->NumFilesAtLevel(level, u), 0u);
    EXPECT_GT(db->NumFilesAtLevel(kNumLevels - 1, u), 0u);
}
