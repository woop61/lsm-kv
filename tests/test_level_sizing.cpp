// Dynamic level sizing (CompactionOptions::level_compaction_dynamic_level_bytes)
// and periodic compaction (CompactionOptions::periodic_compaction_seconds):
// the level budgets and base level, level-0 compactions that skip unused
// levels and the conflict rule that keeps them safe beside other
// compactions, the periodic picker and the table write time in the
// manifest, then both end to end in a DB.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/compaction_filter.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

constexpr uint64_t kMiB = 1024 * 1024;

FileRef Fake(uint64_t number, int level, std::string_view lo, std::string_view hi, uint64_t size = 100,
             uint64_t creation_time = 0, uint64_t write_time = 0) {
    TableFileInfo f;
    f.number = number;
    f.file_size = size;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    f.creation_time = creation_time;
    f.write_time = write_time;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

FileRef ByNumber(const Version& v, int level, uint64_t number) {
    for (const FileRef& f : v.levels[static_cast<size_t>(level)]) {
        if (f->info.number == number) return f;
    }
    return nullptr;
}

std::vector<uint64_t> Numbers(const std::vector<FileRef>& files) {
    std::vector<uint64_t> out;
    for (const auto& f : files) out.push_back(f->info.number);
    return out;
}

CompactionOptions Dynamic() {
    CompactionOptions o;
    o.level_compaction_dynamic_level_bytes = true;
    return o;  // base 10 MiB, multiplier 10
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

uint64_t TotalSize(DB& db) { return std::stoull(*db.GetProperty("kv.total-sst-size")); }

int BaseLevel(DB& db) { return std::stoi(*db.GetProperty("kv.base-level")); }

}  // namespace

// ---------------------------------------------------------------------------
// Level budgets
// ---------------------------------------------------------------------------

TEST(LevelTargetsTest, StaticBudgetsGrowFromLevelOne) {
    CompactionOptions o;
    const LevelTargets t = ComputeLevelTargets(Version{}, o);
    EXPECT_EQ(t.base_level, 1);
    EXPECT_EQ(t.max_bytes[1], 10 * kMiB);
    EXPECT_EQ(t.max_bytes[3], 1000 * kMiB);
}

TEST(LevelTargetsTest, AnEmptyDatabaseCompactsLevelZeroIntoTheLastLevel) {
    const LevelTargets t = ComputeLevelTargets(Version{}, Dynamic());
    EXPECT_EQ(t.base_level, kNumLevels - 1);
}

TEST(LevelTargetsTest, BudgetsComeFromTheLastLevelUp) {
    Version v;
    v.levels[6] = {Fake(1, 6, "a", "z", 250 * kMiB)};
    v.SortAndCheck();
    const LevelTargets t = ComputeLevelTargets(v, Dynamic());
    // 250 MiB -> 25 MiB -> 2.5 MiB: the first budget within 10 MiB is the
    // base level.
    EXPECT_EQ(t.base_level, 4);
    EXPECT_EQ(t.max_bytes[6], 250 * kMiB);
    EXPECT_EQ(t.max_bytes[5], 25 * kMiB);
    EXPECT_EQ(t.max_bytes[4], 25 * kMiB / 10);

    // A last level within the base budget: level 0 goes straight there.
    Version small;
    small.levels[6] = {Fake(1, 6, "a", "z", 3 * kMiB)};
    small.SortAndCheck();
    EXPECT_EQ(ComputeLevelTargets(small, Dynamic()).base_level, 6);

    // Just over it: the base level's budget is kept above base / multiplier.
    Version tiny_base;
    tiny_base.levels[6] = {Fake(1, 6, "a", "z", 11 * kMiB)};
    tiny_base.SortAndCheck();
    const LevelTargets t2 = ComputeLevelTargets(tiny_base, Dynamic());
    EXPECT_EQ(t2.base_level, 5);
    EXPECT_GT(t2.max_bytes[5], kMiB);
}

TEST(LevelTargetsTest, HugeDatabasesUseEveryLevel) {
    Version v;
    v.levels[6] = {Fake(1, 6, "a", "z", uint64_t{50} * 1024 * 1024 * kMiB)};  // 50 TiB
    v.SortAndCheck();
    const LevelTargets t = ComputeLevelTargets(v, Dynamic());
    EXPECT_EQ(t.base_level, 1);
    EXPECT_GT(t.max_bytes[1], 10 * kMiB);  // level 1 then takes more than the base budget
}

TEST(LevelTargetsTest, LeftoversAboveTheBaseLevelScoreAndTheLastLevelNever) {
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "c", 1000)};
    v.levels[6] = {Fake(2, 6, "a", "z", 250 * kMiB)};
    v.SortAndCheck();
    const CompactionOptions o = Dynamic();
    EXPECT_GE(LevelScore(v, o, 1), 1.0);  // above base level 4: must move down
    EXPECT_EQ(LevelScore(v, o, 2), 0.0);  // empty
    EXPECT_EQ(LevelScore(v, o, 6), 0.0);

    // Static budgets: 1000 bytes in level 1 is nothing.
    EXPECT_LT(LevelScore(v, CompactionOptions{}, 1), 0.01);

    CompactPointers p{};
    auto c = PickCompaction(v, o, p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->level, 1);
    EXPECT_EQ(c->output_level, 2);
}

TEST(LevelTargetsTest, AnOverfullLevelPushesIntoTheOneBelow) {
    Version v;
    v.levels[4] = {Fake(1, 4, "a", "m", 2 * kMiB), Fake(2, 4, "n", "z", 2 * kMiB)};  // budget 2.5 MiB
    v.levels[5] = {Fake(3, 5, "a", "z", 20 * kMiB)};
    v.levels[6] = {Fake(4, 6, "a", "z", 250 * kMiB)};
    v.SortAndCheck();
    const CompactionOptions o = Dynamic();
    EXPECT_GT(LevelScore(v, o, 4), 1.5);
    EXPECT_LT(LevelScore(v, o, 5), 1.0);
    CompactPointers p{};
    auto c = PickCompaction(v, o, p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->level, 4);
    EXPECT_EQ(c->output_level, 5);
}

// ---------------------------------------------------------------------------
// Level 0 into the base level
// ---------------------------------------------------------------------------

TEST(LevelTargetsTest, LevelZeroSkipsEmptyLevelsButNeverOlderData) {
    Version v;
    v.levels[0] = {Fake(10, 0, "c", "f"), Fake(11, 0, "d", "e"), Fake(12, 0, "a", "b"), Fake(13, 0, "x", "y")};
    v.levels[2] = {Fake(1, 2, "e", "g")};  // left over above the base level
    v.levels[4] = {Fake(2, 4, "a", "c"), Fake(3, 4, "x", "z")};
    v.levels[6] = {Fake(4, 6, "a", "z", 250 * kMiB)};
    v.SortAndCheck();

    // Nothing in levels 1-3 overlaps "a".."b": straight into level 4.
    Compaction to_base = SetupCompaction(v, 0, {ByNumber(v, 0, 12)}, 4);
    EXPECT_EQ(Numbers(to_base.inputs[0]), (std::vector<uint64_t>{12}));
    EXPECT_EQ(to_base.output_level, 4);
    EXPECT_EQ(Numbers(to_base.inputs[1]), (std::vector<uint64_t>{2}));

    // "c".."f" (widened to table 11 inside it) overlaps the leftover in
    // level 2: newer data must not go below it, so the compaction stops
    // there.
    Compaction blocked = SetupCompaction(v, 0, {ByNumber(v, 0, 10)}, 4);
    EXPECT_EQ(Numbers(blocked.inputs[0]).size(), 2u);
    EXPECT_EQ(blocked.output_level, 2);
    EXPECT_EQ(Numbers(blocked.inputs[1]), (std::vector<uint64_t>{1}));

    // A single table with nothing to merge with moves without a rewrite.
    Version empty_base;
    empty_base.levels[0] = {Fake(20, 0, "m", "n")};
    empty_base.levels[6] = {Fake(4, 6, "a", "z", 250 * kMiB)};
    empty_base.SortAndCheck();
    Compaction move = SetupCompaction(empty_base, 0, empty_base.levels[0], 4);
    EXPECT_EQ(move.output_level, 4);
    EXPECT_TRUE(move.IsTrivialMove());

    // The picker uses the computed base level.
    CompactPointers p{};
    Version full = empty_base;
    full.levels[0] = {Fake(20, 0, "m", "n"), Fake(21, 0, "m", "n"), Fake(22, 0, "m", "n"), Fake(23, 0, "m", "n")};
    full.SortAndCheck();
    auto c = PickCompaction(full, Dynamic(), p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->level, 0);
    EXPECT_EQ(c->output_level, 4);
}

TEST(LevelTargetsTest, ACompactionThatSkipsLevelsConflictsWithWritesIntoThem) {
    Version v;
    v.levels[0] = {Fake(10, 0, "c", "f")};
    v.levels[1] = {Fake(1, 1, "a", "z")};
    v.levels[6] = {Fake(4, 6, "a", "z", 250 * kMiB)};
    v.SortAndCheck();

    // Level 1 -> 2 is running over "a".."z" (its outputs land in level 2).
    CompactionsInProgress busy;
    Compaction l1 = SetupCompaction(v, 1, v.levels[1]);
    busy.Add(l1);

    // Level 0 -> 4 over "c".."f" would pass over level 2 while older data
    // lands there: not now.
    Version after = v;
    after.levels[1].clear();
    after.SortAndCheck();
    Compaction skip = SetupCompaction(after, 0, after.levels[0], 4);
    ASSERT_EQ(skip.output_level, 4);
    EXPECT_TRUE(busy.Conflicts(skip));

    // Outside its range, or into levels below it, there is no conflict.
    Version elsewhere;
    elsewhere.levels[4] = {Fake(30, 4, "zz", "zzz")};
    elsewhere.SortAndCheck();
    Compaction deeper = SetupCompaction(elsewhere, 4, elsewhere.levels[4]);
    EXPECT_FALSE(busy.Conflicts(deeper));
    Compaction l3;
    l3.level = 3;
    l3.output_level = 4;
    l3.inputs[0] = {Fake(31, 3, "c", "d")};
    EXPECT_FALSE(busy.Conflicts(l3));
    busy.Add(l3);
    EXPECT_TRUE(busy.Conflicts(skip));  // now also writes into level 4 over "c".."d"
    busy.Remove(l1);
    EXPECT_TRUE(busy.Conflicts(skip));
    busy.Remove(l3);
    EXPECT_FALSE(busy.Conflicts(skip));
}

// ---------------------------------------------------------------------------
// Periodic compaction: picker and manifest
// ---------------------------------------------------------------------------

TEST(PeriodicCompactionTest, PicksTheTableWrittenLongestAgoAndNeverMovesIt) {
    CompactionOptions o;
    o.periodic_compaction_seconds = 100;
    Version v;
    v.levels[0] = {Fake(10, 0, "x", "y", 100, 950)};
    v.levels[1] = {Fake(1, 1, "a", "c", 100, 500, 900), Fake(2, 1, "d", "f", 100, 800)};
    v.levels[3] = {Fake(3, 3, "a", "z", 100, 300, 990)};
    v.SortAndCheck();

    EXPECT_FALSE(PickPeriodicCompaction(v, o, 850).has_value());  // nothing written before 750
    EXPECT_FALSE(PickPeriodicCompaction(v, CompactionOptions{}, 1 << 30).has_value());  // off

    // At 1000: table 2 (written at 800) and table 1 (rewritten at 900,
    // though its data is from 500) are due; 2 is older.
    auto c = PickPeriodicCompaction(v, o, 1000);
    ASSERT_TRUE(c.has_value());
    EXPECT_TRUE(c->periodic);
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{2}));
    EXPECT_EQ(c->output_level, 2);
    EXPECT_FALSE(c->IsTrivialMove());  // nothing in level 2, but it must be rewritten

    // Busy tables are skipped.
    CompactionsInProgress busy;
    busy.Add(*c);
    auto next = PickPeriodicCompaction(v, o, 1000, &busy);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(Numbers(next->inputs[0]), (std::vector<uint64_t>{1}));

    // Later, table 10 (level 0, written at 950) goes into level 1 like any
    // level-0 compaction, and table 3, in the deepest level, is rewritten in
    // place.
    busy.Add(*next);
    auto l0 = PickPeriodicCompaction(v, o, 1095, &busy);
    ASSERT_TRUE(l0.has_value());
    EXPECT_EQ(Numbers(l0->inputs[0]), (std::vector<uint64_t>{10}));
    EXPECT_EQ(l0->output_level, 1);
    busy.Add(*l0);
    auto in_place = PickPeriodicCompaction(v, o, 1095, &busy);
    ASSERT_TRUE(in_place.has_value());
    EXPECT_EQ(Numbers(in_place->inputs[0]), (std::vector<uint64_t>{3}));
    EXPECT_EQ(in_place->level, 3);
    EXPECT_EQ(in_place->output_level, 3);
    EXPECT_TRUE(in_place->periodic);
}

TEST(PeriodicCompactionTest, TablesWithoutATimeAreLeftAlone) {
    CompactionOptions o;
    o.periodic_compaction_seconds = 10;
    Version v;
    v.levels[2] = {Fake(1, 2, "a", "z")};
    v.SortAndCheck();
    EXPECT_FALSE(PickPeriodicCompaction(v, o, 1 << 30).has_value());
}

TEST(PeriodicCompactionTest, WriteTimeRoundTripsThroughTheManifest) {
    VersionEdit edit;
    TableFileInfo f;
    f.number = 7;
    f.file_size = 10;
    f.level = 2;
    f.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    f.largest = InternalKey("b", 1, ValueType::kTypeValue);
    f.creation_time = 1000;
    f.write_time = 2000;
    edit.AddFile(f);
    TableFileInfo plain = f;
    plain.number = 8;
    plain.write_time = 0;
    edit.AddFile(plain);
    const std::string encoded = edit.Encode();
    const VersionEdit decoded = VersionEdit::Decode(encoded);
    ASSERT_EQ(decoded.new_files.size(), 2u);
    EXPECT_EQ(decoded.new_files[0].write_time, 2000u);
    EXPECT_EQ(decoded.new_files[0].creation_time, 1000u);
    EXPECT_EQ(decoded.new_files[1].write_time, 0u);
    EXPECT_EQ(decoded, edit);

    // A write time for another file, or zero, is corruption.
    std::string bad = encoded;
    bad += static_cast<char>(VersionEdit::kFileWriteTime);
    bad += static_cast<char>(9);  // file 9 isn't the last new file
    bad += static_cast<char>(1);
    EXPECT_THROW((void)VersionEdit::Decode(bad), ManifestCorruptionError);
}

// ---------------------------------------------------------------------------
// End to end
// ---------------------------------------------------------------------------

namespace {

class LevelSizingDbTest : public ::testing::TestWithParam<bool> {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }

    // Small budgets so well under a MiB of data spreads over several levels
    // with few flushes and compactions (each syncs the manifest, which is
    // slow on Windows).
    Options SmallOptions(bool dynamic) {
        Options o;
        o.create_if_missing = true;
        o.use_background_thread = GetParam();
        o.write_buffer_size = 64 * 1024;
        o.compaction.max_bytes_for_level_base = 32 * 1024;
        o.compaction.level_size_multiplier = 4;
        o.compaction.target_file_size = 32 * 1024;
        o.compaction.level_compaction_dynamic_level_bytes = dynamic;
        o.table_options.compression = sstable::CompressionType::kNone;
        o.table_options.sync = false;  // hundreds of flushes and compactions (Windows syncs are slow)
        o.now_seconds = [clock = clock_] { return clock->load(); };
        return o;
    }

    // Writes `rounds` rounds of overwrites of `keys` keys; returns the
    // expected contents.
    static std::map<std::string, std::string> Overwrite(DB& db, int keys, int rounds, uint32_t seed) {
        std::map<std::string, std::string> expected;
        std::mt19937 rng(seed);
        for (int r = 0; r < rounds; ++r) {
            for (int i = 0; i < keys; ++i) {
                const int k = static_cast<int>(rng() % static_cast<uint32_t>(keys));
                std::string value = std::to_string(r) + std::string(100, static_cast<char>('a' + r % 26));
                db.Put({}, Key(k), value);
                expected[Key(k)] = std::move(value);
            }
        }
        return expected;
    }

    static void ExpectContents(DB& db, const std::map<std::string, std::string>& expected) {
        auto it = db.NewIterator({});
        auto e = expected.begin();
        for (it->SeekToFirst(); it->Valid(); it->Next(), ++e) {
            ASSERT_NE(e, expected.end());
            ASSERT_EQ(it->key(), e->first);
            ASSERT_EQ(it->value(), e->second);
        }
        EXPECT_EQ(e, expected.end());
    }

    std::shared_ptr<std::atomic<uint64_t>> clock_ = std::make_shared<std::atomic<uint64_t>>(1'000'000);
    ScopedTempDir tmp_;
};

}  // namespace

TEST_P(LevelSizingDbTest, DataSettlesInTheLastLevelsWithLittleSpaceOverhead) {
    auto db = DB::Open(SmallOptions(true), dir());
    const auto expected = Overwrite(*db, 6000, 4, 1);
    db->Flush();
    db->WaitForBackgroundWork();

    const int base = BaseLevel(*db);
    EXPECT_GT(base, 1) << *db->GetProperty("kv.levels");
    EXPECT_LT(base, kNumLevels - 1) << *db->GetProperty("kv.levels");
    for (int level = 1; level < base; ++level) {
        EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << "level " << level << "\n" << *db->GetProperty("kv.levels");
    }
    EXPECT_GT(db->NumFilesAtLevel(kNumLevels - 1), 0u);
    // Most of the data is in the last level.
    EXPECT_GT(db->BytesAtLevel(kNumLevels - 1), TotalSize(*db) * 6 / 10) << *db->GetProperty("kv.levels");
    ExpectContents(*db, expected);

    // Still holds after reopening (the targets come from the version).
    db.reset();
    db = DB::Open(SmallOptions(true), dir());
    EXPECT_EQ(BaseLevel(*db), base);
    ExpectContents(*db, expected);
}

TEST_P(LevelSizingDbTest, UsesLessSpaceThanStaticBudgetsForTheSameData) {
    uint64_t sizes[2] = {};
    uint64_t live[2] = {};
    uint64_t sorted_bytes = 0;  // dynamic, outside level 0
    for (const bool dynamic : {false, true}) {
        const fs::path path = tmp_.path() / (dynamic ? "dynamic" : "static");
        auto db = DB::Open(SmallOptions(dynamic), path);
        const auto expected = Overwrite(*db, 6000, 5, 7);
        db->Flush();
        db->WaitForBackgroundWork();
        sizes[dynamic ? 1 : 0] = TotalSize(*db);
        if (dynamic) sorted_bytes = TotalSize(*db) - db->BytesAtLevel(0);
        ExpectContents(*db, expected);
        db->CompactRange(std::nullopt, std::nullopt);  // only live data left
        live[dynamic ? 1 : 0] = TotalSize(*db);
    }
    // About 700 KB of live data (6000 keys x ~120 bytes). Sized from the
    // bottom up, the levels above the last one hold at most 1/4 + 1/16 +
    // ... = 1/3 of it with multiplier 4, so outside level 0 (which holds up
    // to three memtables' worth here) the database stays within ~4/3 of its
    // live data. (Measured: 1.25-1.3.)
    EXPECT_LT(sorted_bytes, live[1] * 7 / 5) << "dynamic " << sizes[1] << ", live " << live[1];
    // With the background thread, which tables get merged when depends on
    // timing, and so does the static layout's size (on a slow disk it can
    // come out smaller); the synchronous run is deterministic.
    if (!GetParam()) {
        EXPECT_LT(sizes[1], sizes[0]) << "static " << sizes[0] << ", dynamic " << sizes[1];
    }
}

TEST_P(LevelSizingDbTest, SwitchingOnMovesExistingDataDown) {
    auto db = DB::Open(SmallOptions(false), dir());
    const auto expected = Overwrite(*db, 4000, 2, 3);
    db->Flush();
    db->WaitForBackgroundWork();
    // Static budgets keep the data in the top levels.
    ASSERT_GT(db->NumFilesAtLevel(1) + db->NumFilesAtLevel(2), 0u) << *db->GetProperty("kv.levels");
    ASSERT_EQ(db->NumFilesAtLevel(kNumLevels - 1), 0u) << *db->GetProperty("kv.levels");
    EXPECT_EQ(BaseLevel(*db), 1);

    MutableOptions m = db->GetMutableOptions();
    m.compaction.level_compaction_dynamic_level_bytes = true;
    db->SetOptions(m);
    db->Put({}, "trigger", "x");  // background work is woken by writes
    db->Flush();
    db->WaitForBackgroundWork();

    const int base = BaseLevel(*db);
    EXPECT_GT(base, 2);
    for (int level = 1; level < base; ++level) {
        EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << *db->GetProperty("kv.levels");
    }
    EXPECT_GT(db->NumFilesAtLevel(kNumLevels - 1), 0u) << *db->GetProperty("kv.levels");
    auto with_trigger = expected;
    with_trigger["trigger"] = "x";
    ExpectContents(*db, with_trigger);

    // And back: static budgets accept data anywhere.
    m.compaction.level_compaction_dynamic_level_bytes = false;
    db->SetOptions(m);
    db->Put({}, "trigger", "y");
    db->Flush();
    db->WaitForBackgroundWork();
    with_trigger["trigger"] = "y";
    ExpectContents(*db, with_trigger);
}

TEST_P(LevelSizingDbTest, ManualCompactionGoesStraightToTheBaseLevel) {
    auto o = SmallOptions(true);
    o.disable_auto_compactions = true;
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "v");
    db->Flush();
    ASSERT_EQ(db->NumFilesAtLevel(0), 1u);
    db->CompactLevel(0);  // empty database: the base level is the last
    EXPECT_EQ(db->NumFilesAtLevel(0), 0u);
    EXPECT_EQ(db->NumFilesAtLevel(kNumLevels - 1), 1u) << *db->GetProperty("kv.levels");

    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "w");
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->NumFilesAtLevel(kNumLevels - 1), 1u) << *db->GetProperty("kv.levels");
    for (int level = 0; level < kNumLevels - 1; ++level) EXPECT_EQ(db->NumFilesAtLevel(level), 0u);
    EXPECT_EQ(*db->Get({}, Key(5)), "w");
}

TEST_P(LevelSizingDbTest, PeriodicCompactionLetsAFilterReachUntouchedData) {
    // Values expire at clock + 50 s; nothing is written afterwards, so only
    // periodic compaction gets the TTL filter to run over them.
    auto o = SmallOptions(true);
    auto clock = clock_;
    o.compaction_filter = std::make_shared<TtlCompactionFilter>([clock] { return clock->load(); });
    o.periodic_work_interval = std::chrono::milliseconds(20);
    o.compaction.periodic_compaction_seconds = 100;
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 2000; ++i) {
        db->Put({}, Key(i), ttl::Wrap(std::string(100, 'v'), clock_->load() + 50));
    }
    db->Put({}, "keep", ttl::Wrap("forever", 0));
    db->Flush();
    db->WaitForBackgroundWork();
    ASSERT_GT(TotalSize(*db), 100u * 1000);

    clock_->fetch_add(200);  // past the TTL and the period
    if (GetParam()) {
        // The timer wakes the background thread with no write at all.
        for (int i = 0; i < 500 && TotalSize(*db) > 50u * 1000; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    } else {
        db->Put({}, "keep2", "x");  // synchronous mode: work runs on writes
        db->Flush();
    }
    db->WaitForBackgroundWork();
    EXPECT_LT(TotalSize(*db), 50u * 1000) << *db->GetProperty("kv.levels");
    EXPECT_FALSE(db->Get({}, Key(7)).has_value());
    EXPECT_EQ(ttl::Unwrap(*db->Get({}, "keep")), "forever");

    // Rewritten tables are not due again until the period passes once more.
    const auto stats = db->GetCompactionStats();
    db->Put({}, "more", "x");
    db->Flush();
    db->WaitForBackgroundWork();
    EXPECT_LE(db->GetCompactionStats().compactions, stats.compactions + 1);

    // Reopening keeps the write times (no rewrite storm on open).
    db.reset();
    db = DB::Open(o, dir());
    const auto before = db->GetCompactionStats().compactions;
    db->Put({}, "after-reopen", "x");
    db->Flush();
    db->WaitForBackgroundWork();
    EXPECT_LE(db->GetCompactionStats().compactions, before + 1);
}

INSTANTIATE_TEST_SUITE_P(Threading, LevelSizingDbTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "Background" : "Synchronous"; });

// ---------------------------------------------------------------------------
// max_compaction_bytes and max_grandparent_overlap_bytes
// ---------------------------------------------------------------------------

TEST(CompactionLimitsTest, Level0PickOverTheCapTakesItsOldestTables) {
    Version v;
    // Newest first: 14 .. 10, every one overlapping [a, z] in level 1.
    for (uint64_t n = 10; n <= 14; ++n) v.levels[0].push_back(Fake(n, 0, "a", "z", 4 * kMiB));
    v.levels[1] = {Fake(1, 1, "a", "m", 8 * kMiB), Fake(2, 1, "n", "z", 8 * kMiB)};
    v.SortAndCheck();
    CompactionOptions o;
    o.level0_file_num_compaction_trigger = 4;
    o.max_bytes_for_level_base = 1024 * kMiB;
    CompactPointers pointers;

    o.max_compaction_bytes = UINT64_MAX;
    auto all = PickCompaction(v, o, pointers);
    ASSERT_TRUE(all.has_value());
    EXPECT_EQ(all->inputs[0].size(), 5u);
    EXPECT_FALSE(all->capped);

    // 16 MiB of level 1 + 4 MiB per level 0 table: 28 MiB fits the oldest 3.
    o.max_compaction_bytes = 28 * kMiB;
    auto capped = PickCompaction(v, o, pointers);
    ASSERT_TRUE(capped.has_value());
    auto nums = Numbers(capped->inputs[0]);
    std::sort(nums.begin(), nums.end());
    EXPECT_EQ(nums, (std::vector<uint64_t>{10, 11, 12}));
    EXPECT_EQ(capped->inputs[1].size(), 2u);
    EXPECT_TRUE(capped->capped);
    EXPECT_LE(capped->InputBytes(), 28 * kMiB);

    // Below even one table and its overlaps: the oldest still goes.
    o.max_compaction_bytes = 1 * kMiB;
    auto one = PickCompaction(v, o, pointers);
    ASSERT_TRUE(one.has_value());
    EXPECT_EQ(Numbers(one->inputs[0]), std::vector<uint64_t>{10});

    // The default (25 x target_file_size = 50 MiB) leaves this pick whole.
    o.max_compaction_bytes = 0;
    EXPECT_EQ(PickCompaction(v, o, pointers)->inputs[0].size(), 5u);
}

TEST(CompactionLimitsTest, OutputsAreCutWhereTheyOverlapTooMuchOfTheLevelBelow) {
    auto run = [](uint64_t limit) {
        ScopedTempDir dir;
        Options o;
        o.table_options.sync = false;
        o.use_background_thread = false;
        o.disable_auto_compactions = true;
        o.info_log = std::make_shared<NullLogger>();
        o.compaction.target_file_size = 64 * kMiB;  // only the overlap cuts
        o.compaction.max_grandparent_overlap_bytes = limit;
        auto db = DB::Open(o, dir.path() / "db");
        // Ten disjoint tables in level 2.
        for (int part = 0; part < 10; ++part) {
            for (int i = part * 200; i < (part + 1) * 200; ++i) db->Put({}, Key(i), std::string(100, 'o'));
            db->Flush();
            std::vector<uint64_t> l0;
            for (const auto& t : db->GetLiveTables()) {
                if (t.level == 0) l0.push_back(t.number);
            }
            db->CompactFiles(l0, 2);
        }
        // All of it again, compacted into level 1.
        for (int i = 0; i < 2000; ++i) db->Put({}, Key(i), std::string(100, 'n'));
        db->Flush();
        std::vector<uint64_t> l0;
        for (const auto& t : db->GetLiveTables()) {
            if (t.level == 0) l0.push_back(t.number);
        }
        db->CompactFiles(l0, 1);
        std::vector<LiveTableInfo> l1;
        std::vector<LiveTableInfo> l2;
        for (const auto& t : db->GetLiveTables()) (t.level == 1 ? l1 : l2).push_back(t);
        EXPECT_EQ(l2.size(), 10u);
        // How much of level 2 each level 1 table overlaps.
        uint64_t worst = 0;
        for (const auto& t : l1) {
            uint64_t overlap = 0;
            for (const auto& g : l2) {
                if (!(g.largest_key < t.smallest_key) && !(t.largest_key < g.smallest_key)) overlap += g.file_size;
            }
            worst = std::max(worst, overlap);
        }
        for (int i = 0; i < 2000; i += 37) EXPECT_EQ(db->Get({}, Key(i)), std::string(100, 'n'));
        return std::tuple{l1.size(), worst, l2.front().file_size, db->GetCompactionStats().grandparent_cuts};
    };
    const auto [whole_tables, whole_worst, l2_size, whole_cuts] = run(UINT64_MAX);
    EXPECT_EQ(whole_tables, 1u);
    EXPECT_EQ(whole_cuts, 0u);
    const auto [cut_tables, cut_worst, l2_size2, cuts] = run(2 * l2_size);
    EXPECT_GE(cut_tables, 3u);
    EXPECT_GT(cuts, 0u);
    // Past the limit only once the key moves beyond a table: at most the
    // limit, the table being passed and the one the key falls into.
    EXPECT_LE(cut_worst, 4 * l2_size2);
    EXPECT_LT(cut_worst, whole_worst);
}
