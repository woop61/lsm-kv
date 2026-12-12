// DB-level compaction tests: automatic and manual compaction, snapshots,
// level invariants, persistence of levels, and crashes at every step of the
// compaction commit protocol.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/manifest.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

struct SimulatedCrash : std::runtime_error {
    SimulatedCrash() : std::runtime_error("simulated crash") {}
};

std::function<void(std::string_view)> CrashAt(std::string point, int nth = 1) {
    auto count = std::make_shared<int>(0);
    return [point = std::move(point), nth, count](std::string_view p) {
        if (p == point && ++*count == nth) throw SimulatedCrash();
    };
}

// Small sizes so a few hundred KB of data spreads over several levels.
Options SmallOptions() {
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    // Level shapes depend on file sizes; the test values are very
    // compressible, so keep sizes predictable.
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.level0_file_num_compaction_trigger = 4;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.compaction.target_file_size = 16 * 1024;
    // Deterministic: compactions finish before Flush()/Put() return. The
    // background-thread variants live in test_db_background.cpp, plus the
    // model tests below that switch it back on.
    o.use_background_thread = false;
    return o;
}

class DBCompactionTest : public ::testing::Test {
protected:
    const fs::path& dir() const { return tmp_.path(); }

    void Open(Options options = {}) { db_ = DB::Open(options, dir()); }
    void Close() { db_.reset(); }
    void Reopen(Options options = {}) {
        Close();
        Open(std::move(options));
    }

    void Put(std::string_view k, std::string_view v) { db_->Put({}, k, v); }
    void Del(std::string_view k) { db_->Delete({}, k); }
    std::optional<std::string> Get(std::string_view k, std::optional<SequenceNumber> snap = std::nullopt) {
        ReadOptions ro;
        ro.snapshot = snap;
        return db_->Get(ro, k);
    }

    // Every entry stored in live tables.
    uint64_t TotalTableEntries() const {
        uint64_t n = 0;
        for (const auto& info : db_->LiveTableInfos()) {
            auto t = sstable::Table::Open(sstable::TableFileName(dir(), info.number));
            auto it = t->NewIterator();
            for (it.SeekToFirst(); it.Valid(); it.Next()) ++n;
        }
        return n;
    }

    std::set<uint64_t> TablesOnDisk() const {
        std::set<uint64_t> out;
        for (const auto& e : fs::directory_iterator(dir())) {
            const auto name = e.path().filename().string();
            if (name.ends_with(".sst")) out.insert(std::stoull(name));
        }
        return out;
    }

    void ExpectNoGarbage() const {
        const auto live = db_->TableFileNumbers();
        EXPECT_EQ(TablesOnDisk(), std::set<uint64_t>(live.begin(), live.end()));
        for (const auto& e : fs::directory_iterator(dir())) {
            EXPECT_FALSE(e.path().filename().string().ends_with(".tmp")) << e.path();
        }
    }

    // Levels >= 1 hold disjoint, sorted tables; every table's level is valid.
    void ExpectLevelInvariants() const {
        std::map<int, std::vector<TableFileInfo>> by_level;
        for (const auto& info : db_->LiveTableInfos()) {
            ASSERT_GE(info.level, 0);
            ASSERT_LT(info.level, kNumLevels);
            by_level[info.level].push_back(info);
        }
        for (const auto& [level, files] : by_level) {
            if (level == 0) continue;
            for (size_t i = 1; i < files.size(); ++i) {
                EXPECT_LT(files[i - 1].largest.user_key(), files[i].smallest.user_key())
                        << "overlap in level " << level;
            }
        }
    }

    void ExpectMatches(const std::map<std::string, std::string>& model, int key_space, const char* prefix) {
        for (int k = 0; k < key_space; ++k) {
            const std::string key = prefix + std::to_string(k);
            auto it = model.find(key);
            ASSERT_EQ(Get(key), it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << key;
        }
    }

    ScopedTempDir tmp_;
    std::unique_ptr<DB> db_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Automatic compaction
// ---------------------------------------------------------------------------

TEST_F(DBCompactionTest, LevelZeroTriggerCompactsIntoLevelOne) {
    Options o = SmallOptions();
    Open(o);
    for (int f = 0; f < 3; ++f) {
        Put("key" + std::to_string(f), "v" + std::to_string(f));
        Put("shared", "v" + std::to_string(f));
        db_->Flush();
    }
    EXPECT_EQ(db_->NumFilesAtLevel(0), 3u);
    EXPECT_EQ(db_->GetCompactionStats().compactions, 0u);

    Put("key3", "v3");
    Put("shared", "v3");
    db_->Flush();  // 4th L0 table -> compaction
    EXPECT_EQ(db_->NumFilesAtLevel(0), 0u);
    EXPECT_EQ(db_->NumFilesAtLevel(1), 1u);
    const auto stats = db_->GetCompactionStats();
    EXPECT_EQ(stats.compactions, 1u);
    EXPECT_EQ(stats.entries_dropped, 3u);  // three old versions of "shared"
    EXPECT_GT(stats.bytes_read, 0u);
    EXPECT_GT(stats.bytes_written, 0u);
    for (int f = 0; f < 4; ++f) EXPECT_EQ(Get("key" + std::to_string(f)), "v" + std::to_string(f));
    EXPECT_EQ(Get("shared"), "v3");
    ExpectNoGarbage();
}

TEST_F(DBCompactionTest, DisableAutoCompactionsKeepsLevelZero) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    for (int f = 0; f < 8; ++f) {
        Put("k" + std::to_string(f), "v");
        db_->Flush();
    }
    EXPECT_EQ(db_->NumFilesAtLevel(0), 8u);
    EXPECT_EQ(db_->GetCompactionStats().compactions, 0u);
}

TEST_F(DBCompactionTest, SustainedWritesSpreadAcrossLevelsAndStayCorrect) {
    Options o = SmallOptions();
    o.use_background_thread = true;
    Open(o);
    std::mt19937 rng(1234);
    std::map<std::string, std::string> model;
    for (int i = 0; i < 30000; ++i) {
        const std::string key = "key" + std::to_string(rng() % 3000);
        if (rng() % 10 == 0) {
            Del(key);
            model.erase(key);
        } else {
            std::string value = std::to_string(i) + std::string(rng() % 60, 'x');
            Put(key, value);
            model[key] = std::move(value);
        }
    }
    db_->WaitForBackgroundWork();
    const auto stats = db_->GetCompactionStats();
    EXPECT_GT(stats.compactions, 3u);
    EXPECT_GT(stats.entries_dropped, 0u);
    EXPECT_GT(db_->NumFilesAtLevel(2) + db_->NumFilesAtLevel(3), 0u) << db_->LevelSummary();
    EXPECT_LT(db_->NumFilesAtLevel(0), static_cast<size_t>(o.compaction.level0_file_num_compaction_trigger));
    for (int level = 1; level < kNumLevels - 1; ++level) {
        EXPECT_LE(db_->BytesAtLevel(level), MaxBytesForLevel(o.compaction, level)) << "level " << level;
    }
    ExpectLevelInvariants();
    ExpectMatches(model, 3000, "key");
    ExpectNoGarbage();

    // Levels are persisted in the manifest. (Flush first: on reopen the
    // WAL would otherwise become a new L0 table.)
    db_->Flush();
    db_->WaitForBackgroundWork();
    const std::string summary = db_->LevelSummary();
    const auto infos = db_->LiveTableInfos();
    Reopen(o);
    EXPECT_EQ(db_->LevelSummary(), summary);
    EXPECT_EQ(db_->LiveTableInfos(), infos);
    ExpectMatches(model, 3000, "key");
}

TEST_F(DBCompactionTest, RandomOpsWithReopensMatchModel) {
    Options o = SmallOptions();
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    o.use_background_thread = true;
    Open(o);
    std::mt19937 rng(99);
    std::map<std::string, std::string> model;
    for (int i = 0; i < 25000; ++i) {
        const std::string key = "k" + std::to_string(rng() % 1000);
        const auto op = rng() % 1000;
        if (op == 0) {
            Reopen(o);
        } else if (op < 4) {
            db_->Flush();
        } else if (op < 5) {
            db_->CompactRange(std::nullopt, std::nullopt);
        } else if (op < 6) {
            const std::string a = "k" + std::to_string(rng() % 1000);
            const std::string b = "k" + std::to_string(rng() % 1000);
            db_->CompactRange(std::min(a, b), std::max(a, b));
        } else if (op < 200) {
            Del(key);
            model.erase(key);
        } else {
            std::string value = std::to_string(i) + std::string(rng() % 120, 'v');
            Put(key, value);
            model[key] = std::move(value);
        }
        if (i % 5000 == 0) ExpectMatches(model, 1000, "k");
    }
    ExpectLevelInvariants();
    ExpectMatches(model, 1000, "k");
    Reopen(o);
    ExpectMatches(model, 1000, "k");
    ExpectNoGarbage();
}

// ---------------------------------------------------------------------------
// Manual compaction and what it drops
// ---------------------------------------------------------------------------

TEST_F(DBCompactionTest, CompactRangeRemovesOverwritesAndTombstones) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    for (int round = 0; round < 3; ++round) {
        for (int k = 0; k < 100; ++k) Put("k" + std::to_string(k), "r" + std::to_string(round));
        db_->Flush();
    }
    for (int k = 0; k < 50; ++k) Del("k" + std::to_string(k));
    db_->Flush();
    EXPECT_EQ(TotalTableEntries(), 350u);

    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db_->NumFilesAtLevel(0), 0u);
    EXPECT_EQ(TotalTableEntries(), 50u);  // only the live k50..k99
    for (int k = 0; k < 100; ++k) {
        EXPECT_EQ(Get("k" + std::to_string(k)), k < 50 ? std::nullopt : std::optional<std::string>("r2"));
    }
    ExpectNoGarbage();
}

TEST_F(DBCompactionTest, CompactRangeOnlyTouchesTheRange) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    Put("a", "1");
    db_->Flush();
    Put("m", "1");
    db_->Flush();
    Put("z", "1");
    db_->Flush();
    db_->CompactRange("l", "n");
    EXPECT_EQ(db_->NumFilesAtLevel(0), 2u);
    EXPECT_EQ(db_->NumFilesAtLevel(1), 1u);
    EXPECT_EQ(db_->GetCompactionStats().trivial_moves, 1u);
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("m"), "1");
    EXPECT_EQ(Get("z"), "1");
}

TEST_F(DBCompactionTest, CompactRangeOnEmptyDatabaseIsANoOp) {
    Open(SmallOptions());
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db_->NumTableFiles(), 0u);
    EXPECT_EQ(db_->LevelSummary(), "0");
}

TEST_F(DBCompactionTest, TrivialMoveKeepsTheSameFile) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    Put("a", "1");
    Put("b", "2");
    db_->Flush();
    const auto before = db_->TableFileNumbers();
    ASSERT_EQ(before.size(), 1u);
    db_->CompactLevel(0);
    db_->CompactLevel(1);
    EXPECT_EQ(db_->TableFileNumbers(), before);  // same file, new level
    EXPECT_EQ(db_->NumFilesAtLevel(2), 1u);
    EXPECT_EQ(db_->GetCompactionStats().trivial_moves, 2u);
    EXPECT_EQ(db_->GetCompactionStats().compactions, 0u);
    Reopen(o);
    EXPECT_EQ(db_->NumFilesAtLevel(2), 1u);
    EXPECT_EQ(Get("a"), "1");
}

TEST_F(DBCompactionTest, TombstoneSurvivesUntilItReachesTheOldData) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    // "k" lives in L2.
    Put("k", "old");
    Put("x", "x");
    db_->Flush();
    db_->CompactLevel(0);
    db_->CompactLevel(1);
    ASSERT_EQ(db_->LevelSummary(), "0 0 1");
    // L1 covers [a, z] so the next L0 compaction really merges.
    Put("a", "a");
    Put("z", "z");
    db_->Flush();
    db_->CompactLevel(0);
    ASSERT_EQ(db_->LevelSummary(), "0 1 1");

    Del("k");
    db_->Flush();
    db_->CompactLevel(0);  // L0 + L1 -> L1; L2 still holds k=old
    EXPECT_EQ(db_->GetCompactionStats().compactions, 1u);
    EXPECT_EQ(Get("k"), std::nullopt);
    EXPECT_EQ(TotalTableEntries(), 5u);  // a, z, k-tombstone in L1; k, x in L2
    Reopen(o);
    EXPECT_EQ(Get("k"), std::nullopt);

    db_->CompactLevel(1);  // tombstone meets the value: both go
    EXPECT_EQ(Get("k"), std::nullopt);
    EXPECT_EQ(TotalTableEntries(), 3u);
    EXPECT_EQ(db_->LevelSummary(), "0 0 1");
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

TEST_F(DBCompactionTest, SnapshotSurvivesCompaction) {
    Options o = SmallOptions();
    Open(o);
    Put("k", "v1");
    Put("gone", "here");
    auto snap = db_->GetSnapshot();
    EXPECT_EQ(db_->NumLiveSnapshots(), 1u);
    Put("k", "v2");
    Del("gone");
    db_->CompactRange(std::nullopt, std::nullopt);

    EXPECT_EQ(Get("k", snap->sequence()), "v1");
    EXPECT_EQ(Get("gone", snap->sequence()), "here");
    EXPECT_EQ(Get("k"), "v2");
    EXPECT_EQ(Get("gone"), std::nullopt);
    EXPECT_EQ(TotalTableEntries(), 4u);

    snap.reset();
    EXPECT_EQ(db_->NumLiveSnapshots(), 0u);
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(TotalTableEntries(), 1u);  // k=v2
    EXPECT_EQ(Get("k"), "v2");
}

TEST_F(DBCompactionTest, ManySnapshotsEachSeeTheirOwnState) {
    Options o = SmallOptions();
    Open(o);
    std::vector<std::pair<std::shared_ptr<const Snapshot>, std::map<std::string, std::string>>> views;
    std::map<std::string, std::string> model;
    std::mt19937 rng(5);
    for (int i = 0; i < 20000; ++i) {
        const std::string key = "s" + std::to_string(rng() % 200);
        if (rng() % 8 == 0) {
            Del(key);
            model.erase(key);
        } else {
            Put(key, std::to_string(i));
            model[key] = std::to_string(i);
        }
        if (i % 2000 == 999) views.emplace_back(db_->GetSnapshot(), model);
    }
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_GT(db_->GetCompactionStats().compactions, 0u);
    for (const auto& [snap, view] : views) {
        for (int k = 0; k < 200; ++k) {
            const std::string key = "s" + std::to_string(k);
            auto it = view.find(key);
            ASSERT_EQ(Get(key, snap->sequence()), it == view.end() ? std::nullopt : std::optional<std::string>(it->second))
                    << key << " @" << snap->sequence();
        }
    }
    // Dropping half the snapshots lets the next compaction reclaim more.
    const uint64_t before = TotalTableEntries();
    for (size_t i = 0; i < views.size(); i += 2) views[i].first.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_LT(TotalTableEntries(), before);
    for (size_t i = 1; i < views.size(); i += 2) {
        const auto& [snap, view] = views[i];
        for (const auto& [k, v] : view) ASSERT_EQ(Get(k, snap->sequence()), v);
    }
}

TEST_F(DBCompactionTest, SnapshotMayOutliveTheDatabase) {
    Open(SmallOptions());
    Put("k", "1");
    auto snap = db_->GetSnapshot();
    Close();
    snap.reset();  // must not touch the destroyed DB
    Open(SmallOptions());
    EXPECT_EQ(db_->NumLiveSnapshots(), 0u);
    EXPECT_EQ(Get("k"), "1");
}

TEST_F(DBCompactionTest, CopiesOfASnapshotShareOneRegistration) {
    Open(SmallOptions());
    Put("k", "1");
    auto a = db_->GetSnapshot();
    auto b = a;
    auto c = db_->GetSnapshot();  // same sequence, separate registration
    EXPECT_EQ(db_->NumLiveSnapshots(), 2u);
    a.reset();
    EXPECT_EQ(db_->NumLiveSnapshots(), 2u);
    b.reset();
    EXPECT_EQ(db_->NumLiveSnapshots(), 1u);
    c.reset();
    EXPECT_EQ(db_->NumLiveSnapshots(), 0u);
}

// ---------------------------------------------------------------------------
// Crashes during compaction
// ---------------------------------------------------------------------------

namespace {

// Fills four L0 tables (the fourth flush triggers compaction) and returns
// the model of what was written.
std::map<std::string, std::string> FillUntilCompaction(DB& db) {
    std::map<std::string, std::string> model;
    for (int f = 0; f < 4; ++f) {
        for (int k = 0; k < 50; ++k) {
            const std::string key = "c" + std::to_string(k);
            const std::string value = "f" + std::to_string(f) + "-" + std::to_string(k);
            db.Put({}, key, value);
            model[key] = value;
        }
        db.Delete({}, "c" + std::to_string(f));
        model.erase("c" + std::to_string(f));
        db.Flush();
    }
    return model;
}

}  // namespace

class DBCompactionCrashTest : public DBCompactionTest, public ::testing::WithParamInterface<const char*> {};

TEST_P(DBCompactionCrashTest, RecoversWithAllDataAndNoGarbage) {
    Options crashing = SmallOptions();
    crashing.fault_injection_hook = CrashAt(GetParam());
    Open(crashing);
    std::map<std::string, std::string> model;
    EXPECT_THROW(model = FillUntilCompaction(*db_), SimulatedCrash);
    // The crash hit during the 4th Flush(); its data is already in a table
    // (flush commits before compaction starts). Rebuild the model.
    model.clear();
    for (int f = 0; f < 4; ++f) {
        for (int k = 0; k < 50; ++k) model["c" + std::to_string(k)] = "f" + std::to_string(f) + "-" + std::to_string(k);
        model.erase("c" + std::to_string(f));
    }
    Close();  // "process dies"

    Options normal = SmallOptions();
    normal.compaction.level0_file_num_compaction_trigger = 100;  // look at the recovered state as is
    Open(normal);
    ExpectMatches(model, 50, "c");
    ExpectNoGarbage();
    ExpectLevelInvariants();

    // And compaction works afterwards.
    db_->CompactRange(std::nullopt, std::nullopt);
    ExpectMatches(model, 50, "c");
    ExpectNoGarbage();
}

INSTANTIATE_TEST_SUITE_P(Points, DBCompactionCrashTest,
                         ::testing::Values("compaction:after_tables_written", "compaction:before_delete_inputs"));

TEST_F(DBCompactionTest, CrashBeforeCommitLeavesInputsLive) {
    Options crashing = SmallOptions();
    crashing.fault_injection_hook = CrashAt("compaction:after_tables_written");
    Open(crashing);
    EXPECT_THROW(FillUntilCompaction(*db_), SimulatedCrash);
    Close();
    Options normal = SmallOptions();
    normal.compaction.level0_file_num_compaction_trigger = 100;
    Open(normal);
    EXPECT_EQ(db_->NumFilesAtLevel(0), 4u);  // compaction never happened
    EXPECT_EQ(db_->NumFilesAtLevel(1), 0u);
}

TEST_F(DBCompactionTest, CrashAfterCommitKeepsOutputs) {
    Options crashing = SmallOptions();
    crashing.fault_injection_hook = CrashAt("compaction:before_delete_inputs");
    Open(crashing);
    EXPECT_THROW(FillUntilCompaction(*db_), SimulatedCrash);
    Close();
    Options normal = SmallOptions();
    normal.compaction.level0_file_num_compaction_trigger = 100;
    Open(normal);
    EXPECT_EQ(db_->NumFilesAtLevel(0), 0u);
    EXPECT_EQ(db_->NumFilesAtLevel(1), 1u);
}

TEST_F(DBCompactionTest, FailedManifestWriteDuringCompactionStopsWrites) {
    Options o = SmallOptions();
    // 4 flushes write 4 manifest edits; the 5th edit is the compaction's.
    o.fault_injection_hook = CrashAt("manifest:write", 5);
    Open(o);
    EXPECT_THROW(FillUntilCompaction(*db_), SimulatedCrash);
    EXPECT_THROW(Put("x", "y"), DbWriteError);
    EXPECT_EQ(Get("c10"), "f3-10");  // reads keep working
    Close();
    Open(SmallOptions());
    EXPECT_EQ(Get("c10"), "f3-10");
    ExpectNoGarbage();
}

TEST_F(DBCompactionTest, FailedAutomaticCompactionDoesNotFailTheWrite) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    FillUntilCompaction(*db_);
    ASSERT_EQ(db_->NumFilesAtLevel(0), 4u);
    // Damage a data block of the oldest table: the compaction reading it
    // fails its checksum check.
    const uint64_t oldest = db_->TableFileNumbers().back();
    Close();
    {
        std::fstream f(sstable::TableFileName(dir(), oldest), std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(10);
        f.put('\x7f');
    }

    Open(SmallOptions());  // auto compaction on: Open() itself tries and fails
    EXPECT_EQ(db_->GetCompactionStats().failed, 1u);
    EXPECT_EQ(db_->NumFilesAtLevel(0), 4u);
    ExpectNoGarbage();  // the failed attempt removed its outputs

    // Writes and flushes keep working; each flush retries (and fails again).
    EXPECT_NO_THROW(Put("later", "1"));
    EXPECT_NO_THROW(db_->Flush());
    EXPECT_EQ(db_->GetCompactionStats().failed, 2u);
    EXPECT_EQ(Get("later"), "1");
    // Manual compaction reports the error to the caller.
    EXPECT_THROW(db_->CompactRange(std::nullopt, std::nullopt), sstable::CorruptionError);
    ExpectNoGarbage();
}

TEST_F(DBCompactionTest, OverlappingTablesInALevelAreCorruption) {
    // Hand-craft a manifest that puts two overlapping tables in level 1.
    for (uint64_t n : {1u, 2u}) {
        MemTable mem;
        mem.Put(n, "a", "x");
        mem.Put(n + 10, "m", "y");
        ASSERT_TRUE(sstable::FlushMemTable(mem, dir(), n).has_value());
    }
    manifest::VersionState state;
    state.next_file_number = 10;
    state.last_sequence = 20;
    VersionEdit edit = state.Snapshot();
    for (uint64_t n : {1u, 2u}) {
        auto t = sstable::Table::Open(sstable::TableFileName(dir(), n));
        TableFileInfo info;
        info.number = n;
        info.file_size = t->FileSize();
        info.smallest = InternalKey("a", n, ValueType::kTypeValue);
        info.largest = InternalKey("m", n + 10, ValueType::kTypeValue);
        info.level = 1;
        edit.AddFile(info);
    }
    {
        manifest::Writer w(manifest::ManifestFileName(dir(), 5));
        w.AddRecord(edit);
    }
    manifest::SetCurrentFile(dir(), 5);
    EXPECT_THROW(Open(SmallOptions()), ManifestCorruptionError);
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

TEST_F(DBCompactionTest, ReadersAndSnapshotsDuringCompactions) {
    Options o = SmallOptions();
    o.use_background_thread = true;
    Open(o);
    for (int i = 0; i < 200; ++i) Put("stable" + std::to_string(i), "v" + std::to_string(i));
    auto snap = db_->GetSnapshot();

    std::atomic<bool> done{false};
    std::atomic<int> bad{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937 rng(static_cast<unsigned>(r));
            while (!done.load()) {
                const int i = static_cast<int>(rng() % 200);
                const std::string key = "stable" + std::to_string(i);
                if (Get(key, snap->sequence()) != "v" + std::to_string(i)) bad.fetch_add(1);
                if (!Get(key).has_value()) bad.fetch_add(1);
            }
        });
    }
    for (int i = 0; i < 20000; ++i) {
        const std::string key = "stable" + std::to_string(i % 200);
        Put(key, "new" + std::to_string(i) + std::string(40, 'p'));
        Put("noise" + std::to_string(i), std::string(40, 'n'));
    }
    db_->CompactRange(std::nullopt, std::nullopt);
    done = true;
    for (auto& t : readers) t.join();
    EXPECT_EQ(bad.load(), 0);
    EXPECT_GT(db_->GetCompactionStats().compactions, 0u);
    ExpectNoGarbage();
}
