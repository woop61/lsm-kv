// FIFO compaction: the picker (size limit, TTL, age order), table creation
// times in the manifest, then the DB end to end: the newest data stays
// within the size limit without any merge, TTL with a fake clock (timer,
// CompactRange, across reopen), no L0 write stalls, ingestion into L0, and
// switching a populated column family to FIFO. Also the universal-aware
// write stall count.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/listener.hpp"
#include "engine/sst_file_writer.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <map>
#include <memory>
#include <random>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

FileRef Fake(uint64_t number, int level, uint64_t max_sequence, uint64_t size, uint64_t creation_time = 0,
             std::string_view lo = "a", std::string_view hi = "z") {
    TableFileInfo f;
    f.number = number;
    f.file_size = size;
    f.max_sequence = max_sequence;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    f.creation_time = creation_time;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

std::vector<uint64_t> Numbers(const std::vector<FileRef>& files) {
    std::vector<uint64_t> out;
    for (const auto& f : files) out.push_back(f->info.number);
    return out;
}

CompactionOptions Fifo(uint64_t max_bytes, uint64_t ttl = 0) {
    CompactionOptions o;
    o.style = CompactionStyle::kFifo;
    o.fifo.max_table_files_size = max_bytes;
    o.fifo.ttl_seconds = ttl;
    return o;
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

uint64_t TotalSize(DB& db, ColumnFamilyHandle* cf = nullptr) {
    return std::stoull(*db.GetProperty(cf, "kv.total-sst-size"));
}

size_t TotalFiles(DB& db, ColumnFamilyHandle* cf = nullptr) {
    size_t n = 0;
    for (int level = 0; level < kNumLevels; ++level) n += db.NumFilesAtLevel(level, cf);
    return n;
}

}  // namespace

// ---------------------------------------------------------------------------
// Picker
// ---------------------------------------------------------------------------

TEST(FifoPickerTest, NothingWhileUnderTheLimit) {
    Version v;
    v.levels[0] = {Fake(3, 0, 30, 100), Fake(2, 0, 20, 100), Fake(1, 0, 10, 100)};
    EXPECT_FALSE(PickFifoCompaction(v, Fifo(300), 0).has_value());
    EXPECT_FALSE(PickFifoCompaction(Version{}, Fifo(1), 0).has_value());
}

TEST(FifoPickerTest, DeletesTheOldestUntilTheRestFit) {
    Version v;
    // L0 is kept newest first; the picker orders by sequence itself.
    v.levels[0] = {Fake(5, 0, 50, 100), Fake(4, 0, 40, 100), Fake(3, 0, 30, 100), Fake(2, 0, 20, 100),
                   Fake(1, 0, 10, 100)};
    auto c = PickFifoCompaction(v, Fifo(250), 0);
    ASSERT_TRUE(c.has_value());
    EXPECT_TRUE(c->deletion);
    EXPECT_FALSE(c->IsTrivialMove());
    EXPECT_EQ(c->level, 0);
    EXPECT_EQ(c->output_level, 0);
    EXPECT_TRUE(c->inputs[1].empty());
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{1, 2, 3}));  // 200 bytes remain
}

TEST(FifoPickerTest, ATableBiggerThanTheLimitGoesToo) {
    Version v;
    v.levels[0] = {Fake(2, 0, 20, 500), Fake(1, 0, 10, 10)};
    auto c = PickFifoCompaction(v, Fifo(100), 0);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{1, 2}));
}

TEST(FifoPickerTest, TtlDeletesExpiredTablesAndIgnoresUnknownTimes) {
    Version v;
    v.levels[0] = {Fake(4, 0, 40, 10, 1200), Fake(3, 0, 30, 10, 0 /* unknown */), Fake(2, 0, 20, 10, 1100),
                   Fake(1, 0, 10, 10, 1000)};
    // now = 1260, ttl = 150: tables from 1000 and 1100 are past it.
    auto c = PickFifoCompaction(v, Fifo(1 << 20, 150), 1260);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{1, 2}));
    // Exactly at the limit counts as expired; a clock behind a table's time
    // (clock stepped back) never does.
    EXPECT_EQ(Numbers(PickFifoCompaction(v, Fifo(1 << 20, 60), 1260)->inputs[0]),
              (std::vector<uint64_t>{1, 2, 4}));
    EXPECT_FALSE(PickFifoCompaction(v, Fifo(1 << 20, 150), 500).has_value());
    EXPECT_FALSE(PickFifoCompaction(v, Fifo(1 << 20, 0), 1 << 30).has_value());  // no TTL
}

TEST(FifoPickerTest, TtlAndSizeTogether) {
    Version v;
    v.levels[0] = {Fake(3, 0, 30, 100, 900), Fake(2, 0, 20, 100, 900), Fake(1, 0, 10, 100, 100)};
    // Table 1 expired; then 200 bytes > 150 still: table 2 goes too.
    auto c = PickFifoCompaction(v, Fifo(150, 500), 1000);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{1, 2}));
}

TEST(FifoPickerTest, DeeperLevelsCountAsOlderThanLevelZero) {
    Version v;
    v.levels[0] = {Fake(9, 0, 5, 100)};  // low sequence, but in L0
    v.levels[2] = {Fake(6, 2, 70, 100, 0, "a", "f"), Fake(5, 2, 60, 100, 0, "g", "m")};
    v.levels[4] = {Fake(3, 4, 90, 100, 0, "a", "z")};
    const std::vector<FileRef> order = TablesOldestFirst(v);
    EXPECT_EQ(Numbers(order), (std::vector<uint64_t>{3, 5, 6, 9}));
    auto c = PickFifoCompaction(v, Fifo(150), 0);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{3, 5, 6}));
}

TEST(FifoPickerTest, OneDeletionAtATime) {
    Version v;
    v.levels[0] = {Fake(2, 0, 20, 100), Fake(1, 0, 10, 100)};
    CompactionsInProgress busy;
    const Compaction running = *PickFifoCompaction(v, Fifo(150), 0);
    busy.Add(running);
    EXPECT_FALSE(PickFifoCompaction(v, Fifo(150), 0, &busy).has_value());
    busy.Remove(running);
    EXPECT_TRUE(PickFifoCompaction(v, Fifo(150), 0, &busy).has_value());
}

// ---------------------------------------------------------------------------
// Write stall counts
// ---------------------------------------------------------------------------

TEST(WriteStallCountTest, LevelCountsL0UniversalCountsRunsFifoNothing) {
    Version v;
    v.levels[0] = {Fake(9, 0, 9, 10), Fake(8, 0, 8, 10)};
    v.levels[3] = {Fake(5, 3, 5, 10, 0, "a", "m"), Fake(6, 3, 6, 10, 0, "n", "z")};
    v.levels[6] = {Fake(1, 6, 1, 10)};
    CompactionOptions o;
    o.style = CompactionStyle::kLevel;
    EXPECT_EQ(WriteStallCount(v, o, true), 2u);
    o.style = CompactionStyle::kUniversal;
    EXPECT_EQ(WriteStallCount(v, o, true), 4u);  // 2 L0 tables + L3 + L6
    o.style = CompactionStyle::kFifo;
    EXPECT_EQ(WriteStallCount(v, o, true), 0u);
    o.style = CompactionStyle::kUniversal;
    EXPECT_EQ(WriteStallCount(v, o, false), 0u);  // nothing would lower it
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

TEST(FifoManifestTest, CreationTimeRoundTripsAndIsOptional) {
    VersionEdit edit;
    TableFileInfo a;
    a.number = 7;
    a.file_size = 100;
    a.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    a.largest = InternalKey("b", 2, ValueType::kTypeValue);
    a.creation_time = 1'700'000'000;
    TableFileInfo b = a;
    b.number = 8;
    b.creation_time = 0;
    b.column_family = 3;
    b.level = 2;
    edit.AddFile(a);
    edit.AddFile(b);
    const VersionEdit decoded = VersionEdit::Decode(edit.Encode());
    EXPECT_EQ(decoded, edit);
    ASSERT_EQ(decoded.new_files.size(), 2u);
    EXPECT_EQ(decoded.new_files[0].creation_time, 1'700'000'000u);
    EXPECT_EQ(decoded.new_files[1].creation_time, 0u);
}

TEST(FifoManifestTest, CreationTimeWithoutItsFileIsCorrupt) {
    std::string bad;
    coding::PutVarint32(bad, VersionEdit::kFileCreationTime);
    coding::PutVarint64(bad, 7);
    coding::PutVarint64(bad, 123);
    EXPECT_THROW((void)VersionEdit::Decode(bad), ManifestCorruptionError);
}

// ---------------------------------------------------------------------------
// DB
// ---------------------------------------------------------------------------

namespace {

class FifoDbTest : public ::testing::TestWithParam<bool> {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }

    Options FifoOptions(uint64_t max_bytes, uint64_t ttl = 0) {
        Options o;
        o.create_if_missing = true;
        o.use_background_thread = GetParam();
        o.write_buffer_size = 16 * 1024;
        o.compaction = Fifo(max_bytes, ttl);
        o.now_seconds = [clock = clock_] { return clock->load(); };
        return o;
    }

    std::shared_ptr<std::atomic<uint64_t>> clock_ = std::make_shared<std::atomic<uint64_t>>(1'000'000);
    ScopedTempDir tmp_;
};

}  // namespace

TEST_P(FifoDbTest, KeepsTheNewestDataWithinTheSizeLimitWithoutMerging) {
    constexpr uint64_t kLimit = 128 * 1024;
    auto db = DB::Open(FifoOptions(kLimit), dir());
    const std::string value(100, 'v');
    constexpr int kKeys = 10000;  // about 1.1 MB of data, ~9x the limit
    for (int i = 0; i < kKeys; ++i) db->Put({}, Key(i), value);
    db->Flush();
    db->WaitForBackgroundWork();

    EXPECT_LE(TotalSize(*db), kLimit);
    EXPECT_GT(TotalSize(*db), kLimit / 2);
    for (int level = 1; level < kNumLevels; ++level) EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << level;
    const CompactionStats stats = db->GetCompactionStats();
    EXPECT_EQ(stats.compactions, 0u);
    EXPECT_EQ(stats.trivial_moves, 0u);
    EXPECT_EQ(stats.bytes_written, 0u);
    EXPECT_GT(stats.fifo_deletions, 0u);
    EXPECT_GT(stats.tables_deleted, 0u);

    // Keys were written in order, so what is left is a suffix: the newest.
    EXPECT_EQ(db->Get({}, Key(kKeys - 1)), value);
    EXPECT_EQ(db->Get({}, Key(0)), std::nullopt);
    int first_live = -1;
    int live = 0;
    auto it = db->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        if (first_live < 0) first_live = std::stoi(std::string(it->key().substr(3)));
        ++live;
    }
    ASSERT_GT(live, 0);
    EXPECT_EQ(first_live + live, kKeys);  // contiguous up to the last key
    EXPECT_NE(db->GetProperty("kv.stats")->find("FIFO:"), std::string::npos);

    // The obsolete tables are gone from disk too.
    it.reset();
    size_t sst_files = 0;
    for (const auto& e : fs::directory_iterator(dir())) sst_files += e.path().extension() == ".sst" ? 1 : 0;
    EXPECT_EQ(sst_files, TotalFiles(*db));

    db.reset();
    db = DB::Open(FifoOptions(kLimit), dir());
    EXPECT_EQ(db->Get({}, Key(kKeys - 1)), value);
    EXPECT_LE(TotalSize(*db), kLimit);
}

TEST_P(FifoDbTest, NewerVersionsWinAndOldOnesVanishWithTheirTables) {
    auto db = DB::Open(FifoOptions(1 << 30), dir());
    db->Put({}, "k", "v1");
    db->Flush();
    db->Put({}, "k", "v2");
    db->Delete({}, "gone");
    db->Flush();
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
    EXPECT_EQ(db->Get({}, "k"), "v2");
    db->CompactRange(std::nullopt, std::nullopt);  // under the limit: nothing to do
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
    EXPECT_EQ(db->GetCompactionStats().compactions, 0u);
}

TEST_P(FifoDbTest, TtlExpiresTablesOnCompactRangeAndAcrossReopen) {
    Options o = FifoOptions(1 << 30, /*ttl=*/150);
    o.periodic_work_interval = std::chrono::milliseconds(0);  // no timer
    auto db = DB::Open(o, dir());
    for (int t = 0; t < 3; ++t) {
        db->Put({}, Key(t), "value");
        db->Flush();  // tables written at T, T+60, T+120: none past the TTL yet
        db->WaitForBackgroundWork();  // its check runs before the clock moves on
        clock_->fetch_add(60);
    }
    db->WaitForBackgroundWork();
    EXPECT_EQ(db->NumFilesAtLevel(0), 3u);
    db.reset();

    // Creation times are in the manifest: reopened at T+180, the first
    // table is past the TTL (Open's compaction check or CompactRange).
    db = DB::Open(o, dir());
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get({}, Key(0)), std::nullopt);
    EXPECT_EQ(db->Get({}, Key(1)), "value");
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
    clock_->fetch_add(40);  // T+220
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get({}, Key(1)), std::nullopt);
    EXPECT_EQ(db->Get({}, Key(2)), "value");
    clock_->fetch_add(60);  // T+280
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get({}, Key(2)), std::nullopt);
    EXPECT_EQ(TotalFiles(*db), 0u);
}

// The timer belongs to the background threads, so only that mode has it.
class FifoTimerTest : public FifoDbTest {};

TEST_P(FifoTimerTest, TtlExpiresOnTheTimerWithoutAnyWrites) {
    Options o = FifoOptions(1 << 30, /*ttl=*/100);
    o.periodic_work_interval = std::chrono::milliseconds(20);
    auto db = DB::Open(o, dir());
    db->Put({}, "old", "x");
    db->Flush();
    clock_->fetch_add(50);
    db->Put({}, "new", "y");
    db->Flush();
    db->WaitForBackgroundWork();
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
    clock_->fetch_add(60);  // "old" is 110 seconds old, "new" 60
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (db->NumFilesAtLevel(0) != 1 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(db->NumFilesAtLevel(0), 1u);
    EXPECT_EQ(db->Get({}, "old"), std::nullopt);
    EXPECT_EQ(db->Get({}, "new"), "y");
}

TEST_P(FifoDbTest, ManyLevelZeroTablesNeverStallWrites) {
    Options o = FifoOptions(1 << 30);
    o.level0_slowdown_writes_trigger = 2;
    o.level0_stop_writes_trigger = 3;
    auto db = DB::Open(o, dir());
    const std::string value(100, 'v');
    for (int i = 0; i < 5000; ++i) db->Put({}, Key(i), value);
    db->WaitForBackgroundWork();
    EXPECT_GT(db->NumFilesAtLevel(0), 10u);
    // A slowdown would come from the L0 count alone (stops may also come
    // from memtables waiting on a busy disk).
    EXPECT_EQ(db->GetWriteStallStats().slowdowns, 0u);
}

TEST_P(FifoDbTest, IngestedTablesGoToLevelZero) {
    const fs::path ext = tmp_.path() / "ext.sst";
    {
        SstFileWriter w;
        w.Open(ext);
        for (int i = 0; i < 100; ++i) w.Put(Key(i), "ingested");
        w.Finish();
    }
    auto db = DB::Open(FifoOptions(1 << 30), dir());
    db->IngestExternalFiles({ext});
    EXPECT_EQ(db->NumFilesAtLevel(0), 1u);
    EXPECT_EQ(db->Get({}, Key(5)), "ingested");
    db->Put({}, Key(5), "newer");
    db->Flush();
    EXPECT_EQ(db->Get({}, Key(5)), "newer");
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
}

TEST_P(FifoDbTest, SwitchingAPopulatedColumnFamilyToFifoDropsDeepLevelsFirst) {
    Options o = FifoOptions(1 << 30);
    o.compaction = CompactionOptions{};  // start leveled
    auto db = DB::Open(o, dir());
    ColumnFamilyHandle* cf = db->CreateColumnFamily("events", ColumnFamilyOptions{});
    const std::string value(100, 'o');
    for (int i = 0; i < 3000; ++i) db->Put({}, cf, Key(i), value);
    db->CompactRange(cf, std::nullopt, std::nullopt);  // everything below L0
    EXPECT_EQ(db->NumFilesAtLevel(0, cf), 0u);
    const uint64_t old_bytes = TotalSize(*db, cf);
    ASSERT_GT(old_bytes, 0u);

    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(cf);
    m.compaction = Fifo(old_bytes / 2);
    db->SetColumnFamilyOptions(cf, m);
    for (int i = 0; i < 200; ++i) db->Put({}, cf, "new" + Key(i), "fresh");
    db->Flush();
    db->WaitForBackgroundWork();
    if (!GetParam()) db->CompactRange(cf, std::nullopt, std::nullopt);
    EXPECT_LE(TotalSize(*db, cf), old_bytes / 2);
    EXPECT_EQ(db->Get({}, cf, "new" + Key(199)), "fresh");  // the L0 table stays
    EXPECT_EQ(db->NumFilesAtLevel(0, cf), 1u);
    // The default column family (leveled) is untouched by the other's style.
    EXPECT_EQ(db->GetColumnFamilyOptions(nullptr).compaction.style, CompactionStyle::kLevel);
}

TEST_P(FifoDbTest, ListenersSeeDeletionsAsSuch) {
    struct Listener : EventListener {
        void OnCompactionCompleted(const CompactionJobInfo& job) override {
            std::lock_guard lock(mu);
            jobs.push_back(job);
        }
        std::mutex mu;
        std::vector<CompactionJobInfo> jobs;
    };
    auto listener = std::make_shared<Listener>();
    Options o = FifoOptions(40 * 1024);
    o.listeners.push_back(listener);
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 3000; ++i) db->Put({}, Key(i), std::string(100, 'x'));
    db->Flush();
    db->WaitForBackgroundWork();
    std::lock_guard lock(listener->mu);
    ASSERT_FALSE(listener->jobs.empty());
    for (const CompactionJobInfo& job : listener->jobs) {
        EXPECT_TRUE(job.deletion);
        EXPECT_FALSE(job.trivial_move);
        EXPECT_FALSE(job.input_tables.empty());
        EXPECT_TRUE(job.output_tables.empty());
        EXPECT_EQ(job.bytes_read, 0u);
        EXPECT_EQ(job.bytes_written, 0u);
        EXPECT_EQ(job.subcompactions, 0u);
    }
}

// allow_compaction: small level-0 tables are merged (newest first, in
// age order), deletion still goes oldest first, and nothing is lost that
// the size limit doesn't take.
TEST_P(FifoDbTest, AllowCompactionMergesSmallTablesInAgeOrder) {
    Options o = FifoOptions(1 << 30);
    o.compaction.fifo.allow_compaction = true;
    o.compaction.level0_file_num_compaction_trigger = 4;
    o.compaction.target_file_size = 64 * 1024;
    auto db = DB::Open(o, dir());
    std::map<std::string, std::string> model;
    std::mt19937 rng(17);
    for (int round = 0; round < 40; ++round) {
        for (int i = 0; i < 60; ++i) {
            const int k = static_cast<int>(rng() % 2000);
            const std::string v = "r" + std::to_string(round) + "-" + std::string(80, 'x');
            if (rng() % 10 == 0) {
                db->Delete({}, Key(k));
                model.erase(Key(k));
            } else {
                db->Put({}, Key(k), v);
                model[Key(k)] = v;
            }
        }
        db->Flush();  // ~40 tiny tables without merging
    }
    db->WaitForBackgroundWork();
    const CompactionStats stats = db->GetCompactionStats();
    EXPECT_GT(stats.compactions, 0u);
    EXPECT_EQ(stats.fifo_deletions, 0u);
    // Fewer tables than flushes, all still in level 0, fewer than the
    // trigger left small.
    EXPECT_LT(db->NumFilesAtLevel(0), 20u);
    for (int level = 1; level < kNumLevels; ++level) EXPECT_EQ(db->NumFilesAtLevel(level), 0u) << level;
    // Newest versions win and deletes still hide older values.
    std::map<std::string, std::string> seen;
    auto it = db->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) seen.emplace(std::string(it->key()), std::string(it->value()));
    it.reset();
    EXPECT_EQ(seen, model);
    db.reset();
    db = DB::Open(o, dir());
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;

    // Turning it off keeps the tables as they are; a size limit then drops
    // the oldest data first.
    const size_t before = db->NumFilesAtLevel(0);
    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
    m.compaction.fifo.allow_compaction = false;
    m.compaction.fifo.max_table_files_size = TotalSize(*db) / 2;
    db->SetColumnFamilyOptions(nullptr, m);
    db->Put({}, Key(5000), "newest");
    db->Flush();
    db->WaitForBackgroundWork();
    EXPECT_LE(TotalSize(*db), m.compaction.fifo.max_table_files_size);
    EXPECT_LE(db->NumFilesAtLevel(0), before + 1);
    EXPECT_EQ(db->Get({}, Key(5000)), "newest");
}

TEST(FifoPickerTest, AllowCompactionNeedsEnoughSmallTables) {
    CompactionOptions o = Fifo(1 << 30);
    o.fifo.allow_compaction = true;
    o.level0_file_num_compaction_trigger = 3;
    o.target_file_size = 1000;
    Version v;
    const uint64_t sizes[] = {100, 100, 100, 5000, 100};  // oldest .. newest
    for (int i = 0; i < 5; ++i) {
        v.levels[0].push_back(Fake(static_cast<uint64_t>(i + 1), 0, static_cast<uint64_t>((i + 1) * 10), sizes[i]));
    }
    auto c = PickFifoCompaction(v, o, 0);
    ASSERT_TRUE(c.has_value());
    EXPECT_FALSE(c->deletion);
    EXPECT_EQ(c->output_level, 0);
    // The newest table is alone before the big one: the first run of two
    // or more consecutive small tables is 3, 2, 1 (newest first).
    EXPECT_EQ(Numbers(c->inputs[0]), (std::vector<uint64_t>{3, 2, 1}));
    o.level0_file_num_compaction_trigger = 5;  // only 4 small tables
    EXPECT_FALSE(PickFifoCompaction(v, o, 0).has_value());
    o.level0_file_num_compaction_trigger = 3;
    o.fifo.allow_compaction = false;
    EXPECT_FALSE(PickFifoCompaction(v, o, 0).has_value());
}

TEST_P(FifoDbTest, InvalidSizeLimitIsRejected) {
    Options o = FifoOptions(0);
    EXPECT_THROW((void)DB::Open(o, dir()), std::invalid_argument);
}

INSTANTIATE_TEST_SUITE_P(SyncAndBackground, FifoDbTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "Background" : "Sync"; });
INSTANTIATE_TEST_SUITE_P(Background, FifoTimerTest, ::testing::Values(true));

// Universal column families stall on sorted runs: with stop and slowdown
// triggers just above the compaction trigger, writes keep flowing and the
// runs come back down to the trigger.
TEST(UniversalStallTest, StopTriggerOnSortedRunsKeepsWritesFlowing) {
    ScopedTempDir tmp;
    Options o;
    o.create_if_missing = true;
    o.write_buffer_size = 16 * 1024;
    o.compaction.style = CompactionStyle::kUniversal;
    o.compaction.level0_file_num_compaction_trigger = 3;
    // A universal family may rest at `trigger` runs (nothing forces a merge
    // at exactly that many), so the stall triggers must sit above it.
    o.level0_slowdown_writes_trigger = 5;
    o.level0_stop_writes_trigger = 6;
    auto db = DB::Open(o, tmp.path() / "db");
    for (int i = 0; i < 20000; ++i) db->Put({}, Key(i % 4000), std::string(60, static_cast<char>('a' + i % 26)));
    db->WaitForBackgroundWork();
    for (int i = 16000; i < 20000; ++i) {
        ASSERT_EQ(db->Get({}, Key(i % 4000)), std::string(60, static_cast<char>('a' + i % 26))) << i;
    }
    size_t runs = db->NumFilesAtLevel(0);
    for (int level = 1; level < kNumLevels; ++level) runs += db->NumFilesAtLevel(level) > 0 ? 1 : 0;
    EXPECT_LE(runs, 3u) << db->LevelSummary();
}
