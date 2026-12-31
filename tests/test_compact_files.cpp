// DB::CompactFiles and GetLiveTables.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <algorithm>
#include <map>
#include <random>

namespace {

Options ManualOptions() {
    Options o;
    o.write_buffer_size = 1 << 20;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "k%05d", i);
    return buf;
}

// One table per call: keys [from, to) with `tag` in the value.
void WriteTable(DB& db, int from, int to, const std::string& tag, int step = 1) {
    for (int i = from; i < to; i += step) db.Put({}, Key(i), tag + std::to_string(i));
    db.Flush();
}

std::vector<uint64_t> NumbersAt(DB& db, int level) {
    std::vector<uint64_t> out;
    for (const LiveTableInfo& t : db.GetLiveTables()) {
        if (t.level == level) out.push_back(t.number);
    }
    return out;
}

void ExpectContents(DB& db, const std::map<std::string, std::string>& model) {
    for (const auto& [k, v] : model) ASSERT_EQ(db.Get({}, k), v) << k;
    std::unique_ptr<DBIterator> it = db.NewIterator({});
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, model.size());
}

}  // namespace

TEST(CompactFilesTest, LiveTablesDescribeEachTable) {
    ScopedTempDir dir;
    auto db = DB::Open(ManualOptions(), dir.path() / "db");
    WriteTable(*db, 0, 100, "a");
    WriteTable(*db, 50, 150, "b");
    const auto tables = db->GetLiveTables();
    ASSERT_EQ(tables.size(), 2u);
    EXPECT_EQ(tables[0].level, 0);
    EXPECT_GT(tables[0].number, tables[1].number) << "level 0 lists the newest first";
    EXPECT_EQ(tables[0].smallest_key, Key(50));
    EXPECT_EQ(tables[0].largest_key, Key(149));
    EXPECT_EQ(tables[0].num_entries, 100u);
    EXPECT_GT(tables[0].max_sequence, tables[1].max_sequence);
    EXPECT_TRUE(std::filesystem::exists(tables[0].path));
}

TEST(CompactFilesTest, NamedLevel0TablesTakeTheirOlderOverlaps) {
    ScopedTempDir dir;
    auto db = DB::Open(ManualOptions(), dir.path() / "db");
    std::map<std::string, std::string> model;
    auto table = [&](int from, int to, const std::string& tag) {
        WriteTable(*db, from, to, tag);
        for (int i = from; i < to; ++i) model[Key(i)] = tag + std::to_string(i);
    };
    table(0, 100, "a");      // oldest, overlaps the next
    table(80, 200, "b");
    table(500, 600, "c");    // overlaps nothing
    const std::vector<uint64_t> l0 = NumbersAt(*db, 0);  // newest first
    ASSERT_EQ(l0.size(), 3u);

    // Only "b" is named, but "a" overlaps it and is older: both go.
    const std::vector<uint64_t> out = db->CompactFiles({l0[1]}, 2);
    EXPECT_FALSE(out.empty());
    EXPECT_EQ(NumbersAt(*db, 0), std::vector<uint64_t>{l0[0]});
    EXPECT_EQ(NumbersAt(*db, 2), out);
    ExpectContents(*db, model);

    // A lone table that overlaps nothing just changes level.
    EXPECT_EQ(db->CompactFiles({l0[0]}, 1), std::vector<uint64_t>{l0[0]});
    EXPECT_EQ(NumbersAt(*db, 1), std::vector<uint64_t>{l0[0]});
    ExpectContents(*db, model);
}

TEST(CompactFilesTest, MergesWithTheOutputLevelAndKeepsNewestValues) {
    ScopedTempDir dir;
    auto db = DB::Open(ManualOptions(), dir.path() / "db");
    std::map<std::string, std::string> model;
    WriteTable(*db, 0, 1000, "old");
    db->CompactFiles(NumbersAt(*db, 0), 3);
    for (int i = 0; i < 1000; ++i) model[Key(i)] = "old" + std::to_string(i);
    WriteTable(*db, 0, 1000, "new", 3);
    for (int i = 0; i < 1000; i += 3) model[Key(i)] = "new" + std::to_string(i);
    db->Delete({}, Key(1));
    db->Flush();
    model.erase(Key(1));

    // Into level 2, then from 2 into 3: the level-3 table gets merged in.
    db->CompactFiles(NumbersAt(*db, 0), 2);
    ASSERT_TRUE(NumbersAt(*db, 0).empty());
    const std::vector<uint64_t> l3_before = NumbersAt(*db, 3);
    const std::vector<uint64_t> out = db->CompactFiles(NumbersAt(*db, 2), 3);
    EXPECT_TRUE(NumbersAt(*db, 2).empty());
    EXPECT_EQ(NumbersAt(*db, 3), out);
    for (uint64_t n : l3_before) EXPECT_EQ(std::count(out.begin(), out.end(), n), 0);
    ExpectContents(*db, model);

    // In place: the level-3 tables are rewritten (and the tombstone, at the
    // bottom now, is gone).
    uint64_t entries = 0;
    for (const auto& t : db->GetLiveTables()) entries += t.num_entries;
    EXPECT_EQ(entries, model.size());
    db->CompactFiles(NumbersAt(*db, 3), 3);
    ExpectContents(*db, model);
}

TEST(CompactFilesTest, RejectsWhatWouldBreakReads) {
    ScopedTempDir dir;
    auto db = DB::Open(ManualOptions(), dir.path() / "db");
    WriteTable(*db, 0, 100, "a");
    db->CompactFiles(NumbersAt(*db, 0), 4);
    WriteTable(*db, 0, 100, "b");
    db->CompactFiles(NumbersAt(*db, 0), 2);
    WriteTable(*db, 0, 100, "c");
    const uint64_t l0 = NumbersAt(*db, 0).at(0);
    const uint64_t l2 = NumbersAt(*db, 2).at(0);
    const uint64_t l4 = NumbersAt(*db, 4).at(0);

    EXPECT_THROW(db->CompactFiles({}, 1), std::invalid_argument);
    EXPECT_THROW(db->CompactFiles({999999}, 1), std::invalid_argument);
    EXPECT_THROW(db->CompactFiles({l0}, 7), std::invalid_argument);
    EXPECT_THROW(db->CompactFiles({l0}, 0), std::invalid_argument);       // level 0 into itself
    EXPECT_THROW(db->CompactFiles({l4}, 2), std::invalid_argument);       // upwards
    EXPECT_THROW(db->CompactFiles({l0, l2, l4}, 4), std::invalid_argument);  // three levels
    EXPECT_THROW(db->CompactFiles({l0}, 3), std::invalid_argument);       // would skip level 2's keys
    EXPECT_THROW(db->CompactFiles({l2}, 5), std::invalid_argument);       // would skip level 4's keys
    for (int i = 0; i < 100; ++i) ASSERT_EQ(db->Get({}, Key(i)), "c" + std::to_string(i));

    // The allowed version of the last one: through level 4.
    db->CompactFiles({l2, l4}, 4);
    db->CompactFiles({l0}, 2);
    for (int i = 0; i < 100; ++i) ASSERT_EQ(db->Get({}, Key(i)), "c" + std::to_string(i));

    ScopedTempDir fifo_dir;
    Options fifo = ManualOptions();
    fifo.compaction.style = CompactionStyle::kFifo;
    auto f = DB::Open(fifo, fifo_dir.path() / "db");
    WriteTable(*f, 0, 10, "x");
    EXPECT_THROW(f->CompactFiles(NumbersAt(*f, 0), 1), std::invalid_argument);
}

TEST(CompactFilesTest, WorksWithColumnFamiliesAndBackgroundWork) {
    ScopedTempDir dir;
    Options o = ManualOptions();
    o.use_background_thread = true;
    o.disable_auto_compactions = false;
    auto db = DB::Open(o, dir.path() / "db");
    ColumnFamilyHandle* cf = db->CreateColumnFamily("other", {});
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 300; ++i) db->Put({}, cf, Key(i), std::to_string(round));
        db->Flush();
    }
    std::vector<uint64_t> l0;
    for (const auto& t : db->GetLiveTables(cf)) {
        if (t.level == 0) l0.push_back(t.number);
    }
    if (!l0.empty()) {
        EXPECT_THROW(db->CompactFiles(l0, 1), std::invalid_argument) << "not in the default column family";
        db->CompactFiles(l0, 1, cf);
    }
    for (int i = 0; i < 300; ++i) ASSERT_EQ(db->Get({}, cf, Key(i)), "2");
}

// Random CompactFiles between flushes of SingleDelete cycles (each key
// alternates put and SingleDelete), checked against a model. Sized for
// Windows CI, where each manifest sync takes tens of milliseconds.
TEST(CompactFilesTest, RandomCompactionsKeepSingleDeleteCycles) {
    for (uint64_t seed = 1; seed <= 4; ++seed) {
        ScopedTempDir dir;
        Options o = ManualOptions();
        o.write_buffer_size = 4 << 10;
        o.disable_auto_compactions = seed % 2 == 0;  // automatic ones in between
        o.compaction.level0_file_num_compaction_trigger = 2;
        o.compaction.max_bytes_for_level_base = 16 << 10;
        o.compaction.target_file_size = 4 << 10;
        auto db = DB::Open(o, dir.path() / "db");
        std::mt19937_64 rng(seed);
        std::vector<std::shared_ptr<const Snapshot>> snapshots;
        std::map<std::string, std::string> model;
        for (int step = 0; step < 2000; ++step) {
            const std::string k = Key(static_cast<int>(rng() % 200));
            if (model.contains(k)) {
                db->SingleDelete({}, k);
                model.erase(k);
            } else {
                const std::string v = std::to_string(step);
                db->Put({}, k, v);
                model[k] = v;
            }
            if (step % 80 == 0) db->Flush();
            if (rng() % 300 == 0) snapshots.push_back(db->GetSnapshot());
            if (snapshots.size() > 3 || rng() % 400 == 0) {
                if (!snapshots.empty()) snapshots.erase(snapshots.begin() + static_cast<long>(rng() % snapshots.size()));
            }
            if (step % 25 == 0) {
                const auto tables = db->GetLiveTables();
                if (step % 50 == 0 && !tables.empty()) {
                    const LiveTableInfo& t = tables[rng() % tables.size()];
                    try {
                        db->CompactFiles({t.number}, std::min(t.level + 1, 6));
                    } catch (const std::invalid_argument&) {
                    }
                }
                for (int i = 0; i < 200; ++i) {
                    const auto it = model.find(Key(i));
                    ASSERT_EQ(db->Get({}, Key(i)), it == model.end() ? std::nullopt : std::optional(it->second))
                            << "seed " << seed << " step " << step << " key " << Key(i);
                }
            }
        }
    }
}
