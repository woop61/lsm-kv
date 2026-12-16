// Bulk loading (SstFileWriter + IngestExternalFiles), approximate sizes,
// Destroy and Repair.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/sst_file_writer.hpp"
#include "support/temp_dir.hpp"

#include <fstream>
#include <map>
#include <random>

namespace fs = std::filesystem;

namespace {

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.sync = false;
    o.table_options.block_size = 1024;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.target_file_size = 16 * 1024;
    return o;
}

class IngestTest : public ::testing::Test {
protected:
    void SetUp() override {
        fs::create_directories(files_dir());
        db_ = DB::Open(SmallOptions(), db_dir());
    }
    fs::path db_dir() const { return tmp_.path() / "db"; }
    fs::path files_dir() const { return tmp_.path() / "files"; }

    // A file with keys [from, to) and value prefix `tag`; `delete_every`
    // > 0 makes every n-th key a delete.
    fs::path MakeFile(const std::string& name, int from, int to, const std::string& tag, int delete_every = 0) {
        SstFileWriter w;
        const fs::path path = files_dir() / name;
        w.Open(path);
        for (int i = from; i < to; ++i) {
            if (delete_every > 0 && i % delete_every == 0) {
                w.Delete(Key(i));
            } else {
                w.Put(Key(i), tag + std::to_string(i));
            }
        }
        const ExternalSstFileInfo info = w.Finish();
        EXPECT_EQ(info.num_entries, static_cast<uint64_t>(to - from));
        EXPECT_EQ(info.smallest_key, Key(from));
        EXPECT_EQ(info.largest_key, Key(to - 1));
        return path;
    }

    ScopedTempDir tmp_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(IngestTest, WriterRejectsUnsortedKeysAndEmptyFiles) {
    SstFileWriter w;
    EXPECT_THROW(w.Put("a", "1"), std::logic_error);  // not open
    w.Open(files_dir() / "x.sst");
    w.Put("b", "1");
    EXPECT_THROW(w.Put("a", "1"), std::invalid_argument);
    EXPECT_THROW(w.Put("b", "2"), std::invalid_argument);
    w.Open(files_dir() / "empty.sst");
    EXPECT_THROW((void)w.Finish(), std::logic_error);
}

TEST_F(IngestTest, IngestIntoEmptyDbGoesToTheBottomLevel) {
    const fs::path f = MakeFile("a.sst", 0, 1000, "ext");
    const IngestInfo info = db_->IngestExternalFiles({f});
    ASSERT_EQ(info.levels.size(), 1u);
    EXPECT_EQ(info.levels[0], kNumLevels - 1);
    EXPECT_EQ(info.entries, 1000u);
    EXPECT_EQ(db_->LastSequence(), info.sequence);
    for (int i = 0; i < 1000; ++i) ASSERT_EQ(db_->Get({}, Key(i)), "ext" + std::to_string(i));
    EXPECT_TRUE(fs::exists(f));  // copied, not moved
    // Survives a reopen (the manifest knows the table and the sequence).
    db_.reset();
    db_ = DB::Open(SmallOptions(), db_dir());
    EXPECT_EQ(db_->LastSequence(), info.sequence);
    EXPECT_EQ(db_->Get({}, Key(500)), "ext500");
    db_->Put({}, Key(500), "after");
    EXPECT_EQ(db_->Get({}, Key(500)), "after");
}

TEST_F(IngestTest, IngestedDataOverridesOlderWritesEverywhere) {
    // Old versions in tables (several levels) and in the memtable.
    for (int i = 0; i < 300; ++i) db_->Put({}, Key(i), "old");
    db_->CompactRange(std::nullopt, std::nullopt);
    for (int i = 0; i < 300; i += 2) db_->Put({}, Key(i), "mem");
    auto snap = db_->GetSnapshot();
    const IngestInfo info = db_->IngestExternalFiles({MakeFile("a.sst", 100, 200, "ext", 10)});
    EXPECT_EQ(info.levels[0], 0) << "data in tables overlaps, so the file must sit above it";
    for (int i = 0; i < 300; ++i) {
        std::optional<std::string> want;
        if (i >= 100 && i < 200) {
            if (i % 10 != 0) want = "ext" + std::to_string(i);
        } else {
            want = i % 2 == 0 ? "mem" : "old";
        }
        ASSERT_EQ(db_->Get({}, Key(i)), want) << i;
    }
    // The snapshot from before doesn't see the ingested data.
    ReadOptions ro;
    ro.snapshot = snap->sequence();
    EXPECT_EQ(db_->Get(ro, Key(150)), "mem");
    EXPECT_EQ(db_->Get(ro, Key(151)), "old");
    // Compaction keeps it all straight.
    snap.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db_->Get({}, Key(150)), std::nullopt);
    EXPECT_EQ(db_->Get({}, Key(151)), "ext151");
    EXPECT_EQ(db_->Get({}, Key(250)), "mem");
}

TEST_F(IngestTest, SeveralFilesInOneStepAndInputDeletion) {
    for (int i = 0; i < 100; ++i) db_->Put({}, Key(i), "old");
    db_->CompactRange(std::nullopt, std::nullopt);
    const fs::path a = MakeFile("a.sst", 2000, 2100, "a");
    const fs::path b = MakeFile("b.sst", 50, 60, "b");  // overlaps the old data
    IngestExternalFileOptions opts;
    opts.delete_input_files = true;
    const IngestInfo info = db_->IngestExternalFiles({a, b}, opts);
    ASSERT_EQ(info.levels.size(), 2u);
    EXPECT_EQ(info.levels[0], kNumLevels - 1);  // a: nothing there
    EXPECT_LT(info.levels[1], kNumLevels - 1);  // b: above the old data
    EXPECT_FALSE(fs::exists(a));
    EXPECT_FALSE(fs::exists(b));
    EXPECT_EQ(db_->Get({}, Key(2050)), "a2050");
    EXPECT_EQ(db_->Get({}, Key(55)), "b55");
    EXPECT_EQ(db_->Get({}, Key(45)), "old");
    // One sequence number for all of it.
    EXPECT_EQ(db_->LastSequence(), info.sequence);
}

TEST_F(IngestTest, BadInputsIngestNothing) {
    const fs::path a = MakeFile("a.sst", 0, 100, "a");
    const fs::path b = MakeFile("b.sst", 50, 150, "b");
    const SequenceNumber before = db_->LastSequence();
    EXPECT_THROW(db_->IngestExternalFiles({a, b}), std::invalid_argument);  // overlap
    const fs::path garbage = files_dir() / "garbage.sst";
    {
        std::ofstream out(garbage, std::ios::binary);
        out << std::string(4096, 'z');
    }
    EXPECT_THROW(db_->IngestExternalFiles({a, garbage}), std::invalid_argument);
    EXPECT_THROW(db_->IngestExternalFiles({files_dir() / "missing.sst"}), std::system_error);
    // A table of the DB itself (real sequence numbers) is not SstFileWriter output.
    db_->Put({}, "x", "1");
    db_->Flush();
    const auto own = sstable::TableFileName(db_dir(), db_->TableFileNumbers().front());
    fs::copy_file(own, files_dir() / "own.sst");
    EXPECT_THROW(db_->IngestExternalFiles({files_dir() / "own.sst"}), std::invalid_argument);
    EXPECT_EQ(db_->Get({}, Key(10)), std::nullopt);
    EXPECT_EQ(db_->LastSequence(), before + 1);
}

TEST_F(IngestTest, ConcurrentWritersAndIngestion) {
    std::atomic<bool> stop{false};
    std::thread writer([&] {
        for (int i = 0; !stop; ++i) db_->Put({}, "w" + std::to_string(i % 500), std::to_string(i));
    });
    for (int round = 0; round < 10; ++round) {
        const int base = 10000 + round * 100;
        db_->IngestExternalFiles({MakeFile("r" + std::to_string(round) + ".sst", base, base + 100, "r")});
    }
    stop = true;
    writer.join();
    db_->WaitForBackgroundWork();
    for (int round = 0; round < 10; ++round) {
        const int k = 10000 + round * 100 + 7;
        ASSERT_EQ(db_->Get({}, Key(k)), "r" + std::to_string(k));
    }
}

TEST_F(IngestTest, ApproximateSizes) {
    for (int i = 0; i < 4000; ++i) db_->Put({}, Key(i), std::string(100, 'v'));
    db_->CompactRange(std::nullopt, std::nullopt);
    const auto sizes = db_->GetApproximateSizes({{std::nullopt, std::nullopt},
                                                 {Key(0), Key(2000)},
                                                 {Key(2000), std::nullopt},
                                                 {Key(1000), Key(1100)},
                                                 {"zzz", std::nullopt},
                                                 {Key(5), Key(5)}});
    uint64_t total = 0;
    for (const auto& info : db_->LiveTableInfos()) total += info.file_size;
    EXPECT_EQ(sizes[0], total);
    EXPECT_NEAR(static_cast<double>(sizes[1]), static_cast<double>(total) / 2.0, static_cast<double>(total) * 0.1);
    EXPECT_NEAR(static_cast<double>(sizes[1] + sizes[2]), static_cast<double>(total), static_cast<double>(total) * 0.05);
    EXPECT_NEAR(static_cast<double>(sizes[3]), static_cast<double>(total) / 40.0, static_cast<double>(total) * 0.02);
    EXPECT_EQ(sizes[4], 0u);
    EXPECT_EQ(sizes[5], 0u);
}

// ---------------------------------------------------------------------------
// Destroy and Repair
// ---------------------------------------------------------------------------

class RepairTest : public ::testing::Test {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }
    ScopedTempDir tmp_;
};

TEST_F(RepairTest, DestroyRemovesTheDatabaseButNotForeignFiles) {
    {
        auto db = DB::Open(SmallOptions(), dir());
        for (int i = 0; i < 2000; ++i) db->Put({}, Key(i), std::string(50, 'v'));
        EXPECT_THROW(DB::Destroy(dir()), std::system_error);  // open
    }
    DB::Destroy(dir());
    EXPECT_FALSE(fs::exists(dir()));
    DB::Destroy(dir());  // missing: fine

    {
        auto db = DB::Open(SmallOptions(), dir());
        db->Put({}, "a", "1");
    }
    { std::ofstream(dir() / "mine.txt") << "keep me"; }
    DB::Destroy(dir());
    EXPECT_TRUE(fs::exists(dir() / "mine.txt"));
    EXPECT_FALSE(fs::exists(dir() / "CURRENT"));
}

TEST_F(RepairTest, RebuildsALostManifest) {
    Options o = SmallOptions();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    std::map<std::string, std::string> model;
    {
        o.use_background_thread = false;
        auto db = DB::Open(o, dir());
        std::mt19937 rng(3);
        for (int i = 0; i < 6000; ++i) {
            const std::string k = Key(static_cast<int>(rng() % 800));
            switch (rng() % 10) {
                case 0:
                    db->Delete({}, k);
                    model.erase(k);
                    break;
                case 1: {
                    db->Merge({}, k, "m");
                    auto it = model.find(k);
                    model[k] = it == model.end() ? "m" : it->second + ",m";
                    break;
                }
                default: {
                    const std::string v = std::to_string(i);
                    db->Put({}, k, v);
                    model[k] = v;
                }
            }
        }
        db->DeleteRange({}, Key(100), Key(150));
        model.erase(model.lower_bound(Key(100)), model.lower_bound(Key(150)));
        EXPECT_GT(db->NumTableFiles(), 1u);
    }
    // Lose the manifest (and CURRENT): Open refuses.
    for (const auto& e : fs::directory_iterator(dir())) {
        const std::string name = e.path().filename().string();
        if (name.starts_with("MANIFEST") || name == "CURRENT") fs::remove(e.path());
    }
    EXPECT_THROW(DB::Open(o, dir()), ManifestCorruptionError);

    const RepairInfo info = DB::Repair(dir(), o);
    EXPECT_GT(info.tables_read, 0u);
    EXPECT_EQ(info.logs_replayed, 1u);
    EXPECT_TRUE(info.lost.empty());
    auto db = DB::Open(o, dir());
    auto it = db->NewIterator({});
    auto m = model.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++m) {
        ASSERT_NE(m, model.end());
        ASSERT_EQ(it->key(), m->first);
        ASSERT_EQ(it->value(), m->second) << m->first;
    }
    EXPECT_EQ(m, model.end());
    EXPECT_GE(db->LastSequence(), info.last_sequence);
    db->Put({}, "new", "1");  // writable, sequence continues
    EXPECT_GT(db->LastSequence(), info.last_sequence);
}

TEST_F(RepairTest, DamagedTableGoesToLostAndTheRestIsKept) {
    Options o = SmallOptions();
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    {
        auto db = DB::Open(o, dir());
        for (int i = 0; i < 100; ++i) db->Put({}, Key(i), "first");
        db->Flush();
        for (int i = 100; i < 200; ++i) db->Put({}, Key(i), "second");
        db->Flush();
        for (int i = 200; i < 300; ++i) db->Put({}, Key(i), "in-wal");
    }
    // Damage the first table in the middle.
    std::vector<fs::path> tables;
    for (const auto& e : fs::directory_iterator(dir())) {
        if (e.path().extension() == ".sst") tables.push_back(e.path());
    }
    std::sort(tables.begin(), tables.end());
    ASSERT_EQ(tables.size(), 2u);
    {
        std::fstream f(tables[0], std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(100);
        f.write("CORRUPTCORRUPT", 14);
    }
    const RepairInfo info = DB::Repair(dir(), o);
    ASSERT_EQ(info.lost.size(), 1u);
    EXPECT_EQ(info.lost[0].filename(), tables[0].filename());
    EXPECT_TRUE(fs::exists(dir() / "lost" / tables[0].filename()));
    auto db = DB::Open(o, dir());
    EXPECT_EQ(db->Get({}, Key(5)), std::nullopt);  // lost with the table
    EXPECT_EQ(db->Get({}, Key(150)), "second");
    EXPECT_EQ(db->Get({}, Key(250)), "in-wal");
    EXPECT_EQ(db->NumFilesAtLevel(0), 0u);
}

TEST_F(RepairTest, LeftoversOfAnInterruptedCompactionDontDoubleApplyMerges) {
    Options o = SmallOptions();
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    {
        auto db = DB::Open(o, dir());
        db->Merge({}, "k", "a");
        db->Flush();
        db->Merge({}, "k", "b");
        db->Flush();
    }
    // Copy the two inputs aside, compact, then put the inputs back next to
    // the output: what a crash between commit and deletion plus a lost
    // manifest leaves behind.
    std::vector<std::pair<fs::path, fs::path>> saved;
    for (const auto& e : fs::directory_iterator(dir())) {
        if (e.path().extension() == ".sst") {
            saved.emplace_back(e.path(), tmp_.path() / e.path().filename());
            fs::copy_file(e.path(), saved.back().second);
        }
    }
    {
        auto db = DB::Open(o, dir());
        db->CompactLevel(0);
        EXPECT_EQ(db->Get({}, "k"), "a,b");
    }
    for (const auto& [orig, copy] : saved) fs::copy_file(copy, orig, fs::copy_options::overwrite_existing);
    for (const auto& e : fs::directory_iterator(dir())) {
        const std::string name = e.path().filename().string();
        if (name.starts_with("MANIFEST") || name == "CURRENT") fs::remove(e.path());
    }
    (void)DB::Repair(dir(), o);
    auto db = DB::Open(o, dir());
    EXPECT_EQ(db->Get({}, "k"), "a,b");
}
