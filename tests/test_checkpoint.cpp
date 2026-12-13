// Tests for DB::CreateCheckpoint and BackupEngine.

#include <gtest/gtest.h>
#include "engine/backup_engine.hpp"
#include "engine/db.hpp"
#include "engine/posix_io.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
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
    o.write_buffer_size = 16 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.compaction.level0_file_num_compaction_trigger = 3;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.target_file_size = 16 * 1024;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

using Model = std::map<std::string, std::string>;

Model Dump(DB& db) {
    Model out;
    auto it = db.NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace(std::string(it->key()), std::string(it->value()));
    return out;
}

// Writes `n` keys starting at `first` (values tagged with `tag`) into db and model.
void Write(DB& db, Model& model, int first, int n, const std::string& tag) {
    for (int i = first; i < first + n; ++i) {
        const std::string v = tag + std::to_string(i) + std::string(40, 'v');
        db.Put({}, Key(i), v);
        model[Key(i)] = v;
    }
}

size_t CountFiles(const fs::path& dir, const std::string& suffix) {
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) n += e.path().filename().string().ends_with(suffix);
    return n;
}

class CheckpointTest : public ::testing::Test {
protected:
    void SetUp() override {
        db_path_ = dir_.path() / "db";
        db_ = DB::Open(options_, db_path_);
    }

    ScopedTempDir dir_;
    Options options_ = SmallOptions();
    fs::path db_path_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(CheckpointTest, HoldsExactlyTheDataWrittenBeforeIt) {
    Model model;
    Write(*db_, model, 0, 2000, "a");  // several tables across levels
    db_->Flush();
    Write(*db_, model, 1000, 300, "b");  // some in the memtable only
    db_->Delete({}, Key(5));
    model.erase(Key(5));
    db_->DeleteRange({}, Key(100), Key(150));
    model.erase(model.lower_bound(Key(100)), model.lower_bound(Key(150)));
    db_->SwitchMemTable();  // one immutable memtable (WAL not yet flushed)
    Write(*db_, model, 3000, 50, "c");

    const SequenceNumber seq = db_->LastSequence();
    const CheckpointInfo info = db_->CreateCheckpoint(dir_.path() / "cp");
    EXPECT_EQ(info.sequence, seq);
    EXPECT_EQ(info.table_files, db_->NumTableFiles());
    EXPECT_EQ(info.linked_table_files, info.table_files);  // same filesystem
    EXPECT_GE(info.wal_files, 2u);
    EXPECT_FALSE(fs::exists(dir_.path() / "cp.tmp"));

    // Later writes don't reach the checkpoint.
    Model later = model;
    Write(*db_, later, 0, 100, "later");
    db_->CompactRange(std::nullopt, std::nullopt);

    auto cp = DB::Open(options_, dir_.path() / "cp");
    EXPECT_EQ(Dump(*cp), model);
    EXPECT_EQ(cp->LastSequence(), seq);
    EXPECT_EQ(Dump(*db_), later);
}

TEST_F(CheckpointTest, IsIndependentOfTheSource) {
    Model model;
    Write(*db_, model, 0, 1500, "a");
    db_->Flush();
    db_->CreateCheckpoint(dir_.path() / "cp");
    // The source compacts its tables away and is deleted entirely: the
    // checkpoint's links keep the data.
    Write(*db_, model, 0, 1500, "b");
    db_->CompactRange(std::nullopt, std::nullopt);
    db_.reset();
    fs::remove_all(db_path_);

    Model expected;
    Write(*DB::Open(SmallOptions(), dir_.path() / "scratch"), expected, 0, 1500, "a");
    auto cp = DB::Open(options_, dir_.path() / "cp");
    EXPECT_EQ(Dump(*cp), expected);
    // And it is a normal, writable database.
    cp->Put({}, "new", "value");
    cp->CompactRange(std::nullopt, std::nullopt);
    cp.reset();
    cp = DB::Open(options_, dir_.path() / "cp");
    EXPECT_EQ(cp->Get({}, "new"), "value");
}

TEST_F(CheckpointTest, RefusesAnExistingDirectory) {
    db_->Put({}, "a", "1");
    fs::create_directories(dir_.path() / "cp");
    EXPECT_THROW(db_->CreateCheckpoint(dir_.path() / "cp"), std::invalid_argument);
    EXPECT_TRUE(fs::is_empty(dir_.path() / "cp"));
    EXPECT_THROW(db_->CreateCheckpoint(db_path_), std::invalid_argument);
    EXPECT_EQ(db_->Get({}, "a"), "1");
}

TEST_F(CheckpointTest, FailureLeavesNothingBehind) {
    Model model;
    Write(*db_, model, 0, 500, "a");
    db_->Flush();
    Write(*db_, model, 500, 100, "b");
    for (const io::Op failing : {io::Op::kWrite, io::Op::kSync, io::Op::kRename}) {
        SCOPED_TRACE(io::OpName(failing));
        {
            io::ScopedFaultHook hook([&](io::Op op, const fs::path& path) {
                if (op == failing && path.string().find("cp") != std::string::npos &&
                    path.string().find(db_path_.string()) == std::string::npos) {
                    return io::Fault{EIO};
                }
                return io::Fault{};
            });
            EXPECT_ANY_THROW(db_->CreateCheckpoint(dir_.path() / "cp"));
        }
        EXPECT_FALSE(fs::exists(dir_.path() / "cp"));
        EXPECT_FALSE(fs::exists(dir_.path() / "cp.tmp"));
        EXPECT_FALSE(db_->IsReadOnly());
    }
    db_->CreateCheckpoint(dir_.path() / "cp");
    EXPECT_EQ(Dump(*DB::Open(options_, dir_.path() / "cp")), model);
}

TEST_F(CheckpointTest, ConsistentWhileWritersAndCompactionsRun) {
    db_.reset();
    options_.use_background_thread = true;
    db_ = DB::Open(options_, db_path_);
    // One writer adds keys in order, so any consistent cut is a prefix.
    std::atomic<bool> stop{false};
    std::atomic<int> written{0};
    std::thread writer([&] {
        for (int i = 0; !stop; ++i) {
            db_->Put({}, Key(i), std::string(100, 'x'));
            written = i + 1;
        }
    });
    std::vector<std::pair<int, fs::path>> cps;
    for (int c = 0; c < 6; ++c) {
        while (written < (c + 1) * 2000) std::this_thread::yield();
        const int before = written;
        const fs::path path = dir_.path() / ("cp" + std::to_string(c));
        db_->CreateCheckpoint(path);
        cps.emplace_back(before, path);
    }
    stop = true;
    writer.join();
    db_->WaitForBackgroundWork();
    for (const auto& [before, path] : cps) {
        SCOPED_TRACE(path.string());
        auto cp = DB::Open(SmallOptions(), path);
        int n = 0;
        auto it = cp->NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next(), ++n) {
            ASSERT_EQ(it->key(), Key(n));  // no gaps
        }
        EXPECT_GE(n, before);
    }
}

// ---------------------------------------------------------------------------
// BackupEngine
// ---------------------------------------------------------------------------

namespace {

class BackupTest : public CheckpointTest {
protected:
    fs::path backup_path() const { return dir_.path() / "backups"; }
    Model Restore(BackupEngine& engine, uint32_t id) {
        const fs::path target = dir_.path() / ("restore" + std::to_string(restores_++));
        engine.RestoreDBFromBackup(id, target);
        return Dump(*DB::Open(SmallOptions(), target));
    }
    int restores_ = 0;
};

}  // namespace

TEST_F(BackupTest, BackupAndRestore) {
    auto engine = BackupEngine::Open(backup_path());
    Model model;
    Write(*db_, model, 0, 2000, "a");
    db_->Flush();
    Write(*db_, model, 500, 100, "b");  // memtable part goes via the WAL
    const BackupStats stats = engine->CreateNewBackup(*db_);
    EXPECT_EQ(stats.info.id, 1u);
    EXPECT_EQ(stats.info.sequence, db_->LastSequence());
    EXPECT_EQ(stats.tables_copied, db_->NumTableFiles());
    EXPECT_EQ(stats.tables_reused, 0u);
    EXPECT_FALSE(fs::exists(backup_path() / "tmp-1"));

    Write(*db_, model, 0, 10, "after");  // not in the backup
    engine->VerifyBackup(1);
    Model expected = model;
    for (int i = 0; i < 10; ++i) expected[Key(i)] = "a" + std::to_string(i) + std::string(40, 'v');
    EXPECT_EQ(Restore(*engine, 1), expected);

    const auto infos = engine->GetBackupInfo();
    ASSERT_EQ(infos.size(), 1u);
    EXPECT_EQ(infos[0].id, 1u);
    EXPECT_EQ(infos[0].num_files, stats.info.num_files);
    EXPECT_EQ(infos[0].size, stats.info.size);
    EXPECT_GT(infos[0].timestamp, 0);
}

TEST_F(BackupTest, BackupsAreIncrementalAndIndependent) {
    auto engine = BackupEngine::Open(backup_path());
    options_.disable_auto_compactions = true;
    db_.reset();
    db_ = DB::Open(options_, db_path_);
    Model m1;
    Write(*db_, m1, 0, 2000, "a");
    db_->Flush();
    const auto b1 = engine->CreateNewBackup(*db_);

    Model m2 = m1;
    Write(*db_, m2, 5000, 300, "b");
    db_->Flush();
    const auto b2 = engine->CreateNewBackup(*db_);
    EXPECT_EQ(b2.info.id, 2u);
    EXPECT_EQ(b2.tables_reused, b1.tables_copied);  // nothing compacted: all old tables reused
    EXPECT_GE(b2.tables_copied, 1u);
    EXPECT_EQ(CountFiles(backup_path() / "shared", ".sst"), b1.tables_copied + b2.tables_copied);

    Model m3 = m2;
    Write(*db_, m3, 0, 2000, "c");
    db_->CompactRange(std::nullopt, std::nullopt);
    engine->CreateNewBackup(*db_);

    EXPECT_EQ(Restore(*engine, 1), m1);
    EXPECT_EQ(Restore(*engine, 2), m2);
    EXPECT_EQ(Restore(*engine, 3), m3);
    for (uint32_t id : {1u, 2u, 3u}) engine->VerifyBackup(id);
}

TEST_F(BackupTest, DeleteAndPurgeKeepWhatOthersUse) {
    auto engine = BackupEngine::Open(backup_path());
    Model m;
    std::vector<Model> states;
    for (int b = 0; b < 4; ++b) {
        Write(*db_, m, b * 700, 1000, "r" + std::to_string(b));
        db_->Flush();
        engine->CreateNewBackup(*db_);
        states.push_back(m);
    }
    engine->DeleteBackup(2);
    EXPECT_THROW(engine->DeleteBackup(2), std::out_of_range);
    EXPECT_THROW(engine->VerifyBackup(2), std::out_of_range);
    EXPECT_FALSE(fs::exists(backup_path() / "private" / "2"));
    engine->PurgeOldBackups(2);
    const auto infos = engine->GetBackupInfo();
    ASSERT_EQ(infos.size(), 2u);
    EXPECT_EQ(infos[0].id, 3u);
    EXPECT_EQ(infos[1].id, 4u);

    // Only files of backups 3 and 4 are left.
    size_t referenced = 0;
    for (const auto& info : infos) referenced += info.num_files;
    size_t shared = CountFiles(backup_path() / "shared", ".sst");
    EXPECT_LE(shared, referenced);
    EXPECT_EQ(engine->GarbageCollect(), 0u);
    EXPECT_EQ(Restore(*engine, 3), states[2]);
    EXPECT_EQ(Restore(*engine, 4), states[3]);
    // New ids keep counting up.
    EXPECT_EQ(engine->CreateNewBackup(*db_).info.id, 5u);
}

TEST_F(BackupTest, DetectsDamagedFiles) {
    auto engine = BackupEngine::Open(backup_path());
    Model m;
    Write(*db_, m, 0, 1500, "a");
    db_->Flush();
    engine->CreateNewBackup(*db_);
    fs::path victim;
    for (const auto& e : fs::directory_iterator(backup_path() / "shared")) victim = e.path();
    ASSERT_FALSE(victim.empty());
    const std::string original = [&] {
        std::ifstream in(victim, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), {});
    }();
    auto put = [&](const std::string& data) {
        std::ofstream out(victim, std::ios::binary | std::ios::trunc);
        out << data;
    };

    std::string flipped = original;
    flipped[flipped.size() / 2] ^= 0x01;
    put(flipped);
    EXPECT_THROW(engine->VerifyBackup(1), BackupCorruptionError);
    EXPECT_THROW(engine->RestoreDBFromBackup(1, dir_.path() / "r"), BackupCorruptionError);
    EXPECT_FALSE(fs::exists(dir_.path() / "r"));
    EXPECT_FALSE(fs::exists(dir_.path() / "r.restore-tmp"));

    put(original.substr(0, original.size() - 1));
    EXPECT_THROW(engine->VerifyBackup(1), BackupCorruptionError);

    fs::remove(victim);
    EXPECT_THROW(engine->VerifyBackup(1), BackupCorruptionError);
    EXPECT_THROW(engine->RestoreDBFromLatestBackup(dir_.path() / "r"), BackupCorruptionError);

    put(original);
    engine->VerifyBackup(1);
    EXPECT_EQ(Restore(*engine, 1), m);
}

TEST_F(BackupTest, DamagedMetaFileIsReported) {
    {
        auto engine = BackupEngine::Open(backup_path());
        db_->Put({}, "a", "1");
        engine->CreateNewBackup(*db_);
    }
    {
        std::ofstream out(backup_path() / "meta" / "1", std::ios::app);
        out << "file x y 1 0\n";
    }
    auto engine = BackupEngine::Open(backup_path());  // GC keeps the files of a damaged backup
    EXPECT_THROW(engine->GetBackupInfo(), BackupCorruptionError);
    EXPECT_THROW(engine->VerifyBackup(1), BackupCorruptionError);
    EXPECT_GT(CountFiles(backup_path() / "shared", ".sst") + CountFiles(backup_path() / "private" / "1", ""), 0u);
}

TEST_F(BackupTest, OpenCleansUpInterruptedWork) {
    {
        auto engine = BackupEngine::Open(backup_path());
        db_->Put({}, "a", "1");
        db_->Flush();
        engine->CreateNewBackup(*db_);
    }
    fs::create_directories(backup_path() / "tmp-2");
    std::ofstream(backup_path() / "tmp-2" / "000001.sst") << "x";
    std::ofstream(backup_path() / "meta" / "2.tmp") << "x";
    fs::create_directories(backup_path() / "private" / "9");
    std::ofstream(backup_path() / "shared" / "000099_00000000_1.sst") << "x";
    std::ofstream(backup_path() / "shared" / "000098_00000000_1.sst.tmp") << "x";

    auto engine = BackupEngine::Open(backup_path());
    EXPECT_FALSE(fs::exists(backup_path() / "tmp-2"));
    EXPECT_FALSE(fs::exists(backup_path() / "meta" / "2.tmp"));
    EXPECT_FALSE(fs::exists(backup_path() / "private" / "9"));
    EXPECT_FALSE(fs::exists(backup_path() / "shared" / "000099_00000000_1.sst"));
    EXPECT_FALSE(fs::exists(backup_path() / "shared" / "000098_00000000_1.sst.tmp"));
    engine->VerifyBackup(1);
}

TEST_F(BackupTest, OneEnginePerDirectory) {
    auto engine = BackupEngine::Open(backup_path());
    EXPECT_THROW(BackupEngine::Open(backup_path()), std::system_error);
    engine.reset();
    EXPECT_NO_THROW(BackupEngine::Open(backup_path()));
}

TEST_F(BackupTest, RestoreTargetMustBeNewOrEmpty) {
    auto engine = BackupEngine::Open(backup_path());
    db_->Put({}, "a", "1");
    engine->CreateNewBackup(*db_);
    EXPECT_THROW(engine->RestoreDBFromBackup(7, dir_.path() / "r"), std::out_of_range);
    EXPECT_THROW(engine->RestoreDBFromBackup(1, db_path_), std::invalid_argument);  // a live DB
    fs::create_directories(dir_.path() / "empty");
    engine->RestoreDBFromBackup(1, dir_.path() / "empty");
    EXPECT_EQ(DB::Open(SmallOptions(), dir_.path() / "empty")->Get({}, "a"), "1");
}

TEST_F(BackupTest, BackupWhileWriting) {
    db_.reset();
    options_.use_background_thread = true;
    db_ = DB::Open(options_, db_path_);
    auto engine = BackupEngine::Open(backup_path());
    std::atomic<bool> stop{false};
    std::atomic<int> written{0};
    std::thread writer([&] {
        for (int i = 0; !stop; ++i) {
            db_->Put({}, Key(i), std::string(100, 'x'));
            written = i + 1;
        }
    });
    std::vector<int> before;
    for (int b = 0; b < 4; ++b) {
        while (written < (b + 1) * 3000) std::this_thread::yield();
        before.push_back(written);
        engine->CreateNewBackup(*db_);
    }
    stop = true;
    writer.join();
    for (uint32_t id = 1; id <= 4; ++id) {
        SCOPED_TRACE(id);
        engine->VerifyBackup(id);
        const fs::path target = dir_.path() / ("r" + std::to_string(id));
        engine->RestoreDBFromBackup(id, target);
        auto restored = DB::Open(SmallOptions(), target);
        int n = 0;
        auto it = restored->NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next(), ++n) ASSERT_EQ(it->key(), Key(n));
        EXPECT_GE(n, before[id - 1]);
    }
}
