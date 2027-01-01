// SstFileManager: the disk space limit and paced deletion of table files.
#include <gtest/gtest.h>

#include "engine/db.hpp"
#include "engine/sst_file_manager.hpp"
#include "support/temp_dir.hpp"

#include <chrono>
#include <fstream>
#include <string>
#include <system_error>

namespace fs = std::filesystem;

namespace {

Options Opts(std::shared_ptr<SstFileManager> sfm) {
    Options o;
    o.use_background_thread = false;
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.level0_file_num_compaction_trigger = 100;  // compactions only when asked
    o.sst_file_manager = std::move(sfm);
    return o;
}

void Fill(DB& db, int table, int keys = 200) {
    for (int i = 0; i < keys; ++i) {
        db.Put({}, "k" + std::to_string(table) + "-" + std::to_string(1000 + i), std::string(100, 'a' + table % 26));
    }
    db.Flush();
}

uint64_t LiveBytes(DB& db) {
    uint64_t total = 0;
    for (const TableFileInfo& info : db.LiveTableInfos()) total += info.file_size;
    return total;
}

size_t CountTrash(const fs::path& dir) {
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) n += e.path().extension() == ".trash";
    return n;
}

}  // namespace

TEST(SstFileManagerTest, ReportsTheLiveTableBytesOfEveryDatabase) {
    ScopedTempDir a, b;
    auto sfm = std::make_shared<SstFileManager>();
    auto db1 = DB::Open(Opts(sfm), a.path());
    auto db2 = DB::Open(Opts(sfm), b.path());
    Fill(*db1, 1);
    Fill(*db2, 2);
    Fill(*db2, 3);
    EXPECT_EQ(sfm->total_size(), LiveBytes(*db1) + LiveBytes(*db2));
    db2.reset();
    EXPECT_EQ(sfm->total_size(), LiveBytes(*db1));
}

TEST(SstFileManagerTest, FlushesFailAtTheLimitAndTheDatabaseStaysWritable) {
    ScopedTempDir dir;
    auto sfm = std::make_shared<SstFileManager>();
    auto db = DB::Open(Opts(sfm), dir.path());
    Fill(*db, 1);
    sfm->SetMaxAllowedSpace(sfm->total_size());  // full
    EXPECT_TRUE(sfm->IsMaxAllowedSpaceReached());
    db->Put({}, "more", "x");
    try {
        db->Flush();
        FAIL() << "the flush should fail";
    } catch (const std::system_error& e) {
        EXPECT_EQ(e.code().value(), ENOSPC);
        EXPECT_NE(std::string(e.what()).find("space limit"), std::string::npos) << e.what();
    }
    EXPECT_FALSE(db->IsReadOnly());
    EXPECT_EQ(db->Get({}, "more"), "x");  // still in the memtable
    EXPECT_EQ(db->NumTableFiles(), 1u);
    EXPECT_GE(sfm->space_limit_hits(), 1u);

    sfm->SetMaxAllowedSpace(0);
    db->Flush();
    EXPECT_EQ(db->NumTableFiles(), 2u);
    db.reset();
    db = DB::Open(Opts(sfm), dir.path());
    EXPECT_EQ(db->Get({}, "more"), "x");
}

TEST(SstFileManagerTest, ACompactionThatWouldNotFitDoesNotStart) {
    ScopedTempDir dir;
    auto sfm = std::make_shared<SstFileManager>();
    auto db = DB::Open(Opts(sfm), dir.path());
    Fill(*db, 1);
    Fill(*db, 1);  // overwrites: the compaction has work to do
    const uint64_t live = sfm->total_size();
    sfm->SetMaxAllowedSpace(live + live / 2);  // room to flush, not to rewrite everything
    EXPECT_THROW(db->CompactRange(std::nullopt, std::nullopt), std::system_error);
    EXPECT_EQ(db->NumFilesAtLevel(0), 2u);
    EXPECT_FALSE(db->IsReadOnly());
    sfm->SetMaxAllowedSpace(3 * live);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->NumFilesAtLevel(0), 0u);
    EXPECT_LT(sfm->total_size(), live);  // the overwritten half is gone
}

TEST(SstFileManagerTest, ObsoleteTablesAreDeletedAtTheConfiguredRate) {
    ScopedTempDir dir;
    SstFileManager::Options so;
    so.delete_rate_bytes_per_sec = 256 * 1024;
    so.delete_chunk_bytes = 16 * 1024;
    so.max_trash_ratio = 100;  // always paced
    auto sfm = std::make_shared<SstFileManager>(so);
    auto db = DB::Open(Opts(sfm), dir.path());
    for (int t = 0; t < 3; ++t) Fill(*db, 1);
    const uint64_t before = LiveBytes(*db);
    const auto start = std::chrono::steady_clock::now();
    db->CompactRange(std::nullopt, std::nullopt);  // the three inputs become trash
    EXPECT_GT(sfm->trash_size(), 0u);
    EXPECT_GT(CountTrash(dir.path()), 0u);
    EXPECT_EQ(sfm->total_size(), LiveBytes(*db) + sfm->trash_size());
    sfm->WaitForEmptyTrash();
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    EXPECT_EQ(CountTrash(dir.path()), 0u);
    EXPECT_EQ(sfm->trash_size(), 0u);
    EXPECT_EQ(sfm->files_deleted_paced(), 3u);
    // About before / rate seconds (less the first chunk, which goes at once).
    EXPECT_GE(seconds, 0.5 * static_cast<double>(before - so.delete_chunk_bytes) / so.delete_rate_bytes_per_sec);
    db.reset();
    db = DB::Open(Opts(sfm), dir.path());
    EXPECT_EQ(db->Get({}, "k1-1000"), std::string(100, 'b'));
}

TEST(SstFileManagerTest, PastTheTrashRatioFilesGoAtOnce) {
    ScopedTempDir dir;
    SstFileManager::Options so;
    so.delete_rate_bytes_per_sec = 1024;  // slow: anything paced would still be waiting
    so.delete_chunk_bytes = 1024;
    so.max_trash_ratio = 0;               // only while nothing waits
    auto sfm = std::make_shared<SstFileManager>(so);
    auto db = DB::Open(Opts(sfm), dir.path());
    for (int t = 0; t < 3; ++t) Fill(*db, 1, 50);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(CountTrash(dir.path()), 1u);  // the first one; the others went at once
    db.reset();
    sfm.reset();  // deletes what still waits
    EXPECT_EQ(CountTrash(dir.path()), 0u);
}

TEST(SstFileManagerTest, LeftoverTrashIsDeletedOnOpen) {
    ScopedTempDir dir;
    {
        auto db = DB::Open(Opts(nullptr), dir.path());
        Fill(*db, 1, 10);
    }
    std::ofstream(dir.path() / "000999.sst.trash", std::ios::binary) << std::string(5000, 'x');
    std::ofstream(dir.path() / "000998.sst.trash", std::ios::binary) << std::string(5000, 'x');
    {
        SstFileManager::Options so;
        so.delete_rate_bytes_per_sec = 1 << 20;
        auto sfm = std::make_shared<SstFileManager>(so);
        auto db = DB::Open(Opts(sfm), dir.path());
        sfm->WaitForEmptyTrash();
        EXPECT_EQ(CountTrash(dir.path()), 0u);
    }
    std::ofstream(dir.path() / "000997.sst.trash", std::ios::binary) << "x";
    auto db = DB::Open(Opts(nullptr), dir.path());  // without a manager: at once
    EXPECT_EQ(CountTrash(dir.path()), 0u);
}
