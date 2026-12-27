// Whole-file table checksums (Options::file_checksums): the CRC32C each new
// table gets in the manifest matches the file on disk whichever way the
// table was written (flush, compaction, ingestion, repair, with a zstd
// dictionary), survives reopening and manifest rewrites, and catches what
// per-block checks cannot (a table swapped for another intact table) in
// VerifyChecksums() and BackupEngine.

#include <gtest/gtest.h>
#include "engine/backup_engine.hpp"
#include "engine/crc32.hpp"
#include "engine/crc32c.hpp"
#include "engine/db.hpp"
#include "engine/file_util.hpp"
#include "engine/sst_file_writer.hpp"
#include "engine/version_edit.hpp"
#include "support/temp_dir.hpp"
#include "table/compression.hpp"
#include "table/flush.hpp"
#include "table/format.hpp"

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

Options SmallOptions(bool checksums = true) {
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.block_size = 1024;
    o.table_options.sync = false;
    o.compaction.level0_file_num_compaction_trigger = 3;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.target_file_size = 16 * 1024;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.file_checksums = checksums;
    return o;
}

void Write(DB& db, int from, int count, const std::string& tag) {
    for (int i = from; i < from + count; ++i) db.Put({}, Key(i), tag + std::to_string(i) + std::string(40, 'v'));
}

class FileChecksumTest : public ::testing::Test {
protected:
    fs::path db_path() const { return dir_.path() / "db"; }
    fs::path checkpoint_path() { return dir_.path() / ("cp" + std::to_string(checkpoints_++)); }

    // Checkpoints the DB and returns the recorded checksums, checking that
    // every table has one and that each matches the file.
    std::map<uint64_t, uint32_t> CheckAllRecorded(DB& db) {
        const fs::path cp = checkpoint_path();
        const CheckpointInfo info = db.CreateCheckpoint(cp);
        EXPECT_GT(info.table_files, 0u);
        EXPECT_EQ(info.table_checksums.size(), info.table_files);
        for (const auto& [number, crc] : info.table_checksums) {
            const auto sum = fileutil::FileChecksum(sstable::TableFileName(db_path(), number));
            EXPECT_EQ(sum.crc32c, crc) << "table " << number;
        }
        return info.table_checksums;
    }

    ScopedTempDir dir_;
    int checkpoints_ = 0;
};

// Swaps the contents of two table files: each stays an intact table, so
// per-block checks pass.
void SwapFiles(const fs::path& a, const fs::path& b) {
    const fs::path tmp = a.string() + ".swap";
    fs::copy_file(a, tmp);
    fs::copy_file(b, a, fs::copy_options::overwrite_existing);
    fs::copy_file(tmp, b, fs::copy_options::overwrite_existing);
    fs::remove(tmp);
}

// Writes the same keys twice with different values of the same length,
// flushing each time: two L0 tables of exactly the same size. Swapping them
// leaves two intact tables of the right sizes, but the older values now look
// newer: only a whole-file checksum notices. Returns the two table paths.
std::vector<fs::path> TwoTablesOfTheSameSize(const Options& o, const fs::path& db_path) {
    auto db = DB::Open(o, db_path);
    for (const char tag : {'a', 'b'}) {
        for (int i = 0; i < 200; ++i) db->Put({}, Key(i), std::string(50, tag));
        db->Flush();
    }
    std::vector<fs::path> tables;
    for (const auto& entry : fs::directory_iterator(db_path)) {
        if (entry.path().extension() == ".sst") tables.push_back(entry.path());
    }
    EXPECT_EQ(tables.size(), 2u);
    if (tables.size() == 2) {
        EXPECT_EQ(fs::file_size(tables[0]), fs::file_size(tables[1]));
    }
    return tables;
}

Options Uncompressed(bool checksums = true) {
    Options o = SmallOptions(checksums);
    o.table_options.compression = sstable::CompressionType::kNone;
    o.disable_auto_compactions = true;  // keep both L0 tables as written
    o.write_buffer_size = 1 << 20;     // one table per Flush()
    return o;
}

}  // namespace

TEST(Crc32cTest, MatchesTheStandardCheckValueAndExtends) {
    const std::string data = "123456789";
    EXPECT_EQ(crc32c::Value(data.data(), data.size()), 0xE3069283u);
    std::string longer;
    for (int i = 0; i < 1000; ++i) longer += static_cast<char>(i * 7);
    for (size_t split : {0, 1, 7, 8, 9, 500, 1000}) {
        EXPECT_EQ(crc32c::Extend(crc32c::Value(longer.data(), split), longer.data() + split, longer.size() - split),
                  crc32c::Value(longer.data(), longer.size()));
    }
}

// Why whole-file checksums are not the IEEE CRC32 of the block trailers:
// "data || CRC32(data)" has the same CRC32 for any data, so a file made of
// such blocks has a CRC32 that ignores the blocks. CRC32C does not.
TEST(Crc32cTest, BlocksEndingInTheirOwnCrc32DoNotHideFromIt) {
    auto block = [](const std::string& data) {
        std::string out = data;
        const uint32_t crc = crc32::Checksum(data.data(), data.size());
        for (int i = 0; i < 4; ++i) out += static_cast<char>((crc >> (8 * i)) & 0xFF);
        return out;
    };
    const std::string a = block(std::string(100, 'a')) + "footer";
    const std::string b = block(std::string(100, 'b')) + "footer";
    EXPECT_EQ(crc32::Checksum(a.data(), a.size()), crc32::Checksum(b.data(), b.size()));
    EXPECT_NE(crc32c::Value(a.data(), a.size()), crc32c::Value(b.data(), b.size()));
}

TEST(FileChecksumEditTest, RoundTripsAndRejectsAStrayRecord) {
    VersionEdit edit;
    TableFileInfo with;
    with.number = 7;
    with.file_size = 100;
    with.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    with.largest = InternalKey("b", 2, ValueType::kTypeValue);
    with.file_checksum = 0xdeadbeefu;
    TableFileInfo without = with;
    without.number = 8;
    without.file_checksum.reset();
    edit.AddFile(with);
    edit.AddFile(without);
    const VersionEdit decoded = VersionEdit::Decode(edit.Encode());
    ASSERT_EQ(decoded.new_files.size(), 2u);
    EXPECT_EQ(decoded.new_files[0].file_checksum, 0xdeadbeefu);
    EXPECT_FALSE(decoded.new_files[1].file_checksum.has_value());

    // A checksum record must follow the new-file record of the same table.
    std::string stray;
    coding::PutVarint32(stray, VersionEdit::kFileChecksum);
    coding::PutVarint64(stray, 9);
    coding::PutVarint64(stray, 1);
    EXPECT_ANY_THROW((void)VersionEdit::Decode(stray));
    EXPECT_ANY_THROW((void)VersionEdit::Decode(edit.Encode() + stray));
}

TEST_F(FileChecksumTest, EveryWayOfWritingATableRecordsTheRightChecksum) {
    Options o = SmallOptions();
    if (sstable::CompressionSupported(sstable::CompressionType::kZstd)) {
        o.table_options.compression = sstable::CompressionType::kZstd;
        o.table_options.zstd_dict_bytes = 1024;  // the dictionary is held back, then written
    }
    {
        auto db = DB::Open(o, db_path());
        Write(*db, 0, 3000, "a");  // flushes and compactions
        db->Flush();
        db->CompactRange(std::nullopt, std::nullopt);
        Write(*db, 0, 500, "b");
        db->Flush();

        // Ingestion.
        const fs::path external = dir_.path() / "external.sst";
        SstFileWriter w;
        w.Open(external);
        for (int i = 5000; i < 5200; ++i) w.Put(Key(i), "ingested");
        (void)w.Finish();
        (void)db->IngestExternalFiles({external}, {});

        const auto before = CheckAllRecorded(*db);
        db->VerifyChecksums();
    }
    // Reopening (and the manifest rewrite it does) keeps them.
    {
        auto db = DB::Open(o, db_path());
        const auto after = CheckAllRecorded(*db);
        db->VerifyChecksums();
        EXPECT_EQ(db->Get({}, Key(5100)), "ingested");
    }
    // Repair rebuilds the manifest from the tables.
    fs::remove(db_path() / "CURRENT");
    (void)DB::Repair(db_path(), o);
    auto db = DB::Open(o, db_path());
    (void)CheckAllRecorded(*db);
    db->VerifyChecksums();
}

TEST_F(FileChecksumTest, VerifyChecksumsCatchesASwappedTable) {
    for (const bool checksums : {false, true}) {
        SCOPED_TRACE(checksums ? "checksums on" : "checksums off");
        fs::remove_all(db_path());
        const auto tables = TwoTablesOfTheSameSize(Uncompressed(checksums), db_path());
        ASSERT_EQ(tables.size(), 2u);
        SwapFiles(tables[0], tables[1]);
        auto db = DB::Open(Uncompressed(checksums), db_path());
        if (checksums) {
            EXPECT_THROW(db->VerifyChecksums(), sstable::CorruptionError);
        } else {
            db->VerifyChecksums();  // every block of each table is intact...
            EXPECT_EQ(db->Get({}, Key(0)), std::string(50, 'a'));  // ...but the old value is back
        }
    }
}

TEST_F(FileChecksumTest, BackupsRefuseATableThatDoesNotMatchTheManifest) {
    const auto tables = TwoTablesOfTheSameSize(Uncompressed(), db_path());
    ASSERT_EQ(tables.size(), 2u);
    auto engine = BackupEngine::Open(dir_.path() / "backups");
    {
        auto db = DB::Open(Uncompressed(), db_path());
        (void)engine->CreateNewBackup(*db);  // intact: fine
    }
    SwapFiles(tables[0], tables[1]);
    auto db = DB::Open(Uncompressed(), db_path());
    EXPECT_THROW((void)engine->CreateNewBackup(*db), BackupCorruptionError);
    EXPECT_EQ(engine->GetBackupInfo().size(), 1u);
}

TEST_F(FileChecksumTest, TurningTheOptionOffKeepsExistingChecksums) {
    {
        auto db = DB::Open(SmallOptions(true), db_path());
        Write(*db, 0, 300, "a");
        db->Flush();
    }
    auto db = DB::Open(SmallOptions(false), db_path());
    Write(*db, 1000, 300, "b");
    db->Flush();
    const CheckpointInfo info = db->CreateCheckpoint(checkpoint_path());
    EXPECT_GE(info.table_checksums.size(), 1u);
    EXPECT_LT(info.table_checksums.size(), info.table_files);  // the new table has none
    db->VerifyChecksums();
}
