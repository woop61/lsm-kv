// Options::db_paths: tiered storage of tables by level.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/sst_file_writer.hpp"
#include "support/temp_dir.hpp"

#include <map>

namespace fs = std::filesystem;

namespace {

size_t Tables(const fs::path& dir) {
    std::error_code ec;
    if (!fs::is_directory(dir, ec)) return 0;
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) n += e.path().extension() == ".sst";
    return n;
}

class DbPathsTest : public ::testing::Test {
protected:
    Options TieredOptions() const {
        Options o;
        o.write_buffer_size = 32 << 10;
        o.table_options.sync = false;
        o.use_background_thread = false;
        o.info_log = std::make_shared<NullLogger>();
        o.compaction.level0_file_num_compaction_trigger = 2;
        o.compaction.max_bytes_for_level_base = 64 << 10;
        o.compaction.target_file_size = 32 << 10;
        o.db_paths = {{warm(), 1}, {cold(), 2}};
        return o;
    }
    fs::path db() const { return dir_.path() / "db"; }
    fs::path warm() const { return dir_.path() / "warm"; }
    fs::path cold() const { return dir_.path() / "cold"; }

    void Fill(DB& d, int n, const std::string& tag) {
        for (int i = 0; i < n; ++i) d.Put({}, "k" + std::to_string(i), tag + std::string(100, 'v'));
    }
    // Every table where its level belongs: L0 here, L1 warm, L2+ cold.
    void CheckPlacement(DB& d) {
        for (const TableFileInfo& t : d.LiveTableInfos()) {
            const uint32_t want = t.level == 0 ? 0 : t.level == 1 ? 1 : 2;
            EXPECT_EQ(t.path_id, want) << "table " << t.number << " at level " << t.level;
        }
    }
    // Pushes everything down to level 2 (cold).
    void SinkToCold(DB& d) {
        d.CompactRange(std::nullopt, std::nullopt);
        if (d.NumFilesAtLevel(0) > 0) d.CompactLevel(0);
        if (d.NumFilesAtLevel(1) > 0) d.CompactLevel(1);
    }
    void Check(DB& d, int n, const std::string& tag) {
        for (int i = 0; i < n; i += 37) {
            ASSERT_EQ(d.Get({}, "k" + std::to_string(i)), tag + std::string(100, 'v')) << i;
        }
    }
    ScopedTempDir dir_;
};

}  // namespace

TEST_F(DbPathsTest, TablesLiveWhereTheirLevelBelongs) {
    auto d = DB::Open(TieredOptions(), db());
    Fill(*d, 3000, "a");
    d->Flush();
    CheckPlacement(*d);
    SinkToCold(*d);
    CheckPlacement(*d);
    EXPECT_EQ(Tables(db()), 0u);
    EXPECT_GT(Tables(cold()), 0u);
    Check(*d, 3000, "a");
    d.reset();

    d = DB::Open(TieredOptions(), db());  // the manifest knows where they are
    Check(*d, 3000, "a");
    Fill(*d, 3000, "b");                   // overwrites flow down through the tiers
    CheckPlacement(*d);
    SinkToCold(*d);
    Check(*d, 3000, "b");
    std::map<uint32_t, size_t> per_path;
    for (const TableFileInfo& t : d->LiveTableInfos()) ++per_path[t.path_id];
    EXPECT_EQ(per_path.size(), 1u);
    EXPECT_EQ(Tables(cold()), per_path[2]);  // nothing left behind
    d->VerifyChecksums();
}

TEST_F(DbPathsTest, ATrivialMoveIntoAnotherTierRewritesTheTable) {
    Options o = TieredOptions();
    auto d = DB::Open(o, db());
    d->Put({}, "only", "v");
    d->Flush();
    d->CompactLevel(0);  // one table, nothing below: would be a trivial move
    const auto infos = d->LiveTableInfos();
    ASSERT_EQ(infos.size(), 1u);
    EXPECT_EQ(infos[0].level, 1);
    EXPECT_EQ(infos[0].path_id, 1u);
    EXPECT_EQ(Tables(warm()), 1u);
    EXPECT_EQ(Tables(db()), 0u);
    EXPECT_EQ(d->Get({}, "only"), "v");
}

TEST_F(DbPathsTest, MovedFilesAreFoundAndCheckpointsAreSelfContained) {
    {
        auto d = DB::Open(TieredOptions(), db());
        Fill(*d, 2000, "a");
        SinkToCold(*d);
        EXPECT_GT(Tables(cold()), 0u);
    }
    // Merge the cold tier back into warm by hand: Open looks for them.
    for (const auto& e : fs::directory_iterator(cold())) fs::rename(e.path(), warm() / e.path().filename());
    auto d = DB::Open(TieredOptions(), db());
    Check(*d, 2000, "a");

    const fs::path cp = dir_.path() / "checkpoint";
    d->CreateCheckpoint(cp);
    Options plain = TieredOptions();
    plain.db_paths.clear();
    auto copy = DB::Open(plain, cp);
    Check(*copy, 2000, "a");
    for (const TableFileInfo& t : copy->LiveTableInfos()) EXPECT_EQ(t.path_id, 0u);
}

TEST_F(DbPathsTest, IngestionRepairAndDestroy) {
    {
        auto d = DB::Open(TieredOptions(), db());
        const fs::path file = dir_.path() / "in.sst";
        SstFileWriter w;
        w.Open(file);
        for (int i = 0; i < 100; ++i) w.Put("i" + std::to_string(1000 + i), "x");
        w.Finish();
        d->IngestExternalFiles({file});  // nothing else: the deepest level, in cold
        const auto infos = d->LiveTableInfos();
        ASSERT_EQ(infos.size(), 1u);
        EXPECT_EQ(infos[0].path_id, 2u);
        EXPECT_EQ(Tables(cold()), 1u);
        EXPECT_EQ(d->Get({}, "i1050"), "x");
        Fill(*d, 1000, "a");
        d->CompactRange(std::nullopt, std::nullopt);
    }
    fs::remove(db() / "CURRENT");  // lose the manifest
    const RepairInfo r = DB::Repair(db(), TieredOptions());
    EXPECT_GT(r.tables_read, 0u);
    {
        auto d = DB::Open(TieredOptions(), db());
        EXPECT_EQ(d->Get({}, "i1050"), "x");
        Check(*d, 1000, "a");
    }
    DB::Destroy(db(), TieredOptions());
    EXPECT_FALSE(fs::exists(db()));
    EXPECT_EQ(Tables(warm()) + Tables(cold()), 0u);
}

TEST_F(DbPathsTest, RejectsBadPaths) {
    Options o = TieredOptions();
    o.db_paths = {{cold(), 3}, {warm(), 2}};
    EXPECT_THROW(DB::Open(o, db()), std::invalid_argument);
    o.db_paths = {{cold(), 0}};
    EXPECT_THROW(DB::Open(o, db()), std::invalid_argument);
}
