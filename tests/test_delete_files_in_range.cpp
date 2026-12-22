// DB::DeleteFilesInRange: drops whole tables in a key range in one manifest
// edit. With delete_range (the default) the range reads as deleted from
// then on; without it, keys in kept tables can come back with older values,
// as documented.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

std::string Value(int i, const std::string& tag) { return tag + std::to_string(i) + std::string(100, 'x'); }

Options SmallTables() {
    Options o;
    o.create_if_missing = true;
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    o.table_options.sync = false;
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.target_file_size = 16 * 1024;  // ~120 keys a table
    return o;
}

uint64_t TotalSstSize(DB& db) { return std::stoull(*db.GetProperty("kv.total-sst-size")); }

// v1 of keys [0, 2000) in L2, v2 of keys [500, 1500) in L1.
void BuildTwoLevels(DB& db) {
    // Each pass writes two overlapping L0 tables, so moving them to L1 is a
    // real merge that cuts its output at target_file_size.
    for (int pass = 0; pass < 2; ++pass) {
        for (int i = 0; i < 2000; ++i) db.Put({}, Key(i), Value(i, "v1-"));
        db.Flush();
    }
    db.CompactLevel(0);
    db.CompactLevel(1);
    for (int pass = 0; pass < 2; ++pass) {
        for (int i = 500; i < 1500; ++i) db.Put({}, Key(i), Value(i, "v2-"));
        db.Flush();
    }
    db.CompactLevel(0);
    ASSERT_EQ(db.NumFilesAtLevel(0), 0U);
    ASSERT_GT(db.NumFilesAtLevel(1), 4U);
    ASSERT_GT(db.NumFilesAtLevel(2), 10U);
}

}  // namespace

TEST(DeleteFilesInRangeTest, DeletesTheRangeAndDropsItsTablesAtOnce) {
    ScopedTempDir dir;
    Options o = SmallTables();
    auto db = DB::Open(o, dir.path() / "db");
    BuildTwoLevels(*db);
    const uint64_t before = TotalSstSize(*db);
    const size_t tables_before = db->NumTableFiles();

    const DeleteFilesInfo info = db->DeleteFilesInRange(Key(400), Key(1600));
    EXPECT_GT(info.table_numbers.size(), 10U);
    EXPECT_EQ(db->NumTableFiles(), tables_before - info.table_numbers.size());
    EXPECT_GT(info.entries, 1000U);
    // Most of the range's bytes go at once (a level's two boundary tables stay).
    EXPECT_LT(TotalSstSize(*db), before - info.bytes + 1);
    EXPECT_GT(info.bytes, before / 3);
    EXPECT_EQ(db->GetCompactionStats().tables_deleted_in_range, info.table_numbers.size());
    for (uint64_t number : info.table_numbers) {
        EXPECT_FALSE(std::filesystem::exists(sstable::TableFileName(dir.path() / "db", number))) << number;
    }

    auto check = [&](DB& d) {
        for (int i = 0; i < 2000; ++i) {
            const auto got = d.Get({}, Key(i));
            if (i >= 400 && i < 1600) {
                ASSERT_EQ(got, std::nullopt) << i;
            } else {
                ASSERT_EQ(got, Value(i, "v1-")) << i;
            }
        }
        int n = 0;
        auto it = d.NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
            ASSERT_TRUE(it->key() < Key(400) || it->key() >= Key(1600)) << it->key();
            ++n;
        }
        EXPECT_EQ(n, 800);
    };
    check(*db);
    db.reset();
    db = DB::Open(o, dir.path() / "db");  // the edit is in the manifest
    check(*db);
    db->CompactRange(std::nullopt, std::nullopt);
    check(*db);
}

TEST(DeleteFilesInRangeTest, WithoutTheTombstoneKeptTablesShowOlderValues) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallTables(), dir.path() / "db");
    BuildTwoLevels(*db);
    const DeleteFilesInfo info = db->DeleteFilesInRange(Key(400), Key(1600), /*delete_range=*/false);
    ASSERT_GT(info.table_numbers.size(), 10U);
    // Every v2 table was in the range and is gone; the L2 tables at the
    // range's edges stay, and their keys inside the range read v1 again.
    EXPECT_EQ(db->NumFilesAtLevel(1), 0U);
    int resurrected = 0;
    int gone = 0;
    for (int i = 400; i < 1600; ++i) {
        const auto got = db->Get({}, Key(i));
        if (got) {
            ASSERT_EQ(*got, Value(i, "v1-")) << i;
            ++resurrected;
        } else {
            ++gone;
        }
    }
    EXPECT_GT(resurrected, 0);
    EXPECT_GT(gone, 900);
    for (int i = 0; i < 400; ++i) ASSERT_EQ(db->Get({}, Key(i)), Value(i, "v1-")) << i;
}

TEST(DeleteFilesInRangeTest, TombstoneOnlyTablesEndBeforeTheirSentinel) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallTables(), dir.path() / "db");
    BuildTwoLevels(*db);
    db->DeleteRange({}, Key(100), Key(200));
    db->Flush();
    db->CompactLevel(0);  // L1 gets a table [key000100, sentinel(key000200))
    const auto info = db->DeleteFilesInRange(Key(100), Key(200), /*delete_range=*/false);
    // The tombstone table counts as inside [100, 200) even though its
    // largest key names key000200. Dropping it brings v1 back where the L2
    // tables keep the keys.
    ASSERT_FALSE(info.table_numbers.empty());
    EXPECT_EQ(db->Get({}, Key(150)).has_value(), true);
    EXPECT_EQ(db->Get({}, Key(200)), Value(200, "v1-"));
}

TEST(DeleteFilesInRangeTest, KeepsTablesWithWritesNewerThanItsTombstone) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallTables(), dir.path() / "db");
    BuildTwoLevels(*db);
    db->DeleteFilesInRange(Key(400), Key(1600));
    // Rewrite part of the range after the tombstone and push it into L1.
    for (int i = 800; i < 1000; ++i) db->Put({}, Key(i), Value(i, "v3-"));
    db->Flush();
    db->CompactLevel(0);
    // A second call drops the older tables but none with v3 in them.
    db->DeleteFilesInRange(Key(400), Key(1600));
    for (int i = 400; i < 1600; ++i) {
        ASSERT_EQ(db->Get({}, Key(i)), std::nullopt) << i;  // the second tombstone is newer than v3
    }
    // ... and the range is usable again afterwards.
    for (int i = 900; i < 950; ++i) db->Put({}, Key(i), Value(i, "v4-"));
    for (int i = 900; i < 950; ++i) ASSERT_EQ(db->Get({}, Key(i)), Value(i, "v4-"));
}

TEST(DeleteFilesInRangeTest, NeverDropsItsOwnTombstone) {
    ScopedTempDir dir;
    Options o = SmallTables();
    DB* raw = nullptr;
    bool pushed = false;
    // Right after the tombstone is written, flush it and compact it into L1,
    // where its table lies inside the range like the tables it hides.
    o.fault_injection_hook = [&](std::string_view point) {
        if (point == "delete_files_in_range:after_delete_range" && raw != nullptr) {
            raw->Flush();
            raw->CompactLevel(0);
            pushed = true;
        }
    };
    auto db = DB::Open(o, dir.path() / "db");
    BuildTwoLevels(*db);
    raw = db.get();
    const auto info = db->DeleteFilesInRange(Key(400), Key(1600));
    ASSERT_TRUE(pushed);
    // The L1 tables merged with the tombstone stay; the L2 tables inside
    // the range go.
    EXPECT_GT(info.table_numbers.size(), 5U);
    EXPECT_GT(db->NumFilesAtLevel(1), 0U);
    for (int i = 400; i < 1600; ++i) ASSERT_EQ(db->Get({}, Key(i)), std::nullopt) << i;
}

TEST(DeleteFilesInRangeTest, ArgumentsAndReadOnlyInstances) {
    ScopedTempDir dir;
    Options o = SmallTables();
    {
        auto db = DB::Open(o, dir.path() / "db");
        BuildTwoLevels(*db);
        EXPECT_THROW(db->DeleteFilesInRange(Key(5), Key(1)), std::invalid_argument);
        EXPECT_TRUE(db->DeleteFilesInRange(Key(5), Key(5)).table_numbers.empty());
        EXPECT_TRUE(db->DeleteFilesInRange("a", "b").table_numbers.empty());  // no table in it
        EXPECT_EQ(db->Get({}, Key(5)), Value(5, "v1-"));
    }
    auto ro = DB::OpenForReadOnly(o, dir.path() / "db");
    EXPECT_ANY_THROW(ro->DeleteFilesInRange(Key(0), Key(100)));
}

TEST(DeleteFilesInRangeTest, DropsBlobFilesWithTheirTables) {
    ScopedTempDir dir;
    Options o = SmallTables();
    o.blob.enable = true;
    o.blob.min_blob_size = 64;
    auto db = DB::Open(o, dir.path() / "db");
    for (int i = 0; i < 2000; ++i) {
        db->Put({}, Key(i), Value(i, "v1-"));
        if (i % 500 == 499) db->Flush();  // a blob file per flush
    }
    db->CompactLevel(0);
    const auto blobs_before = std::stoull(*db->GetProperty("kv.num-blob-files"));
    ASSERT_GE(blobs_before, 1U);
    db->DeleteFilesInRange(Key(0), Key(3000));
    for (int i = 0; i < 2000; ++i) ASSERT_EQ(db->Get({}, Key(i)), std::nullopt);
    EXPECT_EQ(std::stoull(*db->GetProperty("kv.num-blob-files")), 0U);
}

TEST(DeleteFilesInRangeTest, RunsAlongsideWritesAndBackgroundCompactions) {
    ScopedTempDir dir;
    Options o = SmallTables();
    o.use_background_thread = true;
    o.disable_auto_compactions = false;
    o.write_buffer_size = 32 * 1024;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    auto db = DB::Open(o, dir.path() / "db");
    std::atomic<bool> stop{false};
    std::atomic<bool> failed{false};
    // Writers own keys outside [10000, 20000); the deleter clears that range
    // over and over while a filler rewrites it.
    std::vector<std::thread> threads;
    std::vector<std::map<std::string, std::string>> models(2);
    for (int t = 0; t < 2; ++t) {
        threads.emplace_back([&, t] {
            try {
                for (int round = 0; !stop.load(); ++round) {
                    const int i = (round * 7919) % 10000 + t * 20000;
                    const std::string v = Value(round, "w");
                    db->Put({}, Key(i), v);
                    models[t][Key(i)] = v;
                }
            } catch (...) {
                failed = true;
            }
        });
    }
    std::thread filler([&] {
        try {
            for (int round = 0; !stop.load(); ++round) db->Put({}, Key(10000 + (round * 31) % 10000), "fill");
        } catch (...) {
            failed = true;
        }
    });
    size_t dropped = 0;
    for (int i = 0; i < 30; ++i) {
        dropped += db->DeleteFilesInRange(Key(10000), Key(20000)).table_numbers.size();
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    stop = true;
    filler.join();
    for (auto& t : threads) t.join();
    ASSERT_FALSE(failed.load());
    db->DeleteFilesInRange(Key(10000), Key(20000));
    db->WaitForBackgroundWork();
    for (const auto& model : models) {
        for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    }
    auto it = db->NewIterator({});
    for (it->Seek(Key(10000)); it->Valid() && it->key() < Key(20000); it->Next()) FAIL() << it->key();
    db->VerifyChecksums();
    db.reset();
    db = DB::Open(o, dir.path() / "db");
    for (const auto& model : models) {
        for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    }
    RecordProperty("tables_dropped", static_cast<int>(dropped));
}
