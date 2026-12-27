// Key-value separation (blob files): the file format, then the DB end to
// end: which values are separated, reads of every kind (Get, MultiGet,
// iterators both ways, snapshots, merges, transactions), compactions that
// move indexes instead of values, garbage collection by relocation, blob
// file lifetime (iterators pin them, obsolete ones go, orphans are removed
// on Open), checkpoints, backups, repair, secondaries, runtime option
// changes, and a model check with concurrent compactions.

#include <gtest/gtest.h>
#include "engine/backup_engine.hpp"
#include "engine/blob.hpp"
#include "engine/compaction_filter.hpp"
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/transaction.hpp"
#include "support/temp_dir.hpp"

#include <cstdio>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

// Large, distinct per (key, round), half compressible.
std::string Big(int i, int round = 0, size_t size = 2000) {
    std::string v = "big" + std::to_string(round) + ":" + std::to_string(i) + ":";
    std::mt19937 rng(static_cast<unsigned>(i * 7919 + round));
    while (v.size() < size) v.push_back(static_cast<char>(v.size() % 2 ? 'a' + rng() % 26 : 'x'));
    return v;
}

std::vector<fs::path> BlobFilesIn(const fs::path& dir) {
    std::vector<fs::path> out;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ".blob") out.push_back(e.path());
    }
    return out;
}

uint64_t BlobBytesIn(const fs::path& dir) {
    uint64_t n = 0;
    for (const auto& p : BlobFilesIn(dir)) n += fs::file_size(p);
    return n;
}

std::map<std::string, std::string> Scan(DB& db, const ReadOptions& ro = {}) {
    std::map<std::string, std::string> out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace(std::string(it->key()), std::string(it->value()));
    return out;
}

std::map<std::string, std::string> ScanBackward(DB& db) {
    std::map<std::string, std::string> out;
    auto it = db.NewIterator({});
    for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace(std::string(it->key()), std::string(it->value()));
    return out;
}

}  // namespace

// ---------------------------------------------------------------------------
// Format
// ---------------------------------------------------------------------------

TEST(BlobFormatTest, WriteReadVerifyAndDetectDamage) {
    ScopedTempDir tmp;
    std::vector<std::pair<std::string, std::string>> indexes;
    for (auto compression : {sstable::CompressionType::kNone, sstable::DefaultCompression()}) {
        const uint64_t number = compression == sstable::CompressionType::kNone ? 7 : 8;
        blob::BlobFileWriter w(tmp.path(), number, compression, /*sync=*/true);
        indexes.clear();
        for (int i = 0; i < 50; ++i) indexes.emplace_back(Key(i), w.Add(Key(i), Big(i)));
        w.Finish();
        EXPECT_EQ(w.count(), 50u);
        EXPECT_EQ(fs::file_size(blob::BlobFileName(tmp.path(), number)), w.size());

        BlobFile f(blob::BlobFileName(tmp.path(), number), number, nullptr);
        for (int i = 0; i < 50; ++i) {
            const blob::BlobIndex b = blob::BlobIndex::Decode(indexes[static_cast<size_t>(i)].second);
            EXPECT_EQ(b.file_number, number);
            EXPECT_EQ(f.Get(b, Key(i)), Big(i));
        }
        // The index must lead to the record of its own key.
        EXPECT_THROW((void)f.Get(blob::BlobIndex::Decode(indexes[3].second), Key(4)), sstable::CorruptionError);
        int seen = 0;
        EXPECT_EQ(blob::ForEachRecord(f.path(),
                                      [&](uint64_t, const blob::ParsedRecord& r) {
                                          EXPECT_EQ(r.key, Key(seen));
                                          EXPECT_EQ(r.value, Big(seen));
                                          ++seen;
                                      }),
                  50u);
    }
    // Compression made the second file smaller (when this build has a codec).
    if (sstable::DefaultCompression() != sstable::CompressionType::kNone) {
        EXPECT_LT(fs::file_size(blob::BlobFileName(tmp.path(), 8)), fs::file_size(blob::BlobFileName(tmp.path(), 7)));
    }

    // Flip one byte inside a record: its checksum catches it.
    const fs::path path = blob::BlobFileName(tmp.path(), 7);
    {
        blob::BlobFileWriter unfinished(tmp.path(), 99, sstable::CompressionType::kNone, false);
        (void)unfinished.Add(Key(5), Big(5));
    }
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(200);
        char c = 0;
        f.read(&c, 1);
        f.seekp(200);
        c = static_cast<char>(c ^ 0x40);
        f.write(&c, 1);
    }
    EXPECT_THROW((void)blob::ForEachRecord(path, [](uint64_t, const blob::ParsedRecord&) {}), sstable::CorruptionError);
    EXPECT_FALSE(fs::exists(blob::BlobFileName(tmp.path(), 99)));  // unfinished writer removed its file
}

TEST(BlobFormatTest, IndexEncoding) {
    const blob::BlobIndex b{123456789, 1ull << 40, 77};
    EXPECT_EQ(blob::BlobIndex::Decode(b.Encode()), b);
    EXPECT_THROW((void)blob::BlobIndex::Decode(""), sstable::CorruptionError);
    EXPECT_THROW((void)blob::BlobIndex::Decode(b.Encode() + "x"), sstable::CorruptionError);
    EXPECT_FALSE(IsKnownValueType(static_cast<uint8_t>(ValueType::kTypeBlobIndex)));  // never in a WAL
    EXPECT_TRUE(IsKnownTableValueType(static_cast<uint8_t>(ValueType::kTypeBlobIndex)));
}

TEST(BlobFormatTest, ManifestRecordsBlobReferences) {
    VersionEdit edit;
    TableFileInfo t;
    t.number = 12;
    t.file_size = 100;
    t.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    t.largest = InternalKey("b", 2, ValueType::kTypeBlobIndex);
    t.blob_files = {3, 9, 11};
    edit.AddFile(t);
    const VersionEdit decoded = VersionEdit::Decode(edit.Encode());
    EXPECT_EQ(decoded, edit);
    EXPECT_EQ(decoded.new_files.at(0).blob_files, (std::vector<uint64_t>{3, 9, 11}));
}

TEST(BlobFormatTest, ManifestRecordsBlobBytes) {
    VersionEdit edit;
    TableFileInfo t;
    t.number = 12;
    t.file_size = 100;
    t.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    t.largest = InternalKey("b", 2, ValueType::kTypeBlobIndex);
    t.blob_files = {3, 9};
    t.blob_bytes = {4000, 17};
    edit.AddFile(t);
    TableFileInfo old = t;  // written by a build that didn't record bytes
    old.number = 13;
    old.blob_bytes.clear();
    edit.AddFile(old);
    const VersionEdit decoded = VersionEdit::Decode(edit.Encode());
    EXPECT_EQ(decoded, edit);
    EXPECT_EQ(decoded.new_files.at(0).blob_bytes, (std::vector<uint64_t>{4000, 17}));
    EXPECT_TRUE(decoded.new_files.at(1).blob_bytes.empty());
}

// ---------------------------------------------------------------------------
// DB
// ---------------------------------------------------------------------------

namespace {

class BlobDbTest : public ::testing::TestWithParam<bool> {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }

    Options BlobDbOptions() const {
        Options o;
        o.create_if_missing = true;
        o.use_background_thread = GetParam();
        o.write_buffer_size = 64 * 1024;
        o.compaction.max_bytes_for_level_base = 64 * 1024;
        o.compaction.target_file_size = 32 * 1024;
        o.blob.enable = true;
        o.blob.min_blob_size = 512;
        o.blob.blob_file_size = 256 * 1024;
        return o;
    }

    ScopedTempDir tmp_;
};

}  // namespace

TEST_P(BlobDbTest, LargeValuesGoToBlobFilesAndEveryReadSeesThem) {
    auto db = DB::Open(BlobDbOptions(), dir());
    std::map<std::string, std::string> model;
    for (int i = 0; i < 300; ++i) {
        const std::string v = i % 3 == 0 ? "small" + std::to_string(i) : Big(i);
        db->Put({}, Key(i), v);
        model[Key(i)] = v;
    }
    db->Flush();
    db->WaitForBackgroundWork();
    ASSERT_FALSE(BlobFilesIn(dir()).empty());
    // The tables hold indexes, not the values: far smaller than the data.
    EXPECT_LT(std::stoull(*db->GetProperty("kv.total-sst-size")), 200u * 2000 / 10);

    EXPECT_EQ(Scan(*db), model);
    EXPECT_EQ(ScanBackward(*db), model);
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
    const std::vector<std::string> owned{Key(1), Key(3), Key(999), Key(2)};
    const std::vector<std::string_view> keys(owned.begin(), owned.end());
    const auto got = db->MultiGet({}, keys);
    EXPECT_EQ(got[0], Big(1));
    EXPECT_EQ(got[1], "small3");
    EXPECT_EQ(got[2], std::nullopt);
    EXPECT_EQ(got[3], Big(2));
    // Seeks land on blob-backed entries too, in both directions.
    auto it = db->NewIterator({});
    it->Seek(Key(100));
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->value(), Big(100));
    it->Next();
    EXPECT_EQ(it->value(), Big(101));
    it->Prev();
    EXPECT_EQ(it->value(), Big(100));
    it->Prev();
    EXPECT_EQ(it->value(), "small99");
    it->SeekForPrev(Key(202));
    EXPECT_EQ(it->value(), Big(202));
    it.reset();

    db->VerifyChecksums();
    db.reset();
    db = DB::Open(BlobDbOptions(), dir());
    EXPECT_EQ(Scan(*db), model);
}

TEST_P(BlobDbTest, CompactionsMoveIndexesNotValues) {
    Options o = BlobDbOptions();
    o.blob.gc_age_cutoff = 0;  // no relocation: compactions never touch the blob files
    auto db = DB::Open(o, dir());
    uint64_t user_bytes = 0;
    for (int i = 0; i < 1500; ++i) {
        const std::string v = Big(i);
        db->Put({}, Key(i), v);
        user_bytes += v.size();
    }
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    const CompactionStats stats = db->GetCompactionStats();
    EXPECT_GT(stats.compactions, 0u);
    EXPECT_EQ(stats.blob_bytes_written, 0u);
    EXPECT_LT(stats.bytes_written, user_bytes / 20);  // only indexes and keys were rewritten
    EXPECT_GE(BlobBytesIn(dir()), user_bytes / 2);   // the values are written once, in blob files
    for (int i = 0; i < 1500; i += 7) ASSERT_EQ(db->Get({}, Key(i)), Big(i)) << i;
}

TEST_P(BlobDbTest, OverwritesBecomeGarbageThatRelocationReclaims) {
    Options o = BlobDbOptions();
    o.blob.gc_age_cutoff = 1.0;  // a compaction relocates everything it meets
    auto db = DB::Open(o, dir());
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 400; ++i) db->Put({}, Key(i), Big(i, round));
        db->Flush();
    }
    db->WaitForBackgroundWork();
    const uint64_t live_bytes = 400ull * 2000;
    // Two full compactions: the first relocates every live value into new
    // blob files, after which no table points into the old ones.
    db->CompactRange(std::nullopt, std::nullopt);
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    EXPECT_LT(BlobBytesIn(dir()), live_bytes * 2) << BlobFilesIn(dir()).size() << " blob files";
    EXPECT_GT(db->GetCompactionStats().blobs_relocated, 0u);
    for (int i = 0; i < 400; ++i) ASSERT_EQ(db->Get({}, Key(i)), Big(i, 5)) << i;

    // Deleting everything and compacting leaves no blob file at all.
    for (int i = 0; i < 400; ++i) db->Delete({}, Key(i));
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    EXPECT_TRUE(BlobFilesIn(dir()).empty());
    EXPECT_TRUE(Scan(*db).empty());
}

// Forced GC: with age-based relocation off, a blob file that is mostly
// garbage is still reclaimed once its garbage passes gc_force_threshold.
TEST_P(BlobDbTest, ForcedGcReclaimsAFileThatIsMostlyGarbage) {
    for (const bool force : {false, true}) {
        SCOPED_TRACE(force ? "forced GC" : "no forced GC");
        ScopedTempDir tmp;
        Options o = BlobDbOptions();
        o.blob.gc_age_cutoff = 0;
        o.blob.blob_file_size = 1 << 20;  // one blob file per flush
        o.blob.gc_force_threshold = force ? 0.5 : 1.0;
        o.write_buffer_size = 4 << 20;
        auto db = DB::Open(o, tmp.path() / "db");
        for (int i = 0; i < 400; ++i) db->Put({}, Key(i), Big(i));
        db->Flush();
        const std::vector<fs::path> first = BlobFilesIn(tmp.path() / "db");
        ASSERT_EQ(first.size(), 1u);
        EXPECT_EQ(*db->GetProperty("kv.blob-garbage-size"), "0");
        // Three quarters of those values are overwritten (into a new blob
        // file); a full compaction drops the old versions.
        for (int i = 0; i < 300; ++i) db->Put({}, Key(i), Big(i, 1));
        db->Flush();
        db->CompactRange(std::nullopt, std::nullopt);
        db->WaitForBackgroundWork();
        if (!force) {
            // Nothing relocates: the first file stays, 3/4 garbage.
            EXPECT_TRUE(fs::exists(first[0]));
            const double garbage = std::stod(*db->GetProperty("kv.blob-garbage-size"));
            EXPECT_GT(garbage, 0.7 * 400 * 2000);
            EXPECT_EQ(db->GetCompactionStats().blob_gc_compactions, 0u);
        } else {
            // A write and flush give the picker its turn (it also ran after
            // the overwrite flush, but then nothing was garbage yet).
            db->Put({}, "zzz", "x");
            db->Flush();
            db->WaitForBackgroundWork();
            EXPECT_FALSE(fs::exists(first[0]));
            EXPECT_GT(db->GetCompactionStats().blob_gc_compactions, 0u);
            EXPECT_EQ(db->GetCompactionStats().blobs_relocated, 100u);
            EXPECT_EQ(*db->GetProperty("kv.blob-garbage-size"), "0");
        }
        for (int i = 0; i < 400; ++i) ASSERT_EQ(db->Get({}, Key(i)), Big(i, i < 300 ? 1 : 0)) << i;
        db.reset();
        db = DB::Open(o, tmp.path() / "db");  // the bytes survive in the manifest
        for (int i = 0; i < 400; i += 13) ASSERT_EQ(db->Get({}, Key(i)), Big(i, i < 300 ? 1 : 0)) << i;
        if (force) {
            EXPECT_EQ(*db->GetProperty("kv.blob-garbage-size"), "0");
        }
    }
}

TEST_P(BlobDbTest, ForcedGcWithUniversalCompaction) {
    Options o = BlobDbOptions();
    o.compaction.style = CompactionStyle::kUniversal;
    o.compaction.level0_file_num_compaction_trigger = 8;
    o.level0_slowdown_writes_trigger = 20;
    o.level0_stop_writes_trigger = 30;
    o.blob.gc_age_cutoff = 0;
    o.blob.blob_file_size = 1 << 20;
    o.blob.gc_force_threshold = 0.3;
    o.write_buffer_size = 4 << 20;
    auto db = DB::Open(o, dir());
    std::map<std::string, std::string> model;
    std::mt19937 rng(9);
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 200; ++i) {
            const int k = static_cast<int>(rng() % 300);
            db->Put({}, Key(k), Big(k, round));
            model[Key(k)] = Big(k, round);
        }
        db->Flush();
        db->CompactRange(std::nullopt, std::nullopt);  // one run: old versions dropped
        db->Put({}, "zzz", std::to_string(round));
        model["zzz"] = std::to_string(round);
        db->Flush();
        db->WaitForBackgroundWork();
        // No blob file is left with garbage at or past the threshold.
        const double garbage = std::stod(*db->GetProperty("kv.blob-garbage-size"));
        const double total = std::stod(*db->GetProperty("kv.total-blob-file-size"));
        EXPECT_LT(garbage, 0.3 * total + 1) << "round " << round;
    }
    EXPECT_GT(db->GetCompactionStats().blob_gc_compactions, 0u);
    EXPECT_EQ(Scan(*db), model);
}

TEST_P(BlobDbTest, SnapshotsAndIteratorsKeepTheirBlobFiles) {
    Options o = BlobDbOptions();
    o.blob.gc_age_cutoff = 1.0;
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 200; ++i) db->Put({}, Key(i), Big(i, 0));
    db->Flush();
    auto snap = db->GetSnapshot();
    auto old_iter = db->NewIterator({});  // pins the version (and its blob files)
    for (int i = 0; i < 200; ++i) db->Put({}, Key(i), Big(i, 1));
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();

    ReadOptions at_snapshot;
    at_snapshot.snapshot = snap->sequence();
    for (int i = 0; i < 200; i += 13) {
        ASSERT_EQ(db->Get(at_snapshot, Key(i)), Big(i, 0)) << i;
        ASSERT_EQ(db->Get({}, Key(i)), Big(i, 1)) << i;
    }
    int n = 0;
    for (old_iter->SeekToFirst(); old_iter->Valid(); old_iter->Next(), ++n) {
        ASSERT_EQ(old_iter->value(), Big(n, 0)) << n;
    }
    EXPECT_EQ(n, 200);
    const size_t pinned_files = BlobFilesIn(dir()).size();

    // Let go of both: the old values' files can go with the next compaction.
    old_iter.reset();
    snap.reset();
    db->CompactRange(std::nullopt, std::nullopt);
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    EXPECT_LT(BlobFilesIn(dir()).size(), pinned_files);
    EXPECT_LE(BlobBytesIn(dir()), 200ull * 2000 * 2);
    for (int i = 0; i < 200; i += 13) ASSERT_EQ(db->Get({}, Key(i)), Big(i, 1)) << i;
}

TEST_P(BlobDbTest, MergesAndCompactionFiltersSeeTheRealValues) {
    struct UpperFilter : CompactionFilter {
        std::string Name() const override { return "upper"; }
        Decision Filter(int, std::string_view key, std::string_view value, std::string* new_value) const override {
            if (key == Key(1)) return Decision::kRemove;
            if (!value.starts_with("big")) return Decision::kKeep;
            *new_value = "BIG" + std::string(value.substr(3));
            return Decision::kChangeValue;
        }
    };
    Options o = BlobDbOptions();
    o.merge_operator = std::make_shared<StringAppendOperator>("|");
    o.compaction_filter = std::make_shared<UpperFilter>();
    auto db = DB::Open(o, dir());
    db->Put({}, Key(0), Big(0));
    db->Put({}, Key(1), Big(1));
    db->Flush();
    db->Merge({}, Key(0), "tail");
    EXPECT_EQ(db->Get({}, Key(0)), Big(0) + "|tail");  // memtable operand over a blob base
    auto it = db->NewIterator({});
    it->SeekToFirst();
    EXPECT_EQ(it->value(), Big(0) + "|tail");
    it->SeekToLast();
    EXPECT_EQ(it->key(), Key(1));
    it->Prev();
    EXPECT_EQ(it->value(), Big(0) + "|tail");
    it.reset();

    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    // The filter saw the merged value, and the result went back to a blob.
    EXPECT_EQ(db->Get({}, Key(0)), "BIG" + Big(0).substr(3) + "|tail");
    EXPECT_EQ(db->Get({}, Key(1)), std::nullopt);
}

TEST_P(BlobDbTest, TransactionsReadBlobValues) {
    auto db = DB::Open(BlobDbOptions(), dir());
    db->Put({}, Key(1), Big(1));
    db->Flush();
    auto txn = db->BeginTransaction();
    EXPECT_EQ(txn->GetForUpdate({}, Key(1)), Big(1));
    txn->Put(Key(2), Big(2));
    auto it = txn->NewIterator({});
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->value(), Big(1));
    it->Next();
    EXPECT_EQ(it->value(), Big(2));
    it.reset();
    txn->Commit();
    db->Flush();
    EXPECT_EQ(db->Get({}, Key(2)), Big(2));
}

TEST_P(BlobDbTest, ChangingTheOptionsAtRuntime) {
    Options o = BlobDbOptions();
    o.blob.gc_age_cutoff = 1.0;
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), Big(i));
    db->Flush();
    ASSERT_FALSE(BlobFilesIn(dir()).empty());

    // Turned off: new large values stay inline, and relocation moves the
    // old ones back into the tables.
    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
    m.blob.enable = false;
    db->SetColumnFamilyOptions(nullptr, m);
    for (int i = 100; i < 150; ++i) db->Put({}, Key(i), Big(i));
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    EXPECT_TRUE(BlobFilesIn(dir()).empty());
    for (int i = 0; i < 150; ++i) ASSERT_EQ(db->Get({}, Key(i)), Big(i)) << i;

    // On again, with a lower threshold and compression.
    m.blob.enable = true;
    m.blob.min_blob_size = 10;
    m.blob.compression = sstable::DefaultCompression();
    db->SetColumnFamilyOptions(nullptr, m);
    db->Put({}, "short", "0123456789abc");
    db->Flush();
    EXPECT_FALSE(BlobFilesIn(dir()).empty());
    EXPECT_EQ(db->Get({}, "short"), "0123456789abc");

    m.blob.gc_age_cutoff = 2;
    EXPECT_THROW(db->SetColumnFamilyOptions(nullptr, m), std::invalid_argument);
    m.blob.gc_age_cutoff = 0.25;
    m.blob.gc_force_threshold = -0.1;
    EXPECT_THROW(db->SetColumnFamilyOptions(nullptr, m), std::invalid_argument);
    m.blob.gc_force_threshold = 0.5;
    db->SetColumnFamilyOptions(nullptr, m);
}

TEST_P(BlobDbTest, OrphanAndMissingBlobFilesOnOpen) {
    {
        auto db = DB::Open(BlobDbOptions(), dir());
        for (int i = 0; i < 50; ++i) db->Put({}, Key(i), Big(i));
        db->Flush();
    }
    // A blob file nothing points to (a flush that crashed before its
    // manifest edit) is removed on Open.
    {
        blob::BlobFileWriter orphan(dir(), 99999, sstable::CompressionType::kNone, false);
        orphan.Add("x", "y");
        orphan.Finish();
    }
    ASSERT_TRUE(fs::exists(blob::BlobFileName(dir(), 99999)));
    {
        auto db = DB::Open(BlobDbOptions(), dir());
        EXPECT_FALSE(fs::exists(blob::BlobFileName(dir(), 99999)));
        EXPECT_EQ(db->Get({}, Key(7)), Big(7));
    }
    // A blob file a live table points to is gone: Open refuses.
    for (const auto& p : BlobFilesIn(dir())) fs::remove(p);
    EXPECT_THROW((void)DB::Open(BlobDbOptions(), dir()), ManifestCorruptionError);
}

TEST_P(BlobDbTest, CheckpointsBackupsAndRepairKeepTheValues) {
    auto db = DB::Open(BlobDbOptions(), dir());
    for (int i = 0; i < 120; ++i) db->Put({}, Key(i), Big(i));
    db->Flush();
    for (int i = 120; i < 150; ++i) db->Put({}, Key(i), Big(i));  // some only in the WAL
    const auto model = Scan(*db);

    const fs::path cp = tmp_.path() / "cp";
    const CheckpointInfo info = db->CreateCheckpoint(cp);
    EXPECT_GT(info.blob_files, 0u);
    EXPECT_FALSE(BlobFilesIn(cp).empty());

    const fs::path backups = tmp_.path() / "backups";
    auto engine = BackupEngine::Open(backups);
    (void)engine->CreateNewBackup(*db);
    const BackupStats second = engine->CreateNewBackup(*db);
    EXPECT_GT(second.tables_reused, 0u);  // tables and blob files are shared between backups
    db.reset();

    {
        auto copy = DB::Open(BlobDbOptions(), cp);
        EXPECT_EQ(Scan(*copy), model);
        copy->VerifyChecksums();
    }
    const fs::path restored = tmp_.path() / "restored";
    engine->RestoreDBFromBackup(engine->GetBackupInfo().back().id, restored);
    {
        auto copy = DB::Open(BlobDbOptions(), restored);
        EXPECT_EQ(Scan(*copy), model);
    }

    // Repair with the manifest gone: the tables keep pointing into the
    // blob files, which it leaves in place.
    for (const auto& e : fs::directory_iterator(dir())) {
        if (e.path().filename().string().starts_with("MANIFEST")) fs::remove(e.path());
    }
    (void)DB::Repair(dir(), BlobDbOptions());
    auto repaired = DB::Open(BlobDbOptions(), dir());
    EXPECT_EQ(Scan(*repaired), model);
    repaired->VerifyChecksums();
}

TEST_P(BlobDbTest, ReadOnlyAndSecondaryInstancesReadBlobs) {
    Options o = BlobDbOptions();
    o.blob.gc_age_cutoff = 1.0;
    auto db = DB::Open(o, dir());
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), Big(i, 0));
    db->Flush();
    auto ro = DB::OpenForReadOnly(o, dir());
    auto secondary = DB::OpenAsSecondary(o, dir());
    EXPECT_EQ(ro->Get({}, Key(5)), Big(5, 0));
    EXPECT_EQ(secondary->Get({}, Key(5)), Big(5, 0));

    // The primary rewrites everything and deletes the old blob files; the
    // secondary keeps its own open until it catches up.
    for (int i = 0; i < 100; ++i) db->Put({}, Key(i), Big(i, 1));
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    db->CompactRange(std::nullopt, std::nullopt);
    db->WaitForBackgroundWork();
    EXPECT_EQ(secondary->Get({}, Key(5)), Big(5, 0));
    secondary->TryCatchUpWithPrimary();
    EXPECT_EQ(secondary->Get({}, Key(5)), Big(5, 1));
    EXPECT_EQ(Scan(*secondary), Scan(*db));
}

TEST_P(BlobDbTest, ModelCheckWithConcurrentCompactionsAndReopen) {
    Options o = BlobDbOptions();
    o.max_background_compactions = 3;
    o.max_subcompactions = 2;
    o.blob.blob_file_size = 64 * 1024;
    o.blob.gc_force_threshold = 0.4;  // forced GC at every level, next to the other compactions
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    std::mt19937 rng(42);
    std::map<std::string, std::string> model;
    auto db = DB::Open(o, dir());
    for (int round = 0; round < 4; ++round) {
        auto snap = db->GetSnapshot();
        const auto at_snap = model;
        for (int n = 0; n < 3000; ++n) {
            const int k = static_cast<int>(rng() % 500);
            const auto op = rng() % 100;
            if (op < 50) {
                const std::string v = rng() % 2 ? Big(k, n, 600 + rng() % 3000) : "s" + std::to_string(n);
                db->Put({}, Key(k), v);
                model[Key(k)] = v;
            } else if (op < 70) {
                db->Delete({}, Key(k));
                model.erase(Key(k));
            } else if (op < 90) {
                const std::string operand = "m" + std::to_string(n);
                db->Merge({}, Key(k), operand);
                auto found = model.find(Key(k));
                if (found == model.end()) {
                    model[Key(k)] = operand;
                } else {
                    found->second += "," + operand;
                }
            } else {
                const int end = k + static_cast<int>(rng() % 20);
                db->DeleteRange({}, Key(k), Key(end));
                model.erase(model.lower_bound(Key(k)), model.lower_bound(Key(end)));
            }
        }
        db->WaitForBackgroundWork();
        ReadOptions ro;
        ro.snapshot = snap->sequence();
        EXPECT_EQ(Scan(*db, ro), at_snap) << "round " << round;
        snap.reset();
        EXPECT_EQ(Scan(*db), model) << "round " << round;
        EXPECT_EQ(ScanBackward(*db), model) << "round " << round;
        db->VerifyChecksums();
        db.reset();
        db = DB::Open(o, dir());
        EXPECT_EQ(Scan(*db), model) << "round " << round;
    }
}

// A simulated crash at each step of a flush or compaction: the reopened
// database has all its data, and exactly the blob files its tables use.
class BlobCrashTest : public ::testing::TestWithParam<const char*> {};

TEST_P(BlobCrashTest, RecoversWithAllValuesAndNoStrayBlobFiles) {
    struct SimulatedCrash : std::runtime_error {
        SimulatedCrash() : std::runtime_error("simulated crash") {}
    };
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    Options o;
    o.use_background_thread = false;
    o.write_buffer_size = 64 * 1024;
    o.compaction.level0_file_num_compaction_trigger = 3;
    o.blob.enable = true;
    o.blob.min_blob_size = 512;
    o.blob.gc_age_cutoff = 1.0;
    std::map<std::string, std::string> model;  // acknowledged writes
    {
        Options crashing = o;
        const std::string point = GetParam();
        auto count = std::make_shared<int>(0);
        crashing.fault_injection_hook = [point, count](std::string_view p) {
            if (p == point && ++*count == 3) throw SimulatedCrash();
        };
        auto db = DB::Open(crashing, dir);
        try {
            for (int round = 0; round < 50; ++round) {
                for (int i = 0; i < 40; ++i) {
                    db->Put({}, Key(i), Big(i, round));
                    model[Key(i)] = Big(i, round);
                }
                db->Flush();
            }
            FAIL() << "never crashed at " << point;
        } catch (const SimulatedCrash&) {
        } catch (const DbWriteError&) {
            // the write that hit a dead flush: not acknowledged
        }
    }
    // Unsynced writes are in the WAL file (only the process died), so
    // everything acknowledged is there.
    auto db = DB::Open(o, dir);
    EXPECT_EQ(Scan(*db), model);
    db->VerifyChecksums();
    // Every blob file on disk is one a table uses: Open removed the strays.
    EXPECT_EQ(BlobFilesIn(dir).size(), std::stoull(*db->GetProperty("kv.num-blob-files")));
    EXPECT_GT(BlobFilesIn(dir).size(), 0u);
    db->CompactRange(std::nullopt, std::nullopt);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(Scan(*db), model);
    EXPECT_EQ(BlobFilesIn(dir).size(), std::stoull(*db->GetProperty("kv.num-blob-files")));
    EXPECT_LE(BlobBytesIn(dir), 40ull * 2000 * 2);
}

INSTANTIATE_TEST_SUITE_P(Points, BlobCrashTest,
                         ::testing::Values("flush:after_table_written", "compaction:after_tables_written",
                                           "compaction:before_delete_inputs", "manifest:write"));

INSTANTIATE_TEST_SUITE_P(SyncAndBackground, BlobDbTest, ::testing::Bool(),
                         [](const auto& p) { return p.param ? "Background" : "Sync"; });
