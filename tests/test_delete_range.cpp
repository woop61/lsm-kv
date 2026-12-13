// DeleteRange (range tombstones) and MultiGet: the fragmenter, memtable and
// table storage, reads, iterators, snapshots, persistence, compaction
// (dropping covered data, splitting tombstones across outputs, dropping
// obsolete tombstones), and a randomized model test with reopens.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/version_edit.hpp"
#include "support/temp_dir.hpp"
#include "table/range_del.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

using sstable::FragmentedRangeTombstones;
using sstable::RangeTombstone;

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%05d", i);
    return buf;
}

using Model = std::map<std::string, std::string>;

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 8 * 1024;
    o.table_options.block_size = 512;
    o.table_options.sync = false;
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.level0_file_num_compaction_trigger = 3;
    o.compaction.max_bytes_for_level_base = 24 * 1024;
    o.compaction.level_size_multiplier = 3;
    o.compaction.target_file_size = 4 * 1024;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

std::vector<std::pair<std::string, std::string>> Scan(DB& db, const ReadOptions& ro = {}) {
    std::vector<std::pair<std::string, std::string>> out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    return out;
}

std::vector<std::pair<std::string, std::string>> ScanBackward(DB& db, const ReadOptions& ro = {}) {
    std::vector<std::pair<std::string, std::string>> out;
    auto it = db.NewIterator(ro);
    for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    std::reverse(out.begin(), out.end());
    return out;
}

std::vector<std::pair<std::string, std::string>> Rows(const Model& m) { return {m.begin(), m.end()}; }

void ModelDeleteRange(Model& m, const std::string& b, const std::string& e) {
    m.erase(m.lower_bound(b), m.lower_bound(e));
}

}  // namespace

// ---------------------------------------------------------------------------
// Fragmenter
// ---------------------------------------------------------------------------

TEST(RangeTombstoneFragmentsTest, OverlappingTombstonesAreSplit) {
    FragmentedRangeTombstones f({{"a", "e", 10}, {"c", "g", 20}, {"x", "y", 5}, {"m", "m", 7}});
    using Fragment = FragmentedRangeTombstones::Fragment;
    const std::vector<Fragment> expected{
            {"a", "c", {10}}, {"c", "e", {20, 10}}, {"e", "g", {20}}, {"x", "y", {5}}};
    EXPECT_EQ(f.fragments(), expected);
    EXPECT_EQ(f.NumTombstones(), 5u);

    EXPECT_EQ(f.MaxCoveringSeq("a", 100), 10u);
    EXPECT_EQ(f.MaxCoveringSeq("d", 100), 20u);
    EXPECT_EQ(f.MaxCoveringSeq("d", 15), 10u);  // the newer one is invisible at 15
    EXPECT_EQ(f.MaxCoveringSeq("d", 9), 0u);
    EXPECT_EQ(f.MaxCoveringSeq("g", 100), 0u);  // end is exclusive
    EXPECT_EQ(f.MaxCoveringSeq("0", 100), 0u);
    EXPECT_EQ(f.MaxCoveringSeq("xa", 100), 5u);
    EXPECT_TRUE(f.Covers("d", 19, 100));
    EXPECT_FALSE(f.Covers("d", 20, 100));
}

TEST(RangeTombstoneFragmentsTest, AdjacentIdenticalFragmentsMerge) {
    FragmentedRangeTombstones f({{"a", "c", 3}, {"c", "e", 3}});
    ASSERT_EQ(f.fragments().size(), 1u);
    EXPECT_EQ(f.fragments()[0].begin, "a");
    EXPECT_EQ(f.fragments()[0].end, "e");
}

TEST(RangeTombstoneFragmentsTest, EncodeDecodeRoundTripAndValidation) {
    FragmentedRangeTombstones f({{"a", "e", 10}, {"c", "g", 20}});
    const std::string encoded = f.Encode();
    EXPECT_EQ(FragmentedRangeTombstones::Decode(encoded).fragments(), f.fragments());
    EXPECT_TRUE(FragmentedRangeTombstones::Decode(FragmentedRangeTombstones().Encode()).empty());

    for (size_t n = 0; n < encoded.size(); ++n) {
        EXPECT_THROW(FragmentedRangeTombstones::Decode(encoded.substr(0, n)), sstable::CorruptionError) << n;
    }
    // Out of order / overlapping fragments are corruption.
    auto bad = FragmentedRangeTombstones::FromFragments({{"c", "e", {1}}, {"a", "d", {2}}});
    EXPECT_THROW(FragmentedRangeTombstones::Decode(bad.Encode()), sstable::CorruptionError);
    auto unsorted_seqs = FragmentedRangeTombstones::FromFragments({{"a", "b", {1, 2}}});
    EXPECT_THROW(FragmentedRangeTombstones::Decode(unsorted_seqs.Encode()), sstable::CorruptionError);
}

TEST(RangeTombstoneMemTableTest, CoverageAndEmptiness) {
    MemTable mem;
    mem.AddRangeTombstone(5, "b", "d");
    EXPECT_FALSE(mem.Empty());  // must still be flushed
    EXPECT_EQ(mem.NumEntries(), 0u);
    mem.Add(6, ValueType::kTypeRangeDeletion, "c", "f");
    mem.AddRangeTombstone(7, "x", "x");  // empty: ignored
    EXPECT_EQ(mem.NumRangeTombstones(), 2u);
    EXPECT_EQ(mem.MaxCoveringTombstone("a", 100), 0u);
    EXPECT_EQ(mem.MaxCoveringTombstone("b", 100), 5u);
    EXPECT_EQ(mem.MaxCoveringTombstone("c", 100), 6u);
    EXPECT_EQ(mem.MaxCoveringTombstone("c", 5), 5u);
    EXPECT_EQ(mem.MaxCoveringTombstone("f", 100), 0u);
}

TEST(RangeTombstoneVersionEditTest, RoundTripsAtEveryLevel) {
    VersionEdit edit;
    for (int level : {0, 3}) {
        TableFileInfo f;
        f.number = 10 + static_cast<uint64_t>(level);
        f.file_size = 100;
        f.level = level;
        f.smallest = InternalKey("a", 5, ValueType::kTypeRangeDeletion);
        f.largest = sstable::RangeTombstoneSentinel("m");
        f.num_range_deletions = 2;
        edit.AddFile(f);
    }
    EXPECT_EQ(VersionEdit::Decode(edit.Encode()), edit);
}

// ---------------------------------------------------------------------------
// DB
// ---------------------------------------------------------------------------

namespace {

class DeleteRangeTest : public ::testing::Test {
protected:
    void Open(Options o = SmallOptions()) {
        db_.reset();
        db_ = DB::Open(o, dir_.path());
    }

    void PutRange(int from, int to, const std::string& tag) {
        for (int i = from; i < to; ++i) {
            const std::string v = tag + "-" + std::to_string(i) + std::string(30, 'v');
            db_->Put({}, Key(i), v);
            model_[Key(i)] = v;
        }
    }

    void DeleteRange(int from, int to) {
        db_->DeleteRange({}, Key(from), Key(to));
        ModelDeleteRange(model_, Key(from), Key(to));
    }

    void Verify(const std::string& where) {
        SCOPED_TRACE(where);
        EXPECT_EQ(Scan(*db_), Rows(model_));
        EXPECT_EQ(ScanBackward(*db_), Rows(model_));
        for (int i = 0; i < 600; i += 7) {
            auto it = model_.find(Key(i));
            ASSERT_EQ(db_->Get({}, Key(i)), it == model_.end() ? std::nullopt : std::optional<std::string>(it->second))
                    << Key(i);
        }
    }

    ScopedTempDir dir_;
    std::unique_ptr<DB> db_;
    Model model_;
};

}  // namespace

TEST_F(DeleteRangeTest, HidesKeysInTheRangeOnly) {
    Open();
    PutRange(0, 100, "a");
    DeleteRange(20, 40);
    EXPECT_EQ(db_->Get({}, Key(19)), model_.at(Key(19)));
    EXPECT_FALSE(db_->Get({}, Key(20)).has_value());  // begin is inclusive
    EXPECT_FALSE(db_->Get({}, Key(39)).has_value());
    EXPECT_EQ(db_->Get({}, Key(40)), model_.at(Key(40)));  // end is exclusive
    Verify("memtable");

    // Writes after the tombstone are visible again.
    PutRange(30, 35, "b");
    Verify("rewritten");
}

TEST_F(DeleteRangeTest, InvalidAndEmptyRanges) {
    Open();
    PutRange(0, 10, "a");
    EXPECT_THROW(db_->DeleteRange({}, Key(5), Key(2)), std::invalid_argument);
    const SequenceNumber before = db_->LastSequence();
    db_->DeleteRange({}, Key(5), Key(5));
    EXPECT_EQ(db_->LastSequence(), before);  // nothing written
    Verify("unchanged");
}

TEST_F(DeleteRangeTest, SnapshotsTakenBeforeStillSeeTheKeys) {
    Open();
    PutRange(0, 100, "a");
    const Model before = model_;
    auto snap = db_->GetSnapshot();
    DeleteRange(10, 90);
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);

    ReadOptions old_view;
    old_view.snapshot = snap->sequence();
    EXPECT_EQ(Scan(*db_, old_view), Rows(before));
    EXPECT_EQ(ScanBackward(*db_, old_view), Rows(before));
    EXPECT_EQ(db_->Get(old_view, Key(50)), before.at(Key(50)));
    Verify("current");
}

TEST_F(DeleteRangeTest, SurvivesFlushCompactionAndReopen) {
    Open();
    PutRange(0, 400, "a");
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);  // data in a deep level
    DeleteRange(50, 300);
    Verify("tombstone in memtable over tables");
    Open();  // replayed from the WAL
    Verify("after reopen (WAL)");
    db_->Flush();
    bool table_has_tombstone = false;
    for (const auto& info : db_->LiveTableInfos()) table_has_tombstone |= info.num_range_deletions > 0;
    EXPECT_TRUE(table_has_tombstone);
    Verify("tombstone in an L0 table");
    Open();
    Verify("after reopen (manifest)");
}

TEST_F(DeleteRangeTest, CompactionDropsCoveredDataAndTheTombstone) {
    Open();
    PutRange(0, 400, "a");
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);
    uint64_t entries_before = 0;
    for (const auto& info : db_->LiveTableInfos()) entries_before += info.num_entries;
    ASSERT_EQ(entries_before, 400u);

    DeleteRange(0, 300);
    db_->CompactRange(std::nullopt, std::nullopt);
    uint64_t entries = 0;
    uint64_t tombstones = 0;
    for (const auto& info : db_->LiveTableInfos()) {
        entries += info.num_entries;
        tombstones += info.num_range_deletions;
    }
    EXPECT_EQ(entries, 100u);   // covered versions are gone
    EXPECT_EQ(tombstones, 0u);  // and the tombstone has nothing left to hide
    Verify("compacted");
}

TEST_F(DeleteRangeTest, DeletingEverythingLeavesNoTables) {
    Open();
    PutRange(0, 200, "a");
    db_->Flush();
    DeleteRange(0, 1000);
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db_->NumTableFiles(), 0u);
    Verify("empty");
}

TEST_F(DeleteRangeTest, TombstonesSplitAcrossCompactionOutputs) {
    Open();
    PutRange(0, 600, "a");
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);
    // A snapshot keeps the covered data alive, so compaction must keep both
    // the data and the tombstone, and cut the tombstone at output boundaries.
    auto snap = db_->GetSnapshot();
    const Model before = model_;
    DeleteRange(100, 500);
    db_->CompactRange(std::nullopt, std::nullopt);

    const auto infos = db_->LiveTableInfos();
    int with_tombstones = 0;
    bool sentinel_boundary = false;
    for (size_t i = 0; i < infos.size(); ++i) {
        with_tombstones += infos[i].num_range_deletions > 0 ? 1 : 0;
        if (sstable::IsRangeTombstoneSentinel(infos[i].largest) && i + 1 < infos.size() &&
            infos[i + 1].level == infos[i].level) {
            sentinel_boundary = true;
            EXPECT_EQ(infos[i].largest.user_key(), infos[i + 1].smallest.user_key());
        }
    }
    EXPECT_GT(with_tombstones, 1);
    EXPECT_TRUE(sentinel_boundary);
    Verify("split");
    ReadOptions old_view;
    old_view.snapshot = snap->sequence();
    EXPECT_EQ(Scan(*db_, old_view), Rows(before));

    Open();  // the level invariants (with exclusive ends) survive a reopen
    Verify("reopened");
    snap.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    uint64_t tombstones = 0;
    for (const auto& info : db_->LiveTableInfos()) tombstones += info.num_range_deletions;
    EXPECT_EQ(tombstones, 0u);
    Verify("snapshot released");
}

TEST_F(DeleteRangeTest, IteratorBoundsAndSeeks) {
    Open();
    PutRange(0, 100, "a");
    db_->Flush();
    DeleteRange(10, 20);
    DeleteRange(15, 30);
    ReadOptions ro;
    ro.lower_bound = Key(12);
    ro.upper_bound = Key(35);
    auto it = db_->NewIterator(ro);
    it->Seek(Key(12));
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(30));
    it->SeekForPrev(Key(29));
    EXPECT_FALSE(it->Valid());
    it->SeekToLast();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(34));
    it->Prev();
    it->Prev();
    it->Prev();
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(30));
    it->Prev();
    EXPECT_FALSE(it->Valid());
}

namespace {

// Random Put / Delete / DeleteRange / Flush / CompactRange / reopen,
// checked against a model, including old snapshots.
void RunModel(bool background, uint32_t seed) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.use_background_thread = background;
    auto db = DB::Open(o, dir.path());
    Model model;
    std::mt19937 rng(seed);
    struct Snap {
        std::shared_ptr<const Snapshot> snap;
        Model model;
    };
    std::vector<Snap> snaps;
    auto check = [&](const std::string& where) {
        SCOPED_TRACE(where);
        if (background) db->WaitForBackgroundWork();
        ASSERT_EQ(Scan(*db), Rows(model));
        ASSERT_EQ(ScanBackward(*db), Rows(model));
        std::vector<std::string> keys;
        for (int i = 0; i < 60; ++i) keys.push_back(Key(static_cast<int>(rng() % 700)));
        std::vector<std::string_view> views(keys.begin(), keys.end());
        const auto got = db->MultiGet({}, views);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto it = model.find(keys[i]);
            ASSERT_EQ(got[i], it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << keys[i];
            ASSERT_EQ(db->Get({}, keys[i]), got[i]);
        }
        for (const Snap& s : snaps) {
            ReadOptions ro;
            ro.snapshot = s.snap->sequence();
            ASSERT_EQ(Scan(*db, ro), Rows(s.model));
        }
    };
    for (int step = 0; step < 3000; ++step) {
        const auto op = rng() % 100;
        if (op < 55) {
            const std::string k = Key(static_cast<int>(rng() % 700));
            const std::string v = "v" + std::to_string(step) + std::string(rng() % 60, 'x');
            db->Put({}, k, v);
            model[k] = v;
        } else if (op < 65) {
            const std::string k = Key(static_cast<int>(rng() % 700));
            db->Delete({}, k);
            model.erase(k);
        } else if (op < 72) {
            const int b = static_cast<int>(rng() % 700);
            const int e = b + static_cast<int>(rng() % 120);
            db->DeleteRange({}, Key(b), Key(e));
            ModelDeleteRange(model, Key(b), Key(e));
        } else if (op < 74) {
            db->Flush();
        } else if (op < 75) {
            const int b = static_cast<int>(rng() % 700);
            db->CompactRange(Key(b), Key(b + 200));
        } else if (op < 76 && snaps.size() < 3) {
            snaps.push_back({db->GetSnapshot(), model});
        } else if (op < 77 && !snaps.empty()) {
            snaps.erase(snaps.begin() + static_cast<long>(rng() % snaps.size()));
        } else if (op < 78) {
            check("step " + std::to_string(step));
            if (::testing::Test::HasFatalFailure()) return;
            if (snaps.empty() && rng() % 3 == 0) {
                db.reset();
                db = DB::Open(o, dir.path());
            }
        }
    }
    check("end");
    if (::testing::Test::HasFatalFailure()) return;
    snaps.clear();
    db->CompactRange(std::nullopt, std::nullopt);
    check("fully compacted");
    if (::testing::Test::HasFatalFailure()) return;
    db.reset();
    db = DB::Open(o, dir.path());
    check("reopened");
}

}  // namespace

TEST(DeleteRangeModelTest, RandomOperationsMatchModel) {
    for (uint32_t seed = 1; seed <= 5; ++seed) {
        SCOPED_TRACE(seed);
        RunModel(false, seed);
        if (HasFatalFailure()) return;
    }
}

TEST(DeleteRangeModelTest, RandomOperationsMatchModelWithBackgroundThread) {
    for (uint32_t seed : {11u, 12u}) RunModel(true, seed);
}

// ---------------------------------------------------------------------------
// MultiGet
// ---------------------------------------------------------------------------

TEST_F(DeleteRangeTest, MultiGetMatchesGetWithDuplicatesAndMissingKeys) {
    Open();
    PutRange(0, 300, "a");
    db_->Flush();
    PutRange(100, 150, "b");
    DeleteRange(200, 250);
    std::vector<std::string> keys{Key(5), Key(120), Key(5), Key(220), Key(999), Key(299), Key(120)};
    std::vector<std::string_view> views(keys.begin(), keys.end());
    const auto got = db_->MultiGet({}, views);
    ASSERT_EQ(got.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) EXPECT_EQ(got[i], db_->Get({}, keys[i])) << keys[i];
    EXPECT_FALSE(got[3].has_value());
    EXPECT_FALSE(got[4].has_value());
    EXPECT_TRUE(db_->MultiGet({}, {}).empty());

    auto snap = db_->GetSnapshot();
    db_->Put({}, Key(5), "new");
    ReadOptions ro;
    ro.snapshot = snap->sequence();
    EXPECT_EQ(db_->MultiGet(ro, {Key(5)})[0], model_.at(Key(5)));
}

// Pairs of keys are always written together; one MultiGet must never see
// one key of a pair updated and the other not.
TEST(MultiGetConsistencyTest, OneViewForAllKeys) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.use_background_thread = true;
    auto db = DB::Open(o, dir.path());
    std::atomic<bool> stop{false};
    std::thread writer([&] {
        for (int round = 0; !stop.load(); ++round) {
            WriteBatch b;
            const std::string v = std::to_string(round) + std::string(100, 'p');
            for (int pair = 0; pair < 20; ++pair) {
                b.Put("a" + std::to_string(pair), v);
                b.Put("b" + std::to_string(pair), v);
            }
            db->Write({}, b);
        }
    });
    for (int i = 0; i < 2000; ++i) {
        const std::string p = std::to_string(i % 20);
        const std::string a = "a" + p;
        const std::string b = "b" + p;
        const auto got = db->MultiGet({}, {a, b});
        ASSERT_EQ(got[0], got[1]) << i;
    }
    stop = true;
    writer.join();
}
