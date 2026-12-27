// Unit tests for the pieces of leveled compaction: the level field in the
// manifest, MergingIterator, the entry drop rules, Version lookups and
// invariants, compaction picking and RunCompaction's output files.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/manifest.hpp"
#include "engine/memtable.hpp"
#include "engine/version.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"
#include "table/iterator.hpp"

#include <map>
#include <memory>
#include <random>
#include <string>
#include <tuple>
#include <vector>

namespace fs = std::filesystem;

namespace {

struct Entry {
    std::string key;
    SequenceNumber seq;
    ValueType type;
    std::string value;
};

Entry V(std::string key, SequenceNumber seq, std::string value) {
    return {std::move(key), seq, ValueType::kTypeValue, std::move(value)};
}
Entry D(std::string key, SequenceNumber seq) { return {std::move(key), seq, ValueType::kTypeDeletion, ""}; }

// Writes `entries` (any order) into table `number` in `dir` and opens it.
FileRef MakeTable(const fs::path& dir, uint64_t number, const std::vector<Entry>& entries, int level = 0,
                  sstable::Options options = {}) {
    MemTable mem;
    for (const auto& e : entries) mem.Add(e.seq, e.type, e.key, e.value);
    options.sync = false;
    const auto meta = sstable::FlushMemTable(mem, dir, number, options);
    TableFileInfo info = TableFileInfo::FromMeta(*meta, level);
    return std::make_shared<const FileMeta>(FileMeta{.info = info, .pinned_table = sstable::Table::Open(meta->path, options)});
}

// Every entry of an iterator as (user key, seq, type, value).
using Row = std::tuple<std::string, SequenceNumber, ValueType, std::string>;
std::vector<Row> Drain(sstable::InternalIterator& it) {
    std::vector<Row> out;
    for (it.SeekToFirst(); it.Valid(); it.Next()) {
        const auto p = sstable::ParseInternalKey(it.key());
        out.emplace_back(std::string(p.user_key), p.sequence, p.type, std::string(it.value()));
    }
    return out;
}

std::vector<Row> ReadAll(const fs::path& path) {
    sstable::TableIterator it(sstable::Table::Open(path));
    return Drain(it);
}

TableFileInfo InfoAt(uint64_t number, int level, std::string_view lo, std::string_view hi) {
    TableFileInfo f;
    f.number = number;
    f.file_size = 100;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    return f;
}

// A FileMeta without a real table, for picking / invariant tests.
FileRef Fake(uint64_t number, int level, std::string_view lo, std::string_view hi, uint64_t size = 100) {
    TableFileInfo f = InfoAt(number, level, lo, hi);
    f.file_size = size;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

std::vector<uint64_t> Numbers(const std::vector<FileRef>& files) {
    std::vector<uint64_t> out;
    for (const auto& f : files) out.push_back(f->info.number);
    return out;
}

}  // namespace

// ---------------------------------------------------------------------------
// VersionEdit: levels
// ---------------------------------------------------------------------------

TEST(VersionEditLevelTest, LevelsRoundTrip) {
    VersionEdit e;
    for (int level = 0; level < kNumLevels; ++level) {
        e.AddFile(InfoAt(static_cast<uint64_t>(10 + level), level, "a", "b"));
    }
    const VersionEdit d = VersionEdit::Decode(e.Encode());
    EXPECT_EQ(d, e);
    for (int level = 0; level < kNumLevels; ++level) EXPECT_EQ(d.new_files[static_cast<size_t>(level)].level, level);
}

TEST(VersionEditLevelTest, LevelZeroUsesTheOriginalTag) {
    // Databases that never compacted must stay readable by older binaries.
    VersionEdit e;
    e.AddFile(InfoAt(7, 0, "a", "b"));
    const std::string encoded = e.Encode();
    std::string_view enc = encoded;
    const auto tag = coding::GetVarint32(enc);
    ASSERT_TRUE(tag.has_value());
    EXPECT_EQ(*tag, VersionEdit::kNewFile);
}

TEST(VersionEditLevelTest, DeeperLevelsUseTheLevelTag) {
    VersionEdit e;
    e.AddFile(InfoAt(7, 3, "a", "b"));
    const std::string encoded = e.Encode();
    std::string_view enc = encoded;
    EXPECT_EQ(coding::GetVarint32(enc), VersionEdit::kNewFileAtLevel);
    EXPECT_EQ(coding::GetVarint32(enc), 3u);
}

TEST(VersionEditLevelTest, InvalidLevelIsCorruption) {
    for (uint32_t bad : {0u, static_cast<uint32_t>(kNumLevels), 1000u}) {
        std::string enc;
        coding::PutVarint32(enc, VersionEdit::kNewFileAtLevel);
        coding::PutVarint32(enc, bad);
        // The rest of a valid record, taken from a level-0 encoding.
        VersionEdit e;
        e.AddFile(InfoAt(7, 0, "a", "b"));
        std::string body = e.Encode();
        std::string_view view = body;
        (void)coding::GetVarint32(view);  // strip its tag
        enc.append(view);
        EXPECT_THROW(VersionEdit::Decode(enc), ManifestCorruptionError) << bad;
    }
}

TEST(VersionEditLevelTest, StateTracksMovesBetweenLevels) {
    manifest::VersionState s;
    VersionEdit add;
    add.AddFile(InfoAt(5, 0, "a", "m"));
    s.Apply(add);
    // A trivial move: delete + re-add the same number at another level.
    VersionEdit move;
    move.DeleteFile(5);
    move.AddFile(InfoAt(5, 2, "a", "m"));
    s.Apply(VersionEdit::Decode(move.Encode()));
    ASSERT_EQ(s.files.size(), 1u);
    EXPECT_EQ(s.files.at(5).level, 2);
    manifest::VersionState copy;
    copy.Apply(VersionEdit::Decode(s.Snapshot().Encode()));
    EXPECT_EQ(copy.files, s.files);
}

// ---------------------------------------------------------------------------
// MergingIterator
// ---------------------------------------------------------------------------

class TableTest : public ::testing::Test {
protected:
    const fs::path& dir() const { return tmp_.path(); }
    ScopedTempDir tmp_;
};

using MergingIteratorTest = TableTest;

TEST_F(MergingIteratorTest, EmptyInputs) {
    sstable::MergingIterator none({});
    none.SeekToFirst();
    EXPECT_FALSE(none.Valid());
    none.Seek(sstable::EncodeInternalKey("a", 1, ValueType::kTypeValue));
    EXPECT_FALSE(none.Valid());
}

TEST_F(MergingIteratorTest, MergesInInternalKeyOrder) {
    auto t1 = MakeTable(dir(), 1, {V("a", 1, "a1"), V("c", 5, "c5"), V("e", 2, "e2")});
    auto t2 = MakeTable(dir(), 2, {V("b", 3, "b3"), V("c", 7, "c7"), D("e", 9)});
    auto t3 = MakeTable(dir(), 3, {V("c", 6, "c6"), V("z", 4, "z4")});
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    for (const auto& t : {t1, t2, t3}) children.push_back(std::make_unique<sstable::TableIterator>(t->table()));
    sstable::MergingIterator it(std::move(children));

    const std::vector<Row> expected = {
            {"a", 1, ValueType::kTypeValue, "a1"},    {"b", 3, ValueType::kTypeValue, "b3"},
            {"c", 7, ValueType::kTypeValue, "c7"},    {"c", 6, ValueType::kTypeValue, "c6"},
            {"c", 5, ValueType::kTypeValue, "c5"},    {"e", 9, ValueType::kTypeDeletion, ""},
            {"e", 2, ValueType::kTypeValue, "e2"},    {"z", 4, ValueType::kTypeValue, "z4"},
    };
    EXPECT_EQ(Drain(it), expected);
}

TEST_F(MergingIteratorTest, SeekPositionsEveryChild) {
    auto t1 = MakeTable(dir(), 1, {V("a", 1, "x"), V("d", 2, "x"), V("g", 3, "x")});
    auto t2 = MakeTable(dir(), 2, {V("b", 4, "x"), V("e", 5, "x"), V("h", 6, "x")});
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    children.push_back(std::make_unique<sstable::TableIterator>(t1->table()));
    children.push_back(std::make_unique<sstable::TableIterator>(t2->table()));
    sstable::MergingIterator it(std::move(children));

    it.Seek(sstable::EncodeInternalKey("c", kMaxSequenceNumber, ValueType::kTypeValue));
    std::string keys;
    for (; it.Valid(); it.Next()) keys += sstable::ExtractUserKey(it.key());
    EXPECT_EQ(keys, "degh");

    it.Seek(sstable::EncodeInternalKey("zz", kMaxSequenceNumber, ValueType::kTypeValue));
    EXPECT_FALSE(it.Valid());
}

TEST_F(MergingIteratorTest, RandomTablesMatchSortedUnion) {
    std::mt19937 rng(42);
    std::vector<FileRef> tables;
    std::vector<Row> all;
    SequenceNumber seq = 1;
    for (uint64_t t = 1; t <= 6; ++t) {
        std::vector<Entry> entries;
        const int n = static_cast<int>(rng() % 200);
        for (int i = 0; i < n; ++i) {
            const std::string key = "k" + std::to_string(rng() % 300);
            if (rng() % 4 == 0) {
                entries.push_back(D(key, seq));
                all.emplace_back(key, seq, ValueType::kTypeDeletion, "");
            } else {
                entries.push_back(V(key, seq, "v" + std::to_string(seq)));
                all.emplace_back(key, seq, ValueType::kTypeValue, "v" + std::to_string(seq));
            }
            ++seq;
        }
        if (!entries.empty()) tables.push_back(MakeTable(dir(), t, entries));
    }
    std::sort(all.begin(), all.end(), [](const Row& a, const Row& b) {
        if (std::get<0>(a) != std::get<0>(b)) return std::get<0>(a) < std::get<0>(b);
        return std::get<1>(a) > std::get<1>(b);
    });
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    for (const auto& t : tables) children.push_back(std::make_unique<sstable::TableIterator>(t->table()));
    sstable::MergingIterator it(std::move(children));
    EXPECT_EQ(Drain(it), all);
}

TEST_F(MergingIteratorTest, IteratorKeepsTableAliveAfterFileIsDeleted) {
    std::unique_ptr<sstable::InternalIterator> it;
    {
        auto t = MakeTable(dir(), 1, {V("a", 1, "x"), V("b", 2, "y")});
        it = std::make_unique<sstable::TableIterator>(t->table());
    }
    fs::remove(sstable::TableFileName(dir(), 1));  // like a compaction deleting its input
    EXPECT_EQ(Drain(*it).size(), 2u);
}

// ---------------------------------------------------------------------------
// EntryDropper
// ---------------------------------------------------------------------------

namespace {

// Runs `entries` (already in internal-key order) through a dropper and
// returns the (key, seq) pairs that survive.
std::vector<std::pair<std::string, SequenceNumber>> Survivors(const std::vector<Entry>& entries,
                                                              std::vector<SequenceNumber> snapshots,
                                                              const std::set<std::string>& exist_below = {}) {
    EntryDropper dropper(std::move(snapshots));
    std::vector<std::pair<std::string, SequenceNumber>> out;
    for (const auto& e : entries) {
        const sstable::ParsedInternalKey p{e.key, e.seq, e.type};
        if (!dropper.ShouldDrop(p, [&] { return exist_below.contains(e.key); })) out.emplace_back(e.key, e.seq);
    }
    return out;
}

using Kept = std::vector<std::pair<std::string, SequenceNumber>>;

}  // namespace

TEST(EntryDropperTest, WithoutSnapshotsOnlyNewestVersionSurvives) {
    EXPECT_EQ(Survivors({V("a", 9, ""), V("a", 5, ""), V("a", 1, ""), V("b", 3, "")}, {}),
              (Kept{{"a", 9}, {"b", 3}}));
}

TEST(EntryDropperTest, TombstoneDroppedWhenNothingBelow) {
    EXPECT_EQ(Survivors({D("a", 9), V("a", 5, ""), V("b", 3, "")}, {}), (Kept{{"b", 3}}));
}

TEST(EntryDropperTest, TombstoneKeptWhenDeeperLevelMayHoldKey) {
    // The value below would come back if the tombstone went away.
    EXPECT_EQ(Survivors({D("a", 9), V("a", 5, "")}, {}, {"a"}), (Kept{{"a", 9}}));
}

TEST(EntryDropperTest, SnapshotKeepsTheVersionItSees) {
    // Snapshot at 6 sees a@5; current readers see a@9; a@1 is invisible.
    EXPECT_EQ(Survivors({V("a", 9, ""), V("a", 5, ""), V("a", 1, "")}, {6}), (Kept{{"a", 9}, {"a", 5}}));
}

TEST(EntryDropperTest, SnapshotAtExactSequenceSeesThatVersion) {
    EXPECT_EQ(Survivors({V("a", 9, ""), V("a", 5, ""), V("a", 1, "")}, {5}), (Kept{{"a", 9}, {"a", 5}}));
}

TEST(EntryDropperTest, MultipleSnapshotsKeepOneVersionPerStripe) {
    // Snapshots 3 and 7: stripes (..3], (3..7], (7..].
    const std::vector<Entry> in = {V("a", 10, ""), V("a", 8, ""), V("a", 7, ""), V("a", 6, ""),
                                   V("a", 3, ""),  V("a", 2, ""), V("a", 1, "")};
    EXPECT_EQ(Survivors(in, {7, 3}), (Kept{{"a", 10}, {"a", 7}, {"a", 3}}));
}

TEST(EntryDropperTest, TombstoneNewerThanOldestSnapshotIsKept) {
    // Snapshot 4 still sees a@2; the tombstone at 6 hides it only from
    // newer readers, so both stay.
    EXPECT_EQ(Survivors({D("a", 6), V("a", 2, "")}, {4}), (Kept{{"a", 6}, {"a", 2}}));
}

TEST(EntryDropperTest, TombstoneOlderThanEverySnapshotIsDropped) {
    EXPECT_EQ(Survivors({D("a", 3), V("a", 2, ""), V("b", 9, "")}, {5, 8}), (Kept{{"b", 9}}));
}

TEST(EntryDropperTest, KeysAreIndependent) {
    EXPECT_EQ(Survivors({V("a", 5, ""), V("b", 4, ""), V("b", 3, ""), V("c", 2, "")}, {}),
              (Kept{{"a", 5}, {"b", 4}, {"c", 2}}));
}

// ---------------------------------------------------------------------------
// Version
// ---------------------------------------------------------------------------

using VersionTest = TableTest;

TEST_F(VersionTest, GetSearchesLevelsTopDown) {
    Version v;
    v.levels[0] = {MakeTable(dir(), 9, {V("a", 30, "a-L0-new")}), MakeTable(dir(), 8, {V("a", 20, "a-L0-old"), V("b", 21, "b-L0")})};
    v.levels[1] = {MakeTable(dir(), 5, {V("a", 10, "a-L1"), V("c", 11, "c-L1")}, 1),
                   MakeTable(dir(), 6, {V("m", 12, "m-L1")}, 1)};
    v.levels[3] = {MakeTable(dir(), 2, {D("c", 1), V("d", 2, "d-L3"), V("m", 3, "m-L3")}, 3)};
    v.SortAndCheck();

    EXPECT_EQ(v.Get("a", kMaxSequenceNumber), std::optional<std::string>("a-L0-new"));
    EXPECT_EQ(v.Get("a", 25), std::optional<std::string>("a-L0-old"));
    EXPECT_EQ(v.Get("a", 15), std::optional<std::string>("a-L1"));
    EXPECT_EQ(v.Get("b", kMaxSequenceNumber), std::optional<std::string>("b-L0"));
    EXPECT_EQ(v.Get("c", kMaxSequenceNumber), std::optional<std::string>("c-L1"));
    EXPECT_EQ(v.Get("d", kMaxSequenceNumber), std::optional<std::string>("d-L3"));
    EXPECT_EQ(v.Get("m", kMaxSequenceNumber), std::optional<std::string>("m-L1"));
    EXPECT_EQ(v.Get("m", 5), std::optional<std::string>("m-L3"));
    EXPECT_FALSE(v.Get("zz", kMaxSequenceNumber).has_value());
    // A tombstone is a definite answer: deleted.
    auto c_old = v.Get("c", 5);
    ASSERT_TRUE(c_old.has_value());
    EXPECT_FALSE(c_old->has_value());
}

TEST(VersionUnitTest, FindFileUsesKeyRanges) {
    Version v;
    v.levels[1] = {Fake(1, 1, "c", "e"), Fake(2, 1, "g", "k"), Fake(3, 1, "m", "m")};
    v.SortAndCheck();
    EXPECT_EQ(v.FindFile(1, "a"), nullptr);
    EXPECT_EQ((*v.FindFile(1, "c"))->info.number, 1u);
    EXPECT_EQ((*v.FindFile(1, "e"))->info.number, 1u);
    EXPECT_EQ(v.FindFile(1, "f"), nullptr);
    EXPECT_EQ((*v.FindFile(1, "h"))->info.number, 2u);
    EXPECT_EQ((*v.FindFile(1, "m"))->info.number, 3u);
    EXPECT_EQ(v.FindFile(1, "z"), nullptr);
}

TEST(VersionUnitTest, OverlappingAndKeyMayExistBelow) {
    Version v;
    v.levels[1] = {Fake(1, 1, "c", "e"), Fake(2, 1, "g", "k")};
    v.levels[2] = {Fake(3, 2, "a", "b"), Fake(4, 2, "x", "z")};
    v.SortAndCheck();
    EXPECT_EQ(Numbers(v.Overlapping(1, "d", "h")), (std::vector<uint64_t>{1, 2}));
    EXPECT_EQ(Numbers(v.Overlapping(1, "f", "f")), (std::vector<uint64_t>{}));
    EXPECT_EQ(Numbers(v.Overlapping(1, std::nullopt, "c")), (std::vector<uint64_t>{1}));
    EXPECT_EQ(Numbers(v.Overlapping(2, "k", std::nullopt)), (std::vector<uint64_t>{4}));
    EXPECT_TRUE(v.KeyMayExistBelow(0, "d"));
    EXPECT_FALSE(v.KeyMayExistBelow(1, "d"));
    EXPECT_TRUE(v.KeyMayExistBelow(1, "y"));
    EXPECT_FALSE(v.KeyMayExistBelow(2, "y"));
    EXPECT_EQ(v.MaxLevelWithFiles(), 2);
}

TEST(VersionUnitTest, LevelZeroIsOrderedNewestFirst) {
    Version v;
    v.levels[0] = {Fake(3, 0, "a", "z"), Fake(9, 0, "a", "z"), Fake(5, 0, "a", "z")};
    v.SortAndCheck();
    EXPECT_EQ(Numbers(v.levels[0]), (std::vector<uint64_t>{9, 5, 3}));
}

TEST(VersionUnitTest, OverlapInDeeperLevelIsRejected) {
    Version v;
    v.levels[2] = {Fake(1, 2, "a", "f"), Fake(2, 2, "f", "k")};  // share "f"
    EXPECT_THROW(v.SortAndCheck(), ManifestCorruptionError);
}

TEST(VersionUnitTest, ApplyRemovesAndAdds) {
    Version v;
    v.levels[0] = {Fake(1, 0, "a", "z")};
    v.levels[1] = {Fake(2, 1, "a", "c"), Fake(3, 1, "d", "f")};
    v.SortAndCheck();
    auto next = v.Apply({1, 2}, {Fake(10, 1, "a", "b"), Fake(11, 1, "b0", "c")});
    EXPECT_EQ(next->NumFiles(0), 0u);
    EXPECT_EQ(Numbers(next->levels[1]), (std::vector<uint64_t>{10, 11, 3}));
    EXPECT_EQ(v.NumFiles(0), 1u);  // the old version is untouched
    EXPECT_THROW((void)v.Apply({}, {Fake(12, 1, "b", "e")}), ManifestCorruptionError);
}

// ---------------------------------------------------------------------------
// Picking
// ---------------------------------------------------------------------------

TEST(PickCompactionTest, NothingToDoWithinBudget) {
    CompactionOptions o;
    Version v;
    v.levels[0] = {Fake(1, 0, "a", "z"), Fake(2, 0, "a", "z"), Fake(3, 0, "a", "z")};
    v.levels[1] = {Fake(4, 1, "a", "z", o.max_bytes_for_level_base - 1)};
    v.SortAndCheck();
    CompactPointers p{};
    EXPECT_FALSE(PickCompaction(v, o, p).has_value());
}

TEST(PickCompactionTest, LevelZeroTriggerTakesAllL0AndOverlappingL1) {
    CompactionOptions o;
    Version v;
    v.levels[0] = {Fake(10, 0, "c", "d"), Fake(11, 0, "e", "f"), Fake(12, 0, "d", "e"), Fake(13, 0, "c", "c")};
    v.levels[1] = {Fake(1, 1, "a", "b"), Fake(2, 1, "c", "c"), Fake(3, 1, "f", "h"), Fake(4, 1, "i", "z")};
    v.SortAndCheck();
    CompactPointers p{};
    auto c = PickCompaction(v, o, p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->level, 0);
    EXPECT_EQ(c->inputs[0].size(), 4u);
    EXPECT_EQ(Numbers(c->inputs[1]), (std::vector<uint64_t>{2, 3}));
    EXPECT_FALSE(c->IsTrivialMove());
}

TEST(PickCompactionTest, OverBudgetLevelRotatesThroughFiles) {
    CompactionOptions o;
    o.max_bytes_for_level_base = 100;
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "b", 60), Fake(2, 1, "c", "d", 60), Fake(3, 1, "e", "f", 60)};
    v.levels[2] = {Fake(9, 2, "c", "c", 10)};
    v.SortAndCheck();
    CompactPointers p{};
    std::vector<uint64_t> picked;
    for (int i = 0; i < 4; ++i) {
        auto c = PickCompaction(v, o, p);
        ASSERT_TRUE(c.has_value());
        EXPECT_EQ(c->level, 1);
        ASSERT_EQ(c->inputs[0].size(), 1u);
        picked.push_back(c->inputs[0][0]->info.number);
        if (c->inputs[0][0]->info.number == 2) {
            EXPECT_EQ(Numbers(c->inputs[1]), (std::vector<uint64_t>{9}));
        } else {
            EXPECT_TRUE(c->IsTrivialMove());
        }
    }
    EXPECT_EQ(picked, (std::vector<uint64_t>{1, 2, 3, 1}));
}

TEST(PickCompactionTest, MinOverlappingRatioTakesTheCheapestTable) {
    CompactionOptions o;
    o.max_bytes_for_level_base = 100;
    o.priority = CompactionPriority::kMinOverlappingRatio;
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "b", 60), Fake(2, 1, "c", "f", 60), Fake(3, 1, "g", "h", 30),
                   Fake(4, 1, "i", "k", 60)};
    // Overlap below: table 1 -> 300 bytes (ratio 5), table 2 -> 120 (2),
    // table 3 -> 90 (3), table 4 -> nothing (0).
    v.levels[2] = {Fake(10, 2, "a", "a", 100), Fake(11, 2, "b", "b", 200), Fake(12, 2, "d", "e", 120),
                   Fake(13, 2, "g", "g", 90)};
    v.SortAndCheck();
    EXPECT_EQ(Numbers(ByOverlappingRatio(v, 1)), (std::vector<uint64_t>{4, 2, 3, 1}));
    CompactPointers p{};
    auto c = PickCompaction(v, o, p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->inputs[0][0]->info.number, 4u);
    EXPECT_TRUE(c->IsTrivialMove());

    // A busy table is skipped for the next cheapest one.
    CompactionsInProgress busy;
    busy.Add(*c);
    auto next = PickCompaction(v, o, p, &busy);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(next->inputs[0][0]->info.number, 2u);
    EXPECT_EQ(Numbers(next->inputs[1]), (std::vector<uint64_t>{12}));
}

TEST(PickCompactionTest, MostOverBudgetLevelGoesFirst) {
    CompactionOptions o;
    o.max_bytes_for_level_base = 100;
    o.level_size_multiplier = 10;
    Version v;
    v.levels[0] = {Fake(20, 0, "a", "z")};                         // score 0.25
    v.levels[1] = {Fake(1, 1, "a", "b", 150)};                      // score 1.5
    v.levels[2] = {Fake(2, 2, "a", "b", 3000)};                     // score 3.0
    v.levels[kNumLevels - 1] = {Fake(3, kNumLevels - 1, "a", "b", 1u << 30)};  // never scored
    v.SortAndCheck();
    CompactPointers p{};
    auto c = PickCompaction(v, o, p);
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->level, 2);
    EXPECT_EQ(MaxBytesForLevel(o, 1), 100u);
    EXPECT_EQ(MaxBytesForLevel(o, 3), 10000u);
}

TEST(SetupCompactionTest, LevelZeroInputsWidenToEveryOverlappingTable) {
    Version v;
    // 13 overlaps 12, which overlaps 11; 10 is disjoint.
    v.levels[0] = {Fake(10, 0, "x", "z"), Fake(11, 0, "a", "c"), Fake(12, 0, "c", "f"), Fake(13, 0, "e", "g")};
    v.SortAndCheck();
    auto c = SetupCompaction(v, 0, {v.levels[0][0]});  // starts from 13
    auto nums = Numbers(c.inputs[0]);
    std::sort(nums.begin(), nums.end());
    EXPECT_EQ(nums, (std::vector<uint64_t>{11, 12, 13}));
}

// ---------------------------------------------------------------------------
// RunCompaction
// ---------------------------------------------------------------------------

using RunCompactionTest = TableTest;

TEST_F(RunCompactionTest, MergesAndDropsObsoleteEntries) {
    Version v;
    v.levels[0] = {MakeTable(dir(), 2, {V("a", 10, "a10"), D("b", 11), V("c", 12, "c12")})};
    v.levels[1] = {MakeTable(dir(), 1, {V("a", 1, "a1"), V("b", 2, "b2"), V("d", 3, "d3")}, 1)};
    v.SortAndCheck();
    const Compaction c = SetupCompaction(v, 0, v.levels[0]);
    uint64_t next = 100;
    const auto r = RunCompaction(c, v, {}, dir(), {}, 1 << 20, [&] { return next++; });
    ASSERT_EQ(r.outputs.size(), 1u);
    EXPECT_EQ(r.entries_read, 6u);
    EXPECT_EQ(r.entries_dropped, 3u);  // a@1 shadowed, b tombstone + b@2
    const std::vector<Row> expected = {{"a", 10, ValueType::kTypeValue, "a10"},
                                       {"c", 12, ValueType::kTypeValue, "c12"},
                                       {"d", 3, ValueType::kTypeValue, "d3"}};
    EXPECT_EQ(ReadAll(r.outputs[0].path), expected);
    EXPECT_EQ(r.outputs[0].smallest.user_key(), "a");
    EXPECT_EQ(r.outputs[0].largest.user_key(), "d");
    EXPECT_EQ(r.outputs[0].max_sequence, 12u);
    EXPECT_EQ(r.outputs[0].num_entries, 3u);
}

TEST_F(RunCompactionTest, KeepsTombstoneWhenDeeperLevelHasTheKey) {
    Version v;
    v.levels[0] = {MakeTable(dir(), 3, {D("b", 11)})};
    v.levels[1] = {MakeTable(dir(), 2, {V("a", 5, "a"), V("b", 6, "b6")}, 1)};
    v.levels[2] = {MakeTable(dir(), 1, {V("b", 1, "b1")}, 2)};
    v.SortAndCheck();
    const Compaction c = SetupCompaction(v, 0, v.levels[0]);
    uint64_t next = 100;
    const auto r = RunCompaction(c, v, {}, dir(), {}, 1 << 20, [&] { return next++; });
    ASSERT_EQ(r.outputs.size(), 1u);
    const std::vector<Row> expected = {{"a", 5, ValueType::kTypeValue, "a"}, {"b", 11, ValueType::kTypeDeletion, ""}};
    EXPECT_EQ(ReadAll(r.outputs[0].path), expected);
}

TEST_F(RunCompactionTest, EverythingDroppedProducesNoOutput) {
    Version v;
    v.levels[0] = {MakeTable(dir(), 2, {D("a", 10), D("b", 11)})};
    v.levels[1] = {MakeTable(dir(), 1, {V("a", 1, "x"), V("b", 2, "y")}, 1)};
    v.SortAndCheck();
    uint64_t next = 100;
    const auto r = RunCompaction(SetupCompaction(v, 0, v.levels[0]), v, {}, dir(), {}, 1 << 20,
                                 [&] { return next++; });
    EXPECT_TRUE(r.outputs.empty());
    EXPECT_EQ(r.entries_dropped, 4u);
}

// Output splitting is by file size; the test values compress ~20x, so
// size-based tests write uncompressed tables.
static sstable::Options Uncompressed() {
    sstable::Options o;
    o.compression = sstable::CompressionType::kNone;
    return o;
}

TEST_F(RunCompactionTest, SplitsOutputButNeverSplitsAUserKey) {
    std::vector<Entry> entries;
    SequenceNumber seq = 1;
    for (int k = 0; k < 200; ++k) {
        for (int ver = 0; ver < 5; ++ver) {
            entries.push_back(V("key" + std::to_string(1000 + k), seq++, std::string(100, 'v')));
        }
    }
    Version v;
    v.levels[0] = {MakeTable(dir(), 1, entries)};
    v.SortAndCheck();
    // Keep every version (a snapshot per sequence) so keys have 5 versions.
    std::vector<SequenceNumber> snaps;
    for (SequenceNumber s = 1; s < seq; ++s) snaps.push_back(s);
    uint64_t next = 100;
    const auto r = RunCompaction(SetupCompaction(v, 0, v.levels[0]), v, snaps, dir(), Uncompressed(), 8 * 1024,
                                 [&] { return next++; });
    ASSERT_GT(r.outputs.size(), 5u);
    EXPECT_EQ(r.entries_dropped, 0u);
    uint64_t total = 0;
    for (size_t i = 0; i < r.outputs.size(); ++i) {
        const auto rows = ReadAll(r.outputs[i].path);
        total += rows.size();
        EXPECT_EQ(rows.size() % 5, 0u) << "a key's versions were split across files";
        if (i > 0) {
            EXPECT_LT(r.outputs[i - 1].largest.user_key(), r.outputs[i].smallest.user_key());
        }
    }
    EXPECT_EQ(total, entries.size());
}

TEST_F(RunCompactionTest, FailureRemovesPartialOutputs) {
    std::vector<Entry> entries;
    for (int k = 0; k < 400; ++k) entries.push_back(V("key" + std::to_string(1000 + k), static_cast<SequenceNumber>(k + 1), std::string(100, 'v')));
    Version v;
    v.levels[0] = {MakeTable(dir(), 1, entries)};
    v.SortAndCheck();
    // The second output's temp path is a directory, so opening it fails.
    fs::create_directories(dir() / "000101.sst.tmp" / "x");
    uint64_t next = 100;
    EXPECT_ANY_THROW(RunCompaction(SetupCompaction(v, 0, v.levels[0]), v, {}, dir(), Uncompressed(), 8 * 1024,
                                   [&] { return next++; }));
    EXPECT_FALSE(fs::exists(sstable::TableFileName(dir(), 100)));
    EXPECT_FALSE(fs::exists(dir() / "000100.sst.tmp"));
    EXPECT_TRUE(fs::exists(sstable::TableFileName(dir(), 1)));  // inputs untouched
}

// ---------------------------------------------------------------------------
// Picking around running compactions
// ---------------------------------------------------------------------------

namespace {
Compaction Running(const Version& v, int level, std::vector<FileRef> files) {
    return SetupCompaction(v, level, std::move(files));
}
}  // namespace

TEST(CompactionsInProgressTest, SharedInputConflicts) {
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "c"), Fake(2, 1, "d", "f")};
    v.levels[2] = {Fake(3, 2, "b", "e")};
    v.SortAndCheck();
    CompactionsInProgress busy;
    busy.Add(Running(v, 1, {v.levels[1][0]}));  // takes 1 and 3
    EXPECT_TRUE(busy.IsBusy(1));
    EXPECT_TRUE(busy.IsBusy(3));
    EXPECT_TRUE(busy.Conflicts(Running(v, 1, {v.levels[1][1]})));  // also needs 3
    busy.Remove(Running(v, 1, {v.levels[1][0]}));
    EXPECT_TRUE(busy.empty());
    EXPECT_FALSE(busy.Conflicts(Running(v, 1, {v.levels[1][1]})));
}

TEST(CompactionsInProgressTest, SameOutputLevelNeedsDisjointRanges) {
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "c"), Fake(2, 1, "d", "f"), Fake(3, 1, "x", "z")};
    v.SortAndCheck();
    CompactionsInProgress busy;
    busy.Add(Running(v, 1, {v.levels[1][0]}));
    EXPECT_FALSE(busy.Conflicts(Running(v, 1, {v.levels[1][1]})));
    EXPECT_FALSE(busy.Conflicts(Running(v, 1, {v.levels[1][2]})));
    // A compaction into level 2 from elsewhere whose range reaches into a..c.
    Compaction wide;
    wide.level = 1;
    wide.output_level = 2;
    wide.inputs[0] = {Fake(9, 1, "b", "b")};
    EXPECT_TRUE(busy.Conflicts(wide));
    // Into another level, the same range is fine.
    wide.output_level = 3;
    wide.level = 2;
    EXPECT_FALSE(busy.Conflicts(wide));
}

TEST(CompactionsInProgressTest, OnlyOneLevelZeroCompactionAtATime) {
    Version v;
    v.levels[0] = {Fake(10, 0, "a", "b")};
    v.levels[1] = {Fake(1, 1, "x", "z")};
    v.SortAndCheck();
    CompactionsInProgress busy;
    busy.Add(Running(v, 0, v.levels[0]));
    Compaction other;
    other.level = 0;
    other.output_level = 1;
    other.inputs[0] = {Fake(11, 0, "m", "n")};
    EXPECT_TRUE(busy.Conflicts(other));
    EXPECT_FALSE(busy.Conflicts(Running(v, 1, {v.levels[1][0]})));  // L1 x..z is free
}

TEST(PickCompactionTest, SkipsTablesThatRunningCompactionsUse) {
    CompactionOptions o;
    o.max_bytes_for_level_base = 100;
    Version v;
    v.levels[1] = {Fake(1, 1, "a", "b", 60), Fake(2, 1, "c", "d", 60), Fake(3, 1, "e", "f", 60),
                   Fake(4, 1, "g", "h", 60)};
    v.levels[2] = {Fake(9, 2, "b", "c", 10)};  // shared by tables 1 and 2
    v.SortAndCheck();
    CompactPointers p{};
    CompactionsInProgress busy;
    auto first = PickCompaction(v, o, p, &busy);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->inputs[0][0]->info.number, 1u);
    EXPECT_EQ(Numbers(first->inputs[1]), (std::vector<uint64_t>{9}));
    busy.Add(*first);
    // Table 2 would need table 9 too: the picker moves on to table 3.
    auto second = PickCompaction(v, o, p, &busy);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->inputs[0][0]->info.number, 3u);
    busy.Add(*second);
    // With 1 and 3 moving out, L1 holds 120 of 100 bytes: still over budget.
    auto third = PickCompaction(v, o, p, &busy);
    ASSERT_TRUE(third.has_value());
    EXPECT_EQ(third->inputs[0][0]->info.number, 4u);
    busy.Add(*third);
    // 60 bytes left that nobody is moving: within budget, nothing to do.
    EXPECT_FALSE(PickCompaction(v, o, p, &busy).has_value());
}

TEST(PickCompactionTest, FallsBackToTheNextLevelWhenTheBestOneIsBusy) {
    CompactionOptions o;
    o.max_bytes_for_level_base = 100;
    o.level_size_multiplier = 10;
    Version v;
    v.levels[0] = {Fake(20, 0, "a", "z"), Fake(21, 0, "a", "z"), Fake(22, 0, "a", "z"), Fake(23, 0, "a", "z")};
    v.levels[1] = {Fake(1, 1, "a", "b", 150)};
    v.levels[2] = {Fake(2, 2, "c", "d", 30)};
    v.SortAndCheck();
    CompactPointers p{};
    CompactionsInProgress busy;
    auto l1 = PickCompaction(v, o, p, &busy);  // L1 scores 1.5, L0 1.0
    ASSERT_TRUE(l1.has_value());
    EXPECT_EQ(l1->level, 1);
    busy.Add(*l1);
    // L0 -> L1 would need table 1, which is busy: nothing else to do.
    EXPECT_FALSE(PickCompaction(v, o, p, &busy).has_value());
}
