// Merge operator (DB::Merge) and compaction filter: the built-in operators,
// reads through memtables / tables / levels, iterators in both directions,
// snapshots, compaction collapsing and folding operand chains, the filter
// (incl. TTL), and a randomized model test mixing every write type.

#include <gtest/gtest.h>
#include "engine/compaction_filter.hpp"
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "support/temp_dir.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

namespace {

std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%05d", i);
    return buf;
}

std::string U64(uint64_t v) { return UInt64AddOperator::Encode(v); }

uint64_t AsU64(const std::optional<std::string>& s) {
    uint64_t v = 0;
    EXPECT_TRUE(s.has_value());
    if (s) {
        EXPECT_TRUE(UInt64AddOperator::Decode(*s, &v));
    }
    return v;
}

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

using Rows = std::vector<std::pair<std::string, std::string>>;

Rows Scan(DB& db, const ReadOptions& ro = {}) {
    Rows out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    return out;
}

Rows ScanBackward(DB& db, const ReadOptions& ro = {}) {
    Rows out;
    auto it = db.NewIterator(ro);
    for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    std::reverse(out.begin(), out.end());
    return out;
}

uint64_t TotalEntries(DB& db) {
    uint64_t n = 0;
    for (const auto& info : db.LiveTableInfos()) n += info.num_entries;
    return n;
}

}  // namespace

// ---------------------------------------------------------------------------
// Operators
// ---------------------------------------------------------------------------

TEST(MergeOperatorTest, UInt64Add) {
    UInt64AddOperator op;
    std::string result;
    const std::string base = U64(10);
    const std::string_view base_view = base;
    const std::string a = U64(1);
    const std::string b = U64(2);
    ASSERT_TRUE(op.FullMerge("k", &base_view, {a, b}, &result));
    EXPECT_EQ(result, U64(13));
    ASSERT_TRUE(op.FullMerge("k", nullptr, {a}, &result));
    EXPECT_EQ(result, U64(1));
    ASSERT_TRUE(op.PartialMerge("k", a, b, &result));
    EXPECT_EQ(result, U64(3));
    EXPECT_FALSE(op.FullMerge("k", nullptr, {"short"}, &result));
    EXPECT_THROW(ApplyMerge(&op, "k", nullptr, {"short"}), MergeError);
    EXPECT_THROW(ApplyMerge(nullptr, "k", nullptr, {a}), MergeError);
}

TEST(MergeOperatorTest, StringAppend) {
    StringAppendOperator op("|");
    EXPECT_EQ(ApplyMerge(&op, "k", nullptr, {"a", "b"}), "a|b");
    const std::string base = "x";
    EXPECT_EQ(ApplyMerge(&op, "k", &base, {"a"}), "x|a");
    std::string folded;
    ASSERT_TRUE(op.PartialMerge("k", "a", "b", &folded));
    EXPECT_EQ(ApplyMerge(&op, "k", &base, {folded}), ApplyMerge(&op, "k", &base, {"a", "b"}));
}

// ---------------------------------------------------------------------------
// DB::Merge
// ---------------------------------------------------------------------------

namespace {

class MergeTest : public ::testing::Test {
protected:
    void Open(Options o) {
        db_.reset();
        db_ = DB::Open(o, dir_.path());
    }
    void OpenCounters() {
        Options o = SmallOptions();
        o.merge_operator = std::make_shared<UInt64AddOperator>();
        Open(o);
    }

    ScopedTempDir dir_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(MergeTest, CountersAcrossMemtableTablesAndLevels) {
    OpenCounters();
    std::map<std::string, uint64_t> model;
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 200; ++i) {
            const uint64_t add = static_cast<uint64_t>(i % 7 + round);
            db_->Merge({}, Key(i), U64(add));
            model[Key(i)] += add;
        }
        if (round == 1) db_->Flush();
        if (round == 3) db_->CompactRange(std::nullopt, std::nullopt);
    }
    for (const auto& [k, v] : model) ASSERT_EQ(AsU64(db_->Get({}, k)), v) << k;
    Rows expected;
    for (const auto& [k, v] : model) expected.emplace_back(k, U64(v));
    EXPECT_EQ(Scan(*db_), expected);
    EXPECT_EQ(ScanBackward(*db_), expected);
    const std::vector<std::string> keys{Key(3), Key(150), Key(999)};
    const auto got = db_->MultiGet({}, std::vector<std::string_view>(keys.begin(), keys.end()));
    EXPECT_EQ(AsU64(got[0]), model[Key(3)]);
    EXPECT_EQ(AsU64(got[1]), model[Key(150)]);
    EXPECT_FALSE(got[2].has_value());
}

TEST_F(MergeTest, BaseValueDeleteAndRangeDelete) {
    OpenCounters();
    db_->Put({}, "a", U64(100));
    db_->Merge({}, "a", U64(5));
    EXPECT_EQ(AsU64(db_->Get({}, "a")), 105u);
    db_->Delete({}, "a");
    db_->Merge({}, "a", U64(1));  // starts again from "no value"
    EXPECT_EQ(AsU64(db_->Get({}, "a")), 1u);
    db_->Flush();
    db_->Merge({}, "a", U64(1));
    db_->DeleteRange({}, "a", "b");
    db_->Merge({}, "a", U64(7));
    EXPECT_EQ(AsU64(db_->Get({}, "a")), 7u);
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(AsU64(db_->Get({}, "a")), 7u);
    EXPECT_EQ(TotalEntries(*db_), 1u);  // one plain value left
}

TEST_F(MergeTest, MergeNeedsAnOperator) {
    Open(SmallOptions());
    EXPECT_THROW(db_->Merge({}, "a", "x"), std::logic_error);
}

TEST_F(MergeTest, ReadingOperandsWithoutAnOperatorThrows) {
    OpenCounters();
    db_->Merge({}, "a", U64(1));
    db_->Put({}, "b", "plain");
    Open(SmallOptions());  // reopened without the operator
    EXPECT_THROW((void)db_->Get({}, "a"), MergeError);
    EXPECT_EQ(db_->Get({}, "b"), "plain");
    auto it = db_->NewIterator({});
    EXPECT_THROW(it->SeekToFirst(), MergeError);
}

TEST_F(MergeTest, SnapshotsSeeTheOperandsWrittenBeforeThem) {
    OpenCounters();
    db_->Merge({}, "c", U64(1));
    auto s1 = db_->GetSnapshot();
    db_->Merge({}, "c", U64(10));
    db_->Flush();
    auto s2 = db_->GetSnapshot();
    db_->Merge({}, "c", U64(100));
    db_->CompactRange(std::nullopt, std::nullopt);

    ReadOptions r1;
    r1.snapshot = s1->sequence();
    ReadOptions r2;
    r2.snapshot = s2->sequence();
    EXPECT_EQ(AsU64(db_->Get(r1, "c")), 1u);
    EXPECT_EQ(AsU64(db_->Get(r2, "c")), 11u);
    EXPECT_EQ(AsU64(db_->Get({}, "c")), 111u);
    EXPECT_EQ(Scan(*db_, r2), (Rows{{"c", U64(11)}}));
    EXPECT_EQ(ScanBackward(*db_, r1), (Rows{{"c", U64(1)}}));

    s1.reset();
    s2.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(TotalEntries(*db_), 1u);
    EXPECT_EQ(AsU64(db_->Get({}, "c")), 111u);
}

// A range tombstone alone in a snapshot stripe (no version of the key
// shares its stripe) still hides the older value from newer operands.
TEST_F(MergeTest, RangeDeleteBetweenSnapshotsHidesOlderValueFromOperands) {
    OpenCounters();
    db_->Put({}, "k", U64(1000));
    db_->Flush();
    auto s1 = db_->GetSnapshot();
    db_->DeleteRange({}, "a", "z");
    auto s2 = db_->GetSnapshot();
    db_->Merge({}, "k", U64(5));
    db_->CompactRange(std::nullopt, std::nullopt);

    ReadOptions r1;
    r1.snapshot = s1->sequence();
    ReadOptions r2;
    r2.snapshot = s2->sequence();
    EXPECT_EQ(AsU64(db_->Get(r1, "k")), 1000u);
    EXPECT_EQ(db_->Get(r2, "k"), std::nullopt);
    EXPECT_EQ(AsU64(db_->Get({}, "k")), 5u);
    EXPECT_EQ(Scan(*db_), (Rows{{"k", U64(5)}}));

    s1.reset();
    s2.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(AsU64(db_->Get({}, "k")), 5u);
}

TEST_F(MergeTest, CompactionFoldsOperandsWhoseBaseIsDeeper) {
    Options o = SmallOptions();
    o.merge_operator = std::make_shared<UInt64AddOperator>();
    o.disable_auto_compactions = true;
    Open(o);
    db_->Put({}, "x", U64(1000));
    for (int i = 0; i < 50; ++i) db_->Put({}, Key(i), std::string(200, 'f'));  // spread levels
    db_->CompactRange(std::nullopt, std::nullopt);
    const int deepest = [&] {
        for (int l = kNumLevels - 1; l >= 0; --l) {
            if (db_->NumFilesAtLevel(l) > 0) return l;
        }
        return 0;
    }();
    ASSERT_GE(deepest, 1);
    for (int i = 0; i < 20; ++i) db_->Merge({}, "x", U64(1));
    db_->Flush();
    for (int i = 0; i < 20; ++i) db_->Merge({}, "x", U64(1));
    db_->Flush();
    if (deepest > 1) {
        // L0 -> L1 only: the base stays below, so the 40 operands can only
        // be folded (PartialMerge) into one.
        db_->CompactLevel(0);
        uint64_t x_entries = 0;
        for (const auto& info : db_->LiveTableInfos()) {
            if (info.level == 1 && info.smallest.user_key() <= "x" && "x" <= info.largest.user_key()) {
                x_entries = info.num_entries;
            }
        }
        EXPECT_EQ(x_entries, 1u);
    }
    EXPECT_EQ(AsU64(db_->Get({}, "x")), 1040u);
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(AsU64(db_->Get({}, "x")), 1040u);
}

// ---------------------------------------------------------------------------
// Compaction filter
// ---------------------------------------------------------------------------

namespace {

class TestFilter final : public CompactionFilter {
public:
    std::string Name() const override { return "test"; }
    Decision Filter(int, std::string_view, std::string_view value, std::string* new_value) const override {
        ++calls;
        if (value == "drop") return Decision::kRemove;
        if (value == "change") {
            *new_value = "changed";
            return Decision::kChangeValue;
        }
        return Decision::kKeep;
    }
    mutable std::atomic<int> calls{0};
};

}  // namespace

TEST_F(MergeTest, FilterRemovesAndRewritesValues) {
    Options o = SmallOptions();
    auto filter = std::make_shared<TestFilter>();
    o.compaction_filter = filter;
    Open(o);
    db_->Put({}, "a", "drop");
    db_->Put({}, "b", "change");
    db_->Put({}, "c", "keep");
    // Not filtered before compaction (flushes don't filter).
    db_->Flush();
    EXPECT_EQ(db_->Get({}, "a"), "drop");
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_FALSE(db_->Get({}, "a").has_value());
    EXPECT_EQ(db_->Get({}, "b"), "changed");
    EXPECT_EQ(db_->Get({}, "c"), "keep");
    EXPECT_GE(filter->calls.load(), 3);
    EXPECT_EQ(db_->GetCompactionStats().entries_filtered, 2u);
    EXPECT_EQ(TotalEntries(*db_), 2u);  // the removed key left nothing behind
}

TEST_F(MergeTest, RemovedValueDoesNotResurrectAnOlderOne) {
    Options o = SmallOptions();
    o.compaction_filter = std::make_shared<TestFilter>();
    o.disable_auto_compactions = true;
    Open(o);
    db_->Put({}, "a", "old");
    for (int i = 0; i < 60; ++i) db_->Put({}, Key(i), std::string(200, 'f'));
    db_->CompactRange(std::nullopt, std::nullopt);  // "old" sits in a deep level
    db_->Put({}, "a", "drop");
    db_->Flush();
    db_->CompactLevel(0);  // filters "drop" while "old" is still below
    EXPECT_FALSE(db_->Get({}, "a").has_value());
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_FALSE(db_->Get({}, "a").has_value());
}

TEST_F(MergeTest, SnapshotsProtectValuesFromTheFilter) {
    Options o = SmallOptions();
    o.compaction_filter = std::make_shared<TestFilter>();
    Open(o);
    db_->Put({}, "a", "drop");
    auto snap = db_->GetSnapshot();
    db_->CompactRange(std::nullopt, std::nullopt);
    ReadOptions ro;
    ro.snapshot = snap->sequence();
    EXPECT_EQ(db_->Get(ro, "a"), "drop");
    EXPECT_EQ(db_->Get({}, "a"), "drop");  // still the newest value
    snap.reset();
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_FALSE(db_->Get({}, "a").has_value());
}

TEST_F(MergeTest, FilterSeesMergeResults) {
    Options o = SmallOptions();
    o.merge_operator = std::make_shared<StringAppendOperator>("");
    o.compaction_filter = std::make_shared<TestFilter>();
    Open(o);
    db_->Merge({}, "m", "dr");
    db_->Merge({}, "m", "op");
    EXPECT_EQ(db_->Get({}, "m"), "drop");
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_FALSE(db_->Get({}, "m").has_value());
}

TEST(TtlTest, Helpers) {
    const std::string v = ttl::Wrap("payload", 100);
    EXPECT_EQ(ttl::ExpiresAt(v), 100u);
    EXPECT_EQ(ttl::Unwrap(v), "payload");
    EXPECT_FALSE(ttl::IsExpired(v, 99));
    EXPECT_TRUE(ttl::IsExpired(v, 100));
    EXPECT_FALSE(ttl::IsExpired(ttl::Wrap("forever", 0), 1u << 30));
    EXPECT_EQ(ttl::GetLive(v, 50), "payload");
    EXPECT_EQ(ttl::GetLive(v, 150), std::nullopt);
    EXPECT_EQ(ttl::Unwrap("short"), std::nullopt);
    EXPECT_EQ(ttl::WrapWithTtl("p", std::chrono::seconds(10), 5), ttl::Wrap("p", 15));
}

TEST_F(MergeTest, TtlFilterPurgesExpiredValues) {
    auto now = std::make_shared<std::atomic<uint64_t>>(1000);
    Options o = SmallOptions();
    o.compaction_filter = std::make_shared<TtlCompactionFilter>([now] { return now->load(); });
    Open(o);
    for (int i = 0; i < 100; ++i) {
        db_->Put({}, Key(i), ttl::Wrap("v" + std::to_string(i), i < 50 ? 1100 : 0));
    }
    db_->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(TotalEntries(*db_), 100u);  // nothing expired yet
    now->store(2000);
    // Expired values are still readable until compaction reaches them...
    EXPECT_TRUE(db_->Get({}, Key(1)).has_value());
    EXPECT_EQ(ttl::GetLive(db_->Get({}, Key(1)), now->load()), std::nullopt);
    db_->CompactRange(std::nullopt, std::nullopt);
    // ...then gone.
    EXPECT_FALSE(db_->Get({}, Key(1)).has_value());
    EXPECT_EQ(ttl::GetLive(db_->Get({}, Key(70)), now->load()), "v70");
    EXPECT_EQ(TotalEntries(*db_), 50u);
}

// ---------------------------------------------------------------------------
// Randomized model: Put / Delete / DeleteRange / Merge (string append),
// snapshots, flushes, compactions, reopens; Get, MultiGet, scans and random
// Next/Prev walks.
// ---------------------------------------------------------------------------

namespace {

using Model = std::map<std::string, std::string>;

void RandomWalk(DB& db, const Model& model, std::mt19937& rng, const ReadOptions& ro = {}) {
    auto it = db.NewIterator(ro);
    auto m = model.begin();
    it->SeekToFirst();
    if (rng() % 2 == 0 && !model.empty()) {
        it->SeekToLast();
        m = std::prev(model.end());
    }
    for (int step = 0; step < 200; ++step) {
        if (m == model.end()) {
            ASSERT_FALSE(it->Valid());
            return;
        }
        ASSERT_TRUE(it->Valid()) << "expected " << m->first;
        ASSERT_EQ(it->key(), m->first);
        ASSERT_EQ(it->value(), m->second);
        if (rng() % 2 == 0) {
            it->Next();
            ++m;
        } else {
            it->Prev();
            if (m == model.begin()) {
                ASSERT_FALSE(it->Valid());
                return;
            }
            --m;
        }
    }
}

void RunMergeModel(bool background, uint32_t seed) {
    ScopedTempDir dir;
    Options o = SmallOptions();
    o.use_background_thread = background;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    auto db = DB::Open(o, dir.path());
    Model model;
    std::mt19937 rng(seed);
    struct Snap {
        std::shared_ptr<const Snapshot> snap;
        Model model;
    };
    std::vector<Snap> snaps;
    auto rows = [](const Model& m) { return Rows(m.begin(), m.end()); };
    auto check = [&](const std::string& where) {
        SCOPED_TRACE(where);
        if (background) db->WaitForBackgroundWork();
        ASSERT_EQ(Scan(*db), rows(model));
        ASSERT_EQ(ScanBackward(*db), rows(model));
        for (int w = 0; w < 3; ++w) {
            RandomWalk(*db, model, rng);
            if (::testing::Test::HasFatalFailure()) return;
        }
        std::vector<std::string> keys;
        for (int i = 0; i < 40; ++i) keys.push_back(Key(static_cast<int>(rng() % 300)));
        const std::vector<std::string_view> views(keys.begin(), keys.end());
        const auto got = db->MultiGet({}, views);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto it = model.find(keys[i]);
            ASSERT_EQ(got[i], it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << keys[i];
        }
        for (const Snap& s : snaps) {
            ReadOptions ro;
            ro.snapshot = s.snap->sequence();
            ASSERT_EQ(Scan(*db, ro), rows(s.model));
            RandomWalk(*db, s.model, rng, ro);
            if (::testing::Test::HasFatalFailure()) return;
        }
    };
    for (int step = 0; step < 2500; ++step) {
        const auto op = rng() % 100;
        const std::string k = Key(static_cast<int>(rng() % 300));
        if (op < 30) {
            const std::string v = "p" + std::to_string(step);
            db->Put({}, k, v);
            model[k] = v;
        } else if (op < 65) {
            const std::string v = "m" + std::to_string(step) + std::string(rng() % 20, 'x');
            db->Merge({}, k, v);
            auto it = model.find(k);
            if (it == model.end()) {
                model[k] = v;
            } else {
                it->second += "," + v;
            }
        } else if (op < 72) {
            db->Delete({}, k);
            model.erase(k);
        } else if (op < 75) {
            const int b = static_cast<int>(rng() % 300);
            const std::string e = Key(b + static_cast<int>(rng() % 40));
            db->DeleteRange({}, Key(b), e);
            model.erase(model.lower_bound(Key(b)), model.lower_bound(e));
        } else if (op < 78) {
            db->Flush();
        } else if (op < 80) {
            const int b = static_cast<int>(rng() % 300);
            db->CompactRange(Key(b), Key(b + 100));
        } else if (op < 81 && snaps.size() < 3) {
            snaps.push_back({db->GetSnapshot(), model});
        } else if (op < 82 && !snaps.empty()) {
            snaps.erase(snaps.begin() + static_cast<long>(rng() % snaps.size()));
        } else if (op < 83) {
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
    // Fully compacted with no snapshots: every key is one plain value.
    uint64_t entries = 0;
    for (const auto& info : db->LiveTableInfos()) entries += info.num_entries;
    EXPECT_EQ(entries, model.size());
}

}  // namespace

TEST(MergeModelTest, RandomOperationsMatchModel) {
    for (uint32_t seed = 1; seed <= 4; ++seed) {
        SCOPED_TRACE(seed);
        RunMergeModel(false, seed);
        if (HasFatalFailure()) return;
    }
}

TEST(MergeModelTest, RandomOperationsMatchModelWithBackgroundThread) {
    RunMergeModel(true, 21);
}
