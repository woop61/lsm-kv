// Custom key order (Options::comparator): the built-in comparators, a
// randomized model test under the reverse order and under a length-first
// order (puts, deletes, range deletes, flushes, compactions, reopens,
// iteration both ways, seeks, bounds), the features that compare keys
// outside the read path (MultiGet, ingestion, transactions, DeleteFilesInRange,
// GetApproximateSizes, subcompactions), and the checks that keep a database
// from being opened with the wrong order.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/sst_file_writer.hpp"
#include "engine/transaction.hpp"
#include "engine/write_batch_with_index.hpp"
#include "support/temp_dir.hpp"
#include "table/comparator.hpp"
#include "table/prefix_extractor.hpp"

#include <cstdio>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace {

// Shorter keys first, then bytewise: an order unrelated to both built-ins.
class LengthFirstComparator final : public sstable::Comparator {
public:
    [[nodiscard]] const char* Name() const override { return "test.LengthFirst"; }
    [[nodiscard]] int Compare(std::string_view a, std::string_view b) const override {
        if (a.size() != b.size()) return a.size() < b.size() ? -1 : 1;
        return a.compare(b);
    }
};

const sstable::Comparator* LengthFirst() {
    static const LengthFirstComparator c;
    return &c;
}

using Model = std::map<std::string, std::string, sstable::UserKeyLess>;

Options SmallOptions(const sstable::Comparator* cmp) {
    Options o;
    o.comparator = cmp;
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

using Pairs = std::vector<std::pair<std::string, std::string>>;

Pairs Scan(DB& db, const ReadOptions& ro = {}) {
    Pairs out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    return out;
}

Pairs ScanBackward(DB& db, const ReadOptions& ro = {}) {
    Pairs out;
    auto it = db.NewIterator(ro);
    for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace_back(std::string(it->key()), std::string(it->value()));
    return out;
}

Pairs ModelPairs(const Model& m) { return {m.begin(), m.end()}; }

// Keys of several lengths, so that the length-first order differs from
// bytewise one.
std::string RandomKey(std::mt19937& rng) {
    const int n = static_cast<int>(rng() % 400);
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%0*d", 2 + static_cast<int>(rng() % 3), n);
    return buf;
}

void CheckSeeks(DB& db, const Model& model, std::mt19937& rng, const sstable::Comparator* cmp) {
    auto it = db.NewIterator({});
    for (int i = 0; i < 20; ++i) {
        const std::string target = RandomKey(rng);
        it->Seek(target);
        auto m = model.lower_bound(target);
        if (m == model.end()) {
            EXPECT_FALSE(it->Valid()) << "Seek " << target;
        } else {
            ASSERT_TRUE(it->Valid()) << "Seek " << target;
            EXPECT_EQ(it->key(), m->first) << "Seek " << target;
        }
        it->SeekForPrev(target);
        auto p = model.upper_bound(target);
        if (p == model.begin()) {
            EXPECT_FALSE(it->Valid()) << "SeekForPrev " << target;
        } else {
            --p;
            ASSERT_TRUE(it->Valid()) << "SeekForPrev " << target;
            EXPECT_EQ(it->key(), p->first) << "SeekForPrev " << target;
        }
    }
    // Bounded scans: [lo, hi) in the comparator's order.
    std::string lo = RandomKey(rng);
    std::string hi = RandomKey(rng);
    if (sstable::CompareUserKeys(cmp, hi, lo) < 0) std::swap(lo, hi);
    ReadOptions ro;
    ro.lower_bound = lo;
    ro.upper_bound = hi;
    Pairs expected(model.lower_bound(lo), model.lower_bound(hi));
    EXPECT_EQ(Scan(db, ro), expected) << "[" << lo << ", " << hi << ")";
    Pairs backward(expected.rbegin(), expected.rend());
    EXPECT_EQ(ScanBackward(db, ro), backward) << "[" << lo << ", " << hi << ")";
}

void RunModelTest(const sstable::Comparator* cmp, uint32_t seed) {
    ScopedTempDir dir;
    const Options options = SmallOptions(cmp);
    auto db = DB::Open(options, dir.path());
    Model model(sstable::UserKeyLess{cmp});
    std::mt19937 rng(seed);
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 700; ++i) {
            const auto op = rng() % 100;
            const std::string key = RandomKey(rng);
            if (op < 70) {
                const std::string value = "v" + std::to_string(round) + "_" + std::to_string(i);
                db->Put({}, key, value);
                model[key] = value;
            } else if (op < 90) {
                db->Delete({}, key);
                model.erase(key);
            } else if (op < 93) {
                std::string end = RandomKey(rng);
                if (sstable::CompareUserKeys(cmp, end, key) < 0) continue;
                db->DeleteRange({}, key, end);
                model.erase(model.lower_bound(key), model.lower_bound(end));
            } else if (op < 94) {
                auto got = db->Get({}, key);
                auto m = model.find(key);
                ASSERT_EQ(got.has_value(), m != model.end()) << key;
                if (got) {
                    EXPECT_EQ(*got, m->second);
                }
            }
        }
        ASSERT_EQ(Scan(*db), ModelPairs(model)) << "round " << round;
        const Pairs forward = ModelPairs(model);
        ASSERT_EQ(ScanBackward(*db), Pairs(forward.rbegin(), forward.rend())) << "round " << round;
        CheckSeeks(*db, model, rng, cmp);
        if (round % 2 == 1) db->CompactRange(std::nullopt, std::nullopt);
        if (round % 3 == 2) {
            db.reset();
            db = DB::Open(options, dir.path());
            ASSERT_EQ(Scan(*db), ModelPairs(model)) << "after reopen, round " << round;
        }
    }
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(Scan(*db), ModelPairs(model));
    EXPECT_GT(db->NumFilesAtLevel(1) + db->NumFilesAtLevel(2) + db->NumFilesAtLevel(3), 0u);
}

}  // namespace

TEST(ComparatorTest, BuiltIns) {
    const sstable::Comparator* bytewise = sstable::BytewiseComparator();
    const sstable::Comparator* reverse = sstable::ReverseBytewiseComparator();
    EXPECT_TRUE(bytewise->IsBytewise());
    EXPECT_FALSE(reverse->IsBytewise());
    EXPECT_LT(bytewise->Compare("a", "b"), 0);
    EXPECT_GT(reverse->Compare("a", "b"), 0);
    EXPECT_GT(reverse->Compare("a", "ab"), 0);  // reverse of bytewise, prefixes included
    EXPECT_EQ(reverse->Compare("x", "x"), 0);
    EXPECT_LT(sstable::CompareUserKeys(nullptr, "a", "b"), 0);  // null = bytewise
    EXPECT_NE(std::string_view(bytewise->Name()), std::string_view(reverse->Name()));
}

TEST(ComparatorTest, ReverseOrderModel) { RunModelTest(sstable::ReverseBytewiseComparator(), 21); }

TEST(ComparatorTest, LengthFirstOrderModel) { RunModelTest(LengthFirst(), 7); }

TEST(ComparatorTest, BytewiseOrderModel) { RunModelTest(sstable::BytewiseComparator(), 5); }

TEST(ComparatorTest, DirectionSwitchesInReverseOrder) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path());
    for (const char* k : {"a", "b", "c", "d"}) db->Put({}, k, k);
    db->Flush();
    db->Put({}, "bb", "bb");
    auto it = db->NewIterator({});
    it->Seek("c");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "c");
    it->Next();  // reverse order: c, bb, b, a
    EXPECT_EQ(it->key(), "bb");
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "c");
    it->Prev();
    EXPECT_EQ(it->key(), "d");
    it->Next();
    it->Next();
    EXPECT_EQ(it->key(), "bb");
}

TEST(ComparatorTest, WrongComparatorIsRefused) {
    ScopedTempDir dir;
    {
        auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path());
        db->Put({}, "a", "1");
    }
    EXPECT_THROW(DB::Open(SmallOptions(sstable::BytewiseComparator()), dir.path()), std::invalid_argument);
    EXPECT_THROW(DB::Open(SmallOptions(LengthFirst()), dir.path()), std::invalid_argument);
    Options read_only = SmallOptions(sstable::BytewiseComparator());
    EXPECT_THROW(DB::OpenForReadOnly(read_only, dir.path()), std::invalid_argument);
    auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path());
    EXPECT_EQ(db->Get({}, "a"), "1");
}

TEST(ComparatorTest, BytewiseDatabaseRefusesCustomOrder) {
    ScopedTempDir dir;
    DB::Open(SmallOptions(sstable::BytewiseComparator()), dir.path())->Put({}, "a", "1");
    EXPECT_THROW(DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path()), std::invalid_argument);
    EXPECT_EQ(DB::Open(SmallOptions(nullptr), dir.path())->Get({}, "a"), "1");  // null = bytewise
}

TEST(ComparatorTest, NameSurvivesManifestRewrites) {
    ScopedTempDir dir;
    Options options = SmallOptions(sstable::ReverseBytewiseComparator());
    options.max_manifest_file_size = 1024;  // a new manifest every few edits
    Model model(sstable::UserKeyLess{options.comparator});
    for (int round = 0; round < 3; ++round) {
        auto db = DB::Open(options, dir.path());
        for (int i = 0; i < 300; ++i) {
            const std::string key = "k" + std::to_string(i * 7 % 101);
            db->Put({}, key, std::to_string(round));
            model[key] = std::to_string(round);
        }
        db->Flush();
    }
    EXPECT_THROW(DB::Open(SmallOptions(sstable::BytewiseComparator()), dir.path()), std::invalid_argument);
    EXPECT_EQ(Scan(*DB::Open(options, dir.path())), ModelPairs(model));
}

TEST(ComparatorTest, TablesCarryTheirOrder) {
    ScopedTempDir dir;
    const std::filesystem::path file = dir.path() / "reverse.sst";
    {
        sstable::Options table_options;
        table_options.comparator = sstable::ReverseBytewiseComparator();
        SstFileWriter writer(table_options);
        writer.Open(file);
        writer.Put("c", "3");
        EXPECT_THROW(writer.Put("d", "4"), std::invalid_argument);  // out of order in reverse
        writer.Put("b", "2");
        writer.Put("a", "1");
        writer.Finish();
    }
    {
        auto db = DB::Open(SmallOptions(sstable::BytewiseComparator()), dir.path() / "bytewise");
        EXPECT_THROW(db->IngestExternalFiles({file}), std::invalid_argument);
        EXPECT_EQ(Scan(*db), Pairs{});
    }
    auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path() / "reverse");
    db->IngestExternalFiles({file});
    EXPECT_EQ(Scan(*db), (Pairs{{"c", "3"}, {"b", "2"}, {"a", "1"}}));
}

TEST(ComparatorTest, IngestOverlapUsesTheOrder) {
    ScopedTempDir dir;
    sstable::Options table_options;
    table_options.comparator = sstable::ReverseBytewiseComparator();
    auto write = [&](const std::string& name, std::vector<std::string> keys) {
        SstFileWriter writer(table_options);
        writer.Open(dir.path() / name);
        for (const auto& k : keys) writer.Put(k, "v" + k);
        writer.Finish();
        return dir.path() / name;
    };
    const auto high = write("high.sst", {"z", "y", "x"});
    const auto low = write("low.sst", {"c", "b", "a"});
    const auto middle = write("middle.sst", {"y", "m"});  // overlaps high
    auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path() / "db");
    EXPECT_THROW(db->IngestExternalFiles({high, middle}), std::invalid_argument);
    db->IngestExternalFiles({low, high});
    EXPECT_EQ(Scan(*db).size(), 6u);
    EXPECT_EQ(Scan(*db).front().first, "z");
}

TEST(ComparatorTest, ReadAndAdminCallsUseTheOrder) {
    ScopedTempDir dir;
    Options options = SmallOptions(sstable::ReverseBytewiseComparator());
    auto db = DB::Open(options, dir.path());
    for (int i = 0; i < 400; ++i) {
        char key[16];
        std::snprintf(key, sizeof(key), "k%04d", i);
        db->Put({}, key, std::string(100, 'x'));
    }
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);

    // MultiGet visits keys in the DB's order internally.
    const auto got = db->MultiGet({}, std::vector<std::string_view>{"k0001", "k0399", "k0200", "nope"});
    EXPECT_TRUE(got[0] && got[1] && got[2]);
    EXPECT_FALSE(got[3]);

    // A range in reverse order: begin is the larger key bytewise.
    const auto sizes = db->GetApproximateSizes({{std::string("k0399"), std::string("k0200")},
                                                {std::string("k0200"), std::string("k0399")}});
    EXPECT_GT(sizes[0], 0u);
    EXPECT_EQ(sizes[1], 0u);  // empty in reverse order

    EXPECT_THROW(db->DeleteRange({}, "k0100", "k0300"), std::invalid_argument);  // begin > end in reverse
    db->DeleteRange({}, "k0300", "k0100");
    EXPECT_FALSE(db->Get({}, "k0200"));
    EXPECT_FALSE(db->Get({}, "k0101"));
    EXPECT_TRUE(db->Get({}, "k0100"));  // end is exclusive
    EXPECT_TRUE(db->Get({}, "k0301"));

    db->DeleteFilesInRange("k0399", "k0000");  // end exclusive: k0000 stays
    const Pairs left = Scan(*db);
    ASSERT_EQ(left.size(), 1u);
    EXPECT_EQ(left[0].first, "k0000");
}

TEST(ComparatorTest, TransactionsMergeInTheOrder) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path());
    db->Put({}, "b", "base");
    db->Put({}, "d", "base");
    auto txn = db->BeginTransaction();
    txn->Put("c", "txn");
    txn->Put("a", "txn");
    txn->Delete("d");
    std::vector<std::string> keys;
    auto it = txn->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) keys.emplace_back(it->key());
    EXPECT_EQ(keys, (std::vector<std::string>{"c", "b", "a"}));
    keys.clear();
    for (it->SeekToLast(); it->Valid(); it->Prev()) keys.emplace_back(it->key());
    EXPECT_EQ(keys, (std::vector<std::string>{"a", "b", "c"}));
    it->Seek("bb");  // first key >= "bb" in reverse order: "b"
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "b");
    txn->Commit();
    EXPECT_EQ(Scan(*db), (Pairs{{"c", "txn"}, {"b", "base"}, {"a", "txn"}}));
}

TEST(ComparatorTest, SubcompactionsSplitInTheOrder) {
    ScopedTempDir dir;
    Options options = SmallOptions(sstable::ReverseBytewiseComparator());
    options.max_subcompactions = 4;
    auto db = DB::Open(options, dir.path());
    Model model(sstable::UserKeyLess{options.comparator});
    std::mt19937 rng(3);
    for (int i = 0; i < 3000; ++i) {
        char key[16];
        std::snprintf(key, sizeof(key), "k%05u", static_cast<unsigned>(rng() % 2000));
        db->Put({}, key, std::to_string(i));
        model[key] = std::to_string(i);
    }
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(Scan(*db), ModelPairs(model));
}

TEST(ComparatorTest, PrefixExtractorNeedsBytewise) {
    ScopedTempDir dir;
    Options options = SmallOptions(sstable::ReverseBytewiseComparator());
    options.prefix_extractor = sstable::NewFixedPrefixExtractor(2);
    EXPECT_THROW(DB::Open(options, dir.path()), std::invalid_argument);
}

TEST(ComparatorTest, OptionsFileKeepsBuiltInOrder) {
    ScopedTempDir dir;
    DB::Open(SmallOptions(sstable::ReverseBytewiseComparator()), dir.path())->Put({}, "a", "1");
    const LoadedOptions loaded = DB::LoadLatestOptions(dir.path());
    EXPECT_EQ(loaded.options.comparator, sstable::ReverseBytewiseComparator());
}

TEST(ComparatorTest, WriteBatchWithIndexOrder) {
    WriteBatchWithIndex batch(sstable::ReverseBytewiseComparator());
    batch.Put("a", "1");
    batch.Put("c", "3");
    batch.Put("b", "2");
    std::vector<std::string> keys;
    for (const auto& [k, e] : batch.GetIndex()) keys.push_back(k);
    EXPECT_EQ(keys, (std::vector<std::string>{"c", "b", "a"}));
}
