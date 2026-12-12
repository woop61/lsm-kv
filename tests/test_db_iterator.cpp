// DB::NewIterator: range scans over memtables and all table levels, checked
// against a std::map model, with snapshots, bounds, compactions, reopens and
// concurrent writers.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

using Model = std::map<std::string, std::string>;
using Rows = std::vector<std::pair<std::string, std::string>>;

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 8 * 1024;
    o.table_options.block_size = 512;
    o.table_options.sync = false;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.compaction.target_file_size = 8 * 1024;
    return o;
}

Rows ScanForward(DBIterator& it) {
    Rows out;
    for (it.SeekToFirst(); it.Valid(); it.Next()) out.emplace_back(std::string(it.key()), std::string(it.value()));
    return out;
}

Rows ScanBackward(DBIterator& it) {
    Rows out;
    for (it.SeekToLast(); it.Valid(); it.Prev()) out.emplace_back(std::string(it.key()), std::string(it.value()));
    std::reverse(out.begin(), out.end());
    return out;
}

Rows ModelRows(const Model& m, std::optional<std::string> lo = std::nullopt,
               std::optional<std::string> hi = std::nullopt) {
    Rows out;
    for (const auto& [k, v] : m) {
        if (lo && k < *lo) continue;
        if (hi && k >= *hi) continue;
        out.emplace_back(k, v);
    }
    return out;
}

// Random positioning and stepping, compared with the model after each step.
void RandomWalk(DBIterator& it, const Model& m, unsigned seed, int steps, int key_space,
                std::optional<std::string> lo = std::nullopt, std::optional<std::string> hi = std::nullopt) {
    const Rows rows = ModelRows(m, lo, hi);
    std::mt19937 rng(seed);
    size_t pos = rows.size();  // == size(): invalid
    auto check = [&](const std::string& op) {
        if (pos >= rows.size()) {
            ASSERT_FALSE(it.Valid()) << op;
        } else {
            ASSERT_TRUE(it.Valid()) << op << " expected " << rows[pos].first;
            ASSERT_EQ(it.key(), rows[pos].first) << op;
            ASSERT_EQ(it.value(), rows[pos].second) << op;
        }
    };
    auto lower = [&](const std::string& t) {
        return static_cast<size_t>(
                std::lower_bound(rows.begin(), rows.end(), t, [](const auto& r, const std::string& k) { return r.first < k; }) -
                rows.begin());
    };
    for (int i = 0; i < steps; ++i) {
        const std::string target = "key" + std::to_string(rng() % static_cast<unsigned>(key_space + 10));
        switch (rng() % 7) {
            case 0:
                it.SeekToFirst();
                pos = 0;
                check("SeekToFirst");
                break;
            case 1:
                it.SeekToLast();
                pos = rows.empty() ? 0 : rows.size() - 1;
                check("SeekToLast");
                break;
            case 2:
                it.Seek(target);
                pos = lower(target);
                check("Seek " + target);
                break;
            case 3: {
                it.SeekForPrev(target);
                // Last row <= target.
                const size_t ub = static_cast<size_t>(
                        std::upper_bound(rows.begin(), rows.end(), target,
                                         [](const std::string& k, const auto& r) { return k < r.first; }) -
                        rows.begin());
                pos = ub == 0 ? rows.size() : ub - 1;
                check("SeekForPrev " + target);
                break;
            }
            case 4:
            case 5:
                if (pos < rows.size()) {
                    it.Next();
                    ++pos;
                    check("Next");
                }
                break;
            default:
                if (pos < rows.size()) {
                    it.Prev();
                    pos = pos == 0 ? rows.size() : pos - 1;
                    check("Prev");
                }
                break;
        }
    }
}

class DBIteratorTest : public ::testing::Test {
protected:
    const fs::path& dir() const { return tmp_.path(); }
    void Open(Options o = SmallOptions()) { db_ = DB::Open(o, dir()); }
    void Reopen(Options o = SmallOptions()) {
        db_.reset();
        Open(o);
    }
    void Put(const std::string& k, const std::string& v) {
        db_->Put({}, k, v);
        model_[k] = v;
    }
    void Del(const std::string& k) {
        db_->Delete({}, k);
        model_.erase(k);
    }
    std::unique_ptr<DBIterator> Iter(ReadOptions ro = {}) const { return db_->NewIterator(ro); }

    ScopedTempDir tmp_;
    std::unique_ptr<DB> db_;
    Model model_;
};

}  // namespace

TEST_F(DBIteratorTest, EmptyDatabase) {
    Open();
    auto it = Iter();
    it->SeekToFirst();
    EXPECT_FALSE(it->Valid());
    it->SeekToLast();
    EXPECT_FALSE(it->Valid());
    it->Seek("a");
    EXPECT_FALSE(it->Valid());
    it->SeekForPrev("z");
    EXPECT_FALSE(it->Valid());
    it->Next();  // no-op on an invalid iterator
    it->Prev();
    EXPECT_FALSE(it->Valid());
}

TEST_F(DBIteratorTest, NewestVersionWinsAndTombstonesHide) {
    Options o = SmallOptions();
    o.disable_auto_compactions = true;
    Open(o);
    // Oldest data pushed down to L2, then L1, then L0, then memtable.
    Put("a", "a-L2");
    Put("b", "b-L2");
    Put("c", "c-L2");
    Put("d", "d-L2");
    db_->Flush();
    db_->CompactLevel(0);
    db_->CompactLevel(1);
    Put("b", "b-L1");
    Del("c");
    db_->Flush();
    db_->CompactLevel(0);
    Put("c", "c-L0");  // resurrected after the tombstone
    Del("d");
    Put("e", "e-L0");
    db_->Flush();
    Put("a", "a-mem");
    Del("e");
    Put("f", "f-mem");
    ASSERT_EQ(db_->LevelSummary(), "1 1 1");

    auto it = Iter();
    const Rows expected = {{"a", "a-mem"}, {"b", "b-L1"}, {"c", "c-L0"}, {"f", "f-mem"}};
    EXPECT_EQ(ScanForward(*it), expected);
    EXPECT_EQ(ScanBackward(*it), expected);
    EXPECT_EQ(ModelRows(model_), expected);
    RandomWalk(*it, model_, 1, 500, 10);
}

TEST_F(DBIteratorTest, DirectionChangesInTheMiddle) {
    Open();
    for (int i = 0; i < 10; ++i) Put("key" + std::to_string(i), std::to_string(i));
    db_->Flush();
    Put("key5", "five");  // newer version in the memtable
    auto it = Iter();
    it->Seek("key5");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->value(), "five");
    it->Prev();
    EXPECT_EQ(it->key(), "key4");
    it->Next();
    EXPECT_EQ(it->key(), "key5");
    EXPECT_EQ(it->value(), "five");
    it->Next();
    EXPECT_EQ(it->key(), "key6");
    it->Prev();
    it->Prev();
    EXPECT_EQ(it->key(), "key4");
    it->SeekToFirst();
    it->Prev();
    EXPECT_FALSE(it->Valid());
    it->SeekToLast();
    EXPECT_EQ(it->key(), "key9");
    it->Next();
    EXPECT_FALSE(it->Valid());
}

TEST_F(DBIteratorTest, RandomOpsAcrossFlushesCompactionsAndReopensMatchModel) {
    Open();
    std::mt19937 rng(2024);
    constexpr int kKeys = 600;
    for (int round = 0; round < 12; ++round) {
        for (int i = 0; i < 2500; ++i) {
            const std::string key = "key" + std::to_string(rng() % kKeys);
            if (rng() % 4 == 0) {
                Del(key);
            } else {
                Put(key, std::to_string(round) + "-" + std::to_string(i) + std::string(rng() % 40, 'x'));
            }
        }
        switch (round % 4) {
            case 0: db_->Flush(); break;
            case 1: db_->CompactRange(std::nullopt, std::nullopt); break;
            case 2: Reopen(); break;
            default: break;  // leave data in the memtable
        }
        auto it = Iter();
        ASSERT_EQ(ScanForward(*it), ModelRows(model_)) << "round " << round << " " << db_->LevelSummary();
        ASSERT_EQ(ScanBackward(*it), ModelRows(model_)) << "round " << round;
        RandomWalk(*it, model_, static_cast<unsigned>(round), 1500, kKeys);
    }
    EXPECT_GT(db_->NumTableFiles(), 0u);
}

TEST_F(DBIteratorTest, Bounds) {
    Open();
    for (int i = 0; i < 300; ++i) Put("key" + std::to_string(i), "v" + std::to_string(i));
    db_->Flush();
    for (int i = 0; i < 300; i += 3) Del("key" + std::to_string(i));
    for (int i = 0; i < 300; i += 7) Put("key" + std::to_string(i), "w" + std::to_string(i));

    const std::vector<std::pair<std::optional<std::string>, std::optional<std::string>>> ranges = {
            {"key1", "key2"}, {"key150", std::nullopt}, {std::nullopt, "key100"}, {"key5", "key5"},
            {"key55", "key56"}, {"a", "zzz"}, {"zzz", std::nullopt}, {"key3", "key2"}};
    unsigned seed = 0;
    for (const auto& [lo, hi] : ranges) {
        ReadOptions ro;
        ro.lower_bound = lo;
        ro.upper_bound = hi;
        auto it = Iter(ro);
        const Rows expected = ModelRows(model_, lo, hi);
        EXPECT_EQ(ScanForward(*it), expected) << lo.value_or("-") << ".." << hi.value_or("-");
        EXPECT_EQ(ScanBackward(*it), expected) << lo.value_or("-") << ".." << hi.value_or("-");
        RandomWalk(*it, model_, seed++, 800, 300, lo, hi);
    }
}

TEST_F(DBIteratorTest, IteratorIsASnapshot) {
    Open();
    for (int i = 0; i < 200; ++i) Put("key" + std::to_string(i), "old");
    const Model before = model_;
    auto it = Iter();

    // Everything changes after the iterator was created.
    for (int i = 0; i < 200; ++i) {
        if (i % 2) {
            Del("key" + std::to_string(i));
        } else {
            Put("key" + std::to_string(i), "new");
        }
    }
    for (int i = 200; i < 400; ++i) Put("key" + std::to_string(i), "new");
    db_->Flush();
    db_->CompactRange(std::nullopt, std::nullopt);

    EXPECT_EQ(ScanForward(*it), ModelRows(before));
    EXPECT_EQ(ScanBackward(*it), ModelRows(before));
    auto fresh = Iter();
    EXPECT_EQ(ScanForward(*fresh), ModelRows(model_));
}

TEST_F(DBIteratorTest, ExplicitSnapshot) {
    Open();
    Put("a", "1");
    Put("b", "1");
    auto snap = db_->GetSnapshot();
    const Model at_snap = model_;
    Put("a", "2");
    Del("b");
    Put("c", "2");
    db_->CompactRange(std::nullopt, std::nullopt);

    ReadOptions ro;
    ro.snapshot = snap->sequence();
    auto it = Iter(ro);
    EXPECT_EQ(it->sequence(), snap->sequence());
    EXPECT_EQ(ScanForward(*it), ModelRows(at_snap));
    EXPECT_EQ(ScanBackward(*it), ModelRows(at_snap));
    auto latest = Iter();
    EXPECT_EQ(ScanForward(*latest), ModelRows(model_));
}

TEST_F(DBIteratorTest, IteratorKeepsDeletedTablesReadable) {
    Open();
    for (int i = 0; i < 500; ++i) Put("key" + std::to_string(i), std::string(50, 'v'));
    db_->Flush();
    db_->WaitForBackgroundWork();  // no compaction may drop tables before the iterator pins them
    const auto old_tables = db_->TableFileNumbers();
    auto it = Iter();
    it->SeekToFirst();  // opened on the old tables

    for (int i = 0; i < 500; ++i) Put("key" + std::to_string(i), "replaced");
    db_->CompactRange(std::nullopt, std::nullopt);
    // The compaction dropped the old tables, but the iterator still reads
    // them, so their files stay until it is gone (the table cache may have
    // to reopen them).
    for (uint64_t t : old_tables) EXPECT_TRUE(fs::exists(sstable::TableFileName(dir(), t))) << t;

    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++n) EXPECT_EQ(it->value(), std::string(50, 'v'));
    EXPECT_EQ(n, 500u);

    it.reset();
    for (uint64_t t : old_tables) EXPECT_FALSE(fs::exists(sstable::TableFileName(dir(), t))) << t;
}

TEST_F(DBIteratorTest, IteratorMayOutliveTheDatabase) {
    Open();
    for (int i = 0; i < 100; ++i) Put("key" + std::to_string(i), "v");
    db_->Flush();
    Put("mem", "m");
    auto it = Iter();
    db_.reset();
    EXPECT_EQ(ScanForward(*it), ModelRows(model_));
    EXPECT_EQ(ScanBackward(*it), ModelRows(model_));
}

TEST_F(DBIteratorTest, ManyVersionsOfOneKey) {
    Options o = SmallOptions();
    o.write_buffer_size = 1024;
    Open(o);
    for (int i = 0; i < 3000; ++i) {
        Put("hot", std::to_string(i));
        if (i % 500 == 0) Put("cold" + std::to_string(i), "c");
    }
    Del("cold0");
    auto it = Iter();
    EXPECT_EQ(ScanForward(*it), ModelRows(model_));
    EXPECT_EQ(ScanBackward(*it), ModelRows(model_));
    it->Seek("hot");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->value(), "2999");
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "cold500");
}

TEST_F(DBIteratorTest, BinaryKeysAndEmptyValues) {
    Open();
    const std::string k1("a\0b", 3);
    const std::string k2("a\0c", 3);
    const std::string k3("\xff\xfe", 2);
    Put(k1, "");
    Put(k2, std::string("\0\0", 2));
    Put(k3, "x");
    Put("", "empty key");
    db_->Flush();
    auto it = Iter();
    EXPECT_EQ(ScanForward(*it), ModelRows(model_));
    EXPECT_EQ(ScanBackward(*it), ModelRows(model_));
}

TEST_F(DBIteratorTest, ConcurrentScansWhileWriting) {
    Open();
    for (int i = 0; i < 300; ++i) Put("stable" + std::to_string(1000 + i), "s");
    std::atomic<bool> done{false};
    std::atomic<int> bad{0};
    std::atomic<int> scans{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            while (!done.load()) {
                auto it = db_->NewIterator({});
                // A scan must be strictly sorted and see all stable keys
                // with their value.
                std::string prev;
                int stable = 0;
                bool first = true;
                if (r % 2 == 0) {
                    for (it->SeekToFirst(); it->Valid(); it->Next()) {
                        const std::string k(it->key());
                        if (!first && k <= prev) bad.fetch_add(1);
                        if (k.starts_with("stable")) {
                            ++stable;
                            if (it->value() != "s") bad.fetch_add(1);
                        }
                        prev = k;
                        first = false;
                    }
                } else {
                    for (it->SeekToLast(); it->Valid(); it->Prev()) {
                        const std::string k(it->key());
                        if (!first && k >= prev) bad.fetch_add(1);
                        if (k.starts_with("stable")) ++stable;
                        prev = k;
                        first = false;
                    }
                }
                if (stable != 300) bad.fetch_add(1);
                scans.fetch_add(1);
            }
        });
    }
    std::mt19937 rng(3);
    for (int i = 0; i < 20000; ++i) {
        const std::string key = "w" + std::to_string(rng() % 2000);
        if (rng() % 3 == 0) {
            db_->Delete({}, key);
        } else {
            db_->Put({}, key, std::string(rng() % 64, 'x'));
        }
    }
    done = true;
    for (auto& t : readers) t.join();
    EXPECT_EQ(bad.load(), 0);
    EXPECT_GT(scans.load(), 0);
    EXPECT_GT(db_->GetCompactionStats().compactions + db_->GetCompactionStats().trivial_moves, 0u);
}
