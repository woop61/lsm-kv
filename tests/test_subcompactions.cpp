// Subcompactions: where a compaction is split, and that running it in
// pieces gives exactly what running it whole gives (deletes, range
// tombstones across the split points, merges, snapshots), in leveled and
// universal style; plus a failure in one piece that must leave nothing.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/listener.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <vector>

#include <cerrno>

namespace fs = std::filesystem;

namespace {

FileRef Fake(uint64_t number, int level, std::string_view lo, std::string_view hi, uint64_t size) {
    TableFileInfo f;
    f.number = number;
    f.file_size = size;
    f.smallest = InternalKey(lo, 1, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 1, ValueType::kTypeValue);
    f.level = level;
    return std::make_shared<const FileMeta>(FileMeta{.info = f});
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

class SubcompactionCounter : public EventListener {
public:
    void OnCompactionCompleted(const CompactionJobInfo& info) override {
        std::lock_guard lock(mutex_);
        max_ = std::max(max_, info.subcompactions);
        if (info.subcompactions > 1) ++split_;
    }
    size_t max() {
        std::lock_guard lock(mutex_);
        return max_;
    }
    size_t split() {
        std::lock_guard lock(mutex_);
        return split_;
    }

private:
    std::mutex mutex_;
    size_t max_ = 0;
    size_t split_ = 0;
};

Options SplitOptions(int subcompactions, CompactionStyle style = CompactionStyle::kLevel) {
    Options o;
    o.write_buffer_size = 32 * 1024;
    o.table_options.sync = false;
    o.table_options.block_size = 1024;
    o.compaction.style = style;
    o.compaction.target_file_size = 8 * 1024;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.max_subcompactions = subcompactions;
    o.use_background_thread = false;  // same work, same order, in both databases
    return o;
}

using Dump = std::map<std::string, std::string>;

Dump Scan(DB& db, const ReadOptions& ro = {}) {
    Dump out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace(it->key(), it->value());
    return out;
}

}  // namespace

TEST(SubcompactionBoundariesTest, SplitsByInputSizeAtTableStarts) {
    Compaction c;
    c.level = 0;
    c.output_level = 1;
    c.inputs[0] = {Fake(10, 0, "a", "z", 1000)};
    c.inputs[1] = {Fake(1, 1, "a", "e", 1000), Fake(2, 1, "f", "j", 1000), Fake(3, 1, "k", "o", 1000),
                   Fake(4, 1, "p", "z", 1000)};
    EXPECT_TRUE(SubcompactionBoundaries(c, 1, 100).empty());  // turned off
    const auto two = SubcompactionBoundaries(c, 2, 100);
    ASSERT_EQ(two.size(), 1u);
    EXPECT_EQ(two[0], "k");  // 5000 bytes: the second half starts at "k"
    const auto four = SubcompactionBoundaries(c, 4, 100);
    EXPECT_EQ(four, (std::vector<std::string>{"f", "k", "p"}));
    EXPECT_TRUE(SubcompactionBoundaries(c, 4, 4000).empty());  // less than two output files of input
    EXPECT_EQ(SubcompactionBoundaries(c, 8, 1000).size(), 3u);  // never more ranges than table starts allow
    c.output_level = 0;
    EXPECT_TRUE(SubcompactionBoundaries(c, 4, 100).empty());  // L0 outputs are never split
}

// The same operations into two databases, one compacting whole and one in
// up to 8 pieces: after every CompactRange they hold the same data, and a
// snapshot taken midway reads the same in both.
class SubcompactionEquivalenceTest : public ::testing::TestWithParam<CompactionStyle> {};

TEST_P(SubcompactionEquivalenceTest, SameResultAsOneCompaction) {
    ScopedTempDir tmp;
    auto counter = std::make_shared<SubcompactionCounter>();
    Options whole_options = SplitOptions(1, GetParam());
    Options split_options = SplitOptions(8, GetParam());
    split_options.listeners.push_back(counter);
    auto whole = DB::Open(whole_options, tmp.path() / "whole");
    auto split = DB::Open(split_options, tmp.path() / "split");
    std::mt19937 rng(5);
    std::shared_ptr<const Snapshot> snap_whole;
    std::shared_ptr<const Snapshot> snap_split;
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 4000; ++i) {
            const int k = static_cast<int>(rng() % 3000);
            const auto dice = rng() % 100;
            if (dice < 60) {
                const std::string v = "r" + std::to_string(round) + "i" + std::to_string(i) + std::string(30, 'v');
                whole->Put({}, Key(k), v);
                split->Put({}, Key(k), v);
            } else if (dice < 80) {
                whole->Delete({}, Key(k));
                split->Delete({}, Key(k));
            } else if (dice < 95) {
                const std::string op = "m" + std::to_string(i);
                whole->Merge({}, Key(k), op);
                split->Merge({}, Key(k), op);
            } else {
                // Wide ranges: they cross subcompaction boundaries.
                const int end = k + 1 + static_cast<int>(rng() % 400);
                whole->DeleteRange({}, Key(k), Key(end));
                split->DeleteRange({}, Key(k), Key(end));
            }
        }
        if (round == 1) {
            snap_whole = whole->GetSnapshot();
            snap_split = split->GetSnapshot();
        }
        whole->CompactRange(std::nullopt, std::nullopt);
        split->CompactRange(std::nullopt, std::nullopt);
        ASSERT_EQ(Scan(*split), Scan(*whole)) << "round " << round;
        for (int k = 0; k < 3000; k += 17) ASSERT_EQ(split->Get({}, Key(k)), whole->Get({}, Key(k))) << k;
    }
    ReadOptions rw;
    rw.snapshot = snap_whole->sequence();
    ReadOptions rs;
    rs.snapshot = snap_split->sequence();
    EXPECT_EQ(Scan(*split, rs), Scan(*whole, rw));
    EXPECT_GT(counter->split(), 0u);
    EXPECT_GT(counter->max(), 2u);
    split->VerifyChecksums();
    // Reopened, the split tables are a valid level layout.
    split.reset();
    split = DB::Open(split_options, tmp.path() / "split");
    EXPECT_EQ(Scan(*split), Scan(*whole));
}

INSTANTIATE_TEST_SUITE_P(Styles, SubcompactionEquivalenceTest,
                         ::testing::Values(CompactionStyle::kLevel, CompactionStyle::kUniversal),
                         [](const auto& p) { return p.param == CompactionStyle::kLevel ? "Leveled" : "Universal"; });

// Background compactions with subcompactions, next to writers.
TEST(SubcompactionTest, BackgroundCompactionsWithWriters) {
    ScopedTempDir tmp;
    Options o = SplitOptions(4);
    o.use_background_thread = true;
    auto counter = std::make_shared<SubcompactionCounter>();
    o.listeners.push_back(counter);
    auto db = DB::Open(o, tmp.path() / "db");
    std::map<std::string, std::string> model;
    std::mt19937 rng(9);
    for (int i = 0; i < 30000; ++i) {
        const std::string k = Key(static_cast<int>(rng() % 5000));
        const std::string v = std::to_string(i) + std::string(50, 'x');
        db->Put({}, k, v);
        model[k] = v;
    }
    db->WaitForBackgroundWork();
    EXPECT_EQ(Scan(*db), model);
    EXPECT_GT(counter->split(), 0u);
}

TEST(SubcompactionTest, FailureInOnePieceLeavesNothingBehind) {
    ScopedTempDir tmp;
    Options o = SplitOptions(4);
    auto db = DB::Open(o, tmp.path() / "db");
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 3000; ++i) db->Put({}, Key(i), "r" + std::to_string(round) + std::string(30, 'v'));
        db->Flush();
    }
    const Dump before = Scan(*db);
    const auto tables = db->TableFileNumbers();
    std::atomic<int> sst_writes{0};
    io::SetFaultHook([&](io::Op op, const fs::path& path) -> io::Fault {
        // Let some outputs succeed, then fail one: other pieces have
        // finished files by then.
        if (op == io::Op::kWrite && path.filename().string().find(".sst") != std::string::npos &&
            sst_writes.fetch_add(1) == 40) {
            return io::Fault{ENOSPC, 0};
        }
        return {};
    });
    EXPECT_THROW(db->CompactRange(std::nullopt, std::nullopt), std::system_error);
    io::SetFaultHook(nullptr);
    EXPECT_FALSE(db->IsReadOnly());
    EXPECT_EQ(db->TableFileNumbers(), tables);
    size_t files = 0;
    for (const auto& e : fs::directory_iterator(tmp.path() / "db")) {
        if (e.path().extension() == ".sst" || e.path().extension() == ".tmp") ++files;
    }
    EXPECT_EQ(files, tables.size());  // no output of any piece left
    EXPECT_EQ(Scan(*db), before);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(Scan(*db), before);
}
