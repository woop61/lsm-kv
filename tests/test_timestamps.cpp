// User-defined timestamps (sstable::BytewiseComparatorWithU64Ts): writes
// with timestamps, reads as of a time (Get, MultiGet, GetEntity, iterators
// in both directions with seeks, bounds and timestamp()), merges across
// timestamps, a randomized model test with flushes, compactions and reopens
// over table formats (hash index, partitioned index, blob files and the
// row cache) with range deletes, the full-history cutoff in compaction,
// transactions (optimistic and TransactionDB, two-phase commit) with read
// and commit timestamps, and the calls that refuse timestamps.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/transaction.hpp"
#include "engine/transaction_db.hpp"
#include "support/temp_dir.hpp"
#include "table/comparator.hpp"

#include <cstdio>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <atomic>
#include <vector>

namespace {

Options TsOptions() {
    Options o;
    o.comparator = sstable::BytewiseComparatorWithU64Ts();
    o.write_buffer_size = 8 * 1024;
    o.table_options.block_size = 512;
    o.table_options.sync = false;
    o.table_options.compression = sstable::CompressionType::kNone;
    o.compaction.level0_file_num_compaction_trigger = 3;
    o.compaction.max_bytes_for_level_base = 24 * 1024;
    o.compaction.level_size_multiplier = 3;
    o.compaction.target_file_size = 4 * 1024;
    o.use_background_thread = false;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

ReadOptions At(uint64_t ts) {
    ReadOptions ro;
    ro.timestamp = ts;
    return ro;
}

// (key, value, timestamp) of a scan.
using Row = std::tuple<std::string, std::string, uint64_t>;

std::vector<Row> Scan(DB& db, ReadOptions ro) {
    std::vector<Row> out;
    auto it = db.NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) out.emplace_back(it->key(), it->value(), it->timestamp());
    return out;
}

std::vector<Row> ScanBackward(DB& db, ReadOptions ro) {
    std::vector<Row> out;
    auto it = db.NewIterator(ro);
    for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace_back(it->key(), it->value(), it->timestamp());
    return out;
}

// Every write of one key, oldest first (timestamps never decrease).
struct Op {
    uint64_t ts;
    enum Kind { kPut, kDelete, kMerge } kind;
    std::string value;
};
using History = std::map<std::string, std::vector<Op>>;

// The key as of `ts`: value and the timestamp of its newest write <= ts.
std::optional<std::pair<std::string, uint64_t>> ValueAt(const std::vector<Op>& ops, uint64_t ts) {
    std::optional<std::string> value;
    uint64_t newest = 0;
    bool any = false;
    for (const Op& op : ops) {
        if (op.ts > ts) break;
        any = true;
        newest = op.ts;
        switch (op.kind) {
            case Op::kPut:
                value = op.value;
                break;
            case Op::kDelete:
                value.reset();
                break;
            case Op::kMerge:
                value = value ? *value + "," + op.value : op.value;
                break;
        }
    }
    if (!any || !value) return std::nullopt;
    return std::make_pair(*value, newest);
}

std::vector<Row> ModelScan(const History& h, uint64_t ts) {
    std::vector<Row> out;
    for (const auto& [key, ops] : h) {
        if (auto v = ValueAt(ops, ts)) out.emplace_back(key, v->first, v->second);
    }
    return out;
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "k%04d", i);
    return buf;
}

// With `cutoff`, full_history_ts_low follows half the current time and
// reads stay at or above it.
void RunModel(Options options, uint32_t seed, bool cutoff = false) {
    ScopedTempDir dir;
    auto db = DB::Open(options, dir.path());
    History history;
    std::mt19937 rng(seed);
    uint64_t now = 1;
    uint64_t low = 0;
    for (int round = 0; round < 6; ++round) {
        if (cutoff && round > 0) {
            low = now / 2;
            MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
            m.compaction.full_history_ts_low = low;
            db->SetColumnFamilyOptions(nullptr, m);
        }
        for (int i = 0; i < 800; ++i) {
            const std::string key = Key(static_cast<int>(rng() % 150));
            now += 1 + rng() % 3;
            const auto dice = rng() % 100;
            if (dice < 60) {
                const std::string value = "v" + std::to_string(now);
                db->Put({}, key, now, value);
                history[key].push_back({now, Op::kPut, value});
            } else if (dice < 80) {
                db->Delete({}, key, now);
                history[key].push_back({now, Op::kDelete, {}});
            } else if (dice < 92) {
                const std::string operand = "m" + std::to_string(now);
                db->Merge({}, key, now, operand);
                history[key].push_back({now, Op::kMerge, operand});
            } else if (dice < 95) {
                // A range of up to 12 keys, deleted as of now.
                const int a = static_cast<int>(rng() % 150);
                const int b = a + 1 + static_cast<int>(rng() % 12);
                db->DeleteRange({}, Key(a), Key(b), now);
                for (int k = a; k < b; ++k) history[Key(k)].push_back({now, Op::kDelete, {}});
            } else {
                WriteBatch batch;
                batch.Put(nullptr, key, now, "b" + std::to_string(now));
                db->Write({}, batch);
                history[key].push_back({now, Op::kPut, "b" + std::to_string(now)});
            }
        }
        // Reads at the present and at random points of the past.
        for (int r = 0; r < 8; ++r) {
            const uint64_t ts = r == 0 ? now : std::max<uint64_t>(low, 1 + rng() % now);
            const std::vector<Row> expected = ModelScan(history, ts);
            ASSERT_EQ(Scan(*db, At(ts)), expected) << "round " << round << " ts " << ts;
            ASSERT_EQ(ScanBackward(*db, At(ts)), std::vector<Row>(expected.rbegin(), expected.rend()))
                    << "round " << round << " ts " << ts;
            for (int k = 0; k < 20; ++k) {
                const std::string key = Key(static_cast<int>(rng() % 160));
                const auto it = history.find(key);
                const auto want = it == history.end() ? std::nullopt : ValueAt(it->second, ts);
                const auto got = db->Get(At(ts), key);
                ASSERT_EQ(got.has_value(), want.has_value()) << key << " at " << ts;
                if (got) ASSERT_EQ(*got, want->first) << key << " at " << ts;
            }
            // Seek / SeekForPrev and a direction switch.
            auto iter = db->NewIterator(At(ts));
            const std::string target = Key(static_cast<int>(rng() % 150));
            iter->Seek(target);
            auto first = std::find_if(expected.begin(), expected.end(),
                                      [&](const Row& row) { return std::get<0>(row) >= target; });
            if (first == expected.end()) {
                EXPECT_FALSE(iter->Valid());
            } else {
                ASSERT_TRUE(iter->Valid());
                EXPECT_EQ(Row(iter->key(), iter->value(), iter->timestamp()), *first);
                iter->Next();
                if (first + 1 != expected.end()) {
                    ASSERT_TRUE(iter->Valid());
                    EXPECT_EQ(std::string(iter->key()), std::get<0>(*(first + 1)));
                    iter->Prev();
                    ASSERT_TRUE(iter->Valid());
                    EXPECT_EQ(Row(iter->key(), iter->value(), iter->timestamp()), *first);
                }
            }
            // MultiGet agrees with Get.
            std::vector<std::string> keys{Key(3), Key(77), Key(140), Key(3)};
            const auto multi = db->MultiGet(At(ts), std::vector<std::string_view>(keys.begin(), keys.end()));
            for (size_t n = 0; n < keys.size(); ++n) EXPECT_EQ(multi[n], db->Get(At(ts), keys[n])) << keys[n];
        }
        if (round % 2 == 1) db->CompactRange(std::nullopt, std::nullopt);
        if (round % 3 == 2) {
            db.reset();
            db = DB::Open(options, dir.path());
        }
    }
    db->CompactRange(std::nullopt, std::nullopt);
    for (uint64_t ts : {now, now / 2, now / 7, uint64_t{1}}) {
        if (ts >= low) EXPECT_EQ(Scan(*db, At(ts)), ModelScan(history, ts));
    }
}

}  // namespace

TEST(TimestampTest, ReadsAsOfATime) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    db->Put({}, "k", 10, "v10");
    db->Put({}, "k", 20, "v20");
    db->Delete({}, "k", 30);
    db->Put({}, "k", 40, "v40");
    db->Put({}, "other", 15, "o15");
    auto check = [&] {
        EXPECT_EQ(db->Get(At(5), "k"), std::nullopt);
        EXPECT_EQ(db->Get(At(10), "k"), "v10");
        EXPECT_EQ(db->Get(At(19), "k"), "v10");
        EXPECT_EQ(db->Get(At(20), "k"), "v20");
        EXPECT_EQ(db->Get(At(35), "k"), std::nullopt);
        EXPECT_EQ(db->Get(At(40), "k"), "v40");
        EXPECT_EQ(db->Get({}, "k"), "v40");  // no timestamp: the newest
        EXPECT_EQ(Scan(*db, At(25)), (std::vector<Row>{{"k", "v20", 20}, {"other", "o15", 15}}));
        EXPECT_EQ(Scan(*db, At(35)), (std::vector<Row>{{"other", "o15", 15}}));
        EXPECT_EQ(Scan(*db, At(12)), (std::vector<Row>{{"k", "v10", 10}}));
    };
    check();
    db->Flush();
    check();
    db->CompactRange(std::nullopt, std::nullopt);
    check();  // compaction keeps all history
}

TEST(TimestampTest, MergesStackAcrossTimestamps) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    db->Put({}, "k", 1, "a");
    db->Merge({}, "k", 2, "b");
    db->Flush();
    db->Merge({}, "k", 3, "c");
    EXPECT_EQ(db->Get(At(1), "k"), "a");
    EXPECT_EQ(db->Get(At(2), "k"), "a,b");
    EXPECT_EQ(db->Get({}, "k"), "a,b,c");
    auto it = db->NewIterator(At(2));
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->value(), "a,b");
    EXPECT_EQ(it->timestamp(), 2u);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get(At(2), "k"), "a,b");
    EXPECT_EQ(db->Get({}, "k"), "a,b,c");
}

TEST(TimestampTest, BoundsAndSeeks) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    for (int i = 0; i < 20; ++i) {
        for (uint64_t ts = 1; ts <= 3; ++ts) db->Put({}, Key(i), ts * 10, Key(i) + "@" + std::to_string(ts * 10));
    }
    db->Flush();
    ReadOptions ro = At(25);
    ro.lower_bound = Key(5);
    ro.upper_bound = Key(8);
    EXPECT_EQ(Scan(*db, ro), (std::vector<Row>{{Key(5), Key(5) + "@20", 20},
                                              {Key(6), Key(6) + "@20", 20},
                                              {Key(7), Key(7) + "@20", 20}}));
    EXPECT_EQ(ScanBackward(*db, ro).size(), 3u);
    auto it = db->NewIterator(At(30));
    it->SeekForPrev(Key(9) + "z");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(9));
    EXPECT_EQ(it->timestamp(), 30u);
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(8));
    it->Next();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), Key(9));
    EXPECT_EQ(db->GetApproximateSizes({{Key(0), Key(20)}})[0] > 0, true);
    db->CompactRange(Key(3), Key(6));
    EXPECT_EQ(Scan(*db, At(10)).size(), 20u);
}

TEST(TimestampTest, ModelPlainTables) { RunModel(TsOptions(), 1); }

TEST(TimestampTest, ModelHashIndexAndMemtableBloom) {
    Options o = TsOptions();
    o.table_options.data_block_hash_index = true;
    o.memtable_bloom_size_ratio = 0.05;
    RunModel(o, 2);
}

TEST(TimestampTest, ModelPartitionedIndexAndFilters) {
    Options o = TsOptions();
    o.table_options.index_partition_size = 256;
    RunModel(o, 3);
}

TEST(TimestampTest, ModelBlobFilesAndRowCache) {
    Options o = TsOptions();
    o.blob.enable = true;
    o.blob.min_blob_size = 4;  // most values go to blob files
    o.blob.blob_file_size = 16 * 1024;
    o.blob.gc_age_cutoff = 0.5;  // and get relocated
    o.row_cache = std::make_shared<RowCache>(64 << 10);
    RunModel(o, 5);
}

TEST(TimestampTest, ModelWithCutoffAndSubcompactions) {
    Options o = TsOptions();
    o.max_subcompactions = 4;
    RunModel(o, 4, /*cutoff=*/true);
}

// Writers on their own keys take timestamps from one counter while
// background flushes and compactions run; then readers check past states
// from several threads while compactions with a rising cutoff go on.
TEST(TimestampTest, ConcurrentWritersAndReaders) {
    ScopedTempDir dir;
    Options options = TsOptions();
    options.use_background_thread = true;
    options.max_background_compactions = 2;
    options.max_subcompactions = 2;
    auto db = DB::Open(options, dir.path());
    constexpr int kThreads = 4;
    constexpr int kKeys = 200;
    std::atomic<uint64_t> clock{0};
    std::vector<History> histories(kThreads);  // thread t owns keys with i % kThreads == t
    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            std::mt19937 rng(100 + t);
            for (int n = 0; n < 3000; ++n) {
                const std::string key = Key(static_cast<int>(rng() % (kKeys / kThreads)) * kThreads + t);
                const uint64_t ts = ++clock;
                const auto dice = rng() % 10;
                if (dice < 6) {
                    db->Put({}, key, ts, "v" + std::to_string(ts));
                    histories[t][key].push_back({ts, Op::kPut, "v" + std::to_string(ts)});
                } else if (dice < 8) {
                    db->Delete({}, key, ts);
                    histories[t][key].push_back({ts, Op::kDelete, {}});
                } else {
                    db->Merge({}, key, ts, "m" + std::to_string(ts));
                    histories[t][key].push_back({ts, Op::kMerge, "m" + std::to_string(ts)});
                }
            }
        });
    }
    for (auto& w : writers) w.join();
    History all;
    for (auto& h : histories) all.merge(h);
    const uint64_t now = clock.load();

    std::atomic<bool> stop{false};
    std::thread compactor([&] {
        for (uint64_t low = now / 8; low <= now / 2 && !stop; low += now / 8) {
            MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
            m.compaction.full_history_ts_low = low;
            db->SetColumnFamilyOptions(nullptr, m);
            db->CompactRange(std::nullopt, std::nullopt);
        }
    });
    std::vector<std::thread> readers;
    std::atomic<int> mismatches{0};
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937 rng(200 + r);
            for (int n = 0; n < 2000; ++n) {
                const uint64_t ts = now / 2 + rng() % (now / 2 + 1);  // never below the final cutoff
                const std::string key = Key(static_cast<int>(rng() % kKeys));
                const auto it = all.find(key);
                const auto want = it == all.end() ? std::nullopt : ValueAt(it->second, ts);
                const auto got = db->Get(At(ts), key);
                if (got.has_value() != want.has_value() || (got && *got != want->first)) ++mismatches;
            }
        });
    }
    for (auto& t : readers) t.join();
    stop = true;
    compactor.join();
    EXPECT_EQ(mismatches.load(), 0);
    for (uint64_t ts : {now, now / 2 + now / 4, now / 2}) EXPECT_EQ(Scan(*db, At(ts)), ModelScan(all, ts)) << ts;
}

TEST(TimestampTest, FullHistoryCutoffDropsOldVersions) {
    ScopedTempDir dir;
    Options options = TsOptions();
    auto db = DB::Open(options, dir.path());
    for (uint64_t ts = 1; ts <= 20; ++ts) {
        for (int i = 0; i < 50; ++i) db->Put({}, Key(i), ts, std::string(50, 'a' + static_cast<char>(ts % 26)));
    }
    db->Delete({}, Key(0), 21);
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    auto entries = [&] {
        uint64_t n = 0;
        for (const auto& t : db->GetLiveTables()) n += t.num_entries;
        return n;
    };
    EXPECT_EQ(entries(), 50u * 20 + 1);  // all history kept

    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
    m.compaction.full_history_ts_low = 15;
    db->SetColumnFamilyOptions(nullptr, m);
    db->CompactRange(std::nullopt, std::nullopt);
    // Per key: versions 15..20 plus 14, the newest below the cutoff.
    EXPECT_EQ(entries(), 49u * 7 + 8);
    EXPECT_EQ(db->Get(At(15), Key(3)), std::string(50, 'a' + 15));
    EXPECT_EQ(db->Get(At(17), Key(3)), std::string(50, 'a' + 17));
    EXPECT_EQ(db->Get({}, Key(0)), std::nullopt);
    EXPECT_THROW((void)db->Get(At(13), Key(3)), std::invalid_argument);
    EXPECT_THROW((void)db->NewIterator(At(2)), std::invalid_argument);
    m.compaction.full_history_ts_low = 10;
    EXPECT_THROW(db->SetColumnFamilyOptions(nullptr, m), std::invalid_argument);

    // Past the newest write: each key keeps its newest version only, and
    // the deleted key disappears.
    m.compaction.full_history_ts_low = 100;
    db->SetColumnFamilyOptions(nullptr, m);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(entries(), 49u);
    EXPECT_EQ(Scan(*db, At(100)).size(), 49u);
    db.reset();
    db = DB::Open(options, dir.path());  // the cutoff is in the OPTIONS file only
    EXPECT_EQ(Scan(*db, {}).size(), 49u);
}

TEST(TimestampTest, CutoffKeepsWhatSnapshotsSee) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    db->Put({}, "k", 1, "old");
    auto snap = db->GetSnapshot();
    db->Put({}, "k", 2, "new");
    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
    m.compaction.full_history_ts_low = 10;
    db->SetColumnFamilyOptions(nullptr, m);
    db->CompactRange(std::nullopt, std::nullopt);
    ReadOptions ro;
    ro.snapshot = snap->sequence();
    EXPECT_EQ(db->Get(ro, "k"), "old");  // "new" isn't visible to the snapshot, so "old" stays
    EXPECT_EQ(db->Get({}, "k"), "new");
}

TEST(TimestampTest, UnsupportedCallsAreRefused) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    EXPECT_THROW(db->Put({}, "k", "v"), std::invalid_argument);
    EXPECT_THROW(db->Delete({}, "k"), std::invalid_argument);
    EXPECT_THROW(db->Merge({}, "k", "m"), std::invalid_argument);
    EXPECT_THROW(db->SingleDelete({}, "k"), std::invalid_argument);
    EXPECT_THROW(db->DeleteRange({}, "a", "b"), std::invalid_argument);
    EXPECT_THROW(db->DeleteFilesInRange("a", "b"), std::invalid_argument);
    WriteBatch batch;
    batch.Put("short", "v");  // no room for a timestamp
    EXPECT_THROW(db->Write({}, batch), std::invalid_argument);
    WriteBatch ranged;
    ranged.DeleteRange("aaaaaaaaaa", "bbbbbbbbbb");
    EXPECT_THROW(db->Write({}, ranged), std::invalid_argument);
    db.reset();

    Options plain = TsOptions();
    plain.comparator = sstable::BytewiseComparator();
    EXPECT_THROW(DB::Open(plain, dir.path()), std::invalid_argument);  // the order is recorded

    ScopedTempDir other;
    auto no_ts = DB::Open(plain, other.path());
    EXPECT_THROW(no_ts->Put({}, "k", 1, "v"), std::invalid_argument);
    EXPECT_THROW((void)no_ts->Get(At(1), "k"), std::invalid_argument);
}

TEST(TimestampTest, OptimisticTransactionsReadAndCommitAtTimestamps) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    db->Put({}, "k", 10, "a");
    db->Put({}, "k", 20, "b");
    db->Put({}, "m", 10, "x");

    auto txn = db->BeginTransaction();
    txn->SetReadTimestamp(25);
    EXPECT_EQ(txn->Get({}, "k"), "b");
    EXPECT_EQ(txn->Get(At(15), "k"), "a");  // an explicit timestamp wins
    txn->Merge("m", "y");
    EXPECT_EQ(txn->GetForUpdate({}, "m"), "x,y");
    txn->Put("k", "c");
    {
        auto it = txn->NewIterator({});
        std::vector<std::pair<std::string, std::string>> seen;
        for (it->SeekToFirst(); it->Valid(); it->Next()) seen.emplace_back(it->key(), it->value());
        EXPECT_EQ(seen, (std::vector<std::pair<std::string, std::string>>{{"k", "c"}, {"m", "x,y"}}));
    }
    EXPECT_THROW(txn->Commit(), std::invalid_argument);  // no commit timestamp
    txn->SetCommitTimestamp(24);
    EXPECT_THROW(txn->Commit(), std::invalid_argument);  // before the read timestamp
    txn->SetCommitTimestamp(30);
    txn->Commit();
    EXPECT_FALSE(txn->commit_timestamp());  // cleared for the next use
    EXPECT_EQ(db->Get(At(30), "k"), "c");
    EXPECT_EQ(db->Get(At(29), "k"), "b");
    EXPECT_EQ(db->Get(At(30), "m"), "x,y");
    EXPECT_EQ(db->Get(At(29), "m"), "x");

    // A version after the read timestamp conflicts, even though it was
    // written before the transaction's snapshot.
    txn->SetReadTimestamp(15);
    EXPECT_EQ(txn->GetForUpdate({}, "k"), "a");
    txn->Put("k", "d");
    txn->SetCommitTimestamp(40);
    EXPECT_THROW(txn->Commit(), TransactionConflict);
    EXPECT_EQ(db->Get({}, "k"), "c");

    // A write after the snapshot conflicts whatever its timestamp.
    txn->SetReadTimestamp(50);
    txn->Put("k", "e");
    db->Put({}, "k", 45, "other");
    txn->SetCommitTimestamp(50);
    EXPECT_THROW(txn->Commit(), TransactionConflict);

    // Without a read timestamp, a version after the commit timestamp
    // conflicts (timestamps of a key must not decrease).
    txn->Put("k", "f");
    txn->SetCommitTimestamp(44);
    EXPECT_THROW(txn->Commit(), TransactionConflict);
    txn->Put("k", "f");
    txn->SetCommitTimestamp(46);
    txn->Commit();
    EXPECT_EQ(db->Get({}, "k"), "f");

    // The checks also find versions in tables.
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    txn->SetReadTimestamp(44);
    (void)txn->GetForUpdate({}, "k");
    txn->SetCommitTimestamp(60);
    txn->Put("k", "g");
    EXPECT_THROW(txn->Commit(), TransactionConflict);
    txn->SetReadTimestamp(46);
    (void)txn->GetForUpdate({}, "k");
    txn->SetCommitTimestamp(60);
    txn->Put("k", "g");
    txn->Commit();
    EXPECT_EQ(db->Get(At(60), "k"), "g");

    ScopedTempDir other;
    Options plain = TsOptions();
    plain.comparator = sstable::BytewiseComparator();
    auto no_ts = DB::Open(plain, other.path());
    auto t = no_ts->BeginTransaction();
    EXPECT_THROW(t->SetReadTimestamp(1), std::invalid_argument);
    EXPECT_THROW(t->SetCommitTimestamp(1), std::invalid_argument);
}

TEST(TimestampTest, PessimisticTransactionsWithTimestamps) {
    ScopedTempDir dir;
    auto tdb = TransactionDB::Open(TsOptions(), {}, dir.path());
    tdb->Put({}, "k", 10, "a");
    tdb->Put({}, "k", 20, "b");
    EXPECT_THROW(tdb->Put({}, "k", "v"), std::invalid_argument);  // needs a timestamp
    EXPECT_EQ(tdb->Get(At(15), "k"), "a");

    auto txn = tdb->BeginTransaction();
    txn->SetReadTimestamp(15);
    EXPECT_EQ(txn->Get({}, "k"), "a");
    EXPECT_THROW((void)txn->GetForUpdate({}, "k"), TransactionConflict);  // version 20 > 15
    txn->Rollback();

    txn->SetReadTimestamp(20);
    EXPECT_EQ(txn->GetForUpdate({}, "k"), "b");
    txn->Put("k", "c");
    txn->Merge("n", "1");
    // Another writer waits for the lock.
    auto other = tdb->BeginTransaction({}, TransactionOptions{.lock_timeout = std::chrono::milliseconds(0)});
    EXPECT_THROW(other->Put("k", "x"), TransactionLockTimeout);
    EXPECT_THROW(txn->Commit(), std::invalid_argument);  // no commit timestamp: still usable
    txn->SetCommitTimestamp(19);
    EXPECT_THROW(txn->Commit(), std::invalid_argument);  // before the read timestamp
    txn->SetReadTimestamp(15);
    EXPECT_THROW(txn->Commit(), std::invalid_argument);  // below version 20 of "k"
    txn->SetCommitTimestamp(25);
    txn->Commit();
    EXPECT_EQ(tdb->Get(At(25), "k"), "c");
    EXPECT_EQ(tdb->Get(At(24), "k"), "b");
    EXPECT_EQ(tdb->Get(At(25), "n"), "1");

    WriteBatch batch;
    batch.Put(nullptr, "k", 30, "d");
    batch.Put(nullptr, "k", 31, "e");
    tdb->Write({}, batch);
    EXPECT_EQ(tdb->Get(At(30), "k"), "d");
    EXPECT_EQ(tdb->Get({}, "k"), "e");

    // Two-phase commit: the prepared writes carry the commit timestamp,
    // also after a reopen.
    auto prepared = tdb->BeginTransaction();
    prepared->SetName("xid");
    prepared->Put("p", "v");
    EXPECT_THROW(prepared->Prepare(), std::invalid_argument);
    prepared->SetCommitTimestamp(40);
    prepared->Prepare();
    EXPECT_THROW(prepared->SetCommitTimestamp(41), std::logic_error);
    prepared.reset();
    other.reset();
    txn.reset();
    tdb.reset();
    tdb = TransactionDB::Open(TsOptions(), {}, dir.path());
    ASSERT_EQ(tdb->GetPreparedTransactionNames(), std::vector<std::string>{"xid"});
    auto resumed = tdb->ResumePreparedTransaction("xid");
    EXPECT_EQ(resumed->commit_timestamp(), 40u);
    auto blocked = tdb->BeginTransaction({}, TransactionOptions{.lock_timeout = std::chrono::milliseconds(0)});
    EXPECT_THROW(blocked->Put("p", "x"), TransactionLockTimeout);  // locked under the key without timestamp
    resumed->Commit();
    EXPECT_EQ(tdb->Get(At(40), "p"), "v");
    EXPECT_EQ(tdb->Get(At(39), "p"), std::nullopt);
}

TEST(TimestampTest, DeleteRangeHidesOlderVersionsFromLaterReads) {
    ScopedTempDir dir;
    auto db = DB::Open(TsOptions(), dir.path());
    db->Put({}, "a", 5, "a5");
    db->Put({}, "b", 5, "b5");
    db->Put({}, "c", 5, "c5");
    db->Put({}, "b", 8, "b8");
    db->Merge({}, "bb", 6, "m6");
    db->DeleteRange({}, "a", "c", 10);  // a, b and bb, not c
    db->Put({}, "a", 12, "a12");
    db->Merge({}, "bb", 12, "m12");
    EXPECT_THROW(db->DeleteRange({}, "c", "a", 13), std::invalid_argument);

    auto check = [&](const char* when) {
        SCOPED_TRACE(when);
        EXPECT_EQ(Scan(*db, At(9)), (std::vector<Row>{{"a", "a5", 5}, {"b", "b8", 8}, {"bb", "m6", 6}, {"c", "c5", 5}}));
        EXPECT_EQ(Scan(*db, At(10)), (std::vector<Row>{{"c", "c5", 5}}));
        EXPECT_EQ(Scan(*db, At(12)), (std::vector<Row>{{"a", "a12", 12}, {"bb", "m12", 12}, {"c", "c5", 5}}));
        EXPECT_EQ(ScanBackward(*db, At(9)),
                  (std::vector<Row>{{"c", "c5", 5}, {"bb", "m6", 6}, {"b", "b8", 8}, {"a", "a5", 5}}));
        EXPECT_EQ(db->Get(At(9), "b"), "b8");
        EXPECT_EQ(db->Get(At(10), "b"), std::nullopt);
        EXPECT_EQ(db->Get(At(11), "a"), std::nullopt);
        EXPECT_EQ(db->Get(At(12), "a"), "a12");
        EXPECT_EQ(db->Get(At(12), "bb"), "m12");  // the merge starts over after the delete
        EXPECT_EQ(db->Get(At(9), "bb"), "m6");
        const auto multi = db->MultiGet(At(10), std::vector<std::string_view>{"a", "b", "c"});
        EXPECT_EQ(multi, (std::vector<std::optional<std::string>>{std::nullopt, std::nullopt, "c5"}));
    };
    check("memtable");
    db->Flush();
    check("table");
    db->CompactRange(std::nullopt, std::nullopt);
    check("compacted");
    db.reset();
    db = DB::Open(TsOptions(), dir.path());
    check("reopened");

    // The cutoff lets compaction drop what the tombstone hid, and the
    // tombstone itself; reads at or after it don't change.
    MutableColumnFamilyOptions m = db->GetColumnFamilyOptions(nullptr);
    m.compaction.full_history_ts_low = 11;
    db->SetColumnFamilyOptions(nullptr, m);
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(Scan(*db, At(11)), (std::vector<Row>{{"c", "c5", 5}}));
    EXPECT_EQ(Scan(*db, At(12)), (std::vector<Row>{{"a", "a12", 12}, {"bb", "m12", 12}, {"c", "c5", 5}}));
    uint64_t entries = 0;
    for (const auto& t : db->GetLiveTables()) entries += t.num_entries;
    EXPECT_EQ(entries, 3u);  // a@12, bb@12, c@5

    // In a batch, and a transaction's conflict check sees it.
    WriteBatch batch;
    batch.DeleteRange(nullptr, "a", "z", 20);
    db->Write({}, batch);
    EXPECT_EQ(Scan(*db, At(20)), std::vector<Row>{});
    auto txn = db->BeginTransaction();
    txn->SetReadTimestamp(19);
    EXPECT_EQ(txn->GetForUpdate({}, "c"), "c5");
    txn->Put("c", "c21");
    txn->SetCommitTimestamp(21);
    EXPECT_THROW(txn->Commit(), TransactionConflict);  // deleted at 20, after the read
}

TEST(TimestampTest, EncodingSortsNewestFirst) {
    const sstable::Comparator* c = sstable::BytewiseComparatorWithU64Ts();
    EXPECT_EQ(c->timestamp_size(), 8u);
    const std::string a5 = "a" + sstable::EncodeTimestamp(5);
    const std::string a9 = "a" + sstable::EncodeTimestamp(9);
    const std::string b1 = "b" + sstable::EncodeTimestamp(1);
    const std::string ab1 = "ab" + sstable::EncodeTimestamp(1);
    EXPECT_LT(c->Compare(a9, a5), 0);  // newer first
    EXPECT_LT(c->Compare(a5, ab1), 0);  // then by key
    EXPECT_LT(c->Compare(ab1, b1), 0);
    EXPECT_EQ(c->Compare(a5, a5), 0);
    EXPECT_EQ(sstable::DecodeTimestamp(sstable::EncodeTimestamp(0x0102030405060708ull)), 0x0102030405060708ull);
}
