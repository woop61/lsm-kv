// Optimistic transactions and WriteBatchWithIndex: read-your-own-writes,
// conflict detection wherever the competing write lives, iterators over
// uncommitted writes, and concurrent read-modify-write.

#include <gtest/gtest.h>
#include "engine/transaction.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <map>
#include <random>
#include <thread>
#include <vector>

namespace {

class TransactionTest : public ::testing::Test {
protected:
    void SetUp() override { Open(); }

    void Open(Options o = {}) {
        o.merge_operator = std::make_shared<StringAppendOperator>(",");
        o.write_buffer_size = 16 * 1024;
        o.table_options.sync = false;
        options_ = o;
        db_.reset();
        db_ = DB::Open(o, tmp_.path());
    }

    std::optional<std::string> Get(std::string_view k) { return db_->Get({}, k); }

    // Everything an iterator yields, forward.
    template <typename It>
    static std::vector<std::pair<std::string, std::string>> Scan(It& it) {
        std::vector<std::pair<std::string, std::string>> out;
        for (it.SeekToFirst(); it.Valid(); it.Next()) out.emplace_back(it.key(), it.value());
        return out;
    }
    template <typename It>
    static std::vector<std::pair<std::string, std::string>> ScanBackward(It& it) {
        std::vector<std::pair<std::string, std::string>> out;
        for (it.SeekToLast(); it.Valid(); it.Prev()) out.emplace_back(it.key(), it.value());
        return out;
    }

    ScopedTempDir tmp_;
    Options options_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(TransactionTest, ReadsItsOwnWritesAndCommitsAtomically) {
    db_->Put({}, "a", "1");
    db_->Put({}, "b", "2");
    auto txn = db_->BeginTransaction();
    txn->Put("a", "10");
    txn->Delete("b");
    txn->Put("c", "30");
    txn->Merge("a", "x");
    txn->Merge("d", "y");
    EXPECT_EQ(txn->Get({}, "a"), "10,x");
    EXPECT_EQ(txn->Get({}, "b"), std::nullopt);
    EXPECT_EQ(txn->Get({}, "c"), "30");
    EXPECT_EQ(txn->Get({}, "d"), "y");
    // Nothing is visible outside yet.
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), std::nullopt);

    const SequenceNumber before = db_->LastSequence();
    txn->Commit();
    EXPECT_EQ(db_->LastSequence(), before + 5);  // one batch
    EXPECT_EQ(Get("a"), "10,x");
    EXPECT_EQ(Get("b"), std::nullopt);
    EXPECT_EQ(Get("c"), "30");
    EXPECT_EQ(Get("d"), "y");
    EXPECT_EQ(txn->NumWrites(), 0u);  // ready for reuse
}

TEST_F(TransactionTest, MergeOperandsApplyToTheSnapshotValue) {
    db_->Put({}, "k", "base");
    auto txn = db_->BeginTransaction();
    db_->Put({}, "k", "newer");  // after the snapshot: not seen
    txn->Merge("k", "m1");
    txn->Merge("k", "m2");
    EXPECT_EQ(txn->Get({}, "k"), "base,m1,m2");
    txn->Delete("k");
    txn->Merge("k", "m3");
    EXPECT_EQ(txn->Get({}, "k"), "m3");
}

TEST_F(TransactionTest, RollbackDiscardsEverything) {
    auto txn = db_->BeginTransaction();
    txn->Put("a", "1");
    txn->Rollback();
    EXPECT_EQ(txn->Get({}, "a"), std::nullopt);
    txn->Commit();  // empty: nothing to do
    EXPECT_EQ(Get("a"), std::nullopt);
}

TEST_F(TransactionTest, ReadsComeFromTheSnapshot) {
    db_->Put({}, "k", "old");
    auto txn = db_->BeginTransaction();
    db_->Put({}, "k", "new");
    EXPECT_EQ(txn->Get({}, "k"), "old");
    ReadOptions latest;
    latest.snapshot = db_->LastSequence();
    EXPECT_EQ(txn->Get(latest, "k"), "new");
}

TEST_F(TransactionTest, WriteWriteConflictFailsTheCommitAndWritesNothing) {
    auto txn = db_->BeginTransaction();
    txn->Put("k", "txn");
    txn->Put("other", "txn");
    db_->Put({}, "k", "outside");
    try {
        txn->Commit();
        FAIL() << "expected a conflict";
    } catch (const TransactionConflict& e) {
        EXPECT_EQ(e.key(), "k");
    }
    EXPECT_EQ(Get("k"), "outside");
    EXPECT_EQ(Get("other"), std::nullopt);
    // Starts over with a fresh snapshot: a retry succeeds.
    EXPECT_EQ(txn->NumWrites(), 0u);
    txn->Put("k", "retry");
    txn->Commit();
    EXPECT_EQ(Get("k"), "retry");
}

TEST_F(TransactionTest, GetForUpdateIsCheckedButPlainGetIsNot) {
    db_->Put({}, "watched", "1");
    db_->Put({}, "read", "1");
    {
        auto txn = db_->BeginTransaction();
        (void)txn->Get({}, "read");
        txn->Put("out", "x");
        db_->Put({}, "read", "2");
        EXPECT_NO_THROW(txn->Commit());
    }
    {
        auto txn = db_->BeginTransaction();
        (void)txn->GetForUpdate({}, "watched");
        txn->Put("out", "y");
        db_->Put({}, "watched", "2");
        EXPECT_THROW(txn->Commit(), TransactionConflict);
        EXPECT_EQ(Get("out"), "x");
    }
}

TEST_F(TransactionTest, DeletesAndRangeDeletesByOthersConflict) {
    db_->Put({}, "a", "1");
    db_->Put({}, "m", "1");
    {
        auto txn = db_->BeginTransaction();
        (void)txn->GetForUpdate({}, "a");
        txn->Put("z", "1");
        db_->Delete({}, "a");
        EXPECT_THROW(txn->Commit(), TransactionConflict);
    }
    {
        auto txn = db_->BeginTransaction();
        (void)txn->GetForUpdate({}, "m");
        txn->Put("z", "1");
        db_->DeleteRange({}, "k", "n");
        EXPECT_THROW(txn->Commit(), TransactionConflict);
    }
    {
        // A range delete that misses the key doesn't conflict.
        auto txn = db_->BeginTransaction();
        (void)txn->GetForUpdate({}, "m");
        txn->Put("z", "2");
        db_->DeleteRange({}, "n", "p");
        EXPECT_NO_THROW(txn->Commit());
    }
}

// The conflicting write may be flushed and compacted down before the
// commit: the transaction's snapshot keeps it (and the tombstones) around.
TEST_F(TransactionTest, ConflictFoundInTablesAfterFlushAndCompaction) {
    for (int i = 0; i < 100; ++i) db_->Put({}, "k" + std::to_string(i), "v");
    db_->Flush();
    auto put_txn = db_->BeginTransaction();
    auto del_txn = db_->BeginTransaction();
    put_txn->Put("k5", "txn");
    del_txn->Put("k6", "txn");
    db_->Put({}, "k5", "outside");
    db_->Delete({}, "k6");
    for (int i = 0; i < 2000; ++i) db_->Put({}, "filler" + std::to_string(i), std::string(100, 'f'));
    db_->CompactRange(std::nullopt, std::nullopt);
    ASSERT_EQ(db_->NumFilesAtLevel(0), 0u);
    EXPECT_THROW(put_txn->Commit(), TransactionConflict);
    EXPECT_THROW(del_txn->Commit(), TransactionConflict);
    EXPECT_EQ(Get("k5"), "outside");
    EXPECT_EQ(Get("k6"), std::nullopt);
}

TEST_F(TransactionTest, IteratorShowsUncommittedWritesInBothDirections) {
    for (const char* k : {"a", "c", "e", "g"}) db_->Put({}, k, std::string("db-") + k);
    auto txn = db_->BeginTransaction();
    txn->Put("b", "txn-b");     // new key between base keys
    txn->Delete("c");           // hides a base key
    txn->Put("e", "txn-e");     // overrides
    txn->Merge("g", "m");       // merges onto the base value
    txn->Merge("h", "only");    // merge with nothing below
    txn->Delete("zz");          // deleting a key that doesn't exist
    const std::vector<std::pair<std::string, std::string>> expected = {
            {"a", "db-a"}, {"b", "txn-b"}, {"e", "txn-e"}, {"g", "db-g,m"}, {"h", "only"}};
    auto it = txn->NewIterator({});
    EXPECT_EQ(Scan(*it), expected);
    auto reversed = expected;
    std::reverse(reversed.begin(), reversed.end());
    EXPECT_EQ(ScanBackward(*it), reversed);

    // Seeks and direction changes.
    it->Seek("c");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "e");
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "b");
    it->Next();
    EXPECT_EQ(it->key(), "e");
    it->SeekForPrev("d");
    EXPECT_EQ(it->key(), "b");
    it->SeekForPrev("0");
    EXPECT_FALSE(it->Valid());

    // Bounds apply to the uncommitted writes too.
    ReadOptions bounded;
    bounded.lower_bound = "b";
    bounded.upper_bound = "h";
    auto bit = txn->NewIterator(bounded);
    EXPECT_EQ(Scan(*bit), (std::vector<std::pair<std::string, std::string>>{
                                  {"b", "txn-b"}, {"e", "txn-e"}, {"g", "db-g,m"}}));

    // Same result as the database after the commit.
    txn->Commit();
    auto dbit = db_->NewIterator({});
    std::vector<std::pair<std::string, std::string>> committed;
    for (dbit->SeekToFirst(); dbit->Valid(); dbit->Next()) committed.emplace_back(dbit->key(), dbit->value());
    EXPECT_EQ(committed, expected);
}

TEST_F(TransactionTest, PrefixModeIsRejected) {
    auto txn = db_->BeginTransaction();
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    EXPECT_THROW((void)txn->NewIterator(ro), std::invalid_argument);
}

// Random transactions against a model: the iterator (both directions, with
// random seeks) and Get must agree with "the model after the batch", and
// the committed DB must equal that model.
TEST_F(TransactionTest, RandomizedIteratorMatchesModel) {
    std::mt19937 rng(7);
    std::map<std::string, std::string> model;
    auto key = [&] { return "k" + std::to_string(rng() % 40); };
    for (int round = 0; round < 40; ++round) {
        auto txn = db_->BeginTransaction();
        std::map<std::string, std::string> after = model;
        const int ops = 1 + static_cast<int>(rng() % 30);
        for (int i = 0; i < ops; ++i) {
            const std::string k = key();
            switch (rng() % 3) {
                case 0: {
                    const std::string v = "v" + std::to_string(round) + "." + std::to_string(i);
                    txn->Put(k, v);
                    after[k] = v;
                    break;
                }
                case 1:
                    txn->Delete(k);
                    after.erase(k);
                    break;
                default: {
                    const std::string op = "m" + std::to_string(i);
                    txn->Merge(k, op);
                    auto it = after.find(k);
                    after[k] = it == after.end() ? op : it->second + "," + op;
                    break;
                }
            }
        }
        auto it = txn->NewIterator({});
        std::vector<std::pair<std::string, std::string>> want(after.begin(), after.end());
        ASSERT_EQ(Scan(*it), want) << "round " << round;
        std::vector<std::pair<std::string, std::string>> want_rev(want.rbegin(), want.rend());
        ASSERT_EQ(ScanBackward(*it), want_rev) << "round " << round;
        for (int s = 0; s < 20; ++s) {
            const std::string target = key();
            it->Seek(target);
            auto m = after.lower_bound(target);
            ASSERT_EQ(it->Valid(), m != after.end());
            if (m != after.end()) {
                ASSERT_EQ(it->key(), m->first);
            }
            if (it->Valid()) {
                it->Prev();
                ASSERT_EQ(it->Valid(), m != after.begin());
                if (m != after.begin()) {
                    ASSERT_EQ(it->key(), std::prev(m)->first);
                }
            }
        }
        for (int k = 0; k < 40; ++k) {
            const std::string name = "k" + std::to_string(k);
            auto m = after.find(name);
            ASSERT_EQ(txn->Get({}, name), m == after.end() ? std::nullopt : std::optional<std::string>(m->second));
        }
        if (rng() % 4 == 0) {
            txn->Rollback();
        } else {
            txn->Commit();
            model = after;
        }
        if (round % 10 == 9) db_->Flush();
    }
    auto it = db_->NewIterator({});
    std::vector<std::pair<std::string, std::string>> got;
    for (it->SeekToFirst(); it->Valid(); it->Next()) got.emplace_back(it->key(), it->value());
    const std::vector<std::pair<std::string, std::string>> want(model.begin(), model.end());
    EXPECT_EQ(got, want);
}

// Bank transfers between a few accounts from many threads: conflicts are
// retried, and the total never changes (no lost update, no partial commit).
TEST_F(TransactionTest, ConcurrentTransfersKeepTheTotal) {
    constexpr int kAccounts = 5;
    constexpr int kThreads = 6;
    constexpr int kTransfers = 300;
    for (int a = 0; a < kAccounts; ++a) db_->Put({}, "acct" + std::to_string(a), "1000");
    std::atomic<int> conflicts{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            auto txn = db_->BeginTransaction();
            for (int n = 0; n < kTransfers; ++n) {
                const std::string from = "acct" + std::to_string(rng() % kAccounts);
                const std::string to = "acct" + std::to_string(rng() % kAccounts);
                if (from == to) continue;
                for (;;) {
                    const int a = std::stoi(*txn->GetForUpdate({}, from));
                    const int b = std::stoi(*txn->GetForUpdate({}, to));
                    txn->Put(from, std::to_string(a - 1));
                    txn->Put(to, std::to_string(b + 1));
                    try {
                        txn->Commit();
                        break;
                    } catch (const TransactionConflict&) {
                        ++conflicts;
                    }
                }
            }
        });
    }
    // Background flushes and compactions run meanwhile.
    std::thread flusher([&] {
        for (int i = 0; i < 20; ++i) {
            db_->Flush();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    });
    for (auto& th : threads) th.join();
    flusher.join();
    int total = 0;
    for (int a = 0; a < kAccounts; ++a) total += std::stoi(*Get("acct" + std::to_string(a)));
    EXPECT_EQ(total, kAccounts * 1000);
    EXPECT_EQ(db_->NumLiveSnapshots(), static_cast<size_t>(0));
    RecordProperty("conflicts", conflicts.load());
}

TEST(WriteBatchWithIndexTest, IndexKeepsTheNetEffectPerKey) {
    WriteBatchWithIndex b;
    b.Put("k", "1");
    b.Merge("k", "a");
    b.Delete("k");
    b.Merge("k", "b");
    b.Merge("j", "c");
    EXPECT_EQ(b.Count(), 5u);
    const auto* k = b.Find("k");
    ASSERT_NE(k, nullptr);
    EXPECT_EQ(k->kind, WriteBatchWithIndex::Entry::Kind::kDelete);
    EXPECT_EQ(k->operands, std::vector<std::string>{"b"});
    const auto* j = b.Find("j");
    ASSERT_NE(j, nullptr);
    EXPECT_EQ(j->kind, WriteBatchWithIndex::Entry::Kind::kMergeOnly);
    EXPECT_EQ(b.Find("x"), nullptr);
    StringAppendOperator op;
    EXPECT_EQ(WriteBatchWithIndex::Resolve(*k, std::string("ignored"), &op, "k"), "b");
    EXPECT_EQ(WriteBatchWithIndex::Resolve(*j, std::string("base"), &op, "j"), "base,c");
    EXPECT_EQ(WriteBatchWithIndex::Resolve(*j, std::nullopt, &op, "j"), "c");
    EXPECT_THROW((void)WriteBatchWithIndex::Resolve(*j, std::nullopt, nullptr, "j"), MergeError);
}
