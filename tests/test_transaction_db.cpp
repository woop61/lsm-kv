// Pessimistic transactions: locking, timeouts, deadlock detection (two-
// and three-way, and no false positives), snapshots, savepoints, column
// families, and contended counters and transfers that must not lose an
// update.

#include <gtest/gtest.h>
#include "engine/transaction_db.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <random>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

namespace {

class TransactionDBTest : public ::testing::Test {
protected:
    void SetUp() override {
        Options o;
        o.write_buffer_size = 64 * 1024;
        o.table_options.sync = false;
        o.merge_operator = std::make_shared<UInt64AddOperator>();
        TransactionDBOptions t;
        t.default_lock_timeout = 300ms;
        tdb_ = TransactionDB::Open(o, t, tmp_.path() / "db");
    }
    DB& db() { return *tdb_->GetBaseDB(); }

    ScopedTempDir tmp_;
    std::unique_ptr<TransactionDB> tdb_;
};

TransactionOptions Timeout(std::chrono::milliseconds t) {
    TransactionOptions o;
    o.lock_timeout = t;
    return o;
}

}  // namespace

TEST_F(TransactionDBTest, CommitWritesAndReleasesLocks) {
    db().Put({}, "a", "old");
    auto txn = tdb_->BeginTransaction();
    EXPECT_EQ(txn->GetForUpdate({}, "a"), "old");
    txn->Put("a", "new");
    txn->Put("b", "1");
    txn->Delete("c");
    EXPECT_EQ(txn->Get({}, "a"), "new");        // own writes
    EXPECT_EQ(db().Get({}, "a"), "old");        // not yet visible
    EXPECT_EQ(txn->NumLocks(), 3u);
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 3u);
    size_t n = 0;
    auto it = txn->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, 2u);
    txn->Commit();
    EXPECT_EQ(db().Get({}, "a"), "new");
    EXPECT_EQ(db().Get({}, "b"), "1");
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 0u);
    EXPECT_EQ(txn->NumWrites(), 0u);  // reusable
    txn->Put("a", "again");
    txn->Rollback();
    EXPECT_EQ(db().Get({}, "a"), "new");
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 0u);
    {
        auto dropped = tdb_->BeginTransaction();
        dropped->Put("x", "y");
        EXPECT_EQ(tdb_->lock_manager().NumLocks(), 1u);
    }  // destroyed: rolled back
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 0u);
    EXPECT_EQ(db().Get({}, "x"), std::nullopt);
}

TEST_F(TransactionDBTest, LockTimeoutAndNoWait) {
    auto holder = tdb_->BeginTransaction();
    holder->Put("k", "1");
    auto other = tdb_->BeginTransaction({}, Timeout(50ms));
    const auto start = std::chrono::steady_clock::now();
    EXPECT_THROW(other->Put("k", "2"), TransactionLockTimeout);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 50ms);
    auto nowait = tdb_->BeginTransaction({}, Timeout(0ms));
    EXPECT_THROW((void)nowait->GetForUpdate({}, "k"), TransactionLockTimeout);
    EXPECT_NO_THROW((void)nowait->Get({}, "k"));  // plain reads don't lock
    other->Put("free", "x");                        // still usable after a timeout
    other->Commit();
    EXPECT_THROW(tdb_->Put({}, "k", "3"), TransactionLockTimeout);  // one-op writes lock too
    holder->Commit();
    tdb_->Put({}, "k", "3");
    EXPECT_EQ(db().Get({}, "k"), "3");
}

TEST_F(TransactionDBTest, WaiterGetsTheLockAndSeesTheCommittedValue) {
    db().Put({}, "n", "1");
    auto holder = tdb_->BeginTransaction();
    holder->Put("n", "2");
    auto waiter = std::async(std::launch::async, [&] {
        auto txn = tdb_->BeginTransaction();
        auto v = txn->GetForUpdate({}, "n");  // blocks until holder commits
        txn->Put("n", *v + "+");
        txn->Commit();
        return *v;
    });
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(waiter.wait_for(0ms), std::future_status::timeout);
    holder->Commit();
    EXPECT_EQ(waiter.get(), "2");
    EXPECT_EQ(db().Get({}, "n"), "2+");
}

TEST_F(TransactionDBTest, TwoWayDeadlockIsDetectedAtOnce) {
    auto t1 = tdb_->BeginTransaction({}, Timeout(10s));
    auto t2 = tdb_->BeginTransaction({}, Timeout(10s));
    t1->Put("a", "1");
    t2->Put("b", "2");
    auto first = std::async(std::launch::async, [&] { t1->Put("b", "1"); });  // waits for t2
    std::this_thread::sleep_for(50ms);
    const auto start = std::chrono::steady_clock::now();
    EXPECT_THROW(t2->Put("a", "2"), TransactionDeadlock);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);  // not a timeout
    t2->Rollback();
    first.get();  // t1 now has b
    t1->Commit();
    EXPECT_EQ(db().Get({}, "a"), "1");
    EXPECT_EQ(db().Get({}, "b"), "1");
}

TEST_F(TransactionDBTest, ThreeWayDeadlock) {
    auto t1 = tdb_->BeginTransaction({}, Timeout(10s));
    auto t2 = tdb_->BeginTransaction({}, Timeout(10s));
    auto t3 = tdb_->BeginTransaction({}, Timeout(10s));
    t1->Put("a", "1");
    t2->Put("b", "2");
    t3->Put("c", "3");
    auto w1 = std::async(std::launch::async, [&] { t1->Put("b", "1"); });  // t1 -> t2
    auto w2 = std::async(std::launch::async, [&] { t2->Put("c", "2"); });  // t2 -> t3
    std::this_thread::sleep_for(100ms);
    EXPECT_THROW(t3->Put("a", "3"), TransactionDeadlock);                 // t3 -> t1 closes it
    t3->Rollback();
    w2.get();
    t2->Commit();
    w1.get();
    t1->Commit();
    EXPECT_EQ(db().Get({}, "c"), "2");
    EXPECT_EQ(db().Get({}, "b"), "1");
}

TEST_F(TransactionDBTest, ReleasedLockLeavesNoStaleWaitEdge) {
    // t2 waits for t1's key; t1 commits (releasing it) and right away wants
    // a key t2 holds. t2's old edge to t1 must not make that look like a
    // cycle.
    for (int round = 0; round < 50; ++round) {
        auto t1 = tdb_->BeginTransaction({}, Timeout(10s));
        auto t2 = tdb_->BeginTransaction({}, Timeout(10s));
        t1->Put("x", "1");
        t2->Put("y", "2");
        auto w = std::async(std::launch::async, [&] {
            t2->Put("x", "2");  // waits for t1
            std::this_thread::sleep_for(1ms);
            t2->Commit();
        });
        std::this_thread::sleep_for(2ms);
        t1->Commit();
        EXPECT_NO_THROW(t1->Put("y", "1")) << round;  // waits for t2, which isn't waiting any more
        w.get();
        t1->Commit();
    }
}

TEST_F(TransactionDBTest, SnapshotRefusesKeysWrittenAfterIt) {
    TransactionOptions o;
    o.set_snapshot = true;
    auto txn = tdb_->BeginTransaction({}, o);
    db().Put({}, "k", "outside");
    EXPECT_EQ(txn->Get({}, "k"), std::nullopt);  // reads at the snapshot
    EXPECT_THROW((void)txn->GetForUpdate({}, "k"), TransactionConflict);
    EXPECT_THROW(txn->Put("k", "mine"), TransactionConflict);
    txn->Put("other", "fine");
    txn->Commit();
    EXPECT_EQ(db().Get({}, "k"), "outside");
    EXPECT_EQ(db().Get({}, "other"), "fine");
    // After a commit the transaction takes a fresh snapshot.
    txn->Put("k", "now-ok");
    txn->Commit();
    EXPECT_EQ(db().Get({}, "k"), "now-ok");
}

TEST_F(TransactionDBTest, SavePoints) {
    auto txn = tdb_->BeginTransaction();
    txn->Put("a", "1");
    txn->SetSavePoint();
    txn->Put("b", "2");
    txn->Put("a", "changed");
    txn->SetSavePoint();
    txn->Delete("c");
    txn->RollbackToSavePoint();
    EXPECT_EQ(txn->NumWrites(), 3u);
    txn->RollbackToSavePoint();
    EXPECT_EQ(txn->Get({}, "a"), "1");
    EXPECT_EQ(txn->Get({}, "b"), std::nullopt);
    EXPECT_THROW(txn->RollbackToSavePoint(), std::logic_error);
    EXPECT_EQ(txn->NumLocks(), 3u);  // locks stay until commit
    txn->Commit();
    EXPECT_EQ(db().Get({}, "a"), "1");
    EXPECT_EQ(db().Get({}, "b"), std::nullopt);
}

TEST_F(TransactionDBTest, ColumnFamiliesMergeAndBatches) {
    ColumnFamilyHandle* cf = db().CreateColumnFamily("accounts", {});
    auto t1 = tdb_->BeginTransaction({}, Timeout(0ms));
    auto t2 = tdb_->BeginTransaction({}, Timeout(0ms));
    t1->Put(cf, "k", "cf");
    t2->Put("k", "default");  // same key, other column family: no conflict
    EXPECT_THROW(t2->Put(cf, "k", "x"), TransactionLockTimeout);
    t1->Merge("counter", UInt64AddOperator::Encode(5));
    t1->Commit();
    t2->Commit();
    EXPECT_EQ(db().Get({}, cf, "k"), "cf");
    EXPECT_EQ(db().Get({}, "k"), "default");

    WriteBatch batch;
    batch.Put("b1", "1");
    batch.Put(cf, "b2", "2");
    tdb_->Write({}, batch);
    EXPECT_EQ(db().Get({}, cf, "b2"), "2");
    auto holder = tdb_->BeginTransaction();
    holder->Put(cf, "b2", "locked");
    EXPECT_THROW(tdb_->Write({}, batch), TransactionLockTimeout);
    EXPECT_EQ(db().Get({}, "b1"), "1");  // nothing of the batch was written
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 1u);
    WriteBatch range;
    range.DeleteRange("a", "z");
    EXPECT_THROW(tdb_->Write({}, range), std::invalid_argument);
}

// Contended counters: every thread increments random counters with
// GetForUpdate + Put. No update may be lost.
TEST_F(TransactionDBTest, ContendedCountersLoseNothing) {
    constexpr int kThreads = 8;
    constexpr int kIncrements = 400;
    constexpr int kCounters = 4;
    std::vector<std::thread> threads;
    std::atomic<int> retries{0};
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            auto txn = tdb_->BeginTransaction();
            for (int i = 0; i < kIncrements; ++i) {
                const std::string key = "c" + std::to_string(rng() % kCounters);
                for (;;) {
                    try {
                        const auto v = txn->GetForUpdate({}, key);
                        txn->Put(key, std::to_string((v ? std::stoi(*v) : 0) + 1));
                        txn->Commit();
                        break;
                    } catch (const TransactionLockTimeout&) {
                        txn->Rollback();
                        ++retries;
                    }
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    int sum = 0;
    for (int c = 0; c < kCounters; ++c) sum += std::stoi(db().Get({}, "c" + std::to_string(c)).value_or("0"));
    EXPECT_EQ(sum, kThreads * kIncrements);
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 0u);
}

// Transfers between random accounts, locking them in whatever order they
// come up: deadlocks happen and are reported; the total never changes.
TEST_F(TransactionDBTest, TransfersInRandomLockOrderKeepTheTotal) {
    constexpr int kAccounts = 6;
    for (int a = 0; a < kAccounts; ++a) db().Put({}, "acct" + std::to_string(a), "1000");
    std::atomic<int> deadlocks{0};
    std::atomic<int> committed{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(100 + t));
            auto txn = tdb_->BeginTransaction({}, Timeout(5s));
            for (int i = 0; i < 300; ++i) {
                const int from = static_cast<int>(rng() % kAccounts);
                int to = static_cast<int>(rng() % kAccounts);
                if (to == from) to = (to + 1) % kAccounts;
                const int amount = static_cast<int>(rng() % 10);
                try {
                    const int f = std::stoi(*txn->GetForUpdate({}, "acct" + std::to_string(from)));
                    std::this_thread::yield();  // widen the window for deadlocks
                    const int g = std::stoi(*txn->GetForUpdate({}, "acct" + std::to_string(to)));
                    txn->Put("acct" + std::to_string(from), std::to_string(f - amount));
                    txn->Put("acct" + std::to_string(to), std::to_string(g + amount));
                    txn->Commit();
                    ++committed;
                } catch (const TransactionDeadlock&) {
                    ++deadlocks;
                    txn->Rollback();
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    int total = 0;
    for (int a = 0; a < kAccounts; ++a) total += std::stoi(*db().Get({}, "acct" + std::to_string(a)));
    EXPECT_EQ(total, kAccounts * 1000);
    EXPECT_GT(committed.load(), 0);
    EXPECT_EQ(tdb_->lock_manager().NumLocks(), 0u);
    RecordProperty("deadlocks", deadlocks.load());
}
