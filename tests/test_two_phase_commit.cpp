// Two-phase commit (TransactionDB Prepare / Commit / Rollback): prepared
// writes stay invisible and locked, survive reopens, crashes (a copy of the
// directory taken while the database is open), WAL switches and flushes,
// and are resolved exactly once.

#include <gtest/gtest.h>
#include "engine/transaction_db.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_writer.hpp"
#include "support/temp_dir.hpp"

#include <chrono>
#include <fstream>
#include <functional>
#include <filesystem>
#include <random>
#include <thread>
#include <atomic>
#include <string>
#include <vector>

using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 32 * 1024;
    o.table_options.sync = false;
    o.merge_operator = std::make_shared<UInt64AddOperator>();
    return o;
}

TransactionDBOptions FastTimeouts() {
    TransactionDBOptions t;
    t.default_lock_timeout = 50ms;
    return t;
}

WriteOptions Synced() {
    WriteOptions w;
    w.sync = true;
    return w;
}

size_t CountWals(const fs::path& dir) {
    size_t n = 0;
    for (const auto& e : fs::directory_iterator(dir)) n += e.path().extension() == ".log" ? 1 : 0;
    return n;
}

// What a crash leaves: the files as they are right now.
void CopyDir(const fs::path& from, const fs::path& to) {
    fs::create_directories(to);
    for (const auto& e : fs::directory_iterator(from)) {
        if (e.path().filename() == "LOCK") continue;
        fs::copy_file(e.path(), to / e.path().filename());
    }
}

bool KeyIsLocked(TransactionDB& tdb, std::string_view key) {
    auto other = tdb.BeginTransaction();
    try {
        (void)other->GetForUpdate({}, key);
        return false;
    } catch (const TransactionLockTimeout&) {
        return true;
    }
}

}  // namespace

TEST(TwoPhaseWalTest, NamedRecordsRoundTrip) {
    ScopedTempDir tmp;
    const fs::path path = tmp.path() / "000001.log";
    WriteBatch b;
    b.Put("k1", "v1");
    b.Delete("k2");
    {
        WalWriter w(path);
        w.AddNamedBatch(wal::kPrepareRecordType, 0, "xid", b);
        w.AddRecord(7, ValueType::kTypeValue, "plain", "p");
        w.AddNamedBatch(wal::kCommitRecordType, 8, "xid", b);
        w.AddNamedBatch(wal::kPrepareRecordType, 0, "empty", WriteBatch{});
        w.AddNamedBatch(wal::kRollbackRecordType, 0, "empty", WriteBatch{});
    }
    std::vector<WalRecord> data;
    std::vector<WalRecord> markers;
    const std::function<void(const WalRecord&)> on_marker = [&](const WalRecord& r) { markers.push_back(r); };
    const WalRecoveryResult result =
            RecoverWal(path, [&](const WalRecord& r) { data.push_back(r); }, {}, &on_marker);
    EXPECT_EQ(result.stop_status, WalReadStatus::kEof);
    ASSERT_EQ(data.size(), 3u);  // the plain record and the commit's two writes, never the prepare's
    EXPECT_EQ(data[0].key, "plain");
    EXPECT_EQ(data[1].key, "k1");
    EXPECT_EQ(data[1].sequence, 8u);
    EXPECT_EQ(data[2].type, ValueType::kTypeDeletion);
    EXPECT_EQ(data[2].sequence, 9u);
    EXPECT_EQ(result.max_sequence, 9u);
    ASSERT_EQ(markers.size(), 4u);
    EXPECT_EQ(markers[0].kind, WalRecordKind::kPrepare);
    EXPECT_EQ(markers[0].name, "xid");
    EXPECT_EQ(markers[0].count, 2u);
    EXPECT_EQ(WriteBatch::FromRep(markers[0].value).Rep(), b.Rep());
    EXPECT_EQ(markers[1].kind, WalRecordKind::kCommit);
    EXPECT_EQ(markers[2].kind, WalRecordKind::kPrepare);
    EXPECT_EQ(markers[2].count, 0u);
    EXPECT_EQ(markers[3].kind, WalRecordKind::kRollback);

    // Without a marker callback (older callers) only the data comes through.
    size_t n = 0;
    (void)RecoverWal(path, [&](const WalRecord&) { ++n; });
    EXPECT_EQ(n, 3u);

    // A flipped byte inside a named record is corruption, as for any record.
    {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(20);
        f.put('\x55');
    }
    EXPECT_THROW((void)RecoverWal(path, [](const WalRecord&) {}), WalCorruptionError);
}

TEST(TwoPhaseCommitTest, PreparedWritesAreInvisibleAndLockedUntilCommit) {
    ScopedTempDir tmp;
    auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), tmp.path() / "db");
    tdb->GetBaseDB()->Put({}, "a", "old");
    auto txn = tdb->BeginTransaction(Synced());
    EXPECT_THROW(txn->Prepare(), std::logic_error);  // no name yet
    txn->SetName("xid-1");
    txn->Put("a", "new");
    txn->Put("b", "1");
    txn->Prepare();
    EXPECT_TRUE(txn->IsPrepared());
    EXPECT_EQ(tdb->GetBaseDB()->NumPreparedTransactions(), 1u);
    EXPECT_EQ(tdb->Get({}, "a"), "old");
    EXPECT_EQ(tdb->Get({}, "b"), std::nullopt);
    EXPECT_EQ(txn->Get({}, "a"), "new");  // its own writes, as before
    EXPECT_TRUE(KeyIsLocked(*tdb, "a"));
    EXPECT_TRUE(KeyIsLocked(*tdb, "b"));
    EXPECT_THROW(txn->Put("c", "x"), std::logic_error);
    EXPECT_THROW(txn->Delete("a"), std::logic_error);
    EXPECT_THROW(txn->SetSavePoint(), std::logic_error);
    EXPECT_THROW(txn->Prepare(), std::logic_error);

    // The name is taken while the transaction lives.
    auto other = tdb->BeginTransaction();
    EXPECT_THROW(other->SetName("xid-1"), std::invalid_argument);

    txn->Commit();
    EXPECT_FALSE(txn->IsPrepared());
    EXPECT_EQ(tdb->Get({}, "a"), "new");
    EXPECT_EQ(tdb->Get({}, "b"), "1");
    EXPECT_FALSE(KeyIsLocked(*tdb, "a"));
    EXPECT_EQ(tdb->GetBaseDB()->NumPreparedTransactions(), 0u);
    other->SetName("xid-1");  // free again

    // Rollback of a prepared transaction.
    auto rb = tdb->BeginTransaction();
    rb->SetName("xid-2");
    rb->Put("a", "never");
    rb->Merge("counter", std::string("\x05\0\0\0\0\0\0\0", 8));
    rb->Prepare();
    rb->Rollback();
    EXPECT_EQ(tdb->Get({}, "a"), "new");
    EXPECT_EQ(tdb->Get({}, "counter"), std::nullopt);
    EXPECT_FALSE(KeyIsLocked(*tdb, "a"));

    // An empty transaction can be prepared and committed too.
    auto empty = tdb->BeginTransaction();
    empty->SetName("xid-3");
    empty->Prepare();
    empty->Commit();
    EXPECT_EQ(tdb->GetBaseDB()->NumPreparedTransactions(), 0u);

    // The WAL is required.
    WriteOptions no_wal;
    no_wal.disable_wal = true;
    auto unlogged = tdb->BeginTransaction(no_wal);
    unlogged->SetName("xid-4");
    unlogged->Put("z", "z");
    EXPECT_THROW(unlogged->Prepare(), std::invalid_argument);
    EXPECT_FALSE(unlogged->IsPrepared());
}

TEST(TwoPhaseCommitTest, PreparedTransactionsSurviveReopenWithTheirLocks) {
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    {
        auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), dir);
        tdb->Put({}, "gone", "here");
        auto a = tdb->BeginTransaction(Synced());
        a->SetName("A");
        a->Put("ka", "va");
        a->Prepare();
        auto b = tdb->BeginTransaction(Synced());
        b->SetName("B");
        b->Put("kb", "vb");
        b->Delete("gone");
        b->Prepare();
        auto c = tdb->BeginTransaction();
        c->SetName("C");
        c->Put("kc", "vc");
        c->Prepare();
        c->Commit();  // resolved: not recovered
        EXPECT_THROW(tdb->Put({}, "gone", "again"), TransactionLockTimeout);  // B holds it
        // Destroying prepared objects leaves them prepared (dormant).
        a.reset();
        b.reset();
        EXPECT_EQ(tdb->GetPreparedTransactionNames(), (std::vector<std::string>{"A", "B"}));
    }
    {
        auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), dir);
        EXPECT_EQ(tdb->GetPreparedTransactionNames(), (std::vector<std::string>{"A", "B"}));
        EXPECT_EQ(tdb->Get({}, "ka"), std::nullopt);
        EXPECT_EQ(tdb->Get({}, "kb"), std::nullopt);
        EXPECT_EQ(tdb->Get({}, "kc"), "vc");
        EXPECT_EQ(tdb->Get({}, "gone"), "here");
        EXPECT_TRUE(KeyIsLocked(*tdb, "ka"));
        EXPECT_TRUE(KeyIsLocked(*tdb, "gone"));
        EXPECT_FALSE(KeyIsLocked(*tdb, "kc"));
        auto clash = tdb->BeginTransaction();
        EXPECT_THROW(clash->SetName("A"), std::invalid_argument);  // still taken
        EXPECT_THROW((void)tdb->ResumePreparedTransaction("C"), std::invalid_argument);

        auto a = tdb->ResumePreparedTransaction("A");
        EXPECT_TRUE(a->IsPrepared());
        EXPECT_EQ(a->GetName(), "A");
        EXPECT_EQ(a->Get({}, "ka"), "va");
        EXPECT_EQ(tdb->GetPreparedTransactionNames(), (std::vector<std::string>{"B"}));
        a->Commit();
        EXPECT_EQ(tdb->Get({}, "ka"), "va");
        EXPECT_FALSE(KeyIsLocked(*tdb, "ka"));
        // B stays prepared across another reopen.
    }
    {
        auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), dir);
        EXPECT_EQ(tdb->GetPreparedTransactionNames(), (std::vector<std::string>{"B"}));
        EXPECT_EQ(tdb->Get({}, "ka"), "va");
        auto b = tdb->ResumePreparedTransaction("B");
        b->Rollback();
        EXPECT_EQ(tdb->Get({}, "kb"), std::nullopt);
        EXPECT_EQ(tdb->Get({}, "gone"), "here");
    }
    {
        auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), dir);
        EXPECT_TRUE(tdb->GetPreparedTransactionNames().empty());
        EXPECT_EQ(tdb->Get({}, "ka"), "va");
        EXPECT_EQ(tdb->Get({}, "kb"), std::nullopt);
        EXPECT_EQ(tdb->Get({}, "kc"), "vc");
    }
}

// The prepare record's WAL goes away once flushes move past it: every new
// WAL starts with the prepares still pending, so nothing is lost.
TEST(TwoPhaseCommitTest, PreparesOutliveTheirWalThroughFlushesAndCrashes) {
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    auto tdb = TransactionDB::Open(SmallOptions(), FastTimeouts(), dir);
    auto txn = tdb->BeginTransaction(Synced());
    txn->SetName("long-running");
    txn->Put("held", "value");
    txn->Prepare();
    const std::string big(200, 'x');
    for (int i = 0; i < 3000; ++i) tdb->Put({}, "k" + std::to_string(i), big);  // ~600 KB: many WALs
    tdb->GetBaseDB()->Flush();
    tdb->GetBaseDB()->WaitForBackgroundWork();
    EXPECT_LE(CountWals(dir), 2u);
    EXPECT_EQ(tdb->Get({}, "held"), std::nullopt);

    // A crash now: the copy has only the WALs left, not the first one.
    CopyDir(dir, tmp.path() / "crash1");
    {
        auto crashed = TransactionDB::Open(SmallOptions(), FastTimeouts(), tmp.path() / "crash1");
        EXPECT_EQ(crashed->GetPreparedTransactionNames(), (std::vector<std::string>{"long-running"}));
        EXPECT_EQ(crashed->Get({}, "k2999"), big);
        crashed->ResumePreparedTransaction("long-running")->Commit();
        EXPECT_EQ(crashed->Get({}, "held"), "value");
    }

    // Name reuse: committed, then prepared again with other writes.
    txn->Commit();
    auto again = tdb->BeginTransaction(Synced());
    again->SetName("long-running");
    again->Put("held", "second");
    again->Prepare();
    CopyDir(dir, tmp.path() / "crash2");
    {
        auto crashed = TransactionDB::Open(SmallOptions(), FastTimeouts(), tmp.path() / "crash2");
        EXPECT_EQ(crashed->GetPreparedTransactionNames(), (std::vector<std::string>{"long-running"}));
        EXPECT_EQ(crashed->Get({}, "held"), "value");  // the first commit
        auto resumed = crashed->ResumePreparedTransaction("long-running");
        EXPECT_EQ(resumed->Get({}, "held"), "second");
        resumed->Commit();
        EXPECT_EQ(crashed->Get({}, "held"), "second");
    }
    again->Rollback();
    EXPECT_EQ(tdb->Get({}, "held"), "value");
}

TEST(TwoPhaseCommitTest, ColumnFamiliesAndReadOnlyInstances) {
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    Options o = SmallOptions();
    o.create_missing_column_families = true;
    const std::vector<ColumnFamilyDescriptor> cfs{{std::string(kDefaultColumnFamilyName), o.DefaultColumnFamilyOptions()},
                                                  {"other", o.DefaultColumnFamilyOptions()}};
    {
        auto tdb = TransactionDB::Open(o, FastTimeouts(), dir, cfs);
        ColumnFamilyHandle* other = tdb->GetBaseDB()->GetColumnFamily("other");
        auto txn = tdb->BeginTransaction(Synced());
        txn->SetName("cf");
        txn->Put(other, "k", "in-other");
        txn->Put("k", "in-default");
        txn->Prepare();
        // Read-only and secondary instances never see prepared writes.
        auto ro = DB::OpenForReadOnly(o, dir, cfs);
        EXPECT_EQ(ro->Get({}, "k"), std::nullopt);
        EXPECT_TRUE(ro->TakeRecoveredTransactions().empty());
    }
    auto tdb = TransactionDB::Open(o, FastTimeouts(), dir, cfs);
    ColumnFamilyHandle* other = tdb->GetBaseDB()->GetColumnFamily("other");
    tdb->ResumePreparedTransaction("cf")->Commit();
    EXPECT_EQ(tdb->GetBaseDB()->Get({}, other, "k"), "in-other");
    EXPECT_EQ(tdb->Get({}, "k"), "in-default");
}

// Threads move money between accounts with prepared transactions, half of
// them rolled back, while the memtable fills and flushes. The total never
// changes: after the run, and in a crash image taken mid-run once its
// prepared transfers are resolved either way.
TEST(TwoPhaseCommitTest, ConcurrentPreparedTransfersKeepTheTotal) {
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    Options o = SmallOptions();
    o.write_buffer_size = 16 * 1024;
    TransactionDBOptions t;
    t.default_lock_timeout = 2000ms;
    auto tdb = TransactionDB::Open(o, t, dir);
    constexpr int kAccounts = 20;
    constexpr int kStart = 1000;
    auto account = [](int i) { return "acct" + std::to_string(i); };
    for (int i = 0; i < kAccounts; ++i) tdb->Put({}, account(i), std::to_string(kStart));

    std::atomic<int> next_name{0};
    std::atomic<bool> stop{false};
    std::vector<std::thread> threads;
    for (int th = 0; th < 4; ++th) {
        threads.emplace_back([&, th] {
            std::mt19937 rng(static_cast<unsigned>(th));
            while (!stop) {
                const int from = static_cast<int>(rng() % kAccounts);
                const int to = (from + 1 + static_cast<int>(rng() % (kAccounts - 1))) % kAccounts;
                auto txn = tdb->BeginTransaction(Synced());
                try {
                    // Lock in a fixed order: no deadlocks.
                    const int lo = std::min(from, to);
                    const int hi = std::max(from, to);
                    const int vlo = std::stoi(*txn->GetForUpdate({}, account(lo)));
                    const int vhi = std::stoi(*txn->GetForUpdate({}, account(hi)));
                    const int amount = static_cast<int>(rng() % 10);
                    const int dlo = lo == from ? -amount : amount;
                    txn->Put(account(lo), std::to_string(vlo + dlo));
                    txn->Put(account(hi), std::to_string(vhi - dlo));
                    txn->Put("pad" + std::to_string(rng() % 500), std::string(100, 'p'));  // fill memtables
                    txn->SetName("xfer-" + std::to_string(next_name++));
                    txn->Prepare();
                    if (rng() % 2) {
                        txn->Commit();
                    } else {
                        txn->Rollback();
                    }
                } catch (const TransactionLockTimeout&) {
                    txn->Rollback();
                }
            }
        });
    }
    // Wait for progress, not for a fixed time: every transfer syncs the WAL
    // twice, which takes milliseconds on some disks (Windows CI).
    auto wait_for = [&](int transfers) {
        const auto deadline = std::chrono::steady_clock::now() + 120s;
        while (next_name.load() < transfers && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
    };
    wait_for(30);
    // A consistent image mid-run, as a crash would leave it: the live WALs
    // as they are, some transfers prepared.
    (void)tdb->GetBaseDB()->CreateCheckpoint(tmp.path() / "crash");
    wait_for(60);
    stop = true;
    for (auto& th : threads) th.join();

    auto total = [&](TransactionDB& db) {
        int sum = 0;
        for (int i = 0; i < kAccounts; ++i) sum += std::stoi(*db.Get({}, account(i)));
        return sum;
    };
    EXPECT_EQ(total(*tdb), kAccounts * kStart);
    EXPECT_EQ(tdb->GetBaseDB()->NumPreparedTransactions(), 0u);
    EXPECT_GT(next_name.load(), 50);

    auto crashed = TransactionDB::Open(o, t, tmp.path() / "crash");
    EXPECT_EQ(total(*crashed), kAccounts * kStart);  // prepared transfers aren't applied
    bool commit = true;
    for (const std::string& name : crashed->GetPreparedTransactionNames()) {
        auto txn = crashed->ResumePreparedTransaction(name);
        if (commit) {
            txn->Commit();
        } else {
            txn->Rollback();
        }
        commit = !commit;
    }
    EXPECT_EQ(total(*crashed), kAccounts * kStart);
}
