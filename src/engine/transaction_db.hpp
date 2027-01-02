#pragma once

// Pessimistic transactions: per-key locks, lock timeouts and deadlock
// detection.
//
//   auto tdb = TransactionDB::Open(options, TransactionDBOptions{}, "/var/lib/app/db");
//   auto txn = tdb->BeginTransaction();
//   auto balance = txn->GetForUpdate({}, "alice");     // locks "alice"
//   txn->Put("alice", Debit(balance));                  // already locked
//   txn->Put("bob", Credit(txn->GetForUpdate({}, "bob")));
//   txn->Commit();                                      // writes, then unlocks
//
// Every key a transaction writes, or reads with GetForUpdate, is locked
// (exclusively) until Commit or Rollback. Another transaction that wants
// the same key waits for it, up to TransactionOptions::lock_timeout, and
// then gets TransactionLockTimeout. If waiting would close a cycle (A waits
// for B, which waits for A), the transaction that would close it gets
// TransactionDeadlock at once instead. Either way the transaction itself
// stays usable: it keeps the locks it already has, so the caller usually
// rolls back and retries.
//
// Compared with optimistic transactions (engine/transaction.hpp), conflicts
// surface while the transaction runs, not at commit, and a commit never
// fails for a conflict: what a transaction locked, nobody else can change.
// That suits contended keys (counters, balances), where optimistic
// transactions would keep retrying.
//
// Reads: Get and GetForUpdate see the newest committed data plus the
// transaction's own writes (read committed), unless SetSnapshot() was
// called (or TransactionOptions::set_snapshot): then they read at that
// snapshot, and locking a key that someone else wrote after the snapshot
// throws TransactionConflict (repeatable read for locked keys, without
// lost updates).
//
// Writes through TransactionDB::Put/Delete/Merge/Write lock their keys like
// a one-operation transaction. Writes through GetBaseDB() bypass the locks;
// don't use it to write keys transactions use.
//
// Two-phase commit: a named transaction can Prepare() first. That logs its
// writes (synced if WriteOptions::sync) without applying them; it keeps its
// locks, readers don't see its writes, and Commit() or Rollback() finishes
// it. Once prepared, a transaction can't change its writes. An external
// coordinator (XA, a replicated log) prepares on every participant before
// committing anywhere:
//
//   auto txn = tdb->BeginTransaction();
//   txn->SetName("xid-42");
//   txn->Put("k", "v");
//   txn->Prepare();          // durable: survives a crash
//   ...                       // the coordinator decides
//   txn->Commit();            // or Rollback()
//
// After a crash, or if a prepared transaction object is destroyed without
// finishing it, the transaction stays prepared, with its locks:
// GetPreparedTransactionNames() lists them and ResumePreparedTransaction()
// hands one back to Commit or Rollback.
//
// User-defined timestamps (sstable::BytewiseComparatorWithU64Ts): keys are
// given and locked without timestamps. SetReadTimestamp() makes reads see
// the database as of that time, and locking a key that has a version with
// a later timestamp throws TransactionConflict. Every write is committed at
// the commit timestamp (SetCommitTimestamp, required before Commit, or
// before Prepare for two-phase commit); it must not be below any existing
// version's timestamp of a written key, nor below the read timestamp.
// TransactionDB::Put and friends take the timestamp as an argument.
//
// A PessimisticTransaction is used by one thread at a time and must not
// outlive its TransactionDB. Destroying it rolls it back, unless it is
// prepared.

#include "engine/db.hpp"
#include "engine/transaction.hpp"
#include "engine/write_batch_with_index.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

// A key stayed locked by another transaction for longer than lock_timeout.
class TransactionLockTimeout : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Waiting for the key would have closed a cycle of transactions waiting
// for each other.
class TransactionDeadlock : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct TransactionDBOptions {
    // Lock table stripes: keys hash to one, and each has its own mutex.
    size_t num_stripes = 16;
    // Default for TransactionOptions::lock_timeout, and the timeout of the
    // one-operation transactions TransactionDB::Put and friends run.
    std::chrono::milliseconds default_lock_timeout{1000};
};

struct TransactionOptions {
    // How long to wait for a key another transaction holds. 0 means don't
    // wait; negative means TransactionDBOptions::default_lock_timeout.
    std::chrono::milliseconds lock_timeout{-1};
    // Detect deadlocks while waiting (cheap: each waiter waits for one key).
    bool deadlock_detect = true;
    // SetSnapshot() at BeginTransaction.
    bool set_snapshot = false;
};

// Exclusive per-key locks with waiting, timeouts and deadlock detection.
// Internal to TransactionDB; public for tests.
class LockManager {
public:
    explicit LockManager(size_t num_stripes);

    // Locks `key` (already column-family-tagged) for transaction `txn`.
    // Returns at once if `txn` holds it. Throws TransactionLockTimeout or
    // TransactionDeadlock (nothing locked).
    void Lock(uint64_t txn, const std::string& key, std::chrono::milliseconds timeout, bool deadlock_detect);
    void Unlock(uint64_t txn, const std::string& key);

    // Number of keys locked right now.
    [[nodiscard]] size_t NumLocks() const;

private:
    struct Stripe {
        mutable std::mutex mutex;
        std::condition_variable released;
        std::unordered_map<std::string, uint64_t> owners;
    };
    Stripe& StripeFor(const std::string& key);
    // Records that `waiter` waits for `holder`; false if that closes a
    // cycle (then nothing is recorded).
    bool AddWaitEdge(uint64_t waiter, uint64_t holder, const std::string& key);
    void RemoveWaitEdge(uint64_t waiter);

    std::vector<std::unique_ptr<Stripe>> stripes_;
    struct WaitEdge {
        uint64_t holder;
        std::string key;
    };
    // Drops the edges of transactions waiting for `key` held by `holder`
    // (it was just released): they are about to wake, and a stale edge
    // could report a deadlock that isn't there.
    void RemoveEdgesTo(uint64_t holder, const std::string& key);

    std::mutex wait_mutex_;                               // leaf lock, after a stripe's
    std::unordered_map<uint64_t, WaitEdge> waits_for_;    // waiter -> what it waits for
};

class PessimisticTransaction;

class TransactionDB {
public:
    static std::unique_ptr<TransactionDB> Open(const Options& options, const TransactionDBOptions& txn_options,
                                               const std::filesystem::path& dir,
                                               const std::vector<ColumnFamilyDescriptor>& column_families = {});

    TransactionDB(const TransactionDB&) = delete;
    TransactionDB& operator=(const TransactionDB&) = delete;
    ~TransactionDB();

    [[nodiscard]] std::unique_ptr<PessimisticTransaction> BeginTransaction(const WriteOptions& write_options = {},
                                                                          const TransactionOptions& options = {});

    // One-operation transactions: lock, write, unlock.
    void Put(const WriteOptions& options, std::string_view key, std::string_view value) {
        Put(options, nullptr, key, value);
    }
    void Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
             std::string_view value);
    void Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key);
    void Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
               std::string_view operand);
    void PutEntity(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                   const WideColumns& columns);
    // With user-defined timestamps.
    void Put(const WriteOptions& options, std::string_view key, uint64_t ts, std::string_view value) {
        Put(options, nullptr, key, ts, value);
    }
    void Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
             std::string_view value);
    void Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts);
    void Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key, uint64_t ts,
               std::string_view operand);
    // Locks every key of the batch (DeleteRange entries are not allowed;
    // with timestamps, the batch's keys carry them and locks ignore them).
    void Write(const WriteOptions& options, const WriteBatch& batch);

    // Reads don't lock.
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, std::string_view key) const {
        return db_->Get(options, key);
    }
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options, std::string_view key) const {
        return db_->GetEntity(options, key);
    }
    [[nodiscard]] DB* GetBaseDB() const noexcept { return db_.get(); }

    // Prepared transactions that no object holds (recovered after a crash
    // or reopen, or whose object was destroyed), oldest first.
    [[nodiscard]] std::vector<std::string> GetPreparedTransactionNames() const;
    // The prepared transaction `name`, to Commit or Rollback. Throws
    // std::invalid_argument if no object-less prepared transaction has it.
    [[nodiscard]] std::unique_ptr<PessimisticTransaction> ResumePreparedTransaction(const std::string& name);
    [[nodiscard]] LockManager& lock_manager() noexcept { return locks_; }
    [[nodiscard]] const TransactionDBOptions& options() const noexcept { return options_; }

private:
    friend class PessimisticTransaction;
    TransactionDB(std::unique_ptr<DB> db, const TransactionDBOptions& options);

    // A prepared transaction no object holds: its id still owns its locks.
    struct Dormant {
        uint64_t id;
        WriteBatch batch;
        std::set<std::string> locked;
    };
    // Reserves `name` for a transaction (throws if taken); Release frees it.
    void ReserveName(const std::string& name);
    void ReleaseName(const std::string& name);
    void AddDormant(const std::string& name, Dormant dormant);

    std::unique_ptr<DB> db_;
    TransactionDBOptions options_;
    LockManager locks_;
    std::atomic<uint64_t> next_txn_id_{1};
    mutable std::mutex names_mutex_;                         // leaf lock
    std::set<std::string> names_;                            // every named transaction's name
    std::vector<std::pair<std::string, Dormant>> dormant_;   // oldest first
};

class PessimisticTransaction {
public:
    PessimisticTransaction(TransactionDB& db, const WriteOptions& write_options, const TransactionOptions& options);
    ~PessimisticTransaction();

    PessimisticTransaction(const PessimisticTransaction&) = delete;
    PessimisticTransaction& operator=(const PessimisticTransaction&) = delete;

    // Lock the key, then buffer the write.
    void Put(std::string_view key, std::string_view value) { Put(nullptr, key, value); }
    void Delete(std::string_view key) { Delete(nullptr, key); }
    void Merge(std::string_view key, std::string_view operand) { Merge(nullptr, key, operand); }
    void Put(ColumnFamilyHandle* column_family, std::string_view key, std::string_view value);
    void Delete(ColumnFamilyHandle* column_family, std::string_view key);
    void Merge(ColumnFamilyHandle* column_family, std::string_view key, std::string_view operand);
    // A wide-column entity (see DB::PutEntity).
    void PutEntity(std::string_view key, const WideColumns& columns) { PutEntity(nullptr, key, columns); }
    void PutEntity(ColumnFamilyHandle* column_family, std::string_view key, const WideColumns& columns);

    // Without locking: own writes over the newest data (or the snapshot).
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, std::string_view key) const {
        return Get(options, nullptr, key);
    }
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                 std::string_view key) const;
    // Without locking: the key's columns (see DB::GetEntity).
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options, std::string_view key) const {
        return GetEntity(options, nullptr, key);
    }
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options,
                                                       ColumnFamilyHandle* column_family, std::string_view key) const;
    // Lock the key, then Get it.
    [[nodiscard]] std::optional<std::string> GetForUpdate(const ReadOptions& options, std::string_view key) {
        return GetForUpdate(options, nullptr, key);
    }
    [[nodiscard]] std::optional<std::string> GetForUpdate(const ReadOptions& options,
                                                          ColumnFamilyHandle* column_family, std::string_view key);
    [[nodiscard]] std::unique_ptr<WriteBatchWithIndex::Iterator> NewIterator(
            const ReadOptions& options, ColumnFamilyHandle* column_family = nullptr) const;

    // Reads from now on use this snapshot, and locking a key written after
    // it throws TransactionConflict.
    void SetSnapshot();

    // User-defined timestamps (see the top of this file). Both throw
    // std::invalid_argument if the comparator has none; Commit and Rollback
    // clear them. The read timestamp applies to reads whose
    // ReadOptions::timestamp is unset.
    void SetReadTimestamp(uint64_t ts);
    void SetCommitTimestamp(uint64_t ts);
    [[nodiscard]] std::optional<uint64_t> read_timestamp() const noexcept { return read_ts_; }
    [[nodiscard]] std::optional<uint64_t> commit_timestamp() const noexcept { return commit_ts_; }

    // Writes everything atomically, then releases the locks. The object
    // can be reused afterwards (empty, no locks, no snapshot unless
    // TransactionOptions::set_snapshot, no name). If the write itself fails
    // (what DB::Write throws), nothing is written and the locks are
    // released too, unless the transaction is prepared: then it stays
    // prepared, with its locks, and Commit can be retried after a reopen.
    void Commit();
    // Discards the writes and releases the locks (for a prepared
    // transaction, after logging that it was rolled back).
    void Rollback();

    // Two-phase commit (see the top of this file). The name must be unique
    // among the TransactionDB's named transactions (std::invalid_argument
    // otherwise) and set before Prepare. Prepare logs the writes; after it,
    // Put, PutEntity, Delete, Merge and the savepoint calls throw std::logic_error.
    void SetName(const std::string& name);
    [[nodiscard]] const std::string& GetName() const noexcept { return name_; }
    void Prepare();
    [[nodiscard]] bool IsPrepared() const noexcept { return prepared_; }

    // Savepoints: RollbackToSavePoint() undoes the writes since the
    // matching SetSavePoint() (locks taken since then stay held until
    // Commit or Rollback). Throws std::logic_error without a savepoint.
    void SetSavePoint();
    void RollbackToSavePoint();

    [[nodiscard]] uint64_t id() const noexcept { return id_; }
    [[nodiscard]] size_t NumLocks() const noexcept { return locked_.size(); }
    [[nodiscard]] size_t NumWrites() const noexcept { return batch_.Count(); }

private:
    friend class TransactionDB;
    struct Op {
        ColumnFamilyHandle* column_family;  // never null (the default one's handle)
        ValueType type;
        std::string key;
        std::string value;  // an entity's encoded columns
    };
    void LockKey(ColumnFamilyHandle* column_family, std::string_view key);
    void Buffer(ColumnFamilyHandle* column_family, ValueType type, std::string_view key, std::string_view value);
    ReadOptions WithSnapshot(const ReadOptions& options) const;
    void ReleaseLocks();
    void Reset();
    void ThrowIfPrepared(const char* what) const;
    // Adopts a dormant prepared transaction.
    PessimisticTransaction(TransactionDB& db, const std::string& name, TransactionDB::Dormant dormant);

    TransactionDB& tdb_;
    DB& db_;
    const WriteOptions write_options_;
    const TransactionOptions options_;
    const std::chrono::milliseconds lock_timeout_;
    uint64_t id_;
    std::shared_ptr<const Snapshot> snapshot_;
    // The batch to write: with timestamps, batch_'s with the commit
    // timestamp appended to every key. Throws std::invalid_argument without
    // a commit timestamp.
    WriteBatch BatchToWrite() const;
    WriteBatchWithIndex batch_{db_.KeyComparator()};  // keys without timestamps
    std::optional<uint64_t> read_ts_;
    std::optional<uint64_t> commit_ts_;
    std::optional<WriteBatch> prepared_batch_;  // what Prepare logged
    std::vector<Op> ops_;                  // the writes in order, to rebuild batch_ for savepoints
    std::vector<size_t> savepoints_;       // ops_.size() at each SetSavePoint
    std::set<std::string> locked_;         // tagged keys
    std::string name_;                     // empty: unnamed
    bool prepared_ = false;
};
