#pragma once

// Optimistic transactions.
//
//   auto txn = db->BeginTransaction();
//   auto balance = txn->GetForUpdate({}, "alice");     // read, and watch it
//   txn->Put("alice", Debit(balance));
//   txn->Put("bob", Credit(txn->Get({}, "bob")));
//   try {
//       txn->Commit();                                 // all or nothing
//   } catch (const TransactionConflict&) {
//       // someone else wrote "alice" or "bob" meanwhile: retry
//   }
//
// A transaction reads from a snapshot taken when it begins, with its own
// uncommitted writes layered on top (Get, GetForUpdate, NewIterator). Its
// writes are buffered in a WriteBatchWithIndex and reach the database only
// at Commit(), as one atomic batch.
//
// Optimistic means nothing is locked while the transaction runs. Commit()
// instead checks every key the transaction wrote, and every key it read
// with GetForUpdate(): if any of them was written (or range-deleted) by
// someone else after the transaction's snapshot, it throws
// TransactionConflict and writes nothing. The check and the write happen
// as one step (with the DB's writer lock held), so two transactions that
// write the same key can't both commit. This gives snapshot isolation for
// what a transaction writes, and serializability for what it reads with
// GetForUpdate(); a plain Get() is not checked (use it for reads that don't
// decide what to write).
//
// The snapshot keeps every version the transaction might have to compare
// against: compaction can't drop them, so a conflict is always detected,
// however long the transaction runs and wherever the competing write ended
// up (memtable or any level). The flip side is the cost of any snapshot:
// don't keep transactions open longer than needed.
//
// The commit check reads each tracked key's newest version, from the
// memtables or the tables, while other writers wait; keep transactions
// small (thousands of keys, not millions).
//
// With user-defined timestamps (sstable::BytewiseComparatorWithU64Ts),
// keys are given without timestamps and every write of the transaction is
// committed at one commit timestamp, which must be set before Commit():
//
//   txn->SetReadTimestamp(100);    // reads see the database as of 100
//   auto v = txn->GetForUpdate({}, "k");
//   txn->Put("k", Next(v));
//   txn->SetCommitTimestamp(105);  // >= the read timestamp
//   txn->Commit();
//
// Commit() then also fails if a tracked key has a version with a timestamp
// after the read timestamp (or, without one, after the commit timestamp:
// a key's timestamps must not decrease), even one written before the
// snapshot.
//
// Every method has an overload for a column family (engine/column_family.hpp);
// one transaction may span several, and commits atomically across them.
//
// A Transaction is used by one thread at a time and must not outlive its DB.

#include "engine/db.hpp"
#include "engine/write_batch_with_index.hpp"

#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>

// Commit() found a key the transaction depends on changed since its
// snapshot. Nothing was written; the transaction can be retried from the
// start (Commit() leaves it rolled back, with a fresh snapshot).
class TransactionConflict : public std::runtime_error {
public:
    TransactionConflict(const std::string& what, std::string key)
        : std::runtime_error(what), key_(std::move(key)) {}
    [[nodiscard]] const std::string& key() const noexcept { return key_; }

private:
    std::string key_;
};

class Transaction {
public:
    Transaction(DB& db, const WriteOptions& options);

    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

    // Buffered writes, applied at Commit().
    void Put(std::string_view key, std::string_view value) { Put(nullptr, key, value); }
    void Delete(std::string_view key) { Delete(nullptr, key); }
    void Merge(std::string_view key, std::string_view operand) { Merge(nullptr, key, operand); }
    void Put(ColumnFamilyHandle* column_family, std::string_view key, std::string_view value);
    void Delete(ColumnFamilyHandle* column_family, std::string_view key);
    void Merge(ColumnFamilyHandle* column_family, std::string_view key, std::string_view operand);
    // A wide-column entity (see DB::PutEntity).
    void PutEntity(std::string_view key, const WideColumns& columns) { PutEntity(nullptr, key, columns); }
    void PutEntity(ColumnFamilyHandle* column_family, std::string_view key, const WideColumns& columns);

    // The key as this transaction sees it: its own writes over the
    // snapshot (or over options.snapshot, if set).
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, std::string_view key) const {
        return Get(options, nullptr, key);
    }
    [[nodiscard]] std::optional<std::string> Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                 std::string_view key) const;

    // The key's columns as this transaction sees it (see DB::GetEntity).
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options, std::string_view key) const {
        return GetEntity(options, nullptr, key);
    }
    [[nodiscard]] std::optional<WideColumns> GetEntity(const ReadOptions& options,
                                                       ColumnFamilyHandle* column_family, std::string_view key) const;

    // Get(), and Commit() fails if someone else writes the key after the
    // transaction's snapshot.
    [[nodiscard]] std::optional<std::string> GetForUpdate(const ReadOptions& options, std::string_view key) {
        return GetForUpdate(options, nullptr, key);
    }
    [[nodiscard]] std::optional<std::string> GetForUpdate(const ReadOptions& options,
                                                          ColumnFamilyHandle* column_family, std::string_view key);

    // An iterator over the snapshot with this transaction's writes applied
    // (as of this call). Bounds work as for DB::NewIterator;
    // prefix_same_as_start is not supported here.
    [[nodiscard]] std::unique_ptr<WriteBatchWithIndex::Iterator> NewIterator(const ReadOptions& options) const {
        return NewIterator(options, nullptr);
    }
    [[nodiscard]] std::unique_ptr<WriteBatchWithIndex::Iterator> NewIterator(const ReadOptions& options,
                                                                             ColumnFamilyHandle* column_family) const;

    // Checks for conflicts and writes everything atomically, then starts
    // over (empty, fresh snapshot) so the object can be reused. Throws
    // TransactionConflict (nothing written, also starts over), or what
    // DB::Write throws.
    void Commit();

    // Discards the buffered writes and takes a fresh snapshot.
    void Rollback();

    // User-defined timestamps (see the top of this file). Both throw
    // std::invalid_argument if the comparator has none; both are cleared by
    // Commit() and Rollback(). The read timestamp applies to reads whose
    // ReadOptions::timestamp is unset.
    void SetReadTimestamp(uint64_t ts);
    void SetCommitTimestamp(uint64_t ts);
    [[nodiscard]] std::optional<uint64_t> read_timestamp() const noexcept { return read_ts_; }
    [[nodiscard]] std::optional<uint64_t> commit_timestamp() const noexcept { return commit_ts_; }

    // The sequence number the transaction reads at and checks against.
    [[nodiscard]] SequenceNumber snapshot_sequence() const noexcept { return snapshot_->sequence(); }
    [[nodiscard]] size_t NumWrites() const noexcept { return batch_.Count(); }
    // Keys Commit() will check, as (column family id, key).
    [[nodiscard]] const std::set<std::pair<uint32_t, std::string>>& TrackedKeys() const noexcept { return tracked_; }

private:
    ReadOptions WithSnapshot(const ReadOptions& options) const;
    void Track(ColumnFamilyHandle* column_family, std::string_view key);
    void Reset();

    DB& db_;
    WriteOptions write_options_;
    std::shared_ptr<const Snapshot> snapshot_;
    WriteBatchWithIndex batch_{db_.KeyComparator()};  // keys without timestamps
    std::set<std::pair<uint32_t, std::string>> tracked_;
    std::optional<uint64_t> read_ts_;
    std::optional<uint64_t> commit_ts_;
};
