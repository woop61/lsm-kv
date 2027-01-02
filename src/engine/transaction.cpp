#include "engine/transaction.hpp"

std::unique_ptr<Transaction> DB::BeginTransaction(const WriteOptions& options) {
    return std::make_unique<Transaction>(*this, options);
}

Transaction::Transaction(DB& db, const WriteOptions& options)
    : db_(db), write_options_(options), snapshot_(db.GetSnapshot()) {}

void Transaction::Track(ColumnFamilyHandle* column_family, std::string_view key) {
    const uint32_t id = db_.Cfd(column_family)->id;  // also: throws for a dropped one
    tracked_.emplace(id, std::string(key));
}

void Transaction::Put(ColumnFamilyHandle* column_family, std::string_view key, std::string_view value) {
    Track(column_family, key);
    batch_.Put(&db_.Cfd(column_family)->handle, key, value);
}

void Transaction::Delete(ColumnFamilyHandle* column_family, std::string_view key) {
    Track(column_family, key);
    batch_.Delete(&db_.Cfd(column_family)->handle, key);
}

void Transaction::Merge(ColumnFamilyHandle* column_family, std::string_view key, std::string_view operand) {
    if (!db_.MergeOperatorOf(column_family)) throw std::logic_error("Transaction::Merge needs a merge operator");
    Track(column_family, key);
    batch_.Merge(&db_.Cfd(column_family)->handle, key, operand);
}

void Transaction::PutEntity(ColumnFamilyHandle* column_family, std::string_view key, const WideColumns& columns) {
    EncodeWideColumns(columns);  // validate before tracking
    Track(column_family, key);
    batch_.PutEntity(&db_.Cfd(column_family)->handle, key, columns);
}

ReadOptions Transaction::WithSnapshot(const ReadOptions& options) const {
    ReadOptions out = options;
    if (!out.snapshot) out.snapshot = snapshot_->sequence();
    if (!out.timestamp) out.timestamp = read_ts_;
    return out;
}

void Transaction::SetReadTimestamp(uint64_t ts) {
    db_.RequireTimestamps(true, "SetReadTimestamp");
    read_ts_ = ts;
}

void Transaction::SetCommitTimestamp(uint64_t ts) {
    db_.RequireTimestamps(true, "SetCommitTimestamp");
    commit_ts_ = ts;
}

// Throws TransactionConflict if `key` has a version newer than the
// snapshot, or (with timestamps) one with a timestamp after `max_ts`.
void DB::CheckTransactionKey(const ColumnFamilyData& cfd, const std::string& key, SequenceNumber snapshot,
                             std::optional<uint64_t> max_ts) const {
    const SequenceNumber newest = NewestSequenceForKey(cfd, key);
    if (newest > snapshot) {
        throw TransactionConflict("transaction conflict on key '" + key + "' (written at sequence " +
                                          std::to_string(newest) + ", after the snapshot at " +
                                          std::to_string(snapshot) + ")",
                                  key);
    }
    if (max_ts && newest != 0 && NewestSequenceForKey(cfd, key, *max_ts) != newest) {
        throw TransactionConflict("transaction conflict on key '" + key + "' (it has a version with a timestamp after " +
                                          std::to_string(*max_ts) + ")",
                                  key);
    }
}

std::optional<std::string> Transaction::Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                            std::string_view key) const {
    return batch_.GetFromBatchAndDB(db_, WithSnapshot(options), column_family, key);
}

std::optional<WideColumns> Transaction::GetEntity(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                  std::string_view key) const {
    return batch_.GetEntityFromBatchAndDB(db_, WithSnapshot(options), column_family, key);
}

std::optional<std::string> Transaction::GetForUpdate(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                     std::string_view key) {
    Track(column_family, key);
    return Get(options, column_family, key);
}

std::unique_ptr<WriteBatchWithIndex::Iterator> Transaction::NewIterator(const ReadOptions& options,
                                                                        ColumnFamilyHandle* column_family) const {
    if (options.prefix_same_as_start) {
        throw std::invalid_argument("Transaction::NewIterator does not support prefix_same_as_start");
    }
    const ReadOptions ro = WithSnapshot(options);
    return batch_.NewIteratorWithBase(db_.NewIterator(ro, column_family), ro.lower_bound, ro.upper_bound,
                                      db_.MergeOperatorOf(column_family), column_family);
}

void Transaction::Reset() {
    batch_.Clear();
    tracked_.clear();
    read_ts_.reset();
    commit_ts_.reset();
    snapshot_ = db_.GetSnapshot();
}

void Transaction::Rollback() {
    Reset();
}

void Transaction::Commit() {
    if (batch_.Empty()) {
        Reset();
        return;
    }
    const SequenceNumber snapshot = snapshot_->sequence();
    const bool timestamps = sstable::TimestampSize(db_.cmp_) > 0;
    WriteBatch stamped;
    std::optional<uint64_t> max_ts;
    if (timestamps) {
        if (!commit_ts_) throw std::invalid_argument("Commit needs a commit timestamp (SetCommitTimestamp)");
        if (read_ts_ && *commit_ts_ < *read_ts_) {
            throw std::invalid_argument("the commit timestamp is before the read timestamp");
        }
        stamped = batch_.GetWriteBatch().WithTimestamps(*commit_ts_);
        max_ts = read_ts_ ? read_ts_ : commit_ts_;
    }
    // Runs with the writer lock held, right before the batch is logged.
    const std::function<void()> validate = [&] {
        for (const auto& [cf, key] : tracked_) {
            // writer_mutex_ is held: cfs_ can be read, and can't change.
            auto it = db_.cfs_.find(cf);
            if (it == db_.cfs_.end()) {
                throw std::invalid_argument("transaction writes to a dropped column family");
            }
            db_.CheckTransactionKey(*it->second, key, snapshot, max_ts);
        }
    };
    try {
        db_.WriteImpl(write_options_, timestamps ? stamped : batch_.GetWriteBatch(), &validate);
    } catch (const TransactionConflict&) {
        Reset();
        throw;
    }
    Reset();
}
