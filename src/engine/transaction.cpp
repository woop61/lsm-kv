#include "engine/transaction.hpp"

std::unique_ptr<Transaction> DB::BeginTransaction(const WriteOptions& options) {
    return std::make_unique<Transaction>(*this, options);
}

Transaction::Transaction(DB& db, const WriteOptions& options)
    : db_(db), write_options_(options), snapshot_(db.GetSnapshot()) {}

void Transaction::Track(std::string_view key) {
    if (!tracked_.contains(key)) tracked_.emplace(key);
}

void Transaction::Put(std::string_view key, std::string_view value) {
    batch_.Put(key, value);
    Track(key);
}

void Transaction::Delete(std::string_view key) {
    batch_.Delete(key);
    Track(key);
}

void Transaction::Merge(std::string_view key, std::string_view operand) {
    if (!db_.GetOptions().merge_operator) throw std::logic_error("Transaction::Merge needs Options::merge_operator");
    batch_.Merge(key, operand);
    Track(key);
}

ReadOptions Transaction::WithSnapshot(const ReadOptions& options) const {
    ReadOptions out = options;
    if (!out.snapshot) out.snapshot = snapshot_->sequence();
    return out;
}

std::optional<std::string> Transaction::Get(const ReadOptions& options, std::string_view key) const {
    return batch_.GetFromBatchAndDB(db_, WithSnapshot(options), key);
}

std::optional<std::string> Transaction::GetForUpdate(const ReadOptions& options, std::string_view key) {
    Track(key);
    return Get(options, key);
}

std::unique_ptr<WriteBatchWithIndex::Iterator> Transaction::NewIterator(const ReadOptions& options) const {
    if (options.prefix_same_as_start) {
        throw std::invalid_argument("Transaction::NewIterator does not support prefix_same_as_start");
    }
    const ReadOptions ro = WithSnapshot(options);
    return batch_.NewIteratorWithBase(db_.NewIterator(ro), ro.lower_bound, ro.upper_bound,
                                      db_.GetOptions().merge_operator);
}

void Transaction::Reset() {
    batch_.Clear();
    tracked_.clear();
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
    // Runs with the writer lock held, right before the batch is logged.
    const std::function<void()> validate = [&] {
        for (const std::string& key : tracked_) {
            const SequenceNumber newest = db_.NewestSequenceForKey(key);
            if (newest > snapshot) {
                throw TransactionConflict("transaction conflict on key '" + key + "' (written at sequence " +
                                                  std::to_string(newest) + ", after the snapshot at " +
                                                  std::to_string(snapshot) + ")",
                                          key);
            }
        }
    };
    try {
        db_.WriteImpl(write_options_, batch_.GetWriteBatch(), &validate);
    } catch (const TransactionConflict&) {
        Reset();
        throw;
    }
    Reset();
}
