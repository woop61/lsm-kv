#include "engine/transaction_db.hpp"

#include "engine/coding.hpp"

#include <algorithm>
#include <functional>

namespace {

// Lock key: column family id (fixed32) + user key.
std::string TaggedKey(uint32_t column_family, std::string_view key) {
    std::string out;
    out.reserve(4 + key.size());
    coding::PutFixed32(out, column_family);
    out.append(key);
    return out;
}

std::string Printable(std::string_view tagged) {
    std::string key(tagged.substr(4));
    for (char& c : key) {
        if (static_cast<unsigned char>(c) < 0x20 || static_cast<unsigned char>(c) >= 0x7f) c = '?';
    }
    return "'" + key + "'";
}

}  // namespace

// ---------------------------------------------------------------------------
// LockManager
// ---------------------------------------------------------------------------

LockManager::LockManager(size_t num_stripes) {
    if (num_stripes == 0) throw std::invalid_argument("num_stripes must be > 0");
    for (size_t i = 0; i < num_stripes; ++i) stripes_.push_back(std::make_unique<Stripe>());
}

LockManager::Stripe& LockManager::StripeFor(const std::string& key) {
    return *stripes_[std::hash<std::string>{}(key) % stripes_.size()];
}

// Each waiting transaction waits for exactly one key, so the wait-for
// graph has at most one edge out of every node: a cycle through `waiter`
// exists iff following the edges from `holder` comes back to it.
bool LockManager::AddWaitEdge(uint64_t waiter, uint64_t holder, const std::string& key) {
    std::lock_guard lock(wait_mutex_);
    uint64_t at = holder;
    for (size_t steps = 0; steps <= waits_for_.size(); ++steps) {
        if (at == waiter) return false;
        auto it = waits_for_.find(at);
        if (it == waits_for_.end()) break;
        at = it->second.holder;
    }
    waits_for_[waiter] = WaitEdge{holder, key};
    return true;
}

void LockManager::RemoveEdgesTo(uint64_t holder, const std::string& key) {
    std::lock_guard lock(wait_mutex_);
    std::erase_if(waits_for_, [&](const auto& e) { return e.second.holder == holder && e.second.key == key; });
}

void LockManager::RemoveWaitEdge(uint64_t waiter) {
    std::lock_guard lock(wait_mutex_);
    waits_for_.erase(waiter);
}

void LockManager::Lock(uint64_t txn, const std::string& key, std::chrono::milliseconds timeout,
                       bool deadlock_detect) {
    Stripe& stripe = StripeFor(key);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    std::unique_lock lock(stripe.mutex);
    for (;;) {
        auto [it, inserted] = stripe.owners.try_emplace(key, txn);
        if (inserted || it->second == txn) return;
        const uint64_t holder = it->second;
        if (timeout.count() <= 0) {
            throw TransactionLockTimeout("key " + Printable(key) + " is locked by another transaction");
        }
        if (deadlock_detect) {
            if (!AddWaitEdge(txn, holder, key)) {
                throw TransactionDeadlock("deadlock: waiting for key " + Printable(key) +
                                          " would close a cycle of waiting transactions");
            }
        }
        const bool woke = stripe.released.wait_until(lock, deadline) == std::cv_status::no_timeout;
        if (deadlock_detect) RemoveWaitEdge(txn);
        if (!woke && stripe.owners.contains(key) && stripe.owners.at(key) != txn) {
            throw TransactionLockTimeout("timed out waiting for key " + Printable(key) + " (held by another "
                                         "transaction for more than " + std::to_string(timeout.count()) + " ms)");
        }
    }
}

void LockManager::Unlock(uint64_t txn, const std::string& key) {
    Stripe& stripe = StripeFor(key);
    {
        std::lock_guard lock(stripe.mutex);
        auto it = stripe.owners.find(key);
        if (it == stripe.owners.end() || it->second != txn) return;
        stripe.owners.erase(it);
        RemoveEdgesTo(txn, key);
    }
    stripe.released.notify_all();
}

size_t LockManager::NumLocks() const {
    size_t n = 0;
    for (const auto& s : stripes_) {
        std::lock_guard lock(s->mutex);
        n += s->owners.size();
    }
    return n;
}

// ---------------------------------------------------------------------------
// TransactionDB
// ---------------------------------------------------------------------------

std::unique_ptr<TransactionDB> TransactionDB::Open(const Options& options, const TransactionDBOptions& txn_options,
                                                   const std::filesystem::path& dir,
                                                   const std::vector<ColumnFamilyDescriptor>& column_families) {
    const size_t ts_size = sstable::TimestampSize(options.comparator);
    auto db = DB::Open(options, dir, column_families);
    std::vector<DB::RecoveredTransaction> recovered = db->TakeRecoveredTransactions();
    std::unique_ptr<TransactionDB> tdb(new TransactionDB(std::move(db), txn_options));
    // Prepared before the crash or close: they get their locks back (nobody
    // else holds any yet) and wait for ResumePreparedTransaction.
    for (DB::RecoveredTransaction& r : recovered) {
        Dormant d{tdb->next_txn_id_++, std::move(r.batch), {}};
        d.batch.ForEach([&](uint32_t cf, ValueType, std::string_view key, std::string_view) {
            d.locked.insert(TaggedKey(cf, sstable::StripTimestamp(key, ts_size)));
        });
        for (const std::string& key : d.locked) tdb->locks_.Lock(d.id, key, std::chrono::milliseconds(0), false);
        tdb->ReserveName(r.name);
        tdb->AddDormant(r.name, std::move(d));
    }
    return tdb;
}

void TransactionDB::ReserveName(const std::string& name) {
    std::lock_guard lock(names_mutex_);
    if (!names_.insert(name).second) {
        throw std::invalid_argument("a transaction named '" + name + "' already exists");
    }
}

void TransactionDB::ReleaseName(const std::string& name) {
    std::lock_guard lock(names_mutex_);
    names_.erase(name);
}

void TransactionDB::AddDormant(const std::string& name, Dormant dormant) {
    std::lock_guard lock(names_mutex_);
    dormant_.emplace_back(name, std::move(dormant));
}

std::vector<std::string> TransactionDB::GetPreparedTransactionNames() const {
    std::lock_guard lock(names_mutex_);
    std::vector<std::string> out;
    for (const auto& [name, d] : dormant_) out.push_back(name);
    return out;
}

std::unique_ptr<PessimisticTransaction> TransactionDB::ResumePreparedTransaction(const std::string& name) {
    Dormant d;
    {
        std::lock_guard lock(names_mutex_);
        auto it = std::find_if(dormant_.begin(), dormant_.end(), [&](const auto& e) { return e.first == name; });
        if (it == dormant_.end()) throw std::invalid_argument("no prepared transaction named '" + name + "' to resume");
        d = std::move(it->second);
        dormant_.erase(it);
    }
    return std::unique_ptr<PessimisticTransaction>(new PessimisticTransaction(*this, name, std::move(d)));
}

TransactionDB::TransactionDB(std::unique_ptr<DB> db, const TransactionDBOptions& options)
    : db_(std::move(db)), options_(options), locks_(options.num_stripes) {}

TransactionDB::~TransactionDB() = default;

std::unique_ptr<PessimisticTransaction> TransactionDB::BeginTransaction(const WriteOptions& write_options,
                                                                       const TransactionOptions& options) {
    return std::make_unique<PessimisticTransaction>(*this, write_options, options);
}

void TransactionDB::Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                        std::string_view value) {
    PessimisticTransaction txn(*this, options, {});
    txn.Put(column_family, key, value);
    txn.Commit();
}

void TransactionDB::Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key) {
    PessimisticTransaction txn(*this, options, {});
    txn.Delete(column_family, key);
    txn.Commit();
}

void TransactionDB::Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                          std::string_view operand) {
    PessimisticTransaction txn(*this, options, {});
    txn.Merge(column_family, key, operand);
    txn.Commit();
}

void TransactionDB::PutEntity(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                              const WideColumns& columns) {
    PessimisticTransaction txn(*this, options, {});
    txn.PutEntity(column_family, key, columns);
    txn.Commit();
}

void TransactionDB::Put(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                        uint64_t ts, std::string_view value) {
    PessimisticTransaction txn(*this, options, {});
    txn.SetCommitTimestamp(ts);
    txn.Put(column_family, key, value);
    txn.Commit();
}

void TransactionDB::Delete(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                           uint64_t ts) {
    PessimisticTransaction txn(*this, options, {});
    txn.SetCommitTimestamp(ts);
    txn.Delete(column_family, key);
    txn.Commit();
}

void TransactionDB::Merge(const WriteOptions& options, ColumnFamilyHandle* column_family, std::string_view key,
                          uint64_t ts, std::string_view operand) {
    PessimisticTransaction txn(*this, options, {});
    txn.SetCommitTimestamp(ts);
    txn.Merge(column_family, key, operand);
    txn.Commit();
}

void TransactionDB::Write(const WriteOptions& options, const WriteBatch& batch) {
    PessimisticTransaction txn(*this, options, {});
    const size_t ts_size = sstable::TimestampSize(db_->GetOptions().comparator);
    std::vector<std::pair<uint32_t, std::string>> keys;
    batch.ForEach([&](uint32_t cf, ValueType type, std::string_view key, std::string_view) {
        if (type == ValueType::kTypeRangeDeletion) {
            throw std::invalid_argument("TransactionDB::Write can't lock a DeleteRange");
        }
        if (key.size() < ts_size) throw std::invalid_argument("a key without a timestamp in a batch");
        keys.emplace_back(cf, std::string(sstable::StripTimestamp(key, ts_size)));
    });
    std::sort(keys.begin(), keys.end());  // one order for everyone: batches can't deadlock each other
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    for (const auto& [cf, key] : keys) {
        txn.locked_.insert(TaggedKey(cf, key));  // recorded before locking: released even if a later one fails
        try {
            locks_.Lock(txn.id(), TaggedKey(cf, key), options_.default_lock_timeout, true);
        } catch (...) {
            txn.locked_.erase(TaggedKey(cf, key));
            throw;
        }
    }
    db_->Write(options, batch);
    // ~PessimisticTransaction releases the locks.
}

// ---------------------------------------------------------------------------
// PessimisticTransaction
// ---------------------------------------------------------------------------

PessimisticTransaction::PessimisticTransaction(TransactionDB& db, const WriteOptions& write_options,
                                               const TransactionOptions& options)
    : tdb_(db),
      db_(*db.db_),
      write_options_(write_options),
      options_(options),
      lock_timeout_(options.lock_timeout.count() < 0 ? db.options_.default_lock_timeout : options.lock_timeout),
      id_(db.next_txn_id_++) {
    if (options_.set_snapshot) SetSnapshot();
}

PessimisticTransaction::PessimisticTransaction(TransactionDB& db, const std::string& name,
                                               TransactionDB::Dormant dormant)
    : tdb_(db),
      db_(*db.db_),
      write_options_(WriteOptions{}),
      options_(TransactionOptions{}),
      lock_timeout_(db.options_.default_lock_timeout),
      id_(dormant.id),
      prepared_batch_(dormant.batch),
      locked_(std::move(dormant.locked)),
      name_(name),
      prepared_(true) {
    // Rebuild the writes (column family ids back to handles; with
    // timestamps, the keys without them, and the commit timestamp).
    const size_t ts_size = sstable::TimestampSize(db_.cmp_);
    std::shared_lock lock(db_.mutex_);
    dormant.batch.ForEach([&](uint32_t cf, ValueType type, std::string_view stamped, std::string_view value) {
        if (ts_size > 0) commit_ts_ = sstable::DecodeTimestamp(stamped.substr(stamped.size() - ts_size));
        const std::string_view key = sstable::StripTimestamp(stamped, ts_size);
        ColumnFamilyHandle* handle = &db_.cfs_.at(cf)->handle;
        switch (type) {
            case ValueType::kTypeValue: batch_.Put(handle, key, value); break;
            case ValueType::kTypeDeletion: batch_.Delete(handle, key); break;
            case ValueType::kTypeMerge: batch_.Merge(handle, key, value); break;
            case ValueType::kTypeWideColumnEntity: batch_.PutEntity(handle, key, DecodeWideColumns(value)); break;
            default: throw std::logic_error("unexpected value type in a prepared transaction");
        }
        ops_.push_back(Op{handle, type, std::string(key), std::string(value)});
    });
}

PessimisticTransaction::~PessimisticTransaction() {
    if (prepared_) {
        // Still prepared in the WAL: it keeps its locks under its id and
        // waits for ResumePreparedTransaction, as after a crash.
        try {
            tdb_.AddDormant(name_, TransactionDB::Dormant{id_, *prepared_batch_, std::move(locked_)});
            return;
        } catch (...) {
            // Out of memory: nothing better than letting the locks go.
        }
    }
    ReleaseLocks();
    if (!name_.empty()) tdb_.ReleaseName(name_);
}

void PessimisticTransaction::ThrowIfPrepared(const char* what) const {
    if (prepared_) throw std::logic_error(std::string(what) + " on a prepared transaction");
}

void PessimisticTransaction::SetName(const std::string& name) {
    ThrowIfPrepared("SetName");
    if (name.empty()) throw std::invalid_argument("transaction name must not be empty");
    if (name == name_) return;
    tdb_.ReserveName(name);
    if (!name_.empty()) tdb_.ReleaseName(name_);
    name_ = name;
}

void PessimisticTransaction::Prepare() {
    ThrowIfPrepared("Prepare");
    if (name_.empty()) throw std::logic_error("Prepare needs a name (SetName)");
    WriteBatch batch = BatchToWrite();
    db_.WriteTwoPhase(write_options_, DB::TwoPhaseOp::kPrepare, name_, batch);
    prepared_batch_ = std::move(batch);
    prepared_ = true;
}

void PessimisticTransaction::SetReadTimestamp(uint64_t ts) {
    db_.RequireTimestamps(true, "SetReadTimestamp");
    read_ts_ = ts;
}

void PessimisticTransaction::SetCommitTimestamp(uint64_t ts) {
    ThrowIfPrepared("SetCommitTimestamp");
    db_.RequireTimestamps(true, "SetCommitTimestamp");
    commit_ts_ = ts;
}

WriteBatch PessimisticTransaction::BatchToWrite() const {
    if (sstable::TimestampSize(db_.cmp_) == 0) return batch_.GetWriteBatch();
    if (!commit_ts_) throw std::invalid_argument("a commit timestamp is needed (SetCommitTimestamp)");
    if (read_ts_ && *commit_ts_ < *read_ts_) {
        throw std::invalid_argument("the commit timestamp is before the read timestamp");
    }
    // The keys are locked: only writes that bypass the locks could add a
    // newer version now. A key's timestamps must not decrease.
    for (const Op& op : ops_) {
        const ColumnFamilyData& cfd = *db_.Cfd(op.column_family);
        const SequenceNumber newest = db_.NewestSequenceForKey(cfd, op.key);
        if (newest != 0 && db_.NewestSequenceForKey(cfd, op.key, *commit_ts_) != newest) {
            throw std::invalid_argument("key '" + op.key + "' has a version with a timestamp after the commit timestamp " +
                                        std::to_string(*commit_ts_));
        }
    }
    return batch_.GetWriteBatch().WithTimestamps(*commit_ts_);
}

void PessimisticTransaction::LockKey(ColumnFamilyHandle* column_family, std::string_view key) {
    const uint32_t cf = db_.Cfd(column_family)->id;  // throws for a dropped column family
    std::string tagged = TaggedKey(cf, key);
    if (!locked_.contains(tagged)) {
        tdb_.locks_.Lock(id_, tagged, lock_timeout_, options_.deadlock_detect);
        locked_.insert(tagged);
    }
    // With a snapshot, a write after it that we never saw would be lost
    // (or our reads not repeatable): refuse to use the key. The lock stays
    // held (released at Commit or Rollback) like any other, so the check
    // repeats, with the same answer, on every later use of the key.
    // Likewise, with a read timestamp, a version after it.
    if (snapshot_ || read_ts_) {
        db_.CheckTransactionKey(*db_.Cfd(column_family), std::string(key),
                                snapshot_ ? snapshot_->sequence() : kMaxSequenceNumber, read_ts_);
    }
}

void PessimisticTransaction::Buffer(ColumnFamilyHandle* column_family, ValueType type, std::string_view key,
                                    std::string_view value) {
    ColumnFamilyHandle* handle = &db_.Cfd(column_family)->handle;
    switch (type) {
        case ValueType::kTypeValue:
            batch_.Put(handle, key, value);
            break;
        case ValueType::kTypeDeletion:
            batch_.Delete(handle, key);
            break;
        case ValueType::kTypeMerge:
            batch_.Merge(handle, key, value);
            break;
        case ValueType::kTypeWideColumnEntity:
            batch_.PutEntity(handle, key, DecodeWideColumns(value));
            break;
        default:
            throw std::logic_error("unexpected value type");
    }
    ops_.push_back(Op{handle, type, std::string(key), std::string(value)});
}

void PessimisticTransaction::Put(ColumnFamilyHandle* column_family, std::string_view key, std::string_view value) {
    ThrowIfPrepared("Put");
    LockKey(column_family, key);
    Buffer(column_family, ValueType::kTypeValue, key, value);
}

void PessimisticTransaction::Delete(ColumnFamilyHandle* column_family, std::string_view key) {
    ThrowIfPrepared("Delete");
    LockKey(column_family, key);
    Buffer(column_family, ValueType::kTypeDeletion, key, {});
}

void PessimisticTransaction::Merge(ColumnFamilyHandle* column_family, std::string_view key,
                                   std::string_view operand) {
    ThrowIfPrepared("Merge");
    if (!db_.MergeOperatorOf(column_family)) {
        throw std::logic_error("PessimisticTransaction::Merge needs a merge operator");
    }
    LockKey(column_family, key);
    Buffer(column_family, ValueType::kTypeMerge, key, operand);
}

void PessimisticTransaction::PutEntity(ColumnFamilyHandle* column_family, std::string_view key,
                                       const WideColumns& columns) {
    ThrowIfPrepared("PutEntity");
    std::string encoded = EncodeWideColumns(columns);  // validate before locking
    LockKey(column_family, key);
    Buffer(column_family, ValueType::kTypeWideColumnEntity, key, encoded);
}

ReadOptions PessimisticTransaction::WithSnapshot(const ReadOptions& options) const {
    ReadOptions out = options;
    if (!out.snapshot && snapshot_) out.snapshot = snapshot_->sequence();
    if (!out.timestamp) out.timestamp = read_ts_;
    return out;
}

std::optional<std::string> PessimisticTransaction::Get(const ReadOptions& options, ColumnFamilyHandle* column_family,
                                                       std::string_view key) const {
    return batch_.GetFromBatchAndDB(db_, WithSnapshot(options), column_family, key);
}

std::optional<WideColumns> PessimisticTransaction::GetEntity(const ReadOptions& options,
                                                             ColumnFamilyHandle* column_family,
                                                             std::string_view key) const {
    return batch_.GetEntityFromBatchAndDB(db_, WithSnapshot(options), column_family, key);
}

std::optional<std::string> PessimisticTransaction::GetForUpdate(const ReadOptions& options,
                                                                ColumnFamilyHandle* column_family,
                                                                std::string_view key) {
    LockKey(column_family, key);
    return Get(options, column_family, key);
}

std::unique_ptr<WriteBatchWithIndex::Iterator> PessimisticTransaction::NewIterator(
        const ReadOptions& options, ColumnFamilyHandle* column_family) const {
    if (options.prefix_same_as_start) {
        throw std::invalid_argument("PessimisticTransaction::NewIterator does not support prefix_same_as_start");
    }
    const ReadOptions ro = WithSnapshot(options);
    return batch_.NewIteratorWithBase(db_.NewIterator(ro, column_family), ro.lower_bound, ro.upper_bound,
                                      db_.MergeOperatorOf(column_family), column_family);
}

void PessimisticTransaction::SetSnapshot() {
    snapshot_ = db_.GetSnapshot();
}

void PessimisticTransaction::SetSavePoint() {
    ThrowIfPrepared("SetSavePoint");
    savepoints_.push_back(ops_.size());
}

void PessimisticTransaction::RollbackToSavePoint() {
    ThrowIfPrepared("RollbackToSavePoint");
    if (savepoints_.empty()) throw std::logic_error("RollbackToSavePoint without a savepoint");
    const size_t keep = savepoints_.back();
    savepoints_.pop_back();
    ops_.resize(keep);
    std::vector<Op> ops = std::move(ops_);
    ops_.clear();
    batch_.Clear();
    for (const Op& op : ops) Buffer(op.column_family, op.type, op.key, op.value);
}

void PessimisticTransaction::ReleaseLocks() {
    for (const std::string& key : locked_) tdb_.locks_.Unlock(id_, key);
    locked_.clear();
}

void PessimisticTransaction::Reset() {
    ReleaseLocks();
    if (!name_.empty()) tdb_.ReleaseName(name_);
    name_.clear();
    prepared_ = false;
    batch_.Clear();
    ops_.clear();
    savepoints_.clear();
    read_ts_.reset();
    commit_ts_.reset();
    prepared_batch_.reset();
    snapshot_.reset();
    if (options_.set_snapshot) SetSnapshot();
}

void PessimisticTransaction::Commit() {
    if (prepared_) {
        // A failure leaves it prepared, locks and all (rethrown as is).
        db_.WriteTwoPhase(write_options_, DB::TwoPhaseOp::kCommit, name_, *prepared_batch_);
        Reset();
        return;
    }
    // A missing or too old commit timestamp throws before anything is
    // written, leaving the transaction as it is (locks and all).
    std::optional<WriteBatch> stamped;
    if (sstable::TimestampSize(db_.cmp_) > 0) stamped = BatchToWrite();
    const WriteBatch& batch = stamped ? *stamped : batch_.GetWriteBatch();
    // Locks are released only after the write: until then nobody else can
    // change what this transaction read and wrote.
    try {
        if (!batch.Empty()) db_.Write(write_options_, batch);
    } catch (...) {
        Reset();
        throw;
    }
    Reset();
}

void PessimisticTransaction::Rollback() {
    if (prepared_) db_.WriteTwoPhase(write_options_, DB::TwoPhaseOp::kRollback, name_, {});
    Reset();
}
