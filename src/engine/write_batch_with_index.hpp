#pragma once

// WriteBatchWithIndex: a WriteBatch that can also be read.
//
// Next to the batch it keeps an ordered index of the keys it touches, so a
// reader can see the batch's own (uncommitted) updates layered over the
// database: GetFromBatchAndDB() for one key, NewIteratorWithBase() for a
// scan. Transactions (engine/transaction.hpp) are built on it.
//
// Per key the index keeps what the batch's updates add up to:
//   * the last Put, PutEntity or Delete of the key, if any, and
//   * the Merge operands that came after it (oldest first).
// Reading a key resolves that against the database only when it has to: a
// Put, PutEntity or Delete is the whole answer; operands with nothing under them in
// the batch are applied to the database's value with the merge operator.
//
// Range deletes can't be indexed per key, so the batch doesn't take them.
// Updates may go to several column families (each has its own index); the
// methods without a column family use the default one. Not thread-safe.

#include "engine/db.hpp"
#include "engine/db_iterator.hpp"
#include "engine/merge_operator.hpp"
#include "engine/write_batch.hpp"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

class WriteBatchWithIndex {
public:
    // What the batch says about one key.
    struct Entry {
        enum class Kind { kPut, kDelete, kMergeOnly };
        Kind kind = Kind::kMergeOnly;
        std::string value;                  // kPut (an entity's default column)
        std::optional<std::string> entity;  // kPut by PutEntity: the encoded columns
        std::vector<std::string> operands;  // after the Put/Delete, oldest first
    };
    // In the database's key order (see Options::comparator).
    using Index = std::map<std::string, Entry, sstable::UserKeyLess>;

    // `cmp` must be the database's comparator (Transaction passes it).
    explicit WriteBatchWithIndex(const sstable::Comparator* cmp = sstable::BytewiseComparator()) : cmp_(cmp) {}

    void Put(std::string_view key, std::string_view value) { Put(nullptr, key, value); }
    void Delete(std::string_view key) { Delete(nullptr, key); }
    void SingleDelete(std::string_view key) { SingleDelete(nullptr, key); }
    void Merge(std::string_view key, std::string_view operand) { Merge(nullptr, key, operand); }
    void PutEntity(std::string_view key, const WideColumns& columns) { PutEntity(nullptr, key, columns); }

    void Put(const ColumnFamilyHandle* cf, std::string_view key, std::string_view value) {
        batch_.Put(cf, key, value);
        Entry& e = IndexFor(cf)[std::string(key)];
        e.kind = Entry::Kind::kPut;
        e.value.assign(value);
        e.entity.reset();
        e.operands.clear();
    }

    // Reads through the index see the default column; GetEntityFromBatchAndDB
    // and the iterator's columns() see them all. Throws invalid_argument like
    // WriteBatch::PutEntity.
    void PutEntity(const ColumnFamilyHandle* cf, std::string_view key, const WideColumns& columns) {
        std::string encoded = EncodeWideColumns(columns);
        batch_.PutEntity(cf, key, columns);
        Entry& e = IndexFor(cf)[std::string(key)];
        e.kind = Entry::Kind::kPut;
        e.value.assign(DefaultColumnOf(encoded));
        e.entity = std::move(encoded);
        e.operands.clear();
    }

    void Delete(const ColumnFamilyHandle* cf, std::string_view key) {
        batch_.Delete(cf, key);
        Entry& e = IndexFor(cf)[std::string(key)];
        e.kind = Entry::Kind::kDelete;
        e.value.clear();
        e.entity.reset();
        e.operands.clear();
    }

    // Reads through the index see it as a Delete (see DB::SingleDelete).
    void SingleDelete(const ColumnFamilyHandle* cf, std::string_view key) {
        batch_.SingleDelete(cf, key);
        Entry& e = IndexFor(cf)[std::string(key)];
        e.kind = Entry::Kind::kDelete;
        e.value.clear();
        e.entity.reset();
        e.operands.clear();
    }

    void Merge(const ColumnFamilyHandle* cf, std::string_view key, std::string_view operand) {
        batch_.Merge(cf, key, operand);
        IndexFor(cf)[std::string(key)].operands.emplace_back(operand);  // a new entry starts as kMergeOnly
    }

    void Clear() {
        batch_.Clear();
        indexes_.clear();
    }

    [[nodiscard]] const WriteBatch& GetWriteBatch() const noexcept { return batch_; }
    // The index of one column family (null: the default one).
    [[nodiscard]] const Index& GetIndex(const ColumnFamilyHandle* cf = nullptr) const {
        static const Index kEmpty;
        auto it = indexes_.find(Id(cf));
        return it == indexes_.end() ? kEmpty : it->second;
    }
    [[nodiscard]] size_t Count() const noexcept { return batch_.Count(); }
    [[nodiscard]] bool Empty() const noexcept { return batch_.Empty(); }

    // The batch's entry for `key`, or null if it doesn't touch the key.
    [[nodiscard]] const Entry* Find(std::string_view key) const { return Find(nullptr, key); }
    [[nodiscard]] const Entry* Find(const ColumnFamilyHandle* cf, std::string_view key) const {
        const Index& index = GetIndex(cf);
        auto it = index.find(key);
        return it == index.end() ? nullptr : &it->second;
    }

    // Resolves `entry` over `base` (the value under the batch, or nullopt).
    // Throws MergeError if operands need a merge operator that is missing
    // or fails.
    static std::optional<std::string> Resolve(const Entry& entry, const std::optional<std::string>& base,
                                              const MergeOperator* merge_operator, std::string_view key) {
        const std::string* under = nullptr;
        switch (entry.kind) {
            case Entry::Kind::kPut:
                if (entry.operands.empty()) return entry.value;
                under = &entry.value;
                break;
            case Entry::Kind::kDelete:
                if (entry.operands.empty()) return std::nullopt;
                break;
            case Entry::Kind::kMergeOnly:
                if (base) under = &*base;
                break;
        }
        return ApplyMerge(merge_operator, key, under, entry.operands);
    }

    // `key` as the database would return it once this batch is written on
    // top of what `options` reads.
    [[nodiscard]] std::optional<std::string> GetFromBatchAndDB(const DB& db, const ReadOptions& options,
                                                               std::string_view key) const {
        return GetFromBatchAndDB(db, options, nullptr, key);
    }
    [[nodiscard]] std::optional<std::string> GetFromBatchAndDB(const DB& db, const ReadOptions& options,
                                                               ColumnFamilyHandle* cf, std::string_view key) const {
        const Entry* e = Find(cf, key);
        if (e == nullptr) return db.Get(options, cf, key);
        std::optional<std::string> base;
        if (e->kind == Entry::Kind::kMergeOnly) base = db.Get(options, cf, key);
        return Resolve(*e, base, db.MergeOperatorOf(cf).get(), key);
    }

    // The columns of `key` once this batch is written on top of what
    // `options` reads (see DB::GetEntity). A merge applies to the default
    // column and leaves a plain value, which reads as one default column.
    [[nodiscard]] std::optional<WideColumns> GetEntityFromBatchAndDB(const DB& db, const ReadOptions& options,
                                                                     ColumnFamilyHandle* cf,
                                                                     std::string_view key) const {
        const Entry* e = Find(cf, key);
        if (e == nullptr) return db.GetEntity(options, cf, key);
        if (e->kind == Entry::Kind::kPut && e->operands.empty() && e->entity) return DecodeWideColumns(*e->entity);
        std::optional<std::string> v = GetFromBatchAndDB(db, options, cf, key);
        if (!v) return std::nullopt;
        return WideColumns{{std::string(kDefaultWideColumnName), std::move(*v)}};
    }

    class Iterator;

    // An iterator over `base` with this batch's updates applied, within
    // [lower_bound, upper_bound) (the bounds `base` was created with). It
    // works on a copy of the index: updates made after this call don't show.
    [[nodiscard]] std::unique_ptr<Iterator> NewIteratorWithBase(std::unique_ptr<DBIterator> base,
                                                                const std::optional<std::string>& lower_bound,
                                                                const std::optional<std::string>& upper_bound,
                                                                std::shared_ptr<const MergeOperator> op,
                                                                const ColumnFamilyHandle* cf = nullptr) const;

private:
    static uint32_t Id(const ColumnFamilyHandle* cf) { return cf == nullptr ? kDefaultColumnFamilyId : cf->id(); }

    WriteBatch batch_;
    Index& IndexFor(const ColumnFamilyHandle* cf) {
        return indexes_.try_emplace(Id(cf), sstable::UserKeyLess{cmp_}).first->second;
    }

    const sstable::Comparator* cmp_;
    std::map<uint32_t, Index> indexes_;
};

// Merges a DBIterator with a batch's index (the batch wins on equal keys).
// Same interface as DBIterator.
class WriteBatchWithIndex::Iterator {
public:
    Iterator(std::unique_ptr<DBIterator> base, Index delta, std::shared_ptr<const MergeOperator> op)
        : base_(std::move(base)), delta_(std::move(delta)), op_(std::move(op)), cmp_(delta_.key_comp().cmp) {}

    [[nodiscard]] bool Valid() const noexcept { return valid_; }
    [[nodiscard]] std::string_view key() const { return key_; }
    [[nodiscard]] std::string_view value() const { return value_; }
    // All columns of the current entry (see DBIterator::columns()).
    [[nodiscard]] WideColumns columns() const {
        if (from_base_) return base_->columns();
        if (entity_) return DecodeWideColumns(*entity_);
        return {{std::string(kDefaultWideColumnName), value_}};
    }

    void SeekToFirst() {
        base_->SeekToFirst();
        d_ = delta_.begin();
        ResolveForward();
    }
    void SeekToLast() {
        base_->SeekToLast();
        d_ = delta_.empty() ? delta_.end() : std::prev(delta_.end());
        d_backward_end_ = delta_.empty();
        ResolveBackward();
    }
    // First key >= target.
    void Seek(std::string_view target) {
        base_->Seek(target);
        d_ = delta_.lower_bound(target);
        ResolveForward();
    }
    // Last key <= target.
    void SeekForPrev(std::string_view target) {
        base_->SeekForPrev(target);
        PositionDeltaAtOrBefore(target, /*inclusive=*/true);
        ResolveBackward();
    }
    void Next() {
        const std::string current = key_;
        if (!forward_) {
            base_->Seek(current);
        }
        while (base_->Valid() && Compare(base_->key(), current) <= 0) base_->Next();
        d_ = delta_.upper_bound(current);
        ResolveForward();
    }
    void Prev() {
        const std::string current = key_;
        if (forward_) {
            base_->SeekForPrev(current);
        }
        while (base_->Valid() && Compare(base_->key(), current) >= 0) base_->Prev();
        PositionDeltaAtOrBefore(current, /*inclusive=*/false);
        ResolveBackward();
    }

private:
    [[nodiscard]] int Compare(std::string_view a, std::string_view b) const {
        return sstable::CompareUserKeys(cmp_, a, b);
    }

    // d_ = last entry <= (or <) target; "none" is d_backward_end_.
    void PositionDeltaAtOrBefore(std::string_view target, bool inclusive) {
        auto it = inclusive ? delta_.upper_bound(target) : delta_.lower_bound(target);
        if (it == delta_.begin()) {
            d_ = delta_.end();
            d_backward_end_ = true;
        } else {
            d_ = std::prev(it);
            d_backward_end_ = false;
        }
    }

    // From the current positions (base at its first key >= the target, d_
    // likewise), finds the first key that exists after the batch is applied.
    void ResolveForward() {
        forward_ = true;
        for (;;) {
            const bool has_base = base_->Valid();
            const bool has_delta = d_ != delta_.end();
            if (!has_base && !has_delta) {
                valid_ = false;
                return;
            }
            if (has_delta && (!has_base || Compare(d_->first, base_->key()) <= 0)) {
                const bool same = has_base && base_->key() == d_->first;
                if (Take(*d_, same)) return;
                ++d_;  // deleted by the batch
                if (same) base_->Next();
                continue;
            }
            TakeBase();
            return;
        }
    }

    void ResolveBackward() {
        forward_ = false;
        for (;;) {
            const bool has_base = base_->Valid();
            const bool has_delta = !d_backward_end_ && d_ != delta_.end();
            if (!has_base && !has_delta) {
                valid_ = false;
                return;
            }
            if (has_delta && (!has_base || Compare(d_->first, base_->key()) >= 0)) {
                const bool same = has_base && base_->key() == d_->first;
                if (Take(*d_, same)) return;
                if (d_ == delta_.begin()) {
                    d_backward_end_ = true;
                } else {
                    --d_;
                }
                if (same) base_->Prev();
                continue;
            }
            TakeBase();
            return;
        }
    }

    // Positions on a batch entry; false if the batch deletes the key.
    bool Take(const Index::value_type& entry, bool base_has_key) {
        std::optional<std::string> base;
        if (base_has_key && entry.second.kind == Entry::Kind::kMergeOnly) base.emplace(base_->value());
        std::optional<std::string> v = Resolve(entry.second, base, op_.get(), entry.first);
        if (!v) return false;
        key_ = entry.first;
        value_ = std::move(*v);
        const Entry& e = entry.second;
        if (e.kind == Entry::Kind::kPut && e.operands.empty() && e.entity) {
            entity_ = e.entity;
        } else {
            entity_.reset();
        }
        from_base_ = false;
        valid_ = true;
        return true;
    }

    void TakeBase() {
        key_.assign(base_->key());
        value_.assign(base_->value());
        entity_.reset();
        from_base_ = true;
        valid_ = true;
    }

    std::unique_ptr<DBIterator> base_;
    Index delta_;
    std::shared_ptr<const MergeOperator> op_;
    const sstable::Comparator* cmp_;
    Index::const_iterator d_ = delta_.end();
    bool d_backward_end_ = false;  // backward: no batch entry left
    bool forward_ = true;
    bool valid_ = false;
    std::string key_;
    std::string value_;
    std::optional<std::string> entity_;  // the batch's entity at the current key
    bool from_base_ = false;             // the current entry is base_'s
};

inline std::unique_ptr<WriteBatchWithIndex::Iterator> WriteBatchWithIndex::NewIteratorWithBase(
        std::unique_ptr<DBIterator> base, const std::optional<std::string>& lower_bound,
        const std::optional<std::string>& upper_bound, std::shared_ptr<const MergeOperator> op,
        const ColumnFamilyHandle* cf) const {
    const Index& index = GetIndex(cf);
    Index delta(sstable::UserKeyLess{cmp_});
    auto it = lower_bound ? index.lower_bound(*lower_bound) : index.begin();
    for (; it != index.end() && (!upper_bound || sstable::CompareUserKeys(cmp_, it->first, *upper_bound) < 0); ++it) {
        delta.insert(*it);
    }
    return std::make_unique<Iterator>(std::move(base), std::move(delta), std::move(op));
}
