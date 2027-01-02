#pragma once

// Iterators over encoded internal keys (see table/format.hpp), and a k-way
// merge of several of them.
//
// Every iterator yields entries in internal-key order: user key ascending,
// then sequence number descending, so for each user key the newest version
// comes first. Compaction and DB range scans (engine/db_iterator.hpp) are
// built on top of MergingIterator.

#include "table/format.hpp"
#include "table/table.hpp"

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sstable {

class InternalIterator {
public:
    virtual ~InternalIterator() = default;

    [[nodiscard]] virtual bool Valid() const = 0;
    virtual void SeekToFirst() = 0;
    // Positions at the first entry whose internal key >= `internal_key`.
    virtual void Seek(std::string_view internal_key) = 0;
    // Positions at the last entry.
    virtual void SeekToLast() = 0;
    // Requires Valid().
    virtual void Next() = 0;
    // Requires Valid(). Becomes invalid when moving before the first entry.
    virtual void Prev() = 0;
    // Requires Valid(). The views stay valid until the iterator moves.
    [[nodiscard]] virtual std::string_view key() const = 0;
    [[nodiscard]] virtual std::string_view value() const = 0;

    // Prefix seek hint (ReadOptions::prefix_same_as_start): until the next
    // call, only user keys that start with `prefix` matter, so the iterator
    // may hide whole tables whose bloom filter says they hold none. Hiding is
    // consistent across every positioning call (a hidden table is simply not
    // there), which keeps a MergingIterator's direction switches correct.
    // nullopt restores the full view. Invalidates the position: call a
    // Seek* next.
    virtual void SetPrefix(const std::optional<std::string>& /*prefix*/) {}
};

// Iterates one table. Holds a reference to the table, so the table (and its
// open file) stays alive while the iterator does, even if the table has been
// removed from the database in the meantime. `fill_cache` = false reads
// through the block cache without adding to it (compactions, bulk scans).
class TableIterator final : public InternalIterator {
public:
    // `readahead_size`: see Table::Iterator.
    explicit TableIterator(std::shared_ptr<const Table> table, bool fill_cache = true,
                           RateLimiter* limiter = nullptr, size_t readahead_size = 0)
        : table_(std::move(table)), it_(table_->NewIterator(fill_cache, limiter, readahead_size)) {}

    [[nodiscard]] bool Valid() const override { return !hidden_ && it_.Valid(); }
    void SeekToFirst() override {
        if (!hidden_) it_.SeekToFirst();
    }
    void Seek(std::string_view internal_key) override {
        if (!hidden_) it_.Seek(internal_key);
    }
    void SeekToLast() override {
        if (!hidden_) it_.SeekToLast();
    }
    void Next() override { it_.Next(); }
    void Prev() override { it_.Prev(); }
    [[nodiscard]] std::string_view key() const override { return it_.key(); }
    [[nodiscard]] std::string_view value() const override { return it_.value(); }
    void SetPrefix(const std::optional<std::string>& prefix) override {
        hidden_ = prefix && !table_->PrefixMayMatch(*prefix);
    }

private:
    std::shared_ptr<const Table> table_;
    Table::Iterator it_;
    bool hidden_ = false;  // the prefix filter says this table can't help
};

// Merges sorted children into one sorted stream.
//
// Moving forward, the current entry is the smallest key among the children
// and Next() advances only that child; moving backward, it is the largest
// and Prev() moves only that child back. Switching direction re-positions
// every other child relative to the current key. Children are scanned
// linearly to find the smallest/largest key: with the handful of inputs a
// compaction or a read has (tens at most) that is as fast as a heap and much
// simpler.
//
// Two children never hold the same internal key, because every write gets a
// unique sequence number. If they did, the child added first would win.
class MergingIterator final : public InternalIterator {
public:
    explicit MergingIterator(std::vector<std::unique_ptr<InternalIterator>> children,
                             const Comparator* cmp = BytewiseComparator())
        : children_(std::move(children)), cmp_(cmp) {}

    [[nodiscard]] bool Valid() const override { return current_ != nullptr; }

    void SeekToFirst() override {
        for (auto& child : children_) child->SeekToFirst();
        direction_ = kForward;
        FindSmallest();
    }

    void SeekToLast() override {
        for (auto& child : children_) child->SeekToLast();
        direction_ = kReverse;
        FindLargest();
    }

    void Seek(std::string_view internal_key) override {
        for (auto& child : children_) child->Seek(internal_key);
        direction_ = kForward;
        FindSmallest();
    }

    void Next() override {
        if (direction_ != kForward) {
            // Other children sit before the current key; move each to its
            // first entry after it.
            const std::string target(key());
            for (auto& child : children_) {
                if (child.get() == current_) continue;
                child->Seek(target);
                if (child->Valid() && CompareInternalKeys(cmp_, child->key(), target) == 0) child->Next();
            }
            direction_ = kForward;
        }
        current_->Next();
        FindSmallest();
    }

    void Prev() override {
        if (direction_ != kReverse) {
            // Other children sit after the current key; move each to its
            // last entry before it.
            const std::string target(key());
            for (auto& child : children_) {
                if (child.get() == current_) continue;
                child->Seek(target);
                if (child->Valid()) {
                    child->Prev();
                } else {
                    child->SeekToLast();
                }
            }
            direction_ = kReverse;
        }
        current_->Prev();
        FindLargest();
    }

    [[nodiscard]] std::string_view key() const override { return current_->key(); }
    [[nodiscard]] std::string_view value() const override { return current_->value(); }
    void SetPrefix(const std::optional<std::string>& prefix) override {
        for (auto& child : children_) child->SetPrefix(prefix);
        current_ = nullptr;
    }

private:
    enum Direction { kForward, kReverse };

    void FindSmallest() {
        current_ = nullptr;
        for (auto& child : children_) {
            if (child->Valid() && (current_ == nullptr || CompareInternalKeys(cmp_, child->key(), current_->key()) < 0)) {
                current_ = child.get();
            }
        }
    }

    void FindLargest() {
        current_ = nullptr;
        for (auto it = children_.rbegin(); it != children_.rend(); ++it) {
            auto& child = *it;
            if (child->Valid() && (current_ == nullptr || CompareInternalKeys(cmp_, child->key(), current_->key()) > 0)) {
                current_ = child.get();
            }
        }
    }

    std::vector<std::unique_ptr<InternalIterator>> children_;
    const Comparator* cmp_;
    InternalIterator* current_ = nullptr;
    Direction direction_ = kForward;
};

}  // namespace sstable
