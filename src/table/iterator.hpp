#pragma once

// Iterators over encoded internal keys (see table/format.hpp), and a k-way
// merge of several of them.
//
// Every iterator yields entries in internal-key order: user key ascending,
// then sequence number descending, so for each user key the newest version
// comes first. Compaction and (later) DB range scans are built on top of
// MergingIterator.

#include "table/format.hpp"
#include "table/table.hpp"

#include <cstddef>
#include <memory>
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
    // Requires Valid().
    virtual void Next() = 0;
    // Requires Valid(). The views stay valid until the iterator moves.
    [[nodiscard]] virtual std::string_view key() const = 0;
    [[nodiscard]] virtual std::string_view value() const = 0;
};

// Iterates one table. Holds a reference to the table, so the table (and its
// open file) stays alive while the iterator does, even if the table has been
// removed from the database in the meantime.
class TableIterator final : public InternalIterator {
public:
    explicit TableIterator(std::shared_ptr<const Table> table)
        : table_(std::move(table)), it_(table_->NewIterator()) {}

    [[nodiscard]] bool Valid() const override { return it_.Valid(); }
    void SeekToFirst() override { it_.SeekToFirst(); }
    void Seek(std::string_view internal_key) override { it_.Seek(internal_key); }
    void Next() override { it_.Next(); }
    [[nodiscard]] std::string_view key() const override { return it_.key(); }
    [[nodiscard]] std::string_view value() const override { return it_.value(); }

private:
    std::shared_ptr<const Table> table_;
    Table::Iterator it_;
};

// Merges sorted children into one sorted stream.
//
// The current entry is the smallest key among the children; Next() advances
// only that child. Children are scanned linearly to find the smallest key:
// with the handful of inputs a compaction or a read has (tens at most) that
// is as fast as a heap and much simpler.
//
// Two children never hold the same internal key, because every write gets a
// unique sequence number. If they did, the child added first would win.
class MergingIterator final : public InternalIterator {
public:
    explicit MergingIterator(std::vector<std::unique_ptr<InternalIterator>> children)
        : children_(std::move(children)) {}

    [[nodiscard]] bool Valid() const override { return current_ != nullptr; }

    void SeekToFirst() override {
        for (auto& child : children_) child->SeekToFirst();
        FindSmallest();
    }

    void Seek(std::string_view internal_key) override {
        for (auto& child : children_) child->Seek(internal_key);
        FindSmallest();
    }

    void Next() override {
        current_->Next();
        FindSmallest();
    }

    [[nodiscard]] std::string_view key() const override { return current_->key(); }
    [[nodiscard]] std::string_view value() const override { return current_->value(); }

private:
    void FindSmallest() {
        current_ = nullptr;
        for (auto& child : children_) {
            if (child->Valid() && (current_ == nullptr || CompareInternalKeys(child->key(), current_->key()) < 0)) {
                current_ = child.get();
            }
        }
    }

    std::vector<std::unique_ptr<InternalIterator>> children_;
    InternalIterator* current_ = nullptr;
};

}  // namespace sstable
