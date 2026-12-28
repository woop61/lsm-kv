#pragma once

// Point lookups across the sources of a read: memtables (newest first),
// then the tables of the current Version (level 0 newest first, then one
// table per deeper level).
//
// A LookupState is fed each source's range tombstone coverage and then the
// source's versions of the key, newest first, until it has its answer:
//
//   * a version older than a range tombstone that covers the key (and that
//     the reader can see) is deleted, and so is everything older;
//   * a value or a point tombstone ends the search;
//   * merge operands are collected (newest first) until one of the above
//     (or the end of the data) supplies their base, then combined by the
//     MergeOperator.
//
// Range tombstones only ever cover older data in the same or *older*
// sources: a table's key range includes its tombstones (see
// version.hpp), so compaction moves a tombstone together with every older
// version it covers. Once a source has a tombstone covering the key, older
// sources can't hold anything newer than it, and the search stops there.

#include "engine/internal_key.hpp"
#include "engine/merge_operator.hpp"
#include "engine/wide_columns.hpp"

#include <functional>
#include <stdexcept>

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

class LookupState {
public:
    // `resolve_blob` reads a value kept in a blob file: (user key, encoded
    // blob index) -> value (see engine/blob.hpp).
    using BlobResolver = std::function<std::string(std::string_view, std::string_view)>;

    LookupState(std::string_view key, SequenceNumber snapshot, const MergeOperator* merge_operator = nullptr,
                const BlobResolver* resolve_blob = nullptr)
        : key_(key), snapshot_(snapshot), merge_operator_(merge_operator), resolve_blob_(resolve_blob) {}

    [[nodiscard]] std::string_view key() const noexcept { return key_; }
    [[nodiscard]] SequenceNumber snapshot() const noexcept { return snapshot_; }
    [[nodiscard]] bool done() const noexcept { return done_; }

    // The newest range tombstone seq (<= snapshot) of the next source that
    // covers the key, 0 if none. Call before feeding that source's versions.
    void AddCoveringTombstone(SequenceNumber seq) {
        if (seq > covering_) covering_ = seq;
    }

    // One version of the key from the current source, newest first, with
    // sequence <= snapshot. Returns true once the answer is known.
    bool AddVersion(ValueType type, SequenceNumber seq, std::string_view value) {
        if (seq < covering_) return Finish(std::nullopt);  // range-deleted
        switch (type) {
            case ValueType::kTypeValue:
                return Finish(std::string(value));
            case ValueType::kTypeBlobIndex:
                if (resolve_blob_ == nullptr || !*resolve_blob_) {
                    throw std::logic_error("blob index without a blob resolver");
                }
                return Finish((*resolve_blob_)(key_, value));
            case ValueType::kTypeWideColumnEntity:
                // Merge operands apply to the default column (and the
                // result is a plain value); alone, the whole entity is kept.
                if (operands_.empty()) entity_.emplace(value);
                return Finish(DefaultColumnOf(value));
            case ValueType::kTypeMerge:
                operands_.emplace_back(value);
                return false;
            default:
                return Finish(std::nullopt);  // a point tombstone
        }
    }

    // Called after each source: a tombstone covering the key in this
    // source hides everything in older ones (see the header comment).
    // Returns true once the answer is known.
    bool EndSource() {
        if (!done_ && covering_ > 0) return Finish(std::nullopt);
        return done_;
    }

    // After the last source: merge operands with no base found anywhere
    // are combined with "no value".
    void Finalize() {
        if (!done_ && !operands_.empty()) Finish(std::nullopt);
    }

    // The value, or nullopt if the key does not exist (or is deleted).
    [[nodiscard]] std::optional<std::string> Result() const { return result_; }

    // The encoded entity, when the result is a wide-column entity's default
    // column (no merge operands on top of it).
    [[nodiscard]] const std::optional<std::string>& Entity() const { return entity_; }

    // Keep merge operands as they are instead of merging them (for
    // DB::GetMergeOperands): Result() is then the base value alone.
    void KeepOperands() { keep_operands_ = true; }
    // The operands found, oldest first (with KeepOperands()).
    [[nodiscard]] const std::vector<std::string>& Operands() const { return operands_; }
    // Whether anything was found: a value, an entity or operands.
    [[nodiscard]] bool Found() const { return result_.has_value() || !operands_.empty(); }

private:
    // `base`: the value the collected merge operands (if any) apply to.
    bool Finish(std::optional<std::string> base) {
        if (operands_.empty()) {
            result_ = std::move(base);
        } else if (keep_operands_) {
            std::reverse(operands_.begin(), operands_.end());  // oldest first
            result_ = std::move(base);
        } else {
            std::reverse(operands_.begin(), operands_.end());  // oldest first
            result_ = ApplyMerge(merge_operator_, key_, base ? &*base : nullptr, operands_);
        }
        done_ = true;
        return true;
    }

    std::string_view key_;
    SequenceNumber snapshot_;
    const MergeOperator* merge_operator_;
    const BlobResolver* resolve_blob_;
    std::vector<std::string> operands_;  // newest first
    SequenceNumber covering_ = 0;
    bool done_ = false;
    bool keep_operands_ = false;
    std::optional<std::string> result_;
    std::optional<std::string> entity_;
};
