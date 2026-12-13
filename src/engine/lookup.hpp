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
//   * a value or a point tombstone ends the search.
//
// Range tombstones only ever cover older data in the same or *older*
// sources: a table's key range includes its tombstones (see
// version.hpp), so compaction moves a tombstone together with every older
// version it covers. Once a source has a tombstone covering the key, older
// sources can't hold anything newer than it, and the search stops there.

#include "engine/internal_key.hpp"

#include <optional>
#include <string>
#include <string_view>

class LookupState {
public:
    LookupState(std::string_view key, SequenceNumber snapshot) : key_(key), snapshot_(snapshot) {}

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
            case ValueType::kTypeDeletion:
                return Finish(std::nullopt);
            default:
                return Finish(std::nullopt);  // not a point entry; never stored
        }
    }

    // Called after each source: a tombstone covering the key in this
    // source hides everything in older ones (see the header comment).
    // Returns true once the answer is known.
    bool EndSource() {
        if (!done_ && covering_ > 0) return Finish(std::nullopt);
        return done_;
    }

    // The value, or nullopt if the key does not exist (or is deleted).
    [[nodiscard]] std::optional<std::string> Result() const { return result_; }

private:
    bool Finish(std::optional<std::string> result) {
        result_ = std::move(result);
        done_ = true;
        return true;
    }

    std::string_view key_;
    SequenceNumber snapshot_;
    SequenceNumber covering_ = 0;
    bool done_ = false;
    std::optional<std::string> result_;
};
