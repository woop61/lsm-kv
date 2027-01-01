#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <cstring>
#include <compare>

#include "table/comparator.hpp"

enum class ValueType : uint8_t {
    kTypeDeletion = 0x00,
    kTypeValue = 0x01,
    // A merge operand (DB::Merge): combined with older versions of the key
    // by the MergeOperator on read and during compaction.
    kTypeMerge = 0x02,
    // A range tombstone [key, value) (DB::DeleteRange). Lives in WAL batches,
    // the memtable's range tombstone list and a table's range deletion
    // block, never among a table's point entries. Also used, with
    // kMaxSequenceNumber, for the "largest key" of a table whose range
    // tombstones end at that (exclusive) user key: see version.hpp.
    kTypeRangeDeletion = 0x0F,
    // A value kept in a blob file: the entry's value is an encoded
    // blob::BlobIndex (see engine/blob.hpp). Only in tables, written by
    // flushes and compactions; never in a write batch, WAL or memtable.
    kTypeBlobIndex = 0x03,
    // A tombstone for a key that is only ever Put and SingleDeleted, one put
    // per tombstone (DB::SingleDelete): it and the put it deletes cancel out
    // as soon as a compaction sees both in one snapshot stripe, instead of
    // the tombstone travelling down to the last level (see KeyCompactor).
    // Readers treat it like kTypeDeletion. Builds older than it reject WALs
    // and tables holding it.
    kTypeSingleDeletion = 0x07,
    // A wide-column entity (DB::PutEntity): the value encodes named columns
    // (engine/wide_columns.hpp). Reads that want one value see its default
    // column. Builds older than it reject WALs and tables holding it.
    kTypeWideColumnEntity = 0x08,  // below kValueTypeForSeek, like every type
};

// Point tombstones: kTypeDeletion and kTypeSingleDeletion.
inline constexpr bool IsPointDeletion(ValueType t) {
    return t == ValueType::kTypeDeletion || t == ValueType::kTypeSingleDeletion;
}

// The type to seek with: among entries with the same user key and sequence
// number the highest type sorts first, so (key, seq, kValueTypeForSeek) is
// the first internal key of `key` visible at snapshot `seq`.
inline constexpr ValueType kValueTypeForSeek = ValueType::kTypeRangeDeletion;

// Types a table entry may carry: the write types plus blob indexes.
inline bool IsKnownTableValueType(uint8_t raw) {
    return raw <= static_cast<uint8_t>(ValueType::kTypeBlobIndex) ||
           raw == static_cast<uint8_t>(ValueType::kTypeSingleDeletion) ||
           raw == static_cast<uint8_t>(ValueType::kTypeWideColumnEntity) ||
           raw == static_cast<uint8_t>(ValueType::kTypeRangeDeletion);
}

// Types a write batch / WAL record may carry.
inline bool IsKnownValueType(uint8_t raw) {
    return raw == static_cast<uint8_t>(ValueType::kTypeDeletion) ||
           raw == static_cast<uint8_t>(ValueType::kTypeValue) ||
           raw == static_cast<uint8_t>(ValueType::kTypeMerge) ||
           raw == static_cast<uint8_t>(ValueType::kTypeSingleDeletion) ||
           raw == static_cast<uint8_t>(ValueType::kTypeWideColumnEntity) ||
           raw == static_cast<uint8_t>(ValueType::kTypeRangeDeletion);
}

using SequenceNumber = uint64_t;

// Largest sequence number usable by a write; reads with this snapshot see everything.
inline constexpr SequenceNumber kMaxSequenceNumber = (SequenceNumber{1} << 56) - 1;

class InternalKey {
public:
    InternalKey() : sequence_number_(0), type_(ValueType::kTypeValue) {}

    InternalKey(std::string_view user_key,
                SequenceNumber seq,
                ValueType type) :
                user_key_(user_key),
                sequence_number_(seq),
                type_(type) {}

    [[nodiscard]] std::string_view user_key() const noexcept { return user_key_; }
    [[nodiscard]] SequenceNumber sequence_number() const noexcept { return sequence_number_; }
    [[nodiscard]] ValueType type() const noexcept { return type_; }

    // The bytewise order only (tests); the engine compares through
    // InternalKeyLess, which follows Options::comparator:
    // 1. user_key in ascending order
    // 2. sequence_number in descending order (more recent entries come first)
    // 3. type in descending order (same rule as LevelDB's packed seq|type tag),
    //    so the order is total and consistent with operator==.
    bool operator<(const InternalKey& other) const {
        if (user_key_ != other.user_key_) {
            return user_key_ < other.user_key_;
        }
        if (sequence_number_ != other.sequence_number_) {
            return sequence_number_ > other.sequence_number_;
        }
        return static_cast<uint8_t>(type_) > static_cast<uint8_t>(other.type_);
    }

    bool operator==(const InternalKey& other) const {
        return user_key_ == other.user_key_ &&
               sequence_number_ == other.sequence_number_ &&
               type_ == other.type_;
    }

private:
    std::string user_key_;
    SequenceNumber sequence_number_;
    ValueType type_;
};

// InternalKey order under a user-key comparator (null: bytewise, the same
// as InternalKey::operator<).
struct InternalKeyLess {
    const sstable::Comparator* cmp = nullptr;
    bool operator()(const InternalKey& a, const InternalKey& b) const {
        const int r = sstable::CompareUserKeys(cmp, a.user_key(), b.user_key());
        if (r != 0) return r < 0;
        if (a.sequence_number() != b.sequence_number()) return a.sequence_number() > b.sequence_number();
        return static_cast<uint8_t>(a.type()) > static_cast<uint8_t>(b.type());
    }
};
