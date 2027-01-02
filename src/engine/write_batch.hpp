#pragma once

// WriteBatch: several Puts, Deletes, DeleteRanges (and Merges) applied
// atomically by DB::Write().
//
// All of a batch's updates get consecutive sequence numbers, go to the WAL
// as one checksummed record, and become visible to readers together: after
// a crash, recovery replays either the whole batch or none of it. Within a
// batch, a later update of a key wins over an earlier one.
//
// A batch may update several column families (engine/column_family.hpp);
// it is atomic across all of them.
//
// Encoding (rep_), one entry per update, in order:
//   type (1 byte: ValueType) | key_len (fixed32) | key | val_len (fixed32) | value
// or, for a column family other than the default one:
//   0x80 | type (1) | column family id (fixed32) | key_len | key | val_len | value
// Deletes carry an empty value; a DeleteRange stores begin as the key and
// end as the value. The same bytes follow the batch header in a
// WAL batch record (see wal_format.hpp). A batch that only touches the
// default column family is encoded exactly as before column families
// existed.

#include "engine/coding.hpp"
#include "engine/column_family.hpp"
#include "engine/internal_key.hpp"
#include "engine/wide_columns.hpp"

#include <algorithm>
#include <vector>

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

// Marks an entry of a column family other than the default one.
inline constexpr uint8_t kColumnFamilyEntryFlag = 0x80;

class WriteBatch {
public:
    // Bytes one entry adds besides its key and value (default column
    // family; other column families add 4 more).
    static constexpr size_t kEntryOverhead = 1 + 4 + 4;

    void Put(std::string_view key, std::string_view value) { Add(0, ValueType::kTypeValue, key, value); }
    void Delete(std::string_view key) { Add(0, ValueType::kTypeDeletion, key, {}); }
    // See DB::PutEntity.
    void PutEntity(std::string_view key, const WideColumns& columns) { PutEntity(nullptr, key, columns); }
    void PutEntity(const ColumnFamilyHandle* cf, std::string_view key, const WideColumns& columns) {
        Add(Id(cf), ValueType::kTypeWideColumnEntity, key, EncodeWideColumns(columns));
    }
    // See DB::SingleDelete.
    void SingleDelete(std::string_view key) { Add(0, ValueType::kTypeSingleDeletion, key, {}); }
    // A merge operand for `key` (see DB::Merge).
    void Merge(std::string_view key, std::string_view operand) { Add(0, ValueType::kTypeMerge, key, operand); }
    // Deletes every key in [begin, end). A batch doesn't know the key order
    // (see Options::comparator), so it can't check the range: one that is
    // empty or reversed in the database's order deletes nothing
    // (DB::DeleteRange throws std::invalid_argument for begin > end).
    void DeleteRange(std::string_view begin, std::string_view end) {
        Add(0, ValueType::kTypeRangeDeletion, begin, end);
    }

    // The same, in column family `cf` (null = the default one).
    void Put(const ColumnFamilyHandle* cf, std::string_view key, std::string_view value) {
        Add(Id(cf), ValueType::kTypeValue, key, value);
    }
    void Delete(const ColumnFamilyHandle* cf, std::string_view key) { Add(Id(cf), ValueType::kTypeDeletion, key, {}); }
    void SingleDelete(const ColumnFamilyHandle* cf, std::string_view key) {
        Add(Id(cf), ValueType::kTypeSingleDeletion, key, {});
    }
    void Merge(const ColumnFamilyHandle* cf, std::string_view key, std::string_view operand) {
        Add(Id(cf), ValueType::kTypeMerge, key, operand);
    }
    void DeleteRange(const ColumnFamilyHandle* cf, std::string_view begin, std::string_view end) {
        Add(Id(cf), ValueType::kTypeRangeDeletion, begin, end);
    }

    // User-defined timestamps (see DB::Put with a timestamp): `key` as of
    // timestamp `ts`.
    void Put(const ColumnFamilyHandle* cf, std::string_view key, uint64_t ts, std::string_view value) {
        Put(cf, WithTimestamp(key, ts), value);
    }
    void Delete(const ColumnFamilyHandle* cf, std::string_view key, uint64_t ts) {
        Delete(cf, WithTimestamp(key, ts));
    }
    void Merge(const ColumnFamilyHandle* cf, std::string_view key, uint64_t ts, std::string_view operand) {
        Merge(cf, WithTimestamp(key, ts), operand);
    }
    // Deletes every version with a timestamp <= ts of the keys in
    // [begin, end) (keys without timestamps), as seen by reads at ts or later.
    void DeleteRange(const ColumnFamilyHandle* cf, std::string_view begin, std::string_view end, uint64_t ts) {
        DeleteRange(cf, WithTimestamp(begin, ts), WithTimestamp(end, UINT64_MAX));
    }
    static std::string WithTimestamp(std::string_view key, uint64_t ts) {
        std::string out(key);
        out += sstable::EncodeTimestamp(ts);
        return out;
    }

    // A copy with `ts` appended to every key (for batches built without
    // timestamps, such as a transaction's, committed at one timestamp).
    [[nodiscard]] WriteBatch WithTimestamps(uint64_t ts) const {
        WriteBatch out;
        ForEach([&](uint32_t cf, ValueType type, std::string_view key, std::string_view value) {
            out.Add(cf, type, WithTimestamp(key, ts), value);
        });
        return out;
    }

    // Adds one update by column family id (for replaying and rebuilding
    // batches; prefer the methods above).
    void Add(uint32_t column_family, ValueType type, std::string_view key, std::string_view value) {
        if (key.size() > UINT32_MAX || value.size() > UINT32_MAX) {
            throw std::invalid_argument("key or value larger than 4 GiB");
        }
        if (column_family == kDefaultColumnFamilyId) {
            rep_.push_back(static_cast<char>(static_cast<uint8_t>(type)));
        } else {
            rep_.push_back(static_cast<char>(kColumnFamilyEntryFlag | static_cast<uint8_t>(type)));
            coding::PutFixed32(rep_, column_family);
            NoteColumnFamily(column_family);
        }
        coding::PutFixed32(rep_, static_cast<uint32_t>(key.size()));
        rep_.append(key);
        coding::PutFixed32(rep_, static_cast<uint32_t>(value.size()));
        rep_.append(value);
        ++count_;
    }

    void Clear() {
        rep_.clear();
        count_ = 0;
        column_families_.clear();
    }

    // Appends every update of `other`, after the ones already here.
    void Append(const WriteBatch& other) {
        rep_.append(other.rep_);
        count_ += other.count_;
        for (uint32_t cf : other.column_families_) NoteColumnFamily(cf);
    }

    // The column families other than the default one that the batch
    // updates, ascending.
    [[nodiscard]] const std::vector<uint32_t>& ColumnFamilies() const noexcept { return column_families_; }

    [[nodiscard]] size_t Count() const noexcept { return count_; }
    [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
    // Encoded size: what the batch adds to a WAL record.
    [[nodiscard]] size_t ApproximateSize() const noexcept { return rep_.size(); }
    [[nodiscard]] const std::string& Rep() const noexcept { return rep_; }

    // A batch from entries encoded as Rep() returns them; they must be well
    // formed (the WAL reader checks them before handing them out).
    static WriteBatch FromRep(std::string rep) {
        WriteBatch b;
        b.rep_ = std::move(rep);
        b.ForEach([&](uint32_t cf, ValueType, std::string_view, std::string_view) {
            ++b.count_;
            if (cf != kDefaultColumnFamilyId) b.NoteColumnFamily(cf);
        });
        return b;
    }

    // Calls fn(column_family_id, type, key, value) for each update, in order.
    template <typename Fn>
    void ForEach(Fn&& fn) const {
        std::string_view in = rep_;
        while (!in.empty()) {
            const auto raw = static_cast<uint8_t>(in[0]);
            in.remove_prefix(1);
            uint32_t cf = kDefaultColumnFamilyId;
            if ((raw & kColumnFamilyEntryFlag) != 0) {
                cf = coding::DecodeFixed32(in.data());
                in.remove_prefix(4);
            }
            const auto type = static_cast<ValueType>(raw & ~kColumnFamilyEntryFlag);
            const uint32_t key_len = coding::DecodeFixed32(in.data());
            in.remove_prefix(4);
            const std::string_view key = in.substr(0, key_len);
            in.remove_prefix(key_len);
            const uint32_t val_len = coding::DecodeFixed32(in.data());
            in.remove_prefix(4);
            const std::string_view value = in.substr(0, val_len);
            in.remove_prefix(val_len);
            fn(cf, type, key, value);
        }
    }

private:
    static uint32_t Id(const ColumnFamilyHandle* cf) { return cf == nullptr ? kDefaultColumnFamilyId : cf->id(); }
    void NoteColumnFamily(uint32_t cf) {
        auto it = std::lower_bound(column_families_.begin(), column_families_.end(), cf);
        if (it == column_families_.end() || *it != cf) column_families_.insert(it, cf);
    }

    std::string rep_;
    size_t count_ = 0;
    std::vector<uint32_t> column_families_;
};
