#pragma once

// WriteBatch: several Puts, Deletes, DeleteRanges (and Merges) applied
// atomically by DB::Write().
//
// All of a batch's updates get consecutive sequence numbers, go to the WAL
// as one checksummed record, and become visible to readers together: after
// a crash, recovery replays either the whole batch or none of it. Within a
// batch, a later update of a key wins over an earlier one.
//
// Encoding (rep_), one entry per update, in order:
//   type (1 byte: ValueType) | key_len (fixed32) | key | val_len (fixed32) | value
// Deletes carry an empty value; a DeleteRange stores begin as the key and
// end as the value. The same bytes follow the batch header in a
// WAL batch record (see wal_format.hpp).

#include "engine/coding.hpp"
#include "engine/internal_key.hpp"

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

class WriteBatch {
public:
    // Bytes one entry adds besides its key and value.
    static constexpr size_t kEntryOverhead = 1 + 4 + 4;

    void Put(std::string_view key, std::string_view value) { Add(ValueType::kTypeValue, key, value); }
    void Delete(std::string_view key) { Add(ValueType::kTypeDeletion, key, {}); }
    // A merge operand for `key` (see DB::Merge).
    void Merge(std::string_view key, std::string_view operand) { Add(ValueType::kTypeMerge, key, operand); }
    // Deletes every key in [begin, end). Throws std::invalid_argument if
    // begin > end; an empty range (begin == end) deletes nothing.
    void DeleteRange(std::string_view begin, std::string_view end) {
        if (begin > end) throw std::invalid_argument("DeleteRange: begin > end");
        Add(ValueType::kTypeRangeDeletion, begin, end);
    }

    void Clear() {
        rep_.clear();
        count_ = 0;
    }

    // Appends every update of `other`, after the ones already here.
    void Append(const WriteBatch& other) {
        rep_.append(other.rep_);
        count_ += other.count_;
    }

    [[nodiscard]] size_t Count() const noexcept { return count_; }
    [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
    // Encoded size: what the batch adds to a WAL record.
    [[nodiscard]] size_t ApproximateSize() const noexcept { return rep_.size(); }
    [[nodiscard]] const std::string& Rep() const noexcept { return rep_; }

    // Calls fn(type, key, value) for each update, in order.
    template <typename Fn>
    void ForEach(Fn&& fn) const {
        std::string_view in = rep_;
        while (!in.empty()) {
            const auto type = static_cast<ValueType>(static_cast<uint8_t>(in[0]));
            in.remove_prefix(1);
            const uint32_t key_len = coding::DecodeFixed32(in.data());
            in.remove_prefix(4);
            const std::string_view key = in.substr(0, key_len);
            in.remove_prefix(key_len);
            const uint32_t val_len = coding::DecodeFixed32(in.data());
            in.remove_prefix(4);
            const std::string_view value = in.substr(0, val_len);
            in.remove_prefix(val_len);
            fn(type, key, value);
        }
    }

private:
    void Add(ValueType type, std::string_view key, std::string_view value) {
        if (key.size() > UINT32_MAX || value.size() > UINT32_MAX) {
            throw std::invalid_argument("key or value larger than 4 GiB");
        }
        rep_.push_back(static_cast<char>(static_cast<uint8_t>(type)));
        coding::PutFixed32(rep_, static_cast<uint32_t>(key.size()));
        rep_.append(key);
        coding::PutFixed32(rep_, static_cast<uint32_t>(value.size()));
        rep_.append(value);
        ++count_;
    }

    std::string rep_;
    size_t count_ = 0;
};
