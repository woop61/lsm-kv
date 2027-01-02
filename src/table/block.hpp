#pragma once

// Sorted key/value block with prefix-compressed keys (LevelDB-style).
//
// Entry:   varint32 shared | varint32 non_shared | varint32 value_len |
//          key_delta[non_shared] | value[value_len]
// Trailer: fixed32 restart_offset[num_restarts] | fixed32 num_restarts
//
// Every `restart_interval` entries the full key is stored (shared == 0) and
// its offset recorded as a restart point, which allows binary search.
//
// Data blocks may carry a hash index (Options::data_block_hash_index):
// Trailer: fixed32 restart_offset[num_restarts] | uint8 bucket[num_buckets] |
//          fixed16 num_buckets | fixed32 (num_restarts | kHashIndexFlag)
// A bucket holds the restart run of the first entry of each user key that
// hashes to it (bloom::Hash of the user key, mod num_buckets), kNoEntry if
// no user key does, kCollision if keys of different runs do.

#include "engine/coding.hpp"
#include "table/bloom_filter.hpp"
#include "table/format.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace sstable {

inline constexpr uint32_t kHashIndexFlag = 0x80000000u;
inline constexpr uint8_t kHashNoEntry = 255;
inline constexpr uint8_t kHashCollision = 254;
inline constexpr uint32_t kHashMaxRestarts = 253;

class BlockBuilder {
public:
    // `hash_util_ratio` > 0: keys are internal keys, and the block gets a
    // hash index over their user keys with that many keys per bucket.
    explicit BlockBuilder(int restart_interval = 16, double hash_util_ratio = 0,
                          const Comparator* cmp = BytewiseComparator())
        : restart_interval_(std::max(1, restart_interval)), hash_util_ratio_(hash_util_ratio), cmp_(cmp) {
        restarts_.push_back(0);
    }

    void Reset() {
        buffer_.clear();
        restarts_.clear();
        restarts_.push_back(0);
        hashes_.clear();
        counter_ = 0;
        finished_ = false;
        last_key_.clear();
    }

    // Keys must be added in strictly increasing internal-key order.
    void Add(std::string_view key, std::string_view value) {
        assert(!finished_);
        assert(buffer_.empty() || CompareInternalKeys(cmp_, key, last_key_) > 0);

        size_t shared = 0;
        if (counter_ < restart_interval_) {
            const size_t min_len = std::min(last_key_.size(), key.size());
            while (shared < min_len && last_key_[shared] == key[shared]) {
                ++shared;
            }
        } else {
            restarts_.push_back(static_cast<uint32_t>(buffer_.size()));
            counter_ = 0;
        }
        const size_t non_shared = key.size() - shared;
        if (hash_util_ratio_ > 0 && restarts_.size() <= kHashMaxRestarts) {
            // Without its timestamp: a lookup doesn't know it (see
            // Comparator::timestamp_size).
            const size_t ts = TimestampSize(cmp_);
            const std::string_view user_key = StripTimestamp(ExtractUserKey(key), ts);
            if (buffer_.empty() || user_key != StripTimestamp(ExtractUserKey(last_key_), ts)) {
                hashes_.emplace_back(bloom::Hash(user_key), static_cast<uint8_t>(restarts_.size() - 1));
            }
        }

        coding::PutVarint32(buffer_, static_cast<uint32_t>(shared));
        coding::PutVarint32(buffer_, static_cast<uint32_t>(non_shared));
        coding::PutVarint32(buffer_, static_cast<uint32_t>(value.size()));
        buffer_.append(key.substr(shared));
        buffer_.append(value);

        last_key_.resize(shared);
        last_key_.append(key.substr(shared));
        ++counter_;
    }

    // Appends the restart array and returns the finished block contents.
    // The returned view is valid until the next Reset().
    std::string_view Finish() {
        for (uint32_t r : restarts_) {
            coding::PutFixed32(buffer_, r);
        }
        uint32_t trailer = static_cast<uint32_t>(restarts_.size());
        if (hash_util_ratio_ > 0 && !hashes_.empty() && restarts_.size() <= kHashMaxRestarts) {
            const size_t buckets = NumBuckets();
            std::vector<uint8_t> table(buckets, kHashNoEntry);
            for (const auto& [h, run] : hashes_) {
                uint8_t& b = table[h % buckets];
                if (b == kHashNoEntry) {
                    b = run;
                } else if (b != run) {
                    b = kHashCollision;
                }
            }
            buffer_.append(reinterpret_cast<const char*>(table.data()), table.size());
            buffer_.push_back(static_cast<char>(buckets & 0xff));
            buffer_.push_back(static_cast<char>(buckets >> 8));
            trailer |= kHashIndexFlag;
        }
        coding::PutFixed32(buffer_, trailer);
        finished_ = true;
        return buffer_;
    }

    [[nodiscard]] size_t CurrentSizeEstimate() const noexcept {
        const size_t hash = hash_util_ratio_ > 0 && !hashes_.empty() ? NumBuckets() + 2 : 0;
        return buffer_.size() + restarts_.size() * sizeof(uint32_t) + sizeof(uint32_t) + hash;
    }

    [[nodiscard]] bool empty() const noexcept { return buffer_.empty(); }
    [[nodiscard]] std::string_view last_key() const noexcept { return last_key_; }

private:
    [[nodiscard]] size_t NumBuckets() const noexcept {
        const double n = static_cast<double>(hashes_.size()) / hash_util_ratio_;
        return std::clamp<size_t>(static_cast<size_t>(n) + 1, 1, 65535);
    }

    const int restart_interval_;
    const double hash_util_ratio_;
    const Comparator* cmp_;
    std::vector<std::pair<uint32_t, uint8_t>> hashes_;  // per distinct user key: hash, restart run
    std::string buffer_;
    std::vector<uint32_t> restarts_;
    int counter_ = 0;
    bool finished_ = false;
    std::string last_key_;
};

// Immutable, parsed block. Owns its contents.
class Block {
public:
    explicit Block(std::string contents) : data_(std::move(contents)) {
        if (data_.size() < sizeof(uint32_t)) {
            throw CorruptionError("block too small");
        }
        num_restarts_ = coding::DecodeFixed32(data_.data() + data_.size() - sizeof(uint32_t));
        size_t end = data_.size() - sizeof(uint32_t);  // of the restart array
        if ((num_restarts_ & kHashIndexFlag) != 0) {
            num_restarts_ &= ~kHashIndexFlag;
            if (end < 2) throw CorruptionError("bad hash index in block");
            num_buckets_ = static_cast<uint8_t>(data_[end - 2]) | (static_cast<size_t>(static_cast<uint8_t>(data_[end - 1])) << 8);
            if (num_buckets_ == 0 || end - 2 < num_buckets_ || num_restarts_ > kHashMaxRestarts) {
                throw CorruptionError("bad hash index in block");
            }
            end -= 2 + num_buckets_;
            buckets_ = data_.data() + end;
        }
        const size_t max_restarts = end / sizeof(uint32_t);
        if (num_restarts_ == 0 || num_restarts_ > max_restarts) {
            throw CorruptionError("bad restart count in block");
        }
        restart_offset_ = end - static_cast<size_t>(num_restarts_) * sizeof(uint32_t);
    }

    [[nodiscard]] bool HasHashIndex() const noexcept { return buckets_ != nullptr; }

    Block(const Block&) = delete;
    Block& operator=(const Block&) = delete;

    [[nodiscard]] size_t size() const noexcept { return data_.size(); }
    // The block's bytes as stored (what the constructor took).
    [[nodiscard]] std::string_view data() const noexcept { return data_; }

    class Iterator {
    public:
        Iterator(const Block* block, const Comparator* cmp) : block_(block), cmp_(cmp) {}

        [[nodiscard]] bool Valid() const noexcept { return current_ < block_->restart_offset_; }
        [[nodiscard]] std::string_view key() const { assert(Valid()); return key_; }
        [[nodiscard]] std::string_view value() const { assert(Valid()); return value_; }

        void SeekToFirst() {
            SeekToRestartPoint(0);
            ParseNextEntry();
        }

        void Next() {
            assert(Valid());
            ParseNextEntry();
        }

        void SeekToLast() {
            SeekToRestartPoint(block_->num_restarts_ - 1);
            // Walk to the last entry of the last restart run.
            while (ParseNextEntry() && next_ < block_->restart_offset_) {
            }
        }

        // Keys are prefix-compressed against the previous entry, so there is
        // no way to decode backwards: go back to the restart point before
        // the current entry and scan forward to the entry just before it.
        void Prev() {
            assert(Valid());
            const size_t original = current_;
            while (RestartPoint(restart_index_) >= original) {
                if (restart_index_ == 0) {
                    // No entries before the first one.
                    current_ = block_->restart_offset_;
                    restart_index_ = block_->num_restarts_;
                    return;
                }
                --restart_index_;
            }
            SeekToRestartPoint(restart_index_);
            while (ParseNextEntry() && next_ < original) {
            }
        }

        // Seek() for a point lookup of target's user key. False (iterator
        // invalid) when the hash index says the block has no entry of that
        // user key, so no entry >= target with it either. Without a hash
        // index, or on a collision, it is Seek().
        bool SeekForGet(std::string_view target) {
            if (block_->buckets_ == nullptr) {
                Seek(target);
                return true;
            }
            const uint8_t run = static_cast<uint8_t>(
                    block_->buckets_[bloom::Hash(StripTimestamp(ExtractUserKey(target), TimestampSize(cmp_))) %
                                     block_->num_buckets_]);
            if (run == kHashNoEntry) {
                current_ = next_ = block_->restart_offset_;
                return false;
            }
            if (run == kHashCollision || run >= block_->num_restarts_) {
                Seek(target);
                return true;
            }
            // The key's first entry is in that run: scan forward from it.
            SeekToRestartPoint(run);
            while (ParseNextEntry()) {
                if (CompareInternalKeys(cmp_, key_, target) >= 0) return true;
            }
            return true;
        }

        // Positions at the first entry with key >= target.
        void Seek(std::string_view target) {
            if (block_->restart_offset_ == 0) {  // empty block
                current_ = next_ = 0;
                return;
            }
            // Binary search for the last restart point with key < target.
            uint32_t left = 0;
            uint32_t right = block_->num_restarts_ - 1;
            while (left < right) {
                const uint32_t mid = left + (right - left + 1) / 2;
                const std::string_view mid_key = RestartKey(mid);
                if (CompareInternalKeys(cmp_, mid_key, target) < 0) {
                    left = mid;
                } else {
                    right = mid - 1;
                }
            }

            SeekToRestartPoint(left);
            while (ParseNextEntry()) {
                if (CompareInternalKeys(cmp_, key_, target) >= 0) {
                    return;
                }
            }
        }

    private:
        uint32_t RestartPoint(uint32_t index) const {
            return coding::DecodeFixed32(block_->data_.data() + block_->restart_offset_ +
                                         index * sizeof(uint32_t));
        }

        // Key stored at a restart point (always stored in full).
        std::string_view RestartKey(uint32_t index) const {
            const size_t offset = RestartPoint(index);
            if (offset >= block_->restart_offset_) {
                throw CorruptionError("bad restart offset in block");
            }
            std::string_view in(block_->data_.data() + offset, block_->restart_offset_ - offset);
            auto shared = coding::GetVarint32(in);
            auto non_shared = shared ? coding::GetVarint32(in) : std::nullopt;
            auto value_len = non_shared ? coding::GetVarint32(in) : std::nullopt;
            if (!value_len || *shared != 0 || in.size() < *non_shared) {
                throw CorruptionError("bad entry at block restart point");
            }
            return in.substr(0, *non_shared);
        }

        void SeekToRestartPoint(uint32_t index) {
            key_.clear();
            restart_index_ = index;
            next_ = RestartPoint(index);
            if (next_ > block_->restart_offset_) {
                throw CorruptionError("bad restart offset in block");
            }
            current_ = block_->restart_offset_;  // invalid until parsed
        }

        // Returns false at end of block.
        bool ParseNextEntry() {
            current_ = next_;
            if (current_ >= block_->restart_offset_) {
                current_ = block_->restart_offset_;
                return false;
            }
            std::string_view in(block_->data_.data() + current_, block_->restart_offset_ - current_);
            auto shared = coding::GetVarint32(in);
            auto non_shared = shared ? coding::GetVarint32(in) : std::nullopt;
            auto value_len = non_shared ? coding::GetVarint32(in) : std::nullopt;
            if (!value_len || key_.size() < *shared ||
                in.size() < static_cast<size_t>(*non_shared) + *value_len) {
                throw CorruptionError("bad entry in block");
            }
            key_.resize(*shared);
            key_.append(in.substr(0, *non_shared));
            value_ = in.substr(*non_shared, *value_len);
            const size_t consumed = static_cast<size_t>(in.data() - (block_->data_.data() + current_));
            next_ = current_ + consumed + *non_shared + *value_len;
            // Keep restart_index_ = the restart run holding current_.
            while (restart_index_ + 1 < block_->num_restarts_ && RestartPoint(restart_index_ + 1) <= current_) {
                ++restart_index_;
            }
            return true;
        }

        const Block* block_;
        const Comparator* cmp_;
        size_t current_ = SIZE_MAX;  // offset of current entry; >= restart_offset_ means invalid
        size_t next_ = 0;
        uint32_t restart_index_ = 0;  // restart run of the current entry
        std::string key_;
        std::string_view value_;
    };

    // Keys are internal keys ordered by `cmp`'s user-key order.
    [[nodiscard]] Iterator NewIterator(const Comparator* cmp = BytewiseComparator()) const { return Iterator(this, cmp); }

private:
    std::string data_;
    uint32_t num_restarts_ = 0;
    size_t restart_offset_ = 0;
    const char* buckets_ = nullptr;  // hash index, if any
    size_t num_buckets_ = 0;
};

} // namespace sstable
