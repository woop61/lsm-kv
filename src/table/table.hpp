#pragma once

// Read-only access to an SSTable written by TableBuilder.
//
// Open() reads and validates the footer, the index block and the bloom
// filter; data blocks are read on demand with pread(), checksum-verified,
// decompressed, and kept in Options::block_cache when one is set.
// A Table is immutable after Open(), so Get() and independent iterators may
// be used concurrently from multiple threads.

#include "table/block.hpp"
#include "table/block_cache.hpp"
#include "table/bloom_filter.hpp"
#include "table/compression.hpp"
#include "engine/coding.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "engine/crc32.hpp"

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace sstable {

class Table {
public:
    // `cache_id` names this table's blocks in options.block_cache. 0 asks for
    // a fresh id; a table cache that reopens an evicted table passes the id
    // it got the first time, so blocks cached before the eviction still hit.
    static std::unique_ptr<Table> Open(const std::filesystem::path& path, Options options = {},
                                       uint64_t cache_id = 0) {
        auto file = std::make_unique<RandomAccessFile>(path);
        if (file->size() < Footer::kEncodedLength) {
            throw CorruptionError("file is too short to be an sstable: " + path.string());
        }
        const std::string footer_data =
                file->Read(file->size() - Footer::kEncodedLength, Footer::kEncodedLength);
        const Footer footer = Footer::DecodeFrom(footer_data);

        std::unique_ptr<Table> table(new Table(std::move(file), options));
        if (table->options_.block_cache) {
            table->cache_id_ = cache_id != 0 ? cache_id : table->options_.block_cache->NewId();
        }
        // The index and filter are always checksum-verified, regardless of options.
        table->index_block_ = std::make_unique<Block>(table->ReadBlock(footer.index_handle, true));
        if (footer.filter_handle.size > 0) {
            table->filter_ = table->ReadBlock(footer.filter_handle, true);
        }
        return table;
    }

    Table(const Table&) = delete;
    Table& operator=(const Table&) = delete;

    struct GetResult {
        bool found{false};       // an entry for the key exists in this table
        bool is_deleted{false};  // ... and it is a tombstone
        std::string value{};
    };

    // Looks up the newest version of `user_key` with sequence <= `snapshot`.
    // A tombstone is reported as found + is_deleted so callers can stop
    // searching older tables.
    // `fill_cache` = false reads through the block cache without adding to it.
    [[nodiscard]] GetResult Get(std::string_view user_key,
                                SequenceNumber snapshot = kMaxSequenceNumber,
                                bool fill_cache = true) const {
        if (!filter_.empty() && !bloom::BloomFilterPolicy::KeyMayMatch(user_key, filter_)) {
            return {};
        }
        const std::string lookup =
                EncodeInternalKey(user_key, std::min(snapshot, kMaxSequenceNumber), ValueType::kTypeValue);

        Iterator it(this, fill_cache);
        it.Seek(lookup);
        if (!it.Valid()) {
            return {};
        }
        const ParsedInternalKey parsed = ParseInternalKey(it.key());
        if (parsed.user_key != user_key) {
            return {};
        }
        if (parsed.type == ValueType::kTypeDeletion) {
            return GetResult{.found = true, .is_deleted = true, .value = ""};
        }
        return GetResult{.found = true, .is_deleted = false, .value = std::string(it.value())};
    }

    // Reads every data block with its checksum verified (whatever
    // Options::verify_checksums says), bypassing the block cache, and checks
    // that every entry is a valid internal key in strictly increasing order.
    // Returns the number of entries. Throws CorruptionError (or
    // std::system_error) on the first problem.
    uint64_t VerifyChecksums() const {
        uint64_t entries = 0;
        std::string previous;
        auto index = index_block_->NewIterator();
        for (index.SeekToFirst(); index.Valid(); index.Next()) {
            std::string_view handle_input = index.value();
            const BlockHandle handle = BlockHandle::DecodeFrom(handle_input);
            const Block block(ReadBlock(handle, /*verify=*/true));
            auto it = block.NewIterator();
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                (void)ParseInternalKey(it.key());  // throws on a malformed key
                if (entries > 0 && CompareInternalKeys(previous, it.key()) >= 0) {
                    throw CorruptionError("keys out of order in " + file_->path().string());
                }
                previous.assign(it.key());
                ++entries;
            }
        }
        return entries;
    }

    // Bloom filter probe only. False means the key is definitely absent.
    [[nodiscard]] bool KeyMayMatch(std::string_view user_key) const {
        return filter_.empty() || bloom::BloomFilterPolicy::KeyMayMatch(user_key, filter_);
    }

    [[nodiscard]] uint64_t FileSize() const noexcept { return file_->size(); }
    [[nodiscard]] uint64_t CacheId() const noexcept { return cache_id_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return file_->path(); }

    // Two-level iterator over all entries (encoded internal keys) in order.
    class Iterator {
    public:
        explicit Iterator(const Table* table, bool fill_cache = true)
            : table_(table), index_iter_(table->index_block_->NewIterator()), fill_cache_(fill_cache) {}

        [[nodiscard]] bool Valid() const noexcept { return data_iter_ && data_iter_->Valid(); }
        [[nodiscard]] std::string_view key() const { return data_iter_->key(); }
        [[nodiscard]] std::string_view value() const { return data_iter_->value(); }

        void SeekToFirst() {
            index_iter_.SeekToFirst();
            InitDataBlock();
            if (data_iter_) data_iter_->SeekToFirst();
            SkipEmptyDataBlocksForward();
        }

        // Positions at the first entry whose internal key >= `internal_key`.
        void Seek(std::string_view internal_key) {
            index_iter_.Seek(internal_key);
            InitDataBlock();
            if (data_iter_) data_iter_->Seek(internal_key);
            SkipEmptyDataBlocksForward();
        }

        void Next() {
            data_iter_->Next();
            SkipEmptyDataBlocksForward();
        }

        void SeekToLast() {
            index_iter_.SeekToLast();
            InitDataBlock();
            if (data_iter_) data_iter_->SeekToLast();
            SkipEmptyDataBlocksBackward();
        }

        void Prev() {
            data_iter_->Prev();
            SkipEmptyDataBlocksBackward();
        }

    private:
        void InitDataBlock() {
            data_iter_.reset();
            data_block_.reset();
            if (!index_iter_.Valid()) {
                return;
            }
            std::string_view handle_input = index_iter_.value();
            const BlockHandle handle = BlockHandle::DecodeFrom(handle_input);
            data_block_ = table_->ReadDataBlock(handle, fill_cache_);
            data_iter_.emplace(data_block_->NewIterator());
        }

        void SkipEmptyDataBlocksForward() {
            while (data_iter_ && !data_iter_->Valid()) {
                index_iter_.Next();
                InitDataBlock();
                if (data_iter_) data_iter_->SeekToFirst();
            }
        }

        void SkipEmptyDataBlocksBackward() {
            while (data_iter_ && !data_iter_->Valid()) {
                if (!index_iter_.Valid()) {
                    data_iter_.reset();
                    return;
                }
                index_iter_.Prev();
                InitDataBlock();
                if (data_iter_) data_iter_->SeekToLast();
            }
        }

        const Table* table_;
        Block::Iterator index_iter_;
        bool fill_cache_;
        std::shared_ptr<const Block> data_block_;
        std::optional<Block::Iterator> data_iter_;
    };

    [[nodiscard]] Iterator NewIterator(bool fill_cache = true) const { return Iterator(this, fill_cache); }

private:
    Table(std::unique_ptr<RandomAccessFile> file, Options options)
        : file_(std::move(file)), options_(options) {}

    // Reads a block and its trailer; verifies the checksum when asked.
    std::string ReadBlock(const BlockHandle& handle, bool verify) const {
        const uint64_t data_end = file_->size() - Footer::kEncodedLength;
        if (handle.offset > data_end || handle.size > data_end - handle.offset ||
            data_end - handle.offset - handle.size < kBlockTrailerSize) {
            throw CorruptionError("block handle out of range in " + file_->path().string());
        }
        const auto n = static_cast<size_t>(handle.size);
        std::string data = file_->Read(handle.offset, n + kBlockTrailerSize);

        const char type = data[n];
        if (verify) {
            const uint32_t expected = coding::DecodeFixed32(data.data() + n + 1);
            const uint32_t actual = crc32::Checksum(data.data(), n + 1);
            if (expected != actual) {
                throw CorruptionError("block checksum mismatch in " + file_->path().string());
            }
        }
        const auto raw_type = static_cast<uint8_t>(type);
        if (raw_type == static_cast<uint8_t>(CompressionType::kNone)) {
            data.resize(n);
            return data;
        }
        if (raw_type > static_cast<uint8_t>(CompressionType::kZstd)) {
            throw CorruptionError("unknown block compression type in " + file_->path().string());
        }
        return Uncompress(static_cast<CompressionType>(raw_type), std::string_view(data.data(), n));
    }

    // A data block from the cache, or read from disk (and cached if asked).
    std::shared_ptr<const Block> ReadDataBlock(const BlockHandle& handle, bool fill_cache) const {
        BlockCache* cache = options_.block_cache.get();
        if (cache != nullptr) {
            if (auto block = cache->Lookup(cache_id_, handle.offset)) {
                return block;
            }
        }
        auto block = std::make_shared<const Block>(ReadBlock(handle, options_.verify_checksums));
        if (cache != nullptr && fill_cache) {
            cache->Insert(cache_id_, handle.offset, block, block->size());
        }
        return block;
    }

    std::unique_ptr<RandomAccessFile> file_;
    Options options_;
    std::unique_ptr<Block> index_block_;
    std::string filter_;
    uint64_t cache_id_ = 0;
};

} // namespace sstable
