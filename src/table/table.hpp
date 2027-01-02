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
#include "table/ribbon_filter.hpp"
#include "table/compression.hpp"
#include "engine/coding.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "table/meta_block.hpp"
#include "table/prefix_extractor.hpp"
#include "table/range_del.hpp"
#include "engine/crc32.hpp"
#include "engine/perf_context.hpp"

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace sstable {

// Reading ahead of a table iterator's data block reads: one larger read
// fills a buffer that the following blocks are cut from, instead of one
// read per block. With a fixed size, every disk read is at least that big.
// Otherwise ("auto") it starts once the iterator has read
// kSequentialReadsBeforeAuto blocks back to back, at kInitialAutoSize,
// doubling with each read up to max_auto; a block read anywhere else (a
// seek, a backwards step) starts over. Both 0: never. One per iterator, not
// thread-safe.
class ReadaheadBuffer {
public:
    static constexpr size_t kInitialAutoSize = 8 * 1024;
    static constexpr int kSequentialReadsBeforeAuto = 2;

    ReadaheadBuffer(size_t fixed, size_t max_auto) : fixed_(fixed), max_auto_(max_auto) {}

    // Records a read of [offset, offset + n) (block plus trailer), wherever
    // it is served from, and copies into `out` as much of it as the buffer
    // holds from `offset` on. Returns how many bytes that was: n if the
    // whole block was there, less if it runs past the end of the buffer
    // (the caller reads only the rest), 0 if the buffer doesn't hold its
    // start.
    size_t Take(uint64_t offset, size_t n, std::string* out) {
        Note(offset, n);
        if (data_.empty() || offset < start_ || offset - start_ >= data_.size()) return 0;
        const auto from = static_cast<size_t>(offset - start_);
        const size_t k = std::min(n, data_.size() - from);
        out->assign(data_, from, k);
        return k;
    }

    // A block served without reading the file (the block cache had it).
    void Note(uint64_t offset, size_t n) {
        if (offset == next_ && offset != 0) {
            ++sequential_;
        } else {
            sequential_ = 0;
            auto_size_ = kInitialAutoSize;
        }
        next_ = offset + n;
    }

    // Bytes to read from the file for the `n` bytes of a block that Take()
    // didn't have, with `available` bytes left before the end of the data.
    [[nodiscard]] size_t ReadSize(size_t n, uint64_t available) {
        size_t want = n;
        if (fixed_ > 0) {
            want = std::max(n, fixed_);
        } else if (max_auto_ > 0 && sequential_ >= kSequentialReadsBeforeAuto) {
            want = std::max(n, std::min(auto_size_, max_auto_));
            auto_size_ = std::min(auto_size_ * 2, max_auto_);
        }
        return static_cast<size_t>(std::max<uint64_t>(n, std::min<uint64_t>(want, available)));
    }

    // Keeps what a ReadSize() read brought in beyond the block itself.
    void Store(uint64_t offset, std::string data) {
        start_ = offset;
        data_ = std::move(data);
    }

private:
    size_t fixed_;
    size_t max_auto_;
    size_t auto_size_ = kInitialAutoSize;
    int sequential_ = 0;
    uint64_t next_ = 0;
    uint64_t start_ = 0;
    std::string data_;
};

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
        // The index and meta blocks are always checksum-verified, regardless of options.
        // With a partitioned index this is the top-level index only.
        table->index_block_ = std::make_unique<Block>(table->ReadBlock(footer.index_handle, true));
        table->partitioned_index_ = footer.version == kFormatVersionPartitioned;
        if (footer.version == kFormatVersionLegacy) {
            if (footer.meta_handle.size > 0) {
                table->filter_ = table->ReadBlock(footer.meta_handle, true);
            }
            return table;
        }
        const MetaMap metaindex = DecodeMetaBlock(table->ReadBlock(footer.meta_handle, true));
        auto block = [&](std::string_view name) -> std::optional<std::string> {
            auto it = metaindex.find(name);
            if (it == metaindex.end()) return std::nullopt;
            std::string_view input = it->second;
            const BlockHandle handle = BlockHandle::DecodeFrom(input);
            return table->ReadBlock(handle, true);
        };
        if (auto props = block(kPropertiesBlockName)) {
            table->properties_ = DecodeMetaBlock(*props);
            auto cmp = table->properties_.find(kPropComparator);
            const std::string_view recorded =
                    cmp == table->properties_.end() ? BytewiseComparator()->Name() : std::string_view(cmp->second);
            if (recorded != table->options_.comparator->Name()) {
                throw std::invalid_argument("table " + path.string() + " is sorted by " + std::string(recorded) +
                                            ", not " + table->options_.comparator->Name());
            }
        }
        if (auto dict = block(kCompressionDictBlockName)) {
            table->dictionary_ = std::make_unique<ZstdDictDecompressor>(*dict);
        }
        auto partitioned_filter = table->properties_.find(kPropPartitionedFilter);
        table->partitioned_filter_ = table->partitioned_index_ && partitioned_filter != table->properties_.end() &&
                                     partitioned_filter->second == "1";
        std::optional<std::string> filter;
        if (!table->partitioned_filter_) filter = block(kFilterBlockName);
        if (filter || table->partitioned_filter_) {
            if (filter) table->filter_ = std::move(*filter);
            auto whole = table->properties_.find(kPropWholeKeyFiltering);
            table->filter_whole_keys_ = whole == table->properties_.end() || whole->second != "0";
            auto prefix = table->properties_.find(kPropPrefixExtractor);
            table->prefix_filter_matches_ = prefix != table->properties_.end() &&
                                            table->options_.prefix_extractor &&
                                            prefix->second == table->options_.prefix_extractor->Name();
        }
        if (auto range_del = block(kRangeDelBlockName)) {
            auto tombstones = FragmentedRangeTombstones::Decode(*range_del, table->options_.comparator);
            if (!tombstones.empty()) {
                table->range_tombstones_ = std::make_shared<const FragmentedRangeTombstones>(std::move(tombstones));
            }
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
        if (!KeyMayMatch(user_key)) {
            return {};
        }
        const std::string lookup =
                EncodeInternalKey(user_key, std::min(snapshot, kMaxSequenceNumber), kValueTypeForSeek);

        Iterator it(this, fill_cache);
        it.Seek(lookup);
        if (!it.Valid()) {
            return {};
        }
        const ParsedInternalKey parsed = ParseInternalKey(it.key());
        if (!SameKey(parsed.user_key, user_key)) {
            return {};
        }
        if (IsPointDeletion(parsed.type)) {
            return GetResult{.found = true, .is_deleted = true, .value = ""};
        }
        return GetResult{.found = true, .is_deleted = false, .value = std::string(it.value())};
    }

    // Approximate offset in the file where `internal_key` is (or would be):
    // the start of the data block that holds it, or the end of the data if
    // it is past the last key. Reads only the index (one partition of it,
    // through the block cache, when it is partitioned).
    [[nodiscard]] uint64_t ApproximateOffsetOf(std::string_view internal_key) const {
        IndexIterator index(this, /*fill_cache=*/true);
        index.Seek(internal_key);
        if (index.Valid()) {
            std::string_view handle_input = index.value();
            return BlockHandle::DecodeFrom(handle_input).offset;
        }
        index.SeekToLast();
        if (!index.Valid()) return 0;
        std::string_view handle_input = index.value();
        const BlockHandle last = BlockHandle::DecodeFrom(handle_input);
        return last.offset + last.size;
    }

    // Reads every data block with its checksum verified (whatever
    // Options::verify_checksums says), bypassing the block cache, and checks
    // that every entry is a valid internal key in strictly increasing order.
    // Returns the number of entries. Throws CorruptionError (or
    // std::system_error) on the first problem.
    uint64_t VerifyChecksums() const {
        uint64_t entries = 0;
        std::string previous;
        if (partitioned_index_) {
            // Partitions and filter partitions, checksums verified.
            auto top = index_block_->NewIterator(options_.comparator);
            for (top.SeekToFirst(); top.Valid(); top.Next()) {
                std::string_view input = top.value();
                (void)Block(ReadBlock(BlockHandle::DecodeFrom(input), true));
                if (partitioned_filter_) (void)Block(ReadBlock(BlockHandle::DecodeFrom(input), true));
            }
        }
        IndexIterator index(this, /*fill_cache=*/false);
        for (index.SeekToFirst(); index.Valid(); index.Next()) {
            std::string_view handle_input = index.value();
            const BlockHandle handle = BlockHandle::DecodeFrom(handle_input);
            const Block block(ReadBlock(handle, /*verify=*/true));
            auto it = block.NewIterator(options_.comparator);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                (void)ParseInternalKey(it.key());  // throws on a malformed key
                if (entries > 0 && CompareInternalKeys(options_.comparator, previous, it.key()) >= 0) {
                    throw CorruptionError("keys out of order in " + file_->path().string());
                }
                previous.assign(it.key());
                ++entries;
            }
        }
        return entries;
    }

    // Calls fn(type, sequence, value) for the versions of `user_key` with
    // sequence <= `snapshot`, newest first, until fn returns true. Returns
    // true if fn did (the caller has its answer), false if the versions ran
    // out first. Point entries only: range tombstones are in
    // RangeTombstones().
    //
    // `memo` (lookups of ascending keys, MultiGet): remembers the data block
    // the last lookup landed in, so the next key that falls into the same
    // block skips the index and the block cache.
    struct BlockMemo {
        std::string limit;                    // the block's index key
        std::shared_ptr<const Block> block;   // null: nothing remembered
        std::string last_target;              // keys must come in ascending order
    };
    template <typename Fn>
    bool ForEachVersion(std::string_view user_key, SequenceNumber snapshot, bool fill_cache, Fn&& fn,
                        BlockMemo* memo = nullptr) const {
        PerfCount(&PerfContext::filter_checks);
        if (!KeyMayMatch(user_key)) {
            PerfCount(&PerfContext::filter_useful);
            return false;
        }
        const std::string target =
                EncodeInternalKey(user_key, std::min(snapshot, kMaxSequenceNumber), kValueTypeForSeek);
        if (memo != nullptr && memo->block != nullptr && CompareInternalKeys(options_.comparator, target, memo->last_target) >= 0 &&
            CompareInternalKeys(options_.comparator, target, memo->limit) <= 0) {
            // The first entry >= target is in the remembered block.
            PerfCount(&PerfContext::block_memo_hits);
            memo->last_target = target;
            auto bit = memo->block->NewIterator(options_.comparator);
            if (!bit.SeekForGet(target)) return false;
            for (; bit.Valid(); bit.Next()) {
                const ParsedInternalKey parsed = ParseInternalKey(bit.key());
                if (!SameKey(parsed.user_key, user_key)) return false;
                if (parsed.sequence > snapshot) continue;  // (timestamps: a newer version of another timestamp)
                if (fn(parsed.type, parsed.sequence, bit.value())) return true;
            }
            // The key's versions go on in the next blocks.
            Iterator it(this, fill_cache);
            it.Seek(memo->limit);
            while (it.Valid() && CompareInternalKeys(options_.comparator, it.key(), memo->limit) <= 0) it.Next();
            for (; it.Valid(); it.Next()) {
                const ParsedInternalKey parsed = ParseInternalKey(it.key());
                if (!SameKey(parsed.user_key, user_key)) return false;
                if (parsed.sequence > snapshot) continue;  // (timestamps: a newer version of another timestamp)
                if (fn(parsed.type, parsed.sequence, it.value())) return true;
            }
            return false;
        }
        Iterator it(this, fill_cache);
        it.SeekForGet(target);
        if (memo != nullptr) {
            memo->last_target = target;
            if (it.HasBlock()) {  // also when the block's hash index ruled the key out
                memo->block = it.CurrentBlock();
                memo->limit.assign(it.CurrentBlockLimit());
            } else {
                memo->block.reset();
            }
        }
        for (; it.Valid(); it.Next()) {
            const ParsedInternalKey parsed = ParseInternalKey(it.key());
            if (!SameKey(parsed.user_key, user_key)) return false;
            if (parsed.sequence > snapshot) continue;  // (timestamps: a newer version of another timestamp)
            if (fn(parsed.type, parsed.sequence, it.value())) return true;
        }
        return false;
    }

    // Whether `entry` (a user key in the table) is a version of the key
    // `target` looks up: the same key, or with timestamps the same key
    // whatever its timestamp (target ends with the read timestamp).
    [[nodiscard]] bool SameKey(std::string_view entry, std::string_view target) const {
        const size_t ts = TimestampSize(options_.comparator);
        return ts == 0 ? entry == target : StripTimestamp(entry, ts) == StripTimestamp(target, ts);
    }

    // Bloom filter probe only. False means the key is definitely absent.
    // Uses the whole-key filter if the table has one; otherwise the key's
    // prefix, if the table's filter was built by the current extractor.
    // With partitioned filters this reads (through the block cache) the
    // filter of the one partition that can hold the key's newest version.
    [[nodiscard]] bool KeyMayMatch(std::string_view user_key) const {
        if (partitioned_filter_) {
            // The first entry >= (user_key, newest) is in the partition the
            // top-level index finds for it; if any version of user_key is
            // in the table, that entry is one, and the key is in that
            // partition's filter. Past every partition: nothing is there.
            std::string_view probe = StripTimestamp(user_key, TimestampSize(options_.comparator));
            if (!filter_whole_keys_) {
                const PrefixExtractor* extractor = MatchingPrefixExtractor();
                if (extractor == nullptr || !extractor->InDomain(user_key)) return true;
                probe = extractor->Transform(user_key);
            }
            auto top = index_block_->NewIterator(options_.comparator);
            top.Seek(EncodeInternalKey(user_key, kMaxSequenceNumber, kValueTypeForSeek));
            if (!top.Valid()) return false;
            return PartitionMayMatch(top.value(), probe);
        }
        if (filter_.empty()) return true;
        if (filter_whole_keys_) {
            return filter::KeyMayMatch(StripTimestamp(user_key, TimestampSize(options_.comparator)), filter_);
        }
        const PrefixExtractor* extractor = MatchingPrefixExtractor();
        if (extractor == nullptr || !extractor->InDomain(user_key)) return true;
        return filter::KeyMayMatch(extractor->Transform(user_key), filter_);
    }

    // False means no key in this table has prefix `prefix` (a value of the
    // current Options::prefix_extractor). Always true for a table without a
    // filter or whose filter was built with another extractor.
    // With partitioned filters this probes the partitions that can hold
    // keys starting with `prefix` (they are consecutive) until one says yes.
    [[nodiscard]] bool PrefixMayMatch(std::string_view prefix) const {
        if (MatchingPrefixExtractor() == nullptr) return true;
        if (partitioned_filter_) {
            auto top = index_block_->NewIterator(options_.comparator);
            for (top.Seek(EncodeInternalKey(prefix, kMaxSequenceNumber, kValueTypeForSeek)); top.Valid();
                 top.Next()) {
                if (PartitionMayMatch(top.value(), prefix)) return true;
                // Keys past this partition's last key can start with the
                // prefix only if that last key does.
                if (!ExtractUserKey(top.key()).starts_with(prefix)) return false;
            }
            return false;
        }
        if (filter_.empty()) return true;
        return filter::KeyMayMatch(prefix, filter_);
    }

    // Index, filter and dictionary bytes held in memory while the table is
    // open (with a partitioned index, the top-level index only; partitions
    // live in the block cache).
    [[nodiscard]] size_t PinnedMetadataBytes() const noexcept {
        return index_block_->size() + filter_.size() + (dictionary_ ? dictionary_->dict_bytes() : 0);
    }
    // Size of the zstd dictionary the table's blocks use (0: none).
    [[nodiscard]] size_t DictionaryBytes() const noexcept { return dictionary_ ? dictionary_->dict_bytes() : 0; }
    [[nodiscard]] bool HasPartitionedIndex() const noexcept { return partitioned_index_; }
    [[nodiscard]] bool HasPartitionedFilter() const noexcept { return partitioned_filter_; }
    [[nodiscard]] bool HasFilter() const noexcept { return partitioned_filter_ || !filter_.empty(); }

    // The table's range tombstones, or null if it has none.
    [[nodiscard]] const RangeTombstonesRef& RangeTombstones() const noexcept { return range_tombstones_; }

    // Properties block (empty for format v1 tables).
    [[nodiscard]] const MetaMap& Properties() const noexcept { return properties_; }

    [[nodiscard]] uint64_t FileSize() const noexcept { return file_->size(); }
    [[nodiscard]] uint64_t CacheId() const noexcept { return cache_id_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return file_->path(); }

    // Iterator over the index entries (last key of a data block -> its
    // handle): the index block itself, or the partitions of a partitioned
    // index one after another, each read when the iterator reaches it.
    class IndexIterator {
    public:
        IndexIterator(const Table* table, bool fill_cache)
            : table_(table), top_(table->index_block_->NewIterator(table->options_.comparator)), fill_cache_(fill_cache) {}

        [[nodiscard]] bool Valid() const noexcept {
            return table_->partitioned_index_ ? part_iter_ && part_iter_->Valid() : top_.Valid();
        }
        [[nodiscard]] std::string_view key() const { return table_->partitioned_index_ ? part_iter_->key() : top_.key(); }
        [[nodiscard]] std::string_view value() const {
            return table_->partitioned_index_ ? part_iter_->value() : top_.value();
        }

        void SeekToFirst() {
            top_.SeekToFirst();
            if (!table_->partitioned_index_) return;
            InitPartition();
            if (part_iter_) part_iter_->SeekToFirst();
            SkipEmptyForward();
        }
        void SeekToLast() {
            top_.SeekToLast();
            if (!table_->partitioned_index_) return;
            InitPartition();
            if (part_iter_) part_iter_->SeekToLast();
            SkipEmptyBackward();
        }
        void Seek(std::string_view target) {
            top_.Seek(target);
            if (!table_->partitioned_index_) return;
            InitPartition();
            if (part_iter_) part_iter_->Seek(target);
            SkipEmptyForward();
        }
        void Next() {
            if (!table_->partitioned_index_) return top_.Next();
            part_iter_->Next();
            SkipEmptyForward();
        }
        void Prev() {
            if (!table_->partitioned_index_) return top_.Prev();
            part_iter_->Prev();
            SkipEmptyBackward();
        }

    private:
        void InitPartition() {
            part_iter_.reset();
            partition_.reset();
            if (!top_.Valid()) return;
            std::string_view input = top_.value();
            partition_ = table_->ReadMetaBlock(BlockHandle::DecodeFrom(input), fill_cache_);
            part_iter_.emplace(partition_->NewIterator(table_->options_.comparator));
        }
        void SkipEmptyForward() {
            while (part_iter_ && !part_iter_->Valid()) {
                top_.Next();
                InitPartition();
                if (part_iter_) part_iter_->SeekToFirst();
            }
        }
        void SkipEmptyBackward() {
            while (part_iter_ && !part_iter_->Valid()) {
                if (!top_.Valid()) {
                    part_iter_.reset();
                    return;
                }
                top_.Prev();
                InitPartition();
                if (part_iter_) part_iter_->SeekToLast();
            }
        }

        const Table* table_;
        Block::Iterator top_;
        bool fill_cache_;
        std::shared_ptr<const Block> partition_;
        std::optional<Block::Iterator> part_iter_;
    };

    // Two-level iterator over all entries (encoded internal keys) in order.
    class Iterator {
    public:
        // `limiter`, when set, is charged for every byte read from disk
        // (not for cache hits). `readahead_size` > 0 reads at least that
        // much at a time from disk; 0 reads ahead once the iterator scans
        // (see ReadaheadBuffer, Options::max_auto_readahead_size).
        explicit Iterator(const Table* table, bool fill_cache = true, RateLimiter* limiter = nullptr,
                          size_t readahead_size = 0)
            : table_(table), index_iter_(table, fill_cache), fill_cache_(fill_cache),
              limiter_(limiter), readahead_(readahead_size, table->options_.max_auto_readahead_size) {}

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

        // Seek() for a point lookup of the key's user key: may leave the
        // iterator invalid instead when the data block's hash index shows
        // that no version of that user key is at or after internal_key
        // (Block::Iterator::SeekForGet). Next() works as after Seek().
        // The data block the iterator is in, and its index key (every key
        // in the block is <= it). Requires Valid().
        [[nodiscard]] bool HasBlock() const noexcept { return data_block_ != nullptr && index_iter_.Valid(); }
        [[nodiscard]] const std::shared_ptr<const Block>& CurrentBlock() const noexcept { return data_block_; }
        [[nodiscard]] std::string_view CurrentBlockLimit() const { return index_iter_.key(); }

        void SeekForGet(std::string_view internal_key) {
            index_iter_.Seek(internal_key);
            InitDataBlock();
            if (data_iter_ && !data_iter_->SeekForGet(internal_key)) {
                data_iter_.reset();
                return;
            }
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
            data_block_ = table_->ReadDataBlock(handle, fill_cache_, limiter_, &readahead_);
            data_iter_.emplace(data_block_->NewIterator(table_->options_.comparator));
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
        IndexIterator index_iter_;
        bool fill_cache_;
        RateLimiter* limiter_;
        ReadaheadBuffer readahead_;
        std::shared_ptr<const Block> data_block_;
        std::optional<Block::Iterator> data_iter_;
    };

    [[nodiscard]] Iterator NewIterator(bool fill_cache = true, RateLimiter* limiter = nullptr,
                                       size_t readahead_size = 0) const {
        return Iterator(this, fill_cache, limiter, readahead_size);
    }

    // Reads of the table file so far (blocks, or readahead chunks).
    [[nodiscard]] uint64_t FileReadCount() const noexcept { return file_->read_count(); }

private:
    Table(std::unique_ptr<RandomAccessFile> file, Options options)
        : file_(std::move(file)), options_(std::move(options)) {}

    // The current extractor, if this table's filter holds its prefixes.
    const PrefixExtractor* MatchingPrefixExtractor() const {
        return prefix_filter_matches_ ? options_.prefix_extractor.get() : nullptr;
    }

    // Reads a block and its trailer; verifies the checksum when asked.
    // With `readahead`, the block may come from (or the read refill) its
    // buffer; `limiter` is charged for what is read from the file.
    std::string ReadBlock(const BlockHandle& handle, bool verify, ReadaheadBuffer* readahead = nullptr,
                          RateLimiter* limiter = nullptr) const {
        const uint64_t data_end = file_->size() - Footer::kEncodedLength;
        if (handle.offset > data_end || handle.size > data_end - handle.offset ||
            data_end - handle.offset - handle.size < kBlockTrailerSize) {
            throw CorruptionError("block handle out of range in " + file_->path().string());
        }
        const auto n = static_cast<size_t>(handle.size);
        const size_t total = n + kBlockTrailerSize;
        std::string data;
        // From the readahead buffer, as much as it has; then the rest (and
        // the next readahead) from the file.
        const size_t have = readahead == nullptr ? 0 : readahead->Take(handle.offset, total, &data);
        if (have < total) {
            const uint64_t from = handle.offset + have;
            const size_t need = total - have;
            const size_t want = readahead == nullptr ? need : readahead->ReadSize(need, data_end - from);
            if (limiter != nullptr) limiter->Request(want);
            PerfCount(&PerfContext::block_read_bytes, want);
            if (want > need) {
                std::string chunk = file_->Read(from, want);
                data.append(chunk, 0, need);
                readahead->Store(from, std::move(chunk));
            } else if (have == 0) {
                data = file_->Read(from, need);
            } else {
                data += file_->Read(from, need);
            }
        }

        PerfCount(&PerfContext::block_reads);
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
        if (raw_type == kBlockTypeZstdWithDictionary) {
            if (!dictionary_) {
                throw CorruptionError("block compressed with a dictionary the table lacks in " +
                                      file_->path().string());
            }
            return dictionary_->Uncompress(std::string_view(data.data(), n));
        }
        if (raw_type > static_cast<uint8_t>(CompressionType::kZstd)) {
            throw CorruptionError("unknown block compression type in " + file_->path().string());
        }
        return Uncompress(static_cast<CompressionType>(raw_type), std::string_view(data.data(), n));
    }

    // A data block from the cache, or read from disk (and cached if asked).
    // An index or filter partition: like a data block, through the block
    // cache, but always checksum-verified when read from disk.
    std::shared_ptr<const Block> ReadMetaBlock(const BlockHandle& handle, bool fill_cache) const {
        BlockCache* cache = options_.block_cache.get();
        if (cache != nullptr) {
            bool from_secondary = false;
            if (auto block = cache->Lookup(cache_id_, handle.offset, &from_secondary)) {
                if (from_secondary) {
                    PerfCount(&PerfContext::block_cache_misses);
                    PerfCount(&PerfContext::secondary_cache_hits);
                    return block;
                }
                PerfCount(&PerfContext::block_cache_hits);
                return block;
            }
            PerfCount(&PerfContext::block_cache_misses);
        }
        auto block = std::make_shared<const Block>(ReadBlock(handle, /*verify=*/true));
        if (cache != nullptr && fill_cache) {
            cache->Insert(cache_id_, handle.offset, block, block->size(), CachePriority::kHigh);
        }
        return block;
    }

    // `top_value` is a top-level index value: index partition handle, then
    // filter partition handle.
    bool PartitionMayMatch(std::string_view top_value, std::string_view probe) const {
        (void)BlockHandle::DecodeFrom(top_value);
        const BlockHandle filter_handle = BlockHandle::DecodeFrom(top_value);
        const auto block = ReadMetaBlock(filter_handle, /*fill_cache=*/true);
        auto it = block->NewIterator(options_.comparator);
        it.SeekToFirst();
        if (!it.Valid() || it.value().empty()) return true;
        return filter::KeyMayMatch(probe, it.value());
    }

    std::shared_ptr<const Block> ReadDataBlock(const BlockHandle& handle, bool fill_cache,
                                               RateLimiter* limiter = nullptr,
                                               ReadaheadBuffer* readahead = nullptr) const {
        BlockCache* cache = options_.block_cache.get();
        if (cache != nullptr) {
            bool from_secondary = false;
            if (auto block = cache->Lookup(cache_id_, handle.offset, &from_secondary)) {
                if (from_secondary) {
                    PerfCount(&PerfContext::block_cache_misses);
                    PerfCount(&PerfContext::secondary_cache_hits);
                    return block;
                }
                if (readahead != nullptr) readahead->Note(handle.offset, handle.size + kBlockTrailerSize);
                PerfCount(&PerfContext::block_cache_hits);
                return block;
            }
            PerfCount(&PerfContext::block_cache_misses);
        }
        auto block =
                std::make_shared<const Block>(ReadBlock(handle, options_.verify_checksums, readahead, limiter));
        if (cache != nullptr && fill_cache) {
            cache->Insert(cache_id_, handle.offset, block, block->size());
        }
        return block;
    }

    std::unique_ptr<RandomAccessFile> file_;
    Options options_;
    std::unique_ptr<Block> index_block_;
    std::string filter_;
    bool partitioned_index_ = false;   // index_block_ is the top-level index (format v3)
    bool partitioned_filter_ = false;  // filter_ is empty; one filter per partition
    bool filter_whole_keys_ = true;        // v1 filters always hold whole keys
    bool prefix_filter_matches_ = false;   // filter holds the current extractor's prefixes
    MetaMap properties_;
    std::unique_ptr<ZstdDictDecompressor> dictionary_;  // tables written with Options::zstd_dict_bytes
    RangeTombstonesRef range_tombstones_;
    uint64_t cache_id_ = 0;
};

} // namespace sstable
