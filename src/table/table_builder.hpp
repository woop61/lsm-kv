#pragma once

// Builds an immutable SSTable file from entries added in sorted order.
// See table/format.hpp for the file layout.

#include "table/block.hpp"
#include "table/ribbon_filter.hpp"
#include "engine/coding.hpp"
#include "table/compression.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "table/meta_block.hpp"
#include "table/prefix_extractor.hpp"
#include "table/range_del.hpp"
#include "engine/crc32.hpp"
#include "engine/crc32c.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace sstable {

class TableBuilder {
public:
    TableBuilder(const std::filesystem::path& path, Options options = {})
        : options_(options),
          file_(path, options.rate_limiter.get()),
          data_block_(options.block_restart_interval,
                      options.data_block_hash_index ? std::max(options.data_block_hash_util_ratio, 0.01) : 0,
                      options.comparator),
          index_block_(1, 0, options.comparator),
          partitioned_(options.index_partition_size > 0),
          partition_filters_(partitioned_ && options.partition_filters && options.bloom_bits_per_key > 0),
          buffering_(options.compression == CompressionType::kZstd && options.zstd_dict_bytes > 0 &&
                     CompressionSupported(CompressionType::kZstd)) {
        if (options_.block_size == 0) {
            throw std::invalid_argument("block_size must be positive");
        }
        if (!CompressionSupported(options_.compression)) {
            throw std::invalid_argument(std::string("compression '") + CompressionName(options_.compression) +
                                        "' is not available in this build");
        }
    }

    // If neither Finish() nor Abandon() was called, the partial file is removed.
    ~TableBuilder() {
        if (!closed_) {
            Abandon();
        }
    }

    TableBuilder(const TableBuilder&) = delete;
    TableBuilder& operator=(const TableBuilder&) = delete;

    // Adds an entry. `internal_key` must be an encoded internal key strictly
    // greater than every previously added key.
    void Add(std::string_view internal_key, std::string_view value) {
        EnsureOpen();
        ParseInternalKey(internal_key);  // validates the encoding
        if (num_entries_ > 0 && CompareInternalKeys(options_.comparator, internal_key, last_key_) <= 0) {
            throw std::invalid_argument("TableBuilder::Add: keys must be strictly increasing");
        }

        if (num_entries_ == 0) {
            smallest_key_.assign(internal_key);
        }

        if (options_.bloom_bits_per_key > 0) {
            // With timestamps the filter holds keys without them: a lookup
            // can't know the timestamps of the versions it looks for.
            const size_t ts = TimestampSize(options_.comparator);
            const std::string_view user_key = StripTimestamp(ExtractUserKey(internal_key), ts);
            // Consecutive versions of one user key share a single filter
            // entry, and consecutive keys with one prefix share the prefix's.
            // A key or prefix that continues into a new filter partition
            // goes into that partition's filter too.
            if (options_.whole_key_filtering &&
                (num_entries_ == 0 || new_partition_ || StripTimestamp(ExtractUserKey(last_key_), ts) != user_key)) {
                filter_keys_.emplace_back(user_key);
            }
            const PrefixExtractor* extractor = options_.prefix_extractor.get();
            if (extractor != nullptr && extractor->InDomain(user_key)) {
                const std::string_view prefix = extractor->Transform(user_key);
                if (!has_last_prefix_ || new_partition_ || prefix != last_prefix_) {
                    filter_keys_.emplace_back(prefix);
                    last_prefix_.assign(prefix);
                    has_last_prefix_ = true;
                }
            }
        }

        new_partition_ = false;
        last_key_.assign(internal_key);
        data_block_.Add(internal_key, value);
        ++num_entries_;

        if (data_block_.CurrentSizeEstimate() >= options_.block_size) {
            FlushDataBlock();
        }
    }

    void Add(const InternalKey& key, std::string_view value) {
        Add(EncodeInternalKey(key), value);
    }

    // Range tombstones to store in the table's range deletion block
    // (replaces any set before). May be called any time before Finish().
    void SetRangeTombstones(FragmentedRangeTombstones tombstones) {
        EnsureOpen();
        range_tombstones_ = std::move(tombstones);
    }

    // Writes the remaining blocks and the footer, syncs (if configured) and
    // closes the file. Returns the final file size.
    uint64_t Finish() {
        EnsureOpen();
        FlushDataBlock();
        if (buffering_) ReleaseBufferedBlocks();

        Footer footer;
        MetaMap metaindex;
        MetaMap properties;
        auto add_meta = [&](std::string_view name, const BlockHandle& handle) {
            std::string encoded;
            handle.EncodeTo(encoded);
            metaindex.emplace(std::string(name), std::move(encoded));
        };

        if (!options_.comparator->IsBytewise()) {
            properties.emplace(std::string(kPropComparator), options_.comparator->Name());
        }
        auto filter_properties = [&] {
            properties.emplace(std::string(kPropWholeKeyFiltering), options_.whole_key_filtering ? "1" : "0");
            if (options_.prefix_extractor) {
                properties.emplace(std::string(kPropPrefixExtractor), options_.prefix_extractor->Name());
            }
        };

        if (partitioned_) {
            // Partitions (and their filters), then the top-level index over
            // them, right after the data: a reader that only wants the data
            // needs nothing past the top-level index.
            CutPartition();
            BlockBuilder top(1, 0, options_.comparator);
            std::string value;
            for (const Partition& partition : partitions_) {
                value.clear();
                WriteRawBlock(partition.index).EncodeTo(value);
                if (partition_filters_) {
                    BlockBuilder filter_block(1);
                    filter_block.Add("f", partition.filter);
                    WriteRawBlock(filter_block.Finish()).EncodeTo(value);
                }
                top.Add(partition.last_key, value);
            }
            footer.version = kFormatVersionPartitioned;
            footer.index_handle = WriteRawBlock(top.Finish());
            properties.emplace(std::string(kPropIndexPartitions), std::to_string(partitions_.size()));
            if (partition_filters_) {
                properties.emplace(std::string(kPropPartitionedFilter), "1");
                filter_properties();
            }
            partitions_.clear();
            partitions_.shrink_to_fit();
        } else {
            // Index block first, right after the data.
            footer.index_handle = WriteRawBlock(index_block_.Finish());
        }

        // Filter block (only if it has something in it).
        if (!partition_filters_ && options_.bloom_bits_per_key > 0 && !filter_keys_.empty()) {
            std::string filter;
            filter::CreateFilter(options_.filter_type, options_.bloom_bits_per_key, filter_keys_, filter);
            add_meta(kFilterBlockName, WriteRawBlock(filter));
            filter_keys_.clear();
            filter_keys_.shrink_to_fit();
            filter_properties();
        }

        if (!range_tombstones_.empty()) {
            add_meta(kRangeDelBlockName, WriteRawBlock(range_tombstones_.Encode()));
            properties.emplace(std::string(kPropNumRangeDeletions),
                               std::to_string(range_tombstones_.NumTombstones()));
        }

        if (!dictionary_.empty()) {
            add_meta(kCompressionDictBlockName, WriteRawBlock(dictionary_));
            properties.emplace(std::string(kPropCompressionDictBytes), std::to_string(dictionary_.size()));
        }
        properties.emplace(std::string(kPropNumEntries), std::to_string(num_entries_));
        properties.emplace(std::string(kPropCompression), CompressionName(options_.compression));
        if (!options_.column_family_name.empty()) {
            properties.emplace(std::string(kPropColumnFamilyId), std::to_string(options_.column_family_id));
            properties.emplace(std::string(kPropColumnFamilyName), options_.column_family_name);
        }
        add_meta(kPropertiesBlockName, WriteRawBlock(EncodeMetaBlock(properties)));
        footer.meta_handle = WriteRawBlock(EncodeMetaBlock(metaindex));

        std::string footer_encoding;
        footer.EncodeTo(footer_encoding);
        Append(footer_encoding);
        offset_ += footer_encoding.size();

        if (options_.sync) {
            file_.Sync();
        }
        file_.Close();
        closed_ = true;
        return offset_;
    }

    // Stops building and deletes the partially written file.
    void Abandon() noexcept {
        file_.Close();
        closed_ = true;
        std::error_code ec;
        std::filesystem::remove(file_.path(), ec);
    }

    [[nodiscard]] uint64_t NumEntries() const noexcept { return num_entries_; }
    // Bytes written so far (the final size once Finish() has returned).
    // While data blocks are held back for the dictionary, their raw size
    // counts, so callers that cut files at a size still see them grow.
    [[nodiscard]] uint64_t FileSize() const noexcept { return offset_ + buffered_bytes_; }
    [[nodiscard]] std::string_view SmallestKey() const noexcept { return smallest_key_; }
    [[nodiscard]] std::string_view LargestKey() const noexcept { return last_key_; }
    // CRC32C of every byte written (of the whole file, once Finish() has
    // returned): what fileutil::FileChecksum computes from the file.
    [[nodiscard]] uint32_t FileChecksum() const noexcept { return file_crc_; }
    // Data blocks stored compressed (the rest were not worth it).
    [[nodiscard]] uint64_t CompressedBlocks() const noexcept { return compressed_blocks_; }

private:
    void Append(std::string_view data) {
        file_.Append(data);
        file_crc_ = crc32c::Extend(file_crc_, data.data(), data.size());
    }

    void EnsureOpen() const {
        if (closed_) {
            throw std::logic_error("TableBuilder used after Finish() or Abandon()");
        }
    }

    void FlushDataBlock() {
        if (data_block_.empty()) {
            return;
        }
        if (buffering_) {
            // Held back until the dictionary is trained on them.
            buffered_.push_back(Buffered{std::string(data_block_.Finish()), last_key_});
            buffered_bytes_ += buffered_.back().raw.size();
            data_block_.Reset();
            const size_t limit = options_.zstd_max_train_bytes > 0 ? options_.zstd_max_train_bytes
                                                                   : 10 * options_.zstd_dict_bytes;
            if (buffered_bytes_ >= limit) ReleaseBufferedBlocks();
            return;
        }
        const BlockHandle handle = WriteBlock(data_block_.Finish());
        data_block_.Reset();
        AddIndexEntry(last_key_, handle);
        MaybeCutPartition();
    }

    // Index entry: last key of the block -> handle. Any key <= last key
    // that is greater than the previous block's last key lives there.
    void AddIndexEntry(std::string_view last_key, const BlockHandle& handle) {
        std::string handle_encoding;
        handle.EncodeTo(handle_encoding);
        index_block_.Add(last_key, handle_encoding);
    }

    void MaybeCutPartition() {
        if (partitioned_ && index_block_.CurrentSizeEstimate() >= options_.index_partition_size) {
            CutPartition();
        }
    }

    // Trains the dictionary on the held-back blocks (training can fail on
    // too little or too uniform data: then there is none), then writes
    // them. Their index entries go into one partition, cut only after the
    // last of them: the filter keys collected meanwhile belong to all of
    // them, so the partition must hold all of them.
    void ReleaseBufferedBlocks() {
        buffering_ = false;
        std::vector<std::string_view> samples;
        samples.reserve(buffered_.size());
        for (const Buffered& b : buffered_) samples.push_back(b.raw);
        dictionary_ = TrainZstdDictionary(samples, options_.zstd_dict_bytes);
        if (!dictionary_.empty()) {
            dict_compressor_ = std::make_unique<ZstdDictCompressor>(dictionary_, options_.zstd_level);
        }
        for (const Buffered& b : buffered_) AddIndexEntry(b.last_key, WriteBlock(b.raw));
        buffered_.clear();
        buffered_.shrink_to_fit();
        buffered_bytes_ = 0;
        MaybeCutPartition();
    }

    // Closes the current index partition (and its filter: the keys added
    // since the last cut are exactly those of its data blocks, since a data
    // block is flushed right after the key that fills it).
    void CutPartition() {
        if (index_block_.empty()) return;
        Partition partition;
        partition.last_key = last_key_;
        partition.index.assign(index_block_.Finish());
        index_block_.Reset();
        if (partition_filters_) {
            if (!filter_keys_.empty()) {
                filter::CreateFilter(options_.filter_type, options_.bloom_bits_per_key, filter_keys_,
                                     partition.filter);
            }
            filter_keys_.clear();
            new_partition_ = true;
        }
        partitions_.push_back(std::move(partition));
    }

    // Data blocks: compressed when that saves at least 1/8 of the block,
    // stored raw otherwise (incompressible data costs no decode time).
    BlockHandle WriteBlock(std::string_view raw) {
        if (dict_compressor_ && dict_compressor_->Compress(raw, compressed_) &&
            compressed_.size() < raw.size() - raw.size() / 8) {
            ++compressed_blocks_;
            return WriteRawBlock(compressed_, kBlockTypeZstdWithDictionary);
        }
        if (dict_compressor_) return WriteRawBlock(raw, CompressionType::kNone);
        if (options_.compression != CompressionType::kNone && compressor_.Compress(raw, compressed_) &&
            compressed_.size() < raw.size() - raw.size() / 8) {
            ++compressed_blocks_;
            return WriteRawBlock(compressed_, options_.compression);
        }
        return WriteRawBlock(raw, CompressionType::kNone);
    }

    BlockHandle WriteRawBlock(std::string_view contents, CompressionType type = CompressionType::kNone) {
        return WriteRawBlock(contents, static_cast<uint8_t>(type));
    }

    BlockHandle WriteRawBlock(std::string_view contents, uint8_t type) {
        BlockHandle handle{offset_, contents.size()};

        std::string trailer;
        trailer.push_back(static_cast<char>(type));
        uint32_t crc = crc32::Checksum(contents.data(), contents.size());
        crc = crc32::Extend(crc, trailer.data(), 1);
        coding::PutFixed32(trailer, crc);

        Append(contents);
        Append(trailer);
        offset_ += contents.size() + trailer.size();
        return handle;
    }

    Options options_;
    WritableFile file_;
    BlockBuilder data_block_;
    BlockBuilder index_block_;  // the current partition when partitioned_
    struct Partition {
        std::string last_key;
        std::string index;
        std::string filter;  // empty: no filter keys (anything may match)
    };
    bool partitioned_;
    bool partition_filters_;
    bool new_partition_ = false;
    std::vector<Partition> partitions_;
    std::vector<std::string> filter_keys_;
    std::string last_prefix_;
    bool has_last_prefix_ = false;
    FragmentedRangeTombstones range_tombstones_;
    Compressor compressor_{options_.compression, options_.zstd_level};  // keeps one zstd context
    std::string compressed_;
    uint64_t compressed_blocks_ = 0;
    // Dictionary compression: data blocks held back (with the last key of
    // each) until the dictionary is trained.
    struct Buffered {
        std::string raw;
        std::string last_key;
    };
    bool buffering_;
    std::vector<Buffered> buffered_;
    size_t buffered_bytes_ = 0;
    std::string dictionary_;
    std::unique_ptr<ZstdDictCompressor> dict_compressor_;

    std::string smallest_key_;
    std::string last_key_;
    uint64_t num_entries_ = 0;
    uint64_t offset_ = 0;
    uint32_t file_crc_ = 0;
    bool closed_ = false;
};

} // namespace sstable
