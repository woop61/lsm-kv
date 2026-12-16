#pragma once

// Builds an immutable SSTable file from entries added in sorted order.
// See table/format.hpp for the file layout.

#include "table/block.hpp"
#include "table/bloom_filter.hpp"
#include "engine/coding.hpp"
#include "table/compression.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "table/meta_block.hpp"
#include "table/prefix_extractor.hpp"
#include "table/range_del.hpp"
#include "engine/crc32.hpp"

#include <cstdint>
#include <filesystem>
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
          data_block_(options.block_restart_interval),
          index_block_(1),
          filter_policy_(options.bloom_bits_per_key) {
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
        if (num_entries_ > 0 && CompareInternalKeys(internal_key, last_key_) <= 0) {
            throw std::invalid_argument("TableBuilder::Add: keys must be strictly increasing");
        }

        if (num_entries_ == 0) {
            smallest_key_.assign(internal_key);
        }

        if (options_.bloom_bits_per_key > 0) {
            const std::string_view user_key = ExtractUserKey(internal_key);
            // Consecutive versions of one user key share a single filter
            // entry, and consecutive keys with one prefix share the prefix's.
            if (options_.whole_key_filtering && (num_entries_ == 0 || ExtractUserKey(last_key_) != user_key)) {
                filter_keys_.emplace_back(user_key);
            }
            const PrefixExtractor* extractor = options_.prefix_extractor.get();
            if (extractor != nullptr && extractor->InDomain(user_key)) {
                const std::string_view prefix = extractor->Transform(user_key);
                if (!has_last_prefix_ || prefix != last_prefix_) {
                    filter_keys_.emplace_back(prefix);
                    last_prefix_.assign(prefix);
                    has_last_prefix_ = true;
                }
            }
        }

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

        Footer footer;
        MetaMap metaindex;
        MetaMap properties;
        auto add_meta = [&](std::string_view name, const BlockHandle& handle) {
            std::string encoded;
            handle.EncodeTo(encoded);
            metaindex.emplace(std::string(name), std::move(encoded));
        };

        // Index block first, right after the data: a reader that only wants
        // the data needs nothing past it.
        footer.index_handle = WriteRawBlock(index_block_.Finish());

        // Filter block (only if it has something in it).
        if (options_.bloom_bits_per_key > 0 && !filter_keys_.empty()) {
            std::string filter;
            filter_policy_.CreateFilter(filter_keys_, filter);
            add_meta(kFilterBlockName, WriteRawBlock(filter));
            filter_keys_.clear();
            filter_keys_.shrink_to_fit();
            properties.emplace(std::string(kPropWholeKeyFiltering), options_.whole_key_filtering ? "1" : "0");
            if (options_.prefix_extractor) {
                properties.emplace(std::string(kPropPrefixExtractor), options_.prefix_extractor->Name());
            }
        }

        if (!range_tombstones_.empty()) {
            add_meta(kRangeDelBlockName, WriteRawBlock(range_tombstones_.Encode()));
            properties.emplace(std::string(kPropNumRangeDeletions),
                               std::to_string(range_tombstones_.NumTombstones()));
        }

        properties.emplace(std::string(kPropNumEntries), std::to_string(num_entries_));
        if (!options_.column_family_name.empty()) {
            properties.emplace(std::string(kPropColumnFamilyId), std::to_string(options_.column_family_id));
            properties.emplace(std::string(kPropColumnFamilyName), options_.column_family_name);
        }
        add_meta(kPropertiesBlockName, WriteRawBlock(EncodeMetaBlock(properties)));
        footer.meta_handle = WriteRawBlock(EncodeMetaBlock(metaindex));

        std::string footer_encoding;
        footer.EncodeTo(footer_encoding);
        file_.Append(footer_encoding);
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
    [[nodiscard]] uint64_t FileSize() const noexcept { return offset_; }
    [[nodiscard]] std::string_view SmallestKey() const noexcept { return smallest_key_; }
    [[nodiscard]] std::string_view LargestKey() const noexcept { return last_key_; }
    // Data blocks stored compressed (the rest were not worth it).
    [[nodiscard]] uint64_t CompressedBlocks() const noexcept { return compressed_blocks_; }

private:
    void EnsureOpen() const {
        if (closed_) {
            throw std::logic_error("TableBuilder used after Finish() or Abandon()");
        }
    }

    void FlushDataBlock() {
        if (data_block_.empty()) {
            return;
        }
        const BlockHandle handle = WriteBlock(data_block_.Finish());
        data_block_.Reset();

        // Index entry: last key of the block -> handle. Any key <= last key
        // that is greater than the previous block's last key lives here.
        std::string handle_encoding;
        handle.EncodeTo(handle_encoding);
        index_block_.Add(last_key_, handle_encoding);
    }

    // Data blocks: compressed when that saves at least 1/8 of the block,
    // stored raw otherwise (incompressible data costs no decode time).
    BlockHandle WriteBlock(std::string_view raw) {
        if (options_.compression != CompressionType::kNone &&
            Compress(options_.compression, raw, options_.zstd_level, compressed_) &&
            compressed_.size() < raw.size() - raw.size() / 8) {
            ++compressed_blocks_;
            return WriteRawBlock(compressed_, options_.compression);
        }
        return WriteRawBlock(raw, CompressionType::kNone);
    }

    BlockHandle WriteRawBlock(std::string_view contents, CompressionType type = CompressionType::kNone) {
        BlockHandle handle{offset_, contents.size()};

        std::string trailer;
        trailer.push_back(static_cast<char>(type));
        uint32_t crc = crc32::Checksum(contents.data(), contents.size());
        crc = crc32::Extend(crc, trailer.data(), 1);
        coding::PutFixed32(trailer, crc);

        file_.Append(contents);
        file_.Append(trailer);
        offset_ += contents.size() + trailer.size();
        return handle;
    }

    Options options_;
    WritableFile file_;
    BlockBuilder data_block_;
    BlockBuilder index_block_;
    bloom::BloomFilterPolicy filter_policy_;
    std::vector<std::string> filter_keys_;
    std::string last_prefix_;
    bool has_last_prefix_ = false;
    FragmentedRangeTombstones range_tombstones_;
    std::string compressed_;
    uint64_t compressed_blocks_ = 0;

    std::string smallest_key_;
    std::string last_key_;
    uint64_t num_entries_ = 0;
    uint64_t offset_ = 0;
    bool closed_ = false;
};

} // namespace sstable
