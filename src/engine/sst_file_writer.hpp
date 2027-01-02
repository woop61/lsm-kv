#pragma once

// SstFileWriter: builds a sorted table outside any database, for bulk
// loading with DB::IngestExternalFiles().
//
//   SstFileWriter writer;
//   writer.Open("/tmp/batch-0001.sst");
//   for (auto& [k, v] : sorted_rows) writer.Put(k, v);   // keys ascending
//   writer.Finish();
//   db->IngestExternalFiles({"/tmp/batch-0001.sst"});
//
// Loading this way skips the WAL, the memtable and the flush: the data is
// written once here, then copied into the database (with its sequence
// number filled in) and placed directly in the deepest level it fits in.
//
// Keys must be added in strictly increasing order (each key once). Entries
// carry sequence number 0, which ingestion replaces. The table uses the
// same format and options (block size, compression, bloom filter) as the
// database's own tables; pass the DB's table_options to match it.

#include "table/table_builder.hpp"
#include "engine/internal_key.hpp"
#include "engine/wide_columns.hpp"
#include "engine/posix_io.hpp"

#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

struct ExternalSstFileInfo {
    std::filesystem::path path;
    std::string smallest_key;
    std::string largest_key;
    uint64_t num_entries = 0;
    uint64_t file_size = 0;
};

class SstFileWriter {
public:
    explicit SstFileWriter(sstable::Options options = {}) : options_(std::move(options)) {
        options_.block_cache = nullptr;  // nothing reads these blocks here
        options_.rate_limiter = nullptr;
    }

    SstFileWriter(const SstFileWriter&) = delete;
    SstFileWriter& operator=(const SstFileWriter&) = delete;

    // Starts a new file at `path` (written as `path`.tmp until Finish()).
    // An unfinished previous file is abandoned.
    void Open(const std::filesystem::path& path) {
        builder_.reset();
        path_ = path;
        tmp_path_ = path;
        tmp_path_ += ".tmp";
        builder_.emplace(tmp_path_, options_);
        info_ = ExternalSstFileInfo{};
        info_.path = path;
    }

    void Put(std::string_view key, std::string_view value) { Add(key, ValueType::kTypeValue, value); }
    // A wide-column entity (see DB::PutEntity); throws invalid_argument for
    // bad columns.
    void PutEntity(std::string_view key, const WideColumns& columns) {
        Add(key, ValueType::kTypeWideColumnEntity, EncodeWideColumns(columns));
    }
    // Ingested, this deletes the key from the database.
    void Delete(std::string_view key) { Add(key, ValueType::kTypeDeletion, {}); }

    [[nodiscard]] uint64_t NumEntries() const noexcept { return info_.num_entries; }
    [[nodiscard]] uint64_t FileSize() const noexcept { return builder_ ? builder_->FileSize() : 0; }

    // Writes the rest of the file, syncs it (with options.sync) and moves it
    // to its final path. Throws std::logic_error if nothing was added.
    ExternalSstFileInfo Finish() {
        if (!builder_) throw std::logic_error("SstFileWriter::Finish without Open");
        if (info_.num_entries == 0) throw std::logic_error("SstFileWriter::Finish: the file is empty");
        info_.file_size = builder_->Finish();
        builder_.reset();
        io::Rename(tmp_path_, path_);
        return info_;
    }

private:
    void Add(std::string_view key, ValueType type, std::string_view value) {
        if (!builder_) throw std::logic_error("SstFileWriter: call Open first");
        if (info_.num_entries > 0 && sstable::CompareUserKeys(options_.comparator, key, info_.largest_key) <= 0) {
            throw std::invalid_argument("SstFileWriter: keys must be added in strictly increasing order");
        }
        builder_->Add(sstable::EncodeInternalKey(key, 0, type), value);
        if (info_.num_entries == 0) info_.smallest_key.assign(key);
        info_.largest_key.assign(key);
        ++info_.num_entries;
    }

    sstable::Options options_;
    std::filesystem::path path_;
    std::filesystem::path tmp_path_;
    std::optional<sstable::TableBuilder> builder_;
    ExternalSstFileInfo info_;
};
