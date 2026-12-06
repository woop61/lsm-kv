#pragma once

// Flushing an immutable memtable to a new level-0 SSTable.
//
// The table is written to "<name>.tmp", fsync'ed, then atomically renamed to
// its final name and the directory is fsync'ed. A crash at any point leaves
// either no table or a complete one, never a partial file under the final
// name, so the WAL that backs the memtable may be dropped only after
// FlushMemTable() returns.

#include "engine/internal_key.hpp"
#include "engine/memtable.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "table/table_builder.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <string>
#include <system_error>

namespace sstable {

// Metadata describing a finished table, as a manifest would record it.
struct FileMetaData {
    uint64_t number = 0;
    std::filesystem::path path;
    uint64_t file_size = 0;
    uint64_t num_entries = 0;
    InternalKey smallest;  // smallest internal key in the table
    InternalKey largest;   // largest internal key in the table
    SequenceNumber max_sequence = 0;
};

// "<dir>/000042.sst"
inline std::filesystem::path TableFileName(const std::filesystem::path& dir, uint64_t number) {
    char name[32];
    std::snprintf(name, sizeof(name), "%06llu.sst", static_cast<unsigned long long>(number));
    return dir / name;
}

// Writes every entry of `mem` (including tombstones and all versions) into a
// new table `TableFileName(dir, file_number)`.
//
// The memtable must no longer receive writes (it is "immutable"); the caller
// keeps ownership. Returns std::nullopt and creates no file if `mem` is empty.
// On failure the temporary file is removed and the exception is rethrown.
inline std::optional<FileMetaData> FlushMemTable(const MemTable& mem,
                                                 const std::filesystem::path& dir,
                                                 uint64_t file_number,
                                                 const Options& options = {}) {
    if (mem.begin() == mem.end()) {
        return std::nullopt;
    }

    std::filesystem::create_directories(dir);
    const std::filesystem::path final_path = TableFileName(dir, file_number);
    std::filesystem::path tmp_path = final_path;
    tmp_path += ".tmp";

    FileMetaData meta;
    meta.number = file_number;
    meta.path = final_path;

    try {
        TableBuilder builder(tmp_path, options);
        bool first = true;
        for (auto it = mem.begin(); it != mem.end(); ++it) {
            const InternalKey& key = it.key();
            builder.Add(key, it.value());
            if (first) {
                meta.smallest = key;
                first = false;
            }
            meta.largest = key;
            meta.max_sequence = std::max(meta.max_sequence, key.sequence_number());
        }
        meta.num_entries = builder.NumEntries();
        meta.file_size = builder.Finish();

        std::filesystem::rename(tmp_path, final_path);
        if (options.sync) {
            SyncDirectory(dir);
        }
    } catch (...) {
        std::error_code ec;
        std::filesystem::remove(tmp_path, ec);
        throw;
    }
    return meta;
}

} // namespace sstable
