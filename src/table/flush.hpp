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
#include "engine/posix_io.hpp"
#include "table/file.hpp"
#include "table/format.hpp"
#include "table/table_builder.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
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
    uint64_t num_range_deletions = 0;  // range tombstones (fragment x seq pairs)
    uint32_t file_checksum = 0;        // CRC32C of the whole file as written
    uint64_t num_deletions = 0;        // point tombstones (Delete and SingleDelete)
};

// The key range of a table covers its range tombstones too: smallest is at
// most the first tombstone's begin, and largest at least the "sentinel"
// (end, kMaxSequenceNumber, kTypeRangeDeletion) of the last one. The
// sentinel sorts before every real version of `end`, so the range covers
// exactly the keys the tombstone covers (its end is exclusive), and the next
// table in a level may start at `end`. See Version::FindFile.
inline InternalKey RangeTombstoneSentinel(std::string_view end) {
    return InternalKey(end, kMaxSequenceNumber, ValueType::kTypeRangeDeletion);
}

inline bool IsRangeTombstoneSentinel(const InternalKey& key) {
    return key.type() == ValueType::kTypeRangeDeletion && key.sequence_number() == kMaxSequenceNumber;
}

// "<dir>/000042.sst"
inline std::filesystem::path TableFileName(const std::filesystem::path& dir, uint64_t number) {
    char name[32];
    std::snprintf(name, sizeof(name), "%06llu.sst", static_cast<unsigned long long>(number));
    return dir / name;
}

// Writes one table under its final name, crash-safely: entries go to
// "<name>.tmp", and Finish() fsyncs it, renames it into place and fsyncs the
// directory. Destroying an unfinished writer removes the temporary file, so
// a failure never leaves a partial table under a real table name.
//
// Tracks the metadata (key range, entry count, max sequence) a manifest
// needs. Used by memtable flushes and by compaction.
class TableFileWriter {
public:
    TableFileWriter(const std::filesystem::path& dir, uint64_t file_number, const Options& options)
        : dir_(dir),
          final_path_(TableFileName(dir, file_number)),
          tmp_path_(final_path_.string() + ".tmp"),
          options_(options),
          builder_(tmp_path_, options) {
        meta_.number = file_number;
        meta_.path = final_path_;
    }

    TableFileWriter(const TableFileWriter&) = delete;
    TableFileWriter& operator=(const TableFileWriter&) = delete;

    ~TableFileWriter() {
        if (!finished_) {
            builder_.Abandon();  // removes the .tmp file
        }
    }

    // `internal_key` must be an encoded internal key greater than every key
    // added before.
    void Add(std::string_view internal_key, std::string_view value) {
        builder_.Add(internal_key, value);
        const ParsedInternalKey parsed = ParseInternalKey(internal_key);
        const InternalKey key(parsed.user_key, parsed.sequence, parsed.type);
        if (builder_.NumEntries() == 1) {
            meta_.smallest = key;
        }
        meta_.largest = key;
        meta_.max_sequence = std::max(meta_.max_sequence, parsed.sequence);
        if (IsPointDeletion(parsed.type)) ++meta_.num_deletions;
    }

    // Range tombstones for the table's range deletion block (replaces any
    // set before). They widen the table's key range, see above.
    void SetRangeTombstones(FragmentedRangeTombstones tombstones) {
        range_tombstones_ = tombstones;  // kept for Finish()
        builder_.SetRangeTombstones(std::move(tombstones));
    }

    // Whether Finish() would write a table with anything in it.
    [[nodiscard]] bool HasData() const noexcept { return builder_.NumEntries() > 0 || !range_tombstones_.empty(); }

    [[nodiscard]] uint64_t NumEntries() const noexcept { return builder_.NumEntries(); }
    // Bytes written so far: an estimate of the final size, used to cut
    // compaction output into files of a target size.
    [[nodiscard]] uint64_t FileSize() const noexcept { return builder_.FileSize(); }

    FileMetaData Finish() {
        meta_.num_entries = builder_.NumEntries();
        if (!range_tombstones_.empty()) {
            const auto& fragments = range_tombstones_.fragments();
            const InternalKey first(fragments.front().begin, fragments.front().seqs.front(),
                                    ValueType::kTypeRangeDeletion);
            const InternalKey sentinel = RangeTombstoneSentinel(fragments.back().end);
            const InternalKeyLess less{options_.comparator};
            if (meta_.num_entries == 0 || less(first, meta_.smallest)) meta_.smallest = first;
            if (meta_.num_entries == 0 || less(meta_.largest, sentinel)) meta_.largest = sentinel;
            for (const auto& f : fragments) meta_.max_sequence = std::max(meta_.max_sequence, f.seqs.front());
            meta_.num_range_deletions = range_tombstones_.NumTombstones();
        }
        meta_.file_size = builder_.Finish();
        meta_.file_checksum = builder_.FileChecksum();
        finished_ = true;
        try {
            io::Rename(tmp_path_, final_path_);
            if (options_.sync) {
                SyncDirectory(dir_);
            }
        } catch (...) {
            std::error_code ec;
            std::filesystem::remove(tmp_path_, ec);
            std::filesystem::remove(final_path_, ec);
            throw;
        }
        return meta_;
    }

private:
    std::filesystem::path dir_;
    std::filesystem::path final_path_;
    std::filesystem::path tmp_path_;
    Options options_;
    TableBuilder builder_;
    FragmentedRangeTombstones range_tombstones_;
    FileMetaData meta_;
    bool finished_ = false;
};

// Writes every entry of `mem` (including tombstones, range tombstones and
// all versions) into a
// new table `TableFileName(dir, file_number)`.
//
// The memtable must no longer receive writes (it is "immutable"); the caller
// keeps ownership. Returns std::nullopt and creates no file if `mem` is empty.
// On failure the temporary file is removed and the exception is rethrown.
//
// `transform`, if set, may rewrite each entry's type and value before it is
// written (key-value separation: see engine/blob.hpp).
using EntryTransform = std::function<void(std::string_view user_key, ValueType& type, std::string& value)>;

inline std::optional<FileMetaData> FlushMemTable(const MemTable& mem,
                                                 const std::filesystem::path& dir,
                                                 uint64_t file_number,
                                                 const Options& options = {},
                                                 const EntryTransform& transform = {}) {
    if (mem.Empty()) {
        return std::nullopt;
    }
    std::filesystem::create_directories(dir);
    TableFileWriter writer(dir, file_number, options);
    std::string value;
    for (auto it = mem.begin(); it != mem.end(); ++it) {
        if (!transform) {
            writer.Add(EncodeInternalKey(it.key()), it.value());
            continue;
        }
        const InternalKey& key = it.key();
        ValueType type = key.type();
        value.assign(it.value());
        transform(key.user_key(), type, value);
        writer.Add(EncodeInternalKey(key.user_key(), key.sequence_number(), type), value);
    }
    if (mem.HasRangeTombstones()) {
        writer.SetRangeTombstones(FragmentedRangeTombstones(mem.RangeTombstones(), mem.comparator()));
    }
    return writer.Finish();
}

} // namespace sstable
