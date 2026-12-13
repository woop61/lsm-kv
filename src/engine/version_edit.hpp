#pragma once

// VersionEdit: one change to the set of files that make up the database.
//
// The MANIFEST is a log of VersionEdits. Replaying every edit in order gives
// the current state: which SSTables are live, which WALs still hold data that
// is not in any SSTable (log_number), the next free file number and the last
// sequence number that was made durable in a table.
//
// Encoding: a sequence of (varint tag, value) fields. Every field is optional
// except that NewFile / DeletedFile may repeat.
//
//   kLogNumber       varint64  WALs with a number < this are obsolete
//   kNextFileNumber  varint64  next number to hand out for a WAL/SST/MANIFEST
//   kLastSequence    varint64  highest sequence number stored in a table
//   kNewFile         varint64 number, varint64 file_size,
//                    varint64 num_entries, varint64 max_sequence,
//                    length-prefixed smallest internal key,
//                    length-prefixed largest internal key
//   kDeletedFile     varint64 number            (removed by a compaction)
//   kNewFileAtLevel  varint32 level, then the kNewFile fields
//   kNewFileWithRangeDeletions
//                    varint32 level (0 allowed), the kNewFile fields, then
//                    varint64 num_range_deletions. Only written for tables
//                    that have range tombstones, so a database that never
//                    used DeleteRange stays readable by older binaries.
//
// Level-0 files are written with kNewFile, so a database that never
// compacted stays readable by binaries that predate levels; files in deeper
// levels use kNewFileAtLevel. kNewFile decodes as level 0.
//
// An unknown tag is corruption: an older binary must not silently ignore a
// field written by a newer one and drop data.

#include "engine/coding.hpp"
#include "engine/internal_key.hpp"
#include "table/flush.hpp"
#include "table/format.hpp"

#include <cstdint>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

class ManifestCorruptionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// What the manifest needs to remember about a table. The path is derived
// from the number and the DB directory, so it is not stored.
struct TableFileInfo {
    uint64_t number = 0;
    uint64_t file_size = 0;
    uint64_t num_entries = 0;
    SequenceNumber max_sequence = 0;
    InternalKey smallest;
    InternalKey largest;
    int level = 0;  // LSM level, 0 .. kNumLevels - 1
    // Range tombstones in the table. Readers only open tables with some to
    // collect them (iterators), so the manifest remembers the count.
    uint64_t num_range_deletions = 0;

    static TableFileInfo FromMeta(const sstable::FileMetaData& meta, int level = 0) {
        return TableFileInfo{meta.number,   meta.file_size, meta.num_entries, meta.max_sequence,
                             meta.smallest, meta.largest,   level,            meta.num_range_deletions};
    }

    bool operator==(const TableFileInfo&) const = default;
};

class VersionEdit {
public:
    enum Tag : uint32_t {
        kLogNumber = 1,
        kNextFileNumber = 2,
        kLastSequence = 3,
        kNewFile = 4,
        kDeletedFile = 5,
        kNewFileAtLevel = 6,
        kNewFileWithRangeDeletions = 7,
    };

    // Levels a table may live in. Kept here because the manifest validates it.
    static constexpr int kNumLevels = 7;

    std::optional<uint64_t> log_number;
    std::optional<uint64_t> next_file_number;
    std::optional<SequenceNumber> last_sequence;
    std::vector<TableFileInfo> new_files;
    std::set<uint64_t> deleted_files;

    void AddFile(TableFileInfo file) { new_files.push_back(std::move(file)); }
    void DeleteFile(uint64_t number) { deleted_files.insert(number); }

    [[nodiscard]] std::string Encode() const {
        std::string out;
        if (log_number) {
            coding::PutVarint32(out, kLogNumber);
            coding::PutVarint64(out, *log_number);
        }
        if (next_file_number) {
            coding::PutVarint32(out, kNextFileNumber);
            coding::PutVarint64(out, *next_file_number);
        }
        if (last_sequence) {
            coding::PutVarint32(out, kLastSequence);
            coding::PutVarint64(out, *last_sequence);
        }
        for (uint64_t number : deleted_files) {
            coding::PutVarint32(out, kDeletedFile);
            coding::PutVarint64(out, number);
        }
        for (const auto& f : new_files) {
            if (f.num_range_deletions > 0) {
                coding::PutVarint32(out, kNewFileWithRangeDeletions);
                coding::PutVarint32(out, static_cast<uint32_t>(f.level));
            } else if (f.level == 0) {
                coding::PutVarint32(out, kNewFile);
            } else {
                coding::PutVarint32(out, kNewFileAtLevel);
                coding::PutVarint32(out, static_cast<uint32_t>(f.level));
            }
            coding::PutVarint64(out, f.number);
            coding::PutVarint64(out, f.file_size);
            coding::PutVarint64(out, f.num_entries);
            coding::PutVarint64(out, f.max_sequence);
            coding::PutLengthPrefixed(out, sstable::EncodeInternalKey(f.smallest));
            coding::PutLengthPrefixed(out, sstable::EncodeInternalKey(f.largest));
            if (f.num_range_deletions > 0) coding::PutVarint64(out, f.num_range_deletions);
        }
        return out;
    }

    // Throws ManifestCorruptionError on malformed input.
    static VersionEdit Decode(std::string_view input) {
        VersionEdit edit;
        auto fail = [](const std::string& what) -> void {
            throw ManifestCorruptionError("malformed version edit: " + what);
        };
        auto varint = [&](const char* field) -> uint64_t {
            auto v = coding::GetVarint64(input);
            if (!v) fail(field);
            return *v;
        };
        auto internal_key = [&](const char* field) -> InternalKey {
            auto encoded = coding::GetLengthPrefixed(input);
            if (!encoded || encoded->size() < sstable::kInternalKeyTrailerSize) fail(field);
            try {
                const auto parsed = sstable::ParseInternalKey(*encoded);
                return InternalKey(parsed.user_key, parsed.sequence, parsed.type);
            } catch (const sstable::CorruptionError&) {
                fail(field);
            }
            return {};
        };

        while (!input.empty()) {
            auto tag = coding::GetVarint32(input);
            if (!tag) fail("tag");
            switch (*tag) {
                case kLogNumber:
                    edit.log_number = varint("log number");
                    break;
                case kNextFileNumber:
                    edit.next_file_number = varint("next file number");
                    break;
                case kLastSequence:
                    edit.last_sequence = varint("last sequence");
                    break;
                case kNewFile:
                case kNewFileAtLevel:
                case kNewFileWithRangeDeletions: {
                    TableFileInfo f;
                    if (*tag != kNewFile) {
                        auto level = coding::GetVarint32(input);
                        const bool zero_ok = *tag == kNewFileWithRangeDeletions;
                        if (!level || (*level == 0 && !zero_ok) || *level >= static_cast<uint32_t>(kNumLevels)) {
                            fail("level");
                        }
                        f.level = static_cast<int>(*level);
                    }
                    f.number = varint("file number");
                    f.file_size = varint("file size");
                    f.num_entries = varint("entry count");
                    f.max_sequence = varint("max sequence");
                    f.smallest = internal_key("smallest key");
                    f.largest = internal_key("largest key");
                    if (*tag == kNewFileWithRangeDeletions) {
                        f.num_range_deletions = varint("range deletion count");
                        if (f.num_range_deletions == 0) fail("range deletion count");
                    }
                    edit.new_files.push_back(std::move(f));
                    break;
                }
                case kDeletedFile:
                    edit.deleted_files.insert(varint("deleted file number"));
                    break;
                default:
                    fail("unknown tag " + std::to_string(*tag));
            }
        }
        return edit;
    }

    bool operator==(const VersionEdit&) const = default;
};
