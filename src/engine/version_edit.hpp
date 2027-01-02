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
// Column families (engine/column_family.hpp). The fields above describe the
// default column family (id 0): kLogNumber is its log number, and its
// tables use the tags above. Other column families use
//   kNewFileForColumnFamily  varint32 column family, varint32 level, the
//                            kNewFile fields, varint64 num_range_deletions
//   kColumnFamilyAdd         varint32 id, length-prefixed name
//   kColumnFamilyDrop        varint32 id (its tables go with it)
//   kColumnFamilyLogNumber   varint32 id, varint64 log number: WALs with a
//                            smaller number hold none of its unflushed data
//   kMaxColumnFamily         varint32 highest id ever used (ids of dropped
//                            column families are never reused)
// so a database that never created a column family is written exactly as
// before, and one that did is refused by older binaries (unknown tag).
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
#include <map>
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
    uint32_t column_family = 0;  // see engine/column_family.hpp
    // Range tombstones in the table. Readers only open tables with some to
    // collect them (iterators), so the manifest remembers the count.
    uint64_t num_range_deletions = 0;
    // When the table's data was first written to a table, in Unix seconds
    // (0: unknown). Compaction outputs keep the oldest time of their inputs.
    // Used by FIFO compaction's TTL.
    uint64_t creation_time = 0;
    // Blob files the table has blob indexes into, ascending (see
    // engine/blob.hpp).
    std::vector<uint64_t> blob_files;
    // Record bytes the table points to in each of blob_files (same order),
    // for blob garbage accounting; empty if the build that wrote the table
    // didn't record them.
    std::vector<uint64_t> blob_bytes;
    // When this table was written, in Unix seconds, if that differs from
    // creation_time (a compaction output: creation_time is its oldest
    // input's); 0 otherwise. Used by periodic compaction, and only recorded
    // while that is on, so that manifests stay readable by older builds.
    uint64_t write_time = 0;
    // CRC32C of the whole table file (DB::VerifyChecksums and BackupEngine
    // compare it), recorded while Options::file_checksums is on.
    std::optional<uint32_t> file_checksum;
    // Point tombstones in the table, recorded while deletion-triggered
    // compaction is on (CompactionOptions::deletion_trigger_ratio); 0 when
    // unknown.
    uint64_t num_deletions = 0;
    // Where the file lives: 0 = the database directory, i > 0 =
    // Options::db_paths[i - 1]. Recorded only when nonzero.
    uint32_t path_id = 0;

    static TableFileInfo FromMeta(const sstable::FileMetaData& meta, int level = 0, uint32_t column_family = 0,
                                  uint64_t creation_time = 0) {
        return TableFileInfo{meta.number, meta.file_size, meta.num_entries, meta.max_sequence,
                             meta.smallest, meta.largest, level, column_family, meta.num_range_deletions,
                             creation_time, {}, {}, 0, std::nullopt, 0, 0};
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
        kNewFileForColumnFamily = 8,
        kColumnFamilyAdd = 9,
        kColumnFamilyDrop = 10,
        kColumnFamilyLogNumber = 11,
        kMaxColumnFamily = 12,
        // Follows the new-file record it belongs to: file number, Unix seconds.
        kFileCreationTime = 13,
        // Follows the new-file record it belongs to: file number, count,
        // then that many blob file numbers.
        kFileBlobReferences = 14,
        kFileBlobBytes = 15,
        // Follows the new-file record it belongs to: file number, Unix
        // seconds (TableFileInfo::write_time).
        kFileWriteTime = 16,
        // Follows the new-file record it belongs to: file number, CRC32C
        // of the whole file (TableFileInfo::file_checksum).
        kFileChecksum = 17,
        // Follows the new-file record it belongs to: file number, point
        // tombstones in it (TableFileInfo::num_deletions).
        kFileDeletions = 18,
        // Follows the new-file record it belongs to: file number, path id
        // (TableFileInfo::path_id, Options::db_paths).
        kFilePath = 19,
        // The name of the key order (Options::comparator). Written only for
        // a comparator other than the bytewise one, so a bytewise database's
        // manifest stays readable by older builds.
        kComparator = 20,
    };

    // Levels a table may live in. Kept here because the manifest validates it.
    static constexpr int kNumLevels = 7;

    std::optional<uint64_t> log_number;
    std::optional<uint64_t> next_file_number;
    std::optional<SequenceNumber> last_sequence;
    std::vector<TableFileInfo> new_files;
    std::set<uint64_t> deleted_files;
    // Column families other than the default one.
    std::map<uint32_t, std::string> added_column_families;  // id -> name
    std::set<uint32_t> dropped_column_families;
    std::map<uint32_t, uint64_t> column_family_log_numbers;
    std::optional<uint32_t> max_column_family;
    std::optional<std::string> comparator;  // kComparator

    void AddFile(TableFileInfo file) { new_files.push_back(std::move(file)); }
    void DeleteFile(uint64_t number) { deleted_files.insert(number); }
    // The log number of any column family (the default one: log_number).
    void SetLogNumber(uint32_t column_family, uint64_t number) {
        if (column_family == 0) {
            log_number = number;
        } else {
            column_family_log_numbers[column_family] = number;
        }
    }

    [[nodiscard]] std::string Encode() const {
        std::string out;
        if (comparator) {
            coding::PutVarint32(out, kComparator);
            coding::PutLengthPrefixed(out, *comparator);
        }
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
        if (max_column_family) {
            coding::PutVarint32(out, kMaxColumnFamily);
            coding::PutVarint32(out, *max_column_family);
        }
        for (const auto& [id, name] : added_column_families) {
            coding::PutVarint32(out, kColumnFamilyAdd);
            coding::PutVarint32(out, id);
            coding::PutLengthPrefixed(out, name);
        }
        for (const auto& [id, number] : column_family_log_numbers) {
            coding::PutVarint32(out, kColumnFamilyLogNumber);
            coding::PutVarint32(out, id);
            coding::PutVarint64(out, number);
        }
        for (uint64_t number : deleted_files) {
            coding::PutVarint32(out, kDeletedFile);
            coding::PutVarint64(out, number);
        }
        for (const auto& f : new_files) {
            if (f.column_family != 0) {
                coding::PutVarint32(out, kNewFileForColumnFamily);
                coding::PutVarint32(out, f.column_family);
                coding::PutVarint32(out, static_cast<uint32_t>(f.level));
            } else if (f.num_range_deletions > 0) {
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
            if (f.num_range_deletions > 0 || f.column_family != 0) coding::PutVarint64(out, f.num_range_deletions);
            if (f.creation_time != 0) {
                coding::PutVarint32(out, kFileCreationTime);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, f.creation_time);
            }
            if (f.num_deletions != 0) {
                coding::PutVarint32(out, kFileDeletions);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, f.num_deletions);
            }
            if (f.path_id != 0) {
                coding::PutVarint32(out, kFilePath);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, f.path_id);
            }
            if (f.file_checksum) {
                coding::PutVarint32(out, kFileChecksum);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, *f.file_checksum);
            }
            if (f.write_time != 0) {
                coding::PutVarint32(out, kFileWriteTime);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, f.write_time);
            }
            if (!f.blob_files.empty()) {
                coding::PutVarint32(out, kFileBlobReferences);
                coding::PutVarint64(out, f.number);
                coding::PutVarint64(out, f.blob_files.size());
                for (uint64_t b : f.blob_files) coding::PutVarint64(out, b);
                if (f.blob_bytes.size() == f.blob_files.size()) {
                    coding::PutVarint32(out, kFileBlobBytes);
                    coding::PutVarint64(out, f.number);
                    for (uint64_t b : f.blob_bytes) coding::PutVarint64(out, b);
                }
            }
        }
        for (uint32_t id : dropped_column_families) {
            coding::PutVarint32(out, kColumnFamilyDrop);
            coding::PutVarint32(out, id);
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
                case kNewFileWithRangeDeletions:
                case kNewFileForColumnFamily: {
                    TableFileInfo f;
                    if (*tag == kNewFileForColumnFamily) {
                        auto cf = coding::GetVarint32(input);
                        if (!cf || *cf == 0) fail("column family");
                        f.column_family = *cf;
                    }
                    if (*tag != kNewFile) {
                        auto level = coding::GetVarint32(input);
                        const bool zero_ok = *tag == kNewFileWithRangeDeletions || *tag == kNewFileForColumnFamily;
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
                    } else if (*tag == kNewFileForColumnFamily) {
                        f.num_range_deletions = varint("range deletion count");
                    }
                    edit.new_files.push_back(std::move(f));
                    break;
                }
                case kDeletedFile:
                    edit.deleted_files.insert(varint("deleted file number"));
                    break;
                case kColumnFamilyAdd: {
                    auto id = coding::GetVarint32(input);
                    auto name = coding::GetLengthPrefixed(input);
                    if (!id || *id == 0 || !name || name->empty()) fail("column family");
                    if (!edit.added_column_families.emplace(*id, std::string(*name)).second) fail("column family");
                    break;
                }
                case kColumnFamilyDrop: {
                    auto id = coding::GetVarint32(input);
                    if (!id || *id == 0) fail("dropped column family");
                    edit.dropped_column_families.insert(*id);
                    break;
                }
                case kColumnFamilyLogNumber: {
                    auto id = coding::GetVarint32(input);
                    if (!id || *id == 0) fail("column family log number");
                    edit.column_family_log_numbers[*id] = varint("column family log number");
                    break;
                }
                case kMaxColumnFamily: {
                    auto id = coding::GetVarint32(input);
                    if (!id) fail("max column family");
                    edit.max_column_family = *id;
                    break;
                }
                case kFileCreationTime: {
                    const uint64_t number = varint("creation time file number");
                    const uint64_t time = varint("creation time");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || time == 0) {
                        fail("creation time");
                    }
                    edit.new_files.back().creation_time = time;
                    break;
                }
                case kFileDeletions: {
                    const uint64_t number = varint("file deletions file number");
                    const uint64_t count = varint("file deletions");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || count == 0 ||
                        edit.new_files.back().num_deletions != 0) {
                        fail("file deletions");
                    }
                    edit.new_files.back().num_deletions = count;
                    break;
                }
                case kComparator: {
                    auto name = coding::GetLengthPrefixed(input);
                    if (!name || name->empty() || edit.comparator) fail("comparator");
                    edit.comparator.emplace(*name);
                    break;
                }
                case kFilePath: {
                    const uint64_t number = varint("file path file number");
                    const uint64_t id = varint("file path id");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || id == 0 ||
                        id > 0xffffffffu || edit.new_files.back().path_id != 0) {
                        fail("file path");
                    }
                    edit.new_files.back().path_id = static_cast<uint32_t>(id);
                    break;
                }
                case kFileChecksum: {
                    const uint64_t number = varint("file checksum file number");
                    const uint64_t crc = varint("file checksum");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || crc > 0xffffffffu ||
                        edit.new_files.back().file_checksum) {
                        fail("file checksum");
                    }
                    edit.new_files.back().file_checksum = static_cast<uint32_t>(crc);
                    break;
                }
                case kFileWriteTime: {
                    const uint64_t number = varint("write time file number");
                    const uint64_t time = varint("write time");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || time == 0 ||
                        edit.new_files.back().write_time != 0) {
                        fail("write time");
                    }
                    edit.new_files.back().write_time = time;
                    break;
                }
                case kFileBlobReferences: {
                    const uint64_t number = varint("blob references file number");
                    const uint64_t count = varint("blob reference count");
                    if (edit.new_files.empty() || edit.new_files.back().number != number || count == 0 ||
                        count > input.size()) {
                        fail("blob references");
                    }
                    std::vector<uint64_t>& refs = edit.new_files.back().blob_files;
                    for (uint64_t i = 0; i < count; ++i) {
                        const uint64_t b = varint("blob file number");
                        if (!refs.empty() && b <= refs.back()) fail("blob references order");
                        refs.push_back(b);
                    }
                    break;
                }
                case kFileBlobBytes: {  // follows kFileBlobReferences, one count per file
                    const uint64_t number = varint("blob bytes file number");
                    if (edit.new_files.empty() || edit.new_files.back().number != number ||
                        edit.new_files.back().blob_files.empty() || !edit.new_files.back().blob_bytes.empty()) {
                        fail("blob bytes");
                    }
                    TableFileInfo& f = edit.new_files.back();
                    for (size_t i = 0; i < f.blob_files.size(); ++i) f.blob_bytes.push_back(varint("blob bytes"));
                    break;
                }
                default:
                    fail("unknown tag " + std::to_string(*tag));
            }
        }
        return edit;
    }

    bool operator==(const VersionEdit&) const = default;
};
