// DB::Destroy and DB::Repair: whole-directory operations on a database that
// is not open.

#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/db_files.hpp"
#include "engine/file_util.hpp"
#include "engine/posix_io.hpp"
#include "engine/wal_recovery.hpp"
#include "table/flush.hpp"
#include "table/meta_block.hpp"

#include <algorithm>
#include <map>
#include <system_error>

using namespace dbfiles;

namespace {

std::unique_ptr<fileutil::FileLock> LockForAdmin(const std::filesystem::path& dir) {
    try {
        return std::make_unique<fileutil::FileLock>(dir / kLockFileName);
    } catch (const fileutil::FileLockBusy& e) {
        throw std::system_error(e.code(), "Database is open: " + dir.string());
    }
}

void SyncDir(const std::filesystem::path& dir) {
    if (io::SyncDirectory(dir) < 0) {
        throw std::system_error(errno, std::generic_category(), "Failed to fsync directory: " + dir.string());
    }
}

}  // namespace

void DB::Destroy(const std::filesystem::path& dir, const Options& options) {
    if (std::filesystem::exists(dir)) {
        auto lock = LockForAdmin(dir);
        for (const DbPath& p : options.db_paths) {
            std::error_code ec;
            if (!std::filesystem::is_directory(p.path, ec)) continue;
            for (const auto& [parsed, path] : ListDbFiles(p.path)) {
                if (parsed.type == FileType::kTable || parsed.type == FileType::kTableTemp) {
                    std::filesystem::remove(path, ec);
                }
            }
            std::filesystem::remove(p.path, ec);  // only if nothing else is left
        }
    }
    Destroy(dir);
}

void DB::Destroy(const std::filesystem::path& dir) {
    if (!std::filesystem::exists(dir)) return;
    {
        auto lock = LockForAdmin(dir);
        for (const auto& [parsed, path] : ListDbFiles(dir)) {
            if (parsed.type == FileType::kLock) continue;  // still held
            std::filesystem::remove(path);
        }
        for (const char* name : {"LOG", "LOG.old"}) {
            std::error_code ec;
            std::filesystem::remove(dir / name, ec);
        }
        // OPTIONS files, and files a paced deletion left (SstFileManager).
        std::vector<std::filesystem::path> extra;
        std::error_code ec;
        for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
            const std::string file = entry.path().filename().string();
            if (file.starts_with("OPTIONS-") || file.ends_with(".trash")) extra.push_back(entry.path());
        }
        for (const auto& path : extra) std::filesystem::remove(path, ec);
    }
    std::error_code ec;
    std::filesystem::remove_all(dir / "archive", ec);  // Options::wal_ttl_seconds
    std::filesystem::remove(dir / kLockFileName, ec);
    std::filesystem::remove(dir, ec);  // only if nothing else is left
}

// Repair, in order:
//   1. Lock the directory. Read every table in full; a table that fails
//      (bad checksum, bad key order, unreadable) goes to lost/. Its
//      properties say which column family it belongs to.
//   2. Replay every WAL into memtables, one per column family (up to the
//      first bad record), and write them out as tables.
//   3. Per column family, merge all of it into new level-1 tables, as one
//      compaction with nothing below it and no snapshots: per key the
//      newest version wins, merge operands are combined, tombstones fall
//      away. Inputs go oldest file first, so an entry that two tables share
//      (leftovers of an interrupted compaction) is read from the original.
//   4. Write a new manifest listing exactly those tables and the column
//      families, switch CURRENT (the commit point), then delete the old
//      tables, WALs and manifests.
// A crash before 4 leaves the old files in place: run Repair again.
//
// Column family names come from the old manifest if it can still be read,
// else from the tables' properties; a column family with neither (only
// WAL data survived) is named "lost_<id>". Column families whose drop was
// lost with the manifest come back (their data was still on disk).
RepairInfo DB::Repair(const std::filesystem::path& dir, const Options& options,
                      const std::vector<ColumnFamilyDescriptor>& column_families) {
    if (!std::filesystem::is_directory(dir)) throw std::runtime_error("not a directory: " + dir.string());
    const auto lock = LockForAdmin(dir);
    RepairInfo info;

    sstable::Options table_options = options.table_options;
    table_options.comparator = options.comparator != nullptr ? options.comparator : sstable::BytewiseComparator();
    table_options.block_cache = nullptr;
    table_options.rate_limiter = nullptr;
    if (!table_options.prefix_extractor) table_options.prefix_extractor = options.prefix_extractor;

    std::vector<uint64_t> table_numbers;
    std::map<uint64_t, std::filesystem::path> table_paths;
    std::vector<uint64_t> log_numbers;
    std::vector<uint64_t> blob_numbers;  // kept: the tables still point into them
    std::vector<std::filesystem::path> obsolete;  // deleted once the new manifest is live
    std::vector<std::filesystem::path> manifests;
    uint64_t max_number = 0;
    for (const auto& [parsed, path] : ListDbFiles(dir)) {
        max_number = std::max(max_number, parsed.number);
        switch (parsed.type) {
            case FileType::kTable:
                table_numbers.push_back(parsed.number);
                table_paths[parsed.number] = path;
                break;
            case FileType::kLog:
                log_numbers.push_back(parsed.number);
                break;
            case FileType::kManifest:
                manifests.push_back(path);
                obsolete.push_back(path);
                break;
            case FileType::kTableTemp:
            case FileType::kCurrentTemp:
                obsolete.push_back(path);
                break;
            case FileType::kBlob:
                blob_numbers.push_back(parsed.number);
                break;
            case FileType::kCurrent:
            case FileType::kLock:
                break;
        }
    }
    // Tables in Options::db_paths too (the new ones go to the directory).
    for (const DbPath& p : options.db_paths) {
        std::error_code ec;
        if (!std::filesystem::is_directory(p.path, ec)) continue;
        for (const auto& [parsed, path] : ListDbFiles(p.path)) {
            if (parsed.type == FileType::kTable && !table_paths.contains(parsed.number)) {
                max_number = std::max(max_number, parsed.number);
                table_numbers.push_back(parsed.number);
                table_paths[parsed.number] = path;
            } else if (parsed.type == FileType::kTableTemp) {
                obsolete.push_back(path);
            }
        }
    }
    std::sort(table_numbers.begin(), table_numbers.end());
    std::sort(log_numbers.begin(), log_numbers.end());
    uint64_t next_number = max_number + 1;

    // Column family names: from any manifest that still reads (best
    // effort), then from table properties.
    std::map<uint32_t, std::string> names;
    uint32_t max_column_family = 0;
    for (const auto& path : manifests) {
        try {
            const manifest::ReadResult read = manifest::ReadManifest(path);
            for (const auto& [id, cf] : read.state.column_families) names.emplace(id, cf.name);
            max_column_family = std::max(max_column_family, read.state.max_column_family);
        } catch (const std::exception&) {
            // That's why we're here.
        }
    }

    const std::filesystem::path lost_dir = dir / "lost";
    auto move_to_lost = [&](const std::filesystem::path& path) {
        std::filesystem::create_directories(lost_dir);
        const auto to = lost_dir / path.filename();
        io::Rename(path, to);
        info.lost.push_back(to);
    };

    SequenceNumber last_sequence = 0;
    std::map<uint32_t, std::vector<FileRef>> inputs;  // per column family, oldest file first
    auto add_input = [&](uint32_t cf, uint64_t number, std::shared_ptr<const sstable::Table> table) {
        sstable::Table::Iterator it(table.get(), /*fill_cache=*/false);
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            last_sequence = std::max(last_sequence, sstable::ParseInternalKey(it.key()).sequence);
        }
        if (const auto& t = table->RangeTombstones()) {
            for (const auto& f : t->fragments()) last_sequence = std::max(last_sequence, f.seqs.front());
        }
        TableFileInfo meta;
        meta.number = number;
        meta.file_size = table->FileSize();
        meta.column_family = cf;
        inputs[cf].push_back(std::make_shared<const FileMeta>(FileMeta{.info = meta, .pinned_table = std::move(table), .cmp = table_options.comparator}));
    };
    auto open_table = [&](const std::filesystem::path& path) {
        std::shared_ptr<const sstable::Table> table = sstable::Table::Open(path, table_options);
        (void)table->VerifyChecksums();
        return table;
    };

    // Step 1.
    for (uint64_t number : table_numbers) {
        const auto path = table_paths.at(number);
        std::shared_ptr<const sstable::Table> table;
        uint32_t cf = 0;
        try {
            table = open_table(path);
            const auto& props = table->Properties();
            auto id = props.find(sstable::kPropColumnFamilyId);
            auto name = props.find(sstable::kPropColumnFamilyName);
            if (id != props.end()) {
                cf = static_cast<uint32_t>(std::stoul(id->second));
                if (cf != 0 && name != props.end()) names.emplace(cf, name->second);
            }
        } catch (const std::exception&) {
            table.reset();
            move_to_lost(path);
            continue;
        }
        add_input(cf, number, std::move(table));
        ++info.tables_read;
        obsolete.push_back(path);
    }

    auto name_of = [&](uint32_t cf) -> std::string {
        if (cf == 0) return std::string(kDefaultColumnFamilyName);
        auto it = names.find(cf);
        return it != names.end() ? it->second : "lost_" + std::to_string(cf);
    };
    auto options_of = [&](uint32_t cf) {
        sstable::Options o = table_options;
        o.column_family_id = cf;
        o.column_family_name = cf == 0 ? std::string() : name_of(cf);
        return o;
    };

    // Step 2. WALs hold newer data than any table (a WAL is deleted once
    // every column family's data in it is in a table), and their sequence
    // numbers say so.
    for (uint64_t number : log_numbers) {
        const auto path = DB::LogFileName(dir, number);
        std::map<uint32_t, MemTable> mems;
        WalRecoveryOptions recovery;
        recovery.mode = WalRecoveryMode::kPointInTime;
        recovery.truncate_invalid_tail = false;
        const WalRecoveryResult result = RecoverWal(
                path,
                [&](const WalRecord& r) {
                    mems.try_emplace(r.column_family, 0, options.comparator)
                            .first->second.Add(r.sequence, r.type, r.key, r.value);
                },
                recovery);
        ++info.logs_replayed;
        info.log_records += result.records_applied;
        last_sequence = std::max(last_sequence, result.max_sequence);
        for (auto& [cf, mem] : mems) {
            if (auto meta = sstable::FlushMemTable(mem, dir, next_number++, options_of(cf))) {
                add_input(cf, meta->number, open_table(meta->path));
                obsolete.push_back(meta->path);
            }
        }
        obsolete.push_back(path);
    }

    // Step 3.
    std::map<uint64_t, std::shared_ptr<const BlobFile>> blob_files;  // never deleted from here
    for (uint64_t number : blob_numbers) {
        blob_files.emplace(number, std::make_shared<const BlobFile>(blob::BlobFileName(dir, number), number, nullptr));
    }
    const BlobResolver resolve_blob = [&](std::string_view key, std::string_view index) {
        const blob::BlobIndex b = blob::BlobIndex::Decode(index);
        auto it = blob_files.find(b.file_number);
        if (it == blob_files.end()) {
            throw sstable::CorruptionError("blob file " + std::to_string(b.file_number) + " is missing");
        }
        return it->second->Get(b, key);
    };
    manifest::VersionState state;
    for (const auto& [id, name] : names) {
        state.column_families.emplace(id, manifest::VersionState::ColumnFamily{name, 0});
        max_column_family = std::max(max_column_family, id);
    }
    for (const auto& [cf, cf_inputs] : inputs) {
        if (cf != 0 && !state.column_families.contains(cf)) {
            state.column_families.emplace(cf, manifest::VersionState::ColumnFamily{name_of(cf), 0});
        }
        max_column_family = std::max(max_column_family, cf);
        std::shared_ptr<const MergeOperator> merge_operator = options.merge_operator;
        for (const auto& d : column_families) {
            if (d.name == name_of(cf)) merge_operator = d.options.merge_operator;
        }
        Compaction c;
        c.level = 0;
        c.output_level = 1;
        c.column_family = cf;
        c.inputs[0] = cf_inputs;
        const Version nothing_below;
        // Blob indexes pass through as they are (merges read the values);
        // each output records the blob files it references.
        BlobSettings blob_settings;
        blob_settings.dir = dir;
        blob_settings.resolve = resolve_blob;
        CompactionResult result =
                RunCompaction(c, nothing_below, {}, dir, options_of(cf), options.compaction.target_file_size,
                              [&] { return next_number++; }, {},
                              CompactionHooks{merge_operator.get(), nullptr, nullptr, &blob_settings, 0, 0, std::nullopt});
        for (size_t i = 0; i < result.outputs.size(); ++i) {
            const auto& meta = result.outputs[i];
            TableFileInfo out = TableFileInfo::FromMeta(meta, 1, cf);
            if (options.file_checksums) out.file_checksum = meta.file_checksum;
            out.blob_files = result.output_blob_refs.at(i).files;
            out.blob_bytes = result.output_blob_refs.at(i).bytes;
            state.files.emplace(out.number, out);
            info.entries += out.num_entries;
            last_sequence = std::max(last_sequence, out.max_sequence);
        }
        info.tables_written += result.outputs.size();
    }
    state.max_column_family = max_column_family;
    state.comparator = manifest::VersionState::RecordedName(table_options.comparator);

    // Step 4.
    const uint64_t manifest_number = next_number++;
    state.log_number = next_number;  // every WAL is in the tables now
    for (auto& [id, cf] : state.column_families) cf.log_number = next_number;
    state.next_file_number = next_number + 1;
    state.last_sequence = last_sequence;
    {
        manifest::Writer writer(manifest::ManifestFileName(dir, manifest_number));
        writer.AddRecord(state.Snapshot());
    }
    SyncDir(dir);
    manifest::SetCurrentFile(dir, manifest_number);
    inputs.clear();  // close the old tables before deleting them (Windows)
    blob_files.clear();
    for (const auto& path : obsolete) {
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }
    info.last_sequence = last_sequence;
    return info;
}
