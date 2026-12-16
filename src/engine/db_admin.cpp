// DB::Destroy and DB::Repair: whole-directory operations on a database that
// is not open.

#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/db_files.hpp"
#include "engine/file_util.hpp"
#include "engine/posix_io.hpp"
#include "engine/wal_recovery.hpp"
#include "table/flush.hpp"

#include <algorithm>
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
    }
    std::error_code ec;
    std::filesystem::remove(dir / kLockFileName, ec);
    std::filesystem::remove(dir, ec);  // only if nothing else is left
}

// Repair, in order:
//   1. Lock the directory. Read every table in full; a table that fails
//      (bad checksum, bad key order, unreadable) goes to lost/.
//   2. Replay every WAL into a memtable (up to its first bad record) and
//      write it out as a table.
//   3. Merge all of it into new level-1 tables, as one compaction with
//      nothing below it and no snapshots: per key the newest version wins,
//      merge operands are combined, tombstones fall away. Inputs go oldest
//      file first, so an entry that two tables share (leftovers of an
//      interrupted compaction) is read from the original.
//   4. Write a new manifest listing exactly those tables, switch CURRENT
//      (the commit point), then delete the old tables, WALs and manifests.
// A crash before 4 leaves the old files in place: run Repair again.
RepairInfo DB::Repair(const std::filesystem::path& dir, const Options& options) {
    if (!std::filesystem::is_directory(dir)) throw std::runtime_error("not a directory: " + dir.string());
    const auto lock = LockForAdmin(dir);
    RepairInfo info;

    sstable::Options table_options = options.table_options;
    table_options.block_cache = nullptr;
    table_options.rate_limiter = nullptr;
    if (!table_options.prefix_extractor) table_options.prefix_extractor = options.prefix_extractor;

    std::vector<uint64_t> table_numbers;
    std::vector<uint64_t> log_numbers;
    std::vector<std::filesystem::path> obsolete;  // deleted once the new manifest is live
    uint64_t max_number = 0;
    for (const auto& [parsed, path] : ListDbFiles(dir)) {
        max_number = std::max(max_number, parsed.number);
        switch (parsed.type) {
            case FileType::kTable:
                table_numbers.push_back(parsed.number);
                break;
            case FileType::kLog:
                log_numbers.push_back(parsed.number);
                break;
            case FileType::kManifest:
            case FileType::kTableTemp:
            case FileType::kCurrentTemp:
                obsolete.push_back(path);
                break;
            case FileType::kCurrent:
            case FileType::kLock:
                break;
        }
    }
    std::sort(table_numbers.begin(), table_numbers.end());
    std::sort(log_numbers.begin(), log_numbers.end());
    uint64_t next_number = max_number + 1;

    const std::filesystem::path lost_dir = dir / "lost";
    auto move_to_lost = [&](const std::filesystem::path& path) {
        std::filesystem::create_directories(lost_dir);
        const auto to = lost_dir / path.filename();
        io::Rename(path, to);
        info.lost.push_back(to);
    };

    SequenceNumber last_sequence = 0;
    std::vector<FileRef> inputs;  // oldest file first
    auto add_input = [&](uint64_t number, const std::filesystem::path& path) {
        std::shared_ptr<const sstable::Table> table = sstable::Table::Open(path, table_options);
        (void)table->VerifyChecksums();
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
        inputs.push_back(std::make_shared<const FileMeta>(FileMeta{meta, std::move(table), nullptr, nullptr}));
    };

    // Step 1.
    for (uint64_t number : table_numbers) {
        const auto path = sstable::TableFileName(dir, number);
        try {
            add_input(number, path);
            ++info.tables_read;
            obsolete.push_back(path);
        } catch (const std::exception&) {
            move_to_lost(path);
        }
    }

    // Step 2. WALs hold newer data than any table (a WAL is deleted once its
    // table is committed), and their sequence numbers say so.
    for (uint64_t number : log_numbers) {
        const auto path = DB::LogFileName(dir, number);
        MemTable mem;
        WalRecoveryOptions recovery;
        recovery.mode = WalRecoveryMode::kPointInTime;
        recovery.truncate_invalid_tail = false;
        const WalRecoveryResult result = RecoverMemTable(path, mem, recovery);
        ++info.logs_replayed;
        info.log_records += result.records_applied;
        last_sequence = std::max(last_sequence, result.max_sequence);
        if (auto meta = sstable::FlushMemTable(mem, dir, next_number++, table_options)) {
            add_input(meta->number, meta->path);
            obsolete.push_back(meta->path);
        }
        obsolete.push_back(path);
    }

    // Step 3.
    manifest::VersionState state;
    if (!inputs.empty()) {
        Compaction c;
        c.level = 0;
        c.output_level = 1;
        c.inputs[0] = inputs;
        const Version nothing_below;
        CompactionResult result =
                RunCompaction(c, nothing_below, {}, dir, table_options, options.compaction.target_file_size,
                              [&] { return next_number++; }, {},
                              CompactionHooks{options.merge_operator.get(), nullptr, nullptr});
        for (const auto& meta : result.outputs) {
            TableFileInfo out = TableFileInfo::FromMeta(meta, 1);
            state.files.emplace(out.number, out);
            info.entries += out.num_entries;
            last_sequence = std::max(last_sequence, out.max_sequence);
        }
        info.tables_written = result.outputs.size();
    }

    // Step 4.
    const uint64_t manifest_number = next_number++;
    state.log_number = next_number;  // every WAL is in the tables now
    state.next_file_number = next_number + 1;
    state.last_sequence = last_sequence;
    {
        manifest::Writer writer(manifest::ManifestFileName(dir, manifest_number));
        writer.AddRecord(state.Snapshot());
    }
    SyncDir(dir);
    manifest::SetCurrentFile(dir, manifest_number);
    inputs.clear();  // close the old tables before deleting them (Windows)
    for (const auto& path : obsolete) {
        std::error_code ec;
        std::filesystem::remove(path, ec);
    }
    info.last_sequence = last_sequence;
    return info;
}
