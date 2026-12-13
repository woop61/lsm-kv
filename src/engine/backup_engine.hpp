#pragma once

// Incremental backups of a DB into a directory, and restores from them.
//
// Layout of the backup directory:
//
//   LOCK                       held while a BackupEngine has it open
//   meta/<id>                  one per backup: its file list (the commit point)
//   shared/<n>_<crc>_<size>.sst  table files, shared by every backup that has
//                              them; written once, never changed
//   private/<id>/              that backup's WALs, MANIFEST and CURRENT
//
// A backup starts as a checkpoint (DB::CreateCheckpoint) inside the backup
// directory. Its tables are then *copied* into shared/ (never hard-linked:
// a backup must not share its bytes with the live database), unless an
// identical table is already there: tables are immutable and named by
// number, so the same number, size and CRC32C mean the same file, and a
// table that survives between two backups is stored once. What remains of
// the checkpoint (the WALs, a manifest listing exactly the backup's tables,
// CURRENT) becomes private/<id>. Writing meta/<id> (fsynced, then renamed
// into place) commits the backup; anything without a meta file is garbage
// and is removed by the next GarbageCollect() (run on Open).
//
// Every file's size and CRC32C are in the meta file: VerifyBackup() checks
// them and Restore checks them again while copying, so a damaged backup is
// never restored silently. A restore copies the files into a fresh
// directory under their DB names and renames it into place.
//
// Thread-safe; the LOCK file keeps other processes out of the directory.

#include "engine/db.hpp"
#include "engine/file_util.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

// A backup's files don't match what its meta file says (missing, wrong size
// or wrong checksum), or the meta file itself is damaged.
class BackupCorruptionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct BackupInfo {
    uint32_t id = 0;
    int64_t timestamp = 0;        // seconds since the Unix epoch
    SequenceNumber sequence = 0;  // the last write the backup holds
    uint64_t size = 0;            // bytes of all its files (shared ones included)
    uint32_t num_files = 0;
};

struct BackupEngineOptions {
    // fsync every file and directory written (backups and restores).
    bool sync = true;
};

// What CreateNewBackup() did, beyond the backup itself.
struct BackupStats {
    BackupInfo info;
    uint32_t tables_copied = 0;   // new in shared/
    uint32_t tables_reused = 0;   // already in shared/ from earlier backups
    uint64_t bytes_copied = 0;    // tables + private files written
};

class BackupEngine {
public:
    // Opens (creating if needed) a backup directory and removes leftovers
    // of interrupted operations.
    static std::unique_ptr<BackupEngine> Open(const std::filesystem::path& backup_dir,
                                              BackupEngineOptions options = {});

    ~BackupEngine();
    BackupEngine(const BackupEngine&) = delete;
    BackupEngine& operator=(const BackupEngine&) = delete;

    // Backs up everything `db` acknowledged before the call. The DB stays
    // fully usable meanwhile (see DB::CreateCheckpoint for the short pause
    // of writers).
    BackupStats CreateNewBackup(DB& db);

    // Committed backups, oldest first.
    [[nodiscard]] std::vector<BackupInfo> GetBackupInfo() const;

    // Reads every file of the backup and checks its size and checksum.
    // Throws BackupCorruptionError on any mismatch, std::out_of_range for an
    // unknown id.
    void VerifyBackup(uint32_t id) const;

    // Writes backup `id` as a database at `db_dir`, which must not exist or
    // be an empty directory. Verifies every byte on the way; on failure
    // nothing is left at `db_dir`.
    void RestoreDBFromBackup(uint32_t id, const std::filesystem::path& db_dir) const;
    void RestoreDBFromLatestBackup(const std::filesystem::path& db_dir) const;

    // Removes a backup; its shared tables go once no other backup uses them.
    void DeleteBackup(uint32_t id);

    // Deletes all but the newest `num_backups_to_keep` backups.
    void PurgeOldBackups(size_t num_backups_to_keep);

    // Removes everything no committed backup refers to: unfinished backups,
    // temporary files, unused shared tables. Returns the files removed.
    size_t GarbageCollect();

private:
    struct FileEntry {
        std::string db_name;      // name in the DB directory, e.g. 000012.sst
        std::string stored_path;  // relative to the backup dir
        uint64_t size = 0;
        uint32_t crc = 0;
    };
    struct Meta {
        BackupInfo info;
        std::vector<FileEntry> files;
    };

    BackupEngine(std::filesystem::path dir, BackupEngineOptions options);

    std::filesystem::path MetaPath(uint32_t id) const;
    std::filesystem::path PrivateDir(uint32_t id) const;
    std::vector<uint32_t> BackupIdsLocked() const;
    Meta ReadMetaLocked(uint32_t id) const;
    void WriteMetaLocked(const Meta& meta);
    size_t GarbageCollectLocked();
    void DeleteBackupLocked(uint32_t id);
    void SyncDir(const std::filesystem::path& dir) const;

    const std::filesystem::path dir_;
    const BackupEngineOptions options_;
    std::unique_ptr<fileutil::FileLock> lock_;
    mutable std::mutex mutex_;
};
