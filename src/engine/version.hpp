#pragma once

// Version: an immutable snapshot of which SSTables make up the database,
// arranged in levels.
//
//   Level 0   tables written by memtable flushes. Their key ranges may
//             overlap, so a lookup checks every L0 table that covers the key,
//             newest first (by newest sequence number).
//   Level 1+  tables written by compaction. Within a level the key ranges are
//             disjoint and sorted, so a lookup checks at most one table per
//             level (binary search on the largest key).
//
// For any user key, data in a lower level is always newer than data in a
// higher level, which is what lets a lookup stop at the first hit.
//
// The DB never modifies a Version: a flush or compaction builds a new one and
// swaps a shared_ptr. Readers that copied the old pointer keep a consistent
// view, and the tables it references stay open until the last reader drops it.

#include "engine/blob.hpp"
#include "engine/internal_key.hpp"
#include "engine/lookup.hpp"
#include "engine/row_cache.hpp"
#include "engine/sst_file_manager.hpp"
#include "engine/table_cache.hpp"
#include "engine/version_edit.hpp"
#include "table/table.hpp"

#include <atomic>
#include <unordered_map>
#include <filesystem>
#include <system_error>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

inline constexpr int kNumLevels = VersionEdit::kNumLevels;

// Owns the file of one live table. Shared by every FileMeta that names the
// table (a trivial move to another level makes a second FileMeta), and so
// by every Version that contains it. Once compaction has committed a table's
// deletion it calls MarkObsolete(); the file is unlinked when the last
// Version (or iterator, or lookup) that may still read it lets go. Until
// then a reader of an old Version can still (re)open the table through the
// table cache, even after the cache evicted it.
class TableFileLifetime {
public:
    TableFileLifetime(std::filesystem::path path, uint64_t number, std::weak_ptr<TableCache> cache,
                      std::shared_ptr<SstFileManager> file_manager = nullptr)
        : path_(std::move(path)), number_(number), cache_(std::move(cache)), file_manager_(std::move(file_manager)) {}

    ~TableFileLifetime() {
        if (!obsolete_.load()) return;
        if (auto cache = cache_.lock()) cache->Evict(number_);
        if (file_manager_) {
            file_manager_->Remove(path_);  // maybe paced
            return;
        }
        std::error_code ec;
        std::filesystem::remove(path_, ec);  // a leftover file is removed on the next Open()
    }

    TableFileLifetime(const TableFileLifetime&) = delete;
    TableFileLifetime& operator=(const TableFileLifetime&) = delete;

    void MarkObsolete() noexcept { obsolete_ = true; }

private:
    const std::filesystem::path path_;
    const uint64_t number_;
    const std::weak_ptr<TableCache> cache_;
    const std::shared_ptr<SstFileManager> file_manager_;
    std::atomic<bool> obsolete_{false};
};

// A live table: what the manifest knows about it, plus how to read it.
//
// The DB fills in table_cache and lifetime: table() then opens the file on
// demand through the cache (which bounds the number of open files). Tests
// and tools may instead pass an already open table as pinned_table.
// Per-table block memos of one MultiGet (sstable::Table::BlockMemo). The
// version it reads pins the FileMetas for as long as it runs.
struct FileMeta;
using LookupMemo = std::unordered_map<const FileMeta*, sstable::Table::BlockMemo>;

// A database's view of a shared row cache (Options::row_cache).
struct RowCacheRef {
    RowCache* cache;
    uint64_t db_id;  // RowCache::NewId(), once per DB
};

struct FileMeta {
    TableFileInfo info;
    std::shared_ptr<const sstable::Table> pinned_table{};
    std::shared_ptr<TableCache> table_cache{};
    std::shared_ptr<TableFileLifetime> lifetime{};
    // The blob files of info.blob_files, kept alive (and so on disk) as
    // long as the table is in some Version.
    std::vector<BlobFileRef> blob_files{};
    // The file, if not in the database directory (Options::db_paths).
    std::filesystem::path file_path{};
    // The user-key order (Options::comparator; null: bytewise).
    const sstable::Comparator* cmp = nullptr;

    // The open table. Hold on to the result while reading from it: the
    // cache may close its own reference at any time.
    [[nodiscard]] std::shared_ptr<const sstable::Table> table() const {
        if (pinned_table) return pinned_table;
        return table_cache->Get(info.number, file_path);
    }

    [[nodiscard]] std::string_view smallest_user_key() const { return info.smallest.user_key(); }
    [[nodiscard]] std::string_view largest_user_key() const { return info.largest.user_key(); }
    // The table's largest key is a range tombstone's exclusive end: the
    // table covers keys < largest_user_key(), not that key itself.
    [[nodiscard]] bool largest_is_exclusive() const { return sstable::IsRangeTombstoneSentinel(info.largest); }
    // Whether no key of the table is >= `key` (the table lies before it).
    [[nodiscard]] bool EndsBefore(std::string_view key) const {
        const int c = sstable::CompareUserKeys(cmp, largest_user_key(), key);
        return c < 0 || (c == 0 && largest_is_exclusive());
    }
    // Whether every key of the table is > `key` (the table lies after it).
    [[nodiscard]] bool StartsAfter(std::string_view key) const {
        return sstable::CompareUserKeys(cmp, smallest_user_key(), key) > 0;
    }
    // Whether the table's first key is >= `key` (nothing of it lies before).
    [[nodiscard]] bool StartsAtOrAfter(std::string_view key) const {
        return sstable::CompareUserKeys(cmp, smallest_user_key(), key) >= 0;
    }
};
using FileRef = std::shared_ptr<const FileMeta>;

// An optional user-key bound: nullopt means unbounded on that side.
using KeyBound = std::optional<std::string_view>;

// Does [smallest, largest] intersect [begin, end] (all inclusive)?
// With timestamps, ranges are compared by the keys without them: a range
// touching one version of a key touches them all. Compactions then always
// take every table holding versions of the keys they rewrite, so a key's
// versions never end up split between levels, newer ones below older ones
// (a lookup stops at the first level with a version at or before its time).
inline bool RangeOverlaps(std::string_view smallest, std::string_view largest, KeyBound begin, KeyBound end,
                          const sstable::Comparator* cmp) {
    if (const size_t ts = sstable::TimestampSize(cmp); ts > 0) {
        if (begin && sstable::StripTimestamp(largest, ts) < sstable::StripTimestamp(*begin, ts)) return false;
        if (end && sstable::StripTimestamp(smallest, ts) > sstable::StripTimestamp(*end, ts)) return false;
        return true;
    }
    if (begin && sstable::CompareUserKeys(cmp, largest, *begin) < 0) return false;
    if (end && sstable::CompareUserKeys(cmp, smallest, *end) > 0) return false;
    return true;
}

class Version {
public:
    // levels[0] newest first; levels[1..] sorted by key, disjoint.
    std::array<std::vector<FileRef>, kNumLevels> levels;

    // Feeds `state` from the tables that may hold its key: level 0 newest
    // first, then the one candidate table of each deeper level, until it has
    // its answer (see engine/lookup.hpp).
    // With `row_cache`, each table's versions of the key come from (or go
    // into) the row cache.
    // With `memo`, keys must come in ascending order (MultiGet).
    void Lookup(LookupState& state, bool fill_cache = true, const RowCacheRef* row_cache = nullptr,
                LookupMemo* memo = nullptr) const {
        const std::string_view key = state.key();
        // With timestamps, `key` ends with the read timestamp and the
        // versions to read run from it to the key's oldest timestamp (0).
        const size_t ts = levels_ts_size();
        std::string oldest_version;
        if (ts > 0) {
            oldest_version.assign(sstable::StripTimestamp(key, ts));
            oldest_version.append(ts, '\0');
        }
        const std::string_view last = ts > 0 ? std::string_view(oldest_version) : key;
        for (const FileRef& f : levels[0]) {
            if (f->StartsAfter(last) || f->EndsBefore(key)) continue;
            if (Probe(*f, state, fill_cache, row_cache, memo)) return;
        }
        for (int level = 1; level < kNumLevels; ++level) {
            const FileRef* f = FindFile(level, key, last);
            if (f == nullptr) continue;
            if (Probe(**f, state, fill_cache, row_cache, memo)) return;
            if (ts == 0) continue;
            // Versions with other timestamps are other user keys, which
            // may go on in the next tables of the level.
            const auto& files = levels[static_cast<size_t>(level)];
            for (auto next = f + 1; next != files.data() + files.size() && !(*next)->StartsAfter(last); ++next) {
                if (Probe(**next, state, fill_cache, row_cache, memo)) return;
            }
        }
    }

    // The timestamp size of the keys in this version (0 if empty).
    [[nodiscard]] size_t levels_ts_size() const {
        for (const auto& files : levels) {
            if (!files.empty()) return sstable::TimestampSize(files.front()->cmp);
        }
        return 0;
    }

    // Sequence number of the newest entry in the tables that affects `key`:
    // a point version or a range tombstone covering it (0 if none). Stops at
    // the first table with a point version of the key, since everything
    // older lives in older tables. Used to detect write conflicts.
    // With timestamps, `key` carries the newest timestamp to consider and
    // `last` the same key with the oldest one (the versions are [key, last]).
    [[nodiscard]] SequenceNumber NewestSequence(std::string_view key, bool fill_cache = true) const {
        return NewestSequence(key, key, fill_cache);
    }
    [[nodiscard]] SequenceNumber NewestSequence(std::string_view key, std::string_view last, bool fill_cache) const {
        SequenceNumber newest = 0;
        auto probe = [&](const FileMeta& f) {
            const std::shared_ptr<const sstable::Table> table = f.table();
            if (const auto& tombstones = table->RangeTombstones()) {
                newest = std::max(newest, tombstones->MaxCoveringSeq(key, kMaxSequenceNumber));
            }
            return table->ForEachVersion(key, kMaxSequenceNumber, fill_cache,
                                         [&](ValueType, SequenceNumber seq, std::string_view) {
                                             newest = std::max(newest, seq);
                                             return true;
                                         });
        };
        for (const FileRef& f : levels[0]) {
            if (f->StartsAfter(last) || f->EndsBefore(key)) continue;
            if (probe(*f)) return newest;
        }
        for (int level = 1; level < kNumLevels; ++level) {
            // With timestamps a key's versions can span neighbouring files.
            const auto& files = levels[static_cast<size_t>(level)];
            const FileRef* f = FindFile(level, key, last);
            for (; f != nullptr && f != files.data() + files.size() && !(*f)->StartsAfter(last); ++f) {
                if (probe(**f)) return newest;
            }
        }
        return newest;
    }

    // Point lookup in the tables alone: nullopt = no entry for the key at or
    // below the snapshot; otherwise the value (nullopt inside = deleted).
    using LookupResult = std::optional<std::optional<std::string>>;
    [[nodiscard]] LookupResult Get(std::string_view key, SequenceNumber snapshot, bool fill_cache = true,
                                   const LookupState::BlobResolver* resolve_blob = nullptr) const {
        LookupState state(key, snapshot, nullptr, resolve_blob);
        Lookup(state, fill_cache);
        state.Finalize();
        if (!state.done()) return std::nullopt;
        return state.Result();
    }

    // Level >= 1 only: the file whose range contains `key`, or nullptr.
    [[nodiscard]] const FileRef* FindFile(int level, std::string_view key) const { return FindFile(level, key, key); }
    // The first file of `level` (>= 1) that may hold a key of [key, last]
    // (with timestamps: the versions of one key, newest to oldest).
    [[nodiscard]] const FileRef* FindFile(int level, std::string_view key, std::string_view last) const {
        const auto& files = levels[static_cast<size_t>(level)];
        auto it = std::lower_bound(files.begin(), files.end(), key,
                                   [](const FileRef& f, std::string_view k) { return f->EndsBefore(k); });
        if (it == files.end() || (*it)->StartsAfter(last)) return nullptr;
        return &*it;
    }

    // Files in `level` whose range intersects [begin, end].
    [[nodiscard]] std::vector<FileRef> Overlapping(int level, KeyBound begin, KeyBound end) const {
        std::vector<FileRef> out;
        for (const FileRef& f : levels[static_cast<size_t>(level)]) {
            if (RangeOverlaps(f->smallest_user_key(), f->largest_user_key(), begin, end, f->cmp)) out.push_back(f);
        }
        return out;
    }

    // True if some file in a level deeper than `level` overlaps the user-key
    // range [begin, end) (end exclusive).
    [[nodiscard]] bool RangeMayExistBelow(int level, std::string_view begin, std::string_view end) const {
        for (int l = level + 1; l < kNumLevels; ++l) {
            for (const FileRef& f : levels[static_cast<size_t>(l)]) {
                if (!f->EndsBefore(begin) && !f->StartsAtOrAfter(end)) return true;
            }
        }
        return false;
    }

    // True if some file in a level deeper than `level` may hold `key`.
    [[nodiscard]] bool KeyMayExistBelow(int level, std::string_view key) const {
        for (int l = level + 1; l < kNumLevels; ++l) {
            if (FindFile(l, key) != nullptr) return true;
        }
        return false;
    }

    [[nodiscard]] size_t NumFiles(int level) const { return levels[static_cast<size_t>(level)].size(); }

    [[nodiscard]] size_t TotalFiles() const {
        size_t n = 0;
        for (const auto& l : levels) n += l.size();
        return n;
    }

    [[nodiscard]] uint64_t LevelBytes(int level) const {
        uint64_t bytes = 0;
        for (const FileRef& f : levels[static_cast<size_t>(level)]) bytes += f->info.file_size;
        return bytes;
    }

    // Deepest level that holds a file, or -1 if there are no files.
    [[nodiscard]] int MaxLevelWithFiles() const {
        for (int level = kNumLevels - 1; level >= 0; --level) {
            if (!levels[static_cast<size_t>(level)].empty()) return level;
        }
        return -1;
    }

    // A new version: this one minus `deleted`, plus `added` (each FileMeta
    // knows its level). Throws ManifestCorruptionError if the result breaks
    // the level invariants (overlapping files in a level >= 1).
    [[nodiscard]] std::shared_ptr<const Version> Apply(const std::set<uint64_t>& deleted,
                                                       const std::vector<FileRef>& added) const {
        auto next = std::make_shared<Version>();
        for (int level = 0; level < kNumLevels; ++level) {
            for (const FileRef& f : levels[static_cast<size_t>(level)]) {
                if (!deleted.contains(f->info.number)) next->levels[static_cast<size_t>(level)].push_back(f);
            }
        }
        for (const FileRef& f : added) {
            next->levels[static_cast<size_t>(f->info.level)].push_back(f);
        }
        next->SortAndCheck();
        return next;
    }

    void SortAndCheck() {
        // Newest data first. Flushes and ingestion write L0 tables in
        // sequence order, so that is file number order too; universal
        // compaction may also write an L0 table, holding data older than a
        // table flushed while it ran, so order by the newest sequence
        // number (the sequence ranges of L0 tables never interleave).
        std::sort(levels[0].begin(), levels[0].end(), [](const FileRef& a, const FileRef& b) {
            if (a->info.max_sequence != b->info.max_sequence) return a->info.max_sequence > b->info.max_sequence;
            return a->info.number > b->info.number;
        });
        for (int level = 1; level < kNumLevels; ++level) {
            auto& files = levels[static_cast<size_t>(level)];
            std::sort(files.begin(), files.end(), [](const FileRef& a, const FileRef& b) {
                return sstable::CompareUserKeys(a->cmp, a->smallest_user_key(), b->smallest_user_key()) < 0;
            });
            for (size_t i = 1; i < files.size(); ++i) {
                // Disjoint: the previous table ends before this one starts
                // (it may end exactly at its first key if that end is a
                // range tombstone's exclusive end).
                if (!files[i - 1]->EndsBefore(files[i]->smallest_user_key())) {
                    throw ManifestCorruptionError("tables " + std::to_string(files[i - 1]->info.number) + " and " +
                                                  std::to_string(files[i]->info.number) + " overlap in level " +
                                                  std::to_string(level));
                }
            }
        }
    }

private:
    static bool Probe(const FileMeta& f, LookupState& state, bool fill_cache, const RowCacheRef* row_cache,
                      LookupMemo* memo) {
        PerfCount(&PerfContext::tables_probed);
        const std::shared_ptr<const sstable::Table> table = f.table();
        if (const auto& tombstones = table->RangeTombstones()) {
            state.AddCoveringTombstone(tombstones->MaxCoveringSeq(state.key(), state.snapshot()));
        }
        auto add = [&](ValueType type, SequenceNumber seq, std::string_view value) {
            return state.AddVersion(type, seq, value);
        };
        if (row_cache == nullptr) {
            table->ForEachVersion(state.key(), state.snapshot(), fill_cache, add,
                                  memo != nullptr ? &(*memo)[&f] : nullptr);
            return state.EndSource();
        }
        const std::string cache_key = RowCache::MakeKey(row_cache->db_id, f.info.number, state.key());
        std::shared_ptr<const std::string> versions = row_cache->cache->Lookup(cache_key);
        PerfCount(versions != nullptr ? &PerfContext::row_cache_hits : &PerfContext::row_cache_misses);
        if (versions == nullptr) {
            // Every version, whatever the snapshot: the entry serves them all.
            std::string encoded;
            table->ForEachVersion(state.key(), kMaxSequenceNumber, fill_cache,
                                  [&](ValueType type, SequenceNumber seq, std::string_view value) {
                                      RowCache::AppendVersion(encoded, type, seq, value);
                                      return false;
                                  });
            auto owned = std::make_shared<const std::string>(encoded);
            if (fill_cache) row_cache->cache->Insert(cache_key, std::move(encoded));
            versions = std::move(owned);
        }
        const SequenceNumber snapshot = state.snapshot();
        RowCache::ForEachVersion(*versions, [&](ValueType type, SequenceNumber seq, std::string_view value) {
            return seq <= snapshot && add(type, seq, value);
        });
        return state.EndSource();
    }
};
