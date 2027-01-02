#pragma once

// Compaction: choosing what to compact (leveled or universal style),
// deciding which entries can be dropped, and writing the merged output
// tables.
//
// The DB (db.cpp) owns the protocol around it: allocate file numbers, run
// the compaction, commit one VersionEdit {delete inputs, add outputs} to the
// manifest, install the new Version, then delete the input files.

#include "engine/column_family.hpp"
#include "engine/compaction_filter.hpp"
#include "engine/merge_operator.hpp"
#include "engine/wide_columns.hpp"
#include "engine/version.hpp"
#include "table/flush.hpp"
#include "table/iterator.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

// Which table of an over-budget level (>= 1) a leveled compaction takes.
enum class CompactionPriority : uint8_t {
    // The first table after where the level's last compaction stopped,
    // rotating through the key space.
    kRoundRobin = 0,
    // The table whose key range overlaps the fewest bytes in the level it
    // compacts into, relative to its own size: the compaction that rewrites
    // the least data per byte it moves down.
    kMinOverlappingRatio = 1,
};

struct CompactionOptions {
    CompactionStyle style = CompactionStyle::kLevel;
    // Leveled style, 0 = off: a table in level 1 or deeper, above the last
    // level, at least this fraction of whose entries are point tombstones
    // (and at least deletion_trigger_min_entries of them) is compacted into
    // the next level even when no level is over budget. Tombstones can only
    // be dropped once nothing below can hold their keys, so a range that was
    // just deleted can sit in the upper levels as thousands of tombstones
    // that every scan over it steps through; this moves them down, where
    // they are dropped. Each such compaction moves them one level, so it
    // costs rewrites of the overlapping tables below. While on, new tables
    // record their tombstone count in the manifest (older builds can't read
    // such a manifest). 0.5 is a reasonable value.
    double deletion_trigger_ratio = 0;
    uint64_t deletion_trigger_min_entries = 1024;
    // Compact level 0 once it has this many tables (universal style: once
    // there are this many sorted runs).
    int level0_file_num_compaction_trigger = 4;
    // Size budget of level 1; level n+1 gets `level_size_multiplier` times
    // the budget of level n.
    uint64_t max_bytes_for_level_base = 10 * 1024 * 1024;
    int level_size_multiplier = 10;
    // Leveled style: size the levels from the bottom up. The last level's
    // budget is whatever it holds, each level above gets 1/multiplier of
    // the one below, and the levels whose budget would fall below
    // max_bytes_for_level_base / multiplier stay empty: level 0 compacts
    // straight into the first level in use (the "base level"). About 90%
    // of the data then sits in the last level, so obsolete versions in the
    // levels above can waste at most ~11% of the space, however much data
    // there is. With the default (false), budgets grow from level 1 down
    // and a last level that is mostly empty can leave the database several
    // times larger than its live data.
    //
    // Can be switched either way at any time (also with SetOptions): data
    // in levels above the base level is moved down by normal compactions.
    bool level_compaction_dynamic_level_bytes = false;
    // Leveled style: which table of an over-budget level to compact next
    // (see CompactionPriority). On random-key writes, kMinOverlappingRatio
    // had compactions write 12-25% fewer bytes and took 8-16% more writes/s
    // in the benchmarks. With static level budgets the database was ~8%
    // larger, since overwritten data in a table that overlaps much waits
    // longer for its turn; with dynamic level sizing there was no difference.
    // Can be changed at any time.
    CompactionPriority priority = CompactionPriority::kRoundRobin;
    // Leveled style, 0 = off: a table that was written more than this many
    // seconds ago is compacted again (into the next level, or in place in
    // the last level) even if no level is over budget, so that tombstones,
    // compaction filters (such as a TTL) and blob garbage collection reach
    // data that sits untouched in a level nobody compacts. Checked on every
    // compaction pick and every Options::periodic_work_interval.
    uint64_t periodic_compaction_seconds = 0;
    // Codec for tables written to each level: entry n for level n, the last
    // entry for every level past the list. Empty: table_options.compression
    // everywhere. Typically none or snappy for the upper levels, which are
    // rewritten often, and zstd further down. Tables already written keep
    // their codec until compaction rewrites them.
    std::vector<sstable::CompressionType> compression_per_level;
    // Codec for compaction outputs with no data below them (the last
    // non-empty level, where most of the data ends up), overriding
    // compression_per_level there. Not used for flushes.
    std::optional<sstable::CompressionType> bottommost_compression;
    // Compaction output is cut into tables of about this size.
    uint64_t target_file_size = 2 * 1024 * 1024;
    // Leveled style: an output table is also cut once it overlaps more than
    // this many bytes of the level below its own, so compacting it later
    // never has to rewrite a huge slice of that level. 0: ten times
    // target_file_size. UINT64_MAX: never.
    uint64_t max_grandparent_overlap_bytes = 0;
    // Upper bound on the input bytes of an automatic leveled compaction out
    // of level 0 (its tables plus the overlapping tables of the level they
    // go to): past it, only the oldest level 0 tables that fit are taken
    // (always at least one), the rest wait for the next round. A huge
    // compaction holds its inputs, which blocks other compactions that need
    // them, and its disk space for a long time. Deeper levels already take
    // one table at a time (max_grandparent_overlap_bytes keeps its overlaps
    // small). 0: 25 times target_file_size. UINT64_MAX: no limit.
    uint64_t max_compaction_bytes = 0;
    // User-defined timestamps (Options::comparator with a timestamp size):
    // history older than this timestamp may be dropped. For each key,
    // compaction then keeps the versions at or above it plus the newest
    // one below it, and reads at an older timestamp throw
    // std::invalid_argument. 0 (default): all history is kept. It may only
    // increase (SetOptions refuses to lower it).
    uint64_t full_history_ts_low = 0;
    // CompactionStyle::kUniversal only (see column_family.hpp).
    UniversalCompactionOptions universal{};
    // CompactionStyle::kFifo only (see column_family.hpp).
    FifoCompactionOptions fifo{};
    // At most this many automatic compactions of this column family run at
    // once (0: only Options::max_background_compactions limits it), so one
    // busy column family can't take every compaction thread from the
    // others. Universal and FIFO styles run one at a time anyway.
    int max_concurrent_compactions = 0;
};

inline uint64_t MaxBytesForLevel(const CompactionOptions& options, int level) {
    uint64_t bytes = options.max_bytes_for_level_base;
    for (int l = 1; l < level; ++l) bytes *= static_cast<uint64_t>(options.level_size_multiplier);
    return bytes;
}

// The codec for a table written to `level` (see
// CompactionOptions::compression_per_level and bottommost_compression);
// `bottommost`: nothing lies below it.
inline sstable::CompressionType CompressionForLevel(const CompactionOptions& options,
                                                    sstable::CompressionType default_codec, int level,
                                                    bool bottommost) {
    if (bottommost && options.bottommost_compression) return *options.bottommost_compression;
    const auto& per_level = options.compression_per_level;
    if (per_level.empty()) return default_codec;
    return per_level[std::min(static_cast<size_t>(std::max(level, 0)), per_level.size() - 1)];
}

// Size budget of each level of a leveled-style version.
struct LevelTargets {
    // Where level 0 compacts to. Levels between 1 and this one are not in
    // use (budget 0): whatever is left there is moved down.
    int base_level = 1;
    // Budget of each level >= base_level; the last level's is informational
    // (it can't push data anywhere, so it never scores).
    std::array<uint64_t, kNumLevels> max_bytes{};
};

inline LevelTargets ComputeLevelTargets(const Version& version, const CompactionOptions& options) {
    LevelTargets t;
    if (!options.level_compaction_dynamic_level_bytes) {
        for (int level = 1; level < kNumLevels; ++level) {
            t.max_bytes[static_cast<size_t>(level)] = MaxBytesForLevel(options, level);
        }
        return t;
    }
    // From the bottom up: the last level's budget is the most any level
    // holds (normally the last level itself; while data is still being
    // moved down after the option was switched on, a level above can hold
    // more). Each level above gets 1/multiplier of the one below, until a
    // budget is no larger than max_bytes_for_level_base: that level is the
    // base level. Its budget is kept above base / multiplier so that a
    // tiny last level doesn't push the base level's budget to almost 0.
    const uint64_t base = options.max_bytes_for_level_base;
    const auto multiplier = static_cast<uint64_t>(std::max(1, options.level_size_multiplier));
    uint64_t largest = 0;
    for (int level = 1; level < kNumLevels; ++level) largest = std::max(largest, version.LevelBytes(level));
    int level = kNumLevels - 1;
    uint64_t budget = std::max<uint64_t>(largest, 1);
    t.max_bytes[static_cast<size_t>(level)] = budget;
    while (level > 1 && budget > base) {
        budget /= multiplier;
        --level;
        t.max_bytes[static_cast<size_t>(level)] = std::max(budget, base / multiplier + 1);
    }
    t.base_level = level;
    return t;
}

// What one compaction reads: tables from `level` and the overlapping tables
// from `level + 1`. Output goes to `level + 1`.
//
// The one exception is a manual compaction of the deepest level, which
// rewrites its tables in place (output_level == level, inputs[1] empty) to
// purge versions that were kept for snapshots released since.
//
// A universal compaction (see PickUniversalCompaction) reads whole sorted
// runs from several levels: all of them are in inputs[0] (inputs[1] is
// empty), `level` is the newest of them, and the output goes to
// output_level >= every input level.
struct Compaction {
    int level = 0;
    int output_level = 1;
    uint32_t column_family = 0;
    bool universal = false;
    // A FIFO deletion (see PickFifoCompaction): the tables in inputs[0] are
    // deleted, nothing is written. level == output_level == 0.
    bool deletion = false;
    std::array<std::vector<FileRef>, 2> inputs;  // [0] = level, [1] = output level
    // Picked by PickBlobGcCompaction: blob files (ascending) whose live
    // values this compaction relocates, on top of the age-based ones.
    std::vector<uint64_t> blob_gc_files;
    // Picked because its input was older than periodic_compaction_seconds:
    // it must rewrite the data, never just move the table.
    bool periodic = false;
    // Picked for its share of tombstones (deletion_trigger_ratio).
    bool deletion_triggered = false;
    // A level 0 pick cut down to its oldest tables (max_compaction_bytes).
    bool capped = false;
    // Rewrite instead of moving the table (DB::MarkRecompress): the output
    // level has another codec (compression_per_level) or path (db_paths),
    // or the table overlaps too much of the level below the output
    // (max_grandparent_overlap_bytes).
    bool recompress = false;

    // A single table that overlaps nothing in the output level can simply
    // be re-labelled with that level: no data needs to be rewritten.
    [[nodiscard]] bool IsTrivialMove() const {
        return !universal && !deletion && !periodic && !deletion_triggered && !recompress && output_level != level &&
               inputs[0].size() == 1 && inputs[1].empty();
    }

    [[nodiscard]] uint64_t InputBytes() const {
        uint64_t bytes = 0;
        for (const auto& which : inputs) {
            for (const FileRef& f : which) bytes += f->info.file_size;
        }
        return bytes;
    }
};

// User-key range covered by `files` (non-empty).
inline std::pair<std::string, std::string> KeyRange(const std::vector<FileRef>& files) {
    std::string smallest(files.front()->smallest_user_key());
    std::string largest(files.front()->largest_user_key());
    for (const FileRef& f : files) {
        if (sstable::CompareUserKeys(f->cmp, f->smallest_user_key(), smallest) < 0) smallest = f->smallest_user_key();
        if (sstable::CompareUserKeys(f->cmp, f->largest_user_key(), largest) > 0) largest = f->largest_user_key();
    }
    return {smallest, largest};
}

// Builds a compaction of `level_inputs` (tables of `level`): adds the
// overlapping tables of the output level, which is the next level.
//
// Level-0 inputs are first widened to every L0 table that overlaps them
// (repeated until nothing changes). Otherwise an older L0 table left behind
// could hold a version of a key that is older than the one moved down, and
// would shadow it, because L0 is searched before L1.
//
// Level 0 compacts into `base_level` (see LevelTargets) instead of level 1
// when no level in between holds any of the input range; otherwise into the
// first level that does, so that newer data never ends up below older data.
// `widen` (level 0): take every level 0 table overlapping the inputs. Off,
// the inputs must already hold every older table they overlap (the oldest
// tables of level 0 do).
inline Compaction SetupCompaction(const Version& version, int level, std::vector<FileRef> level_inputs,
                                  int base_level = 1, bool widen = true) {
    Compaction c;
    c.level = level;
    c.output_level = level + 1;
    if (level == 0) {
        while (widen) {
            const auto [smallest, largest] = KeyRange(level_inputs);
            auto widened = version.Overlapping(0, smallest, largest);
            if (widened.size() == level_inputs.size()) break;
            level_inputs = std::move(widened);
        }
        const auto [smallest, largest] = KeyRange(level_inputs);
        c.output_level = std::clamp(base_level, 1, kNumLevels - 1);
        for (int l = 1; l < c.output_level; ++l) {
            if (!version.Overlapping(l, smallest, largest).empty()) {
                c.output_level = l;
                break;
            }
        }
    }
    c.inputs[0] = std::move(level_inputs);
    const auto [smallest, largest] = KeyRange(c.inputs[0]);
    c.inputs[1] = version.Overlapping(c.output_level, smallest, largest);
    return c;
}

// Rewrites `files` of `level` (>= 1, contiguous in that level) in place.
inline Compaction SetupInPlaceCompaction(int level, std::vector<FileRef> files) {
    Compaction c;
    c.level = level;
    c.output_level = level;
    c.inputs[0] = std::move(files);
    return c;
}

// Per-level "where the last compaction of this level stopped" (largest user
// key it consumed). Levels >= 1 compact one table at a time and rotate
// through the key space, so every key range gets its turn.
using CompactPointers = std::array<std::string, kNumLevels>;

// User-key range [smallest, largest] that a compaction reads and writes:
// its outputs never leave the range of its inputs.
inline std::pair<std::string, std::string> CompactionRange(const Compaction& c) {
    std::vector<FileRef> all = c.inputs[0];
    all.insert(all.end(), c.inputs[1].begin(), c.inputs[1].end());
    return KeyRange(all);
}

// The compactions that are running right now (several may run at once, see
// Options::max_background_compactions), so a new one can be picked that
// doesn't interfere with them.
//
// Two compactions may run together when
//   * they share no input table, and
//   * they don't write to the same level over overlapping key ranges (each
//     one's outputs stay within its input range, so their outputs can't
//     overlap each other), and a level-0 compaction that skips empty levels
//     on its way to the base level (see SetupCompaction) doesn't pass over
//     a level that another one is writing to in its range (that older data
//     would end up above the newer data), and
//   * at most one of them reads level 0 (L0 tables overlap one another, and
//     the older ones must reach level 1 first).
// That is enough for both to commit in either order onto whatever Version
// is current by then: every table a compaction deletes is still there, and
// nothing new landed in its output range. The tables a concurrent compaction
// adds elsewhere don't change what this one may drop either: data only ever
// moves down, so whatever a deeper level held when it was picked (which is
// what the tombstone rules look at) is still at that level or deeper.
class CompactionsInProgress {
public:
    [[nodiscard]] bool Conflicts(const Compaction& c) const {
        for (const auto& which : c.inputs) {
            for (const FileRef& f : which) {
                if (files_.contains(f->info.number)) return true;
            }
        }
        const auto [smallest, largest] = CompactionRange(c);
        for (const Running& r : running_) {
            if (c.level == 0 && r.level == 0) return true;
            if (SpansMeet(c.level, c.output_level, r.level, r.output_level) &&
                RangeOverlaps(r.smallest, r.largest, smallest, largest, c.inputs[0].front()->cmp)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool IsBusy(uint64_t file_number) const { return files_.contains(file_number); }
    [[nodiscard]] size_t size() const noexcept { return running_.size(); }
    [[nodiscard]] bool empty() const noexcept { return running_.empty(); }

    void Add(const Compaction& c) {
        auto [smallest, largest] = CompactionRange(c);
        running_.push_back(Running{c.level, c.output_level, std::move(smallest), std::move(largest), Numbers(c)});
        for (uint64_t n : running_.back().numbers) files_.insert(n);
    }

    void Remove(const Compaction& c) {
        const std::vector<uint64_t> numbers = Numbers(c);
        for (auto it = running_.begin(); it != running_.end(); ++it) {
            if (it->numbers == numbers && it->level == c.level && it->output_level == c.output_level) {
                for (uint64_t n : numbers) files_.erase(n);
                running_.erase(it);
                return;
            }
        }
    }

private:
    struct Running {
        int level;
        int output_level;
        std::string smallest;
        std::string largest;
        std::vector<uint64_t> numbers;
    };

    // The levels a compaction writes to or passes over: its output level,
    // and for one that skips levels, every level between its input level
    // and its output level.
    static bool SpansMeet(int level_a, int output_a, int level_b, int output_b) {
        const int low_a = std::min(level_a + 1, output_a);
        const int low_b = std::min(level_b + 1, output_b);
        return low_a <= output_b && low_b <= output_a;
    }

    static std::vector<uint64_t> Numbers(const Compaction& c) {
        std::vector<uint64_t> out;
        for (const auto& which : c.inputs) {
            for (const FileRef& f : which) out.push_back(f->info.number);
        }
        return out;
    }

    std::vector<Running> running_;
    std::set<uint64_t> files_;
};

// Score of a level: how far over its budget it is. >= 1 means it needs a
// compaction. The last level has no budget (nowhere to push data to), and
// anything left in a level above the base level (see LevelTargets) scores
// at least 1, so it gets moved down. Tables that running compactions
// (`busy`) are already moving out of the level don't count: they are being
// taken care of. `targets` defaults to ComputeLevelTargets(version, options).
inline double LevelScore(const Version& version, const CompactionOptions& options, int level,
                         const CompactionsInProgress* busy = nullptr, const LevelTargets* targets = nullptr) {
    const auto& files = version.levels[static_cast<size_t>(level)];
    if (level == 0) {
        size_t n = 0;
        for (const FileRef& f : files) n += (busy == nullptr || !busy->IsBusy(f->info.number)) ? 1 : 0;
        return static_cast<double>(n) / static_cast<double>(std::max(1, options.level0_file_num_compaction_trigger));
    }
    if (level >= kNumLevels - 1) return 0.0;
    uint64_t bytes = 0;
    for (const FileRef& f : files) {
        if (busy == nullptr || !busy->IsBusy(f->info.number)) bytes += f->info.file_size;
    }
    LevelTargets computed;
    if (targets == nullptr) {
        computed = ComputeLevelTargets(version, options);
        targets = &computed;
    }
    if (level < targets->base_level) {
        if (bytes == 0) return 0.0;
        return std::max(1.0, static_cast<double>(bytes) / static_cast<double>(options.max_bytes_for_level_base));
    }
    return static_cast<double>(bytes) / static_cast<double>(targets->max_bytes[static_cast<size_t>(level)]);
}

// The tables of `level` (>= 1) ordered by the bytes of level + 1 their key
// ranges overlap, divided by their own size, smallest first (ties in key
// order). Both levels are sorted and disjoint, so one merge-like pass finds
// every table's overlap: O(tables in both levels).
inline std::vector<FileRef> ByOverlappingRatio(const Version& version, int level) {
    const auto& files = version.levels[static_cast<size_t>(level)];
    const auto& below = version.levels[static_cast<size_t>(level + 1)];
    std::vector<std::pair<double, size_t>> ratios;
    ratios.reserve(files.size());
    size_t first = 0;  // first table below that can still overlap
    for (size_t i = 0; i < files.size(); ++i) {
        const FileRef& f = files[i];
        while (first < below.size() && below[first]->EndsBefore(f->smallest_user_key())) ++first;
        uint64_t overlap = 0;
        for (size_t j = first; j < below.size() && !below[j]->StartsAfter(f->largest_user_key()); ++j) {
            overlap += below[j]->info.file_size;
        }
        ratios.emplace_back(static_cast<double>(overlap) / static_cast<double>(std::max<uint64_t>(f->info.file_size, 1)),
                            i);
    }
    std::stable_sort(ratios.begin(), ratios.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    std::vector<FileRef> out;
    out.reserve(files.size());
    for (const auto& [ratio, i] : ratios) out.push_back(files[i]);
    return out;
}

// Picks the most urgent compaction that doesn't conflict with the running
// ones (`busy`, may be null), or nullopt if every level is within budget or
// nothing can run now. Levels go in order of score. Level 0 takes all of
// its tables (they usually all overlap anyway), or past max_compaction_bytes
// only its oldest ones; deeper levels take one table
// that is free to compact, chosen by options.priority: the first after the
// level's compact pointer, or the one with the smallest overlapping ratio.
inline std::optional<Compaction> PickCompaction(const Version& version, const CompactionOptions& options,
                                                CompactPointers& pointers,
                                                const CompactionsInProgress* busy = nullptr) {
    const LevelTargets targets = ComputeLevelTargets(version, options);
    std::vector<std::pair<double, int>> candidates;
    for (int level = 0; level < kNumLevels - 1; ++level) {
        const double score = LevelScore(version, options, level, busy, &targets);
        if (score >= 1.0) candidates.emplace_back(score, level);
    }
    // Highest score first; on a tie the shallower level (as before).
    std::stable_sort(candidates.begin(), candidates.end(),
                     [](const auto& a, const auto& b) { return a.first > b.first; });

    for (const auto& [score, level] : candidates) {
        const auto& files = version.levels[static_cast<size_t>(level)];
        if (level == 0) {
            Compaction c = SetupCompaction(version, 0, files, targets.base_level);
            const uint64_t cap = options.max_compaction_bytes == UINT64_MAX ? 0
                                 : options.max_compaction_bytes != 0     ? options.max_compaction_bytes
                                                                         : 25 * options.target_file_size;
            if (cap > 0 && c.InputBytes() > cap && files.size() > 1) {
                // The oldest k tables (files are newest first): every older
                // table a pick overlaps is in it, so the tables left above
                // the output are all newer. At least the oldest one goes.
                std::optional<Compaction> pick;
                for (size_t k = 1; k < files.size(); ++k) {
                    Compaction t = SetupCompaction(version, 0, {files.end() - static_cast<std::ptrdiff_t>(k), files.end()},
                                                   targets.base_level, /*widen=*/false);
                    if (pick && t.InputBytes() > cap) break;
                    const bool over = t.InputBytes() > cap;
                    pick = std::move(t);
                    if (over) break;
                }
                if (pick && pick->inputs[0].size() < files.size()) {
                    c = std::move(*pick);
                    c.capped = true;
                }
            }
            if (busy == nullptr || !busy->Conflicts(c)) return c;
            continue;
        }
        std::string& pointer = pointers[static_cast<size_t>(level)];
        if (options.priority == CompactionPriority::kMinOverlappingRatio) {
            for (const FileRef& chosen : ByOverlappingRatio(version, level)) {
                if (busy != nullptr && busy->IsBusy(chosen->info.number)) continue;
                Compaction c = SetupCompaction(version, level, {chosen});
                if (busy != nullptr && busy->Conflicts(c)) continue;
                pointer = std::string(chosen->largest_user_key());
                return c;
            }
            continue;
        }
        // Start after the pointer, wrap around.
        size_t start = 0;
        if (!pointer.empty()) {
            while (start < files.size() &&
                   sstable::CompareUserKeys(files[start]->cmp, files[start]->largest_user_key(), pointer) <= 0) {
                ++start;
            }
            if (start == files.size()) start = 0;
        }
        for (size_t i = 0; i < files.size(); ++i) {
            const FileRef& chosen = files[(start + i) % files.size()];
            if (busy != nullptr && busy->IsBusy(chosen->info.number)) continue;
            Compaction c = SetupCompaction(version, level, {chosen});
            if (busy != nullptr && busy->Conflicts(c)) continue;
            pointer = std::string(chosen->largest_user_key());
            return c;
        }
    }
    return std::nullopt;
}

// When a table was last written: compaction outputs record it apart from
// creation_time (which they inherit from their oldest input, see
// TableFileInfo::write_time); older tables only have creation_time.
inline uint64_t TableWriteTime(const TableFileInfo& info) {
    return info.write_time != 0 ? info.write_time : info.creation_time;
}

// Periodic compaction (CompactionOptions::periodic_compaction_seconds):
// the table written longest ago, if that was at least `period` seconds
// before `now`, compacted into the next level, or in place if it is in the
// deepest non-empty level. Never a trivial move: the point is to run the
// data through the compaction again. Tables with no recorded time (written
// by builds that didn't record one) are left alone. nullopt when nothing is
// due or everything due conflicts with running compactions.
inline std::optional<Compaction> PickPeriodicCompaction(const Version& version, const CompactionOptions& options,
                                                        uint64_t now, const CompactionsInProgress* busy = nullptr) {
    const uint64_t period = options.periodic_compaction_seconds;
    if (period == 0 || now < period) return std::nullopt;
    const uint64_t cutoff = now - period;
    std::vector<std::pair<uint64_t, std::pair<int, FileRef>>> due;
    for (int level = 0; level < kNumLevels; ++level) {
        for (const FileRef& f : version.levels[static_cast<size_t>(level)]) {
            const uint64_t written = TableWriteTime(f->info);
            if (written == 0 || written > cutoff) continue;
            if (busy != nullptr && busy->IsBusy(f->info.number)) continue;
            due.emplace_back(written, std::pair{level, f});
        }
    }
    std::stable_sort(due.begin(), due.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    const int deepest = version.MaxLevelWithFiles();
    const int base_level = ComputeLevelTargets(version, options).base_level;
    for (const auto& [written, where] : due) {
        const auto& [level, f] = where;
        Compaction c = level == 0              ? SetupCompaction(version, 0, {f}, base_level)
                       : level == deepest      ? SetupInPlaceCompaction(level, {f})
                                               : SetupCompaction(version, level, {f});
        c.periodic = true;
        if (busy == nullptr || !busy->Conflicts(c)) return c;
    }
    return std::nullopt;
}

// Deletion-triggered compaction (CompactionOptions::deletion_trigger_ratio):
// the table of level 1 .. (deepest - 1) with the largest share of point
// tombstones at or above the ratio, compacted into the next level (always a
// rewrite, so the tombstones that nothing below needs are dropped), or
// nullopt. Tables in the deepest level are left alone: a tombstone there is
// kept only for a snapshot. Tables without a recorded count are skipped.
inline std::optional<Compaction> PickDeletionTriggeredCompaction(const Version& version,
                                                                 const CompactionOptions& options,
                                                                 const CompactionsInProgress* busy = nullptr) {
    if (options.deletion_trigger_ratio <= 0 || options.style != CompactionStyle::kLevel) return std::nullopt;
    const int deepest = version.MaxLevelWithFiles();
    std::vector<std::pair<double, std::pair<int, FileRef>>> due;
    for (int level = 1; level < deepest; ++level) {
        for (const FileRef& f : version.levels[static_cast<size_t>(level)]) {
            const TableFileInfo& info = f->info;
            if (info.num_deletions == 0 || info.num_deletions < options.deletion_trigger_min_entries) continue;
            const double ratio = static_cast<double>(info.num_deletions) /
                                 static_cast<double>(std::max<uint64_t>(info.num_entries, 1));
            if (ratio < options.deletion_trigger_ratio) continue;
            if (busy != nullptr && busy->IsBusy(info.number)) continue;
            due.emplace_back(ratio, std::pair{level, f});
        }
    }
    std::stable_sort(due.begin(), due.end(), [](const auto& a, const auto& b) { return a.first > b.first; });
    for (const auto& [ratio, where] : due) {
        const auto& [level, f] = where;
        Compaction c = SetupCompaction(version, level, {f});
        c.deletion_triggered = true;
        if (busy == nullptr || !busy->Conflicts(c)) return c;
    }
    return std::nullopt;
}

// Garbage of each blob file `version` points into: 1 - (record bytes its
// tables point to) / (record bytes in the file). Files that some table
// points into without recording how much are left out.
inline std::map<uint64_t, double> BlobGarbageRatios(const Version& version) {
    std::map<uint64_t, uint64_t> live;
    std::map<uint64_t, const BlobFile*> files;
    std::set<uint64_t> unknown;
    for (const auto& level : version.levels) {
        for (const FileRef& f : level) {
            const TableFileInfo& info = f->info;
            const bool known = info.blob_bytes.size() == info.blob_files.size();
            for (size_t i = 0; i < info.blob_files.size(); ++i) {
                if (!known) {
                    unknown.insert(info.blob_files[i]);
                    continue;
                }
                live[info.blob_files[i]] += info.blob_bytes[i];
                if (i < f->blob_files.size()) files[info.blob_files[i]] = f->blob_files[i].get();
            }
        }
    }
    std::map<uint64_t, double> out;
    for (const auto& [number, bytes] : live) {
        auto file = files.find(number);
        if (unknown.contains(number) || file == files.end()) continue;
        const uint64_t total = file->second->RecordBytes();
        if (total == 0) continue;
        out[number] = bytes >= total ? 0.0 : 1.0 - static_cast<double>(bytes) / static_cast<double>(total);
    }
    return out;
}

// Forced blob garbage collection (BlobOptions::gc_force_threshold): when a
// blob file's garbage ratio reaches `threshold`, compacts the tables that
// point into it so its live values are relocated and the file goes away.
// Takes the level holding most of the file's live bytes: the deepest
// non-empty level is rewritten in place, a shallower one is compacted into
// the next level as usual (level 0 as a whole). Universal style only
// rewrites the deepest level in place: anything else would merge sorted
// runs out of age order. Every compaction it returns removes at least one
// table's references to the file, so repeated picks converge.
inline std::optional<Compaction> PickBlobGcCompaction(const Version& version, double threshold, bool universal,
                                                      const CompactionsInProgress* busy = nullptr) {
    if (threshold >= 1.0) return std::nullopt;
    std::vector<std::pair<double, uint64_t>> candidates;
    for (const auto& [number, ratio] : BlobGarbageRatios(version)) {
        if (ratio > 0 && ratio >= threshold) candidates.emplace_back(ratio, number);
    }
    if (candidates.empty()) return std::nullopt;
    std::sort(candidates.begin(), candidates.end(), std::greater<>());
    std::vector<uint64_t> gc_files;
    for (const auto& [ratio, number] : candidates) gc_files.push_back(number);
    std::sort(gc_files.begin(), gc_files.end());

    const int deepest = version.MaxLevelWithFiles();
    for (const auto& [ratio, number] : candidates) {
        std::array<uint64_t, kNumLevels> bytes_at{};
        std::array<std::vector<FileRef>, kNumLevels> refs_at;
        for (int level = 0; level < kNumLevels; ++level) {
            for (const FileRef& f : version.levels[static_cast<size_t>(level)]) {
                const auto& refs = f->info.blob_files;
                auto it = std::lower_bound(refs.begin(), refs.end(), number);
                if (it == refs.end() || *it != number) continue;
                if (busy != nullptr && busy->IsBusy(f->info.number)) continue;
                bytes_at[static_cast<size_t>(level)] += f->info.blob_bytes[static_cast<size_t>(it - refs.begin())];
                refs_at[static_cast<size_t>(level)].push_back(f);
            }
        }
        std::vector<int> levels;
        for (int level = 0; level < kNumLevels; ++level) {
            if (refs_at[static_cast<size_t>(level)].empty()) continue;
            if (universal && (level != deepest || level == 0)) continue;
            levels.push_back(level);
        }
        std::stable_sort(levels.begin(), levels.end(), [&](int a, int b) {
            return bytes_at[static_cast<size_t>(a)] > bytes_at[static_cast<size_t>(b)];
        });
        for (int level : levels) {
            const auto& refs = refs_at[static_cast<size_t>(level)];
            std::vector<Compaction> tries;
            if (level == 0) {
                tries.push_back(SetupCompaction(version, 0, refs));
            } else {
                // All the tables between the first and last referencing one
                // (outputs must not straddle a table left in the level),
                // else just one.
                const auto [smallest, largest] = KeyRange(refs);
                std::vector<FileRef> span = version.Overlapping(level, smallest, largest);
                std::vector<std::vector<FileRef>> inputs{std::move(span)};
                if (refs.size() > 1 || inputs[0].size() > 1) inputs.push_back({refs.front()});
                for (auto& in : inputs) {
                    tries.push_back(level == deepest ? SetupInPlaceCompaction(level, std::move(in))
                                                     : SetupCompaction(version, level, std::move(in)));
                }
            }
            for (Compaction& c : tries) {
                if (busy != nullptr && busy->Conflicts(c)) continue;
                c.blob_gc_files = gc_files;
                return std::move(c);
            }
        }
    }
    return std::nullopt;
}

// The sorted runs of a universal-style version, newest first: each L0 table
// on its own, then each non-empty deeper level.
struct SortedRun {
    int level = 0;
    std::vector<FileRef> files;
    uint64_t bytes = 0;
};

inline std::vector<SortedRun> SortedRuns(const Version& version) {
    std::vector<SortedRun> runs;
    for (const FileRef& f : version.levels[0]) runs.push_back(SortedRun{0, {f}, f->info.file_size});
    for (int level = 1; level < kNumLevels; ++level) {
        const auto& files = version.levels[static_cast<size_t>(level)];
        if (!files.empty()) runs.push_back(SortedRun{level, files, version.LevelBytes(level)});
    }
    return runs;
}

// Builds the compaction of runs [start, start + n) (see
// UniversalCompactionOptions for where the output goes). Runs are
// contiguous in age, so the output stays older than every run before
// `start` and newer than every run after the window.
inline Compaction SetupUniversalCompaction(const std::vector<SortedRun>& runs, size_t start, size_t n) {
    Compaction c;
    c.universal = true;
    c.level = runs[start].level;
    for (size_t i = start; i < start + n; ++i) {
        c.inputs[0].insert(c.inputs[0].end(), runs[i].files.begin(), runs[i].files.end());
    }
    if (start + n == runs.size()) {
        c.output_level = kNumLevels - 1;
    } else {
        // Right above the next older run: every level in between is empty
        // (each non-empty level is a run), and the output, being newer than
        // that run, must be read before it. Never above the oldest input.
        const int next = runs[start + n].level;
        c.output_level = std::max({next == 0 ? 0 : next - 1, runs[start + n - 1].level});
    }
    return c;
}

// Universal-style pick (see UniversalCompactionOptions). One universal
// compaction runs at a time per column family: windows of runs may share
// an output level, and the picker would have to track which runs are being
// merged. nullopt if none is needed or one is already running (`busy` not
// empty).
inline std::optional<Compaction> PickUniversalCompaction(const Version& version, const CompactionOptions& options,
                                                         const CompactionsInProgress* busy = nullptr) {
    if (busy != nullptr && !busy->empty()) return std::nullopt;
    const std::vector<SortedRun> runs = SortedRuns(version);
    const size_t trigger = static_cast<size_t>(std::max(2, options.level0_file_num_compaction_trigger));
    if (runs.size() < trigger) return std::nullopt;
    const UniversalCompactionOptions& u = options.universal;

    // 1. Space amplification.
    uint64_t newer = 0;
    for (size_t i = 0; i + 1 < runs.size(); ++i) newer += runs[i].bytes;
    const uint64_t oldest = std::max<uint64_t>(runs.back().bytes, 1);
    if (static_cast<double>(newer) * 100.0 >=
        static_cast<double>(oldest) * static_cast<double>(u.max_size_amplification_percent)) {
        return SetupUniversalCompaction(runs, 0, runs.size());
    }
    // 2. Size ratio: the newest window of similarly sized runs.
    const size_t max_width = static_cast<size_t>(std::max(2, u.max_merge_width));
    const size_t min_width = static_cast<size_t>(std::max(2, u.min_merge_width));
    for (size_t start = 0; start + min_width <= runs.size(); ++start) {
        uint64_t picked = runs[start].bytes;
        size_t n = 1;
        while (start + n < runs.size() && n < max_width &&
               static_cast<double>(runs[start + n].bytes) * 100.0 <=
                       static_cast<double>(picked) * static_cast<double>(100 + u.size_ratio)) {
            picked += runs[start + n].bytes;
            ++n;
        }
        if (n >= min_width) return SetupUniversalCompaction(runs, start, n);
    }
    // 3. Run count: past the trigger, merge enough adjacent runs to get back
    // to `trigger`, choosing the window with the fewest bytes. At exactly
    // `trigger` runs nothing is forced: merging every fresh flush into the
    // next run would rewrite that run once per flush.
    if (runs.size() <= trigger) return std::nullopt;
    const size_t width = std::max<size_t>(2, runs.size() - trigger + 1);
    size_t best = 0;
    uint64_t best_bytes = UINT64_MAX;
    for (size_t start = 0; start + width <= runs.size(); ++start) {
        uint64_t bytes = 0;
        for (size_t i = start; i < start + width; ++i) bytes += runs[i].bytes;
        if (bytes < best_bytes) {
            best_bytes = bytes;
            best = start;
        }
    }
    return SetupUniversalCompaction(runs, best, width);
}

// Every sorted run of a universal-style version merged into the last level
// (a manual compaction of the whole column family). nullopt if there is
// nothing to merge (no tables, or one run already in the last level).
inline std::optional<Compaction> UniversalFullCompaction(const Version& version) {
    const std::vector<SortedRun> runs = SortedRuns(version);
    if (runs.empty()) return std::nullopt;
    if (runs.size() == 1 && runs[0].level == kNumLevels - 1) return std::nullopt;
    return SetupUniversalCompaction(runs, 0, runs.size());
}

// What the level-0 write triggers (Options::level0_slowdown_writes_trigger,
// level0_stop_writes_trigger) count for a column family: L0 tables in
// leveled style; sorted runs in universal style (every L0 table and every
// non-empty level is one more table a read checks, and only a compaction
// lowers the count, which can be above the L0 count when deeper levels
// hold runs). Zero when no compaction will ever lower it: automatic
// compactions off, or FIFO style (whose deletions follow size and age, not
// table counts).
inline size_t WriteStallCount(const Version& version, const CompactionOptions& options, bool auto_compactions) {
    if (!auto_compactions) return 0;
    switch (options.style) {
        case CompactionStyle::kLevel:
            return version.NumFiles(0);
        case CompactionStyle::kUniversal:
            return SortedRuns(version).size();
        case CompactionStyle::kFifo:
            return 0;
    }
    return 0;
}

// Every table of a version, oldest first (see FifoCompactionOptions):
// deeper levels before shallower ones, and within a level by the newest
// sequence number a table holds.
inline std::vector<FileRef> TablesOldestFirst(const Version& version) {
    std::vector<FileRef> out;
    for (int level = kNumLevels - 1; level >= 0; --level) {
        std::vector<FileRef> files = version.levels[static_cast<size_t>(level)];
        std::stable_sort(files.begin(), files.end(), [](const FileRef& a, const FileRef& b) {
            return a->info.max_sequence < b->info.max_sequence;
        });
        out.insert(out.end(), files.begin(), files.end());
    }
    return out;
}

// FIFO-style pick: delete the tables past their TTL, then the oldest ones
// until the rest fit in max_table_files_size. `now` is in Unix seconds.
// One FIFO deletion runs at a time per column family (nullopt while `busy`
// is not empty), and nullopt if nothing has to go.
inline std::optional<Compaction> PickFifoCompaction(const Version& version, const CompactionOptions& options,
                                                    uint64_t now, const CompactionsInProgress* busy = nullptr) {
    if (busy != nullptr && !busy->empty()) return std::nullopt;
    const FifoCompactionOptions& f = options.fifo;
    const std::vector<FileRef> tables = TablesOldestFirst(version);
    uint64_t total = 0;
    for (const FileRef& t : tables) total += t->info.file_size;
    Compaction c;
    c.deletion = true;
    c.level = 0;
    c.output_level = 0;
    for (const FileRef& t : tables) {
        const bool expired = f.ttl_seconds > 0 && t->info.creation_time > 0 &&
                             t->info.creation_time <= now && now - t->info.creation_time >= f.ttl_seconds;
        const bool too_big = total > f.max_table_files_size;
        if (!expired && !too_big) continue;
        c.inputs[0].push_back(t);
        total -= t->info.file_size;
    }
    if (!c.inputs[0].empty()) return c;
    if (!f.allow_compaction) return std::nullopt;
    // Every FIFO table is in level 0. Newest first: merge the newest run of
    // consecutive small tables; the output sits where they were in age, so
    // level 0 stays ordered.
    std::vector<FileRef> l0 = version.levels[0];
    std::stable_sort(l0.begin(), l0.end(), [](const FileRef& a, const FileRef& b) {
        return a->info.max_sequence > b->info.max_sequence;
    });
    const uint64_t small = std::max<uint64_t>(options.target_file_size, 1);
    const auto n_small = std::count_if(l0.begin(), l0.end(), [&](const FileRef& t) { return t->info.file_size < small; });
    if (n_small < std::max(2, options.level0_file_num_compaction_trigger)) return std::nullopt;
    for (size_t start = 0; start < l0.size(); ++start) {
        std::vector<FileRef> run;
        uint64_t bytes = 0;
        for (size_t i = start; i < l0.size() && l0[i]->info.file_size < small && bytes < small; ++i) {
            run.push_back(l0[i]);
            bytes += l0[i]->info.file_size;
        }
        if (run.size() < 2) continue;
        Compaction merge;
        merge.universal = true;  // a window of L0 runs, output at their place in level 0
        merge.level = 0;
        merge.output_level = 0;
        merge.inputs[0] = std::move(run);
        return merge;
    }
    return std::nullopt;
}

// Decides, for each entry of a merged compaction input, whether any reader
// can still see it.
//
// Feed entries in internal-key order (user key ascending, newest first).
//
// Snapshots split the sequence numbers into "stripes": an entry belongs to
// the stripe of the oldest snapshot that can see it (the first snapshot
// >= its sequence), or to the last stripe if no snapshot can (only current
// readers see it). Within one stripe every reader sees either all of the
// entries or only the newest one, so:
//
//   1. An entry with a newer version of the same key in the same stripe is
//      shadowed for everyone: drop it.
//   2. A tombstone visible to every snapshot (first stripe) whose key does
//      not exist in any deeper level has nothing left to hide: drop it.
//      Rule 1 already dropped the older versions in this compaction.
//      If a deeper level may still hold the key, the tombstone must stay or
//      the old value would come back.
//
//   3. An entry covered by a range tombstone of the same stripe is hidden
//      from everyone who can see it: drop it (RunCompaction checks this).
//
// With no snapshots there is one stripe: only the newest version of each
// key survives, and a tombstone survives only if deeper data may need it.
//
// Range tombstones themselves follow the same rules (see
// CompactRangeTombstones): per fragment only the newest tombstone of each
// stripe matters, and one in the first stripe is dropped once no deeper
// level overlaps its range.
class EntryDropper {
public:
    // `snapshots`: sequence numbers of live snapshots, any order.
    explicit EntryDropper(std::vector<SequenceNumber> snapshots) : snapshots_(std::move(snapshots)) {
        std::sort(snapshots_.begin(), snapshots_.end());
    }

    // `may_exist_below`: whether a level deeper than the output level could
    // hold this user key (only consulted for tombstones).
    bool ShouldDrop(const sstable::ParsedInternalKey& entry, const std::function<bool()>& may_exist_below) {
        const size_t stripe = StripeOf(entry.sequence);
        const bool same_key = has_last_ && entry.user_key == last_user_key_;
        if (!same_key) {
            last_user_key_.assign(entry.user_key);
            has_last_ = true;
        }
        const bool shadowed = same_key && stripe == last_stripe_;
        last_stripe_ = stripe;
        if (shadowed) return true;
        if (IsPointDeletion(entry.type) && stripe == 0 && !may_exist_below()) return true;
        return false;
    }

    // Range tombstones: whether a version with sequence `seq` is covered by
    // one of `tombstone_seqs` (strictly decreasing) in the same stripe: then
    // every reader that sees the version also sees the tombstone, so nobody
    // can see the version.
    [[nodiscard]] bool CoveredInSameStripe(const std::vector<SequenceNumber>& tombstone_seqs,
                                           SequenceNumber seq) const {
        const size_t stripe = StripeOf(seq);
        const SequenceNumber limit = stripe < snapshots_.size() ? snapshots_[stripe] : kMaxSequenceNumber;
        for (SequenceNumber t : tombstone_seqs) {
            if (t <= limit) return t > seq;
        }
        return false;
    }

    [[nodiscard]] size_t StripeOf(SequenceNumber seq) const {
        return static_cast<size_t>(std::lower_bound(snapshots_.begin(), snapshots_.end(), seq) - snapshots_.begin());
    }

private:

    std::vector<SequenceNumber> snapshots_;
    std::string last_user_key_;
    bool has_last_ = false;
    size_t last_stripe_ = 0;
};

// Thrown by RunCompaction when asked to stop (DB shutting down).
class CompactionAborted : public std::runtime_error {
public:
    CompactionAborted() : std::runtime_error("compaction aborted") {}
};

struct CompactionResult {
    std::vector<sstable::FileMetaData> outputs;
    // Per output table (same order): the blob files it references.
    std::vector<BlobTableRefs> output_blob_refs;
    // Blob files written (separated or relocated values); finished.
    std::vector<BlobFileOutput> blob_outputs;
    uint64_t blobs_separated = 0;   // inline values moved to blob files
    uint64_t blobs_relocated = 0;   // values moved out of old blob files
    uint64_t blob_bytes_written = 0;
    uint64_t entries_read = 0;
    uint64_t entries_dropped = 0;
    uint64_t bytes_written = 0;
    uint64_t grandparent_cuts = 0;  // outputs cut early for overlapping the level below
    uint64_t entries_filtered = 0;  // values the compaction filter removed or changed
};

// The range tombstones a compaction writes: those of its inputs, keeping
// per fragment only the newest tombstone of each snapshot stripe (it hides
// everything the older ones hide from the same readers), and dropping one in
// the first stripe when no level below the output overlaps its range (every
// version it covered was in this compaction and has been dropped).
//
// With timestamps, an older tombstone of the same stripe still matters to
// reads between its timestamp and the newer one's, so it is only dropped
// when the newer one's timestamp is at or below `history_low` (every read
// allowed sees that one); likewise a tombstone is obsolete only once its
// timestamp is at or below `history_low` (the versions it hid are gone).
template <typename RangeMayExistBelow>
inline sstable::FragmentedRangeTombstones CompactRangeTombstones(const sstable::FragmentedRangeTombstones& input,
                                                                 const EntryDropper& dropper,
                                                                 RangeMayExistBelow&& range_may_exist_below,
                                                                 uint64_t* dropped = nullptr,
                                                                 uint64_t history_low = 0) {
    std::vector<sstable::RangeTombstone> kept;
    for (const auto& f : input.fragments()) {
        size_t last_stripe = SIZE_MAX;
        uint64_t last_ts = 0;
        for (size_t i = 0; i < f.seqs.size(); ++i) {  // newest first
            const SequenceNumber seq = f.seqs[i];
            const uint64_t ts = f.tss.empty() ? 0 : f.tss[i];
            const size_t stripe = dropper.StripeOf(seq);
            const bool shadowed = stripe == last_stripe && (f.tss.empty() || last_ts <= history_low);
            const bool obsolete = stripe == 0 && (f.tss.empty() || ts <= history_low) &&
                                  !range_may_exist_below(f.begin, f.end);
            if (shadowed || obsolete) {
                if (dropped != nullptr) ++*dropped;
                continue;
            }
            last_stripe = stripe;
            last_ts = ts;
            kept.push_back(sstable::RangeTombstone{f.begin, f.end, seq, ts});
        }
    }
    return sstable::FragmentedRangeTombstones(kept, input.comparator());
}

// The part of `tombstones` inside [begin, end) (nullopt = unbounded).
inline sstable::FragmentedRangeTombstones ClipRangeTombstones(const sstable::FragmentedRangeTombstones& tombstones,
                                                              const std::optional<std::string>& begin,
                                                              const std::optional<std::string>& end) {
    std::vector<sstable::FragmentedRangeTombstones::Fragment> out;
    for (const auto& f : tombstones.fragments()) {
        std::string b = f.begin;
        std::string e = f.end;
        const sstable::Comparator* cmp = tombstones.comparator();
        if (begin && sstable::CompareUserKeys(cmp, b, *begin) < 0) b = *begin;
        if (end && sstable::CompareUserKeys(cmp, e, *end) > 0) e = *end;
        if (sstable::CompareUserKeys(cmp, b, e) < 0) out.push_back({std::move(b), std::move(e), f.seqs, f.tss});
    }
    return sstable::FragmentedRangeTombstones::FromFragments(std::move(out), tombstones.comparator());
}

// Merge operator and compaction filter for a compaction (both optional).
struct CompactionHooks {
    const MergeOperator* merge_operator = nullptr;
    const CompactionFilter* compaction_filter = nullptr;
    // Charged for every input block read from disk and every output byte.
    std::shared_ptr<sstable::RateLimiter> rate_limiter;
    // Blob files (engine/blob.hpp): reading values kept in them (for merges
    // and the compaction filter), separating large values, relocating old
    // ones. Null: blob indexes are passed through untouched.
    const BlobSettings* blob = nullptr;
    // Bytes read at a time from each input table (see
    // Options::compaction_readahead_size); 0 = automatic readahead.
    size_t readahead_size = 0;
    // Cut an output once it overlaps this many bytes of the level below
    // the output level (CompactionOptions::max_grandparent_overlap_bytes).
    // 0: no such cut.
    uint64_t max_grandparent_overlap = 0;
    // User-defined timestamps: versions of a key older than its newest
    // version below this timestamp are dropped, once that version is
    // visible to every snapshot (ColumnFamilyOptions::full_history_ts_low).
    // Unset: every version is kept.
    std::optional<uint64_t> full_history_ts_low;
};

// Decides what survives of one user key's versions in a compaction.
//
// The versions (newest first) are split into snapshot stripes (see
// EntryDropper). Stripes are resolved oldest first, each one starting from
// the state the older ones leave (no value, a value, or "unknown" when a
// deeper level may hold the key and this compaction has nothing older):
//
//   * a value, a point tombstone or a range tombstone of the same stripe
//     ends the stripe's chain: everything older in the stripe is hidden;
//   * merge operands newer than that become one value (FullMerge with the
//     base); with no base in the stripe, the state from the older stripes is
//     the base, unless it is unknown: then the operands stay (shortened by
//     PartialMerge where possible);
//   * a point tombstone in the first stripe with nothing below is dropped;
//   * the compaction filter sees the newest stripe's value when no snapshot
//     can see it.
//
// Without a merge operator, merge operands and their base are kept as is.
class KeyCompactor {
public:
    struct KeyVersion {
        SequenceNumber seq;
        ValueType type;
        std::string value;
    };

    KeyCompactor(const EntryDropper& dropper, size_t num_snapshots, const CompactionHooks& hooks, int output_level)
        : dropper_(dropper), num_snapshots_(num_snapshots), hooks_(hooks), output_level_(output_level) {}

    // `versions` newest first; `tombstone_seqs`: seqs (newest first) of the
    // range tombstones covering the key, or null. Returns the versions to
    // write, newest first.
    std::vector<KeyVersion> Compact(std::string_view key, const std::vector<KeyVersion>& versions,
                                  const std::vector<SequenceNumber>* tombstone_seqs,
                                  const std::function<bool()>& may_exist_below) {
        // Stripe groups [begin, end), newest first.
        std::vector<std::pair<size_t, size_t>> groups;
        for (size_t i = 0; i < versions.size(); ++i) {
            if (i == 0 || dropper_.StripeOf(versions[i].seq) != dropper_.StripeOf(versions[i - 1].seq)) {
                groups.emplace_back(i, i + 1);
            } else {
                groups.back().second = i + 1;
            }
        }
        enum class State { kUnknown, kNone, kValue };
        bool below_known = false;
        bool below = false;
        auto exists_below = [&] {
            if (!below_known) {
                below = may_exist_below();
                below_known = true;
            }
            return below;
        };
        State state = State::kUnknown;
        std::string state_value;
        bool state_initialized = false;

        std::vector<std::vector<KeyVersion>> outputs(groups.size());
        size_t older_stripe = 0;  // stripe of the previous (older) group
        for (size_t g = groups.size(); g-- > 0;) {
            const auto [first, end] = groups[g];
            const size_t stripe = dropper_.StripeOf(versions[first].seq);
            if (!state_initialized) {
                state = exists_below() ? State::kUnknown : State::kNone;
                state_initialized = true;
            }
            // A range tombstone between the older group and this one (in a
            // stripe of its own, or in this stripe below every version here)
            // hides everything older: start over from "no value". One in
            // this stripe that covers versions here is handled below.
            if (tombstone_seqs != nullptr &&
                HasTombstoneInStripes(*tombstone_seqs, g + 1 == groups.size() ? 0 : older_stripe + 1, stripe)) {
                state = State::kNone;
            }
            older_stripe = stripe;
            // First version that is not a live merge operand.
            size_t b = end;
            bool base_covered = false;
            for (size_t j = first; j < end; ++j) {
                const KeyVersion& v = versions[j];
                if (tombstone_seqs != nullptr && dropper_.CoveredInSameStripe(*tombstone_seqs, v.seq)) {
                    b = j;
                    base_covered = true;
                    break;
                }
                if (v.type != ValueType::kTypeMerge) {
                    b = j;
                    break;
                }
            }
            std::vector<KeyVersion>& out = outputs[g];
            const MergeOperator* op = hooks_.merge_operator;
            auto operands_oldest_first = [&](size_t upto) {
                std::vector<std::string> ops;
                for (size_t j = upto; j-- > first;) ops.push_back(versions[j].value);
                return ops;
            };
            // SingleDeletes (see DB::SingleDelete). Newest first, each
            // SingleDelete directly above a put cancels with it: both go.
            // Under the contract (no Delete, DeleteRange or Merge on the key,
            // one put per SingleDelete) whatever lies below the last pair
            // reads as "no value", so no reader notices. What is left:
            //   * nothing: done;
            //   * one older SingleDelete: it stays (it still has to hide
            //     whatever put of an older cycle lies deeper);
            //   * the newest SingleDelete alone: the general rules below;
            //   * anything else (the contract was broken): an ordinary
            //     Delete at the newest SingleDelete's sequence, which hides
            //     everything older just as the versions dropped here did.
            if (b == first && !base_covered && versions[b].type == ValueType::kTypeSingleDeletion) {
                auto is_put = [&](size_t j) {
                    const KeyVersion& v = versions[j];
                    return (v.type == ValueType::kTypeValue || v.type == ValueType::kTypeBlobIndex ||
                            v.type == ValueType::kTypeWideColumnEntity) &&
                           !(tombstone_seqs != nullptr && dropper_.CoveredInSameStripe(*tombstone_seqs, v.seq));
                };
                auto is_sd = [&](size_t j) { return versions[j].type == ValueType::kTypeSingleDeletion; };
                size_t i = b;
                for (;;) {
                    // SingleDeletes in a row: the newer ones lost their put
                    // (dropped under a newer put of the same stripe), the
                    // oldest still has one to delete. Only it stays. (Made
                    // into a Delete instead, a later put would shadow it
                    // and, once that put cancels with its own SingleDelete,
                    // the older put would come back.)
                    while (i + 1 < end && is_sd(i) && is_sd(i + 1)) ++i;
                    if (i + 1 < end && is_sd(i) && is_put(i + 1)) {
                        i += 2;
                        ++single_deletes_cancelled_;
                        continue;
                    }
                    break;
                }
                const bool alone = i + 1 == end && versions[i].type == ValueType::kTypeSingleDeletion;
                if (i == end) continue;  // outputs[g] stays empty; `state` is what lies below
                if (!(i == b && alone)) {
                    std::vector<KeyVersion>& kept = outputs[g];
                    if (alone) {
                        kept.push_back(versions[i]);
                    } else {
                        kept.push_back(KeyVersion{versions[b].seq, ValueType::kTypeDeletion, {}});
                    }
                    state = State::kNone;
                    if (stripe == 0 && !exists_below()) kept.clear();
                    continue;
                }
            }
            if (b < end) {
                const KeyVersion& base = versions[b];
                const bool base_is_entity = !base_covered && base.type == ValueType::kTypeWideColumnEntity;
                const bool base_is_value = (!base_covered && base.type == ValueType::kTypeValue) || base_is_entity;
                // As one value, an entity is its default column.
                const std::string base_value = base_is_entity ? DefaultColumnOf(base.value) : std::string();
                const std::string& base_as_value = base_is_entity ? base_value : base.value;
                if (b == first) {
                    if (!base_covered) out.push_back(base);
                    // A put shadows the SingleDelete of the key's previous
                    // cycle: keep that tombstone while anything may lie
                    // below. Should this put later cancel with its own
                    // SingleDelete, the older put it deleted must not come
                    // back.
                    if (!base_covered &&
                        (base.type == ValueType::kTypeValue || base.type == ValueType::kTypeBlobIndex ||
                         base.type == ValueType::kTypeWideColumnEntity) &&
                        b + 1 < end && versions[b + 1].type == ValueType::kTypeSingleDeletion &&
                        (g + 1 < groups.size() || exists_below())) {
                        out.push_back(versions[b + 1]);
                    }
                    state = base_is_value ? State::kValue : State::kNone;
                    if (base_is_value) state_value = base_as_value;
                } else if (op != nullptr) {
                    std::string merged = ApplyMerge(op, key, base_is_value ? &base_as_value : nullptr,
                                                    operands_oldest_first(b));
                    out.push_back(KeyVersion{versions[first].seq, ValueType::kTypeValue, merged});
                    state = State::kValue;
                    state_value = std::move(merged);
                } else {
                    for (size_t j = first; j < b; ++j) out.push_back(versions[j]);
                    if (!base_covered) out.push_back(base);
                    state = State::kUnknown;
                }
            } else {
                // Only operands in this stripe; `state` is what lies under
                // them (a tombstone below them already reset it above).
                if (op != nullptr && state != State::kUnknown) {
                    std::string merged = ApplyMerge(op, key, state == State::kValue ? &state_value : nullptr,
                                                    operands_oldest_first(end));
                    out.push_back(KeyVersion{versions[first].seq, ValueType::kTypeValue, merged});
                    state = State::kValue;
                    state_value = std::move(merged);
                } else {
                    // No base visible to this stripe's readers: keep the
                    // operands, folding neighbours where the operator allows.
                    std::vector<KeyVersion> folded;  // oldest first
                    for (size_t j = end; j-- > first;) {
                        std::string combined;
                        if (!folded.empty() && op != nullptr &&
                            op->PartialMerge(key, folded.back().value, versions[j].value, &combined)) {
                            folded.back() = KeyVersion{versions[j].seq, ValueType::kTypeMerge, std::move(combined)};
                        } else {
                            folded.push_back(versions[j]);
                        }
                    }
                    out.assign(folded.rbegin(), folded.rend());
                    state = State::kUnknown;
                }
            }

            // The compaction filter: newest stripe, beyond every snapshot.
            if (g == 0 && stripe == num_snapshots_ && hooks_.compaction_filter != nullptr && out.size() == 1 &&
                (out[0].type == ValueType::kTypeValue || out[0].type == ValueType::kTypeWideColumnEntity)) {
                const bool entity = out[0].type == ValueType::kTypeWideColumnEntity;
                std::string new_value;
                WideColumns new_columns;
                const CompactionFilter::Decision decision =
                        entity ? hooks_.compaction_filter->FilterEntity(output_level_, key,
                                                                        DecodeWideColumns(out[0].value), &new_columns)
                               : hooks_.compaction_filter->Filter(output_level_, key, out[0].value, &new_value);
                if (entity && decision == CompactionFilter::Decision::kChangeValue) {
                    new_value = EncodeWideColumns(new_columns);  // throws invalid_argument for bad columns
                }
                switch (decision) {
                    case CompactionFilter::Decision::kKeep:
                        break;
                    case CompactionFilter::Decision::kRemove:
                        out[0].type = ValueType::kTypeDeletion;
                        out[0].value.clear();
                        ++filtered_;
                        break;
                    case CompactionFilter::Decision::kChangeValue:
                        out[0].value = std::move(new_value);
                        ++filtered_;
                        break;
                }
            }
            // A tombstone everyone sees, with nothing older anywhere: gone.
            if (stripe == 0 && out.size() == 1 && IsPointDeletion(out[0].type) && !exists_below()) {
                out.clear();
            }
        }
        std::vector<KeyVersion> result;
        for (auto& out : outputs) {
            for (auto& v : out) result.push_back(std::move(v));
        }
        return result;
    }

    // Whether a tombstone lies in a stripe in [lo, hi].
    bool HasTombstoneInStripes(const std::vector<SequenceNumber>& seqs, size_t lo, size_t hi) const {
        for (SequenceNumber t : seqs) {
            const size_t st = dropper_.StripeOf(t);
            if (st >= lo && st <= hi) return true;
        }
        return false;
    }

    // Values the compaction filter removed or changed so far.
    [[nodiscard]] uint64_t filtered() const noexcept { return filtered_; }
    // SingleDeletes dropped together with the put they delete.
    [[nodiscard]] uint64_t single_deletes_cancelled() const noexcept { return single_deletes_cancelled_; }

private:
    const EntryDropper& dropper_;
    size_t num_snapshots_;
    CompactionHooks hooks_;
    int output_level_;
    uint64_t filtered_ = 0;
    uint64_t single_deletes_cancelled_ = 0;
};

// Merges the inputs of `c` into new tables numbered by `new_file_number()`.
//
// Output is cut into files of about `target_file_size`, but only between two
// different user keys: all versions of a key stay in one table, so tables
// in a level never share a user key and FindFile() needs to look at one
// table only.
//
// Range tombstones are split at the same cut points: output i gets the
// parts of the kept tombstones in [cut_i, cut_i+1), and its key range
// covers them (see sstable::RangeTombstoneSentinel), so a level's tables
// stay disjoint. If every point entry was dropped but tombstones remain,
// they get a table of their own.
//
// `should_stop` is polled every few thousand entries; when it returns true
// the compaction throws CompactionAborted.
//
// With a `range`, only the user keys in [range.begin, range.end) are
// compacted (and the range tombstones clipped to it): one subcompaction
// (see RunSubcompactions).
//
// On failure every output written so far is removed and the exception is
// rethrown; the database itself is not touched.
struct SubcompactionRange {
    std::optional<std::string> begin;  // nullopt: unbounded
    std::optional<std::string> end;    // exclusive; nullopt: unbounded
};

inline CompactionResult RunCompaction(const Compaction& c, const Version& version,
                                      std::vector<SequenceNumber> snapshots,
                                      const std::filesystem::path& dir, const sstable::Options& table_options,
                                      uint64_t target_file_size,
                                      const std::function<uint64_t()>& new_file_number,
                                      const std::function<bool()>& should_stop = {},
                                      const CompactionHooks& hooks = {}, const SubcompactionRange& range = {}) {
    sstable::Options output_options = table_options;
    output_options.rate_limiter = hooks.rate_limiter;
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    std::vector<sstable::RangeTombstone> input_tombstones;
    for (const auto& which : c.inputs) {
        // Compaction reads each input block once: don't let it flush the
        // block cache of the blocks readers actually use.
        for (const FileRef& f : which) {
            auto table = f->table();
            if (const auto& t = table->RangeTombstones()) t->AppendTo(input_tombstones);
            children.push_back(std::make_unique<sstable::TableIterator>(std::move(table), /*fill_cache=*/false,
                                                                        hooks.rate_limiter.get(),
                                                                        hooks.readahead_size));
        }
    }
    const sstable::Comparator* const cmp = table_options.comparator;
    sstable::MergingIterator input(std::move(children), cmp);
    const size_t num_snapshots = [&] {
        std::vector<SequenceNumber> distinct = snapshots;
        std::sort(distinct.begin(), distinct.end());
        return static_cast<size_t>(std::unique(distinct.begin(), distinct.end()) - distinct.begin());
    }();
    EntryDropper dropper(std::move(snapshots));
    KeyCompactor compactor(dropper, num_snapshots, hooks, c.output_level);
    const sstable::FragmentedRangeTombstones all_tombstones(input_tombstones, cmp);

    // Whether data older than the output may exist outside this compaction:
    // in a deeper level, or (a universal compaction writing level 0) in an
    // older L0 table it doesn't read.
    std::set<uint64_t> input_numbers;
    for (const auto& which : c.inputs) {
        for (const FileRef& f : which) input_numbers.insert(f->info.number);
    }
    auto other_l0 = [&](auto&& overlaps) {
        if (c.output_level != 0) return false;
        for (const FileRef& f : version.levels[0]) {
            if (!input_numbers.contains(f->info.number) && overlaps(*f)) return true;
        }
        return false;
    };
    const size_t ts_size = sstable::TimestampSize(cmp);
    // With timestamps: whether any version of `base` (a key without its
    // timestamp) may lie outside this compaction, below its output.
    auto any_version_below = [&](std::string_view base) {
        const std::string newest = std::string(base) + std::string(ts_size, '\xff');
        const std::string oldest = std::string(base) + std::string(ts_size, '\0');
        for (int l = c.output_level + 1; l < kNumLevels; ++l) {
            if (!version.Overlapping(l, newest, oldest).empty()) return true;
        }
        return other_l0([&](const FileMeta& f) { return !f.EndsBefore(newest) && !f.StartsAfter(oldest); });
    };
    auto key_may_exist_below = [&](std::string_view key) {
        // With timestamps, older versions of the key are other user keys,
        // possibly later in this very compaction: a tombstone dropped, or
        // merge operands resolved without their base, would let one show
        // again. Only the full-history cutoff below removes history.
        if (ts_size > 0) return true;
        return version.KeyMayExistBelow(c.output_level, key) || other_l0([&](const FileMeta& f) {
                   return !f.StartsAfter(key) && !f.EndsBefore(key);
               });
    };
    auto range_may_exist_below = [&](std::string_view begin, std::string_view end) {
        return version.RangeMayExistBelow(c.output_level, begin, end) || other_l0([&](const FileMeta& f) {
                   return !f.EndsBefore(begin) && !f.StartsAtOrAfter(end);
               });
    };

    CompactionResult result;
    // Full-history cutoff (hooks.full_history_ts_low): the key (without
    // timestamp) being handled, and whether a version of it below the
    // cutoff, visible to every snapshot, has been met: everything older of
    // that key is then dropped.
    std::string history_key;
    bool history_covered = false;
    auto apply_history_cutoff = [&](std::string_view key, std::vector<KeyCompactor::KeyVersion>& keep) {
        if (ts_size == 0 || !hooks.full_history_ts_low || keep.empty()) return;
        const std::string_view base = sstable::StripTimestamp(key, ts_size);
        if (base != history_key) {
            history_key.assign(base);
            history_covered = false;
        }
        if (history_covered) {
            result.entries_dropped += keep.size();
            keep.clear();
            return;
        }
        if (sstable::DecodeTimestamp(key.substr(base.size())) >= *hooks.full_history_ts_low) return;
        const KeyCompactor::KeyVersion& newest = keep.front();
        if (keep.size() != 1 || dropper.StripeOf(newest.seq) != 0 || newest.type == ValueType::kTypeMerge) return;
        history_covered = true;
        // A tombstone that covers nothing anymore goes too (reads below the
        // cutoff are refused).
        if (IsPointDeletion(newest.type) && !any_version_below(base)) {
            ++result.entries_dropped;
            keep.clear();
        }
    };
    sstable::FragmentedRangeTombstones kept_tombstones =
            CompactRangeTombstones(all_tombstones, dropper, range_may_exist_below, &result.entries_dropped,
                                   hooks.full_history_ts_low.value_or(0));
    if (range.begin || range.end) {
        kept_tombstones = ClipRangeTombstones(kept_tombstones, range.begin, range.end);
    }

    BlobSeparator blobs(hooks.blob);  // declared before `out`: on failure, tables go first
    std::optional<sstable::TableFileWriter> out;
    std::optional<std::string> out_begin = range.begin;  // cut point where the current output starts
    std::string last_written_user_key;
    auto finish_output = [&](const std::optional<std::string>& end) {
        if (!kept_tombstones.empty()) {
            auto part = ClipRangeTombstones(kept_tombstones, out_begin, end);
            if (!part.empty()) out->SetRangeTombstones(std::move(part));
        }
        result.outputs.push_back(out->Finish());
        result.output_blob_refs.push_back(blobs.TakeTableRefs());
        out.reset();
        out_begin = end;
    };
    // Merges and the compaction filter work on the values themselves.
    const bool resolve_for_hooks = hooks.blob != nullptr && hooks.blob->resolve && hooks.compaction_filter != nullptr;
    auto resolve_blobs = [&](std::string_view key, std::vector<KeyCompactor::KeyVersion>& vs) {
        if (hooks.blob == nullptr || !hooks.blob->resolve) return;
        bool needed = resolve_for_hooks;
        if (!needed && hooks.merge_operator != nullptr) {
            needed = std::any_of(vs.begin(), vs.end(), [](const auto& v) { return v.type == ValueType::kTypeMerge; });
        }
        if (!needed) return;
        for (auto& v : vs) {
            if (v.type != ValueType::kTypeBlobIndex) continue;
            v.value = hooks.blob->resolve(key, v.value);
            v.type = ValueType::kTypeValue;
        }
    };
    // The level below the output: tables it passes over while writing keys
    // add up, and past the limit the next key starts a new output (only
    // tables entirely behind the current key count, the one it falls into
    // not yet).
    const std::vector<FileRef>* grandparents =
            !c.universal && c.output_level > 0 && c.output_level + 1 < kNumLevels && hooks.max_grandparent_overlap > 0
                    ? &version.levels[static_cast<size_t>(c.output_level + 1)]
                    : nullptr;
    size_t grandparent_index = 0;
    uint64_t grandparent_overlap = 0;
    bool grandparent_started = false;
    auto grandparent_cut = [&](std::string_view key) {
        if (grandparents == nullptr) return false;
        while (grandparent_index < grandparents->size() && (*grandparents)[grandparent_index]->EndsBefore(key)) {
            if (grandparent_started) grandparent_overlap += (*grandparents)[grandparent_index]->info.file_size;
            ++grandparent_index;
        }
        grandparent_started = true;
        if (grandparent_overlap > hooks.max_grandparent_overlap) {
            grandparent_overlap = 0;
            return true;
        }
        return false;
    };
    // One user key at a time: its versions are collected, compacted, then
    // written (all versions of a key go to the same output table).
    std::string user_key;
    std::vector<KeyCompactor::KeyVersion> versions;
    auto write_key = [&] {
        if (versions.empty()) return;
        resolve_blobs(user_key, versions);
        const auto* fragment = all_tombstones.empty() ? nullptr : all_tombstones.Find(user_key);
        const std::vector<SequenceNumber>* covering = fragment != nullptr ? &fragment->seqs : nullptr;
        // With timestamps, a tombstone hides these versions from every read
        // allowed (at or after both their timestamp and the cutoff) only if
        // its own timestamp is at or below one of them. And one older than
        // every version here is left out: the compactor would take it as
        // hiding whatever lies below them, but the older versions of the key
        // are other user keys, possibly newer than the tombstone.
        std::vector<SequenceNumber> visible_covering;
        if (covering != nullptr && !fragment->tss.empty()) {
            const uint64_t limit = std::max(sstable::DecodeTimestamp(user_key.substr(user_key.size() - ts_size)),
                                            hooks.full_history_ts_low.value_or(0));
            SequenceNumber oldest = kMaxSequenceNumber;
            for (const auto& v : versions) oldest = std::min(oldest, v.seq);
            for (size_t i = 0; i < fragment->seqs.size(); ++i) {
                if (fragment->tss[i] <= limit && fragment->seqs[i] > oldest) visible_covering.push_back(fragment->seqs[i]);
            }
            covering = visible_covering.empty() ? nullptr : &visible_covering;
        }
        std::vector<KeyCompactor::KeyVersion> keep =
                compactor.Compact(user_key, versions, covering,
                                  [&] { return key_may_exist_below(user_key); });
        result.entries_dropped += versions.size() - std::min(versions.size(), keep.size());
        versions.clear();
        apply_history_cutoff(user_key, keep);
        if (keep.empty()) return;
        // Level 0 tables may overlap each other, so an L0 output is never cut.
        const bool overlaps_enough = grandparent_cut(user_key);
        if (out && c.output_level > 0 && (out->FileSize() >= target_file_size || overlaps_enough) &&
            // With timestamps, never between versions of one key: each
            // key's versions stay in one table, so a level never holds
            // older versions of a key than a deeper level.
            sstable::StripTimestamp(user_key, ts_size) != sstable::StripTimestamp(last_written_user_key, ts_size)) {
            if (overlaps_enough && out->FileSize() < target_file_size) ++result.grandparent_cuts;
            // With timestamps the cut is the key's newest possible version:
            // a range tombstone clipped there leaves the previous output
            // before every version of the key (a lookup at a time newer
            // than the key's newest version must not land in it).
            finish_output(ts_size > 0 ? std::string(sstable::StripTimestamp(user_key, ts_size)) + std::string(ts_size, '\xff')
                                      : user_key);
        }
        if (!out) out.emplace(dir, new_file_number(), output_options);
        for (auto& v : keep) {
            blobs.Process(user_key, v.type, v.value);
            out->Add(sstable::EncodeInternalKey(user_key, v.seq, v.type), v.value);
        }
        last_written_user_key = user_key;
    };
    try {
        if (range.begin) {
            input.Seek(sstable::EncodeInternalKey(*range.begin, kMaxSequenceNumber, kValueTypeForSeek));
        } else {
            input.SeekToFirst();
        }
        for (; input.Valid(); input.Next()) {
            if (range.end && sstable::CompareUserKeys(cmp, sstable::ParseInternalKey(input.key()).user_key, *range.end) >= 0) {
                break;
            }
            ++result.entries_read;
            if (should_stop && result.entries_read % 4096 == 0 && should_stop()) {
                throw CompactionAborted();
            }
            const sstable::ParsedInternalKey entry = sstable::ParseInternalKey(input.key());
            if (versions.empty() || entry.user_key != user_key) {
                write_key();
                user_key.assign(entry.user_key);
            }
            // The same entry twice (only DB::Repair can feed that: tables
            // left over from an interrupted compaction next to its inputs):
            // keep the copy from the first input, the older file.
            if (!versions.empty() && versions.back().seq == entry.sequence) {
                ++result.entries_dropped;
                continue;
            }
            versions.push_back(KeyCompactor::KeyVersion{entry.sequence, entry.type, std::string(input.value())});
        }
        write_key();
        if (!out && !kept_tombstones.empty()) {
            out.emplace(dir, new_file_number(), output_options);  // tombstones only
        }
        if (out) finish_output(range.end);
        blobs.Finish();
    } catch (...) {
        out.reset();  // removes its .tmp file
        for (const auto& meta : result.outputs) {
            std::error_code ec;
            std::filesystem::remove(meta.path, ec);
        }
        throw;
    }
    for (const auto& meta : result.outputs) result.bytes_written += meta.file_size;
    result.entries_filtered = compactor.filtered();
    result.blobs_separated = blobs.separated();
    result.blobs_relocated = blobs.relocated();
    result.blob_bytes_written = blobs.bytes_written();
    result.blob_outputs = blobs.Release();
    return result;
}

// Where to split `c` into up to `max_subcompactions` key ranges of about
// equal input size: at the smallest user keys of input tables, walking them
// in key order. Empty (run it whole) when max_subcompactions <= 1, when the
// inputs are smaller than two output files, or when the output goes to
// level 0 (an L0 output is one table, never cut).
inline std::vector<std::string> SubcompactionBoundaries(const Compaction& c, size_t max_subcompactions,
                                                        uint64_t target_file_size) {
    if (max_subcompactions <= 1 || c.output_level == 0) return {};
    std::vector<const FileMeta*> files;
    uint64_t total = 0;
    for (const auto& which : c.inputs) {
        for (const FileRef& f : which) {
            files.push_back(f.get());
            total += f->info.file_size;
        }
    }
    const uint64_t by_size = target_file_size == 0 ? 1 : total / target_file_size;
    const size_t n = static_cast<size_t>(std::min<uint64_t>(max_subcompactions, by_size));
    if (n <= 1) return {};
    const sstable::Comparator* const cmp = files.front()->cmp;
    std::sort(files.begin(), files.end(), [cmp](const FileMeta* a, const FileMeta* b) {
        return sstable::CompareUserKeys(cmp, a->smallest_user_key(), b->smallest_user_key()) < 0;
    });
    const std::string_view first = files.front()->smallest_user_key();
    std::vector<std::string> out;
    uint64_t seen = 0;
    for (const FileMeta* f : files) {
        // Split before f once the files before it hold the next share.
        if (seen * n >= total * (out.size() + 1) && f->StartsAfter(first) &&
            (out.empty() || f->StartsAfter(out.back()))) {
            out.emplace_back(f->smallest_user_key());
            if (out.size() + 1 == n) break;
        }
        seen += f->info.file_size;
    }
    // With timestamps a range starts at the newest version of a key, so no
    // key's versions are split between two subcompactions (their outputs
    // would split them between tables).
    if (const size_t ts = sstable::TimestampSize(cmp); ts > 0) {
        std::vector<std::string> keys;
        for (const std::string& b : out) {
            std::string k(sstable::StripTimestamp(b, ts));
            k.append(ts, '\xff');
            if (keys.empty() || keys.back() != k) keys.push_back(std::move(k));
        }
        if (!keys.empty() && sstable::CompareUserKeys(cmp, keys.front(), first) <= 0) keys.erase(keys.begin());
        out = std::move(keys);
    }
    return out;
}

// RunCompaction split at `boundaries` into subcompactions that run on
// threads of their own (the first on the calling thread). The ranges cover
// disjoint user keys, so they are independent: each drops versions,
// resolves merges and filters on its own, and its outputs fall between the
// others'. The outputs come back in key order, as one result. If any
// subcompaction fails, every output of all of them is removed and the first
// error is rethrown. hooks.compaction_filter and the merge operator are
// called from several threads at once.
inline CompactionResult RunSubcompactions(const Compaction& c, const Version& version,
                                          const std::vector<SequenceNumber>& snapshots,
                                          const std::filesystem::path& dir, const sstable::Options& table_options,
                                          uint64_t target_file_size,
                                          const std::function<uint64_t()>& new_file_number,
                                          const std::function<bool()>& should_stop, const CompactionHooks& hooks,
                                          const std::vector<std::string>& boundaries) {
    if (boundaries.empty()) {
        return RunCompaction(c, version, snapshots, dir, table_options, target_file_size, new_file_number,
                             should_stop, hooks);
    }
    const size_t n = boundaries.size() + 1;
    std::vector<CompactionResult> results(n);
    std::vector<std::exception_ptr> errors(n);
    auto run = [&](size_t i) {
        SubcompactionRange range;
        if (i > 0) range.begin = boundaries[i - 1];
        if (i + 1 < n) range.end = boundaries[i];
        try {
            results[i] = RunCompaction(c, version, snapshots, dir, table_options, target_file_size, new_file_number,
                                       should_stop, hooks, range);
        } catch (...) {
            errors[i] = std::current_exception();
        }
    };
    std::vector<std::thread> threads;
    threads.reserve(n - 1);
    try {
        for (size_t i = 1; i < n; ++i) threads.emplace_back(run, i);
    } catch (...) {
        // Couldn't start a thread: run the rest here.
        for (size_t i = threads.size() + 1; i < n; ++i) run(i);
    }
    run(0);
    for (auto& t : threads) t.join();

    CompactionResult total;
    std::exception_ptr first_error;
    for (size_t i = 0; i < n; ++i) {
        if (errors[i] && !first_error) first_error = errors[i];
        total.outputs.insert(total.outputs.end(), results[i].outputs.begin(), results[i].outputs.end());
        total.output_blob_refs.insert(total.output_blob_refs.end(), results[i].output_blob_refs.begin(),
                                      results[i].output_blob_refs.end());
        total.blob_outputs.insert(total.blob_outputs.end(), results[i].blob_outputs.begin(),
                                  results[i].blob_outputs.end());
        total.blobs_separated += results[i].blobs_separated;
        total.blobs_relocated += results[i].blobs_relocated;
        total.blob_bytes_written += results[i].blob_bytes_written;
        total.entries_read += results[i].entries_read;
        total.entries_dropped += results[i].entries_dropped;
        total.grandparent_cuts += results[i].grandparent_cuts;
        total.bytes_written += results[i].bytes_written;
        total.entries_filtered += results[i].entries_filtered;
    }
    if (first_error) {
        for (const auto& meta : total.outputs) {
            std::error_code ec;
            std::filesystem::remove(meta.path, ec);
        }
        for (const auto& b : total.blob_outputs) {
            std::error_code ec;
            std::filesystem::remove(blob::BlobFileName(dir, b.number), ec);
        }
        std::rethrow_exception(first_error);
    }
    return total;
}
