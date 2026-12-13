#pragma once

// Leveled compaction: choosing what to compact, deciding which entries can
// be dropped, and writing the merged output tables.
//
// The DB (db.cpp) owns the protocol around it: allocate file numbers, run
// the compaction, commit one VersionEdit {delete inputs, add outputs} to the
// manifest, install the new Version, then delete the input files.

#include "engine/version.hpp"
#include "table/flush.hpp"
#include "table/iterator.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

struct CompactionOptions {
    // Compact level 0 once it has this many tables.
    int level0_file_num_compaction_trigger = 4;
    // Size budget of level 1; level n+1 gets `level_size_multiplier` times
    // the budget of level n.
    uint64_t max_bytes_for_level_base = 10 * 1024 * 1024;
    int level_size_multiplier = 10;
    // Compaction output is cut into tables of about this size.
    uint64_t target_file_size = 2 * 1024 * 1024;
};

inline uint64_t MaxBytesForLevel(const CompactionOptions& options, int level) {
    uint64_t bytes = options.max_bytes_for_level_base;
    for (int l = 1; l < level; ++l) bytes *= static_cast<uint64_t>(options.level_size_multiplier);
    return bytes;
}

// What one compaction reads: tables from `level` and the overlapping tables
// from `level + 1`. Output goes to `level + 1`.
//
// The one exception is a manual compaction of the deepest level, which
// rewrites its tables in place (output_level == level, inputs[1] empty) to
// purge versions that were kept for snapshots released since.
struct Compaction {
    int level = 0;
    int output_level = 1;
    std::array<std::vector<FileRef>, 2> inputs;  // [0] = level, [1] = output level

    // A single table that overlaps nothing in the next level can simply be
    // re-labelled with the next level: no data needs to be rewritten.
    [[nodiscard]] bool IsTrivialMove() const {
        return output_level != level && inputs[0].size() == 1 && inputs[1].empty();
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
        if (f->smallest_user_key() < smallest) smallest = f->smallest_user_key();
        if (f->largest_user_key() > largest) largest = f->largest_user_key();
    }
    return {smallest, largest};
}

// Builds a compaction of `level_inputs` (tables of `level`): adds the
// overlapping tables of the next level.
//
// Level-0 inputs are first widened to every L0 table that overlaps them
// (repeated until nothing changes). Otherwise an older L0 table left behind
// could hold a version of a key that is older than the one moved down, and
// would shadow it, because L0 is searched before L1.
inline Compaction SetupCompaction(const Version& version, int level, std::vector<FileRef> level_inputs) {
    Compaction c;
    c.level = level;
    c.output_level = level + 1;
    if (level == 0) {
        for (;;) {
            const auto [smallest, largest] = KeyRange(level_inputs);
            auto widened = version.Overlapping(0, smallest, largest);
            if (widened.size() == level_inputs.size()) break;
            level_inputs = std::move(widened);
        }
    }
    c.inputs[0] = std::move(level_inputs);
    const auto [smallest, largest] = KeyRange(c.inputs[0]);
    c.inputs[1] = version.Overlapping(level + 1, smallest, largest);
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

// Score of a level: how far over its budget it is. >= 1 means it needs a
// compaction. The last level has no budget (nowhere to push data to).
inline double LevelScore(const Version& version, const CompactionOptions& options, int level) {
    if (level == 0) {
        return static_cast<double>(version.NumFiles(0)) /
               static_cast<double>(std::max(1, options.level0_file_num_compaction_trigger));
    }
    if (level >= kNumLevels - 1) return 0.0;
    return static_cast<double>(version.LevelBytes(level)) / static_cast<double>(MaxBytesForLevel(options, level));
}

// Picks the most urgent compaction, or nullopt if every level is within
// budget. Level 0 takes all of its tables (they usually all overlap anyway);
// deeper levels take the first table after the level's compact pointer.
inline std::optional<Compaction> PickCompaction(const Version& version, const CompactionOptions& options,
                                                CompactPointers& pointers) {
    int best_level = -1;
    double best_score = 1.0;
    for (int level = 0; level < kNumLevels - 1; ++level) {
        const double score = LevelScore(version, options, level);
        if (score >= best_score) {
            best_score = score;
            best_level = level;
        }
    }
    if (best_level < 0) return std::nullopt;

    const auto& files = version.levels[static_cast<size_t>(best_level)];
    if (best_level == 0) {
        return SetupCompaction(version, 0, files);
    }
    std::string& pointer = pointers[static_cast<size_t>(best_level)];
    FileRef chosen = files.front();  // wrap around
    if (!pointer.empty()) {
        for (const FileRef& f : files) {
            if (f->largest_user_key() > pointer) {
                chosen = f;
                break;
            }
        }
    }
    pointer = std::string(chosen->largest_user_key());
    return SetupCompaction(version, best_level, {chosen});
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
        if (entry.type == ValueType::kTypeDeletion && stripe == 0 && !may_exist_below()) return true;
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
    uint64_t entries_read = 0;
    uint64_t entries_dropped = 0;
    uint64_t bytes_written = 0;
};

// The range tombstones a compaction writes: those of its inputs, keeping
// per fragment only the newest tombstone of each snapshot stripe (it hides
// everything the older ones hide from the same readers), and dropping one in
// the first stripe when no level below the output overlaps its range (every
// version it covered was in this compaction and has been dropped).
inline sstable::FragmentedRangeTombstones CompactRangeTombstones(const sstable::FragmentedRangeTombstones& input,
                                                                 const EntryDropper& dropper, const Version& version,
                                                                 int output_level, uint64_t* dropped = nullptr) {
    std::vector<sstable::RangeTombstone> kept;
    for (const auto& f : input.fragments()) {
        size_t last_stripe = SIZE_MAX;
        for (SequenceNumber seq : f.seqs) {  // newest first
            const size_t stripe = dropper.StripeOf(seq);
            const bool shadowed = stripe == last_stripe;
            last_stripe = stripe;
            const bool obsolete = stripe == 0 && !version.RangeMayExistBelow(output_level, f.begin, f.end);
            if (shadowed || obsolete) {
                if (dropped != nullptr) ++*dropped;
                continue;
            }
            kept.push_back(sstable::RangeTombstone{f.begin, f.end, seq});
        }
    }
    return sstable::FragmentedRangeTombstones(kept);
}

// The part of `tombstones` inside [begin, end) (nullopt = unbounded).
inline sstable::FragmentedRangeTombstones ClipRangeTombstones(const sstable::FragmentedRangeTombstones& tombstones,
                                                              const std::optional<std::string>& begin,
                                                              const std::optional<std::string>& end) {
    std::vector<sstable::FragmentedRangeTombstones::Fragment> out;
    for (const auto& f : tombstones.fragments()) {
        std::string b = f.begin;
        std::string e = f.end;
        if (begin && b < *begin) b = *begin;
        if (end && e > *end) e = *end;
        if (b < e) out.push_back({std::move(b), std::move(e), f.seqs});
    }
    return sstable::FragmentedRangeTombstones::FromFragments(std::move(out));
}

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
// On failure every output written so far is removed and the exception is
// rethrown; the database itself is not touched.
inline CompactionResult RunCompaction(const Compaction& c, const Version& version,
                                      std::vector<SequenceNumber> snapshots,
                                      const std::filesystem::path& dir, const sstable::Options& table_options,
                                      uint64_t target_file_size,
                                      const std::function<uint64_t()>& new_file_number,
                                      const std::function<bool()>& should_stop = {}) {
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    std::vector<sstable::RangeTombstone> input_tombstones;
    for (const auto& which : c.inputs) {
        // Compaction reads each input block once: don't let it flush the
        // block cache of the blocks readers actually use.
        for (const FileRef& f : which) {
            auto table = f->table();
            if (const auto& t = table->RangeTombstones()) t->AppendTo(input_tombstones);
            children.push_back(std::make_unique<sstable::TableIterator>(std::move(table), /*fill_cache=*/false));
        }
    }
    sstable::MergingIterator input(std::move(children));
    EntryDropper dropper(std::move(snapshots));
    const sstable::FragmentedRangeTombstones all_tombstones(input_tombstones);

    CompactionResult result;
    const sstable::FragmentedRangeTombstones kept_tombstones =
            CompactRangeTombstones(all_tombstones, dropper, version, c.output_level, &result.entries_dropped);

    std::optional<sstable::TableFileWriter> out;
    std::optional<std::string> out_begin;  // cut point where the current output starts
    std::string last_written_user_key;
    auto finish_output = [&](const std::optional<std::string>& end) {
        if (!kept_tombstones.empty()) {
            auto part = ClipRangeTombstones(kept_tombstones, out_begin, end);
            if (!part.empty()) out->SetRangeTombstones(std::move(part));
        }
        result.outputs.push_back(out->Finish());
        out.reset();
        out_begin = end;
    };
    try {
        for (input.SeekToFirst(); input.Valid(); input.Next()) {
            ++result.entries_read;
            if (should_stop && result.entries_read % 4096 == 0 && should_stop()) {
                throw CompactionAborted();
            }
            const sstable::ParsedInternalKey entry = sstable::ParseInternalKey(input.key());
            bool drop = dropper.ShouldDrop(entry, [&] {
                return version.KeyMayExistBelow(c.output_level, entry.user_key);
            });
            if (!drop && !all_tombstones.empty()) {
                const auto* fragment = all_tombstones.Find(entry.user_key);
                drop = fragment != nullptr && dropper.CoveredInSameStripe(fragment->seqs, entry.sequence);
            }
            if (drop) {
                ++result.entries_dropped;
                continue;
            }
            if (out && out->FileSize() >= target_file_size && entry.user_key != last_written_user_key) {
                finish_output(std::string(entry.user_key));
            }
            if (!out) out.emplace(dir, new_file_number(), table_options);
            out->Add(input.key(), input.value());
            last_written_user_key.assign(entry.user_key);
        }
        if (!out && !kept_tombstones.empty()) {
            out.emplace(dir, new_file_number(), table_options);  // tombstones only
        }
        if (out) finish_output(std::nullopt);
    } catch (...) {
        out.reset();  // removes its .tmp file
        for (const auto& meta : result.outputs) {
            std::error_code ec;
            std::filesystem::remove(meta.path, ec);
        }
        throw;
    }
    for (const auto& meta : result.outputs) result.bytes_written += meta.file_size;
    return result;
}
