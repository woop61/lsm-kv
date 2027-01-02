#pragma once

// Range tombstones (DB::DeleteRange).
//
// A range tombstone [begin, end)@seq hides every version of every key k with
// begin <= k < end whose sequence number is below seq, from readers whose
// snapshot is >= seq. Range tombstones never sit among the point entries:
// the memtable keeps them in a list of their own and a table keeps them in
// its range deletion block, so point reads and scans pay nothing for them
// unless they exist.
//
// FragmentedRangeTombstones turns a set of possibly overlapping tombstones
// into sorted, non-overlapping fragments, each carrying the sequence numbers
// of every tombstone that covers it (newest first). A lookup is then one
// binary search. Tables store their tombstones already fragmented; readers
// (iterators, compaction) merge the fragments of several sources by
// fragmenting again.
//
// With user-defined timestamps (Comparator::timestamp_size() > 0) a
// tombstone also has a timestamp, and its range runs from begin|max to
// end|max (the newest possible version of each bound key), so it spans
// every version of the keys in [begin, end) and fragment bounds never fall
// between two versions of a key. Readers at time T ignore tombstones with
// a timestamp after T. Fragments keep each tombstone's timestamp beside its
// sequence number (Fragment::tss), also in the encoded block.

#include "engine/coding.hpp"
#include "engine/internal_key.hpp"
#include "table/comparator.hpp"
#include "table/format.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace sstable {

struct RangeTombstone {
    std::string begin;  // inclusive
    std::string end;    // exclusive
    SequenceNumber seq = 0;
    uint64_t ts = 0;  // with timestamps only

    bool operator==(const RangeTombstone&) const = default;
};

class FragmentedRangeTombstones {
public:
    struct Fragment {
        std::string begin;
        std::string end;
        std::vector<SequenceNumber> seqs;  // strictly decreasing, non-empty
        std::vector<uint64_t> tss;         // with timestamps: each seq's timestamp, else empty

        bool operator==(const Fragment&) const = default;
    };

    FragmentedRangeTombstones() = default;

    // Fragments `tombstones` (any order; empty ranges are ignored).
    // Keys are ordered by `cmp` (the column family's comparator).
    explicit FragmentedRangeTombstones(const std::vector<RangeTombstone>& tombstones,
                                       const Comparator* cmp = BytewiseComparator())
        : cmp_(cmp), timestamps_(TimestampSize(cmp) > 0) {
        const UserKeyLess less{cmp};
        std::vector<const RangeTombstone*> sorted;
        std::vector<std::string_view> points;
        for (const auto& t : tombstones) {
            if (!less(t.begin, t.end)) continue;
            sorted.push_back(&t);
            points.push_back(t.begin);
            points.push_back(t.end);
        }
        if (sorted.empty()) return;
        std::sort(sorted.begin(), sorted.end(),
                  [&](const RangeTombstone* a, const RangeTombstone* b) { return less(a->begin, b->begin); });
        std::sort(points.begin(), points.end(), less);
        points.erase(std::unique(points.begin(), points.end()), points.end());

        // Sweep the boundary points left to right, keeping the tombstones
        // that cover the current gap.
        // end -> (seq, ts)
        std::multimap<std::string_view, std::pair<SequenceNumber, uint64_t>, UserKeyLess> active(less);
        size_t next = 0;
        for (size_t i = 0; i + 1 < points.size(); ++i) {
            const std::string_view at = points[i];
            while (next < sorted.size() && sorted[next]->begin == at) {
                active.emplace(sorted[next]->end, std::make_pair(sorted[next]->seq, sorted[next]->ts));
                ++next;
            }
            while (!active.empty() && !less(at, active.begin()->first)) active.erase(active.begin());
            if (active.empty()) continue;
            std::vector<std::pair<SequenceNumber, uint64_t>> stack;
            stack.reserve(active.size());
            for (const auto& [end, st] : active) stack.push_back(st);
            std::sort(stack.begin(), stack.end(), std::greater<>());
            stack.erase(std::unique(stack.begin(), stack.end(),
                                    [](const auto& a, const auto& b) { return a.first == b.first; }),
                        stack.end());
            std::vector<SequenceNumber> seqs;
            std::vector<uint64_t> tss;
            for (const auto& [seq, ts] : stack) {
                seqs.push_back(seq);
                if (timestamps_) tss.push_back(ts);
            }
            Append(std::string(at), std::string(points[i + 1]), std::move(seqs), std::move(tss));
        }
    }

    // Takes fragments that are already sorted, non-overlapping and valid
    // (decoded from a table: see Decode()).
    static FragmentedRangeTombstones FromFragments(std::vector<Fragment> fragments,
                                                   const Comparator* cmp = BytewiseComparator()) {
        FragmentedRangeTombstones out;
        out.cmp_ = cmp;
        out.timestamps_ = TimestampSize(cmp) > 0;
        out.fragments_ = std::move(fragments);
        return out;
    }

    [[nodiscard]] bool empty() const noexcept { return fragments_.empty(); }
    [[nodiscard]] const std::vector<Fragment>& fragments() const noexcept { return fragments_; }

    // Every (fragment, seq) pair as a tombstone, e.g. to merge several sets.
    void AppendTo(std::vector<RangeTombstone>& out) const {
        for (const auto& f : fragments_) {
            for (size_t i = 0; i < f.seqs.size(); ++i) {
                out.push_back(RangeTombstone{f.begin, f.end, f.seqs[i], f.tss.empty() ? 0 : f.tss[i]});
            }
        }
    }

    [[nodiscard]] size_t NumTombstones() const {
        size_t n = 0;
        for (const auto& f : fragments_) n += f.seqs.size();
        return n;
    }

    // The fragment covering `key`, or nullptr.
    [[nodiscard]] const Fragment* Find(std::string_view key) const {
        const UserKeyLess less{cmp_};
        auto it = std::upper_bound(fragments_.begin(), fragments_.end(), key,
                                   [&](std::string_view k, const Fragment& f) { return less(k, f.end); });
        if (it == fragments_.end() || less(key, it->begin)) return nullptr;
        return &*it;
    }

    // Newest tombstone seq <= `snapshot` covering `key`, or 0 if none.
    // With timestamps, only tombstones with a timestamp <= read_ts count;
    // without read_ts, `key`'s own timestamp (a lookup key ends with the
    // read timestamp).
    [[nodiscard]] SequenceNumber MaxCoveringSeq(std::string_view key, SequenceNumber snapshot,
                                                std::optional<uint64_t> read_ts = std::nullopt) const {
        const Fragment* f = Find(key);
        if (f == nullptr) return 0;
        return NewestAtOrBelow(*f, snapshot, timestamps_ ? ReadTimestamp(key, read_ts) : UINT64_MAX);
    }

    // Whether a version of `key` with sequence `seq` is hidden from readers
    // at `snapshot` (and read_ts, as for MaxCoveringSeq): some tombstone
    // covering it has seq < t <= snapshot.
    [[nodiscard]] bool Covers(std::string_view key, SequenceNumber seq, SequenceNumber snapshot,
                              std::optional<uint64_t> read_ts = std::nullopt) const {
        return MaxCoveringSeq(key, snapshot, read_ts) > seq;
    }

    static SequenceNumber NewestAtOrBelow(const Fragment& f, SequenceNumber snapshot, uint64_t read_ts = UINT64_MAX) {
        for (size_t i = 0; i < f.seqs.size(); ++i) {
            if (f.seqs[i] <= snapshot && (f.tss.empty() || f.tss[i] <= read_ts)) return f.seqs[i];
        }
        return 0;
    }

    // The timestamp a key of this set's order carries (its last 8 bytes).
    [[nodiscard]] uint64_t ReadTimestamp(std::string_view key, std::optional<uint64_t> read_ts) const {
        if (read_ts) return *read_ts;
        const size_t n = TimestampSize(cmp_);
        return key.size() >= n ? DecodeTimestamp(key.substr(key.size() - n)) : UINT64_MAX;
    }

    // Block encoding: varint32 count, then per fragment: length-prefixed
    // begin, length-prefixed end, varint32 n, n x varint64 seq (and with
    // timestamps, n x varint64 ts).
    [[nodiscard]] std::string Encode() const {
        std::string out;
        coding::PutVarint32(out, static_cast<uint32_t>(fragments_.size()));
        for (const auto& f : fragments_) {
            coding::PutLengthPrefixed(out, f.begin);
            coding::PutLengthPrefixed(out, f.end);
            coding::PutVarint32(out, static_cast<uint32_t>(f.seqs.size()));
            for (SequenceNumber s : f.seqs) coding::PutVarint64(out, s);
            if (timestamps_) {
                for (size_t i = 0; i < f.seqs.size(); ++i) coding::PutVarint64(out, f.tss.empty() ? 0 : f.tss[i]);
            }
        }
        return out;
    }

    // Validates everything the lookups rely on. Throws CorruptionError.
    static FragmentedRangeTombstones Decode(std::string_view input, const Comparator* cmp = BytewiseComparator()) {
        const UserKeyLess less{cmp};
        auto count = coding::GetVarint32(input);
        if (!count || *count > input.size()) throw CorruptionError("bad range deletion block");
        std::vector<Fragment> fragments;
        fragments.reserve(*count);
        for (uint32_t i = 0; i < *count; ++i) {
            auto begin = coding::GetLengthPrefixed(input);
            auto end = begin ? coding::GetLengthPrefixed(input) : std::nullopt;
            auto n = end ? coding::GetVarint32(input) : std::nullopt;
            if (!n || *n == 0 || *n > input.size()) throw CorruptionError("bad range tombstone");
            if (!less(*begin, *end)) throw CorruptionError("empty range tombstone");
            if (!fragments.empty() && less(*begin, fragments.back().end)) {
                throw CorruptionError("range tombstones out of order");
            }
            Fragment f{std::string(*begin), std::string(*end), {}, {}};
            for (uint32_t j = 0; j < *n; ++j) {
                auto s = coding::GetVarint64(input);
                if (!s || *s == 0 || *s > kMaxSequenceNumber || (!f.seqs.empty() && *s >= f.seqs.back())) {
                    throw CorruptionError("bad range tombstone sequence");
                }
                f.seqs.push_back(*s);
            }
            if (TimestampSize(cmp) > 0) {
                for (uint32_t j = 0; j < *n; ++j) {
                    auto ts = coding::GetVarint64(input);
                    if (!ts) throw CorruptionError("bad range tombstone timestamp");
                    f.tss.push_back(*ts);
                }
            }
            fragments.push_back(std::move(f));
        }
        if (!input.empty()) throw CorruptionError("trailing bytes in range deletion block");
        return FromFragments(std::move(fragments), cmp);
    }

    [[nodiscard]] const Comparator* comparator() const noexcept { return cmp_; }

private:
    void Append(std::string begin, std::string end, std::vector<SequenceNumber> seqs, std::vector<uint64_t> tss) {
        // Merge with the previous fragment when it is adjacent and identical.
        if (!fragments_.empty() && fragments_.back().end == begin && fragments_.back().seqs == seqs &&
            fragments_.back().tss == tss) {
            fragments_.back().end = std::move(end);
            return;
        }
        fragments_.push_back(Fragment{std::move(begin), std::move(end), std::move(seqs), std::move(tss)});
    }

    const Comparator* cmp_ = BytewiseComparator();
    bool timestamps_ = false;
    std::vector<Fragment> fragments_;
};

using RangeTombstonesRef = std::shared_ptr<const FragmentedRangeTombstones>;

}  // namespace sstable
