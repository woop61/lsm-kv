#pragma once

// Range scans.
//
// A DB iterator is a stack of internal iterators (encoded internal keys, all
// versions, tombstones included) merged into one sorted stream, with a
// DBIterator on top that turns it into what a user expects: each live user
// key once, with its newest value visible at the iterator's snapshot.
//
//   DBIterator                    user keys, snapshot filtering, bounds,
//                                 range tombstones of every source
//     MergingIterator
//       MemTableIterator          active memtable
//       MemTableIterator ...      immutable memtables
//       TableIterator ...         one per L0 table (they overlap)
//       LevelIterator ...         one per non-empty level >= 1 (disjoint
//                                 tables: opens only the one it is in)
//
// Every child holds a shared_ptr to what it reads (memtable or table), so
// the iterator's view never changes: later writes have higher sequence
// numbers and are filtered out, and tables that a compaction deletes stay
// open until the iterator lets go of them.

#include "engine/memtable.hpp"
#include "engine/merge_operator.hpp"
#include "engine/version.hpp"
#include "engine/wide_columns.hpp"
#include "table/format.hpp"
#include "table/iterator.hpp"
#include "table/prefix_extractor.hpp"

#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// Iterates one memtable. Lock-free: safe while the DB keeps inserting into
// the same memtable (see MemTable).
class MemTableIterator final : public sstable::InternalIterator {
public:
    explicit MemTableIterator(std::shared_ptr<const MemTable> mem)
        : mem_(std::move(mem)), it_(mem_->end()) {}

    [[nodiscard]] bool Valid() const override { return it_.Valid(); }
    void SeekToFirst() override { Set(mem_->begin()); }
    void SeekToLast() override { Set(mem_->Last()); }
    void Seek(std::string_view internal_key) override {
        const sstable::ParsedInternalKey p = sstable::ParseInternalKey(internal_key);
        Set(mem_->Seek(InternalKey(p.user_key, p.sequence, p.type)));
    }
    void Next() override { Set(++it_); }
    void Prev() override { Set(mem_->SeekLessThan(it_.key())); }
    [[nodiscard]] std::string_view key() const override { return key_; }
    [[nodiscard]] std::string_view value() const override { return it_.value(); }

private:
    void Set(MemTable::Table::Iterator it) {
        it_ = it;
        key_.clear();
        if (it_.Valid()) {
            const InternalKey& k = it_.key();
            sstable::AppendInternalKey(key_, k.user_key(), k.sequence_number(), k.type());
        }
    }

    std::shared_ptr<const MemTable> mem_;
    MemTable::Table::Iterator it_;
    std::string key_;  // encoded form of it_.key()
};

// Iterates the tables of one level >= 1 as if they were one table. They are
// sorted and disjoint, so a Seek binary-searches the one table to open; the
// other tables are not touched until the scan reaches them.
class LevelIterator final : public sstable::InternalIterator {
public:
    explicit LevelIterator(std::vector<FileRef> files, bool fill_cache = true, size_t readahead_size = 0)
        : all_files_(std::move(files)), fill_cache_(fill_cache), readahead_size_(readahead_size),
          cmp_(all_files_.empty() ? nullptr : all_files_.front()->cmp) {
        SetView(all_files_);
    }

    // Prefix mode: the level shrinks to the tables that overlap the keys
    // with this prefix ([prefix, PrefixSuccessor(prefix))) and whose bloom
    // filter may hold it.
    void SetPrefix(const std::optional<std::string>& prefix) override {
        if (!prefix) {
            SetView(all_files_);
            return;
        }
        const std::optional<std::string> end = sstable::PrefixSuccessor(*prefix);
        std::vector<FileRef> view;
        for (const FileRef& f : all_files_) {
            if (f->EndsBefore(*prefix)) continue;
            if (end && f->StartsAtOrAfter(*end)) break;
            if (f->table()->PrefixMayMatch(*prefix)) view.push_back(f);
        }
        SetView(std::move(view));
    }

    [[nodiscard]] bool Valid() const override { return table_ && table_->Valid(); }

    void SeekToFirst() override {
        Open(0);
        if (table_) table_->SeekToFirst();
        SkipForward();
    }

    void SeekToLast() override {
        Open(files_.size() - 1);
        if (table_) table_->SeekToLast();
        SkipBackward();
    }

    void Seek(std::string_view internal_key) override {
        // First table whose largest key >= target.
        size_t lo = 0;
        size_t hi = files_.size();
        while (lo < hi) {
            const size_t mid = lo + (hi - lo) / 2;
            if (sstable::CompareInternalKeys(cmp_, largest_[mid], internal_key) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Open(lo);
        if (table_) table_->Seek(internal_key);
        SkipForward();
    }

    void Next() override {
        table_->Next();
        SkipForward();
    }

    void Prev() override {
        table_->Prev();
        SkipBackward();
    }

    [[nodiscard]] std::string_view key() const override { return table_->key(); }
    [[nodiscard]] std::string_view value() const override { return table_->value(); }

private:
    // Opens files_[index]; an index outside the level means "no table".
    void Open(size_t index) {
        if (index >= files_.size()) {
            table_.reset();
            index_ = files_.size();
            return;
        }
        if (!table_ || index_ != index) {
            table_ = std::make_unique<sstable::TableIterator>(files_[index]->table(), fill_cache_, nullptr,
                                                              readahead_size_);
            index_ = index;
        }
    }

    void SkipForward() {
        while (table_ && !table_->Valid()) {
            Open(index_ + 1);
            if (table_) table_->SeekToFirst();
        }
    }

    void SkipBackward() {
        while (table_ && !table_->Valid()) {
            if (index_ == 0) {
                table_.reset();
                return;
            }
            Open(index_ - 1);
            table_->SeekToLast();
        }
    }

    void SetView(std::vector<FileRef> files) {
        files_ = std::move(files);
        largest_.clear();
        largest_.reserve(files_.size());
        for (const FileRef& f : files_) largest_.push_back(sstable::EncodeInternalKey(f->info.largest));
        table_.reset();
        index_ = files_.size();
    }

    std::vector<FileRef> all_files_;
    std::vector<FileRef> files_;        // the tables in view (all, or the prefix's)
    std::vector<std::string> largest_;  // encoded largest key per table in view
    bool fill_cache_;
    size_t readahead_size_;
    const sstable::Comparator* cmp_;
    std::unique_ptr<sstable::TableIterator> table_;
    size_t index_ = 0;
};

// User-defined timestamps: presents the merged stream of keys with
// timestamps as if they had none. Versions newer than the read timestamp
// are hidden, and every other version of a key shows as an entry of the key
// itself, so DBIterator sees each key's versions newest first, as without
// timestamps (the order within a key is timestamp, then sequence number,
// newest first; see DB::Put with a timestamp). Seeks take keys without
// timestamps.
class TimestampIterator final : public sstable::InternalIterator {
public:
    TimestampIterator(std::unique_ptr<sstable::InternalIterator> inner, size_t ts_size, uint64_t read_ts)
        : inner_(std::move(inner)),
          ts_size_(ts_size),
          read_ts_(read_ts),
          read_suffix_(sstable::EncodeTimestamp(read_ts)) {}

    [[nodiscard]] bool Valid() const override { return inner_->Valid(); }
    void SeekToFirst() override {
        inner_->SeekToFirst();
        SkipForward();
    }
    void SeekToLast() override {
        inner_->SeekToLast();
        SkipBackward();
    }
    void Seek(std::string_view internal_key) override {
        const sstable::ParsedInternalKey target = sstable::ParseInternalKey(internal_key);
        std::string user_key(target.user_key);
        // (key, 0, deletion) asks for the position after every version of
        // the key (DBIterator::SeekForPrev): the oldest timestamp. Anything
        // else starts at the read timestamp: newer versions are hidden.
        if (target.sequence == 0 && target.type == ValueType::kTypeDeletion) {
            user_key.append(ts_size_, '\0');
        } else {
            user_key += read_suffix_;
        }
        inner_->Seek(sstable::EncodeInternalKey(user_key, target.sequence, target.type));
        SkipForward();
    }
    void Next() override {
        inner_->Next();
        SkipForward();
    }
    void Prev() override {
        inner_->Prev();
        SkipBackward();
    }
    [[nodiscard]] std::string_view key() const override { return key_; }
    [[nodiscard]] std::string_view value() const override { return inner_->value(); }
    void SetPrefix(const std::optional<std::string>& prefix) override { inner_->SetPrefix(prefix); }

    // The current entry's timestamp. Requires Valid().
    [[nodiscard]] uint64_t timestamp() const {
        const std::string_view user_key = sstable::ExtractUserKey(inner_->key());
        return sstable::DecodeTimestamp(user_key.substr(user_key.size() - std::min(user_key.size(), ts_size_)));
    }

private:
    bool Visible() const { return timestamp() <= read_ts_; }
    void SkipForward() {
        while (inner_->Valid() && !Visible()) inner_->Next();
        BuildKey();
    }
    void SkipBackward() {
        while (inner_->Valid() && !Visible()) inner_->Prev();
        BuildKey();
    }
    // key_ = the current internal key without the timestamp.
    void BuildKey() {
        if (!inner_->Valid()) return;
        const std::string_view internal = inner_->key();
        const std::string_view user_key = sstable::ExtractUserKey(internal);
        key_.assign(sstable::StripTimestamp(user_key, ts_size_));
        key_.append(internal.substr(user_key.size()));  // the 8-byte trailer
    }

    std::unique_ptr<sstable::InternalIterator> inner_;
    size_t ts_size_;
    uint64_t read_ts_;
    std::string read_suffix_;
    std::string key_;
};

// Turns the merged internal stream into user-visible entries.
//
// For each user key the internal stream holds its versions newest first. The
// iterator shows the newest version with sequence <= `sequence`, and hides
// the key entirely if that version is a tombstone.
//
// Moving forward, the internal iterator sits on the entry being shown.
// Moving backward it sits just before every entry of the shown key, whose
// key and value are then kept in saved_key_ / saved_value_ (the newest
// visible version is the last one met when walking backward).
//
// Bounds: lower is inclusive, upper exclusive; keys outside are never shown
// and scans stop at the bounds instead of walking past them.
//
// Not thread-safe (use one per thread); safe to use while the DB is being
// written, flushed and compacted. Methods may throw sstable::CorruptionError
// or std::system_error on a damaged or unreadable table.
class DBIterator {
public:
    // `prefix_extractor` with `prefix_same_as_start`: prefix mode, see Seek().
    DBIterator(std::unique_ptr<sstable::InternalIterator> iter, SequenceNumber sequence,
               std::optional<std::string> lower_bound, std::optional<std::string> upper_bound,
               const sstable::Comparator* cmp,
               std::shared_ptr<const sstable::PrefixExtractor> prefix_extractor = nullptr,
               bool prefix_same_as_start = false, sstable::RangeTombstonesRef range_tombstones = nullptr,
               std::shared_ptr<const MergeOperator> merge_operator = nullptr,
               const LookupState::BlobResolver* resolve_blob = nullptr)
        : cmp_(cmp),
          range_tombstones_(std::move(range_tombstones)),
          merge_operator_(std::move(merge_operator)),
          resolve_blob_(resolve_blob),
          iter_(std::move(iter)),
          sequence_(sequence),
          lower_(std::move(lower_bound)),
          upper_(std::move(upper_bound)),
          prefix_extractor_(prefix_same_as_start ? std::move(prefix_extractor) : nullptr),
          lo_(lower_),
          hi_(upper_) {}

    // Keeps `version` alive as long as the iterator: its table files are not
    // deleted (and can be reopened by the table cache) while it is in use.
    void PinVersion(std::shared_ptr<const Version> version) { version_ = std::move(version); }

    DBIterator(const DBIterator&) = delete;
    DBIterator& operator=(const DBIterator&) = delete;

    [[nodiscard]] bool Valid() const noexcept { return valid_; }

    // Requires Valid(). Views stay valid until the iterator moves.
    [[nodiscard]] std::string_view key() const {
        return OnIterEntry() ? sstable::ExtractUserKey(iter_->key()) : std::string_view(saved_key_);
    }
    [[nodiscard]] std::string_view value() const {
        return OnIterEntry() ? iter_->value() : std::string_view(saved_value_);
    }
    // User-defined timestamps: the timestamp of the version shown (for a
    // merge result, of its newest operand). 0 without timestamps.
    [[nodiscard]] uint64_t timestamp() const {
        if (ts_iter_ == nullptr) return 0;
        return OnIterEntry() ? ts_iter_->timestamp() : saved_ts_;
    }
    // Used by NewDBIterator: iter_ is (or wraps) this TimestampIterator.
    void SetTimestampSource(const TimestampIterator* source) { ts_iter_ = source; }
    // Every column of the entry (see DB::PutEntity): a wide-column entity's
    // columns, or a plain value as one default column.
    [[nodiscard]] WideColumns columns() const {
        if (entity_) return DecodeWideColumns(*entity_);
        return WideColumns{{kDefaultWideColumnName, std::string(value())}};
    }

    // Moves the iterator to the newest data, as if created again with the
    // same options: it reads at the current last sequence number, sees the
    // current memtables and tables, and lets go of the ones it pinned. The
    // iterator is left invalid; seek it again. Cheaper than a new iterator
    // only in that the object and its options are reused. Throws
    // std::logic_error for an iterator that can't refresh (one created with
    // ReadOptions::snapshot, or not by DB::NewIterator), and if its DB has
    // been closed.
    void Refresh() {
        if (!refresher_) throw std::logic_error("this iterator can't be refreshed");
        std::unique_ptr<DBIterator> fresh = refresher_();
        // The old internal iterator first, then what it reads from.
        iter_ = std::move(fresh->iter_);
        ts_iter_ = fresh->ts_iter_;
        range_tombstones_ = std::move(fresh->range_tombstones_);
        version_ = std::move(fresh->version_);
        sequence_ = fresh->sequence_;
        SetPrefix(std::nullopt);
        Invalidate();
    }
    [[nodiscard]] bool CanRefresh() const noexcept { return static_cast<bool>(refresher_); }
    // Used by DB::NewIterator.
    void SetRefresher(std::function<std::unique_ptr<DBIterator>()> refresher) { refresher_ = std::move(refresher); }

    // The sequence number the iterator reads at.
    [[nodiscard]] SequenceNumber sequence() const noexcept { return sequence_; }

    // The prefix the iterator is confined to (prefix mode, after a Seek or
    // SeekForPrev to a key in the extractor's domain).
    [[nodiscard]] const std::optional<std::string>& prefix() const noexcept { return prefix_; }

    // Total order: SeekToFirst and SeekToLast leave prefix mode.
    void SeekToFirst() {
        SetPrefix(std::nullopt);
        direction_ = kForward;
        ClearSaved();
        if (lo_) {
            iter_->Seek(sstable::EncodeInternalKey(*lo_, sequence_, kValueTypeForSeek));
        } else {
            iter_->SeekToFirst();
        }
        FindNextUserEntry(false);
    }

    void SeekToLast() {
        SetPrefix(std::nullopt);
        PositionAtLast();
    }

    // First key >= target (and within bounds).
    //
    // Prefix mode (ReadOptions::prefix_same_as_start): if `target` is in the
    // extractor's domain, the iterator then only shows keys with target's
    // prefix, in both directions, and stops at the end of the prefix. Tables
    // whose bloom filter says they lack the prefix are not read at all.
    void Seek(std::string_view target) {
        SetPrefixFor(target);
        direction_ = kForward;
        ClearSaved();
        if (lo_ && Less(target, *lo_)) target = *lo_;
        // Versions newer than the snapshot sort first; skip them right away.
        iter_->Seek(sstable::EncodeInternalKey(target, sequence_, kValueTypeForSeek));
        FindNextUserEntry(false);
    }

    // Last key <= target (and within bounds). Prefix mode as for Seek().
    void SeekForPrev(std::string_view target) {
        SetPrefixFor(target);
        if (hi_ && !Less(target, *hi_)) {
            PositionAtLast();
            return;
        }
        direction_ = kReverse;
        ClearSaved();
        if (lo_ && Less(target, *lo_)) {
            Invalidate();
            return;
        }
        // (target, 0, deletion) sorts after every version of target: step
        // back from the first entry after it.
        iter_->Seek(sstable::EncodeInternalKey(target, 0, ValueType::kTypeDeletion));
        if (iter_->Valid()) {
            iter_->Prev();
        } else {
            iter_->SeekToLast();
        }
        FindPrevUserEntry();
    }

    void Next() {
        if (!valid_) return;
        if (direction_ == kReverse) {
            // iter_ is just before the entries of saved_key_ (or invalid if
            // that key is the first one).
            direction_ = kForward;
            if (!iter_->Valid()) {
                iter_->SeekToFirst();
            } else {
                iter_->Next();
            }
        } else if (!merged_) {
            saved_key_.assign(sstable::ExtractUserKey(iter_->key()));
            iter_->Next();
        }
        // (After a merge iter_ is already past the operands it combined.)
        // Skip the remaining (older) versions of saved_key_.
        skip_key_ = saved_key_;
        FindNextUserEntry(true);
    }

    void Prev() {
        if (!valid_) return;
        if (direction_ == kForward) {
            // Walk back past every version of the shown key, so iter_ ends
            // before its first entry. (iter_ is on the shown entry, or after
            // a merge somewhere past the key, possibly at the end.)
            std::string shown(key());  // key() may view saved_key_ itself
            saved_key_ = std::move(shown);
            if (!iter_->Valid()) iter_->SeekToLast();
            while (iter_->Valid() && !Less(sstable::ExtractUserKey(iter_->key()), saved_key_)) iter_->Prev();
            direction_ = kReverse;
            merged_ = false;
            if (!iter_->Valid()) {
                Invalidate();
                return;
            }
        }
        FindPrevUserEntry();
    }

private:
    enum Direction { kForward, kReverse };

    // Last visible key below hi_.
    void PositionAtLast() {
        direction_ = kReverse;
        ClearSaved();
        if (hi_) {
            // The first internal key of `hi_` sorts before every version of
            // it; the entry before that is the last one below the bound.
            iter_->Seek(sstable::EncodeInternalKey(*hi_, kMaxSequenceNumber, ValueType::kTypeRangeDeletion));
            if (iter_->Valid()) {
                iter_->Prev();
            } else {
                iter_->SeekToLast();
            }
        } else {
            iter_->SeekToLast();
        }
        FindPrevUserEntry();
    }

    void SetPrefixFor(std::string_view target) {
        if (!prefix_extractor_ || !prefix_extractor_->InDomain(target)) {
            SetPrefix(std::nullopt);
            return;
        }
        const std::string_view prefix = prefix_extractor_->Transform(target);
        if (!target.starts_with(prefix)) {
            throw std::logic_error("PrefixExtractor::Transform must return leading bytes of the key");
        }
        if (!prefix_ || *prefix_ != prefix) SetPrefix(std::string(prefix));
    }

    // Enters (or, with nullopt, leaves) prefix mode: the effective bounds
    // become the user's bounds intersected with the prefix's key range.
    void SetPrefix(std::optional<std::string> prefix) {
        if (!prefix && !prefix_) return;
        prefix_ = std::move(prefix);
        lo_ = lower_;
        hi_ = upper_;
        if (prefix_) {
            // (Prefix mode needs the bytewise comparator: see DB::Open.)
            if (!lo_ || Less(*lo_, *prefix_)) lo_ = *prefix_;
            if (auto end = sstable::PrefixSuccessor(*prefix_); end && (!hi_ || Less(*end, *hi_))) hi_ = std::move(end);
        }
        iter_->SetPrefix(prefix_);
    }

    // Hidden by a range tombstone the iterator's snapshot can see.
    bool RangeDeleted(const sstable::ParsedInternalKey& e) const {
        return range_tombstones_ && range_tombstones_->Covers(e.user_key, e.sequence, sequence_);
    }

    // Whether key()/value() come straight from iter_ (forward, no merge,
    // not a value kept in a blob file).
    bool OnIterEntry() const { return direction_ == kForward && !merged_; }

    // The value a blob index entry stands for.
    std::string ResolveBlob(std::string_view user_key, std::string_view index) const {
        if (resolve_blob_ == nullptr || !*resolve_blob_) throw std::logic_error("blob index without a blob resolver");
        return (*resolve_blob_)(user_key, index);
    }
    static bool IsValue(ValueType t) {
        return t == ValueType::kTypeValue || t == ValueType::kTypeBlobIndex || t == ValueType::kTypeWideColumnEntity;
    }
    // What a value-like entry stands for as one value.
    std::string BaseValue(ValueType t, std::string_view user_key, std::string_view raw) const {
        if (t == ValueType::kTypeBlobIndex) return ResolveBlob(user_key, raw);
        if (t == ValueType::kTypeWideColumnEntity) return DefaultColumnOf(raw);
        return std::string(raw);
    }

    void ClearSaved() {
        saved_key_.clear();
        saved_value_.clear();
        merged_ = false;
        entity_.reset();
    }

    void Invalidate() {
        valid_ = false;
        direction_ = kForward;
        ClearSaved();
    }

    // Forward, iter_ on a visible merge operand: combines it with the
    // older versions of its key up to a base (value, tombstone, range
    // tombstone, or none), leaving iter_ just past what it consumed.
    void MergeForward() {
        saved_key_.assign(sstable::ExtractUserKey(iter_->key()));
        SaveTimestamp();
        std::vector<std::string> operands{std::string(iter_->value())};  // newest first
        std::optional<std::string> base;
        for (iter_->Next(); iter_->Valid(); iter_->Next()) {
            const sstable::ParsedInternalKey e = sstable::ParseInternalKey(iter_->key());
            if (e.user_key != saved_key_) break;
            if (e.sequence > sequence_) continue;  // can't happen (older versions follow), but harmless
            if (e.type == ValueType::kTypeMerge && !RangeDeleted(e)) {
                operands.emplace_back(iter_->value());
                continue;
            }
            if (IsValue(e.type) && !RangeDeleted(e)) {
                base.emplace(BaseValue(e.type, e.user_key, iter_->value()));
            }
            iter_->Next();
            break;
        }
        std::reverse(operands.begin(), operands.end());
        saved_value_ = ApplyMerge(merge_operator_.get(), saved_key_, base ? &*base : nullptr, operands);
        merged_ = true;
        valid_ = true;
    }

    // Forward: from the current internal entry, find the first visible live
    // entry. With `skipping`, entries of user keys <= skip_key_ are hidden.
    void FindNextUserEntry(bool skipping) {
        entity_.reset();
        for (; iter_->Valid(); iter_->Next()) {
            const sstable::ParsedInternalKey e = sstable::ParseInternalKey(iter_->key());
            if (hi_ && !Less(e.user_key, *hi_)) break;
            if (e.sequence > sequence_) {  // newer than our snapshot
                PerfCount(&PerfContext::internal_keys_skipped);
                continue;
            }
            if (skipping && !Less(skip_key_, e.user_key)) {  // older version of a handled key
                PerfCount(&PerfContext::internal_keys_skipped);
                continue;
            }
            if (IsPointDeletion(e.type) || RangeDeleted(e)) {
                PerfCount(&PerfContext::tombstones_skipped);
                // Hide this key's older versions too.
                skip_key_.assign(e.user_key);
                skipping = true;
                continue;
            }
            if (e.type == ValueType::kTypeMerge) {
                MergeForward();
                return;
            }
            if (e.type == ValueType::kTypeWideColumnEntity) {
                // Shown from saved_* (the default column), like a merge result.
                saved_key_.assign(e.user_key);
                SaveTimestamp();
                entity_.emplace(iter_->value());
                saved_value_ = DefaultColumnOf(*entity_);
                iter_->Next();
                merged_ = true;
                valid_ = true;
                return;
            }
            if (e.type == ValueType::kTypeBlobIndex) {
                // Shown from saved_*, like a merge result: iter_ moves past it.
                saved_key_.assign(e.user_key);
                SaveTimestamp();
                saved_value_ = ResolveBlob(e.user_key, iter_->value());
                iter_->Next();
                merged_ = true;
                valid_ = true;
                return;
            }
            valid_ = true;
            merged_ = false;
            saved_key_.clear();
            return;
        }
        Invalidate();
    }

    // Backward: iter_ is at (or before) the last entry of the key to show.
    // Walk back through that key's versions, oldest to newest, keeping the
    // state they add up to: nothing (deleted), a value, plus the merge
    // operands written after it. Stop at the first entry of a smaller key
    // once the state is live.
    void FindPrevUserEntry() {
        bool live = false;
        bool has_base = false;
        bool base_is_blob = false;  // saved_value_ is still a blob index
        bool base_is_entity = false;  // saved_value_ is still an encoded entity
        operands_.clear();  // oldest first
        ClearSaved();
        while (iter_->Valid()) {
            const sstable::ParsedInternalKey e = sstable::ParseInternalKey(iter_->key());
            if (lo_ && Less(e.user_key, *lo_)) break;
            if (e.sequence <= sequence_) {
                if (live && Less(e.user_key, saved_key_)) {
                    break;  // saved_key_ is live; e belongs to an earlier key
                }
                if (IsPointDeletion(e.type) || RangeDeleted(e)) {
                    PerfCount(&PerfContext::tombstones_skipped);
                    if (live) PerfCount(&PerfContext::internal_keys_skipped);  // what it hides
                    live = false;
                    has_base = false;
                    base_is_blob = false;
                    base_is_entity = false;
                    operands_.clear();
                } else if (e.type == ValueType::kTypeMerge) {
                    if (!live) {
                        saved_value_.clear();
                        base_is_blob = false;
                        base_is_entity = false;
                    }
                    live = true;
                    saved_key_.assign(e.user_key);
                    SaveTimestamp();
                    operands_.emplace_back(iter_->value());
                } else {
                    if (live) PerfCount(&PerfContext::internal_keys_skipped);  // an older state it replaces
                    live = true;
                    has_base = true;
                    operands_.clear();
                    saved_key_.assign(e.user_key);
                    SaveTimestamp();
                    saved_value_.assign(iter_->value());
                    base_is_blob = e.type == ValueType::kTypeBlobIndex;
                    base_is_entity = e.type == ValueType::kTypeWideColumnEntity;
                }
            } else {
                PerfCount(&PerfContext::internal_keys_skipped);  // newer than our snapshot
            }
            iter_->Prev();
        }
        if (!live) {
            Invalidate();
            return;
        }
        if (has_base && base_is_blob) saved_value_ = ResolveBlob(saved_key_, saved_value_);
        if (has_base && base_is_entity) {
            if (operands_.empty()) entity_.emplace(saved_value_);  // shown whole
            saved_value_ = DefaultColumnOf(saved_value_);
        }
        if (!operands_.empty()) {
            const std::string base = saved_value_;
            saved_value_ = ApplyMerge(merge_operator_.get(), saved_key_, has_base ? &base : nullptr, operands_);
        }
        valid_ = true;
        direction_ = kReverse;
    }

    bool Less(std::string_view a, std::string_view b) const { return sstable::CompareUserKeys(cmp_, a, b) < 0; }
    void SaveTimestamp() {
        if (ts_iter_ != nullptr) saved_ts_ = ts_iter_->timestamp();
    }

    std::shared_ptr<const Version> version_;  // declared first: destroyed after iter_
    const sstable::Comparator* cmp_;
    sstable::RangeTombstonesRef range_tombstones_;  // of every source, merged
    const std::shared_ptr<const MergeOperator> merge_operator_;
    const LookupState::BlobResolver* resolve_blob_;  // owned by the DB
    std::unique_ptr<sstable::InternalIterator> iter_;
    SequenceNumber sequence_;
    std::function<std::unique_ptr<DBIterator>()> refresher_;  // see Refresh()
    const std::optional<std::string> lower_;  // the user's bounds
    const std::optional<std::string> upper_;
    const std::shared_ptr<const sstable::PrefixExtractor> prefix_extractor_;  // null unless prefix mode
    std::optional<std::string> prefix_;  // current prefix (prefix mode)
    std::optional<std::string> lo_;      // effective bounds: user's, narrowed to prefix_
    std::optional<std::string> hi_;

    Direction direction_ = kForward;
    bool valid_ = false;
    bool merged_ = false;      // forward: the shown entry is a merge result (in saved_*)
    std::string saved_key_;    // reverse / merged: shown key; forward (in Next): key to skip
    std::string saved_value_;  // reverse / merged: shown value
    std::optional<std::string> entity_;  // the shown entry's encoded entity, if it is one
    std::string skip_key_;
    std::vector<std::string> operands_;  // reverse: merge operands of the key being assembled
    const TimestampIterator* ts_iter_ = nullptr;  // with timestamps: the stream, see timestamp()
    uint64_t saved_ts_ = 0;                       // reverse / merged: timestamp of the shown version
};

// Builds the iterator stack over the given memtables (newest first) and
// version.
inline std::unique_ptr<DBIterator> NewDBIterator(const std::vector<std::shared_ptr<const MemTable>>& memtables,
                                                 const std::shared_ptr<const Version>& version,
                                                 SequenceNumber sequence, std::optional<std::string> lower_bound,
                                                 std::optional<std::string> upper_bound,
                                                 const sstable::Comparator* cmp,
                                                 bool fill_cache = true,
                                                 std::shared_ptr<const sstable::PrefixExtractor> prefix_extractor = nullptr,
                                                 bool prefix_same_as_start = false,
                                                 std::shared_ptr<const MergeOperator> merge_operator = nullptr,
                                                 const LookupState::BlobResolver* resolve_blob = nullptr,
                                                 size_t readahead_size = 0,
                                                 std::optional<uint64_t> read_timestamp = std::nullopt) {
    // With timestamps the bounds (keys without timestamps) select tables by
    // the first version of each bound key.
    const size_t ts_size = sstable::TimestampSize(cmp);
    auto newest_version = [&](const std::optional<std::string>& bound) -> std::optional<std::string> {
        if (!bound || ts_size == 0) return bound;
        return *bound + std::string(ts_size, '\xff');
    };
    const std::optional<std::string> lower_table_bound = newest_version(lower_bound);
    const std::optional<std::string> upper_table_bound = newest_version(upper_bound);
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    std::vector<sstable::RangeTombstone> tombstones;
    auto collect = [&](const std::vector<sstable::RangeTombstone>& from) {
        for (const auto& t : from) {
            if (t.seq > sequence) continue;  // newer ones never apply
            if (ts_size == 0) {
                tombstones.push_back(t);
                continue;
            }
            // With timestamps the iterator sees keys without them (see
            // TimestampIterator below): tombstones after the read timestamp
            // don't apply, the others cover [begin, end) of those keys.
            if (t.ts > read_timestamp.value_or(UINT64_MAX)) continue;
            tombstones.push_back(sstable::RangeTombstone{std::string(sstable::StripTimestamp(t.begin, ts_size)),
                                                         std::string(sstable::StripTimestamp(t.end, ts_size)), t.seq});
        }
    };
    for (const auto& mem : memtables) {
        children.push_back(std::make_unique<MemTableIterator>(mem));
        if (mem->HasRangeTombstones()) collect(mem->RangeTombstones());
    }
    auto collect_table = [&](const FileRef& f) {
        if (f->info.num_range_deletions == 0) return;  // don't open tables without any
        if (const auto& t = f->table()->RangeTombstones()) {
            std::vector<sstable::RangeTombstone> from;
            t->AppendTo(from);
            collect(from);
        }
    };

    // Tables entirely outside [lower, upper) can't contribute.
    auto in_bounds = [&](const FileRef& f) {
        if (lower_table_bound && f->EndsBefore(*lower_table_bound)) return false;
        if (upper_table_bound && f->StartsAtOrAfter(*upper_table_bound)) return false;
        return true;
    };
    for (const FileRef& f : version->levels[0]) {
        if (!in_bounds(f)) continue;
        children.push_back(std::make_unique<sstable::TableIterator>(f->table(), fill_cache, nullptr, readahead_size));
        collect_table(f);
    }
    for (int level = 1; level < kNumLevels; ++level) {
        std::vector<FileRef> files;
        for (const FileRef& f : version->levels[static_cast<size_t>(level)]) {
            if (!in_bounds(f)) continue;
            files.push_back(f);
            collect_table(f);
        }
        if (!files.empty()) {
            children.push_back(std::make_unique<LevelIterator>(std::move(files), fill_cache, readahead_size));
        }
    }
    std::unique_ptr<sstable::InternalIterator> merged =
            std::make_unique<sstable::MergingIterator>(std::move(children), cmp);
    const TimestampIterator* ts_source = nullptr;
    const sstable::Comparator* key_cmp = cmp;
    if (ts_size > 0) {
        auto wrapped = std::make_unique<TimestampIterator>(std::move(merged), ts_size,
                                                           read_timestamp.value_or(UINT64_MAX));
        ts_source = wrapped.get();
        merged = std::move(wrapped);
        key_cmp = sstable::BytewiseComparator();  // keys without timestamps
    }
    auto it = std::make_unique<DBIterator>(std::move(merged),
                                           sequence, std::move(lower_bound), std::move(upper_bound), key_cmp,
                                           std::move(prefix_extractor), prefix_same_as_start,
                                           tombstones.empty() ? nullptr
                                                              : std::make_shared<const sstable::FragmentedRangeTombstones>(
                                                                        tombstones, key_cmp),
                                           std::move(merge_operator), resolve_blob);
    it->PinVersion(version);
    it->SetTimestampSource(ts_source);
    return it;
}
