// db_stress: concurrent randomized operations checked against an exact model.
//
//   db_stress [--mode=stress] [--seconds=10] [--threads=4] [--keys=10000] ...
//   db_stress --mode=crash_writer --db=DIR [--seed=1] [--start=0]
//
// Stress mode: keys come in blocks of kBlock consecutive keys, and each
// thread owns the blocks b with b % threads == thread, so a thread's private
// model of its keys is exact even while other threads write. Threads mix
// puts (a quarter as wide-column entities), merges (string append), deletes (some followed by one put and a SingleDelete), range deletes (inside one owned block), point reads,
// MultiGets, scans (in both directions), snapshot reads and transactions,
// and verify every result they get. Transactions are of two kinds: a
// read-modify-write of keys in one owned block (which must always commit,
// and whose iterator must show its own writes), and increments of a few
// shared counters ("zc0".."zc7", outside the owned key space) that race
// with every other thread, retry on conflicts, and must add up exactly.
// Thread 0 also compacts now and then.
//
// Column families (--column_families=N, default 3): every operation picks
// one, and the model is kept per column family; with --universal (the
// default) the last one uses universal compaction. Threads also write
// atomic batches that put the same key in every column family, and check
// the copies through one snapshot. Thread 0 creates, fills, checks and
// drops scratch column families while the others write. The run is split into rounds; between rounds the
// whole database is verified (Get on every key, a forward and a reverse
// full scan), closed, and reopened, sometimes with a different compression
// codec. Exits 1 on the first mismatches, after printing them.
//
// Crash writer mode: applies crash_ops::OpAt(seed, i) for i = start, ...
// forever (to the default column family and, atomically, to "mirror") and
// prints "i" on stdout after each one returns. Used by the
// crash test (tests/test_crash.cpp), which SIGKILLs it at random times.

#include "engine/db.hpp"
#include "engine/transaction.hpp"
#include "table/comparator.hpp"
#include "table/compression.hpp"
#include "crash_ops.hpp"
#include "flags.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "engine/posix_io.hpp"

namespace fs = std::filesystem;

namespace {

struct Config {
    std::string db;
    double seconds = 10;
    int threads = 4;
    int keys = 10000;
    int rounds = 3;
    int value_size = 100;
    uint64_t seed = 1;
    size_t write_buffer_size = 64 * 1024;
    size_t cache_size = 256 * 1024;
    bool background = true;
    bool sync = false;
    int column_families = 3;
    bool universal = true;
    int64_t index_partition_size = -1;  // -1: by seed (odd = partitioned)
};

std::string Key(int k) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%08d", k);
    return buf;
}

class Failures {
public:
    void Add(const std::string& what) {
        std::lock_guard lock(mutex_);
        if (count_++ < 20) std::fprintf(stderr, "MISMATCH: %s\n", what.c_str());
        failed_.store(true);
    }
    [[nodiscard]] bool failed() const { return failed_.load(); }

private:
    std::mutex mutex_;
    int count_ = 0;
    std::atomic<bool> failed_{false};
};

std::string Show(const std::optional<std::string>& v) {
    if (!v) return "<none>";
    return v->size() > 40 ? "\"" + v->substr(0, 40) + "...\"" : "\"" + *v + "\"";
}

struct Counters {
    std::atomic<uint64_t> puts{0}, merges{0}, deletes{0}, single_deletes{0}, range_deletes{0}, gets{0}, multi_gets{0}, scans{0}, refreshes{0}, feed_checks{0},
            snapshot_reads{0}, compactions{0}, transactions{0}, increments{0}, conflicts{0}, cross_cf_batches{0},
            cf_churn{0};
};

// Keys per ownership block (see the file comment).
constexpr int kBlock = 16;

int Owner(int k, int threads) { return (k / kBlock) % threads; }

// Shared counters, incremented by transactions from every thread.
constexpr int kCounters = 8;
std::string CounterKey(int i) { return "zc" + std::to_string(i); }

// SingleDelete keys ("s<thread>_<n>", default column family): each thread
// alternates Put and SingleDelete on its own, so the contract holds (no
// Delete, no Merge, one put per SingleDelete). Index: thread.
constexpr int kSingleDeleteKeys = 256;
std::string SingleDeleteKey(int t, int n) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "s%02d_%04d", t, n);
    return buf;
}
std::vector<std::map<int, std::string>> g_single_delete_models;

// Seeds with seed % 7 == 6 keep keys in reverse bytewise order
// (Options::comparator): the checks below then expect descending keys.
bool g_reverse = false;

// Whether a sorts before b in the database's order.
bool KeyLess(std::string_view a, std::string_view b) { return g_reverse ? b < a : a < b; }

// Read bounds covering every key that starts with `prefix` (one character),
// in the database's order.
ReadOptions PrefixRange(char prefix) {
    ReadOptions ro;
    const std::string first(1, prefix);
    const std::string next(1, static_cast<char>(prefix + 1));
    // Reverse: from next (exclusive in effect: no key equals it) down to,
    // not including, the bare prefix, which no real key equals either.
    ro.lower_bound = g_reverse ? next : first;
    ro.upper_bound = g_reverse ? first : next;
    return ro;
}

// Iterators over the owned keys only ("k..."), not the counters.
ReadOptions OwnedKeysOnly() { return PrefixRange('k'); }

// The database range holding exactly Key(a) .. Key(b - 1) (a < b).
std::pair<std::string, std::string> KeyIndexRange(int a, int b) {
    if (!g_reverse) return {Key(a), Key(b)};
    return {Key(b - 1), a == 0 ? std::string("k") : Key(a - 1)};
}

// The state of all keys: model[k] is the value of Key(k). Thread t only
// touches entries with Owner(k) == t while workers run.
using Model = std::vector<std::optional<std::string>>;

std::string CfName(int i) { return i == 0 ? std::string(kDefaultColumnFamilyName) : "cf" + std::to_string(i); }

Options MakeOptions(const Config& c, sstable::CompressionType codec) {
    Options o;
    o.write_buffer_size = c.write_buffer_size;
    o.block_cache_size = c.cache_size;
    if (c.seed % 5 == 3) o.secondary_cache_size = c.cache_size;  // evicted blocks go to a compressed tier
    o.use_background_thread = c.background;
    o.table_options.compression = codec;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.table_options.block_size = 1024;
    // Odd seeds write partitioned indexes and filters (format v3), even
    // seeds plain ones, unless --index_partition_size says.
    o.table_options.index_partition_size =
            c.index_partition_size >= 0 ? static_cast<size_t>(c.index_partition_size) : (c.seed % 2 == 1 ? 256 : 0);
    o.table_options.sync = c.sync;
    // Every third seed compresses its WAL (when the build has zstd).
    if (c.seed % 3 == 0 && sstable::CompressionSupported(sstable::CompressionType::kZstd)) {
        o.wal_compression = sstable::CompressionType::kZstd;
    }
    o.compaction.target_file_size = 4 * c.write_buffer_size;
    o.compaction.max_bytes_for_level_base = 4 * c.write_buffer_size;
    // Some seeds: a level 0 cap that does trigger, and tight cuts at the level below.
    if (c.seed % 7 == 4) {
        o.compaction.max_compaction_bytes = 6 * c.write_buffer_size;
        o.compaction.max_grandparent_overlap_bytes = 2 * c.write_buffer_size;
    }
    if (c.seed % 7 == 5) {
        // Obsolete tables and blob files renamed to .trash and deleted by
        // another thread while readers, compactions and reopens go on.
        SstFileManager::Options so;
        so.delete_rate_bytes_per_sec = 64u << 20;
        so.delete_chunk_bytes = 256u << 10;
        so.max_trash_ratio = 1;
        static const auto sfm = std::make_shared<SstFileManager>(so);
        o.sst_file_manager = sfm;
    }
    // Half the seeds size levels from the bottom up (level 0 then skips the
    // unused levels), and every fifth rewrites tables older than 3 s, which
    // adds in-place and forced compactions beside the usual ones.
    o.compaction.level_compaction_dynamic_level_bytes = c.seed % 4 >= 2;
    if (c.seed % 3 == 1) o.compaction.priority = CompactionPriority::kMinOverlappingRatio;
    if (c.seed % 5 == 2) {
        o.compaction.deletion_trigger_ratio = 0.3;
        o.compaction.deletion_trigger_min_entries = 64;
    }
    if (c.seed % 2 == 1) o.memtable_bloom_size_ratio = 0.05;
    // Every third seed reads through a small row cache (evicting all the
    // time), the next third writes data blocks with hash indexes, and every
    // fourth seed archives WALs and checks the change feed.
    if (c.seed % 3 == 0) o.row_cache = std::make_shared<RowCache>(256 << 10);
    if (c.seed % 3 == 1) o.table_options.data_block_hash_index = true;
    if (c.seed % 4 == 3) o.wal_ttl_seconds = 60;
    if (c.seed % 5 == 0) {
        o.compaction.periodic_compaction_seconds = 3;
        o.periodic_work_interval = std::chrono::milliseconds(500);
    }
    // Half the seeds record whole-file checksums; VerifyChecksums() at the
    // end of each round then compares every table that has one.
    o.file_checksums = c.seed % 2 == 1;
    // Every seventh seed uses a codec per level (none, then snappy) with
    // zstd and a dictionary at the bottom, when the build has them.
    if (c.seed % 7 == 0 && sstable::CompressionSupported(sstable::CompressionType::kZstd) &&
        sstable::CompressionSupported(sstable::CompressionType::kSnappy)) {
        o.compaction.compression_per_level = {sstable::CompressionType::kNone, sstable::CompressionType::kSnappy};
        o.compaction.bottommost_compression = sstable::CompressionType::kZstd;
        o.table_options.zstd_dict_bytes = 4096;
    }
    // A third of the seeds read compaction inputs 64 KiB at a time (the
    // rest read ahead automatically, like every scan).
    if (c.seed % 3 == 1) o.compaction_readahead_size = 64 * 1024;
    o.max_subcompactions = 3;  // big compactions run in pieces, on threads of their own
    if (c.seed % 7 == 6) o.comparator = sstable::ReverseBytewiseComparator();
    return o;
}

std::vector<ColumnFamilyDescriptor> MakeDescriptors(const Config& c, const Options& o) {
    std::vector<ColumnFamilyDescriptor> out;
    for (int i = 0; i < c.column_families; ++i) {
        ColumnFamilyDescriptor d{CfName(i), o.DefaultColumnFamilyOptions()};
        if (i > 0 && i == c.column_families - 1 && c.universal) {
            d.options.compaction.style = CompactionStyle::kUniversal;
        }
        if (i % 2 == 1) d.options.write_buffer_size = c.write_buffer_size / 2;  // flush at different times
        if (i == 1) {
            // Key-value separation, with small blob files and eager
            // relocation, so blob files come and go all the time.
            d.options.blob.enable = true;
            d.options.blob.min_blob_size = std::max<size_t>(c.value_size / 2, 1);
            d.options.blob.blob_file_size = 64 * 1024;
            d.options.blob.gc_age_cutoff = 0.5;
            d.options.blob.gc_force_threshold = 0.4;
        }
        out.push_back(std::move(d));
    }
    return out;
}

void Worker(DB& db, const Config& c, int t, const std::vector<ColumnFamilyHandle*>& cfs, std::vector<Model>& models,
            Failures& failures, Counters& counters, std::chrono::steady_clock::time_point deadline, uint64_t round) {
    std::mt19937_64 rng(c.seed * 7919 + static_cast<uint64_t>(t) * 104729 + round);
    const WriteOptions wo{.sync = c.sync};
    uint64_t counter = 0;
    // A random key owned by this thread.
    const int num_blocks = (c.keys + kBlock - 1) / kBlock;
    const int own_blocks = (num_blocks - t + c.threads - 1) / c.threads;
    auto own_block = [&] { return t + c.threads * static_cast<int>(rng() % static_cast<uint64_t>(own_blocks)); };
    auto own_key = [&] {
        for (;;) {
            const int k = own_block() * kBlock + static_cast<int>(rng() % kBlock);
            if (k < c.keys) return k;
        }
    };
    auto new_value = [&](int k) {
        std::string v = "t" + std::to_string(t) + "r" + std::to_string(round) + "c" + std::to_string(counter++) + "k" +
                        std::to_string(k) + ":";
        v.append(rng() % static_cast<uint64_t>(c.value_size + 1), static_cast<char>('a' + rng() % 26));
        return v;
    };
    auto owned = [&](std::string_view key) {
        const int k = std::stoi(std::string(key.substr(1)));
        return Owner(k, c.threads) == t ? k : -1;
    };

    uint64_t churn = 0;
    // Iterators kept between scans and Refresh()ed: they must see every
    // write made since, like a new one.
    std::vector<std::unique_ptr<DBIterator>> kept(cfs.size());
    while (std::chrono::steady_clock::now() < deadline && !failures.failed()) {
        const uint64_t dice = rng() % 100;
        const size_t ci = static_cast<size_t>(rng() % cfs.size());
        ColumnFamilyHandle* const cf = cfs[ci];
        Model& model = models[ci];
        try {
            if (dice < 3 && cfs.size() > 1) {
                // Atomic batch: the same key in every column family, then
                // read back through one snapshot.
                const int k = own_key();
                WriteBatch batch;
                std::vector<std::string> values;
                for (size_t i = 0; i < cfs.size(); ++i) {
                    values.push_back(new_value(k) + "/cf" + std::to_string(i));
                    batch.Put(cfs[i], Key(k), values.back());
                }
                db.Write(wo, batch);
                for (size_t i = 0; i < cfs.size(); ++i) models[i][static_cast<size_t>(k)] = values[i];
                auto snap = db.GetSnapshot();
                ReadOptions ro;
                ro.snapshot = snap->sequence();
                for (size_t i = 0; i < cfs.size(); ++i) {
                    const auto got = db.Get(ro, cfs[i], Key(k));
                    if (got != values[i]) {
                        failures.Add("batch copy in " + CfName(static_cast<int>(i)) + " of " + Key(k) + " = " +
                                     Show(got) + ", want " + Show(values[i]));
                    }
                }
                ++counters.cross_cf_batches;
            } else if (dice < 4 && t == 0) {
                // Scratch column family: create, fill, check, drop, while
                // the other threads keep writing.
                const std::string name = "scratch_" + std::to_string(round) + "_" + std::to_string(churn++);
                ColumnFamilyOptions o;
                o.write_buffer_size = 8 * 1024;
                o.compaction.style = rng() % 2 ? CompactionStyle::kUniversal : CompactionStyle::kLevel;
                ColumnFamilyHandle* scratch = db.CreateColumnFamily(name, o);
                const int n = 50 + static_cast<int>(rng() % 400);
                for (int i = 0; i < n; ++i) db.Put(wo, scratch, Key(i), name);
                if (rng() % 2) db.Flush();
                for (int i = 0; i < n; i += 7) {
                    if (db.Get({}, scratch, Key(i)) != name) failures.Add("scratch column family " + name + " lost " + Key(i));
                }
                db.DropColumnFamily(scratch);
                ++counters.cf_churn;
            } else if (dice < 37) {
                const int k = own_key();
                std::string v = new_value(k);
                if (rng() % 4 == 0) {
                    // An entity whose default column is the value.
                    const WideColumns cols = {{"", v}, {"len", std::to_string(v.size())}};
                    db.PutEntity(wo, cf, Key(k), cols);
                    if (const auto got = db.GetEntity({}, cf, Key(k)); got != cols) {
                        failures.Add("GetEntity(" + Key(k) + ") after PutEntity: " +
                                     (got ? std::to_string(got->size()) + " columns" : std::string("none")));
                    }
                } else {
                    db.Put(wo, cf, Key(k), v);
                }
                model[static_cast<size_t>(k)] = std::move(v);
                ++counters.puts;
            } else if (dice < 45) {
                // Merge: append a short operand. Long chains are reset by
                // the puts and deletes above.
                const int k = own_key();
                const std::string op = "m" + std::to_string(counter++) + "k" + std::to_string(k);
                auto& cur = model[static_cast<size_t>(k)];
                db.Merge(wo, cf, Key(k), op);
                cur = cur ? *cur + "," + op : op;
                ++counters.merges;
            } else if (dice < 57) {
                const int k = own_key();
                db.Delete(wo, cf, Key(k));
                model[static_cast<size_t>(k)].reset();
                ++counters.deletes;
                if (rng() % 2 == 0) {
                    // A SingleDelete key: put it if it is gone, else
                    // single-delete it.
                    auto& live = g_single_delete_models[static_cast<size_t>(t)];
                    const int n = static_cast<int>(rng() % kSingleDeleteKeys);
                    const std::string sk = SingleDeleteKey(t, n);
                    std::optional<std::string> want;
                    if (auto it = live.find(n); it != live.end()) {
                        db.SingleDelete(wo, sk);
                        live.erase(it);
                        ++counters.single_deletes;
                    } else {
                        want = new_value(n);
                        db.Put(wo, sk, *want);
                        live.emplace(n, *want);
                        ++counters.puts;
                    }
                    if (const auto got = db.Get({}, sk); got != want) {
                        failures.Add("Get(" + sk + ") = " + Show(got) + ", want " + Show(want));
                    }
                }
            } else if (dice < 60) {
                // [begin, end) inside one owned block (end may be the next
                // block's first key: it is exclusive).
                const int base = own_block() * kBlock;
                const int a = static_cast<int>(rng() % kBlock);
                const int b = a + 1 + static_cast<int>(rng() % static_cast<uint64_t>(kBlock - a));
                const auto [begin, end] = KeyIndexRange(base + a, base + b);
                if (rng() % 4 == 0) {
                    // Same effect for readers without snapshots, which is
                    // all the checks below use for these keys.
                    db.DeleteFilesInRange(cf, begin, end);
                } else {
                    db.DeleteRange(wo, cf, begin, end);
                }
                for (int k = base + a; k < base + b && k < c.keys; ++k) model[static_cast<size_t>(k)].reset();
                ++counters.range_deletes;
            } else if (dice < 66) {
                std::vector<std::string> keys;
                for (int i = 0; i < 8; ++i) keys.push_back(Key(own_key()));
                const std::vector<std::string_view> views(keys.begin(), keys.end());
                const auto got = db.MultiGet({}, cf, views);
                for (size_t i = 0; i < keys.size(); ++i) {
                    const auto& want = model[static_cast<size_t>(std::stoi(keys[i].substr(1)))];
                    if (got[i] != want) failures.Add("MultiGet(" + keys[i] + ") = " + Show(got[i]) + ", want " + Show(want));
                }
                ++counters.multi_gets;
            } else if (dice < 80) {
                const int k = own_key();
                ReadOptions ro;
                ro.fill_cache = rng() % 4 != 0;
                const auto got = db.Get(ro, cf, Key(k));
                if (got != model[static_cast<size_t>(k)]) {
                    failures.Add("Get(" + Key(k) + ") = " + Show(got) + ", want " +
                                 Show(model[static_cast<size_t>(k)]));
                }
                ++counters.gets;
            } else if (dice < 83) {
                // Transaction on keys of one owned block: read each with
                // GetForUpdate (must see the model plus its own earlier
                // writes), write, check Get and a bounded iterator, commit.
                // Nobody else writes these keys, so it must commit.
                const int base = own_block() * kBlock;
                const int limit = std::min(base + kBlock, c.keys);
                auto txn = db.BeginTransaction(wo);
                std::map<int, std::optional<std::string>> after;
                auto current = [&](int k) {
                    auto it = after.find(k);
                    return it != after.end() ? it->second : model[static_cast<size_t>(k)];
                };
                const int n = 1 + static_cast<int>(rng() % 5);
                for (int i = 0; i < n; ++i) {
                    const int k = base + static_cast<int>(rng() % static_cast<uint64_t>(limit - base));
                    const auto got = txn->GetForUpdate({}, cf, Key(k));
                    if (got != current(k)) {
                        failures.Add("txn GetForUpdate(" + Key(k) + ") = " + Show(got) + ", want " + Show(current(k)));
                    }
                    switch (rng() % 3) {
                        case 0: {
                            std::string v = new_value(k);
                            txn->Put(cf, Key(k), v);
                            after[k] = std::move(v);
                            break;
                        }
                        case 1: {
                            const std::string op = "x" + std::to_string(counter++);
                            const auto cur = current(k);
                            txn->Merge(cf, Key(k), op);
                            after[k] = cur ? *cur + "," + op : op;
                            break;
                        }
                        default:
                            txn->Delete(cf, Key(k));
                            after[k].reset();
                    }
                }
                ReadOptions ro;
                std::tie(ro.lower_bound, ro.upper_bound) = KeyIndexRange(base, limit);
                auto it = txn->NewIterator(ro, cf);
                // In key index order (the database's order may be reverse).
                std::vector<std::pair<int, std::string>> seen;
                for (it->SeekToFirst(); it->Valid(); it->Next()) {
                    seen.emplace_back(std::stoi(std::string(it->key().substr(1))), std::string(it->value()));
                }
                if (g_reverse) std::reverse(seen.begin(), seen.end());
                int expect = base;
                for (const auto& [k, value] : seen) {
                    if (k < expect) failures.Add("txn iterator out of order at " + Key(k));
                    for (; expect < k; ++expect) {
                        if (current(expect)) failures.Add("txn iterator skipped " + Key(expect));
                    }
                    if (current(k) != value) {
                        failures.Add("txn iterator " + Key(k) + " = " + Show(value) + ", want " + Show(current(k)));
                    }
                    expect = k + 1;
                }
                for (; expect < limit; ++expect) {
                    if (current(expect)) failures.Add("txn iterator ended before " + Key(expect));
                }
                try {
                    txn->Commit();
                    for (auto& [k, v] : after) model[static_cast<size_t>(k)] = std::move(v);
                } catch (const TransactionConflict& e) {
                    failures.Add(std::string("unexpected conflict: ") + e.what());
                }
                ++counters.transactions;
            } else if (dice < 85) {
                // Increment a shared counter; retry on conflicts.
                const std::string key = CounterKey(static_cast<int>(rng() % kCounters));
                auto txn = db.BeginTransaction(wo);
                for (int attempt = 0;; ++attempt) {
                    const auto cur = txn->GetForUpdate({}, key);
                    txn->Put(key, std::to_string((cur ? std::stoull(*cur) : 0) + 1));
                    try {
                        txn->Commit();
                        ++counters.increments;
                        break;
                    } catch (const TransactionConflict&) {
                        ++counters.conflicts;
                        if (attempt > 1000) {
                            failures.Add("counter increment kept conflicting");
                            break;
                        }
                    }
                }
            } else if (dice < 95) {
                // Scan up to 30 entries from a random key in a random direction.
                // Every owned key in the covered range must show up with the
                // model's value, and nothing owned that the model lacks.
                const int start = static_cast<int>(rng() % static_cast<uint64_t>(c.keys));
                const bool forward = rng() % 2 == 0;
                std::unique_ptr<DBIterator> it;
                if (kept[ci] && rng() % 2 == 0) {
                    it = std::move(kept[ci]);
                    it->Refresh();
                    ++counters.refreshes;
                } else {
                    it = db.NewIterator(OwnedKeysOnly(), cf);
                }
                if (forward) {
                    it->Seek(Key(start));
                } else {
                    it->SeekForPrev(Key(start));
                }
                int expect = start;  // next owned key index we should meet
                // The direction in key indexes: the database's order may be reverse.
                const bool ascending = forward != g_reverse;
                auto step_expect = [&](int k) {
                    // Owned keys strictly between `expect` and k must be absent.
                    if (ascending) {
                        for (int j = expect; j < k; ++j) {
                            if (Owner(j, c.threads) == t && model[static_cast<size_t>(j)]) {
                                failures.Add("scan skipped " + Key(j));
                            }
                        }
                        expect = k + 1;
                    } else {
                        for (int j = expect; j > k; --j) {
                            if (Owner(j, c.threads) == t && model[static_cast<size_t>(j)]) {
                                failures.Add("reverse scan skipped " + Key(j));
                            }
                        }
                        expect = k - 1;
                    }
                };
                std::string prev;
                for (int n = 0; n < 30 && it->Valid(); ++n) {
                    const std::string key(it->key());
                    if (!prev.empty() && (forward ? !KeyLess(prev, key) : !KeyLess(key, prev))) {
                        failures.Add("scan out of order: " + prev + " then " + key);
                    }
                    prev = key;
                    const int k = std::stoi(key.substr(1));
                    step_expect(k);
                    if (owned(key) >= 0) {
                        if (model[static_cast<size_t>(k)] != std::string(it->value())) {
                            failures.Add("scan " + key + " = " + Show(std::string(it->value())) + ", want " +
                                         Show(model[static_cast<size_t>(k)]));
                        }
                    }
                    if (forward) it->Next(); else it->Prev();
                }
                if (!it->Valid()) step_expect(ascending ? c.keys : -1);
                ++counters.scans;
                if (rng() % 2 == 0) kept[ci] = std::move(it);
            } else if (dice < 99) {
                // Snapshot isolation: remember some values, overwrite them,
                // and read them back through the snapshot.
                auto snap = db.GetSnapshot();
                std::vector<std::pair<int, std::optional<std::string>>> before;
                for (int i = 0; i < 5; ++i) {
                    const int k = own_key();
                    before.emplace_back(k, model[static_cast<size_t>(k)]);
                }
                std::set<std::pair<std::string, std::string>> written;  // for the change feed
                for (const auto& [k, old] : before) {
                    std::string v = new_value(k);
                    db.Put(wo, cf, Key(k), v);
                    written.emplace(Key(k), v);
                    model[static_cast<size_t>(k)] = std::move(v);
                    ++counters.puts;
                }
                if (c.seed % 4 == 3) {
                    // Change feed: in order, and with every one of those puts.
                    SequenceNumber since = snap->sequence() + 1;
                    const SequenceNumber end = db.LastSequence();
                    while (!written.empty() && since <= end) {
                        const auto updates = db.GetUpdatesSince(since, 2000);
                        if (updates.empty()) break;
                        for (const auto& u : updates) {
                            if (u.sequence < since) failures.Add("change feed out of order at " + std::to_string(u.sequence));
                            since = u.sequence + 1;
                            if (u.column_family == cf->id() && u.type == ValueType::kTypeValue) written.erase({u.key, u.value});
                        }
                    }
                    if (!written.empty()) failures.Add("change feed lacks a put of " + written.begin()->first);
                    ++counters.feed_checks;
                }
                ReadOptions ro;
                ro.snapshot = snap->sequence();
                // Duplicate keys in `before`: the first entry holds the
                // snapshot value.
                std::map<int, std::optional<std::string>> want;
                for (const auto& [k, old] : before) want.emplace(k, old);
                for (const auto& [k, old] : want) {
                    const auto got = db.Get(ro, cf, Key(k));
                    if (got != old) {
                        failures.Add("snapshot Get(" + Key(k) + ") = " + Show(got) + ", want " + Show(old));
                    }
                }
                ++counters.snapshot_reads;
            } else if (t == 0 && rng() % 20 == 0) {
                const int a = static_cast<int>(rng() % static_cast<uint64_t>(c.keys));
                std::string begin = Key(a);
                std::string end = Key(a + c.keys / 10);
                if (g_reverse) std::swap(begin, end);
                const std::vector<LiveTableInfo> tables = db.GetLiveTables(cf);
                if (rng() % 2 == 0 && !tables.empty()) {
                    // A random table one level down. Refusals (a level in
                    // between holds its keys, FIFO) are part of the contract.
                    const LiveTableInfo& pick = tables[rng() % tables.size()];
                    try {
                        db.CompactFiles({pick.number}, std::min(pick.level + 1, 6), cf);
                    } catch (const std::invalid_argument&) {
                    }
                } else {
                    db.CompactRange(cf, begin, end);
                }
                ++counters.compactions;
            }
        } catch (const std::exception& e) {
            failures.Add(std::string("exception: ") + e.what());
        }
    }
}

void VerifyColumnFamily(DB& db, ColumnFamilyHandle* cf, const Model& model, Failures& failures);

void VerifyAll(DB& db, const std::vector<ColumnFamilyHandle*>& cfs, const std::vector<Model>& models,
               Failures& failures, const Counters& counters) {
    for (size_t i = 0; i < cfs.size(); ++i) VerifyColumnFamily(db, cfs[i], models[i], failures);
    // SingleDelete keys: point reads and one scan over all of them.
    std::map<std::string, std::string> single_deletes;
    for (size_t t = 0; t < g_single_delete_models.size(); ++t) {
        for (int n = 0; n < kSingleDeleteKeys; ++n) {
            const std::string sk = SingleDeleteKey(static_cast<int>(t), n);
            const auto& live = g_single_delete_models[t];
            const auto it = live.find(n);
            const std::optional<std::string> want =
                    it == live.end() ? std::nullopt : std::optional<std::string>(it->second);
            if (want) single_deletes.emplace(sk, *want);
            if (const auto got = db.Get({}, sk); got != want) {
                failures.Add("verify Get(" + sk + ") = " + Show(got) + ", want " + Show(want));
            }
        }
    }
    const ReadOptions sd_range = PrefixRange('s');
    std::map<std::string, std::string> scanned;
    auto sd_it = db.NewIterator(sd_range);
    for (sd_it->SeekToFirst(); sd_it->Valid(); sd_it->Next()) scanned.emplace(sd_it->key(), sd_it->value());
    if (scanned != single_deletes) {
        failures.Add("scan of SingleDelete keys: " + std::to_string(scanned.size()) + " keys, want " +
                     std::to_string(single_deletes.size()));
    }
    uint64_t sum = 0;
    for (int i = 0; i < kCounters; ++i) {
        if (auto v = db.Get({}, CounterKey(i))) sum += std::stoull(*v);
    }
    if (sum != counters.increments.load()) {
        failures.Add("counters add up to " + std::to_string(sum) + ", want " +
                     std::to_string(counters.increments.load()));
    }
}

void VerifyColumnFamily(DB& db, ColumnFamilyHandle* cf, const Model& model, Failures& failures) {
    const std::string where = " in " + cf->name();
    for (size_t k = 0; k < model.size(); ++k) {
        const auto got = db.Get({}, cf, Key(static_cast<int>(k)));
        if (got != model[k]) failures.Add("verify Get(" + Key(static_cast<int>(k)) + ")" + where + " = " + Show(got) +
                                          ", want " + Show(model[k]));
    }
    std::map<std::string, std::string, decltype(&KeyLess)> expected(&KeyLess);
    for (size_t k = 0; k < model.size(); ++k) {
        if (model[k]) expected.emplace(Key(static_cast<int>(k)), *model[k]);
    }
    auto it = db.NewIterator(OwnedKeysOnly(), cf);
    auto e = expected.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++e) {
        if (e == expected.end() || e->first != it->key() || e->second != it->value()) {
            failures.Add("forward scan diverges at " + std::string(it->key()) + where);
            return;
        }
    }
    if (e != expected.end()) failures.Add("forward scan ended early before " + e->first);
    auto r = expected.rbegin();
    for (it->SeekToLast(); it->Valid(); it->Prev(), ++r) {
        if (r == expected.rend() || r->first != it->key() || r->second != it->value()) {
            failures.Add("reverse scan diverges at " + std::string(it->key()) + where);
            return;
        }
    }
    if (r != expected.rend()) failures.Add("reverse scan ended early before " + r->first);
}

int RunStress(const Config& c) {
    g_reverse = c.seed % 7 == 6;
    std::vector<sstable::CompressionType> codecs;
    for (auto t : {sstable::CompressionType::kNone, sstable::CompressionType::kSnappy,
                   sstable::CompressionType::kZstd}) {
        if (sstable::CompressionSupported(t)) codecs.push_back(t);
    }
    fs::path dir = c.db;
    const bool temp_dir = dir.empty();
    if (temp_dir) {
        dir = fs::temp_directory_path() / ("db_stress_" + std::to_string(io::ProcessId()));
    }
    fs::remove_all(dir);

    std::vector<Model> models(static_cast<size_t>(c.column_families), Model(static_cast<size_t>(c.keys)));
    g_single_delete_models.assign(static_cast<size_t>(c.threads), {});
    Failures failures;
    Counters counters;
    const auto round_time = std::chrono::duration<double>(c.seconds / c.rounds);
    std::mt19937_64 rng(c.seed);
    std::string summary;
    const auto start = std::chrono::steady_clock::now();
    for (int round = 0; round < c.rounds && !failures.failed(); ++round) {
        const auto codec = codecs[rng() % codecs.size()];
        Options o = MakeOptions(c, codec);
        o.create_missing_column_families = true;
        // Every sixth seed keeps level 1-2 tables in one tier, level 3+ in another.
        if (c.seed % 6 == 5) o.db_paths = {{dir / "warm", 1}, {dir / "cold", 3}};
        // A shared memtable budget below the column families' own sizes, stalling.
        if (c.seed % 4 == 2) o.write_buffer_manager = std::make_shared<WriteBufferManager>(c.write_buffer_size * 2, true);
        auto db = DB::Open(o, dir, MakeDescriptors(c, o));
        std::vector<ColumnFamilyHandle*> cfs;
        for (int i = 0; i < c.column_families; ++i) cfs.push_back(db->GetColumnFamily(CfName(i)));
        if (db->GetColumnFamilies().size() != cfs.size()) {
            failures.Add("reopened with " + std::to_string(db->GetColumnFamilies().size()) +
                         " column families (scratch ones survived a drop?)");
        }
        VerifyAll(*db, cfs, models, failures, counters);  // what the previous round left
        const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::duration_cast<std::chrono::nanoseconds>(round_time);
        std::vector<std::thread> threads;
        for (int t = 0; t < c.threads; ++t) {
            threads.emplace_back(Worker, std::ref(*db), std::cref(c), t, std::cref(cfs), std::ref(models),
                                 std::ref(failures), std::ref(counters), deadline, static_cast<uint64_t>(round));
        }
        for (auto& th : threads) th.join();
        db->WaitForBackgroundWork();
        VerifyAll(*db, cfs, models, failures, counters);
        try {
            db->VerifyChecksums();
        } catch (const std::exception& e) {
            failures.Add(std::string("VerifyChecksums: ") + e.what());
        }
        const auto cs = db->GetCompactionStats();
        const auto ss = db->GetWriteStallStats();
        const auto bc = db->GetBlockCacheStats();
        std::string levels;
        for (ColumnFamilyHandle* h : cfs) levels += (levels.empty() ? "" : " | ") + db->LevelSummary(h);
        std::printf("round %d (%s): levels [%s] compactions %llu trivial_moves %llu stalls %llu/%llu "
                    "cache hit %.0f%%\n",
                    round, sstable::CompressionName(codec), levels.c_str(),
                    static_cast<unsigned long long>(cs.compactions), static_cast<unsigned long long>(cs.trivial_moves),
                    static_cast<unsigned long long>(ss.slowdowns), static_cast<unsigned long long>(ss.stops),
                    bc.hits + bc.misses ? 100.0 * static_cast<double>(bc.hits) / static_cast<double>(bc.hits + bc.misses)
                                        : 0.0);
        std::fflush(stdout);
    }
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    const uint64_t total = counters.puts + counters.merges + counters.deletes + counters.range_deletes + counters.gets +
                           counters.multi_gets + counters.scans + counters.snapshot_reads + counters.transactions +
                           counters.increments + counters.cross_cf_batches + counters.cf_churn;
    std::printf("%s: %llu ops in %.1fs (%.0f ops/s): %llu puts, %llu merges, %llu deletes (%llu single), %llu range deletes, %llu gets, "
                "%llu multigets, %llu scans (%llu refreshed), %llu snapshot checks (%llu with the change feed), %llu transactions, %llu counter increments "
                "(%llu conflicts retried), %llu compact ranges, %llu cross-column-family batches, %llu column families "
                "created and dropped\n",
                failures.failed() ? "FAILED" : "OK", static_cast<unsigned long long>(total), secs,
                static_cast<double>(total) / secs, static_cast<unsigned long long>(counters.puts.load()),
                static_cast<unsigned long long>(counters.merges.load()),
                static_cast<unsigned long long>(counters.deletes.load()),
                static_cast<unsigned long long>(counters.single_deletes.load()),
                static_cast<unsigned long long>(counters.range_deletes.load()),
                static_cast<unsigned long long>(counters.gets.load()),
                static_cast<unsigned long long>(counters.multi_gets.load()),
                static_cast<unsigned long long>(counters.scans.load()),
                static_cast<unsigned long long>(counters.refreshes.load()),
                static_cast<unsigned long long>(counters.snapshot_reads.load()),
                static_cast<unsigned long long>(counters.feed_checks.load()),
                static_cast<unsigned long long>(counters.transactions.load()),
                static_cast<unsigned long long>(counters.increments.load()),
                static_cast<unsigned long long>(counters.conflicts.load()),
                static_cast<unsigned long long>(counters.compactions.load()),
                static_cast<unsigned long long>(counters.cross_cf_batches.load()),
                static_cast<unsigned long long>(counters.cf_churn.load()));
    if (temp_dir && !failures.failed()) fs::remove_all(dir);
    if (failures.failed() && temp_dir) std::fprintf(stderr, "database kept in %s\n", dir.string().c_str());
    return failures.failed() ? 1 : 0;
}

// --mode=timestamps (and stress seeds with seed % 9 == 8): one column
// family ordered by sstable::BytewiseComparatorWithU64Ts. Every write takes
// the next value of a shared clock; thread t owns the keys with
// Owner(k) == t and keeps their whole history, so it can check its own keys
// as of any past time: Get, MultiGet, transactions and scans in both
// directions (values and timestamp()) while the other threads write (puts,
// merges, deletes, range deletes, batches, transactions), flush and compact
// (half the seeds with blob files, a third with the row cache), and
// thread 0 keeps raising full_history_ts_low to half the clock. Reads below
// the cutoff must throw. Each round reopens the database and checks every
// key at the current time, at the cutoff and in between.
namespace ts_stress {

struct Op {
    uint64_t ts;
    enum Kind : uint8_t { kPut, kDelete, kMerge } kind;
    std::string value;
};
using History = std::map<int, std::vector<Op>>;  // by key index, oldest first

// The key as of `ts`: its value and the timestamp of its newest write <= ts.
std::optional<std::pair<std::string, uint64_t>> ValueAt(const std::vector<Op>& ops, uint64_t ts) {
    std::optional<std::string> value;
    uint64_t newest = 0;
    for (const Op& op : ops) {
        if (op.ts > ts) break;
        newest = op.ts;
        if (op.kind == Op::kPut) value = op.value;
        else if (op.kind == Op::kDelete) value.reset();
        else value = value ? *value + "," + op.value : op.value;
    }
    if (!value) return std::nullopt;
    return std::make_pair(*value, newest);
}

// Folds what lies below `low` into one op (reads never go there), so
// histories stay small.
void Trim(History& h, uint64_t low) {
    for (auto& [k, ops] : h) {
        size_t below = 0;
        while (below < ops.size() && ops[below].ts < low) ++below;
        if (below < 2) continue;
        const uint64_t ts = ops[below - 1].ts;
        const auto v = ValueAt(ops, ts);
        Op folded{ts, v ? Op::kPut : Op::kDelete, v ? v->first : std::string()};
        ops.erase(ops.begin(), ops.begin() + static_cast<std::ptrdiff_t>(below));
        ops.insert(ops.begin(), std::move(folded));
    }
}

ReadOptions At(uint64_t ts) {
    ReadOptions ro;
    ro.timestamp = ts;
    return ro;
}

std::string Where(uint64_t ts) { return " at ts " + std::to_string(ts); }

// Compares the owned keys (or all, for owner < 0) of a scan at `ts` with
// the histories, in both directions.
void CheckScan(DB& db, const std::vector<History>& histories, int owner, int threads, uint64_t ts, Failures& failures) {
    std::vector<std::tuple<std::string, std::string, uint64_t>> want;
    std::map<std::string, const std::vector<Op>*> keys;
    for (size_t t = 0; t < histories.size(); ++t) {
        if (owner >= 0 && static_cast<int>(t) != owner) continue;
        for (const auto& [k, ops] : histories[t]) keys.emplace(Key(k), &ops);
    }
    for (const auto& [key, ops] : keys) {
        if (auto v = ValueAt(*ops, ts)) want.emplace_back(key, v->first, v->second);
    }
    auto owned = [&](std::string_view key) {
        return owner < 0 || Owner(std::stoi(std::string(key.substr(1))), threads) == owner;
    };
    auto it = db.NewIterator(At(ts));
    size_t i = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        if (!owned(it->key())) continue;
        if (i >= want.size() || std::get<0>(want[i]) != it->key() || std::get<1>(want[i]) != it->value() ||
            std::get<2>(want[i]) != it->timestamp()) {
            failures.Add("timestamp scan diverges at " + std::string(it->key()) + " ts " + std::to_string(it->timestamp()) +
                         Where(ts) + " (want " + (i < want.size() ? std::get<0>(want[i]) : "<end>") + ")");
            return;
        }
        ++i;
    }
    if (i != want.size()) failures.Add("timestamp scan ended early before " + std::get<0>(want[i]) + Where(ts));
    i = want.size();
    for (it->SeekToLast(); it->Valid(); it->Prev()) {
        if (!owned(it->key())) continue;
        if (i == 0 || std::get<0>(want[i - 1]) != it->key() || std::get<1>(want[i - 1]) != it->value() ||
            std::get<2>(want[i - 1]) != it->timestamp()) {
            failures.Add("reverse timestamp scan diverges at " + std::string(it->key()) + Where(ts));
            return;
        }
        --i;
    }
    if (i != 0) failures.Add("reverse timestamp scan ended early" + Where(ts));
}

void Worker(DB& db, const Config& c, int t, History& history, std::atomic<uint64_t>& clock, std::atomic<uint64_t>& low,
            const std::vector<History>& histories, Failures& failures, Counters& counters,
            std::chrono::steady_clock::time_point deadline, uint64_t round) {
    std::mt19937_64 rng(c.seed * 1000003 + round * 101 + static_cast<uint64_t>(t));
    std::vector<int> mine;
    for (int k = 0; k < c.keys; ++k) {
        if (Owner(k, c.threads) == t) mine.push_back(k);
    }
    const std::string pad(static_cast<size_t>(std::max(c.value_size - 12, 0)), 'x');
    auto pick = [&] { return mine[rng() % mine.size()]; };
    auto write = [&](WriteBatch* batch) {
        const int k = pick();
        const uint64_t ts = ++clock;
        const auto dice = rng() % 10;
        Op op{ts, dice < 6 ? Op::kPut : dice < 8 ? Op::kDelete : Op::kMerge, {}};
        if (op.kind == Op::kPut) op.value = "v" + std::to_string(ts) + pad;
        if (op.kind == Op::kMerge) op.value = "m" + std::to_string(ts);
        if (batch) {
            if (op.kind == Op::kPut) batch->Put(nullptr, Key(k), ts, op.value);
            else if (op.kind == Op::kDelete) batch->Delete(nullptr, Key(k), ts);
            else batch->Merge(nullptr, Key(k), ts, op.value);
        } else if (op.kind == Op::kPut) {
            db.Put({}, Key(k), ts, op.value);
        } else if (op.kind == Op::kDelete) {
            db.Delete({}, Key(k), ts);
        } else {
            db.Merge({}, Key(k), ts, op.value);
        }
        (op.kind == Op::kPut ? counters.puts : op.kind == Op::kDelete ? counters.deletes : counters.merges)++;
        return std::make_pair(k, std::move(op));
    };
    // A read time at or above the cutoff, at most the clock (all own writes
    // up to it are done); nullopt-checked afterwards in case the cutoff rose.
    auto read_time = [&] {
        const uint64_t lo = std::max<uint64_t>(low.load(), 1);
        const uint64_t hi = std::max(clock.load(), lo);
        return rng() % 4 == 0 ? hi : lo + rng() % (hi - lo + 1);
    };
    auto stale = [&](uint64_t ts) { return ts < low.load(); };
    while (std::chrono::steady_clock::now() < deadline && !failures.failed()) {
        const auto dice = rng() % 100;
        try {
            if (dice < 50) {
                auto [k, op] = write(nullptr);
                history[k].push_back(std::move(op));
            } else if (dice < 55) {
                // A batch of own keys; same-key writes keep their order.
                WriteBatch batch;
                std::vector<std::pair<int, Op>> ops;
                for (int n = 0; n < 4; ++n) ops.push_back(write(&batch));
                db.Write({}, batch);
                for (auto& [k, op] : ops) history[k].push_back(std::move(op));
            } else if (dice < 58) {
                // A range of own keys (inside one ownership block), deleted
                // as of the next clock value.
                const int k = pick();
                const int block = k - k % kBlock;
                const int a = block + static_cast<int>(rng() % kBlock);
                const int b = std::min(block + kBlock, a + 1 + static_cast<int>(rng() % 6));
                const uint64_t ts = ++clock;
                db.DeleteRange({}, Key(a), Key(b), ts);
                counters.range_deletes++;
                for (int d = a; d < b; ++d) {
                    if (d < c.keys) history[d].push_back(Op{ts, Op::kDelete, {}});
                }
            } else if (dice < 61) {
                // A transaction over own keys: reads as of now, writes at the
                // next clock value. Nobody else writes them, so it must
                // commit.
                auto txn = db.BeginTransaction();
                const uint64_t read_ts = std::max(clock.load(), low.load());
                txn->SetReadTimestamp(read_ts);
                std::vector<std::pair<int, Op>> ops;
                for (int n = 0; n < 2; ++n) {
                    const int k = pick();
                    const auto got = txn->GetForUpdate({}, Key(k));
                    if (n == 0 && !stale(read_ts)) {
                        const auto h = history.find(k);
                        const auto want = h == history.end() ? std::nullopt : ValueAt(h->second, read_ts);
                        if (got.has_value() != want.has_value() || (got && *got != want->first)) {
                            failures.Add("transaction GetForUpdate " + Key(k) + Where(read_ts) + ": " + Show(got));
                        }
                    }
                    if (rng() % 2 == 0) {
                        Op op{0, Op::kPut, "t" + std::to_string(read_ts) + pad};
                        txn->Put(Key(k), op.value);
                        ops.emplace_back(k, std::move(op));
                    } else {
                        Op op{0, Op::kMerge, "x" + std::to_string(read_ts)};
                        txn->Merge(Key(k), op.value);
                        ops.emplace_back(k, std::move(op));
                    }
                }
                const uint64_t commit_ts = ++clock;
                txn->SetCommitTimestamp(commit_ts);
                try {
                    txn->Commit();
                } catch (const TransactionConflict& e) {
                    failures.Add(std::string("unexpected transaction conflict: ") + e.what());
                    continue;
                }
                counters.transactions++;
                for (auto& [k, op] : ops) {
                    op.ts = commit_ts;
                    history[k].push_back(std::move(op));
                }
            } else if (dice < 80) {
                const int k = pick();
                const uint64_t ts = read_time();
                const auto got = db.Get(At(ts), Key(k));
                counters.gets++;
                if (stale(ts)) continue;
                const auto h = history.find(k);
                const auto want = h == history.end() ? std::nullopt : ValueAt(h->second, ts);
                if (got.has_value() != want.has_value() || (got && *got != want->first)) {
                    failures.Add("Get " + Key(k) + Where(ts) + ": " + Show(got) + " want " +
                                 Show(want ? std::optional(want->first) : std::nullopt));
                }
            } else if (dice < 88) {
                std::vector<std::string> keys;
                std::vector<int> idx;
                for (int n = 0; n < 8; ++n) idx.push_back(pick());
                for (int k : idx) keys.push_back(Key(k));
                std::vector<std::string_view> views(keys.begin(), keys.end());
                const uint64_t ts = read_time();
                const auto got = db.MultiGet(At(ts), views);
                counters.multi_gets++;
                if (stale(ts)) continue;
                for (size_t i = 0; i < idx.size(); ++i) {
                    const auto h = history.find(idx[i]);
                    const auto want = h == history.end() ? std::nullopt : ValueAt(h->second, ts);
                    if (got[i].has_value() != want.has_value() || (got[i] && *got[i] != want->first)) {
                        failures.Add("MultiGet " + keys[i] + Where(ts) + ": " + Show(got[i]));
                    }
                }
            } else if (dice < 92) {
                // Scans only check own keys; a scan racing a cutoff rise is
                // not checked (the histories are read-only for others, but
                // this thread's own is only changed by itself).
                const uint64_t ts = read_time();
                Failures local;
                std::vector<History> just_mine(histories.size());
                just_mine[static_cast<size_t>(t)] = history;
                CheckScan(db, just_mine, t, c.threads, ts, local);
                counters.scans++;
                if (local.failed() && !stale(ts)) failures.Add("scan of thread " + std::to_string(t) + " keys" + Where(ts));
            } else if (dice < 94) {
                // Below the cutoff must be refused.
                const uint64_t lo = low.load();
                if (lo > 1) {
                    bool threw = false;
                    try {
                        (void)db.Get(At(lo - 1), Key(pick()));
                    } catch (const std::invalid_argument&) {
                        threw = true;
                    }
                    if (!threw) failures.Add("read below full_history_ts_low " + std::to_string(lo) + " not refused");
                }
            } else if (dice < 96 && t == 0) {
                const uint64_t next = clock.load() / 2;
                if (next > low.load()) {
                    MutableColumnFamilyOptions m = db.GetColumnFamilyOptions(nullptr);
                    m.compaction.full_history_ts_low = next;
                    db.SetColumnFamilyOptions(nullptr, m);
                    low.store(next);
                }
            } else if (dice < 97) {
                const int a = pick();
                db.CompactRange(Key(a), Key(a + 64));
                counters.compactions++;
            }
        } catch (const std::invalid_argument& e) {
            // A read time the cutoff overtook while the read ran.
            if (dice >= 61 && dice < 92) continue;
            failures.Add(std::string("thread ") + std::to_string(t) + ": " + e.what());
        } catch (const std::exception& e) {
            failures.Add(std::string("thread ") + std::to_string(t) + ": " + e.what());
        }
    }
}

int Run(const Config& c) {
    fs::path dir = c.db;
    const bool temp_dir = dir.empty();
    if (temp_dir) dir = fs::temp_directory_path() / ("db_stress_ts_" + std::to_string(io::ProcessId()));
    fs::remove_all(dir);
    std::vector<History> histories(static_cast<size_t>(c.threads));
    std::atomic<uint64_t> clock{0}, low{0};
    Failures failures;
    Counters counters;
    const auto round_time = std::chrono::duration<double>(c.seconds / c.rounds);
    const auto start = std::chrono::steady_clock::now();
    for (int round = 0; round < c.rounds && !failures.failed(); ++round) {
        Options o = MakeOptions(c, sstable::DefaultCompression());
        o.comparator = sstable::BytewiseComparatorWithU64Ts();
        // Half the seeds keep values in blob files, with relocation.
        if (c.seed % 2 == 0) {
            o.blob.enable = true;
            o.blob.min_blob_size = static_cast<size_t>(std::max(c.value_size / 2, 1));
            o.blob.blob_file_size = 64 * 1024;
            o.blob.gc_age_cutoff = 0.5;
        }
        o.compaction.full_history_ts_low = low.load();
        auto db = DB::Open(o, dir);
        auto verify = [&] {
            for (uint64_t ts : {clock.load(), std::max<uint64_t>(low.load(), 1), (clock.load() + low.load()) / 2 + 1}) {
                if (ts >= low.load() && ts <= clock.load()) CheckScan(*db, histories, -1, c.threads, ts, failures);
            }
        };
        verify();  // what the previous round left, after a reopen
        const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::duration_cast<std::chrono::nanoseconds>(round_time);
        std::vector<std::thread> threads;
        for (int t = 0; t < c.threads; ++t) {
            threads.emplace_back(Worker, std::ref(*db), std::cref(c), t, std::ref(histories[static_cast<size_t>(t)]),
                                 std::ref(clock), std::ref(low), std::cref(histories), std::ref(failures),
                                 std::ref(counters), deadline, static_cast<uint64_t>(round));
        }
        for (auto& th : threads) th.join();
        db->WaitForBackgroundWork();
        verify();
        db->CompactRange(std::nullopt, std::nullopt);
        verify();
        try {
            db->VerifyChecksums();
        } catch (const std::exception& e) {
            failures.Add(std::string("VerifyChecksums: ") + e.what());
        }
        for (auto& h : histories) Trim(h, low.load());
        std::printf("timestamps round %d: levels [%s] clock %llu full_history_ts_low %llu\n", round,
                    db->LevelSummary(nullptr).c_str(), static_cast<unsigned long long>(clock.load()),
                    static_cast<unsigned long long>(low.load()));
        std::fflush(stdout);
    }
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    std::printf("%s (timestamps): %llu puts, %llu merges, %llu deletes, %llu range deletes, %llu transactions, "
                "%llu gets, %llu multigets, %llu scans, %llu compact ranges in %.1fs\n",
                failures.failed() ? "FAILED" : "OK", static_cast<unsigned long long>(counters.puts.load()),
                static_cast<unsigned long long>(counters.merges.load()),
                static_cast<unsigned long long>(counters.deletes.load()),
                static_cast<unsigned long long>(counters.range_deletes.load()),
                static_cast<unsigned long long>(counters.transactions.load()),
                static_cast<unsigned long long>(counters.gets.load()),
                static_cast<unsigned long long>(counters.multi_gets.load()),
                static_cast<unsigned long long>(counters.scans.load()),
                static_cast<unsigned long long>(counters.compactions.load()), secs);
    if (temp_dir && !failures.failed()) fs::remove_all(dir);
    if (failures.failed() && temp_dir) std::fprintf(stderr, "database kept in %s\n", dir.string().c_str());
    return failures.failed() ? 1 : 0;
}

}  // namespace ts_stress

int RunCrashWriter(const Config& c, uint64_t start, uint64_t num_keys) {
    if (c.db.empty()) throw std::invalid_argument("--db is required in crash_writer mode");
    Options o = MakeOptions(c, sstable::DefaultCompression());
    o.write_buffer_size = 16 * 1024;  // flush and compact constantly
    o.compaction.target_file_size = 32 * 1024;
    o.compaction.max_bytes_for_level_base = 128 * 1024;
    // Every op goes to the default column family and, in the same atomic
    // batch, to "mirror" (universal style, blob files, smaller memtable: it flushes at
    // other times, so recovery has to replay each family from its own WAL
    // position). The crash test checks that the two always agree.
    o.create_missing_column_families = true;
    ColumnFamilyDescriptor mirror{"mirror", o.DefaultColumnFamilyOptions()};
    mirror.options.write_buffer_size = 10 * 1024;
    mirror.options.compaction.style = CompactionStyle::kUniversal;
    // Its larger values live in blob files: a crash may also cut a blob
    // file write short, or leave one no table points to.
    mirror.options.blob.enable = true;
    mirror.options.blob.min_blob_size = 16;
    mirror.options.blob.blob_file_size = 32 * 1024;
    mirror.options.blob.gc_age_cutoff = 0.5;
    mirror.options.blob.gc_force_threshold = 0.4;
    auto db = DB::Open(o, c.db, {{std::string(kDefaultColumnFamilyName), o.DefaultColumnFamilyOptions()}, mirror});
    ColumnFamilyHandle* mirror_cf = db->GetColumnFamily("mirror");
    const WriteOptions wo{.sync = c.sync};
    for (uint64_t i = start;; ++i) {
        const crash_ops::Op op = crash_ops::OpAt(c.seed, i, num_keys);
        WriteBatch batch;
        if (op.value) {
            batch.Put(op.key, *op.value);
            batch.Put(mirror_cf, op.key, *op.value);
        } else {
            batch.Delete(op.key);
            batch.Delete(mirror_cf, op.key);
        }
        db->Write(wo, batch);
        // Unbuffered: the line must be out the moment the op is acknowledged.
        const std::string line = std::to_string(i) + "\n";
        if (std::fwrite(line.data(), 1, line.size(), stdout) != line.size() || std::fflush(stdout) != 0) return 1;
    }
}

}  // namespace

int main(int argc, char** argv) {
    try {
        Flags flags(argc, argv);
        if (flags.help()) {
            std::printf(
                    "db_stress [--mode=stress|timestamps|crash_writer] [--db=DIR] [--seconds=10] [--threads=4]\n"
                    "          [--keys=10000] [--rounds=3] [--value_size=100] [--seed=1]\n"
                    "          [--write_buffer_size=65536] [--cache_size=262144] [--background=true]\n"
                    "          [--sync=false] [--column_families=3] [--universal=true]\n"
                    "          [--start=0 (crash_writer)]\n");
            return 0;
        }
        Config c;
        const std::string mode = flags.Str("mode", "stress");
        c.db = flags.Str("db", "");
        c.seconds = static_cast<double>(flags.Int("seconds", 10));
        c.threads = static_cast<int>(flags.Int("threads", 4));
        c.keys = static_cast<int>(flags.Int("keys", 10000));
        c.rounds = static_cast<int>(flags.Int("rounds", 3));
        c.value_size = static_cast<int>(flags.Int("value_size", 100));
        c.seed = static_cast<uint64_t>(flags.Int("seed", 1));
        c.write_buffer_size = static_cast<size_t>(flags.Int("write_buffer_size", 64 * 1024));
        c.cache_size = static_cast<size_t>(flags.Int("cache_size", 256 * 1024));
        c.background = flags.Bool("background", true);
        c.sync = flags.Bool("sync", false);
        c.column_families = static_cast<int>(flags.Int("column_families", 3));
        c.universal = flags.Bool("universal", true);
        c.index_partition_size = flags.Int("index_partition_size", -1);
        const auto start = static_cast<uint64_t>(flags.Int("start", 0));
        const auto crash_keys = static_cast<uint64_t>(flags.Int("crash_keys", 2000));
        flags.CheckAllUsed();
        if (c.threads < 1 || c.keys < c.threads * kBlock || c.rounds < 1 || c.seconds <= 0 || c.column_families < 1) {
            throw std::invalid_argument(
                    "need threads >= 1, keys >= 16 * threads, rounds >= 1, seconds > 0, column_families >= 1");
        }
        if (mode == "timestamps" || (mode == "stress" && c.seed % 9 == 8)) return ts_stress::Run(c);
        if (mode == "stress") return RunStress(c);
        if (mode == "crash_writer") return RunCrashWriter(c, start, crash_keys);
        throw std::invalid_argument("unknown --mode " + mode);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "db_stress: %s\n", e.what());
        return 2;
    }
}
