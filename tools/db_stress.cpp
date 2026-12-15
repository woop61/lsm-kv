// db_stress: concurrent randomized operations checked against an exact model.
//
//   db_stress [--mode=stress] [--seconds=10] [--threads=4] [--keys=10000] ...
//   db_stress --mode=crash_writer --db=DIR [--seed=1] [--start=0]
//
// Stress mode: keys come in blocks of kBlock consecutive keys, and each
// thread owns the blocks b with b % threads == thread, so a thread's private
// model of its keys is exact even while other threads write. Threads mix
// puts, merges (string append), deletes, range deletes (inside one owned block), point reads,
// MultiGets, scans (in both directions), snapshot reads and transactions,
// and verify every result they get. Transactions are of two kinds: a
// read-modify-write of keys in one owned block (which must always commit,
// and whose iterator must show its own writes), and increments of a few
// shared counters ("zc0".."zc7", outside the owned key space) that race
// with every other thread, retry on conflicts, and must add up exactly.
// Thread 0 also
// compacts now and then. The run is split into rounds; between rounds the
// whole database is verified (Get on every key, a forward and a reverse
// full scan), closed, and reopened, sometimes with a different compression
// codec. Exits 1 on the first mismatches, after printing them.
//
// Crash writer mode: applies crash_ops::OpAt(seed, i) for i = start, ...
// forever and prints "i" on stdout after each one returns. Used by the
// crash test (tests/test_crash.cpp), which SIGKILLs it at random times.

#include "engine/db.hpp"
#include "engine/transaction.hpp"
#include "table/compression.hpp"
#include "crash_ops.hpp"
#include "flags.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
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
    std::atomic<uint64_t> puts{0}, merges{0}, deletes{0}, range_deletes{0}, gets{0}, multi_gets{0}, scans{0},
            snapshot_reads{0}, compactions{0}, transactions{0}, increments{0}, conflicts{0};
};

// Keys per ownership block (see the file comment).
constexpr int kBlock = 16;

int Owner(int k, int threads) { return (k / kBlock) % threads; }

// Shared counters, incremented by transactions from every thread.
constexpr int kCounters = 8;
std::string CounterKey(int i) { return "zc" + std::to_string(i); }

// Iterators over the owned keys only ("k..."), not the counters.
ReadOptions OwnedKeysOnly() {
    ReadOptions ro;
    ro.lower_bound = "k";
    ro.upper_bound = "l";
    return ro;
}

// The state of all keys: model[k] is the value of Key(k). Thread t only
// touches entries with Owner(k) == t while workers run.
using Model = std::vector<std::optional<std::string>>;

Options MakeOptions(const Config& c, sstable::CompressionType codec) {
    Options o;
    o.write_buffer_size = c.write_buffer_size;
    o.block_cache_size = c.cache_size;
    o.use_background_thread = c.background;
    o.table_options.compression = codec;
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    o.table_options.block_size = 1024;
    o.table_options.sync = c.sync;
    o.compaction.target_file_size = 4 * c.write_buffer_size;
    o.compaction.max_bytes_for_level_base = 4 * c.write_buffer_size;
    return o;
}

void Worker(DB& db, const Config& c, int t, Model& model, Failures& failures, Counters& counters,
            std::chrono::steady_clock::time_point deadline, uint64_t round) {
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

    while (std::chrono::steady_clock::now() < deadline && !failures.failed()) {
        const uint64_t dice = rng() % 100;
        try {
            if (dice < 37) {
                const int k = own_key();
                std::string v = new_value(k);
                db.Put(wo, Key(k), v);
                model[static_cast<size_t>(k)] = std::move(v);
                ++counters.puts;
            } else if (dice < 45) {
                // Merge: append a short operand. Long chains are reset by
                // the puts and deletes above.
                const int k = own_key();
                const std::string op = "m" + std::to_string(counter++) + "k" + std::to_string(k);
                auto& cur = model[static_cast<size_t>(k)];
                db.Merge(wo, Key(k), op);
                cur = cur ? *cur + "," + op : op;
                ++counters.merges;
            } else if (dice < 57) {
                const int k = own_key();
                db.Delete(wo, Key(k));
                model[static_cast<size_t>(k)].reset();
                ++counters.deletes;
            } else if (dice < 60) {
                // [begin, end) inside one owned block (end may be the next
                // block's first key: it is exclusive).
                const int base = own_block() * kBlock;
                const int a = static_cast<int>(rng() % kBlock);
                const int b = a + 1 + static_cast<int>(rng() % static_cast<uint64_t>(kBlock - a));
                db.DeleteRange(wo, Key(base + a), Key(base + b));
                for (int k = base + a; k < base + b && k < c.keys; ++k) model[static_cast<size_t>(k)].reset();
                ++counters.range_deletes;
            } else if (dice < 66) {
                std::vector<std::string> keys;
                for (int i = 0; i < 8; ++i) keys.push_back(Key(own_key()));
                const std::vector<std::string_view> views(keys.begin(), keys.end());
                const auto got = db.MultiGet({}, views);
                for (size_t i = 0; i < keys.size(); ++i) {
                    const auto& want = model[static_cast<size_t>(std::stoi(keys[i].substr(1)))];
                    if (got[i] != want) failures.Add("MultiGet(" + keys[i] + ") = " + Show(got[i]) + ", want " + Show(want));
                }
                ++counters.multi_gets;
            } else if (dice < 80) {
                const int k = own_key();
                ReadOptions ro;
                ro.fill_cache = rng() % 4 != 0;
                const auto got = db.Get(ro, Key(k));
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
                    const auto got = txn->GetForUpdate({}, Key(k));
                    if (got != current(k)) {
                        failures.Add("txn GetForUpdate(" + Key(k) + ") = " + Show(got) + ", want " + Show(current(k)));
                    }
                    switch (rng() % 3) {
                        case 0: {
                            std::string v = new_value(k);
                            txn->Put(Key(k), v);
                            after[k] = std::move(v);
                            break;
                        }
                        case 1: {
                            const std::string op = "x" + std::to_string(counter++);
                            const auto cur = current(k);
                            txn->Merge(Key(k), op);
                            after[k] = cur ? *cur + "," + op : op;
                            break;
                        }
                        default:
                            txn->Delete(Key(k));
                            after[k].reset();
                    }
                }
                ReadOptions ro;
                ro.lower_bound = Key(base);
                ro.upper_bound = Key(limit);
                auto it = txn->NewIterator(ro);
                int expect = base;
                for (it->SeekToFirst(); it->Valid(); it->Next()) {
                    const int k = std::stoi(std::string(it->key().substr(1)));
                    for (; expect < k; ++expect) {
                        if (current(expect)) failures.Add("txn iterator skipped " + Key(expect));
                    }
                    if (current(k) != std::string(it->value())) {
                        failures.Add("txn iterator " + Key(k) + " = " + Show(std::string(it->value())) + ", want " +
                                     Show(current(k)));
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
                auto it = db.NewIterator(OwnedKeysOnly());
                if (forward) {
                    it->Seek(Key(start));
                } else {
                    it->SeekForPrev(Key(start));
                }
                int expect = start;  // next owned key index we should meet
                auto step_expect = [&](int k) {
                    // Owned keys strictly between `expect` and k must be absent.
                    if (forward) {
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
                    if (!prev.empty() && (forward ? key <= prev : key >= prev)) {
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
                if (!it->Valid()) step_expect(forward ? c.keys : -1);
                ++counters.scans;
            } else if (dice < 99) {
                // Snapshot isolation: remember some values, overwrite them,
                // and read them back through the snapshot.
                auto snap = db.GetSnapshot();
                std::vector<std::pair<int, std::optional<std::string>>> before;
                for (int i = 0; i < 5; ++i) {
                    const int k = own_key();
                    before.emplace_back(k, model[static_cast<size_t>(k)]);
                }
                for (const auto& [k, old] : before) {
                    std::string v = new_value(k);
                    db.Put(wo, Key(k), v);
                    model[static_cast<size_t>(k)] = std::move(v);
                    ++counters.puts;
                }
                ReadOptions ro;
                ro.snapshot = snap->sequence();
                // Duplicate keys in `before`: the first entry holds the
                // snapshot value.
                std::map<int, std::optional<std::string>> want;
                for (const auto& [k, old] : before) want.emplace(k, old);
                for (const auto& [k, old] : want) {
                    const auto got = db.Get(ro, Key(k));
                    if (got != old) {
                        failures.Add("snapshot Get(" + Key(k) + ") = " + Show(got) + ", want " + Show(old));
                    }
                }
                ++counters.snapshot_reads;
            } else if (t == 0 && rng() % 20 == 0) {
                const int a = static_cast<int>(rng() % static_cast<uint64_t>(c.keys));
                const std::string begin = Key(a);
                const std::string end = Key(a + c.keys / 10);
                db.CompactRange(begin, end);
                ++counters.compactions;
            }
        } catch (const std::exception& e) {
            failures.Add(std::string("exception: ") + e.what());
        }
    }
}

void VerifyAll(DB& db, const Model& model, Failures& failures, const Counters& counters) {
    uint64_t sum = 0;
    for (int i = 0; i < kCounters; ++i) {
        if (auto v = db.Get({}, CounterKey(i))) sum += std::stoull(*v);
    }
    if (sum != counters.increments.load()) {
        failures.Add("counters add up to " + std::to_string(sum) + ", want " +
                     std::to_string(counters.increments.load()));
    }
    for (size_t k = 0; k < model.size(); ++k) {
        const auto got = db.Get({}, Key(static_cast<int>(k)));
        if (got != model[k]) failures.Add("verify Get(" + Key(static_cast<int>(k)) + ") = " + Show(got) +
                                          ", want " + Show(model[k]));
    }
    std::map<std::string, std::string> expected;
    for (size_t k = 0; k < model.size(); ++k) {
        if (model[k]) expected.emplace(Key(static_cast<int>(k)), *model[k]);
    }
    auto it = db.NewIterator(OwnedKeysOnly());
    auto e = expected.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++e) {
        if (e == expected.end() || e->first != it->key() || e->second != it->value()) {
            failures.Add("forward scan diverges at " + std::string(it->key()));
            return;
        }
    }
    if (e != expected.end()) failures.Add("forward scan ended early before " + e->first);
    auto r = expected.rbegin();
    for (it->SeekToLast(); it->Valid(); it->Prev(), ++r) {
        if (r == expected.rend() || r->first != it->key() || r->second != it->value()) {
            failures.Add("reverse scan diverges at " + std::string(it->key()));
            return;
        }
    }
    if (r != expected.rend()) failures.Add("reverse scan ended early before " + r->first);
}

int RunStress(const Config& c) {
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

    Model model(static_cast<size_t>(c.keys));
    Failures failures;
    Counters counters;
    const auto round_time = std::chrono::duration<double>(c.seconds / c.rounds);
    std::mt19937_64 rng(c.seed);
    std::string summary;
    const auto start = std::chrono::steady_clock::now();
    for (int round = 0; round < c.rounds && !failures.failed(); ++round) {
        const auto codec = codecs[rng() % codecs.size()];
        auto db = DB::Open(MakeOptions(c, codec), dir);
        VerifyAll(*db, model, failures, counters);  // what the previous round left
        const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::duration_cast<std::chrono::nanoseconds>(round_time);
        std::vector<std::thread> threads;
        for (int t = 0; t < c.threads; ++t) {
            threads.emplace_back(Worker, std::ref(*db), std::cref(c), t, std::ref(model), std::ref(failures),
                                 std::ref(counters), deadline, static_cast<uint64_t>(round));
        }
        for (auto& th : threads) th.join();
        db->WaitForBackgroundWork();
        VerifyAll(*db, model, failures, counters);
        const auto cs = db->GetCompactionStats();
        const auto ss = db->GetWriteStallStats();
        const auto bc = db->GetBlockCacheStats();
        std::printf("round %d (%s): levels [%s] compactions %llu trivial_moves %llu stalls %llu/%llu "
                    "cache hit %.0f%%\n",
                    round, sstable::CompressionName(codec), db->LevelSummary().c_str(),
                    static_cast<unsigned long long>(cs.compactions), static_cast<unsigned long long>(cs.trivial_moves),
                    static_cast<unsigned long long>(ss.slowdowns), static_cast<unsigned long long>(ss.stops),
                    bc.hits + bc.misses ? 100.0 * static_cast<double>(bc.hits) / static_cast<double>(bc.hits + bc.misses)
                                        : 0.0);
        std::fflush(stdout);
    }
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    const uint64_t total = counters.puts + counters.merges + counters.deletes + counters.range_deletes + counters.gets +
                           counters.multi_gets + counters.scans + counters.snapshot_reads + counters.transactions +
                           counters.increments;
    std::printf("%s: %llu ops in %.1fs (%.0f ops/s): %llu puts, %llu merges, %llu deletes, %llu range deletes, %llu gets, "
                "%llu multigets, %llu scans, %llu snapshot checks, %llu transactions, %llu counter increments "
                "(%llu conflicts retried), %llu compact ranges\n",
                failures.failed() ? "FAILED" : "OK", static_cast<unsigned long long>(total), secs,
                static_cast<double>(total) / secs, static_cast<unsigned long long>(counters.puts.load()),
                static_cast<unsigned long long>(counters.merges.load()),
                static_cast<unsigned long long>(counters.deletes.load()),
                static_cast<unsigned long long>(counters.range_deletes.load()),
                static_cast<unsigned long long>(counters.gets.load()),
                static_cast<unsigned long long>(counters.multi_gets.load()),
                static_cast<unsigned long long>(counters.scans.load()),
                static_cast<unsigned long long>(counters.snapshot_reads.load()),
                static_cast<unsigned long long>(counters.transactions.load()),
                static_cast<unsigned long long>(counters.increments.load()),
                static_cast<unsigned long long>(counters.conflicts.load()),
                static_cast<unsigned long long>(counters.compactions.load()));
    if (temp_dir && !failures.failed()) fs::remove_all(dir);
    if (failures.failed() && temp_dir) std::fprintf(stderr, "database kept in %s\n", dir.string().c_str());
    return failures.failed() ? 1 : 0;
}

int RunCrashWriter(const Config& c, uint64_t start, uint64_t num_keys) {
    if (c.db.empty()) throw std::invalid_argument("--db is required in crash_writer mode");
    Options o = MakeOptions(c, sstable::DefaultCompression());
    o.write_buffer_size = 16 * 1024;  // flush and compact constantly
    o.compaction.target_file_size = 32 * 1024;
    o.compaction.max_bytes_for_level_base = 128 * 1024;
    auto db = DB::Open(o, c.db);
    const WriteOptions wo{.sync = c.sync};
    for (uint64_t i = start;; ++i) {
        const crash_ops::Op op = crash_ops::OpAt(c.seed, i, num_keys);
        if (op.value) {
            db->Put(wo, op.key, *op.value);
        } else {
            db->Delete(wo, op.key);
        }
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
                    "db_stress [--mode=stress|crash_writer] [--db=DIR] [--seconds=10] [--threads=4]\n"
                    "          [--keys=10000] [--rounds=3] [--value_size=100] [--seed=1]\n"
                    "          [--write_buffer_size=65536] [--cache_size=262144] [--background=true]\n"
                    "          [--sync=false] [--start=0 (crash_writer)]\n");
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
        const auto start = static_cast<uint64_t>(flags.Int("start", 0));
        const auto crash_keys = static_cast<uint64_t>(flags.Int("crash_keys", 2000));
        flags.CheckAllUsed();
        if (c.threads < 1 || c.keys < c.threads * kBlock || c.rounds < 1 || c.seconds <= 0) {
            throw std::invalid_argument("need threads >= 1, keys >= 16 * threads, rounds >= 1, seconds > 0");
        }
        if (mode == "stress") return RunStress(c);
        if (mode == "crash_writer") return RunCrashWriter(c, start, crash_keys);
        throw std::invalid_argument("unknown --mode " + mode);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "db_stress: %s\n", e.what());
        return 2;
    }
}
