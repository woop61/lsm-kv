// db_bench: throughput of the common access patterns.
//
//   db_bench [--benchmarks=fillseq,fillrandom,overwrite,readrandom,readseq,readreverse,seekrandom]
//            [--num=200000] [--reads=N] [--value_size=100] [--compression=default|none|snappy|zstd]
//            [--cache_size=8388608] [--write_buffer_size=4194304] [--threads=1] [--sync=false]
//            [--db=DIR] [--use_existing_db=false]
//
// fillseq and fillrandom start from an empty database; the other benchmarks
// use what the previous ones left. Values are half random, half repeated
// bytes, so they compress to about 50% like typical data. Keys are 16 bytes.

#include "engine/db.hpp"
#include "table/compression.hpp"
#include "flags.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "engine/posix_io.hpp"

namespace fs = std::filesystem;

namespace {

struct Config {
    fs::path db;
    std::vector<std::string> benchmarks;
    uint64_t num = 200000;
    uint64_t reads = 0;
    size_t value_size = 100;
    sstable::CompressionType compression = sstable::DefaultCompression();
    size_t cache_size = 8 * 1024 * 1024;
    size_t write_buffer_size = 4 * 1024 * 1024;
    int threads = 1;
    bool sync = false;
    bool use_existing_db = false;
};

std::string Key(uint64_t k) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%016llu", static_cast<unsigned long long>(k));
    return buf;
}

// A pool of half-compressible bytes values are cut from.
class ValueGenerator {
public:
    explicit ValueGenerator(size_t value_size) : value_size_(value_size) {
        std::mt19937 rng(301);
        while (data_.size() < std::max<size_t>(1 << 20, value_size * 4)) {
            std::string piece(100, '\0');
            for (size_t i = 0; i < 50; ++i) piece[i] = static_cast<char>(' ' + rng() % 95);
            for (size_t i = 50; i < 100; ++i) piece[i] = piece[i % 10];
            data_ += piece;
        }
    }
    std::string_view Next() {
        if (pos_ + value_size_ > data_.size()) pos_ = 0;
        std::string_view v(data_.data() + pos_, value_size_);
        pos_ += value_size_;
        return v;
    }

private:
    std::string data_;
    size_t value_size_;
    size_t pos_ = 0;
};

struct Result {
    uint64_t ops = 0;
    uint64_t bytes = 0;
    uint64_t found = 0;
};

class Benchmark {
public:
    explicit Benchmark(Config c) : c_(std::move(c)) {}

    void Run() {
        PrintHeader();
        for (const auto& name : c_.benchmarks) {
            const bool fresh = name == "fillseq" || name == "fillrandom";
            if (fresh || !db_) Open(fresh && !c_.use_existing_db);

            const auto stats_before = db_->GetBlockCacheStats();
            const auto start = std::chrono::steady_clock::now();
            Result r;
            if (name == "fillseq") {
                r = Fill(/*random=*/false, c_.num);
            } else if (name == "fillrandom") {
                r = Fill(/*random=*/true, c_.num);
            } else if (name == "overwrite") {
                r = Fill(/*random=*/true, c_.num);
            } else if (name == "readrandom") {
                r = Parallel([&](int t) { return ReadRandom(t); });
            } else if (name == "readseq") {
                r = Scan(/*forward=*/true);
            } else if (name == "readreverse") {
                r = Scan(/*forward=*/false);
            } else if (name == "seekrandom") {
                r = Parallel([&](int t) { return SeekRandom(t); });
            } else if (name == "compact") {
                db_->CompactRange(std::nullopt, std::nullopt);
                r.ops = 1;
            } else {
                std::fprintf(stderr, "unknown benchmark '%s'\n", name.c_str());
                continue;
            }
            const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
            Report(name, r, secs, stats_before);
        }
        db_.reset();
        if (temp_dir_) fs::remove_all(c_.db);
    }

private:
    void Open(bool destroy) {
        db_.reset();
        if (destroy) fs::remove_all(c_.db);
        Options o;
        o.write_buffer_size = c_.write_buffer_size;
        o.block_cache_size = c_.cache_size;
        o.table_options.compression = c_.compression;
        db_ = DB::Open(o, c_.db);
    }

    Result Fill(bool random, uint64_t n) {
        std::mt19937_64 rng(1000);
        ValueGenerator gen(c_.value_size);
        const WriteOptions wo{.sync = c_.sync};
        Result r;
        for (uint64_t i = 0; i < n; ++i) {
            const uint64_t k = random ? rng() % c_.num : i;
            const std::string key = Key(k);
            const auto value = gen.Next();
            db_->Put(wo, key, value);
            r.bytes += key.size() + value.size();
        }
        r.ops = n;
        return r;
    }

    template <typename F>
    Result Parallel(F f) {
        std::vector<Result> results(static_cast<size_t>(c_.threads));
        std::vector<std::thread> threads;
        for (int t = 0; t < c_.threads; ++t) {
            threads.emplace_back([&, t] { results[static_cast<size_t>(t)] = f(t); });
        }
        for (auto& th : threads) th.join();
        Result total;
        for (const auto& r : results) {
            total.ops += r.ops;
            total.bytes += r.bytes;
            total.found += r.found;
        }
        return total;
    }

    Result ReadRandom(int t) {
        std::mt19937_64 rng(2000 + static_cast<uint64_t>(t));
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num) / static_cast<uint64_t>(c_.threads);
        for (uint64_t i = 0; i < n; ++i) {
            const std::string key = Key(rng() % c_.num);
            if (auto v = db_->Get({}, key)) {
                ++r.found;
                r.bytes += key.size() + v->size();
            }
        }
        r.ops = n;
        return r;
    }

    Result SeekRandom(int t) {
        std::mt19937_64 rng(3000 + static_cast<uint64_t>(t));
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num) / static_cast<uint64_t>(c_.threads);
        auto it = db_->NewIterator({});
        for (uint64_t i = 0; i < n; ++i) {
            it->Seek(Key(rng() % c_.num));
            if (it->Valid()) {
                ++r.found;
                r.bytes += it->key().size() + it->value().size();
            }
        }
        r.ops = n;
        return r;
    }

    Result Scan(bool forward) {
        Result r;
        auto it = db_->NewIterator({});
        if (forward) {
            for (it->SeekToFirst(); it->Valid(); it->Next()) {
                ++r.ops;
                r.bytes += it->key().size() + it->value().size();
            }
        } else {
            for (it->SeekToLast(); it->Valid(); it->Prev()) {
                ++r.ops;
                r.bytes += it->key().size() + it->value().size();
            }
        }
        r.found = r.ops;
        return r;
    }

    void Report(const std::string& name, const Result& r, double secs, const sstable::BlockCacheStats& before) {
        std::ostringstream extra;
        if (name == "readrandom" || name == "seekrandom") {
            extra << " (" << r.found << " of " << r.ops << " found)";
        }
        if (name.rfind("fill", 0) == 0 || name == "overwrite") {
            const auto bg_start = std::chrono::steady_clock::now();
            db_->WaitForBackgroundWork();
            const double bg = std::chrono::duration<double>(std::chrono::steady_clock::now() - bg_start).count();
            const auto ss = db_->GetWriteStallStats();
            const auto cs = db_->GetCompactionStats();
            extra << "\n    levels [" << db_->LevelSummary() << "], background catch-up " << static_cast<int>(bg * 1000)
                  << " ms, stalls: " << ss.slowdowns << " slowdowns " << ss.stops << " stops "
                  << ss.stall_micros / 1000 << " ms, compactions " << cs.compactions << " ("
                  << cs.bytes_written / (1024 * 1024) << " MB written)";
            uint64_t sst_bytes = 0;
            for (const auto& e : fs::directory_iterator(c_.db)) {
                if (e.path().extension() == ".sst") sst_bytes += e.file_size();
            }
            extra << ", tables " << sst_bytes / 1024 << " KB";
        } else {
            const auto after = db_->GetBlockCacheStats();
            const uint64_t hits = after.hits - before.hits;
            const uint64_t misses = after.misses - before.misses;
            if (hits + misses > 0) {
                extra << ", cache hit " << static_cast<int>(100.0 * static_cast<double>(hits) /
                                                            static_cast<double>(hits + misses))
                      << "%";
            }
        }
        const double micros = r.ops ? secs * 1e6 / static_cast<double>(r.ops) : 0;
        std::printf("%-12s : %9.3f micros/op %10.0f ops/s %8.1f MB/s%s\n", name.c_str(), micros,
                    secs > 0 ? static_cast<double>(r.ops) / secs : 0.0,
                    secs > 0 ? static_cast<double>(r.bytes) / (1024.0 * 1024.0) / secs : 0.0, extra.str().c_str());
        std::fflush(stdout);
    }

    void PrintHeader() const {
        std::printf("Keys:        16 bytes each\n");
        std::printf("Values:      %zu bytes each (about 50%% compressible)\n", c_.value_size);
        std::printf("Entries:     %llu\n", static_cast<unsigned long long>(c_.num));
        std::printf("Compression: %s\n", sstable::CompressionName(c_.compression));
        std::printf("Block cache: %zu KB, write buffer %zu KB, threads %d, sync %s\n", c_.cache_size / 1024,
                    c_.write_buffer_size / 1024, c_.threads, c_.sync ? "true" : "false");
#ifndef NDEBUG
        std::printf("WARNING:     assertions are enabled; build with -DCMAKE_BUILD_TYPE=Release for real numbers\n");
#endif
        std::printf("------------------------------------------------\n");
    }

    Config c_;
    std::unique_ptr<DB> db_;

public:
    bool temp_dir_ = false;
};

sstable::CompressionType ParseCompression(const std::string& s) {
    if (s == "default") return sstable::DefaultCompression();
    for (auto t : {sstable::CompressionType::kNone, sstable::CompressionType::kSnappy,
                   sstable::CompressionType::kZstd}) {
        if (s == sstable::CompressionName(t)) {
            if (!sstable::CompressionSupported(t)) throw std::invalid_argument(s + " is not available in this build");
            return t;
        }
    }
    throw std::invalid_argument("unknown --compression " + s);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        Flags flags(argc, argv);
        if (flags.help()) {
            std::printf(
                    "db_bench [--benchmarks=fillseq,fillrandom,overwrite,readrandom,readseq,readreverse,seekrandom]\n"
                    "         [--num=200000] [--reads=N] [--value_size=100]\n"
                    "         [--compression=default|none|snappy|zstd] [--cache_size=8388608]\n"
                    "         [--write_buffer_size=4194304] [--threads=1] [--sync=false]\n"
                    "         [--db=DIR] [--use_existing_db=false]\n"
                    "Other benchmark names: compact (full CompactRange).\n");
            return 0;
        }
        Config c;
        std::stringstream list(flags.Str(
                "benchmarks", "fillseq,fillrandom,overwrite,readrandom,readseq,readreverse,seekrandom"));
        for (std::string name; std::getline(list, name, ',');) {
            if (!name.empty()) c.benchmarks.push_back(name);
        }
        c.num = static_cast<uint64_t>(flags.Int("num", 200000));
        c.reads = static_cast<uint64_t>(flags.Int("reads", 0));
        c.value_size = static_cast<size_t>(flags.Int("value_size", 100));
        c.compression = ParseCompression(flags.Str("compression", "default"));
        c.cache_size = static_cast<size_t>(flags.Int("cache_size", 8 * 1024 * 1024));
        c.write_buffer_size = static_cast<size_t>(flags.Int("write_buffer_size", 4 * 1024 * 1024));
        c.threads = static_cast<int>(flags.Int("threads", 1));
        c.sync = flags.Bool("sync", false);
        c.use_existing_db = flags.Bool("use_existing_db", false);
        std::string db = flags.Str("db", "");
        flags.CheckAllUsed();
        if (c.num == 0 || c.threads < 1) throw std::invalid_argument("need num > 0 and threads >= 1");
        const bool temp = db.empty();
        c.db = temp ? fs::temp_directory_path() / ("db_bench_" + std::to_string(io::ProcessId())) : fs::path(db);
        Benchmark bench(std::move(c));
        bench.temp_dir_ = temp;
        bench.Run();
        return 0;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "db_bench: %s\n", e.what());
        return 1;
    }
}
