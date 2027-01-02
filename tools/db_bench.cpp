// db_bench: throughput of the common access patterns.
//
//   db_bench [--benchmarks=fillseq,fillrandom,overwrite,readrandom,readseq,readreverse,seekrandom]
//            [--num=200000] [--reads=N] [--value_size=100] [--compression=default|none|snappy|zstd]
//            [--cache_size=8388608] [--write_buffer_size=4194304] [--threads=1] [--sync=false]
//            [--db=DIR] [--use_existing_db=false] [--batch_size=32] [--prefix_len=0]
//            [--prefix_bloom=true] [--compaction_rate=0] [--rate_limiter_auto_tuned=false] [--max_background_compactions=2]
//            [--compaction_style=level|universal|fifo] [--level0_file_num_compaction_trigger=4]
//            [--level0_slowdown_writes_trigger=N] [--level0_stop_writes_trigger=N]
//            [--fifo_max_table_files_size=1073741824] [--fifo_ttl=0]
//            [--column_families=1] [--max_subcompactions=1]
//            [--enable_blob_files=false] [--min_blob_size=4096] [--blob_gc_age_cutoff=0.25]
//            [--blob_gc_force_threshold=1.0] [--filter_type=bloom|ribbon] [--bloom_bits=10]
//            [--index_partition_size=0] [--cache_high_priority_ratio=0.5] [--wal_compression=none|snappy|zstd]
//            [--fifo_allow_compaction=false] [--dynamic_level_bytes=false] [--compaction_pri=round_robin|min_overlapping_ratio] [--deletion_trigger_ratio=0] [--memtable_bloom_size_ratio=0] [--row_cache_size=0] [--secondary_cache_size=0] [--data_block_hash_index=false] [--comparator=bytewise|reverse] [--block_size=4096] [--periodic_compaction_seconds=0] [--max_grandparent_overlap_bytes=0] [--max_compaction_bytes=0]
//            [--zstd_dict_bytes=0] [--zstd_max_train_bytes=0] [--bottommost_compression=none|snappy|zstd] [--value_kind=random|json] [--file_checksums=false] [--single_delete=false] [--queue_window=10000] [--queue_background=0]
//            [--readahead_size=0] [--compaction_readahead_size=0] [--max_auto_readahead_size=262144]
//
// The write triggers default to 8 / 12, and for universal style to the
// compaction trigger + 12 / + 20 (universal families stall on sorted runs
// and may rest at `trigger` of them).
//
// --column_families=N spreads the keys over N column families (key k lives
// in family k % N) for the fill, overwrite and random-read benchmarks; the
// others use the default family. Fill reports include the write
// amplification of compaction (bytes compactions wrote / bytes the user
// wrote).
//
// More benchmarks (not in the default list):
//   multireadrandom      MultiGet of --batch_size random keys per call
//   multireadclustered   MultiGet of --batch_size consecutive keys per call
//   prefixscan           Seek to a random --prefix_len prefix and read every
//                        key with it (ReadOptions::prefix_same_as_start)
//   prefixmiss           Seek to prefixes that fall between existing keys
//                        and so match nothing: what prefix bloom filters skip
//   readhot              readrandom over a fixed random 1% of the keys
//   readmissing          Get keys that sort between existing ones and are
//                        absent: what the bloom or ribbon filter answers
//   mergerandom          Merge (uint64 add) into num/10 random counters
//   readwhilecompacting  readrandom while a full CompactRange runs in another
//                        thread; with --compaction_rate the compaction is
//                        throttled by a RateLimiter (bytes/s)
//   compact              full CompactRange
//   ingest               bulk load: --num sequential keys written with
//                        SstFileWriter into files of 64K keys, then one
//                        IngestExternalFiles call (fresh database)
//   txnrandom            optimistic transactions: GetForUpdate + Put of two
//                        random keys per commit, --threads at once (conflicts
//                        are retried and reported)
//
// fillseq and fillrandom start from an empty database; the other benchmarks
// use what the previous ones left. Values are half random, half repeated
// bytes, so they compress to about 50% like typical data. Keys are 16 bytes.

#include "engine/db.hpp"
#include "engine/sst_file_writer.hpp"
#include "engine/transaction.hpp"
#include "table/compression.hpp"
#include "table/rate_limiter.hpp"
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
    size_t batch_size = 32;
    size_t prefix_len = 0;          // 0 = no prefix extractor
    bool prefix_bloom = true;       // false: same prefix seeks, no extractor (baseline)
    uint64_t compaction_rate = 0;   // bytes/s; 0 = no limiter
    bool rate_limiter_auto_tuned = false;  // --compaction_rate is then the ceiling
    int max_background_compactions = 2;
    CompactionStyle compaction_style = CompactionStyle::kLevel;
    int level0_trigger = 4;
    int slowdown_trigger = 8;
    int stop_trigger = 12;
    uint64_t fifo_max_size = 1ull << 30;
    uint64_t fifo_ttl = 0;
    int column_families = 1;
    int max_subcompactions = 1;
    bool blob_files = false;
    size_t min_blob_size = 4096;
    double blob_gc_age_cutoff = 0.25;
    double blob_gc_force_threshold = 1.0;
    filter::FilterType filter_type = filter::FilterType::kBloom;
    int bloom_bits = 10;
    size_t index_partition_size = 0;
    double cache_high_priority_ratio = 0.5;
    bool dynamic_level_bytes = false;
    CompactionPriority compaction_pri = CompactionPriority::kRoundRobin;
    double deletion_trigger_ratio = 0;
    double memtable_bloom_size_ratio = 0;
    size_t row_cache_size = 0;
    size_t secondary_cache_size = 0;  // compressed second tier of the block cache
    bool data_block_hash_index = false;
    bool reverse_comparator = false;  // --comparator=reverse
    size_t block_size = 4096;
    size_t zstd_dict_bytes = 0;
    bool file_checksums = false;
    bool single_delete = false;
    uint64_t queue_window = 10000;
    uint64_t queue_background = 0;
    size_t zstd_max_train_bytes = 0;
    bool json_values = false;
    std::optional<sstable::CompressionType> bottommost_compression;
    size_t readahead_size = 0;
    size_t compaction_readahead_size = 0;
    size_t max_auto_readahead_size = 256 * 1024;
    uint64_t periodic_compaction_seconds = 0;
    int64_t max_grandparent_overlap_bytes = 0;  // -1: never cut at the level below
    int64_t max_compaction_bytes = 0;  // -1: no limit
    sstable::CompressionType wal_compression = sstable::CompressionType::kNone;
    bool fifo_allow_compaction = false;
};

std::string Key(uint64_t k) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%016llu", static_cast<unsigned long long>(k));
    return buf;
}

// A pool of bytes values are cut from: half-compressible random bytes, or
// (--value_kind=json) JSON records whose field names and formats repeat
// across values, as in a typical document store.
class ValueGenerator {
public:
    explicit ValueGenerator(size_t value_size, bool json = false) : value_size_(value_size) {
        std::mt19937 rng(301);
        static constexpr const char* kCountries[] = {"DE", "US", "FR", "JP", "BR", "IN", "GB", "SE"};
        static constexpr const char* kPlans[] = {"free", "pro", "team", "enterprise"};
        while (data_.size() < std::max<size_t>(1 << 20, value_size * 4)) {
            if (json) {
                auto next = [&rng](unsigned n) { return static_cast<unsigned>(rng() % n); };
                const unsigned id = next(10000000);
                char record[320];
                std::snprintf(record, sizeof(record),
                              "{\"user_id\":%u,\"name\":\"user_%u\",\"email\":\"user%u@example.com\","
                              "\"country\":\"%s\",\"plan\":\"%s\",\"created_at\":\"2026-%02u-%02uT%02u:%02u:%02uZ\","
                              "\"score\":%u.%03u,\"active\":%s}",
                              id, id, id, kCountries[next(8)], kPlans[next(4)], 1 + next(12), 1 + next(28),
                              next(24), next(60), next(60), next(100), next(1000),
                              next(2) ? "true" : "false");
                data_ += record;
                continue;
            }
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
            const bool fresh = name == "fillseq" || name == "fillrandom" || name == "ingest";
            if (fresh || !db_) Open(fresh && !c_.use_existing_db);

            const auto stats_before = db_->GetBlockCacheStats();
            secondary_hits_before_ = SecondaryHits();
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
            } else if (name == "readmissing") {
                r = Parallel([&](int t) { return ReadRandom(t, /*missing=*/true); });
            } else if (name == "readhot") {
                r = Parallel([&](int t) { return ReadRandom(t, /*missing=*/false, /*hot=*/true); });
            } else if (name == "readseq") {
                r = Scan(/*forward=*/true);
            } else if (name == "readreverse") {
                r = Scan(/*forward=*/false);
            } else if (name == "seekrandom") {
                r = Parallel([&](int t) { return SeekRandom(t); });
            } else if (name == "multireadrandom") {
                r = Parallel([&](int t) { return MultiReadRandom(t); });
            } else if (name == "multireadclustered") {
                r = Parallel([&](int t) { return MultiReadRandom(t, /*clustered=*/true); });
            } else if (name == "prefixscan") {
                r = Parallel([&](int t) { return PrefixSeek(t, /*miss=*/false); });
            } else if (name == "prefixmiss") {
                r = Parallel([&](int t) { return PrefixSeek(t, /*miss=*/true); });
            } else if (name == "mergerandom") {
                r = MergeRandom();
            } else if (name == "readwhilecompacting") {
                r = ReadWhileCompacting();
            } else if (name == "queue") {
                r = Queue();
            } else if (name == "ingest") {
                r = Ingest();
            } else if (name == "txnrandom") {
                r = Parallel([&](int t) { return TxnRandom(t); });
            } else if (name == "compact") {
                db_->CompactRange(std::nullopt, std::nullopt);
                r.ops = 1;
            } else {
                std::fprintf(stderr, "unknown benchmark '%s'\n", name.c_str());
                continue;
            }
            const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
            Report(name, r, secs, stats_before);
            if (name == "txnrandom") {
                std::printf("    %llu conflicts retried\n", static_cast<unsigned long long>(conflicts_.load()));
            }
            if (limiter_ && limiter_->IsAutoTuned()) {
                const auto ls = limiter_->GetStats();
                std::printf("    rate limiter: now %llu KB/s (%llu steps up, %llu down so far), %.1f s waited\n",
                            static_cast<unsigned long long>(limiter_->GetBytesPerSecond() / 1024),
                            static_cast<unsigned long long>(ls.rate_increases),
                            static_cast<unsigned long long>(ls.rate_decreases),
                            std::chrono::duration<double>(ls.wait_time).count());
            }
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
        o.secondary_cache_size = c_.secondary_cache_size;
        o.block_cache_high_priority_ratio = c_.cache_high_priority_ratio;
        o.wal_compression = c_.wal_compression;
        o.table_options.compression = c_.compression;
        o.merge_operator = std::make_shared<UInt64AddOperator>();
        o.max_background_compactions = c_.max_background_compactions;
        o.max_subcompactions = c_.max_subcompactions;
        o.compaction.style = c_.compaction_style;
        o.compaction.level0_file_num_compaction_trigger = c_.level0_trigger;
        o.compaction.level_compaction_dynamic_level_bytes = c_.dynamic_level_bytes;
        o.compaction.priority = c_.compaction_pri;
        o.compaction.deletion_trigger_ratio = c_.deletion_trigger_ratio;
        o.memtable_bloom_size_ratio = c_.memtable_bloom_size_ratio;
        o.table_options.data_block_hash_index = c_.data_block_hash_index;
        if (c_.reverse_comparator) o.comparator = sstable::ReverseBytewiseComparator();
        o.table_options.block_size = c_.block_size;
        if (c_.row_cache_size > 0) o.row_cache = std::make_shared<RowCache>(c_.row_cache_size);
        o.compaction.bottommost_compression = c_.bottommost_compression;
        o.table_options.zstd_dict_bytes = c_.zstd_dict_bytes;
        o.file_checksums = c_.file_checksums;
        o.table_options.zstd_max_train_bytes = c_.zstd_max_train_bytes;
        o.compaction_readahead_size = c_.compaction_readahead_size;
        o.table_options.max_auto_readahead_size = c_.max_auto_readahead_size;
        o.compaction.periodic_compaction_seconds = c_.periodic_compaction_seconds;
        o.compaction.max_grandparent_overlap_bytes =
                c_.max_grandparent_overlap_bytes < 0 ? UINT64_MAX : static_cast<uint64_t>(c_.max_grandparent_overlap_bytes);
        o.compaction.max_compaction_bytes =
                c_.max_compaction_bytes < 0 ? UINT64_MAX : static_cast<uint64_t>(c_.max_compaction_bytes);
        o.compaction.fifo.max_table_files_size = c_.fifo_max_size;
        o.compaction.fifo.ttl_seconds = c_.fifo_ttl;
        o.level0_slowdown_writes_trigger = c_.slowdown_trigger;
        o.level0_stop_writes_trigger = c_.stop_trigger;
        o.blob.enable = c_.blob_files;
        o.blob.min_blob_size = c_.min_blob_size;
        o.blob.gc_age_cutoff = c_.blob_gc_age_cutoff;
        o.blob.gc_force_threshold = c_.blob_gc_force_threshold;
        o.table_options.filter_type = c_.filter_type;
        o.table_options.bloom_bits_per_key = c_.bloom_bits;
        o.table_options.index_partition_size = c_.index_partition_size;
        o.compaction.fifo.allow_compaction = c_.fifo_allow_compaction;
        o.create_missing_column_families = true;
        if (c_.prefix_len > 0 && c_.prefix_bloom) o.prefix_extractor = sstable::NewFixedPrefixExtractor(c_.prefix_len);
        if (c_.compaction_rate > 0) {
            limiter_ = std::make_shared<sstable::RateLimiter>(c_.compaction_rate, std::chrono::milliseconds(100),
                                                              c_.rate_limiter_auto_tuned);
            o.rate_limiter = limiter_;
        }
        std::vector<ColumnFamilyDescriptor> descriptors;
        for (int i = 0; i < c_.column_families; ++i) {
            descriptors.push_back({i == 0 ? std::string(kDefaultColumnFamilyName) : "cf" + std::to_string(i),
                                   o.DefaultColumnFamilyOptions()});
        }
        db_ = DB::Open(o, c_.db, descriptors);
        cfs_.clear();
        for (const auto& d : descriptors) cfs_.push_back(db_->GetColumnFamily(d.name));
        user_bytes_ = 0;
    }

    ColumnFamilyHandle* CfOf(uint64_t k) const { return cfs_[k % cfs_.size()]; }

    Result Ingest() {
        ValueGenerator gen(c_.value_size, c_.json_values);
        Result r;
        const fs::path staging = c_.db.string() + "-ingest";
        fs::remove_all(staging);
        fs::create_directories(staging);
        std::vector<fs::path> files;
        SstFileWriter writer(db_->GetOptions().table_options);
        constexpr uint64_t kPerFile = 64 * 1024;
        for (uint64_t i = 0; i < c_.num; ++i) {
            if (i % kPerFile == 0) {
                if (i > 0) writer.Finish();
                files.push_back(staging / ("bulk-" + std::to_string(files.size()) + ".sst"));
                writer.Open(files.back());
            }
            const std::string key = Key(i);
            const auto value = gen.Next();
            writer.Put(key, value);
            r.bytes += key.size() + value.size();
        }
        if (c_.num > 0) writer.Finish();
        IngestExternalFileOptions io;
        io.delete_input_files = true;
        db_->IngestExternalFiles(files, io);
        fs::remove_all(staging);
        r.ops = c_.num;
        return r;
    }

    Result TxnRandom(int t) {
        std::mt19937_64 rng(4000 + static_cast<uint64_t>(t));
        ValueGenerator gen(c_.value_size, c_.json_values);
        const WriteOptions wo{.sync = c_.sync};
        auto txn = db_->BeginTransaction(wo);
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num) / static_cast<uint64_t>(c_.threads) / 4;
        for (uint64_t i = 0; i < n; ++i) {
            const std::string a = Key(rng() % c_.num);
            const std::string b = Key(rng() % c_.num);
            for (;;) {
                (void)txn->GetForUpdate({}, a);
                (void)txn->GetForUpdate({}, b);
                txn->Put(a, gen.Next());
                txn->Put(b, gen.Next());
                try {
                    txn->Commit();
                    break;
                } catch (const TransactionConflict&) {
                    ++conflicts_;
                }
            }
            r.bytes += 2 * (a.size() + c_.value_size);
        }
        r.ops = n;
        return r;
    }

    Result Fill(bool random, uint64_t n) {
        std::mt19937_64 rng(1000);
        ValueGenerator gen(c_.value_size, c_.json_values);
        const WriteOptions wo{.sync = c_.sync};
        Result r;
        for (uint64_t i = 0; i < n; ++i) {
            const uint64_t k = random ? rng() % c_.num : i;
            const std::string key = Key(k);
            const auto value = gen.Next();
            db_->Put(wo, CfOf(k), key, value);
            r.bytes += key.size() + value.size();
        }
        r.ops = n;
        user_bytes_ += r.bytes;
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

    // hot: reads only a random 1% of the keys (the same 1% every run).
    Result ReadRandom(int t, bool missing = false, bool hot = false) {
        std::mt19937_64 rng(2000 + static_cast<uint64_t>(t));
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num) / static_cast<uint64_t>(c_.threads);
        const uint64_t hot_keys = std::max<uint64_t>(1, c_.num / 100);
        for (uint64_t i = 0; i < n; ++i) {
            const uint64_t k = hot ? (((rng() % hot_keys) * 0x9E3779B97F4A7C15ULL) >> 1) % c_.num : rng() % c_.num;
            const std::string key = missing ? Key(k) + "." : Key(k);  // "." sorts right after Key(k)
            if (auto v = db_->Get({}, CfOf(k), key)) {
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

    // clustered: each batch is --batch_size consecutive keys from a random start.
    Result MultiReadRandom(int t, bool clustered = false) {
        std::mt19937_64 rng(2000 + static_cast<uint64_t>(t));
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num) / static_cast<uint64_t>(c_.threads);
        std::vector<std::string> keys(c_.batch_size);
        std::vector<std::string_view> views(c_.batch_size);
        for (uint64_t i = 0; i < n; i += c_.batch_size) {
            const uint64_t start = rng() % c_.num;
            for (size_t j = 0; j < c_.batch_size; ++j) {
                keys[j] = Key(clustered ? (start + j) % c_.num : rng() % c_.num);
                views[j] = keys[j];
            }
            const auto got = db_->MultiGet({}, views);
            for (size_t j = 0; j < got.size(); ++j) {
                if (got[j]) {
                    ++r.found;
                    r.bytes += keys[j].size() + got[j]->size();
                }
            }
            r.ops += c_.batch_size;
        }
        return r;
    }

    // One op = one prefix seek (plus reading what it finds).
    Result PrefixSeek(int t, bool miss) {
        if (c_.prefix_len == 0 || c_.prefix_len >= 16) {
            throw std::invalid_argument("prefixscan/prefixmiss need 0 < --prefix_len < 16");
        }
        std::mt19937_64 rng(4000 + static_cast<uint64_t>(t));
        Result r;
        const uint64_t n = (c_.reads ? c_.reads : c_.num / 10) / static_cast<uint64_t>(c_.threads);
        ReadOptions ro;
        ro.prefix_same_as_start = c_.prefix_bloom;
        auto it = db_->NewIterator(ro);
        for (uint64_t i = 0; i < n; ++i) {
            std::string target = Key(rng() % c_.num).substr(0, c_.prefix_len);
            // A letter sorts after every digit: "...12a" lies between the
            // keys of prefix "...12" and "...13" and matches none.
            if (miss) target.back() = 'a';
            it->Seek(target);
            // Without the extractor the iterator doesn't stop at the end of
            // the prefix: check by hand, as an application would.
            const std::string_view prefix = std::string_view(target).substr(0, c_.prefix_len);
            if (it->Valid() && !it->key().starts_with(prefix)) continue;
            if (it->Valid()) ++r.found;
            for (; it->Valid() && it->key().starts_with(prefix); it->Next()) {
                r.bytes += it->key().size() + it->value().size();
            }
        }
        r.ops = n;
        return r;
    }

    Result MergeRandom() {
        std::mt19937_64 rng(5000);
        const WriteOptions wo{.sync = c_.sync};
        const std::string one = UInt64AddOperator::Encode(1);
        Result r;
        // Counters live under their own "c" keys: adding to the fill
        // benchmarks' values would make the uint64 operator fail.
        for (uint64_t i = 0; i < c_.num; ++i) {
            const std::string key = "c" + Key(rng() % (c_.num / 10 + 1));
            db_->Merge(wo, key, one);
            r.bytes += key.size() + one.size();
        }
        r.ops = c_.num;
        return r;
    }

    // A FIFO queue under "q" keys: push the next key, pop (delete) the one
    // --queue_window pushes older, and every 64 pushes look at the head
    // with a fresh iterator, which has to step over the tombstones of
    // everything popped that compaction hasn't removed yet.
    Result Queue() {
        const WriteOptions wo{.sync = c_.sync};
        const uint64_t window = std::max<uint64_t>(c_.queue_window, 1);
        ReadOptions ro;
        ro.lower_bound = "q";
        ro.upper_bound = "r";
        ValueGenerator gen(c_.value_size, c_.json_values);
        // Other rows around the queue ("p..." and "r..."), compacted into
        // the levels below. In every level one table holds both the last
        // "p" and the first "r" keys, so its key range spans the whole
        // queue: compactions of the queue then always have data below them,
        // as when a queue shares a keyspace with data that stays.
        if (c_.queue_background > 0) {
            std::mt19937_64 rng(7000);
            for (uint64_t j = 0; j < c_.queue_background; ++j) {
                const char* prefix = rng() % 2 == 0 ? "p" : "r";
                db_->Put(wo, prefix + Key(rng() % std::max<uint64_t>(c_.num, 1)), gen.Next());
            }
            db_->CompactRange(std::nullopt, std::nullopt);
        }
        Result r;
        double head_micros = 0;
        uint64_t heads = 0;
        for (uint64_t i = 0; i < c_.num; ++i) {
            const std::string key = "q" + Key(i);
            const std::string_view value = gen.Next();
            db_->Put(wo, key, value);
            r.bytes += key.size() + value.size();
            if (i >= window) {
                const std::string old = "q" + Key(i - window);
                if (c_.single_delete) {
                    db_->SingleDelete(wo, old);
                } else {
                    db_->Delete(wo, old);
                }
            }
            if (i % 64 == 63) {
                const auto t0 = std::chrono::steady_clock::now();
                auto it = db_->NewIterator(ro);
                it->SeekToFirst();
                const std::string want = "q" + Key(i >= window ? i - window + 1 : 0);
                if (!it->Valid() || it->key() != want) {
                    std::fprintf(stderr, "queue head is %s, want %s\n",
                                 it->Valid() ? std::string(it->key()).c_str() : "<none>", want.c_str());
                    std::exit(1);
                }
                head_micros += std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t0).count();
                ++heads;
            }
        }
        r.ops = c_.num;
        user_bytes_ += r.bytes;
        queue_head_micros_ = heads > 0 ? head_micros / static_cast<double>(heads) : 0;
        return r;
    }

    Result ReadWhileCompacting() {
        std::atomic<bool> done{false};
        const auto start = std::chrono::steady_clock::now();
        double compact_secs = 0;
        std::thread compactor([&] {
            db_->CompactRange(std::nullopt, std::nullopt);
            compact_secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
            done = true;
        });
        std::mt19937_64 rng(6000);
        Result r;
        std::vector<double> latencies;
        while (!done) {
            const auto t0 = std::chrono::steady_clock::now();
            const uint64_t k = rng() % c_.num;
            const std::string key = Key(k);
            if (auto v = db_->Get({}, CfOf(k), key)) {
                ++r.found;
                r.bytes += key.size() + v->size();
            }
            latencies.push_back(std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t0).count());
            ++r.ops;
        }
        compactor.join();
        std::sort(latencies.begin(), latencies.end());
        auto pct = [&](double p) {
            return latencies.empty() ? 0.0 : latencies[static_cast<size_t>(p * static_cast<double>(latencies.size() - 1))];
        };
        std::printf("    compaction took %.2f s%s; read latency p50 %.1f us, p99 %.1f us, p99.9 %.1f us\n",
                    compact_secs, limiter_ ? " (rate limited)" : "", pct(0.5), pct(0.99), pct(0.999));
        return r;
    }

    Result Scan(bool forward) {
        Result r;
        ReadOptions ro;
        ro.readahead_size = c_.readahead_size;
        auto it = db_->NewIterator(ro);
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

    uint64_t secondary_hits_before_ = 0;
    uint64_t SecondaryHits() const {
        const auto& cache = db_->GetOptions().table_options.block_cache;
        return cache && cache->secondary() ? cache->secondary()->Stats().hits : 0;
    }

    void Report(const std::string& name, const Result& r, double secs, const sstable::BlockCacheStats& before) {
        std::ostringstream extra;
        if (name == "readrandom" || name == "readmissing" || name == "seekrandom" || name == "multireadrandom" || name == "multireadclustered" || name == "prefixscan" ||
            name == "prefixmiss" || name == "readwhilecompacting") {
            extra << " (" << r.found << " of " << r.ops << " found)";
        }
        if (name == "queue") {
            char head[64];
            std::snprintf(head, sizeof(head), ", head lookup %.1f us on average", queue_head_micros_);
            extra << head;
        }
        if (name.rfind("fill", 0) == 0 || name == "overwrite" || name == "mergerandom" || name == "queue") {
            const auto bg_start = std::chrono::steady_clock::now();
            db_->WaitForBackgroundWork();
            const double bg = std::chrono::duration<double>(std::chrono::steady_clock::now() - bg_start).count();
            const auto ss = db_->GetWriteStallStats();
            const auto cs = db_->GetCompactionStats();
            std::string levels;
            for (ColumnFamilyHandle* cf : cfs_) levels += (levels.empty() ? "" : " | ") + db_->LevelSummary(cf);
            extra << "\n    levels [" << levels << "], background catch-up " << static_cast<int>(bg * 1000)
                  << " ms, stalls: " << ss.slowdowns << " slowdowns " << ss.stops << " stops "
                  << ss.stall_micros / 1000 << " ms, compactions " << cs.compactions << " ("
                  << cs.bytes_written / (1024 * 1024) << " MB written";
            if (user_bytes_ > 0) {
                char amp[32];
                std::snprintf(amp, sizeof(amp), "%.2f", static_cast<double>(cs.bytes_written) /
                                                                static_cast<double>(user_bytes_));
                extra << ", write amp " << amp;
            }
            extra << ")";
            uint64_t sst_bytes = 0;
            uint64_t blob_bytes = 0;
            for (const auto& e : fs::directory_iterator(c_.db)) {
                if (e.path().extension() == ".sst") sst_bytes += e.file_size();
                if (e.path().extension() == ".blob") blob_bytes += e.file_size();
            }
            extra << ", tables " << sst_bytes / 1024 << " KB, WAL written "
                  << db_->GetWriteStats().wal_file_bytes / 1024 << " KB";
            if (blob_bytes > 0) extra << ", blob files " << blob_bytes / 1024 << " KB";
        } else {
            const auto after = db_->GetBlockCacheStats();
            const uint64_t hits = after.hits - before.hits;
            const uint64_t misses = after.misses - before.misses;
            if (hits + misses > 0) {
                extra << ", cache hit " << static_cast<int>(100.0 * static_cast<double>(hits) /
                                                            static_cast<double>(hits + misses))
                      << "%";
                if (db_->GetOptions().table_options.block_cache->secondary()) {
                    const uint64_t second = SecondaryHits() - secondary_hits_before_;
                    extra << " + secondary " << static_cast<int>(100.0 * static_cast<double>(second) /
                                                                 static_cast<double>(hits + misses))
                          << "%";
                }
            }
            extra << ", table readers " << std::stoull(*db_->GetProperty("kv.estimate-table-readers-mem")) / 1024
                  << " KB pinned";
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
        std::printf("Compaction:  %s, trigger %d", c_.compaction_style == CompactionStyle::kUniversal ? "universal" : "leveled",
                    c_.level0_trigger);
        if (c_.column_families > 1) std::printf(", %d column families", c_.column_families);
        std::printf("\n");
#ifndef NDEBUG
        std::printf("WARNING:     assertions are enabled; build with -DCMAKE_BUILD_TYPE=Release for real numbers\n");
#endif
        if (c_.prefix_len > 0) {
            std::printf("Prefix:      first %zu bytes (%s)\n", c_.prefix_len,
                        c_.prefix_bloom ? "prefix extractor + prefix bloom filters" : "no extractor, checked by hand");
        }
        if (c_.compaction_rate > 0) {
            std::printf("Rate limit:  compaction at %s%llu KB/s\n", c_.rate_limiter_auto_tuned ? "auto-tuned, at most " : "",
                        static_cast<unsigned long long>(c_.compaction_rate / 1024));
        }
        std::printf("------------------------------------------------\n");
    }

    Config c_;
    std::unique_ptr<DB> db_;
    std::atomic<uint64_t> conflicts_{0};
    std::shared_ptr<sstable::RateLimiter> limiter_;
    std::vector<ColumnFamilyHandle*> cfs_;
    double queue_head_micros_ = 0;
    uint64_t user_bytes_ = 0;  // written by fill benchmarks since Open (for write amplification)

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
                    "         [--db=DIR] [--use_existing_db=false] [--batch_size=32] [--prefix_len=0]\n"
                    "         [--prefix_bloom=true] [--compaction_rate=0] [--rate_limiter_auto_tuned=false] [--max_background_compactions=2]\n"
                    "         [--compaction_style=level|universal|fifo] [--level0_file_num_compaction_trigger=4]\n"
                    "         [--level0_slowdown_writes_trigger=N] [--level0_stop_writes_trigger=N]\n"
                    "         [--fifo_max_table_files_size=1073741824] [--fifo_ttl=0]\n"
                    "         [--column_families=1] [--max_subcompactions=1]\n"
                    "         [--enable_blob_files=false] [--min_blob_size=4096] [--blob_gc_age_cutoff=0.25]\n"
                    "         [--blob_gc_force_threshold=1.0] [--filter_type=bloom|ribbon] [--bloom_bits=10]\n"
                    "         [--index_partition_size=0] [--cache_high_priority_ratio=0.5] [--wal_compression=none|snappy|zstd]\n"
                    "         [--fifo_allow_compaction=false] [--dynamic_level_bytes=false] [--compaction_pri=round_robin|min_overlapping_ratio] [--deletion_trigger_ratio=0] [--memtable_bloom_size_ratio=0] [--row_cache_size=0] [--secondary_cache_size=0] [--data_block_hash_index=false] [--comparator=bytewise|reverse] [--block_size=4096] [--periodic_compaction_seconds=0] [--max_grandparent_overlap_bytes=0] [--max_compaction_bytes=0]\n"
                    "         [--zstd_dict_bytes=0] [--zstd_max_train_bytes=0] [--bottommost_compression=none|snappy|zstd] [--value_kind=random|json] [--file_checksums=false] [--single_delete=false] [--queue_window=10000] [--queue_background=0]\n"
                    "         [--readahead_size=0] [--compaction_readahead_size=0] [--max_auto_readahead_size=262144]\n"
                    "Other benchmark names: multireadrandom, readmissing, prefixscan, prefixmiss, mergerandom,\n"
                    "readwhilecompacting, compact, ingest, txnrandom (see the top of tools/db_bench.cpp).\n");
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
        c.wal_compression = ParseCompression(flags.Str("wal_compression", "none"));
        c.cache_size = static_cast<size_t>(flags.Int("cache_size", 8 * 1024 * 1024));
        c.write_buffer_size = static_cast<size_t>(flags.Int("write_buffer_size", 4 * 1024 * 1024));
        c.threads = static_cast<int>(flags.Int("threads", 1));
        c.sync = flags.Bool("sync", false);
        c.use_existing_db = flags.Bool("use_existing_db", false);
        c.batch_size = static_cast<size_t>(flags.Int("batch_size", 32));
        c.prefix_len = static_cast<size_t>(flags.Int("prefix_len", 0));
        c.prefix_bloom = flags.Bool("prefix_bloom", true);
        c.compaction_rate = static_cast<uint64_t>(flags.Int("compaction_rate", 0));
        c.rate_limiter_auto_tuned = flags.Bool("rate_limiter_auto_tuned", false);
        c.max_background_compactions = static_cast<int>(flags.Int("max_background_compactions", 2));
        const std::string style = flags.Str("compaction_style", "level");
        if (style == "universal") {
            c.compaction_style = CompactionStyle::kUniversal;
        } else if (style == "fifo") {
            c.compaction_style = CompactionStyle::kFifo;
        } else if (style != "level") {
            throw std::invalid_argument("unknown --compaction_style " + style);
        }
        c.level0_trigger = static_cast<int>(flags.Int("level0_file_num_compaction_trigger", 4));
        const bool universal = c.compaction_style == CompactionStyle::kUniversal;
        c.slowdown_trigger = static_cast<int>(
                flags.Int("level0_slowdown_writes_trigger", universal ? c.level0_trigger + 12 : 8));
        c.stop_trigger = static_cast<int>(
                flags.Int("level0_stop_writes_trigger", universal ? c.level0_trigger + 20 : 12));
        c.fifo_max_size = static_cast<uint64_t>(flags.Int("fifo_max_table_files_size", 1ll << 30));
        c.fifo_ttl = static_cast<uint64_t>(flags.Int("fifo_ttl", 0));
        c.column_families = static_cast<int>(flags.Int("column_families", 1));
        c.max_subcompactions = static_cast<int>(flags.Int("max_subcompactions", 1));
        c.blob_files = flags.Bool("enable_blob_files", false);
        c.min_blob_size = static_cast<size_t>(flags.Int("min_blob_size", 4096));
        c.blob_gc_age_cutoff = std::stod(flags.Str("blob_gc_age_cutoff", "0.25"));
        c.blob_gc_force_threshold = std::stod(flags.Str("blob_gc_force_threshold", "1.0"));
        const std::string filter_type = flags.Str("filter_type", "bloom");
        if (filter_type == "ribbon") {
            c.filter_type = filter::FilterType::kRibbon;
        } else if (filter_type != "bloom") {
            throw std::invalid_argument("unknown --filter_type " + filter_type);
        }
        c.bloom_bits = static_cast<int>(flags.Int("bloom_bits", 10));
        c.index_partition_size = static_cast<size_t>(flags.Int("index_partition_size", 0));
        c.cache_high_priority_ratio = std::stod(flags.Str("cache_high_priority_ratio", "0.5"));
        c.fifo_allow_compaction = flags.Bool("fifo_allow_compaction", false);
        c.dynamic_level_bytes = flags.Bool("dynamic_level_bytes", false);
        c.deletion_trigger_ratio = std::stod(flags.Str("deletion_trigger_ratio", "0"));
        c.memtable_bloom_size_ratio = std::stod(flags.Str("memtable_bloom_size_ratio", "0"));
        c.row_cache_size = static_cast<size_t>(flags.Int("row_cache_size", 0));
        c.secondary_cache_size = static_cast<size_t>(flags.Int("secondary_cache_size", 0));
        c.data_block_hash_index = flags.Bool("data_block_hash_index", false);
        if (const std::string cmp = flags.Str("comparator", "bytewise"); cmp == "reverse") {
            c.reverse_comparator = true;
        } else if (cmp != "bytewise") {
            throw std::invalid_argument("--comparator must be bytewise or reverse");
        }
        c.block_size = static_cast<size_t>(flags.Int("block_size", 4096));
        if (const std::string pri = flags.Str("compaction_pri", "round_robin"); pri == "min_overlapping_ratio") {
            c.compaction_pri = CompactionPriority::kMinOverlappingRatio;
        } else if (pri != "round_robin") {
            std::fprintf(stderr, "unknown --compaction_pri=%s\n", pri.c_str());
            return 1;
        }
        c.zstd_dict_bytes = static_cast<size_t>(flags.Int("zstd_dict_bytes", 0));
        c.file_checksums = flags.Bool("file_checksums", false);
        c.single_delete = flags.Bool("single_delete", false);
        c.queue_window = static_cast<uint64_t>(flags.Int("queue_window", 10000));
        c.queue_background = static_cast<uint64_t>(flags.Int("queue_background", 0));
        c.zstd_max_train_bytes = static_cast<size_t>(flags.Int("zstd_max_train_bytes", 0));
        if (const std::string kind = flags.Str("value_kind", "random"); kind == "json") {
            c.json_values = true;
        } else if (kind != "random") {
            throw std::invalid_argument("unknown --value_kind " + kind);
        }
        if (const std::string b = flags.Str("bottommost_compression", ""); !b.empty()) {
            c.bottommost_compression = ParseCompression(b);
        }
        c.readahead_size = static_cast<size_t>(flags.Int("readahead_size", 0));
        c.compaction_readahead_size = static_cast<size_t>(flags.Int("compaction_readahead_size", 0));
        c.max_auto_readahead_size = static_cast<size_t>(flags.Int("max_auto_readahead_size", 256 * 1024));
        c.periodic_compaction_seconds = static_cast<uint64_t>(flags.Int("periodic_compaction_seconds", 0));
        c.max_grandparent_overlap_bytes = flags.Int("max_grandparent_overlap_bytes", 0);
        c.max_compaction_bytes = flags.Int("max_compaction_bytes", 0);
        if (c.column_families < 1) throw std::invalid_argument("--column_families must be >= 1");
        if (c.batch_size == 0) throw std::invalid_argument("--batch_size must be positive");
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
