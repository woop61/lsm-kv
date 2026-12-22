// Ribbon filters (table/ribbon_filter.hpp): no false negatives at any size,
// the false positive rate of the Bloom filter they replace in less space,
// tables of both kinds read side by side, and builds that don't know ribbon
// filters treat them as "may match".

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "table/prefix_extractor.hpp"
#include "table/ribbon_filter.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"
#include "support/temp_dir.hpp"

#include <map>
#include <random>
#include <string>
#include <vector>

using filter::FilterType;
using ribbon::RibbonFilterPolicy;

namespace {

std::string Key(int i) { return "key" + std::to_string(i); }

std::vector<std::string> Keys(int n, int offset = 0) {
    std::vector<std::string> keys;
    for (int i = 0; i < n; ++i) keys.push_back(Key(i + offset));
    return keys;
}

std::string Build(const std::vector<std::string>& keys, FilterType type, int bits = 10) {
    std::string f;
    filter::CreateFilter(type, bits, keys, f);
    return f;
}

double FalsePositiveRate(const std::string& f, int probes = 100000) {
    int hits = 0;
    for (int i = 0; i < probes; ++i) hits += filter::KeyMayMatch("absent" + std::to_string(i), f) ? 1 : 0;
    return static_cast<double>(hits) / probes;
}

}  // namespace

TEST(RibbonFilterTest, EveryKeyMatchesAtEverySize) {
    for (int n : {1, 2, 3, 10, 63, 64, 65, 100, 1000, 5000, 50000}) {
        const auto keys = Keys(n);
        const std::string f = Build(keys, FilterType::kRibbon);
        ASSERT_EQ(static_cast<uint8_t>(f.back()), ribbon::kRibbonMarker);
        for (const auto& k : keys) ASSERT_TRUE(filter::KeyMayMatch(k, f)) << "n=" << n << " " << k;
    }
}

TEST(RibbonFilterTest, DuplicateKeysAreFine) {
    std::vector<std::string> keys = Keys(500);
    const auto copy = keys;
    keys.insert(keys.end(), copy.begin(), copy.end());
    keys.push_back(Key(7));
    const std::string f = Build(keys, FilterType::kRibbon);
    for (const auto& k : copy) EXPECT_TRUE(filter::KeyMayMatch(k, f)) << k;
    EXPECT_LT(FalsePositiveRate(f, 20000), 0.03);
}

TEST(RibbonFilterTest, FalsePositiveRateFollowsResultBits) {
    const auto keys = Keys(20000);
    for (int bits : {5, 10, 16, 20}) {
        const std::string f = Build(keys, FilterType::kRibbon, bits);
        const int r = ribbon::ResultBitsFor(bits);
        const double expected = std::ldexp(1.0, -r);
        const double rate = FalsePositiveRate(f);
        EXPECT_LT(rate, expected * 1.5 + 0.0003) << "bits " << bits;
        EXPECT_GT(rate, expected * 0.5 - 0.0003) << "bits " << bits;
    }
}

TEST(RibbonFilterTest, SmallerThanBloomAtTheSameRate) {
    const auto keys = Keys(20000);
    for (int bits : {6, 10, 14}) {
        const std::string bloom = Build(keys, FilterType::kBloom, bits);
        const std::string rib = Build(keys, FilterType::kRibbon, bits);
        EXPECT_LT(static_cast<double>(rib.size()), 0.8 * static_cast<double>(bloom.size())) << "bits " << bits;
        // Within noise of the Bloom filter's rate, or better.
        EXPECT_LT(FalsePositiveRate(rib), FalsePositiveRate(bloom) * 1.35 + 0.0005) << "bits " << bits;
    }
}

TEST(RibbonFilterTest, RandomKeysOfManyLengths) {
    std::mt19937 rng(5);
    for (int round = 0; round < 20; ++round) {
        std::vector<std::string> keys;
        const int n = static_cast<int>(rng() % 3000) + 1;
        for (int i = 0; i < n; ++i) {
            std::string k(rng() % 40, '\0');
            for (auto& ch : k) ch = static_cast<char>(rng());
            keys.push_back(std::move(k));
        }
        const std::string f = Build(keys, FilterType::kRibbon, static_cast<int>(rng() % 20) + 1);
        for (const auto& k : keys) ASSERT_TRUE(filter::KeyMayMatch(k, f)) << "round " << round;
    }
}

TEST(RibbonFilterTest, DamagedOrForeignBlocksNeverRejectAKey) {
    const auto keys = Keys(1000);
    const std::string f = Build(keys, FilterType::kRibbon);
    // Truncated, or a trailer that doesn't fit the size: "may match".
    EXPECT_TRUE(RibbonFilterPolicy::KeyMayMatch("anything", f.substr(0, f.size() - 3)));
    EXPECT_TRUE(RibbonFilterPolicy::KeyMayMatch("anything", f.substr(5)));
    EXPECT_TRUE(RibbonFilterPolicy::KeyMayMatch("anything", ""));
    std::string bad_bits = f;
    bad_bits[bad_bits.size() - 2] = 40;
    EXPECT_TRUE(RibbonFilterPolicy::KeyMayMatch("anything", bad_bits));
    // A build that only knows Bloom filters reads the marker byte as an
    // unknown probe count and matches everything: no false negatives.
    for (const auto& k : keys) EXPECT_TRUE(bloom::BloomFilterPolicy::KeyMayMatch(k, f));
    EXPECT_TRUE(bloom::BloomFilterPolicy::KeyMayMatch("absent", f));
    // Bloom blocks still go to the Bloom reader.
    const std::string b = Build(keys, FilterType::kBloom);
    for (const auto& k : keys) EXPECT_TRUE(filter::KeyMayMatch(k, b));
    EXPECT_LT(FalsePositiveRate(b, 10000), 0.03);
}

TEST(RibbonFilterTest, TablesWithPrefixesAndWholeKeys) {
    ScopedTempDir dir;
    sstable::Options o;
    o.filter_type = FilterType::kRibbon;
    o.prefix_extractor = sstable::NewFixedPrefixExtractor(4);
    const auto path = dir.path() / "000001.sst";
    {
        sstable::TableBuilder builder(path, o);
        SequenceNumber seq = 1;
        for (int u = 0; u < 1000; u += 2) {
            char buf[32];
            for (int i = 0; i < 3; ++i) {
                std::snprintf(buf, sizeof(buf), "u%03d:%04d", u, i);
                builder.Add(sstable::EncodeInternalKey(buf, seq++, ValueType::kTypeValue), "v");
            }
        }
        builder.Finish();
    }
    auto table = sstable::Table::Open(path, o);
    int prefix_fp = 0;
    int key_fp = 0;
    for (int u = 0; u < 1000; ++u) {
        char prefix[8];
        char key[32];
        std::snprintf(prefix, sizeof(prefix), "u%03d", u);
        std::snprintf(key, sizeof(key), "u%03d:%04d", u, 1);
        if (u % 2 == 0) {
            EXPECT_TRUE(table->PrefixMayMatch(prefix)) << u;
            EXPECT_TRUE(table->KeyMayMatch(key)) << u;
            EXPECT_TRUE(table->Get(key).found) << u;
        } else {
            prefix_fp += table->PrefixMayMatch(prefix) ? 1 : 0;
            key_fp += table->KeyMayMatch(key) ? 1 : 0;
        }
    }
    EXPECT_LT(prefix_fp, 25);
    EXPECT_LT(key_fp, 25);
}

// A database switches filter types at runtime: old Bloom tables and new
// ribbon tables are read side by side, and compaction rewrites them all.
TEST(RibbonFilterTest, DatabaseMixesBothKindsOfTables) {
    ScopedTempDir dir;
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.sync = false;
    auto db = DB::Open(o, dir.path() / "db");
    std::map<std::string, std::string> model;
    auto write = [&](int from, int to) {
        for (int i = from; i < to; ++i) {
            db->Put({}, Key(i), "v" + std::to_string(i));
            model[Key(i)] = "v" + std::to_string(i);
        }
        db->Flush();
    };
    write(0, 2000);
    db.reset();
    o.table_options.filter_type = FilterType::kRibbon;
    db = DB::Open(o, dir.path() / "db");
    write(2000, 4000);
    auto check = [&] {
        for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v) << k;
        for (int i = 4000; i < 4500; ++i) ASSERT_EQ(db->Get({}, Key(i)), std::nullopt);
    };
    check();
    db->CompactRange(std::nullopt, std::nullopt);
    check();
    db.reset();
    db = DB::Open(o, dir.path() / "db");
    check();
}
