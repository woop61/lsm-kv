#include <gtest/gtest.h>
#include "table/bloom_filter.hpp"

#include <string>
#include <vector>

namespace {

std::string Key(int i) { return "key" + std::to_string(i); }

std::string BuildFilter(int n, int bits_per_key = 10) {
    std::vector<std::string> keys;
    for (int i = 0; i < n; ++i) keys.push_back(Key(i));
    std::string filter;
    bloom::BloomFilterPolicy(bits_per_key).CreateFilter(keys, filter);
    return filter;
}

double FalsePositiveRate(const std::string& filter) {
    int hits = 0;
    constexpr int kProbes = 10000;
    for (int i = 0; i < kProbes; ++i) {
        if (bloom::BloomFilterPolicy::KeyMayMatch("absent" + std::to_string(i), filter)) ++hits;
    }
    return static_cast<double>(hits) / kProbes;
}

} // namespace

TEST(BloomFilterTest, EmptyFilterMatchesNothing) {
    const std::string filter = BuildFilter(0);
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("hello", filter));
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("", filter));
}

TEST(BloomFilterTest, MalformedFilterMatchesNothing) {
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("x", ""));
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("x", "a"));
}

TEST(BloomFilterTest, SmallSetHasNoFalseNegatives) {
    std::vector<std::string> keys = {"hello", "world", ""};
    std::string filter;
    bloom::BloomFilterPolicy(10).CreateFilter(keys, filter);
    for (const auto& k : keys) {
        EXPECT_TRUE(bloom::BloomFilterPolicy::KeyMayMatch(k, filter)) << k;
    }
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("x", filter));
    EXPECT_FALSE(bloom::BloomFilterPolicy::KeyMayMatch("foo", filter));
}

class BloomFilterSizeTest : public ::testing::TestWithParam<int> {};

TEST_P(BloomFilterSizeTest, NoFalseNegativesAndLowFalsePositiveRate) {
    const int n = GetParam();
    const std::string filter = BuildFilter(n);

    // Size: ~bits_per_key bits per key (min 64 bits) plus the k byte.
    EXPECT_LE(filter.size(), static_cast<size_t>(n) * 10 / 8 + 40);

    for (int i = 0; i < n; ++i) {
        ASSERT_TRUE(bloom::BloomFilterPolicy::KeyMayMatch(Key(i), filter)) << "n=" << n << " i=" << i;
    }
    // 10 bits/key gives ~1% in theory; allow slack for small sets.
    EXPECT_LT(FalsePositiveRate(filter), 0.02) << "n=" << n;
}

INSTANTIATE_TEST_SUITE_P(Sizes, BloomFilterSizeTest,
                         ::testing::Values(1, 10, 100, 1000, 10000, 50000));

TEST(BloomFilterTest, FewerBitsMeansMoreFalsePositives) {
    const double fp_low_bits = FalsePositiveRate(BuildFilter(5000, 4));
    const double fp_high_bits = FalsePositiveRate(BuildFilter(5000, 16));
    EXPECT_GT(fp_low_bits, fp_high_bits);
}

TEST(BloomFilterTest, HashIsDeterministic) {
    EXPECT_EQ(bloom::Hash("abc"), bloom::Hash("abc"));
    EXPECT_NE(bloom::Hash("abc"), bloom::Hash("abd"));
    EXPECT_NE(bloom::Hash(""), bloom::Hash(std::string_view("\0", 1)));
}

// A filter over a key or two used to be exactly 64 bits, and probe
// positions hash % 64 kept only the hash's low bits, which short keys that
// differ in their last byte share: a filter over "p000" matched "p001".
TEST(BloomFilterTest, TinyFiltersTellApartKeysDifferingInTheirLastByte) {
    for (size_t n : {1, 2, 3, 6, 12, 25}) {
        std::vector<std::string> keys;
        for (size_t i = 0; i < n; ++i) keys.push_back("p" + std::to_string(100 + 2 * i));
        std::string filter;
        bloom::BloomFilterPolicy(10).CreateFilter(keys, filter);
        const size_t bytes = filter.size() - 1;
        EXPECT_NE(bytes & (bytes - 1), 0U) << "power-of-two size for n=" << n;
        int hits = 0;
        for (int i = 0; i < 100; ++i) {
            hits += bloom::BloomFilterPolicy::KeyMayMatch("p" + std::to_string(101 + 2 * i), filter) ? 1 : 0;
        }
        EXPECT_LT(hits, 15) << "n=" << n;
    }
}
