#include <gtest/gtest.h>
#include "table/coding.hpp"
#include "engine/crc32.hpp"

#include <cstdint>
#include <string>
#include <vector>

TEST(CodingTest, Fixed32RoundTrip) {
    std::string s;
    for (uint32_t v : {0u, 1u, 0xFFu, 0x12345678u, 0xFFFFFFFFu}) {
        coding::PutFixed32(s, v);
    }
    ASSERT_EQ(s.size(), 20u);
    EXPECT_EQ(coding::DecodeFixed32(s.data()), 0u);
    EXPECT_EQ(coding::DecodeFixed32(s.data() + 12), 0x12345678u);
    EXPECT_EQ(coding::DecodeFixed32(s.data() + 16), 0xFFFFFFFFu);
}

TEST(CodingTest, Fixed32IsLittleEndian) {
    std::string s;
    coding::PutFixed32(s, 0x04030201u);
    EXPECT_EQ(s, std::string("\x01\x02\x03\x04", 4));
}

TEST(CodingTest, Fixed64RoundTrip) {
    std::string s;
    const std::vector<uint64_t> values = {0, 1, 0xFFFFFFFFULL, 0x0102030405060708ULL, UINT64_MAX};
    for (auto v : values) coding::PutFixed64(s, v);
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ(coding::DecodeFixed64(s.data() + 8 * i), values[i]);
    }
}

TEST(CodingTest, Varint64RoundTrip) {
    std::vector<uint64_t> values = {0, 1, 127, 128, 255, 300, 16383, 16384, UINT32_MAX, UINT64_MAX};
    for (int shift = 0; shift < 64; ++shift) {
        values.push_back(uint64_t{1} << shift);
        values.push_back((uint64_t{1} << shift) - 1);
    }
    std::string s;
    for (auto v : values) coding::PutVarint64(s, v);

    std::string_view in(s);
    for (auto v : values) {
        auto decoded = coding::GetVarint64(in);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(*decoded, v);
    }
    EXPECT_TRUE(in.empty());
}

TEST(CodingTest, VarintEncodedLength) {
    std::string s;
    coding::PutVarint32(s, 127);
    EXPECT_EQ(s.size(), 1u);
    s.clear();
    coding::PutVarint32(s, 128);
    EXPECT_EQ(s.size(), 2u);
    s.clear();
    coding::PutVarint64(s, UINT64_MAX);
    EXPECT_EQ(s.size(), 10u);
}

TEST(CodingTest, TruncatedVarintFails) {
    std::string s;
    coding::PutVarint64(s, uint64_t{1} << 40);
    s.pop_back();
    std::string_view in(s);
    EXPECT_FALSE(coding::GetVarint64(in).has_value());
}

TEST(CodingTest, Varint32RejectsOverflowAndDoesNotConsume) {
    std::string s;
    coding::PutVarint64(s, uint64_t{1} << 33);
    std::string_view in(s);
    EXPECT_FALSE(coding::GetVarint32(in).has_value());
    EXPECT_EQ(in.size(), s.size());
}

TEST(CodingTest, LengthPrefixedRoundTrip) {
    std::string s;
    coding::PutLengthPrefixed(s, "");
    coding::PutLengthPrefixed(s, "hello");
    coding::PutLengthPrefixed(s, std::string(300, 'x'));

    std::string_view in(s);
    EXPECT_EQ(coding::GetLengthPrefixed(in).value(), "");
    EXPECT_EQ(coding::GetLengthPrefixed(in).value(), "hello");
    EXPECT_EQ(coding::GetLengthPrefixed(in).value(), std::string(300, 'x'));
    EXPECT_TRUE(in.empty());
}

TEST(CodingTest, LengthPrefixedTruncatedFails) {
    std::string s;
    coding::PutLengthPrefixed(s, "hello");
    s.pop_back();
    std::string_view in(s);
    EXPECT_FALSE(coding::GetLengthPrefixed(in).has_value());
}

TEST(Crc32Test, KnownValue) {
    // Standard CRC-32 check value.
    EXPECT_EQ(crc32::Checksum("123456789", 9), 0xCBF43926u);
}

TEST(Crc32Test, ExtendMatchesOneShot) {
    const std::string a = "hello, ";
    const std::string b = "world";
    const std::string ab = a + b;
    EXPECT_EQ(crc32::Extend(crc32::Checksum(a.data(), a.size()), b.data(), b.size()),
              crc32::Checksum(ab.data(), ab.size()));
}
