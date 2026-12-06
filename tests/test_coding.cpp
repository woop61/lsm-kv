#include <gtest/gtest.h>

#include "engine/coding.hpp"
#include "engine/crc32.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

TEST(CodingTest, Fixed32IsLittleEndian) {
    std::string buf;
    coding::PutFixed32(buf, 0x11223344u);
    ASSERT_EQ(buf.size(), 4u);
    EXPECT_EQ(static_cast<unsigned char>(buf[0]), 0x44);
    EXPECT_EQ(static_cast<unsigned char>(buf[3]), 0x11);
    EXPECT_EQ(coding::DecodeFixed32(buf.data()), 0x11223344u);
}

TEST(CodingTest, Fixed64RoundTrip) {
    for (uint64_t v : {uint64_t{0}, uint64_t{1}, uint64_t{0xFF}, uint64_t{0x8000000000000000ULL},
                       UINT64_MAX, uint64_t{0x0123456789ABCDEFULL}}) {
        std::string buf;
        coding::PutFixed64(buf, v);
        ASSERT_EQ(buf.size(), 8u);
        EXPECT_EQ(coding::DecodeFixed64(buf.data()), v);
    }
    std::string buf;
    coding::PutFixed64(buf, 0x0123456789ABCDEFULL);
    EXPECT_EQ(static_cast<unsigned char>(buf[0]), 0xEF);
    EXPECT_EQ(static_cast<unsigned char>(buf[7]), 0x01);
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
