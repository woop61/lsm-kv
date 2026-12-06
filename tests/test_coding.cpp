#include <gtest/gtest.h>

#include "engine/coding.hpp"

#include <cstdint>
#include <string>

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
