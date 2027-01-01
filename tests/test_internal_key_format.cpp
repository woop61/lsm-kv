#include <gtest/gtest.h>
#include "table/format.hpp"

#include <algorithm>
#include <vector>

using namespace sstable;

TEST(InternalKeyFormatTest, EncodeParseRoundTrip) {
    const std::string encoded = EncodeInternalKey("user", 42, ValueType::kTypeDeletion);
    EXPECT_EQ(encoded.size(), 4 + kInternalKeyTrailerSize);
    const auto parsed = ParseInternalKey(encoded);
    EXPECT_EQ(parsed.user_key, "user");
    EXPECT_EQ(parsed.sequence, 42u);
    EXPECT_EQ(parsed.type, ValueType::kTypeDeletion);
    EXPECT_EQ(ExtractUserKey(encoded), "user");
}

TEST(InternalKeyFormatTest, EncodeFromInternalKey) {
    InternalKey key("abc", 7, ValueType::kTypeValue);
    EXPECT_EQ(EncodeInternalKey(key), EncodeInternalKey("abc", 7, ValueType::kTypeValue));
}

TEST(InternalKeyFormatTest, MaxSequenceNumber) {
    const auto encoded = EncodeInternalKey("k", kMaxSequenceNumber, ValueType::kTypeValue);
    EXPECT_EQ(ParseInternalKey(encoded).sequence, kMaxSequenceNumber);
    EXPECT_THROW(EncodeInternalKey("k", kMaxSequenceNumber + 1, ValueType::kTypeValue),
                 std::invalid_argument);
}

TEST(InternalKeyFormatTest, ParseRejectsShortAndBadType) {
    EXPECT_THROW(ParseInternalKey("short"), CorruptionError);
    std::string bad = EncodeInternalKey("k", 1, ValueType::kTypeValue);
    bad[1] = static_cast<char>(0x7f);  // low byte of trailer holds the type
    EXPECT_THROW(ParseInternalKey(bad), CorruptionError);
}

TEST(InternalKeyFormatTest, ComparatorMatchesMemTableOrdering) {
    std::vector<InternalKey> keys = {
            {"b", 1, ValueType::kTypeValue},  {"a", 3, ValueType::kTypeValue},
            {"a", 10, ValueType::kTypeDeletion}, {"", 5, ValueType::kTypeValue},
            {"ab", 2, ValueType::kTypeValue}, {std::string("\xff", 1), 1, ValueType::kTypeValue},
            {"a", 1, ValueType::kTypeValue},
    };
    std::vector<InternalKey> by_memtable = keys;
    std::sort(by_memtable.begin(), by_memtable.end());

    std::vector<std::string> encoded;
    for (const auto& k : keys) encoded.push_back(EncodeInternalKey(k));
    std::sort(encoded.begin(), encoded.end(), [](const std::string& x, const std::string& y) {
        return CompareInternalKeys(BytewiseComparator(), x, y) < 0;
    });

    ASSERT_EQ(encoded.size(), by_memtable.size());
    for (size_t i = 0; i < encoded.size(); ++i) {
        EXPECT_EQ(encoded[i], EncodeInternalKey(by_memtable[i])) << i;
    }
}

TEST(InternalKeyFormatTest, NewerVersionSortsFirst) {
    EXPECT_LT(CompareInternalKeys(BytewiseComparator(), EncodeInternalKey("k", 5, ValueType::kTypeValue),
                                  EncodeInternalKey("k", 4, ValueType::kTypeValue)), 0);
    EXPECT_EQ(CompareInternalKeys(BytewiseComparator(), EncodeInternalKey("k", 5, ValueType::kTypeValue),
                                  EncodeInternalKey("k", 5, ValueType::kTypeValue)), 0);
}

TEST(FooterTest, RoundTrip) {
    Footer footer;
    footer.meta_handle = {123, 456};
    footer.index_handle = {uint64_t{1} << 40, 789};
    std::string encoded;
    footer.EncodeTo(encoded);
    ASSERT_EQ(encoded.size(), Footer::kEncodedLength);

    const Footer decoded = Footer::DecodeFrom(encoded);
    EXPECT_EQ(decoded.meta_handle.offset, 123u);
    EXPECT_EQ(decoded.meta_handle.size, 456u);
    EXPECT_EQ(decoded.index_handle.offset, uint64_t{1} << 40);
    EXPECT_EQ(decoded.index_handle.size, 789u);
}

TEST(FooterTest, RejectsBadMagicVersionAndSize) {
    Footer footer;
    std::string encoded;
    footer.EncodeTo(encoded);

    std::string bad_magic = encoded;
    bad_magic.back() ^= 1;
    EXPECT_THROW(Footer::DecodeFrom(bad_magic), CorruptionError);

    std::string bad_version = encoded;
    bad_version[2 * BlockHandle::kMaxEncodedLength] = 9;
    EXPECT_THROW(Footer::DecodeFrom(bad_version), CorruptionError);

    EXPECT_THROW(Footer::DecodeFrom(encoded.substr(1)), CorruptionError);
}
