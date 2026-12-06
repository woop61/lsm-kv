#include <gtest/gtest.h>
#include "table/block.hpp"
#include "table/format.hpp"

#include <string>
#include <vector>

using sstable::Block;
using sstable::BlockBuilder;
using sstable::EncodeInternalKey;

namespace {

std::string IKey(const std::string& user_key, SequenceNumber seq,
                 ValueType type = ValueType::kTypeValue) {
    return EncodeInternalKey(user_key, seq, type);
}

std::vector<std::pair<std::string, std::string>> MakeEntries(int n) {
    std::vector<std::pair<std::string, std::string>> entries;
    for (int i = 0; i < n; ++i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "user:%06d", i);
        entries.emplace_back(IKey(buf, 1), "value" + std::to_string(i));
    }
    return entries;
}

std::string BuildBlock(const std::vector<std::pair<std::string, std::string>>& entries,
                       int restart_interval) {
    BlockBuilder builder(restart_interval);
    for (const auto& [k, v] : entries) builder.Add(k, v);
    return std::string(builder.Finish());
}

} // namespace

TEST(BlockTest, EmptyBlock) {
    Block block(BuildBlock({}, 16));
    auto it = block.NewIterator();
    it.SeekToFirst();
    EXPECT_FALSE(it.Valid());
    it.Seek(IKey("anything", 1));
    EXPECT_FALSE(it.Valid());
}

TEST(BlockTest, PrefixCompressionShrinksBlock) {
    const auto entries = MakeEntries(200);
    size_t raw = 0;
    for (const auto& [k, v] : entries) raw += k.size() + v.size();
    const std::string compressed = BuildBlock(entries, 16);
    const std::string uncompressed = BuildBlock(entries, 1);  // every key is a restart
    EXPECT_LT(compressed.size(), uncompressed.size());
    EXPECT_LT(compressed.size(), raw);
}

TEST(BlockTest, ResetAllowsReuse) {
    BlockBuilder builder(4);
    builder.Add(IKey("a", 1), "1");
    (void)builder.Finish();
    builder.Reset();
    EXPECT_TRUE(builder.empty());
    builder.Add(IKey("b", 1), "2");
    Block block(std::string(builder.Finish()));
    auto it = block.NewIterator();
    it.SeekToFirst();
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), IKey("b", 1));
    it.Next();
    EXPECT_FALSE(it.Valid());
}

class BlockRestartTest : public ::testing::TestWithParam<int> {};

TEST_P(BlockRestartTest, IteratesAllEntriesInOrder) {
    const auto entries = MakeEntries(500);
    Block block(BuildBlock(entries, GetParam()));
    auto it = block.NewIterator();
    it.SeekToFirst();
    for (const auto& [k, v] : entries) {
        ASSERT_TRUE(it.Valid());
        EXPECT_EQ(it.key(), k);
        EXPECT_EQ(it.value(), v);
        it.Next();
    }
    EXPECT_FALSE(it.Valid());
}

TEST_P(BlockRestartTest, SeekFindsExactAndNextGreater) {
    const auto entries = MakeEntries(300);
    Block block(BuildBlock(entries, GetParam()));
    auto it = block.NewIterator();

    for (size_t i = 0; i < entries.size(); ++i) {
        it.Seek(entries[i].first);
        ASSERT_TRUE(it.Valid());
        EXPECT_EQ(it.key(), entries[i].first);
        EXPECT_EQ(it.value(), entries[i].second);
    }

    // Before the first key.
    it.Seek(IKey("a", 1));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), entries.front().first);

    // Between keys: "user:000010x" sorts between 000010 and 000011.
    it.Seek(IKey("user:000010x", 1));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), entries[11].first);

    // Past the end.
    it.Seek(IKey("zzz", 1));
    EXPECT_FALSE(it.Valid());
}

INSTANTIATE_TEST_SUITE_P(Intervals, BlockRestartTest, ::testing::Values(1, 2, 16, 1000));

TEST(BlockTest, SeekRespectsSequenceOrdering) {
    // Same user key, newer versions first.
    BlockBuilder builder(2);
    builder.Add(IKey("k", 9), "v9");
    builder.Add(IKey("k", 5, ValueType::kTypeDeletion), "");
    builder.Add(IKey("k", 2), "v2");
    builder.Add(IKey("m", 1), "m1");
    Block block(std::string(builder.Finish()));
    auto it = block.NewIterator();

    it.Seek(IKey("k", 100));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.value(), "v9");

    it.Seek(IKey("k", 6));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), IKey("k", 5, ValueType::kTypeDeletion));

    it.Seek(IKey("k", 1));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.value(), "m1");
}

TEST(BlockTest, BinaryKeysAndValues) {
    const std::string k1 = IKey(std::string("a\0b", 3), 1);
    const std::string k2 = IKey(std::string("a\xff", 2), 1);
    const std::string v1("\0\0\0", 3);
    BlockBuilder builder(16);
    builder.Add(k1, v1);
    builder.Add(k2, "");
    Block block(std::string(builder.Finish()));
    auto it = block.NewIterator();
    it.SeekToFirst();
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), k1);
    EXPECT_EQ(it.value(), v1);
    it.Next();
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), k2);
    EXPECT_EQ(it.value(), "");
}

TEST(BlockTest, RejectsTooSmallBlock) {
    EXPECT_THROW(Block(std::string("ab")), sstable::CorruptionError);
}

TEST(BlockTest, RejectsBadRestartCount) {
    std::string contents = BuildBlock(MakeEntries(3), 16);
    // Overwrite num_restarts with a huge value.
    contents.replace(contents.size() - 4, 4, std::string("\xff\xff\xff\x7f", 4));
    EXPECT_THROW(Block(std::move(contents)), sstable::CorruptionError);
}

TEST(BlockTest, RejectsZeroRestarts) {
    std::string contents = BuildBlock(MakeEntries(3), 16);
    contents.replace(contents.size() - 4, 4, std::string(4, '\0'));
    EXPECT_THROW(Block(std::move(contents)), sstable::CorruptionError);
}

TEST(BlockTest, CorruptEntryThrowsOnIteration) {
    std::string contents = BuildBlock(MakeEntries(3), 16);
    // First entry: shared(0) non_shared value_len ... make non_shared huge.
    contents[1] = static_cast<char>(0x7f);
    Block block(std::move(contents));
    auto it = block.NewIterator();
    EXPECT_THROW(it.SeekToFirst(), sstable::CorruptionError);
}
