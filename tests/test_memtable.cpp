#include <gtest/gtest.h>
#include "engine/memtable.hpp"

#include <string>
#include <type_traits>
#include <utility>
#include <vector>

static_assert(std::is_nothrow_move_constructible_v<MemTable>, "MemTable must be movable");
static_assert(std::is_nothrow_move_assignable_v<MemTable>, "MemTable must be move-assignable");
static_assert(!std::is_copy_constructible_v<MemTable>);

namespace {

struct Entry {
    std::string key;
    SequenceNumber seq;
    ValueType type;
    std::string value;
    bool operator==(const Entry&) const = default;
};

std::vector<Entry> Dump(const MemTable& mem) {
    std::vector<Entry> out;
    for (auto it = mem.begin(); it != mem.end(); ++it) {
        out.push_back({std::string(it.key().user_key()), it.key().sequence_number(), it.key().type(), it.value()});
    }
    return out;
}

}  // namespace

TEST(MemTableTest, PutAndGetBasic) {
    MemTable memtable;
    memtable.Put(1, "user:1", "alice");
    memtable.Put(2, "user:2", "bob");

    auto res1 = memtable.Get("user:1");
    EXPECT_TRUE(res1.found);
    EXPECT_FALSE(res1.is_deleted);
    EXPECT_EQ(res1.value, "alice");

    auto res2 = memtable.Get("user:2");
    EXPECT_TRUE(res2.found);
    EXPECT_FALSE(res2.is_deleted);
    EXPECT_EQ(res2.value, "bob");

    EXPECT_FALSE(memtable.Get("user:unknown").found);
    EXPECT_FALSE(memtable.Get("user:").found);   // prefix of a stored key
    EXPECT_FALSE(memtable.Get("user:10").found); // shares a prefix with user:1
}

TEST(MemTableTest, SequentialVersioningAndTombstone) {
    MemTable memtable;

    memtable.Put(1, "key1", "val1");
    EXPECT_EQ(memtable.Get("key1").value, "val1");

    memtable.Put(2, "key1", "val2");
    auto res2 = memtable.Get("key1");
    EXPECT_TRUE(res2.found);
    EXPECT_FALSE(res2.is_deleted);
    EXPECT_EQ(res2.value, "val2");

    memtable.Delete(3, "key1");
    auto res3 = memtable.Get("key1");
    EXPECT_TRUE(res3.found);
    EXPECT_TRUE(res3.is_deleted);
    EXPECT_TRUE(res3.value.empty());

    // All three versions are retained, newest first.
    const std::vector<Entry> expected = {
            {"key1", 3, ValueType::kTypeDeletion, ""},
            {"key1", 2, ValueType::kTypeValue, "val2"},
            {"key1", 1, ValueType::kTypeValue, "val1"},
    };
    EXPECT_EQ(Dump(memtable), expected);
    EXPECT_EQ(memtable.NumEntries(), 3u);
    EXPECT_EQ(memtable.MaxSequenceNumber(), 3u);
}

TEST(MemTableTest, SequenceNumbersComeFromCaller) {
    // Sequence numbers are allocated by the DB, so they need not start at 1
    // or be contiguous inside a single memtable.
    MemTable memtable;
    memtable.Put(100, "a", "x");
    memtable.Put(250, "b", "y");
    memtable.Delete(251, "a");

    const std::vector<Entry> expected = {
            {"a", 251, ValueType::kTypeDeletion, ""},
            {"a", 100, ValueType::kTypeValue, "x"},
            {"b", 250, ValueType::kTypeValue, "y"},
    };
    EXPECT_EQ(Dump(memtable), expected);
    EXPECT_EQ(memtable.MaxSequenceNumber(), 251u);
}

TEST(MemTableTest, SnapshotReadsSeeOlderVersions) {
    MemTable memtable;
    memtable.Put(10, "k", "v10");
    memtable.Put(20, "k", "v20");
    memtable.Delete(30, "k");
    memtable.Put(40, "k", "v40");

    EXPECT_FALSE(memtable.Get("k", 9).found);
    EXPECT_EQ(memtable.Get("k", 10).value, "v10");
    EXPECT_EQ(memtable.Get("k", 19).value, "v10");
    EXPECT_EQ(memtable.Get("k", 20).value, "v20");
    EXPECT_TRUE(memtable.Get("k", 30).is_deleted);
    EXPECT_TRUE(memtable.Get("k", 39).is_deleted);
    EXPECT_EQ(memtable.Get("k", 40).value, "v40");
    EXPECT_EQ(memtable.Get("k").value, "v40");
}

TEST(MemTableTest, IterationIsSortedByKeyThenNewestFirst) {
    MemTable memtable;
    memtable.Put(1, "b", "b1");
    memtable.Put(2, "a", "a2");
    memtable.Put(3, "c", "c3");
    memtable.Put(4, "a", "a4");
    memtable.Delete(5, "b");

    const std::vector<Entry> expected = {
            {"a", 4, ValueType::kTypeValue, "a4"},
            {"a", 2, ValueType::kTypeValue, "a2"},
            {"b", 5, ValueType::kTypeDeletion, ""},
            {"b", 1, ValueType::kTypeValue, "b1"},
            {"c", 3, ValueType::kTypeValue, "c3"},
    };
    EXPECT_EQ(Dump(memtable), expected);
}

TEST(MemTableTest, EmptyKeyAndValueAndBinaryData) {
    MemTable memtable;
    const std::string binary_key("k\0ey", 4);
    const std::string binary_val("\0\1\2\xff", 4);
    memtable.Put(1, "", "empty-key");
    memtable.Put(2, "empty-val", "");
    memtable.Put(3, binary_key, binary_val);

    EXPECT_EQ(memtable.Get("").value, "empty-key");
    auto r = memtable.Get("empty-val");
    EXPECT_TRUE(r.found);
    EXPECT_FALSE(r.is_deleted);
    EXPECT_EQ(r.value, "");
    EXPECT_EQ(memtable.Get(binary_key).value, binary_val);
    EXPECT_FALSE(memtable.Get("k").found);
}

TEST(MemTableTest, MoveConstructionTransfersContents) {
    MemTable source;
    source.Put(1, "a", "1");
    source.Put(2, "b", "2");
    const size_t usage = source.ApproximateMemoryUsage();
    const auto before = Dump(source);

    MemTable target(std::move(source));
    EXPECT_EQ(Dump(target), before);
    EXPECT_EQ(target.ApproximateMemoryUsage(), usage);
    EXPECT_EQ(target.MaxSequenceNumber(), 2u);
    EXPECT_EQ(target.Get("b").value, "2");
}

TEST(MemTableTest, MoveAssignmentReplacesContents) {
    MemTable source;
    source.Put(7, "x", "seven");
    MemTable target;
    target.Put(1, "old", "gone");

    target = std::move(source);
    EXPECT_EQ(target.Get("x").value, "seven");
    EXPECT_FALSE(target.Get("old").found);
    EXPECT_EQ(target.NumEntries(), 1u);

    // A moved-from memtable can be reset by assignment and reused.
    source = MemTable();
    EXPECT_TRUE(source.Empty());
    EXPECT_EQ(source.ApproximateMemoryUsage(), 0u);
    source.Put(8, "y", "eight");
    EXPECT_EQ(source.Get("y").value, "eight");
}

TEST(MemTableTest, MemoryUsageStartsAtZeroAndGrowsPerEntry) {
    MemTable memtable;
    EXPECT_EQ(memtable.ApproximateMemoryUsage(), 0u);

    memtable.Put(1, "key1", "value1");
    const size_t after_put = memtable.ApproximateMemoryUsage();
    // At least a skip list node (key + value + forward vector) + one pointer.
    using Node = SkipList<InternalKey, std::string>::Node;
    EXPECT_GE(after_put, sizeof(Node) + sizeof(Node*));

    memtable.Delete(2, "key1");
    EXPECT_GT(memtable.ApproximateMemoryUsage(), after_put);
}

TEST(MemTableTest, MemoryUsageCountsLargeValuesOnce) {
    MemTable small;
    small.Put(1, "k", "v");
    MemTable large;
    const std::string big(100'000, 'x');
    large.Put(1, "k", big);

    const size_t delta = large.ApproximateMemoryUsage() - small.ApproximateMemoryUsage();
    // Node layout is the same except for the random tower height, so the
    // difference must be about one copy of the value (not two, as the old
    // accounting produced by counting sizeof(InternalKey) on top of the node).
    using Node = SkipList<InternalKey, std::string>::Node;
    const size_t slack = SkipList<InternalKey, std::string>::kMaxHeight * sizeof(Node*);
    EXPECT_GE(delta + slack, big.size());
    EXPECT_LE(delta, big.size() + 1 + slack);
}

TEST(MemTableTest, MemoryUsageScalesWithEntries) {
    MemTable memtable;
    constexpr int kN = 1000;
    for (int i = 0; i < kN; ++i) {
        memtable.Put(static_cast<SequenceNumber>(i + 1), "key" + std::to_string(i), std::string(64, 'v'));
    }
    using Node = SkipList<InternalKey, std::string>::Node;
    const size_t usage = memtable.ApproximateMemoryUsage();
    // Each entry: node + >=1 pointer + 65 heap bytes for the 64-byte value.
    EXPECT_GE(usage, kN * (sizeof(Node) + sizeof(Node*) + 65));
    // Average tower height is 2, so far fewer than kMaxHeight pointers each.
    EXPECT_LE(usage, kN * (sizeof(Node) + 6 * sizeof(Node*) + 65));
    EXPECT_EQ(memtable.NumEntries(), static_cast<size_t>(kN));
}
