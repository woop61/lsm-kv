// Wide-column entities (PutEntity / GetEntity, iterators' columns()) and
// GetMergeOperands: the encoding, every read path (memtable, tables, WAL
// recovery, compaction, both iterator directions, snapshots), overwrites
// in both directions, merges on top of an entity, and merge operands read
// without merging.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/wide_columns.hpp"
#include "support/temp_dir.hpp"

#include <map>
#include <memory>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 1 << 20;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    return o;
}

struct Seen {
    std::string value;
    WideColumns columns;
    bool operator==(const Seen&) const = default;
};

std::map<std::string, Seen> Scan(DB& db, bool reverse) {
    std::map<std::string, Seen> out;
    auto it = db.NewIterator({});
    if (reverse) {
        for (it->SeekToLast(); it->Valid(); it->Prev()) out.emplace(it->key(), Seen{std::string(it->value()), it->columns()});
    } else {
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
            out.emplace(it->key(), Seen{std::string(it->value()), it->columns()});
        }
    }
    return out;
}

class WideColumnTest : public ::testing::Test {
protected:
    fs::path path() const { return dir_.path() / "db"; }
    ScopedTempDir dir_;
};

}  // namespace

TEST(WideColumnEncodingTest, RoundTripsSortedAndRejectsBadInput) {
    const WideColumns cols = {{"b", "2"}, {"", "default"}, {"a", std::string("1\0x", 3)}};
    const std::string encoded = EncodeWideColumns(cols);
    const WideColumns decoded = DecodeWideColumns(encoded);
    EXPECT_EQ(decoded, (WideColumns{{"", "default"}, {"a", std::string("1\0x", 3)}, {"b", "2"}}));
    EXPECT_EQ(DefaultColumnOf(encoded), "default");
    EXPECT_EQ(DefaultColumnOf(EncodeWideColumns({{"x", "y"}})), "");
    EXPECT_TRUE(DecodeWideColumns(EncodeWideColumns({})).empty());
    EXPECT_THROW((void)EncodeWideColumns({{"a", "1"}, {"a", "2"}}), std::invalid_argument);
    EXPECT_THROW((void)DecodeWideColumns(encoded.substr(0, encoded.size() - 1)), WideColumnCorruption);
    EXPECT_THROW((void)DecodeWideColumns(encoded + "x"), WideColumnCorruption);
}

TEST_F(WideColumnTest, EveryReadPathSeesTheColumns) {
    const WideColumns user = {{"", "alice"}, {"email", "a@example.com"}, {"age", "30"}};
    const WideColumns sorted = {{"", "alice"}, {"age", "30"}, {"email", "a@example.com"}};
    const WideColumns no_default = {{"x", "1"}};
    auto db = DB::Open(SmallOptions(), path());
    db->PutEntity({}, "user1", user);
    db->PutEntity({}, "user2", no_default);
    db->Put({}, "plain", "v");
    auto check = [&] {
        EXPECT_EQ(db->GetEntity({}, "user1"), sorted);
        EXPECT_EQ(db->Get({}, "user1"), "alice");
        EXPECT_EQ(db->Get({}, "user2"), "");
        EXPECT_EQ(db->GetEntity({}, "user2"), no_default);
        EXPECT_EQ(db->GetEntity({}, "plain"), (WideColumns{{"", "v"}}));
        EXPECT_FALSE(db->GetEntity({}, "missing").has_value());
        EXPECT_EQ(db->MultiGet({}, nullptr, {"user1", "plain", "user2"}),
                  (std::vector<std::optional<std::string>>{"alice", "v", ""}));
        const std::map<std::string, Seen> want = {{"plain", {"v", {{"", "v"}}}},
                                                  {"user1", {"alice", sorted}},
                                                  {"user2", {"", no_default}}};
        EXPECT_EQ(Scan(*db, false), want);
        EXPECT_EQ(Scan(*db, true), want);
    };
    check();  // memtable
    db.reset();
    db = DB::Open(SmallOptions(), path());  // WAL
    check();
    db->Flush();  // table
    check();
    db->CompactRange(std::nullopt, std::nullopt);
    check();
}

TEST_F(WideColumnTest, OverwritesDeletesAndSnapshots) {
    auto db = DB::Open(SmallOptions(), path());
    db->Put({}, "k", "plain");
    auto before = db->GetSnapshot();
    db->PutEntity({}, "k", {{"c", "1"}});
    db->Flush();
    ReadOptions at;
    at.snapshot = before->sequence();
    EXPECT_EQ(db->GetEntity(at, nullptr, "k"), (WideColumns{{"", "plain"}}));
    EXPECT_EQ(db->GetEntity({}, "k"), (WideColumns{{"c", "1"}}));
    db->Put({}, "k", "again");  // a plain value replaces the entity
    EXPECT_EQ(db->GetEntity({}, "k"), (WideColumns{{"", "again"}}));
    db->PutEntity({}, "k", {{"", "d"}, {"c", "2"}});
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->GetEntity({}, "k"), (WideColumns{{"", "d"}, {"c", "2"}}));
    db->Delete({}, "k");
    EXPECT_FALSE(db->GetEntity({}, "k").has_value());
    EXPECT_TRUE(Scan(*db, false).empty());
}

TEST_F(WideColumnTest, AMergeAppliesToTheDefaultColumn) {
    auto db = DB::Open(SmallOptions(), path());
    db->PutEntity({}, "k", {{"", "base"}, {"other", "x"}});
    db->Flush();
    db->Merge({}, "k", "m1");
    db->Merge({}, "k", "m2");
    auto check = [&] {
        EXPECT_EQ(db->Get({}, "k"), "base,m1,m2");
        EXPECT_EQ(db->GetEntity({}, "k"), (WideColumns{{"", "base,m1,m2"}}));  // a plain value now
        const std::map<std::string, Seen> want = {{"k", {"base,m1,m2", {{"", "base,m1,m2"}}}}};
        EXPECT_EQ(Scan(*db, false), want);
        EXPECT_EQ(Scan(*db, true), want);
    };
    check();
    db->Flush();
    check();
    db->CompactRange(std::nullopt, std::nullopt);
    check();
}

TEST_F(WideColumnTest, BatchesAndSingleDelete) {
    auto db = DB::Open(SmallOptions(), path());
    WriteBatch batch;
    batch.PutEntity("a", {{"x", "1"}});
    batch.PutEntity("b", {{"y", "2"}});
    db->Write({}, batch);
    EXPECT_EQ(db->GetEntity({}, "a"), (WideColumns{{"x", "1"}}));
    EXPECT_THROW(db->PutEntity({}, "c", {{"z", "1"}, {"z", "2"}}), std::invalid_argument);
    db->SingleDelete({}, "a");
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_FALSE(db->GetEntity({}, "a").has_value());
    EXPECT_EQ(db->GetEntity({}, "b"), (WideColumns{{"y", "2"}}));
}

TEST_F(WideColumnTest, GetMergeOperandsReturnsThemUnmerged) {
    auto db = DB::Open(SmallOptions(), path());
    EXPECT_FALSE(db->GetMergeOperands({}, "k").has_value());
    db->Put({}, "k", "base");
    db->Merge({}, "k", "a");
    db->Flush();
    db->Merge({}, "k", "b");
    db->Merge({}, "k", "c");
    auto ops = db->GetMergeOperands({}, "k");
    ASSERT_TRUE(ops.has_value());
    EXPECT_EQ(ops->base, "base");
    EXPECT_EQ(ops->operands, (std::vector<std::string>{"a", "b", "c"}));
    EXPECT_EQ(db->Get({}, "k"), "base,a,b,c");  // a normal read still merges

    // Operands over a delete have no base; a plain value has no operands.
    db->Delete({}, "d");
    db->Merge({}, "d", "x");
    ops = db->GetMergeOperands({}, "d");
    ASSERT_TRUE(ops.has_value());
    EXPECT_FALSE(ops->base.has_value());
    EXPECT_EQ(ops->operands, (std::vector<std::string>{"x"}));
    db->Put({}, "p", "v");
    ops = db->GetMergeOperands({}, "p");
    ASSERT_TRUE(ops.has_value());
    EXPECT_EQ(ops->base, "v");
    EXPECT_TRUE(ops->operands.empty());
    // An entity base is its default column.
    db->PutEntity({}, "e", {{"", "def"}, {"c", "1"}});
    db->Merge({}, "e", "y");
    ops = db->GetMergeOperands({}, "e");
    ASSERT_TRUE(ops.has_value());
    EXPECT_EQ(ops->base, "def");
    EXPECT_EQ(ops->operands, (std::vector<std::string>{"y"}));
    db->Delete({}, "p");
    EXPECT_FALSE(db->GetMergeOperands({}, "p").has_value());
}
