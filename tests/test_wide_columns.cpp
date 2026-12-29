// Wide-column entities (PutEntity / GetEntity, iterators' columns()) and
// GetMergeOperands: the encoding, every read path (memtable, tables, WAL
// recovery, compaction, both iterator directions, snapshots), overwrites
// in both directions, merges on top of an entity, and merge operands read
// without merging.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/merge_operator.hpp"
#include "engine/sst_file_writer.hpp"
#include "engine/transaction.hpp"
#include "engine/transaction_db.hpp"
#include "engine/write_batch_with_index.hpp"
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

namespace {

const WideColumns kCols = {{"", "dflt"}, {"a", "1"}, {"b", "2"}};

}  // namespace

TEST_F(WideColumnTest, TransactionsSeeTheirOwnEntities) {
    auto db = DB::Open(SmallOptions(), path());
    db->Put({}, "plain", "p");
    db->PutEntity({}, "e", kCols);

    auto txn = db->BeginTransaction();
    txn->PutEntity("x", {{"c", "3"}});
    txn->PutEntity("plain", kCols);                   // overwrites a plain value
    txn->Put("e", "now-plain");                       // and the other way round
    txn->Merge("x", "m");                             // merges apply to the default column
    EXPECT_EQ(txn->GetEntity({}, "plain"), kCols);
    EXPECT_EQ(txn->Get({}, "plain"), "dflt");
    EXPECT_EQ(txn->GetEntity({}, "e"), (WideColumns{{"", "now-plain"}}));
    EXPECT_EQ(txn->Get({}, "x"), ",m");               // empty default column, then the operand
    EXPECT_EQ(txn->GetEntity({}, "x"), (WideColumns{{"", ",m"}}));
    EXPECT_EQ(db->GetEntity({}, "e"), kCols);         // not committed yet

    {
        std::map<std::string, Seen> seen;
        auto it = txn->NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next()) seen.emplace(it->key(), Seen{std::string(it->value()), it->columns()});
        std::map<std::string, Seen> back;
        for (it->SeekToLast(); it->Valid(); it->Prev()) back.emplace(it->key(), Seen{std::string(it->value()), it->columns()});
        EXPECT_EQ(seen, back);
        EXPECT_EQ(seen.at("plain"), (Seen{"dflt", kCols}));
        EXPECT_EQ(seen.at("e"), (Seen{"now-plain", {{"", "now-plain"}}}));
        EXPECT_EQ(seen.at("x"), (Seen{",m", {{"", ",m"}}}));
    }
    txn->Commit();
    EXPECT_EQ(db->GetEntity({}, "plain"), kCols);
    EXPECT_EQ(db->Get({}, "e"), "now-plain");
    EXPECT_EQ(db->Get({}, "x"), ",m");

    // The base iterator's entities show through a transaction's iterator.
    auto t2 = db->BeginTransaction();
    t2->Put("zzz", "v");
    auto it = t2->NewIterator({});
    it->Seek("plain");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->columns(), kCols);
    EXPECT_THROW(t2->PutEntity("bad", {{"a", "1"}, {"a", "2"}}), std::invalid_argument);
}

TEST_F(WideColumnTest, PessimisticTransactionsLockAndSurvivePrepare) {
    {
        auto tdb = TransactionDB::Open(SmallOptions(), {}, path());
        tdb->PutEntity({}, nullptr, "one", kCols);
        EXPECT_EQ(tdb->GetEntity({}, "one"), kCols);

        auto txn = tdb->BeginTransaction();
        txn->PutEntity("two", {{"", "d2"}, {"z", "26"}});
        EXPECT_EQ(txn->NumLocks(), 1u);
        EXPECT_EQ(txn->GetEntity({}, "two"), (WideColumns{{"", "d2"}, {"z", "26"}}));
        txn->SetSavePoint();
        txn->PutEntity("three", kCols);
        txn->RollbackToSavePoint();                   // replays the buffered entity
        EXPECT_EQ(txn->GetEntity({}, "three"), std::nullopt);
        EXPECT_EQ(txn->GetEntity({}, "two"), (WideColumns{{"", "d2"}, {"z", "26"}}));
        txn->SetName("t");
        txn->Prepare();
        EXPECT_THROW(txn->PutEntity("four", kCols), std::logic_error);
        // Destroyed while prepared: stays prepared in the WAL.
    }
    auto tdb = TransactionDB::Open(SmallOptions(), {}, path());
    ASSERT_EQ(tdb->GetPreparedTransactionNames(), std::vector<std::string>{"t"});
    auto txn = tdb->ResumePreparedTransaction("t");
    txn->Commit();
    EXPECT_EQ(tdb->GetEntity({}, "two"), (WideColumns{{"", "d2"}, {"z", "26"}}));
    EXPECT_EQ(tdb->GetEntity({}, "one"), kCols);
}

TEST_F(WideColumnTest, SstFileWriterIngestsEntities) {
    auto db = DB::Open(SmallOptions(), path());
    db->Put({}, "b", "old");
    const fs::path file = dir_.path() / "in.sst";
    SstFileWriter writer;
    writer.Open(file);
    writer.Put("a", "plain");
    writer.PutEntity("b", kCols);
    EXPECT_THROW(writer.PutEntity("c", {{"x", "1"}, {"x", "1"}}), std::invalid_argument);
    writer.Finish();
    db->IngestExternalFiles({file});
    EXPECT_EQ(db->Get({}, "a"), "plain");
    EXPECT_EQ(db->GetEntity({}, "b"), kCols);
    EXPECT_EQ(db->Get({}, "b"), "dflt");
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->GetEntity({}, "b"), kCols);
}

namespace {

// Drops entities with a "drop" column, adds a "seen" column to the others,
// and leaves plain values alone.
class EntityFilter : public CompactionFilter {
public:
    std::string Name() const override { return "EntityFilter"; }
    Decision Filter(int, std::string_view, std::string_view, std::string*) const override { return Decision::kKeep; }
    Decision FilterEntity(int, std::string_view, const WideColumns& columns, WideColumns* out) const override {
        for (const auto& c : columns) {
            if (c.name == "drop") return Decision::kRemove;
        }
        *out = columns;
        out->push_back({"seen", "y"});
        return Decision::kChangeValue;
    }
};

}  // namespace

TEST_F(WideColumnTest, CompactionFiltersSeeEntities) {
    Options o = SmallOptions();
    o.compaction_filter = std::make_shared<EntityFilter>();
    auto db = DB::Open(o, path());
    db->Put({}, "a", "plain");
    db->PutEntity({}, "b", {{"drop", "1"}});
    db->PutEntity({}, "c", {{"", "d"}});
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->Get({}, "a"), "plain");
    EXPECT_EQ(db->GetEntity({}, "b"), std::nullopt);
    EXPECT_EQ(db->GetEntity({}, "c"), (WideColumns{{"", "d"}, {"seen", "y"}}));
    EXPECT_EQ(db->Get({}, "c"), "d");
}
