// Column families: separate keyspaces in one DB that share the WAL, the
// sequence counter and the manifest. Formats (WriteBatch, WAL, manifest),
// isolation, atomic cross-family writes, recovery (including which WAL data
// a column family still needs), dropping, WAL retention, per-family
// options, checkpoints, repair, transactions and concurrent use.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/manifest.hpp"
#include "engine/sst_file_writer.hpp"
#include "engine/transaction.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_writer.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 16 * 1024;
    o.table_options.sync = false;
    o.table_options.block_size = 1024;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.target_file_size = 16 * 1024;
    return o;
}

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

std::set<uint64_t> Logs(const fs::path& dir) {
    std::set<uint64_t> out;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ".log") out.insert(std::stoull(e.path().stem().string()));
    }
    return out;
}

class ColumnFamilyTest : public ::testing::Test {
protected:
    void Open(Options o = SmallOptions(), const std::vector<ColumnFamilyDescriptor>& cfs = {}) {
        db_.reset();
        db_ = DB::Open(o, dir(), cfs);
    }
    fs::path dir() const { return tmp_.path() / "db"; }
    ColumnFamilyHandle* Cf(const std::string& name) {
        ColumnFamilyHandle* h = db_->GetColumnFamily(name);
        EXPECT_NE(h, nullptr) << name;
        return h;
    }

    ScopedTempDir tmp_;
    std::unique_ptr<DB> db_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Formats
// ---------------------------------------------------------------------------

TEST(ColumnFamilyFormatTest, WriteBatchTagsOnlyOtherColumnFamilies) {
    WriteBatch plain;
    plain.Put("k", "v");
    WriteBatch same;
    same.Add(0, ValueType::kTypeValue, "k", "v");
    EXPECT_EQ(plain.Rep(), same.Rep());  // the default column family encodes as before
    EXPECT_TRUE(plain.ColumnFamilies().empty());

    WriteBatch b;
    b.Put("a", "1");
    b.Add(7, ValueType::kTypeValue, "b", "2");
    b.Add(3, ValueType::kTypeDeletion, "c", "");
    b.Add(7, ValueType::kTypeRangeDeletion, "d", "e");
    EXPECT_EQ(b.ColumnFamilies(), (std::vector<uint32_t>{3, 7}));
    std::vector<std::tuple<uint32_t, ValueType, std::string, std::string>> seen;
    b.ForEach([&](uint32_t cf, ValueType t, std::string_view k, std::string_view v) {
        seen.emplace_back(cf, t, std::string(k), std::string(v));
    });
    ASSERT_EQ(seen.size(), 4u);
    EXPECT_EQ(seen[0], std::make_tuple(0u, ValueType::kTypeValue, std::string("a"), std::string("1")));
    EXPECT_EQ(seen[1], std::make_tuple(7u, ValueType::kTypeValue, std::string("b"), std::string("2")));
    EXPECT_EQ(seen[2], std::make_tuple(3u, ValueType::kTypeDeletion, std::string("c"), std::string()));
    EXPECT_EQ(seen[3], std::make_tuple(7u, ValueType::kTypeRangeDeletion, std::string("d"), std::string("e")));

    WriteBatch appended;
    appended.Put("x", "y");
    appended.Append(b);
    EXPECT_EQ(appended.ColumnFamilies(), (std::vector<uint32_t>{3, 7}));
}

TEST(ColumnFamilyFormatTest, WalRoundTripsColumnFamilies) {
    ScopedTempDir tmp;
    const fs::path path = tmp.path() / "000001.log";
    {
        WalWriter w(path);
        WriteBatch one;
        one.Add(5, ValueType::kTypeValue, "only", "one");  // a single update of another column family
        w.AddBatch(10, one);
        WriteBatch b;
        b.Put("a", "1");
        b.Add(2, ValueType::kTypeMerge, "b", "+1");
        w.AddBatch(11, b);
        WriteBatch plain;
        plain.Put("p", "default");  // written as a plain record
        w.AddBatch(13, plain);
        EXPECT_EQ(w.size(), fs::file_size(path));
    }
    WalReader r(path);
    WalRecord rec;
    ASSERT_EQ(r.ReadRecord(rec), WalReadStatus::kOk);
    EXPECT_EQ(rec.column_family, 5u);
    EXPECT_EQ(rec.sequence, 10u);
    EXPECT_EQ(rec.key, "only");
    ASSERT_EQ(r.ReadRecord(rec), WalReadStatus::kOk);
    EXPECT_EQ(rec.column_family, 0u);
    EXPECT_EQ(rec.key, "a");
    ASSERT_EQ(r.ReadRecord(rec), WalReadStatus::kOk);
    EXPECT_EQ(rec.column_family, 2u);
    EXPECT_EQ(rec.type, ValueType::kTypeMerge);
    EXPECT_EQ(rec.sequence, 12u);
    ASSERT_EQ(r.ReadRecord(rec), WalReadStatus::kOk);  // reusing `rec` must not keep column family 2
    EXPECT_EQ(rec.column_family, 0u);
    EXPECT_EQ(rec.key, "p");
    EXPECT_EQ(r.ReadRecord(rec), WalReadStatus::kEof);
}

TEST(ColumnFamilyFormatTest, VersionEditRoundTripAndState) {
    VersionEdit e;
    e.log_number = 9;
    e.next_file_number = 100;
    e.last_sequence = 50;
    e.max_column_family = 4;
    e.added_column_families.emplace(4, "users");
    e.SetLogNumber(4, 12);
    TableFileInfo f;
    f.number = 20;
    f.file_size = 1000;
    f.num_entries = 3;
    f.max_sequence = 40;
    f.smallest = InternalKey("a", 1, ValueType::kTypeValue);
    f.largest = InternalKey("z", 2, ValueType::kTypeValue);
    f.level = 0;
    f.column_family = 4;
    e.AddFile(f);
    EXPECT_EQ(VersionEdit::Decode(e.Encode()), e);

    // An edit without column families encodes exactly as before them (no
    // new tags), so older binaries still read such databases.
    VersionEdit plain;
    plain.log_number = 3;
    TableFileInfo g = f;
    g.column_family = 0;
    plain.AddFile(g);
    const std::string encoded = plain.Encode();
    EXPECT_EQ(encoded[0], static_cast<char>(VersionEdit::kLogNumber));
    EXPECT_EQ(static_cast<uint8_t>(encoded[2]), VersionEdit::kNewFile);

    manifest::VersionState state;
    state.Apply(e);
    EXPECT_EQ(state.column_families.at(4).name, "users");
    EXPECT_EQ(state.LogNumberOf(4), 12u);
    EXPECT_EQ(state.MinLogNumber(), 9u);
    EXPECT_EQ(state.files.size(), 1u);
    manifest::VersionState rebuilt;
    rebuilt.Apply(state.Snapshot());
    EXPECT_EQ(rebuilt.column_families, state.column_families);
    EXPECT_EQ(rebuilt.max_column_family, 4u);

    VersionEdit drop;
    drop.dropped_column_families.insert(4);
    state.Apply(drop);
    EXPECT_TRUE(state.files.empty());  // its tables go with it
    EXPECT_FALSE(state.HasColumnFamily(4));
    EXPECT_EQ(state.max_column_family, 4u);  // ids are not reused

    EXPECT_THROW(state.Apply(drop), ManifestCorruptionError);
    VersionEdit orphan;
    TableFileInfo h = f;
    h.number = 21;
    orphan.AddFile(h);
    EXPECT_THROW(state.Apply(orphan), ManifestCorruptionError);  // table of an unknown column family
}

// ---------------------------------------------------------------------------
// Basic use
// ---------------------------------------------------------------------------

TEST_F(ColumnFamilyTest, KeyspacesAreSeparate) {
    Open();
    EXPECT_EQ(db_->DefaultColumnFamily()->name(), "default");
    EXPECT_EQ(db_->DefaultColumnFamily()->id(), 0u);
    ColumnFamilyHandle* users = db_->CreateColumnFamily("users", {});
    ColumnFamilyHandle* orders = db_->CreateColumnFamily("orders", {});
    EXPECT_NE(users->id(), orders->id());
    EXPECT_EQ(db_->GetColumnFamilies().size(), 3u);

    db_->Put({}, "k", "default");
    db_->Put({}, users, "k", "users");
    db_->Put({}, orders, "k", "orders");
    EXPECT_EQ(db_->Get({}, "k"), "default");
    EXPECT_EQ(db_->Get({}, users, "k"), "users");
    EXPECT_EQ(db_->Get({}, orders, "k"), "orders");
    db_->Delete({}, users, "k");
    EXPECT_EQ(db_->Get({}, users, "k"), std::nullopt);
    EXPECT_EQ(db_->Get({}, "k"), "default");

    for (int i = 0; i < 50; ++i) db_->Put({}, orders, Key(i), "o" + std::to_string(i));
    db_->DeleteRange({}, orders, Key(10), Key(20));
    auto it = db_->NewIterator({}, orders);
    int n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, 1 + 40);  // "k" + keys outside [10, 20)
    const auto got = db_->MultiGet({}, orders, {Key(5), Key(15), "k"});
    EXPECT_EQ(got[0], "o5");
    EXPECT_EQ(got[1], std::nullopt);
    EXPECT_EQ(got[2], "orders");

    EXPECT_THROW(db_->CreateColumnFamily("users", {}), std::invalid_argument);
    EXPECT_THROW(db_->CreateColumnFamily("default", {}), std::invalid_argument);
    EXPECT_THROW(db_->CreateColumnFamily("", {}), std::invalid_argument);
    EXPECT_THROW(db_->DropColumnFamily(db_->DefaultColumnFamily()), std::invalid_argument);
    EXPECT_EQ(db_->GetColumnFamily("nope"), nullptr);
}

TEST_F(ColumnFamilyTest, BatchesAreAtomicAcrossColumnFamiliesAndSurviveRecovery) {
    Open();
    ColumnFamilyHandle* a = db_->CreateColumnFamily("a", {});
    ColumnFamilyHandle* b = db_->CreateColumnFamily("b", {});
    const auto snap = db_->GetSnapshot();
    WriteBatch batch;
    batch.Put(a, "x", "1");
    batch.Put(b, "x", "2");
    batch.Put("x", "0");
    db_->Write({}, batch);
    ReadOptions at_snap;
    at_snap.snapshot = snap->sequence();
    EXPECT_EQ(db_->Get(at_snap, a, "x"), std::nullopt);  // one snapshot for all
    EXPECT_EQ(db_->Get({}, b, "x"), "2");

    db_.reset();  // nothing flushed: everything comes back from the WAL
    EXPECT_EQ(DB::ListColumnFamilies(dir()), (std::vector<std::string>{"default", "a", "b"}));
    Open();
    EXPECT_EQ(db_->Get({}, Cf("a"), "x"), "1");
    EXPECT_EQ(db_->Get({}, Cf("b"), "x"), "2");
    EXPECT_EQ(db_->Get({}, "x"), "0");
    EXPECT_EQ(db_->LastSequence(), 3u);
}

TEST_F(ColumnFamilyTest, RecoverySkipsWalDataAColumnFamilyAlreadyFlushed) {
    Options o = SmallOptions();
    o.use_background_thread = false;
    o.disable_auto_compactions = true;
    Open(o);
    ColumnFamilyHandle* a = db_->CreateColumnFamily("a", {});
    ColumnFamilyHandle* b = db_->CreateColumnFamily("b", {});
    db_->Put({}, a, "k", "a1");
    db_->Put({}, b, "k", "b1");
    db_->Flush();
    // Both in tables now. Fill `a` until its memtable switches (a new WAL),
    // while `b` gets one small write that stays in memory.
    db_->Put({}, b, "k", "b2");
    int i = 0;
    while (db_->NumTableFiles(a) < 2) db_->Put({}, a, Key(i++), std::string(200, 'x'));
    const size_t a_tables = db_->NumTableFiles(a);
    const size_t b_tables = db_->NumTableFiles(b);
    // `b`'s write keeps its WAL alive, which also holds `a`'s data that is
    // now in a table.
    EXPECT_LT(db_->MinLogNumber(), db_->CurrentLogNumber());
    db_.reset();

    Open(o);
    a = Cf("a");
    b = Cf("b");
    EXPECT_EQ(db_->Get({}, b, "k"), "b2");
    for (int j = 0; j < i; ++j) ASSERT_EQ(db_->Get({}, a, Key(j)), std::string(200, 'x')) << j;
    // `a`'s data in the old WAL was skipped, not flushed a second time; only
    // what it had in memory became a table. `b`'s memtable became a table.
    EXPECT_LE(db_->NumTableFiles(a), a_tables + 1);
    EXPECT_EQ(db_->NumTableFiles(b), b_tables + 1);
    EXPECT_EQ(Logs(dir()).size(), 1u);  // all old WALs are gone
}

TEST_F(ColumnFamilyTest, RarelyWrittenColumnFamilyDoesNotPinWalsForever) {
    Options o = SmallOptions();
    o.write_buffer_size = 8 * 1024;
    o.max_total_wal_size = 64 * 1024;
    Open(o);
    ColumnFamilyHandle* rare = db_->CreateColumnFamily("rare", {});
    db_->Put({}, rare, "once", "1");
    for (int i = 0; i < 4000; ++i) db_->Put({}, Key(i), std::string(100, 'v'));
    db_->WaitForBackgroundWork();
    uint64_t wal_bytes = 0;
    for (uint64_t log : Logs(dir())) wal_bytes += fs::file_size(DB::LogFileName(dir(), log));
    EXPECT_LT(wal_bytes, 3 * o.max_total_wal_size) << Logs(dir()).size() << " WALs";
    EXPECT_GE(db_->NumTableFiles(rare), 1u);  // it was flushed to let the old WALs go
    db_.reset();
    Open(o);
    EXPECT_EQ(db_->Get({}, Cf("rare"), "once"), "1");
    EXPECT_EQ(db_->Get({}, Key(3999)), std::string(100, 'v'));
}

TEST_F(ColumnFamilyTest, DropRemovesDataFilesAndWalReplays) {
    Options o = SmallOptions();
    o.use_background_thread = false;
    Open(o);
    ColumnFamilyHandle* gone = db_->CreateColumnFamily("gone", {});
    ColumnFamilyHandle* kept = db_->CreateColumnFamily("kept", {});
    for (int i = 0; i < 300; ++i) db_->Put({}, gone, Key(i), std::string(100, 'g'));
    db_->Flush();
    db_->Put({}, gone, "in-wal", "x");
    db_->Put({}, kept, "k", "v");
    const auto gone_tables = db_->TableFileNumbers(gone);
    ASSERT_FALSE(gone_tables.empty());
    auto it = db_->NewIterator({}, gone);  // keeps working after the drop
    const uint32_t gone_id = gone->id();

    db_->DropColumnFamily(gone);
    EXPECT_THROW((void)db_->Get({}, gone, Key(1)), std::invalid_argument);
    EXPECT_THROW(db_->Put({}, gone, "k", "v"), std::invalid_argument);
    EXPECT_THROW(db_->DropColumnFamily(gone), std::invalid_argument);
    EXPECT_EQ(gone->name(), "gone");  // the handle itself stays valid
    WriteBatch stale;
    stale.Add(gone_id, ValueType::kTypeValue, "k", "v");
    EXPECT_THROW(db_->Write({}, stale), std::invalid_argument);
    EXPECT_EQ(db_->GetColumnFamily("gone"), nullptr);

    int n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, 301);
    it.reset();  // the last reader lets go: the files are deleted
    for (uint64_t t : gone_tables) EXPECT_FALSE(fs::exists(sstable::TableFileName(dir(), t))) << t;

    // A new column family gets a new id, never the dropped one's.
    ColumnFamilyHandle* again = db_->CreateColumnFamily("gone", {});
    EXPECT_NE(again->id(), gone_id);
    EXPECT_EQ(db_->Get({}, again, "in-wal"), std::nullopt);

    db_.reset();  // the dropped family's WAL data must not come back
    Open(o);
    EXPECT_EQ(DB::ListColumnFamilies(dir()), (std::vector<std::string>{"default", "kept", "gone"}));
    EXPECT_EQ(db_->Get({}, Cf("gone"), "in-wal"), std::nullopt);
    EXPECT_EQ(db_->Get({}, Cf("kept"), "k"), "v");
}

TEST_F(ColumnFamilyTest, OpenWithDescriptors) {
    Open();
    db_->CreateColumnFamily("counters", {});
    db_.reset();

    ColumnFamilyOptions counters;
    counters.merge_operator = std::make_shared<UInt64AddOperator>();
    ColumnFamilyOptions fresh;
    fresh.write_buffer_size = 32 * 1024;
    // A missing column family is an error unless it may be created.
    EXPECT_THROW(Open(SmallOptions(), {{"counters", counters}, {"fresh", fresh}}), std::invalid_argument);
    EXPECT_EQ(DB::ListColumnFamilies(dir()), (std::vector<std::string>{"default", "counters"}));
    Options o = SmallOptions();
    o.create_missing_column_families = true;
    Open(o, {{"counters", counters}, {"fresh", fresh}});
    EXPECT_EQ(db_->GetColumnFamilyOptions(Cf("fresh")).write_buffer_size, 32u * 1024);

    // The merge operator is per column family.
    db_->Merge({}, Cf("counters"), "hits", UInt64AddOperator::Encode(2));
    db_->Merge({}, Cf("counters"), "hits", UInt64AddOperator::Encode(3));
    uint64_t hits = 0;
    ASSERT_TRUE(UInt64AddOperator::Decode(*db_->Get({}, Cf("counters"), "hits"), &hits));
    EXPECT_EQ(hits, 5u);
    EXPECT_THROW(db_->Merge({}, "hits", "x"), std::logic_error);  // the default one has none
    EXPECT_THROW(Open(SmallOptions(), {{"a", {}}, {"a", {}}}), std::invalid_argument);
}

TEST_F(ColumnFamilyTest, PerColumnFamilyOptionsAndSetOptions) {
    Options o = SmallOptions();
    o.write_buffer_size = 1 << 20;
    o.use_background_thread = false;
    Open(o);
    ColumnFamilyOptions small;
    small.write_buffer_size = 4 * 1024;
    small.disable_auto_compactions = true;
    ColumnFamilyHandle* cf = db_->CreateColumnFamily("small", small);
    for (int i = 0; i < 200; ++i) db_->Put({}, cf, Key(i), std::string(100, 'x'));
    for (int i = 0; i < 200; ++i) db_->Put({}, Key(i), std::string(100, 'x'));
    EXPECT_GT(db_->NumTableFiles(cf), 2u);       // its small memtable filled up several times
    EXPECT_EQ(db_->NumTableFiles(), 0u);         // the default one's never did

    MutableColumnFamilyOptions m = db_->GetColumnFamilyOptions(cf);
    EXPECT_TRUE(m.disable_auto_compactions);
    m.write_buffer_size = 0;
    EXPECT_THROW(db_->SetColumnFamilyOptions(cf, m), std::invalid_argument);
    m.write_buffer_size = 1 << 20;
    m.disable_auto_compactions = false;
    db_->SetColumnFamilyOptions(cf, m);
    EXPECT_EQ(db_->GetColumnFamilyOptions(cf).write_buffer_size, 1u << 20);
    // The default column family's settings also show in GetMutableOptions.
    MutableColumnFamilyOptions d = db_->GetColumnFamilyOptions(nullptr);
    d.write_buffer_size = 4096;
    db_->SetColumnFamilyOptions(nullptr, d);
    EXPECT_EQ(db_->GetMutableOptions().write_buffer_size, 4096u);
}

TEST_F(ColumnFamilyTest, IngestCompactRangeSizesAndProperties) {
    Open();
    ColumnFamilyHandle* cf = db_->CreateColumnFamily("bulk", {});
    const fs::path file = tmp_.path() / "in.sst";
    {
        SstFileWriter w(SmallOptions().table_options);
        w.Open(file);
        for (int i = 0; i < 500; ++i) w.Put(Key(i), "ingested");
        w.Finish();
    }
    db_->IngestExternalFiles(cf, {file});
    EXPECT_EQ(db_->Get({}, cf, Key(7)), "ingested");
    EXPECT_EQ(db_->Get({}, Key(7)), std::nullopt);
    EXPECT_GT(db_->GetApproximateSizes(cf, {{std::nullopt, std::nullopt}})[0], 0u);
    EXPECT_EQ(db_->GetApproximateSizes({{std::nullopt, std::nullopt}})[0], 0u);

    for (int i = 0; i < 500; ++i) db_->Put({}, cf, Key(i), "new");
    db_->CompactRange(cf, std::nullopt, std::nullopt);
    EXPECT_EQ(db_->NumFilesAtLevel(0, cf), 0u);
    EXPECT_EQ(db_->Get({}, cf, Key(499)), "new");
    EXPECT_EQ(*db_->GetProperty("kv.column-families"), "default\nbulk\n");
    EXPECT_NE(db_->GetProperty(cf, "kv.levels")->find("L"), std::string::npos);
    EXPECT_NE(db_->GetProperty("kv.stats")->find("Column family 'bulk'"), std::string::npos);
    for (const auto& info : db_->LiveTableInfos(cf)) EXPECT_EQ(info.column_family, cf->id());
    db_->VerifyChecksums();
}

TEST_F(ColumnFamilyTest, CheckpointKeepsEveryColumnFamily) {
    Open();
    ColumnFamilyHandle* cf = db_->CreateColumnFamily("cf", {});
    for (int i = 0; i < 300; ++i) db_->Put({}, cf, Key(i), "cf");
    db_->Flush();
    db_->Put({}, cf, "wal-only", "w");
    db_->Put({}, "d", "default");
    const fs::path cp = tmp_.path() / "cp";
    db_->CreateCheckpoint(cp);
    auto copy = DB::Open(SmallOptions(), cp);
    ColumnFamilyHandle* copied = copy->GetColumnFamily("cf");
    ASSERT_NE(copied, nullptr);
    EXPECT_EQ(copy->Get({}, copied, "wal-only"), "w");
    EXPECT_EQ(copy->Get({}, copied, Key(299)), "cf");
    EXPECT_EQ(copy->Get({}, "d"), "default");
}

TEST_F(ColumnFamilyTest, RepairRestoresColumnFamiliesFromTablesAndWals) {
    Options o = SmallOptions();
    o.use_background_thread = false;
    Open(o);
    ColumnFamilyHandle* a = db_->CreateColumnFamily("alpha", {});
    ColumnFamilyHandle* b = db_->CreateColumnFamily("beta", {});
    for (int i = 0; i < 200; ++i) db_->Put({}, a, Key(i), "a");
    db_->Flush();
    db_->Put({}, b, "only-in-wal", "b");
    db_->Put({}, "d", "default");
    db_.reset();
    for (const auto& e : fs::directory_iterator(dir())) {
        const std::string name = e.path().filename().string();
        if (name.starts_with("MANIFEST") || name == "CURRENT") fs::remove(e.path());
    }
    const RepairInfo info = DB::Repair(dir(), o);
    EXPECT_GE(info.tables_written, 2u);
    Open(o);
    const auto names = DB::ListColumnFamilies(dir());
    EXPECT_EQ(names[0], "default");
    EXPECT_NE(std::find(names.begin(), names.end(), "alpha"), names.end());
    EXPECT_EQ(db_->Get({}, Cf("alpha"), Key(150)), "a");
    EXPECT_EQ(db_->Get({}, "d"), "default");
    // beta's name was only in the lost manifest: its WAL data comes back
    // under a placeholder name.
    ColumnFamilyHandle* lost = nullptr;
    for (ColumnFamilyHandle* h : db_->GetColumnFamilies()) {
        if (h->name().starts_with("lost_")) lost = h;
    }
    ASSERT_NE(lost, nullptr);
    EXPECT_EQ(db_->Get({}, lost, "only-in-wal"), "b");
    (void)b;
}

TEST_F(ColumnFamilyTest, TransactionsSpanColumnFamilies) {
    Open();
    ColumnFamilyHandle* acct = db_->CreateColumnFamily("accounts", {});
    ColumnFamilyHandle* log = db_->CreateColumnFamily("log", {});
    db_->Put({}, acct, "alice", "10");
    auto t1 = db_->BeginTransaction();
    auto t2 = db_->BeginTransaction();
    EXPECT_EQ(t1->GetForUpdate({}, acct, "alice"), "10");
    t1->Put(acct, "alice", "5");
    t1->Put(log, "1", "alice -5");
    EXPECT_EQ(t1->Get({}, log, "1"), "alice -5");  // reads its own writes
    EXPECT_EQ(t1->Get({}, "1"), std::nullopt);       // in the default family: nothing
    t2->Put(acct, "alice", "7");
    t2->Commit();
    EXPECT_THROW(t1->Commit(), TransactionConflict);
    EXPECT_EQ(db_->Get({}, log, "1"), std::nullopt);  // nothing of t1 was written

    // Same key in another column family is no conflict.
    auto t3 = db_->BeginTransaction();
    t3->Put(log, "alice", "x");
    db_->Put({}, acct, "alice", "8");
    t3->Commit();
    auto it = t3->NewIterator({}, log);
    it->SeekToFirst();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "alice");

    // A dropped column family fails the commit.
    auto t4 = db_->BeginTransaction();
    t4->Put(log, "k", "v");
    db_->DropColumnFamily(log);
    EXPECT_THROW(t4->Commit(), std::invalid_argument);
}

// Writers on several column families, background flushes and compactions
// in every one of them, a column family created and dropped meanwhile:
// every acknowledged write is readable, before and after reopening.
TEST_F(ColumnFamilyTest, ConcurrentWritersOnSeveralColumnFamilies) {
    Options o = SmallOptions();
    o.write_buffer_size = 8 * 1024;
    o.max_total_wal_size = 128 * 1024;
    Open(o);
    std::vector<ColumnFamilyHandle*> cfs{db_->DefaultColumnFamily()};
    for (const char* name : {"a", "b", "c"}) cfs.push_back(db_->CreateColumnFamily(name, {}));
    ColumnFamilyOptions universal;
    universal.compaction.style = CompactionStyle::kUniversal;
    universal.write_buffer_size = 8 * 1024;
    cfs.push_back(db_->CreateColumnFamily("u", universal));

    constexpr int kThreads = 4;
    constexpr int kPerThread = 1500;
    std::atomic<bool> stop{false};
    std::thread churn([&] {
        for (int round = 0; !stop.load(); ++round) {
            ColumnFamilyHandle* tmp = db_->CreateColumnFamily("tmp" + std::to_string(round), {});
            for (int i = 0; i < 50; ++i) db_->Put({}, tmp, Key(i), "t");
            db_->DropColumnFamily(tmp);
        }
    });
    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            for (int i = 0; i < kPerThread; ++i) {
                const std::string key = "t" + std::to_string(t) + "-" + Key(i);
                WriteBatch b;
                b.Put(cfs[static_cast<size_t>(i) % cfs.size()], key, std::to_string(i));
                b.Put(cfs[(static_cast<size_t>(i) + 1) % cfs.size()], key, std::to_string(-i));
                db_->Write({}, b);
                if (rng() % 64 == 0) {
                    ASSERT_EQ(db_->Get({}, cfs[static_cast<size_t>(i) % cfs.size()], key), std::to_string(i));
                }
            }
        });
    }
    for (auto& w : writers) w.join();
    stop = true;
    churn.join();
    auto check = [&](const std::vector<ColumnFamilyHandle*>& handles) {
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; ++i) {
                const std::string key = "t" + std::to_string(t) + "-" + Key(i);
                ASSERT_EQ(db_->Get({}, handles[static_cast<size_t>(i) % handles.size()], key), std::to_string(i));
                ASSERT_EQ(db_->Get({}, handles[(static_cast<size_t>(i) + 1) % handles.size()], key),
                          std::to_string(-i));
            }
        }
    };
    check(cfs);
    db_->WaitForBackgroundWork();
    check(cfs);
    db_.reset();
    std::vector<ColumnFamilyDescriptor> descriptors{{"u", universal}};
    Open(o, descriptors);
    EXPECT_EQ(db_->GetColumnFamilies().size(), 5u);  // the temporary ones are gone
    check({db_->DefaultColumnFamily(), Cf("a"), Cf("b"), Cf("c"), Cf("u")});
}
