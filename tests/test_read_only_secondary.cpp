// Read-only and secondary instances: they never write to the directory,
// read tables and WALs (torn tail included), reject every write, and a
// secondary follows a live primary through flushes, compactions, manifest
// rotation and column family changes.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/posix_io.hpp"
#include "engine/transaction.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <map>
#include <mutex>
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

// Name -> (size, mtime) of every file in `dir`.
std::map<std::string, std::pair<uintmax_t, fs::file_time_type>> Listing(const fs::path& dir) {
    std::map<std::string, std::pair<uintmax_t, fs::file_time_type>> out;
    for (const auto& e : fs::directory_iterator(dir)) {
        out[e.path().filename().string()] = {e.file_size(), e.last_write_time()};
    }
    return out;
}

fs::path NewestLog(const fs::path& dir) {
    fs::path newest;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ".log" && (newest.empty() || e.path().filename() > newest.filename())) {
            newest = e.path();
        }
    }
    return newest;
}

class ReadOnlyTest : public ::testing::Test {
protected:
    fs::path dir() const { return tmp_.path() / "db"; }

    // 600 keys: the first 400 flushed into tables, the rest only in the WAL;
    // plus a column family "cf" with one key in its WAL.
    void Populate() {
        auto db = DB::Open(SmallOptions(), dir());
        for (int i = 0; i < 400; ++i) db->Put({}, Key(i), "table" + std::to_string(i));
        db->Flush();
        for (int i = 400; i < 600; ++i) db->Put({}, Key(i), "wal" + std::to_string(i));
        db->Delete({}, Key(5));
        db->Put({}, db->CreateColumnFamily("cf", {}), "only", "in-wal");
    }

    ScopedTempDir tmp_;
};

}  // namespace

TEST_F(ReadOnlyTest, ReadsTablesAndWalsAndWritesNothing) {
    Populate();
    const auto before = Listing(dir());
    {
        auto db = DB::OpenForReadOnly(SmallOptions(), dir());
        EXPECT_EQ(db->mode(), OpenMode::kReadOnly);
        EXPECT_TRUE(db->IsReadOnly());
        EXPECT_EQ(db->ReadOnlyReason(), "opened read-only");
        EXPECT_EQ(db->Get({}, Key(10)), "table10");
        EXPECT_EQ(db->Get({}, Key(500)), "wal500");
        EXPECT_EQ(db->Get({}, Key(5)), std::nullopt);
        ColumnFamilyHandle* cf = db->GetColumnFamily("cf");
        ASSERT_NE(cf, nullptr);
        EXPECT_EQ(db->Get({}, cf, "only"), "in-wal");
        size_t n = 0;
        auto it = db->NewIterator({});
        for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
        EXPECT_EQ(n, 599u);
        auto snap = db->GetSnapshot();
        EXPECT_EQ(db->MultiGet({}, {Key(1), Key(599)}).size(), 2u);

        EXPECT_THROW(db->Put({}, "x", "y"), DbWriteError);
        EXPECT_THROW(db->Delete({}, cf, "only"), DbWriteError);
        WriteBatch b;
        b.Put("x", "y");
        EXPECT_THROW(db->Write({}, b), DbWriteError);
        EXPECT_THROW(db->Flush(), DbWriteError);
        EXPECT_THROW(db->CompactRange(std::nullopt, std::nullopt), DbWriteError);
        EXPECT_THROW(db->CreateColumnFamily("new", {}), DbWriteError);
        EXPECT_THROW(db->DropColumnFamily(cf), DbWriteError);
        EXPECT_THROW(db->CreateCheckpoint(tmp_.path() / "cp"), DbWriteError);
        EXPECT_THROW(db->IngestExternalFiles({tmp_.path() / "none.sst"}, {}), DbWriteError);
        auto txn = db->BeginTransaction({});
        txn->Put("t", "v");
        EXPECT_THROW(txn->Commit(), DbWriteError);
        EXPECT_THROW(db->TryCatchUpWithPrimary(), std::logic_error);
        db->VerifyChecksums();
    }
    EXPECT_EQ(Listing(dir()), before);  // not a byte written, no LOG, no LOCK change
}

TEST_F(ReadOnlyTest, OpensNextToAPrimaryThatHoldsTheLock) {
    Populate();
    auto primary = DB::Open(SmallOptions(), dir());
    EXPECT_THROW((void)DB::Open(SmallOptions(), dir()), std::system_error);  // the lock
    auto ro = DB::OpenForReadOnly(SmallOptions(), dir());
    EXPECT_EQ(ro->Get({}, Key(599)), "wal599");
    primary->Put({}, "later", "x");
    EXPECT_EQ(ro->Get({}, "later"), std::nullopt);  // loaded once
}

TEST_F(ReadOnlyTest, TornWalTailIsSkippedNotTruncated) {
    Populate();
    const fs::path log = NewestLog(dir());
    {
        std::ofstream out(log, std::ios::binary | std::ios::app);
        out << std::string("\x12\x34\x56\x78\x30", 5);  // half a record header
    }
    const auto size = fs::file_size(log);
    auto db = DB::OpenForReadOnly(SmallOptions(), dir());
    EXPECT_EQ(db->Get({}, Key(599)), "wal599");
    db.reset();
    EXPECT_EQ(fs::file_size(log), size);
}

TEST_F(ReadOnlyTest, MissingDatabaseOrColumnFamilyThrows) {
    EXPECT_THROW((void)DB::OpenForReadOnly(SmallOptions(), dir()), std::runtime_error);
    EXPECT_FALSE(fs::exists(dir()));
    EXPECT_THROW((void)DB::OpenAsSecondary(SmallOptions(), dir()), std::runtime_error);
    Populate();
    EXPECT_THROW((void)DB::OpenForReadOnly(SmallOptions(), dir(), {{"nope", {}}}), std::invalid_argument);
    Options o = SmallOptions();
    o.create_missing_column_families = true;  // still can't create
    EXPECT_THROW((void)DB::OpenForReadOnly(o, dir(), {{"nope", {}}}), std::invalid_argument);
    auto db = DB::OpenForReadOnly(SmallOptions(), dir(), {{"cf", {}}});
    EXPECT_EQ(db->Get({}, db->GetColumnFamily("cf"), "only"), "in-wal");
}

TEST_F(ReadOnlyTest, PerColumnFamilyMergeOperatorFromDescriptors) {
    {
        auto db = DB::Open(SmallOptions(), dir());
        ColumnFamilyOptions cfo;
        cfo.merge_operator = std::make_shared<StringAppendOperator>(",");
        ColumnFamilyHandle* cf = db->CreateColumnFamily("log", cfo);
        db->Merge({}, cf, "k", "a");
        db->Merge({}, cf, "k", "b");
    }
    ColumnFamilyOptions cfo;
    cfo.merge_operator = std::make_shared<StringAppendOperator>(",");
    auto db = DB::OpenForReadOnly(SmallOptions(), dir(), {{"log", cfo}});
    EXPECT_EQ(db->Get({}, db->GetColumnFamily("log"), "k"), "a,b");
}

// ---------------------------------------------------------------------------
// Secondary
// ---------------------------------------------------------------------------

TEST_F(ReadOnlyTest, SecondaryCatchesUpThroughFlushesAndCompactions) {
    auto primary = DB::Open(SmallOptions(), dir());
    for (int i = 0; i < 300; ++i) primary->Put({}, Key(i), "v1");
    auto secondary = DB::OpenAsSecondary(SmallOptions(), dir());
    EXPECT_EQ(secondary->mode(), OpenMode::kSecondary);
    EXPECT_EQ(secondary->Get({}, Key(299)), "v1");

    for (int i = 0; i < 300; ++i) primary->Put({}, Key(i), "v2");
    EXPECT_EQ(secondary->Get({}, Key(0)), "v1");  // nothing changes until a catch-up
    secondary->TryCatchUpWithPrimary();
    EXPECT_EQ(secondary->Get({}, Key(0)), "v2");

    // An iterator from before a compaction keeps reading tables the primary
    // deletes.
    primary->Flush();
    secondary->TryCatchUpWithPrimary();
    auto it = secondary->NewIterator({});
    it->SeekToFirst();
    const auto tables_before = secondary->TableFileNumbers();
    for (int i = 0; i < 300; ++i) primary->Put({}, Key(i), "v3");
    primary->CompactRange(std::nullopt, std::nullopt);
    for (uint64_t n : tables_before) EXPECT_FALSE(fs::exists(sstable::TableFileName(dir(), n))) << n;
    size_t n = 0;
    for (; it->Valid(); it->Next(), ++n) EXPECT_EQ(it->value(), "v2");
    EXPECT_EQ(n, 300u);
    EXPECT_EQ(secondary->Get({}, Key(7)), "v2");  // the state of the last catch-up
    secondary->TryCatchUpWithPrimary();
    EXPECT_EQ(secondary->Get({}, Key(7)), "v3");
    EXPECT_THROW(secondary->Put({}, "x", "y"), DbWriteError);
    EXPECT_EQ(secondary->ReadOnlyReason(), "opened as a secondary");
}

TEST_F(ReadOnlyTest, SecondarySeesColumnFamiliesComeAndGo) {
    auto primary = DB::Open(SmallOptions(), dir());
    auto secondary = DB::OpenAsSecondary(SmallOptions(), dir());
    EXPECT_EQ(secondary->GetColumnFamily("users"), nullptr);
    ColumnFamilyHandle* users = primary->CreateColumnFamily("users", {});
    primary->Put({}, users, "alice", "1");
    secondary->TryCatchUpWithPrimary();
    ColumnFamilyHandle* s_users = secondary->GetColumnFamily("users");
    ASSERT_NE(s_users, nullptr);
    EXPECT_EQ(secondary->Get({}, s_users, "alice"), "1");
    primary->DropColumnFamily(users);
    secondary->TryCatchUpWithPrimary();
    EXPECT_EQ(secondary->GetColumnFamily("users"), nullptr);
    EXPECT_THROW((void)secondary->Get({}, s_users, "alice"), std::invalid_argument);
    EXPECT_EQ(secondary->GetColumnFamilies().size(), 1u);
}

// A writer puts key i for i = 0, 1, 2, ... in order while the primary
// flushes, compacts and rotates its manifest; a secondary catches up in a
// loop and must always see a prefix: every key below the largest it sees.
// Another thread reads from the secondary during the catch-ups.
// A primary renames a new CURRENT over the old one while a secondary may
// have it open. On Windows that needs a POSIX-semantics rename: MoveFileEx
// refuses to replace a file another handle has open.
TEST_F(ReadOnlyTest, RenameReplacesAFileAnotherHandleHasOpen) {
    fs::create_directories(dir());
    const fs::path target = dir() / "CURRENT";
    const fs::path tmp = dir() / "CURRENT.tmp";
    auto write = [](const fs::path& path, const std::string& text) {
        std::ofstream(path, std::ios::binary | std::ios::trunc) << text;
    };
    write(target, "old");
    const int reader = io::Open(target, O_RDONLY | O_CLOEXEC);
    ASSERT_GE(reader, 0);
    for (int i = 0; i < 3; ++i) {  // the replaced file's name must be free again at once
        write(tmp, "new" + std::to_string(i));
        ASSERT_NO_THROW(io::Rename(tmp, target));
        std::ifstream in(target, std::ios::binary);
        std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        EXPECT_EQ(text, "new" + std::to_string(i));
        EXPECT_FALSE(fs::exists(tmp));
    }
    char buf[8] = {};
    EXPECT_EQ(io::PRead(reader, buf, 3, 0, target), 3);  // the open handle still reads the old file
    EXPECT_EQ(std::string(buf, 3), "old");
    io::Close(reader);
    // A missing source still fails.
    EXPECT_THROW(io::Rename(dir() / "missing", target), std::system_error);
}

TEST_F(ReadOnlyTest, SecondaryFollowsALivePrimary) {
    Options o = SmallOptions();
    o.max_manifest_file_size = 4 * 1024;  // rotate the manifest often
    auto primary = DB::Open(o, dir());
    primary->Put({}, Key(0), "0");
    auto secondary = DB::OpenAsSecondary(o, dir());
    std::atomic<bool> done{false};
    std::atomic<int> written{1};
    std::atomic<bool> failed{false};
    std::mutex errors_mutex;
    std::vector<std::string> errors;  // an exception in a thread must fail the test, not abort it
    auto record = [&](const char* who, const std::exception& e) {
        std::lock_guard l(errors_mutex);
        errors.push_back(std::string(who) + ": " + e.what());
        failed = true;
    };
    std::thread writer([&] {
        try {
            for (int i = 1; i < 20000 && !failed; ++i) {
                primary->Put({}, Key(i), std::to_string(i) + std::string(40, 'x'));
                written = i + 1;
            }
        } catch (const std::exception& e) {
            record("writer", e);
        }
        done = true;
    });
    std::thread reader([&] {
        try {
            while (!done && !failed) {
                if (secondary->Get({}, Key(0)) != "0") failed = true;
            }
        } catch (const std::exception& e) {
            record("reader", e);
        }
    });
    int catch_ups = 0;
    int last_seen = 0;
    bool prefix = true;
    while ((!done || catch_ups == 0) && prefix) {
        secondary->TryCatchUpWithPrimary();
        ++catch_ups;
        int count = 0;
        auto it = secondary->NewIterator({});
        for (it->SeekToFirst(); it->Valid() && prefix; it->Next()) {
            prefix = it->key() == Key(count);
            EXPECT_TRUE(prefix) << it->key() << " instead of " << Key(count) << " after catch-up " << catch_ups;
            ++count;
        }
        EXPECT_GE(count, last_seen);
        prefix = prefix && count >= last_seen;
        last_seen = count;
    }
    writer.join();
    reader.join();
    for (const auto& e : errors) ADD_FAILURE() << e;
    ASSERT_TRUE(errors.empty());
    ASSERT_TRUE(prefix);
    EXPECT_FALSE(failed);
    secondary->TryCatchUpWithPrimary();
    size_t count = 0;
    auto it = secondary->NewIterator({});
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++count;
    EXPECT_EQ(count, 20000u);
    EXPECT_GT(catch_ups, 1);
    EXPECT_GT(primary->GetCompactionStats().compactions, 0u);
}
