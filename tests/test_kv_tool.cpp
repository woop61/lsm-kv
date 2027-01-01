// kv_tool end to end: runs the binary and checks what it prints.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/transaction_db.hpp"
#include "support/temp_dir.hpp"

#include <cstdlib>
#include <fstream>
#include <sstream>

#ifndef _WIN32
#include <sys/wait.h>
#endif

namespace fs = std::filesystem;

namespace {

class KvToolTest : public ::testing::Test {
protected:
    void SetUp() override {
#ifdef _WIN32
        GTEST_SKIP() << "runs the tool through a POSIX shell";
#endif
    }

    // Runs kv_tool with `args`; returns {exit code, stdout}.
    std::pair<int, std::string> Run(const std::string& args) {
        const fs::path out = tmp_.path() / "out.txt";
        const std::string cmd = std::string("'") + KVSTORE_KV_TOOL_PATH + "' " + args + " > '" + out.string() +
                                "' 2>/dev/null";
        const int status = std::system(cmd.c_str());
        std::ifstream in(out);
        std::stringstream ss;
        ss << in.rdbuf();
#ifdef _WIN32
        const int code = status;  // never reached: the test is skipped
#else
        const int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
        return {code, ss.str()};
    }
    std::string Db() const { return "'" + (tmp_.path() / "db").string() + "'"; }

    ScopedTempDir tmp_;
};

}  // namespace

TEST_F(KvToolTest, ReadWriteScanAndDumps) {
    {
        Options o;
        auto db = DB::Open(o, tmp_.path() / "db");
        for (int i = 0; i < 20; ++i) db->Put({}, "k" + std::to_string(10 + i), "v" + std::to_string(i));
        db->Put({}, std::string("bin\x01", 4), "x");
        db->Flush();
        db->Put({}, "in-wal", "w");
    }
    // Copies of a table and the WAL as they are now (the tool's own opens
    // flush and compact).
    for (const auto& e : fs::directory_iterator(tmp_.path() / "db")) {
        if (e.path().extension() == ".sst") fs::copy_file(e.path(), tmp_.path() / "copy.sst");
        if (e.path().extension() == ".log") fs::copy_file(e.path(), tmp_.path() / "copy.log");
    }
    EXPECT_EQ(Run("get " + Db() + " k15"), std::make_pair(0, std::string("v5\n")));
    EXPECT_EQ(Run("get " + Db() + " nope").first, 1);
    EXPECT_EQ(Run("put " + Db() + " k15 new").first, 0);
    EXPECT_EQ(Run("get " + Db() + " k15").second, "new\n");
    EXPECT_EQ(Run("delete " + Db() + " k16").first, 0);
    EXPECT_EQ(Run("scan " + Db() + " --from=k14 --to=k18").second, "k14 => v4\nk15 => new\nk17 => v7\n");
    EXPECT_EQ(Run("scan " + Db() + " --limit=1").second, "bin\\x01 => x\n");
    EXPECT_EQ(Run("scan " + Db() + " --limit=1 --reverse").second, "k29 => v19\n");
    EXPECT_NE(Run("stats " + Db()).second.find("kvstore stats"), std::string::npos);
    EXPECT_EQ(Run("verify " + Db()).first, 0);
    EXPECT_EQ(Run("bogus " + Db()).first, 2);
    EXPECT_EQ(Run("scan " + Db() + " --nope").first, 1);

    const auto manifest = Run("manifest_dump " + Db());
    EXPECT_EQ(manifest.first, 0);
    EXPECT_NE(manifest.second.find("last_sequence"), std::string::npos);
    EXPECT_NE(manifest.second.find(" #0"), std::string::npos);

    const std::string sst = (tmp_.path() / "copy.sst").string();
    const std::string wal = (tmp_.path() / "copy.log").string();
    const auto dump = Run("sst_dump '" + sst + "' --verify --limit=2");
    EXPECT_EQ(dump.first, 0);
    EXPECT_NE(dump.second.find("verified"), std::string::npos);
    EXPECT_NE(dump.second.find("@"), std::string::npos);
    const auto wdump = Run("wal_dump '" + wal + "'");
    EXPECT_EQ(wdump.first, 0);
    EXPECT_NE(wdump.second.find(" PUT => "), std::string::npos);

    EXPECT_EQ(Run("compact " + Db()).first, 0);
    EXPECT_EQ(Run("approximate_size " + Db()).first, 0);
    // Repair rebuilds the manifest; the data is all there after it.
    for (const auto& e : fs::directory_iterator(tmp_.path() / "db")) {
        if (e.path().filename().string().starts_with("MANIFEST")) fs::remove(e.path());
    }
    fs::remove(tmp_.path() / "db" / "CURRENT");
    EXPECT_EQ(Run("repair " + Db()).first, 0);
    EXPECT_EQ(Run("get " + Db() + " k15").second, "new\n");
    EXPECT_EQ(Run("destroy " + Db()).first, 0);
    EXPECT_FALSE(fs::exists(tmp_.path() / "db"));
}

TEST_F(KvToolTest, ColumnFamilies) {
    {
        Options o;
        auto db = DB::Open(o, tmp_.path() / "db");
        ColumnFamilyHandle* users = db->CreateColumnFamily("users", {});
        db->Put({}, users, "alice", "1");
        db->Put({}, "alice", "default");
    }
    EXPECT_EQ(Run("list_column_families " + Db()).second, "default\nusers\n");
    EXPECT_EQ(Run("get " + Db() + " alice --cf=users").second, "1\n");
    EXPECT_EQ(Run("get " + Db() + " alice").second, "default\n");
    EXPECT_EQ(Run("get " + Db() + " alice --cf=nope").first, 1);
    EXPECT_EQ(Run("create_column_family " + Db() + " logs").first, 0);
    EXPECT_EQ(Run("put " + Db() + " l1 x --cf=logs").first, 0);
    EXPECT_EQ(Run("scan " + Db() + " --cf=logs").second, "l1 => x\n");
    EXPECT_EQ(Run("compact " + Db() + " --cf=logs").first, 0);  // into a table (scan only reads)
    const auto manifest = Run("manifest_dump " + Db());
    EXPECT_NE(manifest.second.find("'users'"), std::string::npos);
    EXPECT_NE(manifest.second.find("[logs] L"), std::string::npos) << manifest.second;
    EXPECT_EQ(Run("drop_column_family " + Db() + " users").first, 0);
    EXPECT_EQ(Run("list_column_families " + Db()).second, "default\nlogs\n");

    {
        Options o;
        auto db = DB::Open(o, tmp_.path() / "db");
        db->Put({}, db->GetColumnFamily("logs"), "l2", "y");
    }
    for (const auto& e : fs::directory_iterator(tmp_.path() / "db")) {
        if (e.path().extension() == ".log" && fs::file_size(e.path()) > 0) {
            const auto dump = Run("wal_dump '" + e.path().string() + "'");
            if (dump.second.find("l2 @") != std::string::npos) {
                EXPECT_NE(dump.second.find("(column family #"), std::string::npos) << dump.second;
                return;
            }
        }
    }
    ADD_FAILURE() << "no WAL holds l2";
}

TEST_F(KvToolTest, ReadCommandsWorkWhileTheDatabaseIsOpen) {
    Options o;
    auto db = DB::Open(o, tmp_.path() / "db");
    db->Put({}, "k", "v");
    EXPECT_EQ(Run("get " + Db() + " k"), std::make_pair(0, std::string("v\n")));
    EXPECT_EQ(Run("scan " + Db()).second, "k => v\n");
    EXPECT_EQ(Run("verify " + Db()).first, 0);
    EXPECT_EQ(Run("put " + Db() + " k w").first, 1);  // writes need the lock
}

TEST_F(KvToolTest, PreparedTransactions) {
    {
        Options o;
        auto tdb = TransactionDB::Open(o, TransactionDBOptions{}, tmp_.path() / "db");
        for (const std::string name : {"xid-1", "xid-2"}) {
            auto txn = tdb->BeginTransaction();
            txn->SetName(name);
            txn->Put("k-" + name, "v");
            txn->Prepare();
        }  // destroyed prepared: they stay prepared
    }
    std::string wal_dump;
    for (const auto& e : fs::directory_iterator(tmp_.path() / "db")) {
        if (e.path().extension() == ".log") wal_dump += Run("wal_dump '" + e.path().string() + "'").second;
    }
    EXPECT_NE(wal_dump.find("PREPARE 'xid-1' (1 entries)"), std::string::npos) << wal_dump;

    EXPECT_EQ(Run("prepared_transactions " + Db()).second, "xid-1\nxid-2\n");
    EXPECT_EQ(Run("commit_prepared " + Db() + " xid-1").first, 0);
    EXPECT_EQ(Run("rollback_prepared " + Db() + " xid-2").first, 0);
    EXPECT_EQ(Run("commit_prepared " + Db() + " xid-3").first, 1);
    EXPECT_EQ(Run("prepared_transactions " + Db()).second, "");
    EXPECT_EQ(Run("get " + Db() + " k-xid-1").second, "v\n");
    EXPECT_EQ(Run("get " + Db() + " k-xid-2").first, 1);
}

TEST_F(KvToolTest, DeleteFilesInRangeAndTableFormats) {
    {
        Options o;
        o.disable_auto_compactions = true;
        o.table_options.compression = sstable::CompressionType::kNone;
        o.table_options.index_partition_size = 256;
        o.compaction.target_file_size = 16 * 1024;
        auto db = DB::Open(o, tmp_.path() / "db");
        for (int pass = 0; pass < 2; ++pass) {
            for (int i = 0; i < 2000; ++i) db->Put({}, "key" + std::to_string(10000 + i), std::string(100, 'v'));
            db->Flush();
        }
        db->CompactLevel(0);  // many L1 tables
    }
    fs::path sst;
    for (const auto& e : fs::directory_iterator(tmp_.path() / "db")) {
        if (e.path().extension() == ".sst") sst = e.path();
    }
    const auto dump = Run("sst_dump '" + sst.string() + "' --limit=0");
    EXPECT_NE(dump.second.find("index: partitioned (format v3), filter: partitioned"), std::string::npos)
            << dump.second;

    EXPECT_EQ(Run("delete_files_in_range " + Db() + " --from=key10500").first, 1);  // needs both bounds
    const auto out = Run("delete_files_in_range " + Db() + " --from=key10500 --to=key11500");
    EXPECT_EQ(out.first, 0);
    EXPECT_EQ(out.second.rfind("dropped ", 0), 0U) << out.second;
    EXPECT_EQ(out.second.find("dropped 0 "), std::string::npos) << out.second;
    EXPECT_EQ(Run("get " + Db() + " key11000").first, 1);
    EXPECT_EQ(Run("get " + Db() + " key11600").first, 0);
}

TEST_F(KvToolTest, LiveTablesCompactFilesAndPerf) {
    {
        Options o;
        auto db = DB::Open(o, tmp_.path() / "db");
        for (int round = 0; round < 2; ++round) {
            for (int i = 0; i < 20; ++i) db->Put({}, "k" + std::to_string(10 + i), "r" + std::to_string(round));
            db->Flush();
        }
    }
    const auto tables = Run("live_tables " + Db());
    ASSERT_EQ(tables.first, 0);
    std::istringstream lines(tables.second);
    std::vector<std::string> l0;
    for (std::string line; std::getline(lines, line);) {
        if (line.rfind("L0 #", 0) == 0) l0.push_back(line.substr(4, 6));
    }
    ASSERT_EQ(l0.size(), 2u) << tables.second;
    EXPECT_NE(tables.second.find("[k10 .. k29]"), std::string::npos);

    // Naming the newer table takes the older one it overlaps too.
    const auto compacted = Run("compact_files " + Db() + " " + l0[0] + " --level=2");
    EXPECT_EQ(compacted.first, 0);
    EXPECT_EQ(compacted.second.rfind("wrote 1 tables into level 2:", 0), 0u) << compacted.second;
    const auto after = Run("live_tables " + Db()).second;
    EXPECT_EQ(after.find("L0 #"), std::string::npos);
    EXPECT_EQ(after.rfind("L2 #", 0), 0u) << after;
    EXPECT_EQ(Run("get " + Db() + " k15").second, "r1\n");

    EXPECT_EQ(Run("compact_files " + Db() + " 999999 --level=1").first, 1);
    EXPECT_EQ(Run("compact_files " + Db() + " " + l0[0]).first, 1);  // no --level

    // --perf goes to stderr: the value alone on stdout.
    const fs::path err = tmp_.path() / "err.txt";
    const std::string cmd = std::string("'") + KVSTORE_KV_TOOL_PATH + "' get " + Db() + " k15 --perf > /dev/null 2> '" +
                            err.string() + "'";
    ASSERT_EQ(std::system(cmd.c_str()), 0);
    std::ifstream in(err);
    std::stringstream ss;
    ss << in.rdbuf();
    EXPECT_NE(ss.str().find("perf: "), std::string::npos);
    EXPECT_NE(ss.str().find("tables_probed = 1"), std::string::npos) << ss.str();
}

TEST_F(KvToolTest, PrintsTheOptionsFile) {
    {
        Options o;
        o.max_open_files = 321;
        auto db = DB::Open(o, tmp_.path() / "db");
    }
    const auto out = Run("options " + Db());
    EXPECT_EQ(out.first, 0);
    EXPECT_NE(out.second.find("[DBOptions]"), std::string::npos);
    EXPECT_NE(out.second.find("max_open_files=321\n"), std::string::npos) << out.second;
    EXPECT_NE(out.second.find("[CFOptions \"default\"]"), std::string::npos);
    EXPECT_EQ(Run("options '" + (tmp_.path() / "none").string() + "'").first, 1);
}
