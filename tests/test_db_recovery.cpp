// DB tests for the flush path, the MANIFEST and crash recovery.
//
// Crashes are simulated with Options::fault_injection_hook: the hook throws
// at a named step, the DB object is destroyed (like a dead process, it leaves
// the files exactly as they were at that step) and the database is reopened
// without the hook.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/manifest.hpp"
#include "engine/wal_writer.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

struct SimulatedCrash : std::runtime_error {
    SimulatedCrash() : std::runtime_error("simulated crash") {}
};

// Throws SimulatedCrash at the `nth` (1-based) time `point` is reached.
std::function<void(std::string_view)> CrashAt(std::string point, int nth = 1) {
    auto count = std::make_shared<int>(0);
    return [point = std::move(point), nth, count](std::string_view p) {
        if (p == point && ++*count == nth) {
            throw SimulatedCrash();
        }
    };
}

class DBRecoveryTest : public ::testing::Test {
protected:
    const fs::path& dir() const { return tmp_.path(); }

    // These tests check the exact file-level effects of each step, so they
    // run without the background thread unless a test opts in (background
    // behaviour has its own tests in test_db_background.cpp).
    void Open(Options options = {}) {
        if (!background_) options.use_background_thread = false;
        db_ = DB::Open(options, dir());
    }
    bool background_ = false;
    void Close() { db_.reset(); }
    void Reopen(Options options = {}) {
        Close();
        Open(std::move(options));
    }

    std::optional<std::string> Get(std::string_view key, std::optional<SequenceNumber> snapshot = std::nullopt) {
        ReadOptions ro;
        ro.snapshot = snapshot;
        return db_->Get(ro, key);
    }
    void Put(std::string_view k, std::string_view v) { db_->Put(WriteOptions{}, k, v); }
    void Del(std::string_view k) { db_->Delete(WriteOptions{}, k); }

    // Numbers of files on disk with the given suffix.
    std::set<uint64_t> FilesWithSuffix(std::string_view suffix) const {
        std::set<uint64_t> out;
        for (const auto& e : fs::directory_iterator(dir())) {
            const auto name = e.path().filename().string();
            if (name.ends_with(suffix)) {
                const auto digits = name.substr(0, name.size() - suffix.size());
                if (!digits.empty() && std::all_of(digits.begin(), digits.end(), ::isdigit)) {
                    out.insert(std::stoull(digits));
                }
            }
        }
        return out;
    }
    std::set<uint64_t> Logs() const { return FilesWithSuffix(".log"); }
    std::set<uint64_t> Tables() const { return FilesWithSuffix(".sst"); }
    std::vector<std::string> Manifests() const {
        std::vector<std::string> out;
        for (const auto& e : fs::directory_iterator(dir())) {
            const auto name = e.path().filename().string();
            if (name.starts_with("MANIFEST-")) out.push_back(name);
        }
        return out;
    }
    std::set<uint64_t> LiveTables() const {
        const auto v = db_->TableFileNumbers();
        return {v.begin(), v.end()};
    }
    manifest::ReadResult ReadCurrentManifest() const {
        const auto name = manifest::ReadCurrentFile(dir());
        EXPECT_TRUE(name.has_value());
        return manifest::ReadManifest(dir() / *name);
    }
    // Files on disk are exactly what the open DB references.
    void ExpectNoGarbage() const {
        db_->WaitForBackgroundWork();
        EXPECT_EQ(Tables(), LiveTables());
        EXPECT_EQ(Logs(), std::set<uint64_t>{db_->CurrentLogNumber()});
        EXPECT_EQ(Manifests(), std::vector<std::string>{manifest::ManifestBaseName(db_->ManifestFileNumber())});
        EXPECT_FALSE(fs::exists(dir() / "CURRENT.tmp"));
        for (const auto& e : fs::directory_iterator(dir())) {
            EXPECT_FALSE(e.path().filename().string().ends_with(".tmp")) << e.path();
        }
    }

    ScopedTempDir tmp_;
    std::unique_ptr<DB> db_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Flush
// ---------------------------------------------------------------------------

TEST_F(DBRecoveryTest, NewDatabaseHasManifestAndCurrent) {
    Open();
    EXPECT_TRUE(fs::exists(dir() / "CURRENT"));
    EXPECT_EQ(manifest::ReadCurrentFile(dir()), manifest::ManifestBaseName(db_->ManifestFileNumber()));
    const auto m = ReadCurrentManifest();
    EXPECT_EQ(m.state.log_number, db_->CurrentLogNumber());
    EXPECT_TRUE(m.state.files.empty());
    EXPECT_GT(m.state.next_file_number, db_->ManifestFileNumber());
    EXPECT_GT(m.state.next_file_number, db_->CurrentLogNumber());
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, FlushMovesMemTableToTableAndDeletesWal) {
    Open();
    Put("a", "1");
    Put("b", "2");
    Del("c");
    const auto old_log = db_->CurrentLogNumber();
    db_->Flush();

    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(db_->ActiveMemTableUsage(), 0u);
    ASSERT_EQ(db_->NumTableFiles(), 1u);
    EXPECT_FALSE(Logs().contains(old_log));
    EXPECT_GT(db_->CurrentLogNumber(), old_log);
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), std::nullopt);

    // The manifest knows the table and that the old WAL is obsolete.
    const auto m = ReadCurrentManifest();
    ASSERT_EQ(m.state.files.size(), 1u);
    const auto& info = m.state.files.begin()->second;
    EXPECT_EQ(info.number, db_->TableFileNumbers()[0]);
    EXPECT_EQ(info.num_entries, 3u);
    EXPECT_EQ(info.max_sequence, 3u);
    EXPECT_EQ(info.smallest.user_key(), "a");
    EXPECT_EQ(info.largest.user_key(), "c");
    EXPECT_EQ(info.file_size, fs::file_size(sstable::TableFileName(dir(), info.number)));
    EXPECT_EQ(m.state.log_number, db_->CurrentLogNumber());
    EXPECT_EQ(m.state.last_sequence, 3u);
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, FlushOfEmptyDatabaseIsNoop) {
    Open();
    const auto log = db_->CurrentLogNumber();
    db_->Flush();
    EXPECT_EQ(db_->NumTableFiles(), 0u);
    EXPECT_EQ(db_->CurrentLogNumber(), log);
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, FlushAlsoFlushesEarlierFrozenMemTables) {
    Open();
    Put("a", "1");
    db_->SwitchMemTable();
    Put("b", "2");
    db_->SwitchMemTable();
    Put("c", "3");
    ASSERT_EQ(db_->NumImmutableMemTables(), 2u);
    ASSERT_EQ(Logs().size(), 3u);
    db_->Flush();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(db_->NumTableFiles(), 3u);
    auto numbers = db_->TableFileNumbers();
    EXPECT_TRUE(std::is_sorted(numbers.rbegin(), numbers.rend()));  // newest first
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), "3");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, GetSearchesMemTablesThenTablesNewestFirst) {
    Open();
    Put("k", "table-1");
    Put("only-old", "x");
    Put("gone", "alive");
    db_->Flush();
    Put("k", "table-2");
    Del("gone");  // tombstone in a newer table hides the older value
    db_->Flush();
    ASSERT_EQ(db_->NumTableFiles(), 2u);
    EXPECT_EQ(Get("k"), "table-2");
    EXPECT_EQ(Get("gone"), std::nullopt);
    EXPECT_EQ(Get("only-old"), "x");

    Put("k", "immutable");
    db_->SwitchMemTable();
    EXPECT_EQ(Get("k"), "immutable");
    Put("k", "active");
    EXPECT_EQ(Get("k"), "active");
    Put("gone", "revived");
    EXPECT_EQ(Get("gone"), "revived");
    Del("only-old");  // tombstone in memtable hides table value
    EXPECT_EQ(Get("only-old"), std::nullopt);
    EXPECT_EQ(Get("missing"), std::nullopt);
    EXPECT_EQ(Get(""), std::nullopt);
    EXPECT_EQ(Get("zzzz"), std::nullopt);  // outside every table's key range
}

TEST_F(DBRecoveryTest, SnapshotReadsSeeOlderVersionsInTables) {
    Open();
    Put("k", "v1");
    const auto s1 = db_->LastSequence();
    db_->Flush();
    Put("k", "v2");
    const auto s2 = db_->LastSequence();
    Del("k");
    const auto s3 = db_->LastSequence();
    db_->Flush();
    Put("k", "v4");

    EXPECT_EQ(Get("k", 0), std::nullopt);
    EXPECT_EQ(Get("k", s1), "v1");
    EXPECT_EQ(Get("k", s2), "v2");
    EXPECT_EQ(Get("k", s3), std::nullopt);
    EXPECT_EQ(Get("k"), "v4");

    Reopen();  // same answers once everything is in tables
    EXPECT_EQ(Get("k", s1), "v1");
    EXPECT_EQ(Get("k", s2), "v2");
    EXPECT_EQ(Get("k", s3), std::nullopt);
    EXPECT_EQ(Get("k"), "v4");
}

// ---------------------------------------------------------------------------
// Reopen
// ---------------------------------------------------------------------------

TEST_F(DBRecoveryTest, ReopenWithOnlyTablesKeepsDataAndSequence) {
    Open();
    Put("a", "1");
    Put("b", "2");
    Del("a");
    db_->Flush();
    const auto tables = LiveTables();
    Reopen();

    EXPECT_EQ(LiveTables(), tables);
    EXPECT_EQ(Get("a"), std::nullopt);
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(db_->LastSequence(), 3u);
    Put("c", "3");
    EXPECT_EQ(db_->LastSequence(), 4u);  // never reuses a sequence number
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, LastSequenceSurvivesWhenNoWalHasData) {
    Open();
    for (int i = 0; i < 10; ++i) Put("k" + std::to_string(i), "v");
    db_->Flush();
    Reopen();
    Reopen();  // the second open sees only tables + an empty WAL
    EXPECT_EQ(db_->LastSequence(), 10u);
    EXPECT_EQ(ReadCurrentManifest().state.last_sequence, 10u);
}

TEST_F(DBRecoveryTest, ReopenConvertsWalsToTables) {
    Open();
    Put("a", "1");
    db_->SwitchMemTable();
    Put("b", "2");
    Del("a");
    const auto logs_before = Logs();
    ASSERT_EQ(logs_before.size(), 2u);
    Reopen();

    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(db_->NumTableFiles(), 2u);  // one table per recovered WAL
    for (auto n : logs_before) EXPECT_FALSE(Logs().contains(n));
    EXPECT_EQ(Get("a"), std::nullopt);
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(db_->LastSequence(), 3u);
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, EveryOpenWritesFreshManifest) {
    Open();
    Put("a", "1");
    const auto first = db_->ManifestFileNumber();
    Reopen();
    const auto second = db_->ManifestFileNumber();
    EXPECT_GT(second, first);
    EXPECT_FALSE(fs::exists(manifest::ManifestFileName(dir(), first)));
    EXPECT_EQ(Get("a"), "1");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, FileNumbersAreNeverReused) {
    Open();
    std::set<uint64_t> seen{db_->CurrentLogNumber(), db_->ManifestFileNumber()};
    for (int round = 0; round < 5; ++round) {
        Put("k" + std::to_string(round), "v");
        db_->Flush();
        for (auto n : db_->TableFileNumbers()) seen.insert(n);
        EXPECT_TRUE(seen.insert(db_->CurrentLogNumber()).second);
        Reopen();
        EXPECT_TRUE(seen.insert(db_->CurrentLogNumber()).second);
        EXPECT_TRUE(seen.insert(db_->ManifestFileNumber()).second);
    }
}

TEST_F(DBRecoveryTest, ManifestRotatesWhenTooLarge) {
    Options opts;
    opts.max_manifest_file_size = 1;  // every edit starts a new manifest
    opts.disable_auto_compactions = true;  // keep one table per flush
    Open(opts);
    std::map<std::string, std::string> model;
    uint64_t prev_manifest = db_->ManifestFileNumber();
    for (int i = 0; i < 5; ++i) {
        const std::string key = "k" + std::to_string(i);
        Put(key, "v" + std::to_string(i));
        model[key] = "v" + std::to_string(i);
        db_->Flush();
        EXPECT_GT(db_->ManifestFileNumber(), prev_manifest);
        prev_manifest = db_->ManifestFileNumber();
        EXPECT_EQ(Manifests().size(), 1u);
        EXPECT_EQ(ReadCurrentManifest().edits, 1u);  // snapshot only
        EXPECT_EQ(ReadCurrentManifest().state.files.size(), static_cast<size_t>(i + 1));
    }
    Reopen(opts);
    for (const auto& [k, v] : model) EXPECT_EQ(Get(k), v);
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, OpenRemovesLeftoverFilesButNotForeignOnes) {
    Open();
    Put("a", "1");
    db_->Flush();
    Close();
    std::ofstream(dir() / "000900.sst") << "orphan table";
    std::ofstream(dir() / "000901.sst.tmp") << "half-written table";
    std::ofstream(dir() / "MANIFEST-000902") << "stale manifest";
    std::ofstream(dir() / "000003.log");  // below log_number: obsolete
    std::ofstream(dir() / "CURRENT.tmp") << "MANIFEST-000999\n";
    std::ofstream(dir() / "notes.txt") << "user file";
    std::ofstream(dir() / "backup.log.bak") << "user file";
    Open();

    EXPECT_EQ(Get("a"), "1");
    ExpectNoGarbage();
    EXPECT_TRUE(fs::exists(dir() / "notes.txt"));
    EXPECT_TRUE(fs::exists(dir() / "backup.log.bak"));
    EXPECT_GT(db_->CurrentLogNumber(), 902u);  // numbers continue past anything seen
}

TEST_F(DBRecoveryTest, OpensDatabaseCreatedBeforeManifestsExisted) {
    // Old layout: WAL files and LOCK only.
    {
        WalWriter w(DB::LogFileName(dir(), 1));
        w.AddRecord(1, ValueType::kTypeValue, "a", "1");
        w.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    {
        WalWriter w(DB::LogFileName(dir(), 2));
        w.AddRecord(3, ValueType::kTypeDeletion, "a", "");
    }
    Open();
    EXPECT_EQ(Get("a"), std::nullopt);
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(db_->LastSequence(), 3u);
    EXPECT_TRUE(fs::exists(dir() / "CURRENT"));
    ExpectNoGarbage();
}

// ---------------------------------------------------------------------------
// Damaged metadata
// ---------------------------------------------------------------------------

TEST_F(DBRecoveryTest, TornManifestTailIsIgnored) {
    Open();
    Put("a", "1");
    db_->Flush();
    Put("b", "2");
    const auto name = *manifest::ReadCurrentFile(dir());
    Close();
    // A crash in the middle of appending an edit: header promises 100 bytes,
    // only 3 arrived. That edit was never acknowledged.
    std::string partial(8, '\0');
    coding::EncodeFixed32(partial.data() + 4, 100);
    partial += "abc";
    std::ofstream(dir() / name, std::ios::binary | std::ios::app) << partial;
    Open();
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, CorruptManifestFailsOpen) {
    Open();
    Put("a", "1");
    db_->Flush();
    const auto name = *manifest::ReadCurrentFile(dir());
    Close();
    {
        std::fstream f(dir() / name, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(-1, std::ios::end);
        f.put('\x7f');
    }
    EXPECT_THROW(Open(), ManifestCorruptionError);
    EXPECT_TRUE(fs::exists(dir() / name));  // nothing deleted on failure
}

TEST_F(DBRecoveryTest, MissingLiveTableFailsOpen) {
    Open();
    Put("a", "1");
    db_->Flush();
    const auto table = db_->TableFileNumbers()[0];
    Close();
    fs::remove(sstable::TableFileName(dir(), table));
    EXPECT_THROW(Open(), ManifestCorruptionError);
}

TEST_F(DBRecoveryTest, TruncatedLiveTableFailsOpen) {
    Open();
    Put("a", "1");
    db_->Flush();
    const auto path = sstable::TableFileName(dir(), db_->TableFileNumbers()[0]);
    Close();
    fs::resize_file(path, fs::file_size(path) - 1);
    EXPECT_THROW(Open(), ManifestCorruptionError);
}

TEST_F(DBRecoveryTest, MissingCurrentWithTablesFailsOpen) {
    Open();
    Put("a", "1");
    db_->Flush();
    Close();
    fs::remove(dir() / "CURRENT");
    EXPECT_THROW(Open(), ManifestCorruptionError);
}

TEST_F(DBRecoveryTest, CurrentPointingNowhereFailsOpen) {
    Open();
    Close();
    std::ofstream(dir() / "CURRENT", std::ios::trunc | std::ios::binary) << "MANIFEST-424242\n";
    EXPECT_THROW(Open(), std::system_error);
}

// ---------------------------------------------------------------------------
// Crash at every step of the protocols
// ---------------------------------------------------------------------------

class DBCrashPointTest : public DBRecoveryTest, public ::testing::WithParamInterface<const char*> {};

// Crash during a flush triggered by Flush(); the data must survive either via
// the WAL (not committed yet) or via the table (committed).
TEST_P(DBCrashPointTest, CrashDuringFlushLosesNothing) {
    Options crashing;
    crashing.fault_injection_hook = CrashAt(GetParam());
    Open(crashing);
    Put("a", "1");
    Put("b", "2");
    Del("a");
    Put("c", "3");
    EXPECT_THROW(db_->Flush(), SimulatedCrash);
    Close();

    Open();
    EXPECT_EQ(Get("a"), std::nullopt);
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), "3");
    EXPECT_EQ(db_->LastSequence(), 4u);
    EXPECT_EQ(db_->NumTableFiles(), 1u);  // never two copies of the same data
    ExpectNoGarbage();

    Put("d", "4");
    EXPECT_EQ(db_->LastSequence(), 5u);
    Reopen();
    EXPECT_EQ(Get("d"), "4");
    EXPECT_EQ(Get("b"), "2");
}

INSTANTIATE_TEST_SUITE_P(FlushSteps, DBCrashPointTest,
                         ::testing::Values("flush:after_table_written", "manifest:write",
                                           "flush:before_log_delete"));

TEST_F(DBRecoveryTest, CrashBeforeLogDeleteLeavesObsoleteWalThatOpenRemoves) {
    Options crashing;
    crashing.fault_injection_hook = CrashAt("flush:before_log_delete");
    Open(crashing);
    Put("a", "1");
    const auto log = db_->CurrentLogNumber();
    EXPECT_THROW(db_->Flush(), SimulatedCrash);
    // The table is committed and readable even though the WAL is still there.
    EXPECT_EQ(db_->NumTableFiles(), 1u);
    EXPECT_TRUE(Logs().contains(log));
    EXPECT_EQ(Get("a"), "1");
    Close();
    Open();
    EXPECT_FALSE(Logs().contains(log));
    EXPECT_EQ(Get("a"), "1");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, CrashBeforeTableIsCommittedLeavesOrphanThatOpenRemoves) {
    Options crashing;
    crashing.fault_injection_hook = CrashAt("flush:after_table_written");
    Open(crashing);
    Put("a", "1");
    EXPECT_THROW(db_->Flush(), SimulatedCrash);
    EXPECT_EQ(Tables().size(), 1u);      // file exists ...
    EXPECT_EQ(db_->NumTableFiles(), 0u);  // ... but is not live
    Close();
    Open();
    EXPECT_EQ(Get("a"), "1");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, FailedFlushIsRetriedAndDbStaysWritable) {
    Options opts;
    opts.fault_injection_hook = CrashAt("flush:after_table_written");
    Open(opts);
    Put("a", "1");
    EXPECT_THROW(db_->Flush(), SimulatedCrash);
    EXPECT_EQ(db_->NumImmutableMemTables(), 1u);  // still in memory, still readable
    EXPECT_EQ(Get("a"), "1");
    Put("b", "2");  // table write failures do not make the DB read-only
    db_->Flush();   // hook fires only once
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, ManifestWriteFailureMakesDbReadOnly) {
    Options opts;
    opts.fault_injection_hook = CrashAt("manifest:write");
    Open(opts);
    Put("a", "1");
    EXPECT_THROW(db_->Flush(), SimulatedCrash);
    EXPECT_THROW(Put("b", "2"), DbWriteError);
    EXPECT_THROW(db_->Flush(), DbWriteError);
    EXPECT_EQ(Get("a"), "1");  // reads still work
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    Put("b", "2");
    EXPECT_EQ(Get("b"), "2");
}

TEST_F(DBRecoveryTest, FlushFailureInsidePutDoesNotApplyTheWrite) {
    Options opts;
    opts.write_buffer_size = 1;  // every write after the first switches + flushes
    opts.use_background_thread = false;  // the flush runs inside Put()
    opts.fault_injection_hook = CrashAt("flush:after_table_written");
    Open(opts);
    Put("a", "1");
    EXPECT_THROW(Put("b", "2"), SimulatedCrash);
    EXPECT_EQ(Get("b"), std::nullopt);
    EXPECT_EQ(db_->LastSequence(), 1u);
    Put("b", "2");  // retry succeeds and flushes the pending memtable
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(db_->LastSequence(), 2u);
}

class DBRecoveryCrashTest : public DBRecoveryTest, public ::testing::WithParamInterface<const char*> {};

// Crash during Open() while it converts WALs to tables and swaps manifests.
// The old manifest + WALs remain authoritative until CURRENT is switched.
TEST_P(DBRecoveryCrashTest, CrashDuringRecoveryLosesNothing) {
    Open();
    Put("a", "1");
    Put("b", "2");
    db_->Flush();
    Put("b", "3");
    db_->SwitchMemTable();
    Del("a");
    Put("c", "4");
    Close();

    Options crashing;
    crashing.fault_injection_hook = CrashAt(GetParam());
    EXPECT_THROW(Open(crashing), SimulatedCrash);

    for (int i = 0; i < 2; ++i) {  // and again after a clean reopen
        Open();
        EXPECT_EQ(Get("a"), std::nullopt);
        EXPECT_EQ(Get("b"), "3");
        EXPECT_EQ(Get("c"), "4");
        EXPECT_EQ(db_->LastSequence(), 5u);
        EXPECT_EQ(db_->NumTableFiles(), 3u);
        ExpectNoGarbage();
        Close();
    }
}

INSTANTIATE_TEST_SUITE_P(RecoverySteps, DBRecoveryCrashTest,
                         ::testing::Values("recover:after_log_flushed", "manifest:before_set_current",
                                           "recover:before_delete_obsolete"));

TEST_F(DBRecoveryTest, CrashWhileCreatingNewDatabase) {
    Options crashing;
    crashing.fault_injection_hook = CrashAt("manifest:before_set_current");
    // The first manifest of a new DB is installed without the hook, the
    // crash hits the second step (fresh manifest after recovery).
    EXPECT_THROW(Open(crashing), SimulatedCrash);
    Open();
    Put("a", "1");
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    ExpectNoGarbage();
}

// Random writes with a crash injected at the k-th flush step. Every write
// that returned before the crash must be there after reopening.
TEST_F(DBRecoveryTest, RandomCrashesPreserveAcknowledgedWrites) {
    const char* points[] = {"flush:after_table_written", "manifest:write", "flush:before_log_delete",
                            "recover:after_log_flushed", "manifest:before_set_current",
                            "recover:before_delete_obsolete"};
    std::mt19937 rng(2024);
    std::map<std::string, std::string> model;

    Options base;
    base.write_buffer_size = 2 * 1024;
    // Crashes must surface in the writing thread (background-thread crashes
    // are covered in test_db_background.cpp).
    base.use_background_thread = false;
    Open(base);
    for (int round = 0; round < 30; ++round) {
        Options crashing = base;
        crashing.fault_injection_hook = CrashAt(points[rng() % std::size(points)], 1 + static_cast<int>(rng() % 3));
        Close();
        try {
            Open(crashing);
            for (int i = 0; i < 200; ++i) {
                const std::string key = "k" + std::to_string(rng() % 150);
                if (rng() % 6 == 0) {
                    Del(key);
                    model.erase(key);
                } else {
                    const std::string value = std::to_string(round) + ":" + std::to_string(i) +
                                              std::string(rng() % 40, 'x');
                    Put(key, value);
                    model[key] = value;
                }
                if (rng() % 50 == 0) db_->Flush();
            }
        } catch (const SimulatedCrash&) {
        } catch (const DbWriteError&) {
            // after a simulated manifest write failure
        }
        Close();
        Open(base);
        for (int k = 0; k < 150; ++k) {
            const std::string key = "k" + std::to_string(k);
            auto it = model.find(key);
            ASSERT_EQ(Get(key), it == model.end() ? std::nullopt : std::optional<std::string>(it->second))
                    << "round " << round << " key " << key;
        }
        ExpectNoGarbage();
    }
}

// ---------------------------------------------------------------------------
// Model checks and concurrency
// ---------------------------------------------------------------------------

TEST_F(DBRecoveryTest, RandomOpsWithFlushesAndReopensMatchModel) {
    background_ = true;
    Options opts;
    opts.write_buffer_size = 4 * 1024;
    Open(opts);
    std::mt19937 rng(777);
    std::map<std::string, std::string> model;
    auto check = [&] {
        for (int k = 0; k < 400; ++k) {
            const std::string key = "key" + std::to_string(k);
            auto it = model.find(key);
            ASSERT_EQ(Get(key), it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << key;
        }
    };
    for (int i = 0; i < 20000; ++i) {
        const std::string key = "key" + std::to_string(rng() % 400);
        switch (rng() % 100) {
            case 0:
                db_->Flush();
                break;
            case 1:
                db_->SwitchMemTable();
                break;
            case 2:
                if (i % 7 == 0) Reopen(opts);
                break;
            default:
                if (rng() % 5 == 0) {
                    Del(key);
                    model.erase(key);
                } else {
                    const std::string value = std::to_string(i) + std::string(rng() % 100, 'v');
                    Put(key, value);
                    model[key] = value;
                }
        }
        if (i % 2500 == 0) check();
    }
    // Flushes and compactions ran along the way (the counters restart on
    // every reopen, so only the table count is checked here).
    EXPECT_GT(db_->NumTableFiles(), 0u);
    check();
    Reopen(opts);
    check();
    ExpectNoGarbage();
}

TEST_F(DBRecoveryTest, ReadersRunConcurrentlyWithFlushes) {
    background_ = true;
    Options opts;
    opts.write_buffer_size = 8 * 1024;
    Open(opts);
    // Stable keys that readers check throughout.
    for (int i = 0; i < 100; ++i) Put("stable" + std::to_string(i), "v" + std::to_string(i));

    std::atomic<bool> done{false};
    std::atomic<int> bad{0};
    std::atomic<long> reads{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937 rng(static_cast<unsigned>(r));
            while (!done.load()) {
                const int i = static_cast<int>(rng() % 100);
                if (Get("stable" + std::to_string(i)) != "v" + std::to_string(i)) bad.fetch_add(1);
                reads.fetch_add(1);
            }
        });
    }
    std::thread writer([&] {
        for (int i = 0; i < 3000; ++i) {
            Put("w" + std::to_string(i), std::string(64, 'x'));
            if (i % 500 == 0) db_->Flush();
        }
    });
    writer.join();
    done = true;
    for (auto& t : readers) t.join();

    EXPECT_EQ(bad.load(), 0);
    EXPECT_GT(reads.load(), 0);
    // Readers also ran alongside compactions, which replace tables.
    const CompactionStats stats = db_->GetCompactionStats();
    EXPECT_GT(stats.compactions + stats.trivial_moves, 0u);
    EXPECT_GT(db_->NumTableFiles(), 0u);
    for (int i = 0; i < 3000; i += 97) EXPECT_EQ(Get("w" + std::to_string(i)), std::string(64, 'x'));
}
