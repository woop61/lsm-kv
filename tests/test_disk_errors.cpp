// Disk errors injected at the POSIX layer (engine/posix_io.hpp): ENOSPC on
// writes (whole or after part of the buffer), EIO on reads and fsyncs,
// failed opens and renames, in every kind of file the DB touches.
//
// What must hold:
//   * a failed WAL append or WAL sync, or a failed manifest write, makes the
//     DB read-only (IsReadOnly(), DbWriteError on writes) but reads go on;
//   * a failed flush or compaction leaves the DB writable and is retried;
//   * a failed read throws to that reader only;
//   * after the fault is gone, reopening finds every acknowledged write.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/posix_io.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>

namespace fs = std::filesystem;

namespace {

// Fails calls of `op` on files whose name contains `name_part`, starting
// with the `skip`-th matching call, `times` times (0 = forever).
struct FaultRule {
    io::Op op;
    std::string name_part;
    int error;
    bool partial = false;
    int skip = 0;
    int times = 0;
};

class FaultInjector {
public:
    explicit FaultInjector(FaultRule rule) : rule_(std::move(rule)) {
        io::SetFaultHook([this](io::Op op, const fs::path& path) -> io::Fault {
            if (op != rule_.op || path.filename().string().find(rule_.name_part) == std::string::npos) return {};
            const int n = seen_.fetch_add(1);
            if (n < rule_.skip) return {};
            if (rule_.times > 0 && n >= rule_.skip + rule_.times) return {};
            ++injected_;
            return io::Fault{rule_.error, rule_.partial};
        });
    }
    ~FaultInjector() { io::SetFaultHook(nullptr); }
    FaultInjector(const FaultInjector&) = delete;
    FaultInjector& operator=(const FaultInjector&) = delete;

    [[nodiscard]] int injected() const { return injected_.load(); }

private:
    FaultRule rule_;
    std::atomic<int> seen_{0};
    std::atomic<int> injected_{0};
};

class DiskErrorTest : public ::testing::Test {
protected:
    Options Opts(bool background = false) {
        Options o;
        o.use_background_thread = background;
        o.table_options.sync = true;
        o.block_cache_size = 0;  // reads always reach the file
        return o;
    }
    void Open(Options o) { db_ = DB::Open(o, dir_.path()); }
    void Open() { Open(Opts()); }
    void Reopen() {
        db_.reset();
        Open();
    }
    void Put(const std::string& k, const std::string& v, bool sync = false) {
        db_->Put(WriteOptions{.sync = sync}, k, v);
        model_[k] = v;
    }
    std::optional<std::string> Get(std::string_view k) { return db_->Get(ReadOptions{}, k); }
    void ExpectModel() {
        for (const auto& [k, v] : model_) EXPECT_EQ(Get(k), v) << k;
    }
    size_t CountFiles(std::string_view suffix) const {
        size_t n = 0;
        for (const auto& e : fs::directory_iterator(dir_.path())) n += e.path().string().ends_with(suffix);
        return n;
    }

    ScopedTempDir dir_;
    std::unique_ptr<DB> db_;
    std::map<std::string, std::string> model_;
};

TEST_F(DiskErrorTest, WalAppendEnospcMakesTheDbReadOnly) {
    Open();
    for (int i = 0; i < 20; ++i) Put("k" + std::to_string(i), "v" + std::to_string(i));
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = ".log", .error = ENOSPC, .partial = true});
        try {
            db_->Put({}, "lost", "x");
            FAIL() << "the write should fail";
        } catch (const std::system_error& e) {
            EXPECT_EQ(e.code().value(), ENOSPC);
        }
        EXPECT_TRUE(db_->IsReadOnly());
        EXPECT_NE(db_->ReadOnlyReason().find("WAL"), std::string::npos) << db_->ReadOnlyReason();
    }
    // The fault is gone, but the WAL may end in half a record: stay read-only.
    EXPECT_THROW(db_->Put({}, "after", "x"), DbWriteError);
    EXPECT_THROW(db_->Flush(), DbWriteError);
    EXPECT_THROW(db_->CompactRange(std::nullopt, std::nullopt), DbWriteError);
    ExpectModel();  // reads keep working

    Reopen();  // trims the torn record
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(db_->ReadOnlyReason(), "");
    ExpectModel();
    EXPECT_EQ(Get("lost"), std::nullopt);
    Put("writable", "again");
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, WalSyncEioMakesTheDbReadOnly) {
    Open();
    Put("a", "1", /*sync=*/true);
    {
        FaultInjector f({.op = io::Op::kSync, .name_part = ".log", .error = EIO});
        EXPECT_THROW(db_->Put(WriteOptions{.sync = true}, "b", "2"), std::system_error);
    }
    EXPECT_TRUE(db_->IsReadOnly());
    EXPECT_THROW(db_->Put({}, "c", "3"), DbWriteError);
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    // "b" reached the page cache before the failed sync, so it may or may not
    // be there; either way the DB is consistent and writable.
    Put("c", "3");
    EXPECT_EQ(Get("c"), "3");
}

TEST_F(DiskErrorTest, FailedWalSyncDuringMemtableSwitchMakesTheDbReadOnly) {
    Open();
    Put("a", "1");
    {
        FaultInjector f({.op = io::Op::kSync, .name_part = ".log", .error = EIO});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_TRUE(db_->IsReadOnly());
    EXPECT_EQ(Get("a"), "1");
    Reopen();
    EXPECT_EQ(Get("a"), "1");
}

TEST_F(DiskErrorTest, FlushEnospcLeavesTheDbWritableAndIsRetried) {
    Open();
    for (int i = 0; i < 200; ++i) Put("key" + std::to_string(i), std::string(100, 'x'));
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = ".sst", .error = ENOSPC, .partial = true});
        EXPECT_THROW(db_->Flush(), std::system_error);
        EXPECT_GT(f.injected(), 0);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(CountFiles(".sst.tmp"), 0u);  // the half-written table is cleaned up
    ExpectModel();
    Put("more", "data");

    db_->Flush();  // disk has room again
    EXPECT_GE(db_->NumTableFiles(), 1u);
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, TableSyncFailureDuringFlushIsRetried) {
    Open();
    for (int i = 0; i < 50; ++i) Put("key" + std::to_string(i), "v");
    {
        FaultInjector f({.op = io::Op::kSync, .name_part = ".sst", .error = EIO, .times = 1});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    db_->Flush();
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, FailedTableRenameIsRetried) {
    Open();
    Put("a", "1");
    {
        FaultInjector f({.op = io::Op::kRename, .name_part = ".sst.tmp", .error = EIO, .times = 1});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(CountFiles(".sst.tmp"), 0u);
    db_->Flush();
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, BackgroundFlushEnospcStallsThenRecovers) {
    Options o = Opts(/*background=*/true);
    o.write_buffer_size = 4 * 1024;
    o.max_immutable_memtables = 1;
    Open(o);

    std::set<std::string> uncertain;
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = ".sst", .error = ENOSPC});
        // Writes fill memtables that can't be flushed: soon a write stalls
        // and gives up with DbWriteError instead of hanging.
        bool stalled = false;
        for (int i = 0; i < 2000 && !stalled; ++i) {
            const std::string k = "k" + std::to_string(i);
            try {
                Put(k, std::string(100, 'v'));
            } catch (const DbWriteError& e) {
                stalled = true;
                EXPECT_NE(std::string(e.what()).find("stalled"), std::string::npos) << e.what();
            }
        }
        EXPECT_TRUE(stalled);
        EXPECT_GT(db_->GetWriteStallStats().background_errors, 0u);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    ExpectModel();

    // Space is back: the next stall retries the flush, and writes go on.
    for (int i = 0; i < 200; ++i) Put("after" + std::to_string(i), std::string(100, 'w'));
    db_->Flush();
    db_->WaitForBackgroundWork();
    ExpectModel();
    db_.reset();
    Open(o);
    ExpectModel();
}

TEST_F(DiskErrorTest, ManifestWriteFailureMakesTheDbReadOnly) {
    Open();
    for (int i = 0; i < 30; ++i) Put("k" + std::to_string(i), "v");
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = "MANIFEST", .error = ENOSPC, .partial = true});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_TRUE(db_->IsReadOnly());
    EXPECT_NE(db_->ReadOnlyReason().find("manifest"), std::string::npos) << db_->ReadOnlyReason();
    ExpectModel();
    EXPECT_THROW(Put("x", "y"), DbWriteError);
    model_.erase("x");
    Reopen();  // the WAL still holds everything the flush didn't commit
    ExpectModel();
    Put("x", "y");
}

TEST_F(DiskErrorTest, ManifestSyncFailureMakesTheDbReadOnly) {
    Open();
    Put("a", "1");
    {
        FaultInjector f({.op = io::Op::kSync, .name_part = "MANIFEST", .error = EIO});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_TRUE(db_->IsReadOnly());
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, TableReadEioFailsOnlyThatRead) {
    Open();
    for (int i = 0; i < 100; ++i) Put("k" + std::to_string(i), "v" + std::to_string(i));
    db_->Flush();
    {
        FaultInjector f({.op = io::Op::kRead, .name_part = ".sst", .error = EIO});
        try {
            (void)Get("k5");
            FAIL() << "the read should fail";
        } catch (const std::system_error& e) {
            EXPECT_EQ(e.code().value(), EIO);
        }
        auto it = db_->NewIterator(ReadOptions{});
        EXPECT_THROW(it->SeekToFirst(), std::system_error);
        // Writes don't read tables: still fine.
        Put("new", "value");
    }
    EXPECT_FALSE(db_->IsReadOnly());
    ExpectModel();
    auto it = db_->NewIterator(ReadOptions{});
    size_t n = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++n;
    EXPECT_EQ(n, model_.size());
}

TEST_F(DiskErrorTest, TableOpenFailureWithATinyTableCacheFailsOnlyThatRead) {
    Options o = Opts();
    o.max_open_files = 11;  // one table open at a time
    o.disable_auto_compactions = true;
    Open(o);
    Put("a", "1");
    db_->Flush();
    Put("b", "2");
    db_->Flush();
    (void)Get("b");  // table with "a" is now closed
    {
        FaultInjector f({.op = io::Op::kOpen, .name_part = ".sst", .error = EMFILE});
        EXPECT_THROW((void)Get("a"), std::system_error);
    }
    EXPECT_EQ(Get("a"), "1");
    EXPECT_FALSE(db_->IsReadOnly());
}

TEST_F(DiskErrorTest, CompactionWriteFailureLeavesTheDbWritable) {
    Open();
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 100; ++i) Put("k" + std::to_string(i), "r" + std::to_string(round));
        db_->Flush();
    }
    const size_t tables = db_->NumTableFiles();
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = ".sst", .error = ENOSPC});
        EXPECT_THROW(db_->CompactRange(std::nullopt, std::nullopt), std::system_error);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(db_->NumTableFiles(), tables);
    EXPECT_EQ(CountFiles(".sst.tmp"), 0u);
    ExpectModel();
    db_->CompactRange(std::nullopt, std::nullopt);
    ExpectModel();
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, DirectorySyncFailureDuringSwitchChangesNothing) {
#ifdef _WIN32
    GTEST_SKIP() << "Windows has no directory fsync to fail";
#endif
    Open();
    Put("a", "1");
    const uint64_t log = db_->CurrentLogNumber();
    {
        // The directory's own path has no file name part to match on, so
        // match its name.
        FaultInjector f({.op = io::Op::kSync, .name_part = dir_.path().filename().string(), .error = EIO,
                         .times = 1});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(db_->CurrentLogNumber(), log);
    Put("b", "2");
    db_->Flush();
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, ResumeAfterAFailedWalAppend) {
    Open();
    for (int i = 0; i < 20; ++i) Put("k" + std::to_string(i), "v" + std::to_string(i));
    const uint64_t old_log = db_->CurrentLogNumber();
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = "", .error = ENOSPC, .partial = true});
        EXPECT_THROW(db_->Put({}, "lost", "x"), std::system_error);
        ASSERT_TRUE(db_->IsReadOnly());
        // Still failing: Resume reports it and the database stays read-only.
        EXPECT_THROW(db_->Resume(), std::system_error);
        EXPECT_TRUE(db_->IsReadOnly());
        EXPECT_NE(db_->ReadOnlyReason().find("resume failed"), std::string::npos) << db_->ReadOnlyReason();
    }
    db_->Resume();
    EXPECT_FALSE(db_->IsReadOnly());
    EXPECT_EQ(db_->ReadOnlyReason(), "");
    EXPECT_GT(db_->CurrentLogNumber(), old_log);
    EXPECT_FALSE(fs::exists(DB::LogFileName(dir_.path(), old_log)));  // everything it held is in tables
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    ExpectModel();
    Put("after", "resume");
    db_->Resume();  // healthy: no-op
    Reopen();
    ExpectModel();
    EXPECT_EQ(Get("lost"), std::nullopt);
}

TEST_F(DiskErrorTest, ResumeAfterAFailedManifestWrite) {
    Open();
    for (int i = 0; i < 30; ++i) Put("k" + std::to_string(i), "v");
    {
        FaultInjector f({.op = io::Op::kWrite, .name_part = "MANIFEST", .error = ENOSPC, .partial = true});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    ASSERT_TRUE(db_->IsReadOnly());
    db_->Resume();  // a new manifest: the old one may end in half a record
    Put("x", "y");
    db_->Flush();
    Reopen();
    ExpectModel();
}

TEST_F(DiskErrorTest, ResumeAfterAFailedWalSyncDuringASwitch) {
    Open();
    Put("a", "1");
    {
        FaultInjector f({.op = io::Op::kSync, .name_part = ".log", .error = EIO});
        EXPECT_THROW(db_->Flush(), std::system_error);
    }
    ASSERT_TRUE(db_->IsReadOnly());
    db_->Resume();
    EXPECT_EQ(Get("a"), "1");
    Put("b", "2", true);
    Reopen();
    ExpectModel();
}

namespace {
struct ResumeListener : EventListener {
    std::atomic<int> resumed{0};
    std::mutex mu;
    std::string reason;
    void OnResumed(const std::string& why) override {
        std::lock_guard lock(mu);
        reason = why;
        ++resumed;
    }
};
}  // namespace

TEST_F(DiskErrorTest, AutomaticResumeOnceTheFaultClears) {
    auto listener = std::make_shared<ResumeListener>();
    Options o = Opts(/*background=*/true);
    o.max_auto_resume_attempts = 50;
    o.auto_resume_interval = std::chrono::milliseconds(5);
    o.listeners.push_back(listener);
    Open(o);
    for (int i = 0; i < 20; ++i) Put("k" + std::to_string(i), "v");
    {
        // The append and the first few resumes (their manifest writes) fail.
        FaultInjector f({.op = io::Op::kWrite, .name_part = "", .error = ENOSPC, .times = 4});
        EXPECT_THROW(db_->Put({}, "lost", "x"), std::system_error);
        EXPECT_TRUE(db_->IsReadOnly());
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (db_->IsReadOnly() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        EXPECT_GE(f.injected(), 4);
    }
    ASSERT_FALSE(db_->IsReadOnly()) << db_->ReadOnlyReason();
    EXPECT_EQ(listener->resumed.load(), 1);
    {
        std::lock_guard lock(listener->mu);
        EXPECT_NE(listener->reason.find("WAL write failed"), std::string::npos) << listener->reason;
    }
    Put("after", "x");
    ExpectModel();
    db_.reset();
    Open(o);
    ExpectModel();
}

TEST_F(DiskErrorTest, AutomaticResumeGivesUp) {
    Options o = Opts();
    o.max_auto_resume_attempts = 3;
    o.auto_resume_interval = std::chrono::milliseconds(1);
    Open(o);
    Put("a", "1");
    FaultInjector f({.op = io::Op::kWrite, .name_part = "", .error = ENOSPC});
    EXPECT_THROW(db_->Put({}, "b", "2"), std::system_error);
    // Three resumes, each failing on its first write; then no more.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (f.injected() < 4 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(f.injected(), 4);
    EXPECT_TRUE(db_->IsReadOnly());
    db_.reset();  // joins the resume thread
}

TEST_F(DiskErrorTest, ResumeIsRefusedWhereItCannotWork) {
    Open();
    Put("a", "1");
    db_.reset();
    db_ = DB::OpenForReadOnly(Opts(), dir_.path());
    EXPECT_THROW(db_->Resume(), DbWriteError);
}

TEST_F(DiskErrorTest, OpenFailsCleanlyWhenTheManifestCantBeRead) {
    Open();
    Put("a", "1");
    db_.reset();
    {
        FaultInjector f({.op = io::Op::kRead, .name_part = "MANIFEST", .error = EIO});
        EXPECT_THROW(Open(), std::system_error);
    }
    Open();  // the failed open left nothing behind, not even the LOCK
    ExpectModel();
}

TEST_F(DiskErrorTest, OpenFailsCleanlyWhenTheWalCantBeRead) {
    Open();
    Put("a", "1");
    db_.reset();
    {
        FaultInjector f({.op = io::Op::kRead, .name_part = ".log", .error = EIO});
        EXPECT_THROW(Open(), std::system_error);
    }
    Open();
    ExpectModel();
}

// Random faults on every kind of call, with reopen after each read-only
// transition. Every write that returned normally must survive; a write
// that threw may or may not have happened.
TEST_F(DiskErrorTest, RandomFaultsNeverLoseAcknowledgedWrites) {
    std::mt19937 rng(12345);
    std::atomic<uint32_t> fault_permille{0};
    std::atomic<uint64_t> counter{0};
    io::ScopedFaultHook hook([&](io::Op op, const fs::path&) -> io::Fault {
        const uint32_t p = fault_permille.load();
        if (p == 0) return {};
        // Cheap deterministic pseudo-randomness, safe from any thread.
        uint64_t x = counter.fetch_add(1) * 0x9E3779B97F4A7C15ULL;
        x ^= x >> 29;
        if (x % 1000 >= p) return {};
        const int err = op == io::Op::kWrite ? ENOSPC : EIO;
        return io::Fault{err, op == io::Op::kWrite && (x & 1)};
    });

    Options o = Opts();
    o.write_buffer_size = 8 * 1024;
    o.compaction.level0_file_num_compaction_trigger = 2;
    std::map<std::string, std::optional<std::string>> model;   // nullopt = deleted
    std::map<std::string, std::set<std::optional<std::string>>> maybe;  // possible extra values

    auto open_db = [&] {
        for (int attempt = 0;; ++attempt) {
            fault_permille = attempt < 20 ? 5 : 0;  // faults during recovery too
            try {
                db_ = DB::Open(o, dir_.path());
                return;
            } catch (const std::exception& e) {
                db_.reset();
                // Without faults, opening must work: fail instead of spinning forever.
                if (attempt >= 20) throw std::runtime_error(std::string("cannot reopen without faults: ") + e.what());
            }
        }
    };
    auto verify = [&] {
        fault_permille = 0;
        for (const auto& [k, v] : model) {
            const auto got = db_->Get(ReadOptions{}, k);
            if (got == v) continue;
            const auto it = maybe.find(k);
            EXPECT_TRUE(it != maybe.end() && it->second.contains(got))
                    << k << " has " << got.value_or("<none>") << ", expected " << v.value_or("<none>");
        }
    };

    open_db();
    int reopens = 0;
    int resumes = 0;
    for (int step = 0; step < 4000; ++step) {
        fault_permille = 3;
        const std::string key = "key" + std::to_string(rng() % 300);
        const bool del = rng() % 5 == 0;
        const std::optional<std::string> value =
                del ? std::nullopt : std::optional<std::string>("v" + std::to_string(step) + std::string(rng() % 200, 'x'));
        try {
            if (step % 97 == 0) {
                db_->Flush();
            } else if (del) {
                db_->Delete(WriteOptions{.sync = step % 7 == 0}, key);
            } else {
                db_->Put(WriteOptions{.sync = step % 7 == 0}, key, *value);
            }
            if (step % 97 != 0) {
                model[key] = value;
                maybe.erase(key);
            }
        } catch (const std::exception&) {
            if (step % 97 != 0) {
                // Unknown outcome: the old or the new value.
                maybe[key].insert(model.contains(key) ? model[key] : std::nullopt);
                maybe[key].insert(value);
                if (!model.contains(key)) model[key] = std::nullopt;
            }
        }
        if (db_->IsReadOnly() && step % 2 == 0) {
            // Resume in place, faults still on for the first tries.
            verify();
            for (int attempt = 0; db_->IsReadOnly(); ++attempt) {
                fault_permille = attempt < 10 ? 5 : 0;
                try {
                    db_->Resume();
                } catch (const std::exception& e) {
                    if (attempt >= 10) throw std::runtime_error(std::string("cannot resume without faults: ") + e.what());
                }
            }
            ++resumes;
            verify();
        } else if (db_->IsReadOnly() || step % 500 == 499) {
            verify();
            db_.reset();
            open_db();
            ++reopens;
            verify();
        }
    }
    fault_permille = 0;
    db_.reset();
    open_db();
    verify();
    EXPECT_GT(reopens, 3);
    EXPECT_GE(resumes, 2);
}

}  // namespace
