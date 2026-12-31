#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/wal_reader.hpp"
#include "table/flush.hpp"
#include "table/table.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "engine/posix_io.hpp"

namespace fs = std::filesystem;

namespace {

class DBTest : public ::testing::Test {
protected:
    void SetUp() override {
        const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
        dir_ = fs::temp_directory_path() /
               ("lsm_db_" + std::string(info->name()) + "_" + std::to_string(io::ProcessId()));
        fs::remove_all(dir_);
    }
    void TearDown() override {
        db_.reset();
        fs::remove_all(dir_);
    }

    // These tests check the exact file-level effects of each call, so they
    // run without the background thread unless a test opts in (background
    // behaviour has its own tests in test_db_background.cpp).
    void Open(Options options = {}) {
        if (!background_) options.use_background_thread = false;
        db_ = DB::Open(options, dir_);
    }
    bool background_ = false;
    void Reopen(Options options = {}) {
        db_.reset();
        Open(options);
    }

    std::optional<std::string> Get(std::string_view key, std::optional<SequenceNumber> snapshot = std::nullopt) {
        ReadOptions ro;
        ro.snapshot = snapshot;
        return db_->Get(ro, key);
    }
    void Put(std::string_view k, std::string_view v, bool sync = false) { db_->Put(WriteOptions{.sync = sync}, k, v); }
    void Del(std::string_view k) { db_->Delete(WriteOptions{}, k); }

    std::vector<uint64_t> LogNumbers() const {
        std::vector<uint64_t> out;
        for (const auto& e : fs::directory_iterator(dir_)) {
            const auto name = e.path().filename().string();
            if (name.ends_with(".log")) {
                out.push_back(std::stoull(name.substr(0, name.size() - 4)));
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    std::vector<WalRecord> ReadLog(uint64_t number) const {
        WalReader reader(DB::LogFileName(dir_, number));
        std::vector<WalRecord> out;
        WalRecord rec;
        while (reader.ReadRecord(rec) == WalReadStatus::kOk) out.push_back(rec);
        return out;
    }

    // Every entry of a table, in order.
    std::vector<std::pair<InternalKey, std::string>> ReadTable(uint64_t number) const {
        auto table = sstable::Table::Open(sstable::TableFileName(dir_, number));
        std::vector<std::pair<InternalKey, std::string>> out;
        auto it = table->NewIterator();
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            const auto parsed = sstable::ParseInternalKey(it.key());
            out.emplace_back(InternalKey(parsed.user_key, parsed.sequence, parsed.type), std::string(it.value()));
        }
        return out;
    }

    fs::path dir_;
    std::unique_ptr<DB> db_;
};

}  // namespace

TEST_F(DBTest, EmptyDatabase) {
    Open();
    EXPECT_EQ(db_->LastSequence(), 0u);
    EXPECT_EQ(Get("anything"), std::nullopt);
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_TRUE(fs::exists(dir_ / "LOCK"));
}

TEST_F(DBTest, PutGetOverwrite) {
    Open();
    Put("user:1", "alice");
    Put("user:2", "bob");
    EXPECT_EQ(Get("user:1"), "alice");
    EXPECT_EQ(Get("user:2"), "bob");
    EXPECT_EQ(Get("user:3"), std::nullopt);

    Put("user:1", "alice-v2");
    EXPECT_EQ(Get("user:1"), "alice-v2");
    EXPECT_EQ(Get("user:2"), "bob");
}

TEST_F(DBTest, DeleteHidesValueAndPutRevivesIt) {
    Open();
    Put("k", "v1");
    Del("k");
    EXPECT_EQ(Get("k"), std::nullopt);
    Del("never-existed");  // deleting a missing key is fine
    EXPECT_EQ(Get("never-existed"), std::nullopt);
    Put("k", "v2");
    EXPECT_EQ(Get("k"), "v2");
}

TEST_F(DBTest, EmptyValueIsNotADeletion) {
    Open();
    Put("k", "");
    EXPECT_EQ(Get("k"), std::string());
    Put("", "empty-key");
    EXPECT_EQ(Get(""), "empty-key");
}

TEST_F(DBTest, SequenceNumberIsGlobalAndCountsEveryWrite) {
    Open();
    Put("a", "1");
    EXPECT_EQ(db_->LastSequence(), 1u);
    Put("b", "2");
    Del("a");
    EXPECT_EQ(db_->LastSequence(), 3u);

    db_->SwitchMemTable();
    Put("c", "3");  // continues in the new memtable, does not restart at 1
    EXPECT_EQ(db_->LastSequence(), 4u);

    const auto logs = LogNumbers();
    ASSERT_EQ(logs.size(), 2u);
    auto first = ReadLog(logs[0]);
    auto second = ReadLog(logs[1]);
    ASSERT_EQ(first.size(), 3u);
    ASSERT_EQ(second.size(), 1u);
    EXPECT_EQ(first[0].sequence, 1u);
    EXPECT_EQ(first[1].sequence, 2u);
    EXPECT_EQ(first[2].sequence, 3u);
    EXPECT_EQ(first[2].type, ValueType::kTypeDeletion);
    EXPECT_EQ(second[0].sequence, 4u);
    EXPECT_EQ(second[0].key, "c");
}

TEST_F(DBTest, SnapshotReadsAcrossMemTables) {
    Open();
    Put("k", "v1");                         // seq 1
    const SequenceNumber s1 = db_->LastSequence();
    db_->SwitchMemTable();
    Put("k", "v2");                         // seq 2
    const SequenceNumber s2 = db_->LastSequence();
    Del("k");                               // seq 3
    const SequenceNumber s3 = db_->LastSequence();
    db_->SwitchMemTable();
    Put("k", "v4");                         // seq 4

    EXPECT_EQ(Get("k", 0), std::nullopt);
    EXPECT_EQ(Get("k", s1), "v1");
    EXPECT_EQ(Get("k", s2), "v2");
    EXPECT_EQ(Get("k", s3), std::nullopt);
    EXPECT_EQ(Get("k"), "v4");
}

TEST_F(DBTest, ActiveMemTableShadowsImmutable) {
    Open();
    Put("a", "old-a");
    Put("b", "old-b");
    Put("c", "old-c");
    db_->SwitchMemTable();
    EXPECT_EQ(db_->NumImmutableMemTables(), 1u);

    Put("a", "new-a");
    Del("b");
    EXPECT_EQ(Get("a"), "new-a");
    EXPECT_EQ(Get("b"), std::nullopt);  // tombstone in active hides immutable value
    EXPECT_EQ(Get("c"), "old-c");       // falls through to immutable
}

TEST_F(DBTest, NewerImmutableShadowsOlderImmutable) {
    Open();
    Put("k", "first");
    db_->SwitchMemTable();
    Del("k");
    db_->SwitchMemTable();
    Put("other", "x");
    EXPECT_EQ(db_->NumImmutableMemTables(), 2u);
    EXPECT_EQ(Get("k"), std::nullopt);
}

TEST_F(DBTest, SwitchOnEmptyMemTableIsNoop) {
    Open();
    const auto log = db_->CurrentLogNumber();
    db_->SwitchMemTable();
    EXPECT_EQ(db_->NumImmutableMemTables(), 0u);
    EXPECT_EQ(db_->CurrentLogNumber(), log);
}

TEST_F(DBTest, WriteBufferSizeTriggersFlush) {
    Options opts;
    opts.write_buffer_size = 4 * 1024;
    opts.use_background_thread = false;  // checks the synchronous flush path
    Open(opts);

    std::map<std::string, std::string> expected;
    for (int i = 0; i < 500; ++i) {
        const std::string key = "key" + std::to_string(i);
        const std::string value = "value-" + std::to_string(i) + std::string(32, 'x');
        Put(key, value);
        expected[key] = value;
        EXPECT_LE(db_->ActiveMemTableUsage(), opts.write_buffer_size + 1024);
        // Flush is synchronous: a frozen memtable never outlives the write
        // that froze it, and only the current WAL is left on disk.
        ASSERT_EQ(db_->NumImmutableMemTables(), 0u);
        ASSERT_EQ(LogNumbers().size(), 1u);
    }
    EXPECT_GT(db_->NumTableFiles(), 1u);
    EXPECT_EQ(db_->LastSequence(), 500u);

    for (const auto& [k, v] : expected) {
        EXPECT_EQ(Get(k), v) << k;
    }

    // Tables + the current WAL hold every write exactly once.
    db_->Flush();
    std::vector<SequenceNumber> seqs;
    for (auto n : db_->TableFileNumbers()) {
        for (const auto& [ikey, value] : ReadTable(n)) {
            seqs.push_back(ikey.sequence_number());
            EXPECT_EQ(expected.at(std::string(ikey.user_key())), value);
        }
    }
    std::sort(seqs.begin(), seqs.end());
    ASSERT_EQ(seqs.size(), 500u);
    for (size_t i = 0; i < seqs.size(); ++i) {
        EXPECT_EQ(seqs[i], i + 1);
    }
}

TEST_F(DBTest, ReopenRecoversDataAndSequence) {
    Open();
    Put("a", "1");
    Put("b", "2");
    Del("a");
    Put("c", "3");
    Reopen();

    EXPECT_EQ(Get("a"), std::nullopt);
    EXPECT_EQ(Get("b"), "2");
    EXPECT_EQ(Get("c"), "3");
    EXPECT_EQ(db_->LastSequence(), 4u);

    Put("d", "4");
    EXPECT_EQ(db_->LastSequence(), 5u);  // continues, never reuses a number
    Reopen();
    EXPECT_EQ(Get("d"), "4");
    EXPECT_EQ(db_->LastSequence(), 5u);
}

TEST_F(DBTest, ReopenRecoversMultipleLogsInOrder) {
    Options opts;
    Open(opts);
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 100; ++i) {
            Put("key" + std::to_string(i), "round" + std::to_string(round));
        }
        db_->SwitchMemTable();  // freeze without flushing: one WAL per round
    }
    Del("key7");
    ASSERT_EQ(LogNumbers().size(), 4u);
    ASSERT_EQ(db_->NumTableFiles(), 0u);
    const SequenceNumber last = db_->LastSequence();
    Reopen(opts);

    EXPECT_EQ(db_->LastSequence(), last);
    for (int i = 0; i < 100; ++i) {
        if (i == 7) {
            EXPECT_EQ(Get("key7"), std::nullopt);
        } else {
            EXPECT_EQ(Get("key" + std::to_string(i)), "round2") << i;
        }
    }
}

TEST_F(DBTest, ReopenRemovesEmptyLogs) {
    Open();
    const auto empty_log = db_->CurrentLogNumber();
    Reopen();  // first log never got a write
    const auto logs = LogNumbers();
    EXPECT_EQ(std::count(logs.begin(), logs.end(), empty_log), 0);
    EXPECT_EQ(logs.size(), 1u);
    EXPECT_GT(db_->CurrentLogNumber(), empty_log);
}

TEST_F(DBTest, TornTailInNewestLogIsDropped) {
    Open();
    Put("a", "1");
    Put("b", "2");
    const auto log = db_->CurrentLogNumber();
    db_.reset();

    const auto path = DB::LogFileName(dir_, log);
    fs::resize_file(path, fs::file_size(path) - 2);  // crash mid-append of "b"
    Open();

    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), std::nullopt);
    EXPECT_EQ(db_->LastSequence(), 1u);
    // The good prefix was flushed to a table and the log deleted.
    EXPECT_FALSE(fs::exists(DB::LogFileName(dir_, log)));
    ASSERT_EQ(db_->NumTableFiles(), 1u);
    ASSERT_EQ(ReadTable(db_->TableFileNumbers()[0]).size(), 1u);

    Put("c", "3");
    EXPECT_EQ(db_->LastSequence(), 2u);
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("c"), "3");
}

TEST_F(DBTest, CorruptionInOlderLogFailsOpen) {
    Open();
    Put("a", "1");
    Put("b", "2");
    const auto old_log = db_->CurrentLogNumber();
    db_->SwitchMemTable();
    Put("c", "3");
    db_.reset();

    {
        const auto path = DB::LogFileName(dir_, old_log);
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(-1, std::ios::end);
        f.put('Z');  // damage last value byte of record "b"
    }
    EXPECT_THROW(Open(), WalCorruptionError);
}

TEST_F(DBTest, TornTailInOlderLogFailsOpen) {
    Open();
    Put("a", "1");
    Put("b", "2");
    const auto old_log = db_->CurrentLogNumber();
    db_->SwitchMemTable();
    Put("c", "3");
    db_.reset();

    const auto path = DB::LogFileName(dir_, old_log);
    const auto size = fs::file_size(path);
    fs::resize_file(path, size - 2);
    EXPECT_THROW(Open(), WalCorruptionError);
    EXPECT_EQ(fs::file_size(path), size - 2);  // older log is left for inspection
}

// A log opened by a switch or a recovery that failed before anything reached
// it (found with injected faults: every later Open refused the torn log
// before it). An empty log holds nothing, so the torn one is still the last
// written.
TEST_F(DBTest, TornTailBeforeOnlyEmptyLogsIsDropped) {
    Open();
    Put("a", "1");
    Put("b", "2");
    const auto log = db_->CurrentLogNumber();
    db_.reset();

    const auto path = DB::LogFileName(dir_, log);
    fs::resize_file(path, fs::file_size(path) - 2);
    std::ofstream(DB::LogFileName(dir_, log + 5), std::ios::binary).close();
    std::ofstream(DB::LogFileName(dir_, log + 6), std::ios::binary).close();
    Open();
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("b"), std::nullopt);
    Put("c", "3");
    Reopen();
    EXPECT_EQ(Get("a"), "1");
    EXPECT_EQ(Get("c"), "3");
    EXPECT_FALSE(fs::exists(DB::LogFileName(dir_, log + 5)));
}

TEST_F(DBTest, CorruptionInNewestLogFailsOpen) {
    Open();
    Put("a", "1");
    Put("b", "2");
    const auto log = db_->CurrentLogNumber();
    db_.reset();
    {
        std::fstream f(DB::LogFileName(dir_, log), std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(-1, std::ios::end);
        f.put('Z');  // complete record with a bad checksum is not a torn tail
    }
    EXPECT_THROW(Open(), WalCorruptionError);
}

TEST_F(DBTest, OversizedRecordIsRejectedWithoutBreakingWrites) {
    Open();
    const std::string huge(wal::kMaxPayloadSize, 'x');
    EXPECT_THROW(Put("big", huge), std::invalid_argument);
    EXPECT_EQ(db_->LastSequence(), 0u);
    Put("small", "ok");  // DB still accepts writes
    EXPECT_EQ(Get("small"), "ok");
    EXPECT_EQ(Get("big"), std::nullopt);
}

TEST_F(DBTest, SyncWriteIsOnDiskBeforeReturn) {
    Open();
    Put("durable", "yes", /*sync=*/true);
    // Read the log through a separate file descriptor while the DB is open.
    auto recs = ReadLog(db_->CurrentLogNumber());
    ASSERT_EQ(recs.size(), 1u);
    EXPECT_EQ(recs[0].key, "durable");
    EXPECT_EQ(recs[0].value, "yes");
    EXPECT_EQ(recs[0].sequence, 1u);
    EXPECT_EQ(recs[0].type, ValueType::kTypeValue);
}

TEST_F(DBTest, SecondOpenOfSameDirectoryFails) {
    Open();
    EXPECT_THROW(DB::Open(Options{}, dir_), std::system_error);
    db_.reset();
    EXPECT_NO_THROW(Open());  // lock is released on close
}

TEST_F(DBTest, CreateIfMissingAndErrorIfExists) {
    Options no_create;
    no_create.create_if_missing = false;
    EXPECT_THROW(DB::Open(no_create, dir_), std::runtime_error);
    EXPECT_FALSE(fs::exists(dir_));

    Open();
    db_.reset();

    Options must_be_new;
    must_be_new.error_if_exists = true;
    EXPECT_THROW(DB::Open(must_be_new, dir_), std::runtime_error);
    EXPECT_NO_THROW(Open(no_create));
}

TEST_F(DBTest, ZeroWriteBufferIsRejected) {
    Options bad;
    bad.write_buffer_size = 0;
    EXPECT_THROW(DB::Open(bad, dir_), std::invalid_argument);
}

TEST_F(DBTest, RandomOpsMatchReferenceModel) {
    Options opts;
    opts.write_buffer_size = 8 * 1024;
    Open(opts);

    std::mt19937 rng(12345);
    std::map<std::string, std::string> model;
    for (int i = 0; i < 5000; ++i) {
        const std::string key = "k" + std::to_string(rng() % 300);
        switch (rng() % 10) {
            case 0:
            case 1:
                Del(key);
                model.erase(key);
                break;
            default: {
                const std::string value = std::to_string(i) + std::string(rng() % 64, 'v');
                Put(key, value);
                model[key] = value;
            }
        }
        if (i == 2500) {
            Reopen(opts);
        }
    }
    EXPECT_EQ(db_->LastSequence(), 5000u);

    auto check = [&] {
        for (int k = 0; k < 300; ++k) {
            const std::string key = "k" + std::to_string(k);
            auto it = model.find(key);
            if (it == model.end()) {
                EXPECT_EQ(Get(key), std::nullopt) << key;
            } else {
                EXPECT_EQ(Get(key), it->second) << key;
            }
        }
    };
    check();
    Reopen(opts);
    check();
}

TEST_F(DBTest, ConcurrentWritersAndReaders) {
    background_ = true;
    Options opts;
    opts.write_buffer_size = 16 * 1024;
    Open(opts);

    constexpr int kWriters = 4;
    constexpr int kPerWriter = 500;
    std::atomic<bool> done{false};
    std::atomic<int> bad_reads{0};

    std::vector<std::thread> threads;
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            for (int i = 0; i < kPerWriter; ++i) {
                Put("w" + std::to_string(w) + ":" + std::to_string(i), std::to_string(i));
            }
        });
    }
    std::thread reader([&] {
        while (!done.load()) {
            for (int w = 0; w < kWriters; ++w) {
                auto v = Get("w" + std::to_string(w) + ":0");
                if (v && *v != "0") bad_reads.fetch_add(1);
            }
        }
    });
    for (auto& t : threads) t.join();
    done = true;
    reader.join();

    EXPECT_EQ(bad_reads.load(), 0);
    EXPECT_EQ(db_->LastSequence(), static_cast<SequenceNumber>(kWriters * kPerWriter));
    for (int w = 0; w < kWriters; ++w) {
        for (int i = 0; i < kPerWriter; ++i) {
            EXPECT_EQ(Get("w" + std::to_string(w) + ":" + std::to_string(i)), std::to_string(i));
        }
    }

    // Every sequence number 1..N appears exactly once across the tables.
    db_->Flush();
    std::vector<SequenceNumber> seqs;
    for (auto n : db_->TableFileNumbers()) {
        for (const auto& [ikey, value] : ReadTable(n)) seqs.push_back(ikey.sequence_number());
    }
    std::sort(seqs.begin(), seqs.end());
    ASSERT_EQ(seqs.size(), static_cast<size_t>(kWriters * kPerWriter));
    for (size_t i = 0; i < seqs.size(); ++i) {
        EXPECT_EQ(seqs[i], i + 1);
    }
}
