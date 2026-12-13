// Info log, GetProperty(), VerifyChecksums() and Options::paranoid_checks.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/logger.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

class CapturingLogger final : public Logger {
public:
    void Log(std::string_view message) override {
        std::lock_guard lock(mutex_);
        lines_.emplace_back(message);
    }
    [[nodiscard]] bool Contains(std::string_view needle) const {
        std::lock_guard lock(mutex_);
        for (const auto& l : lines_) {
            if (l.find(needle) != std::string::npos) return true;
        }
        return false;
    }
    [[nodiscard]] std::string All() const {
        std::lock_guard lock(mutex_);
        std::string out;
        for (const auto& l : lines_) out += l + "\n";
        return out;
    }

private:
    mutable std::mutex mutex_;
    std::vector<std::string> lines_;
};

std::string ReadText(const fs::path& path) {
    std::ifstream in(path);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

Options SyncOptions() {
    Options o;
    o.use_background_thread = false;
    o.table_options.sync = false;
    return o;
}

// Flips one byte in the middle of the file.
void CorruptMiddle(const fs::path& path) {
    std::FILE* f = std::fopen(path.string().c_str(), "r+b");
    ASSERT_NE(f, nullptr);
    const long middle = static_cast<long>(fs::file_size(path) / 3);
    std::fseek(f, middle, SEEK_SET);
    const int c = std::fgetc(f);
    std::fseek(f, middle, SEEK_SET);
    std::fputc(c ^ 0x5A, f);
    std::fclose(f);
}

// ---------------------------------------------------------------------------
// Info log
// ---------------------------------------------------------------------------

TEST(InfoLogTest, DefaultLogFileRecordsLifecycle) {
    ScopedTempDir dir;
    {
        auto db = DB::Open(SyncOptions(), dir.path());
        for (int i = 0; i < 100; ++i) db->Put({}, "k" + std::to_string(i), "v");
        db->Flush();
        db->CompactRange(std::nullopt, std::nullopt);
    }
    const std::string log = ReadText(dir.path() / "LOG");
    EXPECT_NE(log.find("Opening "), std::string::npos) << log;
    EXPECT_NE(log.find("Recovery done"), std::string::npos) << log;
    EXPECT_NE(log.find("Memtable frozen"), std::string::npos) << log;
    EXPECT_NE(log.find("Flushed WAL"), std::string::npos) << log;
    EXPECT_NE(log.find("Closing database"), std::string::npos) << log;
    EXPECT_TRUE(log.find("Moved table") != std::string::npos || log.find("Compacted") != std::string::npos) << log;

    // A reopen keeps the previous run's log as LOG.old.
    { auto db = DB::Open(SyncOptions(), dir.path()); }
    EXPECT_EQ(ReadText(dir.path() / "LOG.old"), log);
    EXPECT_NE(ReadText(dir.path() / "LOG").find("Recovery: replayed WAL"), std::string::npos);
}

TEST(InfoLogTest, CustomLoggerAndReadOnlyTransition) {
    ScopedTempDir dir;
    auto logger = std::make_shared<CapturingLogger>();
    Options o = SyncOptions();
    o.info_log = logger;
    o.fault_injection_hook = [](std::string_view point) {
        if (point == "write:wal_append") throw std::system_error(ENOSPC, std::generic_category(), "disk full");
    };
    auto db = DB::Open(o, dir.path());
    EXPECT_THROW(db->Put({}, "k", "v"), std::system_error);
    EXPECT_TRUE(logger->Contains("read-only")) << logger->All();
    EXPECT_TRUE(logger->Contains("disk full")) << logger->All();
    EXPECT_FALSE(fs::exists(dir.path() / "LOG"));  // the custom logger replaces the file
}

TEST(InfoLogTest, NullLoggerWritesNothing) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.info_log = std::make_shared<NullLogger>();
    auto db = DB::Open(o, dir.path());
    db->Put({}, "k", "v");
    EXPECT_FALSE(fs::exists(dir.path() / "LOG"));
}

TEST(InfoLogTest, LogsFailedOpen) {
    ScopedTempDir dir;
    {
        auto db = DB::Open(SyncOptions(), dir.path());
        db->Put({}, "k", "v");
        db->Flush();
    }
    // Remove the table the manifest lists: Open must fail and say why.
    for (const auto& e : fs::directory_iterator(dir.path())) {
        if (e.path().extension() == ".sst") fs::remove(e.path());
    }
    auto logger = std::make_shared<CapturingLogger>();
    Options o = SyncOptions();
    o.info_log = logger;
    EXPECT_THROW(DB::Open(o, dir.path()), ManifestCorruptionError);
    EXPECT_TRUE(logger->Contains("Open failed")) << logger->All();
}

TEST(InfoLogTest, LogfFormatsLongMessages) {
    CapturingLogger logger;
    const std::string big(2000, 'x');
    Logf(&logger, "start %s end %d", big.c_str(), 42);
    EXPECT_TRUE(logger.Contains("start " + big + " end 42"));
    Logf(nullptr, "ignored %d", 1);  // no logger: no-op
}

// ---------------------------------------------------------------------------
// Properties
// ---------------------------------------------------------------------------

TEST(PropertiesTest, ReportsLevelsCountersAndState) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.disable_auto_compactions = true;
    auto db = DB::Open(o, dir.path());
    for (int t = 0; t < 3; ++t) {
        for (int i = 0; i < 50; ++i) db->Put({}, "key" + std::to_string(t * 100 + i), std::string(100, 'v'));
        db->Flush();
    }
    (void)db->Get(ReadOptions{}, "key5");

    EXPECT_EQ(db->GetProperty("kv.num-files-at-level0"), "3");
    EXPECT_EQ(db->GetProperty("kv.num-files-at-level1"), "0");
    EXPECT_EQ(db->GetProperty("kv.num-files-at-level99"), std::nullopt);
    EXPECT_EQ(db->GetProperty("kv.num-files-at-levelx"), std::nullopt);
    EXPECT_EQ(db->GetProperty("kv.last-sequence"), std::to_string(db->LastSequence()));
    EXPECT_EQ(db->GetProperty("kv.read-only"), "0");
    EXPECT_GT(std::stoull(*db->GetProperty("kv.approximate-memory-usage")), 0u);
    EXPECT_EQ(db->GetProperty("kv.no-such-thing"), std::nullopt);
    EXPECT_EQ(db->GetProperty("leveldb.stats"), std::nullopt);

    const std::string stats = *db->GetProperty("kv.stats");
    for (const char* needle : {"L0", "Memtables:", "Writes: 150 calls", "Stalls:", "Compactions:", "Block cache:",
                               "Table cache: 3 /", "State: writable"}) {
        EXPECT_NE(stats.find(needle), std::string::npos) << needle << "\n" << stats;
    }

    const std::string tables = *db->GetProperty("kv.sstables");
    EXPECT_NE(tables.find("--- level 0 ---"), std::string::npos) << tables;
    EXPECT_NE(tables.find("'key0' .. 'key9'"), std::string::npos) << tables;

    db->CompactRange(std::nullopt, std::nullopt);
    EXPECT_EQ(db->GetProperty("kv.num-files-at-level0"), "0");
    EXPECT_NE(db->GetProperty("kv.levels")->find("L1"), std::string::npos);
}

TEST(PropertiesTest, ReadOnlyStateIsReported) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.fault_injection_hook = [](std::string_view point) {
        if (point == "write:wal_append") throw std::system_error(EIO, std::generic_category(), "boom");
    };
    auto db = DB::Open(o, dir.path());
    EXPECT_THROW(db->Put({}, "k", "v"), std::system_error);
    const auto ro = db->GetProperty("kv.read-only");
    ASSERT_TRUE(ro.has_value());
    EXPECT_EQ(ro->rfind("1: ", 0), 0u) << *ro;
    EXPECT_NE(db->GetProperty("kv.stats")->find("READ-ONLY"), std::string::npos);
}

// ---------------------------------------------------------------------------
// Checksums
// ---------------------------------------------------------------------------

TEST(ParanoidChecksTest, VerifyChecksumsFindsADamagedTable) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.disable_auto_compactions = true;
    o.table_options.compression = sstable::CompressionType::kNone;
    auto db = DB::Open(o, dir.path());
    for (int i = 0; i < 500; ++i) db->Put({}, "key" + std::to_string(i), std::string(64, static_cast<char>('a' + i % 26)));
    db->Flush();
    EXPECT_NO_THROW(db->VerifyChecksums());
    const uint64_t table = db->TableFileNumbers().front();
    db.reset();

    CorruptMiddle(sstable::TableFileName(dir.path(), table));

    // Without paranoid checks the damage goes unnoticed until a read hits it.
    db = DB::Open(o, dir.path());
    try {
        db->VerifyChecksums();
        FAIL() << "VerifyChecksums missed the damage";
    } catch (const sstable::CorruptionError& e) {
        EXPECT_NE(std::string(e.what()).find(std::to_string(table)), std::string::npos) << e.what();
    }
    db.reset();

    // With them, Open refuses the database.
    o.paranoid_checks = true;
    EXPECT_THROW(DB::Open(o, dir.path()), sstable::CorruptionError);
}

TEST(ParanoidChecksTest, HealthyDatabaseOpensAndWorks) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.paranoid_checks = true;
    o.write_buffer_size = 16 * 1024;
    o.compaction.level0_file_num_compaction_trigger = 2;
    {
        auto db = DB::Open(o, dir.path());
        for (int i = 0; i < 3000; ++i) db->Put({}, "key" + std::to_string(i % 700), std::to_string(i));
        db->CompactRange(std::nullopt, std::nullopt);
    }
    auto db = DB::Open(o, dir.path());
    for (int i = 2300; i < 3000; ++i) EXPECT_EQ(db->Get(ReadOptions{}, "key" + std::to_string(i % 700)), std::to_string(i));
    EXPECT_NO_THROW(db->VerifyChecksums());
}

TEST(ParanoidChecksTest, VerifyChecksumsChecksEvenWhenReadsDoNot) {
    ScopedTempDir dir;
    Options o = SyncOptions();
    o.table_options.verify_checksums = false;  // ordinary reads skip the check
    o.table_options.compression = sstable::CompressionType::kNone;
    o.block_cache_size = 0;
    auto db = DB::Open(o, dir.path());
    for (int i = 0; i < 300; ++i) db->Put({}, "key" + std::to_string(i), std::string(64, 'z'));
    db->Flush();
    const uint64_t table = db->TableFileNumbers().front();
    db.reset();
    CorruptMiddle(sstable::TableFileName(dir.path(), table));
    db = DB::Open(o, dir.path());
    EXPECT_THROW(db->VerifyChecksums(), sstable::CorruptionError);
}

}  // namespace
