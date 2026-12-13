#include <gtest/gtest.h>
#include "engine/memtable.hpp"
#include "table/flush.hpp"
#include "table/table.hpp"

#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <string>

#include "engine/posix_io.hpp"

using namespace sstable;

class FlushTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir_ = std::filesystem::temp_directory_path() /
               ("lsm_flush_test_" + std::to_string(io::ProcessId()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::remove_all(dir_);
    }

    void TearDown() override { std::filesystem::remove_all(dir_); }

    std::filesystem::path dir_;
};

TEST_F(FlushTest, TableFileName) {
    EXPECT_EQ(TableFileName("/db", 7), std::filesystem::path("/db/000007.sst"));
    EXPECT_EQ(TableFileName("/db", 1234567), std::filesystem::path("/db/1234567.sst"));
}

TEST_F(FlushTest, EmptyMemTableCreatesNoFile) {
    MemTable mem;
    auto meta = FlushMemTable(mem, dir_, 1);
    EXPECT_FALSE(meta.has_value());
    EXPECT_FALSE(std::filesystem::exists(TableFileName(dir_, 1)));
}

TEST_F(FlushTest, FlushedTableAnswersLikeMemTable) {
    MemTable mem;
    std::mt19937 rng(42);
    std::map<std::string, std::optional<std::string>> model;  // nullopt = deleted
    SequenceNumber seq = 0;
    for (int i = 0; i < 5000; ++i) {
        const std::string key = "user:" + std::to_string(rng() % 1500);
        if (rng() % 5 == 0) {
            mem.Delete(++seq, key);
            model[key] = std::nullopt;
        } else {
            const std::string value = "value-" + std::to_string(i);
            mem.Put(++seq, key, value);
            model[key] = value;
        }
    }

    Options options;
    options.block_size = 512;
    auto meta = FlushMemTable(mem, dir_, 3, options);
    ASSERT_TRUE(meta.has_value());
    EXPECT_EQ(meta->number, 3u);
    EXPECT_EQ(meta->path, TableFileName(dir_, 3));
    EXPECT_EQ(meta->num_entries, 5000u);  // every version is kept
    EXPECT_EQ(meta->file_size, std::filesystem::file_size(meta->path));
    EXPECT_EQ(meta->max_sequence, mem.MaxSequenceNumber());

    auto table = Table::Open(meta->path, options);
    for (const auto& [key, expected] : model) {
        const auto from_mem = mem.Get(key);
        const auto from_table = table->Get(key);
        ASSERT_TRUE(from_table.found) << key;
        EXPECT_EQ(from_table.is_deleted, from_mem.is_deleted) << key;
        EXPECT_EQ(from_table.value, from_mem.value) << key;
        EXPECT_EQ(from_table.is_deleted, !expected.has_value()) << key;
        if (expected) {
            EXPECT_EQ(from_table.value, *expected) << key;
        }
    }
    EXPECT_FALSE(table->Get("user:absent").found);
}

TEST_F(FlushTest, PreservesIterationOrderAndAllVersions) {
    MemTable mem;
    mem.Put(1, "b", "b1");
    mem.Put(2, "a", "a2");
    mem.Put(3, "b", "b3");
    mem.Delete(4, "a");
    mem.Put(5, "c", "c5");

    auto meta = FlushMemTable(mem, dir_, 1);
    ASSERT_TRUE(meta.has_value());
    auto table = Table::Open(meta->path);

    auto mem_it = mem.begin();
    auto it = table->NewIterator();
    it.SeekToFirst();
    size_t count = 0;
    for (; mem_it != mem.end(); ++mem_it, it.Next(), ++count) {
        ASSERT_TRUE(it.Valid());
        const auto parsed = ParseInternalKey(it.key());
        EXPECT_EQ(parsed.user_key, mem_it.key().user_key());
        EXPECT_EQ(parsed.sequence, mem_it.key().sequence_number());
        EXPECT_EQ(parsed.type, mem_it.key().type());
        EXPECT_EQ(it.value(), mem_it.value());
    }
    EXPECT_FALSE(it.Valid());
    EXPECT_EQ(count, 5u);

    // Smallest = newest version of "a"; largest = "c".
    EXPECT_EQ(meta->smallest, InternalKey("a", 4, ValueType::kTypeDeletion));
    EXPECT_EQ(meta->largest, InternalKey("c", 5, ValueType::kTypeValue));

    // Snapshot reads against the flushed table.
    EXPECT_TRUE(table->Get("a").is_deleted);
    EXPECT_EQ(table->Get("a", 3).value, "a2");
    EXPECT_EQ(table->Get("b", 2).value, "b1");
    EXPECT_EQ(table->Get("b").value, "b3");
}

TEST_F(FlushTest, LeavesNoTemporaryFiles) {
    MemTable mem;
    for (int i = 0; i < 100; ++i) mem.Put(static_cast<SequenceNumber>(i + 1), "k" + std::to_string(i), "v");
    ASSERT_TRUE(FlushMemTable(mem, dir_, 9).has_value());

    int files = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir_)) {
        EXPECT_EQ(entry.path().extension(), ".sst") << entry.path();
        ++files;
    }
    EXPECT_EQ(files, 1);
}

TEST_F(FlushTest, CreatesDirectoryAndMultipleTables) {
    const auto nested = dir_ / "a" / "b";
    MemTable m1;
    m1.Put(1, "x", "1");
    MemTable m2;
    m2.Put(2, "x", "2");

    auto meta1 = FlushMemTable(m1, nested, 1);
    auto meta2 = FlushMemTable(m2, nested, 2);
    ASSERT_TRUE(meta1 && meta2);
    EXPECT_EQ(Table::Open(meta1->path)->Get("x").value, "1");
    EXPECT_EQ(Table::Open(meta2->path)->Get("x").value, "2");
}

TEST_F(FlushTest, FailureRemovesTemporaryFile) {
    // A directory occupying the final file name makes the rename fail.
    std::filesystem::create_directories(TableFileName(dir_, 5));
    std::filesystem::create_directories(TableFileName(dir_, 5) / "occupied");
    MemTable mem;
    mem.Put(1, "k", "v");
    EXPECT_THROW(FlushMemTable(mem, dir_, 5), std::filesystem::filesystem_error);

    auto tmp = TableFileName(dir_, 5);
    tmp += ".tmp";
    EXPECT_FALSE(std::filesystem::exists(tmp));
}

TEST_F(FlushTest, FlushWithoutSync) {
    MemTable mem;
    mem.Put(1, "k", "v");
    Options options;
    options.sync = false;
    auto meta = FlushMemTable(mem, dir_, 1, options);
    ASSERT_TRUE(meta.has_value());
    EXPECT_EQ(Table::Open(meta->path)->Get("k").value, "v");
}
