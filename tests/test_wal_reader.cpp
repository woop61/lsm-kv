#include <gtest/gtest.h>
#include "engine/wal_reader.hpp"
#include "engine/wal_writer.hpp"

#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <unistd.h>

namespace {

class WalReaderTest : public ::testing::Test {
protected:
    void SetUp() override {
        const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
        dir_ = std::filesystem::temp_directory_path() /
               ("lsm_wal_reader_" + std::string(info->name()) + "_" + std::to_string(::getpid()));
        std::filesystem::remove_all(dir_);
        std::filesystem::create_directories(dir_);
        path_ = dir_ / "test.wal";
    }
    void TearDown() override { std::filesystem::remove_all(dir_); }

    std::vector<WalReader::Record> ReadAll(WalReader::EndState* state = nullptr) {
        WalReader reader(path_);
        std::vector<WalReader::Record> out;
        WalReader::Record rec;
        while (reader.ReadRecord(rec)) {
            out.push_back(rec);
        }
        if (state) *state = reader.end_state();
        return out;
    }

    void FlipByte(std::uintmax_t offset) {
        std::fstream f(path_, std::ios::in | std::ios::out | std::ios::binary);
        f.seekg(static_cast<std::streamoff>(offset));
        char c = 0;
        f.read(&c, 1);
        c = static_cast<char>(c ^ 0x5a);
        f.seekp(static_cast<std::streamoff>(offset));
        f.write(&c, 1);
    }

    std::filesystem::path dir_;
    std::filesystem::path path_;
};

}  // namespace

TEST_F(WalReaderTest, RoundTripsRecords) {
    const std::string binary_value("\0\1\2", 3);
    {
        WalWriter w(path_);
        w.AddRecord(1, ValueType::kTypeValue, "user:1", "alice");
        w.AddRecord(2, ValueType::kTypeDeletion, "user:1", "");
        w.AddRecord(3, ValueType::kTypeValue, "", binary_value);
    }
    WalReader::EndState state{};
    auto recs = ReadAll(&state);
    EXPECT_EQ(state, WalReader::EndState::kClean);
    ASSERT_EQ(recs.size(), 3u);

    EXPECT_EQ(recs[0].seq, 1u);
    EXPECT_EQ(recs[0].type, ValueType::kTypeValue);
    EXPECT_EQ(recs[0].key, "user:1");
    EXPECT_EQ(recs[0].value, "alice");

    EXPECT_EQ(recs[1].seq, 2u);
    EXPECT_EQ(recs[1].type, ValueType::kTypeDeletion);
    EXPECT_EQ(recs[1].key, "user:1");
    EXPECT_EQ(recs[1].value, "");

    EXPECT_EQ(recs[2].seq, 3u);
    EXPECT_EQ(recs[2].key, "");
    EXPECT_EQ(recs[2].value, binary_value);
}

TEST_F(WalReaderTest, EmptyFileIsClean) {
    { WalWriter w(path_); }
    WalReader::EndState state{};
    EXPECT_TRUE(ReadAll(&state).empty());
    EXPECT_EQ(state, WalReader::EndState::kClean);
}

TEST_F(WalReaderTest, TruncatedTailStopsAtLastCompleteRecord) {
    {
        WalWriter w(path_);
        w.AddRecord(1, ValueType::kTypeValue, "a", "1");
        w.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    const auto full = std::filesystem::file_size(path_);
    std::filesystem::resize_file(path_, full - 3);

    WalReader::EndState state{};
    auto recs = ReadAll(&state);
    EXPECT_EQ(state, WalReader::EndState::kTruncated);
    ASSERT_EQ(recs.size(), 1u);
    EXPECT_EQ(recs[0].key, "a");
    EXPECT_EQ(recs[0].value, "1");
}

TEST_F(WalReaderTest, TruncatedHeaderIsDetected) {
    {
        WalWriter w(path_);
        w.AddRecord(1, ValueType::kTypeValue, "a", "1");
    }
    const auto one = std::filesystem::file_size(path_);
    {
        WalWriter w(path_);
        w.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    std::filesystem::resize_file(path_, one + 5);  // partial 8-byte header

    WalReader::EndState state{};
    auto recs = ReadAll(&state);
    EXPECT_EQ(state, WalReader::EndState::kTruncated);
    ASSERT_EQ(recs.size(), 1u);
    EXPECT_EQ(recs[0].key, "a");
}

TEST_F(WalReaderTest, ChecksumMismatchIsCorruption) {
    {
        WalWriter w(path_);
        w.AddRecord(1, ValueType::kTypeValue, "a", "1");
        w.AddRecord(2, ValueType::kTypeValue, "b", "2");
        w.AddRecord(3, ValueType::kTypeValue, "c", "3");
    }
    // Each record is 8 + 1 + 8 + 4 + 1 + 4 + 1 = 27 bytes; damage the
    // value byte of the second one.
    FlipByte(27 + 26);

    WalReader::EndState state{};
    auto recs = ReadAll(&state);
    EXPECT_EQ(state, WalReader::EndState::kCorrupted);
    ASSERT_EQ(recs.size(), 1u);
    EXPECT_EQ(recs[0].key, "a");
}

TEST_F(WalReaderTest, MissingFileThrows) {
    EXPECT_THROW(WalReader(dir_ / "nope.wal"), std::system_error);
}
