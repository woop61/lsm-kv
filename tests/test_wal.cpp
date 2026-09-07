#include <gtest/gtest.h>
#include "engine/wal_writer.hpp"
#include <filesystem>

class WalTest : public ::testing::Test {
protected:
    void SetUp() override {
        test_dir_ = std::filesystem::temp_directory_path() / "lsm_wal_test";
        std::filesystem::create_directories(test_dir_);
        wal_path_ = test_dir_ / "test.wal";
        if (std::filesystem::exists(wal_path_)) {
            std::filesystem::remove(wal_path_);
        }
    }

    void TearDown() override {
        std::filesystem::remove_all(test_dir_);
    }

    std::filesystem::path test_dir_;
    std::filesystem::path wal_path_;
};

TEST_F(WalTest, AppendsSingleRecordAndSyncs) {
{
WalWriter writer(wal_path_);
writer.AddRecord(1, ValueType::kTypeValue, "user:1", "alice");
EXPECT_NO_THROW(writer.Sync());
}

ASSERT_TRUE(std::filesystem::exists(wal_path_));
// Header (8) + Type(1) + Seq(8) + KeyLen(4) + "user:1"(6) + ValLen(4) + "alice"(5) = 36 byte
EXPECT_EQ(std::filesystem::file_size(wal_path_), 36);
}

TEST_F(WalTest, AppendsMultipleRecordsSequentially) {
{
WalWriter writer(wal_path_);
writer.AddRecord(1, ValueType::kTypeValue, "k1", "v1");
writer.AddRecord(2, ValueType::kTypeDeletion, "k1", "");
writer.Sync();
}

// 29 byte + 27 byte = 56 byte
EXPECT_EQ(std::filesystem::file_size(wal_path_), 56);
}