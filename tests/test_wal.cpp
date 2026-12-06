#include <gtest/gtest.h>

#include "engine/coding.hpp"
#include "engine/crc32.hpp"
#include "engine/memtable.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "support/temp_dir.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

namespace {

namespace fs = std::filesystem;

std::string ReadFile(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void WriteFile(const fs::path& path, const std::string& data) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
}

std::vector<WalRecord> ReadAll(const fs::path& path, WalReadStatus* final_status = nullptr,
                               uint64_t* valid_bytes = nullptr) {
    WalReader reader(path);
    std::vector<WalRecord> records;
    WalRecord rec;
    WalReadStatus status;
    while ((status = reader.ReadRecord(rec)) == WalReadStatus::kOk) {
        records.push_back(rec);
    }
    if (final_status != nullptr) *final_status = status;
    if (valid_bytes != nullptr) *valid_bytes = reader.ValidBytes();
    return records;
}

// Size of one encoded record.
constexpr uint64_t RecordSize(size_t key_len, size_t val_len) {
    return wal::kHeaderSize + wal::kMinPayloadSize + key_len + val_len;
}

class WalTest : public ::testing::Test {
protected:
    ScopedTempDir dir_;
    fs::path wal_path_ = dir_.path() / "test.wal";
};

// ---------------------------------------------------------------------------
// Writer format
// ---------------------------------------------------------------------------

TEST_F(WalTest, AppendsSingleRecordAndSyncs) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "user:1", "alice");
        EXPECT_NO_THROW(writer.Sync());
    }

    ASSERT_TRUE(fs::exists(wal_path_));
    // Header (8) + Type(1) + Seq(8) + KeyLen(4) + "user:1"(6) + ValLen(4) + "alice"(5) = 36 bytes
    EXPECT_EQ(fs::file_size(wal_path_), 36u);
}

TEST_F(WalTest, AppendsMultipleRecordsSequentially) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "k1", "v1");
        writer.AddRecord(2, ValueType::kTypeDeletion, "k1", "");
        writer.Sync();
    }

    // 29 bytes + 27 bytes = 56 bytes
    EXPECT_EQ(fs::file_size(wal_path_), 56u);
}

TEST_F(WalTest, EncodesLittleEndianAndChecksumCoversLength) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(0x0102030405060708ULL, ValueType::kTypeValue, "k", "vv");
    }
    const std::string data = ReadFile(wal_path_);
    ASSERT_EQ(data.size(), RecordSize(1, 2));

    const auto byte = [&](size_t i) { return static_cast<unsigned char>(data[i]); };

    // length = 17 + 1 + 2 = 20, little-endian
    EXPECT_EQ(byte(4), 20u);
    EXPECT_EQ(byte(5), 0u);
    EXPECT_EQ(byte(6), 0u);
    EXPECT_EQ(byte(7), 0u);

    // type
    EXPECT_EQ(byte(8), 0x01u);
    // sequence, least significant byte first
    for (size_t i = 0; i < 8; ++i) {
        EXPECT_EQ(byte(9 + i), 0x08u - i) << "sequence byte " << i;
    }
    // key_len = 1
    EXPECT_EQ(byte(17), 1u);
    EXPECT_EQ(data[21], 'k');

    // CRC = crc32(length bytes + payload), stored little-endian.
    const uint32_t expected = crc32::Checksum(data.data() + 4, data.size() - 4);
    EXPECT_EQ(coding::DecodeFixed32(data.data()), expected);
}

TEST_F(WalTest, ReopenAppendsToExistingLog) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "a", "1");
    }
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    const auto records = ReadAll(wal_path_);
    ASSERT_EQ(records.size(), 2u);
    EXPECT_EQ(records[0].key, "a");
    EXPECT_EQ(records[1].key, "b");
}

TEST_F(WalTest, MovedWriterKeepsWriting) {
    WalWriter a(wal_path_);
    WalWriter b(std::move(a));
    b.AddRecord(1, ValueType::kTypeValue, "k", "v");
    b.Close();
    EXPECT_EQ(ReadAll(wal_path_).size(), 1u);
}

TEST_F(WalTest, WriterThrowsWhenDirectoryMissing) {
    EXPECT_THROW(WalWriter(dir_.path() / "missing" / "x.wal"), std::system_error);
}

// ---------------------------------------------------------------------------
// Reader round-trip
// ---------------------------------------------------------------------------

TEST_F(WalTest, RoundTripPreservesAllFields) {
    const std::string binary_key("k\0e\xffy", 5);
    const std::string big_value(100'000, 'x');
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "alpha", "one");
        writer.AddRecord(2, ValueType::kTypeDeletion, "alpha", "");
        writer.AddRecord(3, ValueType::kTypeValue, binary_key, big_value);
        writer.AddRecord(UINT64_MAX >> 8, ValueType::kTypeValue, "", "");
    }

    WalReadStatus status;
    uint64_t valid = 0;
    const auto records = ReadAll(wal_path_, &status, &valid);
    EXPECT_EQ(status, WalReadStatus::kEof);
    EXPECT_EQ(valid, fs::file_size(wal_path_));
    ASSERT_EQ(records.size(), 4u);

    EXPECT_EQ(records[0].sequence, 1u);
    EXPECT_EQ(records[0].type, ValueType::kTypeValue);
    EXPECT_EQ(records[0].key, "alpha");
    EXPECT_EQ(records[0].value, "one");

    EXPECT_EQ(records[1].sequence, 2u);
    EXPECT_EQ(records[1].type, ValueType::kTypeDeletion);
    EXPECT_EQ(records[1].key, "alpha");
    EXPECT_TRUE(records[1].value.empty());

    EXPECT_EQ(records[2].key, binary_key);
    EXPECT_EQ(records[2].value, big_value);

    EXPECT_EQ(records[3].sequence, UINT64_MAX >> 8);
    EXPECT_TRUE(records[3].key.empty());
    EXPECT_TRUE(records[3].value.empty());
}

TEST_F(WalTest, EmptyFileIsCleanEof) {
    WriteFile(wal_path_, "");
    WalReadStatus status;
    EXPECT_TRUE(ReadAll(wal_path_, &status).empty());
    EXPECT_EQ(status, WalReadStatus::kEof);
}

TEST_F(WalTest, ReaderThrowsWhenFileMissing) {
    EXPECT_THROW(WalReader(dir_.path() / "nope.wal"), std::system_error);
}

TEST_F(WalTest, ReaderIsStickyAfterEof) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "k", "v");
    }
    WalReader reader(wal_path_);
    WalRecord rec;
    EXPECT_EQ(reader.ReadRecord(rec), WalReadStatus::kOk);
    EXPECT_EQ(reader.ReadRecord(rec), WalReadStatus::kEof);
    EXPECT_EQ(reader.ReadRecord(rec), WalReadStatus::kEof);
}

// ---------------------------------------------------------------------------
// Corruption
// ---------------------------------------------------------------------------

class WalCorruptionTest : public WalTest {
protected:
    // Three records: "a"->"1", "b"->"2", "c"->"3", each RecordSize(1,1) = 33 bytes.
    void SetUp() override {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "a", "1");
        writer.AddRecord(2, ValueType::kTypeValue, "b", "2");
        writer.AddRecord(3, ValueType::kTypeValue, "c", "3");
    }

    void FlipByte(uint64_t offset) {
        std::string data = ReadFile(wal_path_);
        ASSERT_LT(offset, data.size());
        data[offset] = static_cast<char>(data[offset] ^ 0x5A);
        WriteFile(wal_path_, data);
    }

    static constexpr uint64_t kRec = RecordSize(1, 1);
};

TEST_F(WalCorruptionTest, FlippedPayloadByteIsDetected) {
    FlipByte(kRec + wal::kHeaderSize + 3);  // inside record #2's payload

    WalReadStatus status;
    uint64_t valid = 0;
    const auto records = ReadAll(wal_path_, &status, &valid);
    EXPECT_EQ(status, WalReadStatus::kCorruption);
    ASSERT_EQ(records.size(), 1u);
    EXPECT_EQ(records[0].key, "a");
    EXPECT_EQ(valid, kRec);
}

TEST_F(WalCorruptionTest, FlippedChecksumByteIsDetected) {
    FlipByte(kRec);  // first CRC byte of record #2
    WalReadStatus status;
    EXPECT_EQ(ReadAll(wal_path_, &status).size(), 1u);
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST_F(WalCorruptionTest, CorruptedLengthWithinBoundsFailsChecksum) {
    // Shrink record #2's length by 1. It still fits in the file, so only the
    // CRC (which now covers the length) can catch it.
    std::string data = ReadFile(wal_path_);
    const uint32_t len = coding::DecodeFixed32(data.data() + kRec + 4);
    coding::EncodeFixed32(data.data() + kRec + 4, len - 1);
    WriteFile(wal_path_, data);

    WalReadStatus status;
    EXPECT_EQ(ReadAll(wal_path_, &status).size(), 1u);
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST_F(WalCorruptionTest, AbsurdLengthIsCorruptionNotAllocation) {
    std::string data = ReadFile(wal_path_);
    coding::EncodeFixed32(data.data() + kRec + 4, 0xFFFFFFFFu);
    WriteFile(wal_path_, data);

    WalReadStatus status;
    EXPECT_EQ(ReadAll(wal_path_, &status).size(), 1u);
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST_F(WalCorruptionTest, TooSmallLengthIsCorruption) {
    std::string data = ReadFile(wal_path_);
    coding::EncodeFixed32(data.data() + 4, 3);
    WriteFile(wal_path_, data);

    WalReadStatus status;
    EXPECT_TRUE(ReadAll(wal_path_, &status).empty());
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST_F(WalTest, MalformedPayloadWithValidChecksumIsCorruption) {
    // Hand-craft a record whose CRC is right but whose key_len overruns the
    // payload, as a buggy writer might produce.
    std::string payload;
    payload.push_back(0x01);
    coding::PutFixed64(payload, 7);
    coding::PutFixed32(payload, 1000);  // key_len far larger than payload
    coding::PutFixed32(payload, 0);

    std::string crc_input;
    coding::PutFixed32(crc_input, static_cast<uint32_t>(payload.size()));
    crc_input += payload;

    std::string record;
    coding::PutFixed32(record, crc32::Checksum(crc_input.data(), crc_input.size()));
    record += crc_input;
    WriteFile(wal_path_, record);

    WalReadStatus status;
    EXPECT_TRUE(ReadAll(wal_path_, &status).empty());
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

TEST_F(WalTest, UnknownValueTypeIsCorruption) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "k", "v");
    }
    // Patch the type byte to 0x7F and recompute the CRC so only the type is wrong.
    std::string data = ReadFile(wal_path_);
    data[wal::kHeaderSize] = 0x7F;
    coding::EncodeFixed32(data.data(), crc32::Checksum(data.data() + 4, data.size() - 4));
    WriteFile(wal_path_, data);

    WalReadStatus status;
    EXPECT_TRUE(ReadAll(wal_path_, &status).empty());
    EXPECT_EQ(status, WalReadStatus::kCorruption);
}

// ---------------------------------------------------------------------------
// Torn tail: every possible truncation point of the last record
// ---------------------------------------------------------------------------

class WalTornTailTest : public WalTest, public ::testing::WithParamInterface<uint64_t> {};

TEST_P(WalTornTailTest, TruncatedLastRecordIsTornTail) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "first", "value-1");
        writer.AddRecord(2, ValueType::kTypeValue, "second", "value-2");
    }
    const uint64_t first = RecordSize(5, 7);
    const uint64_t keep_of_second = GetParam();
    fs::resize_file(wal_path_, first + keep_of_second);

    WalReadStatus status;
    uint64_t valid = 0;
    const auto records = ReadAll(wal_path_, &status, &valid);
    ASSERT_EQ(records.size(), 1u);
    EXPECT_EQ(records[0].key, "first");
    EXPECT_EQ(status, WalReadStatus::kTornTail);
    EXPECT_EQ(valid, first);
}

// 1..(full record - 1) bytes of the second record survive.
INSTANTIATE_TEST_SUITE_P(AllCutPoints, WalTornTailTest,
                         ::testing::Range<uint64_t>(1, RecordSize(6, 7)));

// ---------------------------------------------------------------------------
// MemTable recovery
// ---------------------------------------------------------------------------

TEST_F(WalTest, RecoverMissingFileIsEmpty) {
    MemTable mem;
    const auto result = RecoverMemTable(dir_.path() / "absent.wal", mem);
    EXPECT_EQ(result.records_applied, 0u);
    EXPECT_EQ(result.stop_status, WalReadStatus::kEof);
    EXPECT_EQ(mem.MaxSequenceNumber(), 0u);
}

TEST_F(WalTest, RecoverRebuildsMemTableState) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "user:1", "alice");
        writer.AddRecord(2, ValueType::kTypeValue, "user:2", "bob");
        writer.AddRecord(3, ValueType::kTypeValue, "user:1", "alice-v2");
        writer.AddRecord(4, ValueType::kTypeDeletion, "user:2", "");
        writer.Sync();
    }

    MemTable mem;
    const auto result = RecoverMemTable(wal_path_, mem);
    EXPECT_EQ(result.records_applied, 4u);
    EXPECT_EQ(result.max_sequence, 4u);
    EXPECT_EQ(result.stop_status, WalReadStatus::kEof);
    EXPECT_FALSE(result.truncated);

    const auto u1 = mem.Get("user:1");
    EXPECT_TRUE(u1.found);
    EXPECT_FALSE(u1.is_deleted);
    EXPECT_EQ(u1.value, "alice-v2");

    const auto u2 = mem.Get("user:2");
    EXPECT_TRUE(u2.found);
    EXPECT_TRUE(u2.is_deleted);

    EXPECT_FALSE(mem.Get("user:3").found);

    // The DB continues its global sequence after the recovered maximum.
    EXPECT_EQ(mem.MaxSequenceNumber(), 4u);
    mem.Put(result.max_sequence + 1, "user:3", "carol");
    EXPECT_EQ(mem.MaxSequenceNumber(), 5u);
    EXPECT_EQ(mem.Get("user:3").value, "carol");
}

TEST_F(WalTest, RecoverOrdersBySequenceNotFileOrder) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(10, ValueType::kTypeValue, "k", "newer");
        writer.AddRecord(5, ValueType::kTypeValue, "k", "older");
    }
    MemTable mem;
    RecoverMemTable(wal_path_, mem);
    EXPECT_EQ(mem.Get("k").value, "newer");
    EXPECT_EQ(mem.MaxSequenceNumber(), 10u);
}

TEST_F(WalTest, RecoverDropsTornTailAndTruncatesFile) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "a", "1");
        writer.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    const uint64_t one = RecordSize(1, 1);
    fs::resize_file(wal_path_, one + 10);

    MemTable mem;
    const auto result = RecoverMemTable(wal_path_, mem);
    EXPECT_EQ(result.stop_status, WalReadStatus::kTornTail);
    EXPECT_EQ(result.records_applied, 1u);
    EXPECT_EQ(result.valid_bytes, one);
    EXPECT_EQ(result.dropped_bytes, 10u);
    EXPECT_TRUE(result.truncated);
    EXPECT_EQ(fs::file_size(wal_path_), one);
    EXPECT_TRUE(mem.Get("a").found);
    EXPECT_FALSE(mem.Get("b").found);
}

TEST_F(WalTest, AppendAfterTornTailRecoveryIsReadable) {
    // Without truncation, a record appended after the torn bytes would be
    // unreachable on the next recovery.
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "a", "1");
        writer.AddRecord(2, ValueType::kTypeValue, "b", "2");
    }
    fs::resize_file(wal_path_, RecordSize(1, 1) + 5);

    {
        MemTable mem;
        RecoverMemTable(wal_path_, mem);
        WalWriter writer(wal_path_);
        writer.AddRecord(mem.MaxSequenceNumber() + 1, ValueType::kTypeValue, "c", "3");
    }

    MemTable mem;
    const auto result = RecoverMemTable(wal_path_, mem);
    EXPECT_EQ(result.stop_status, WalReadStatus::kEof);
    EXPECT_EQ(result.records_applied, 2u);
    EXPECT_EQ(mem.Get("c").value, "3");
    EXPECT_EQ(mem.MaxSequenceNumber(), 2u);
}

TEST_F(WalTest, RecoverWithoutTruncationLeavesFileAlone) {
    {
        WalWriter writer(wal_path_);
        writer.AddRecord(1, ValueType::kTypeValue, "a", "1");
    }
    const uint64_t full = fs::file_size(wal_path_);
    fs::resize_file(wal_path_, full + 3);  // three zero bytes = torn header

    MemTable mem;
    WalRecoveryOptions opts;
    opts.truncate_invalid_tail = false;
    const auto result = RecoverMemTable(wal_path_, mem, opts);
    EXPECT_EQ(result.stop_status, WalReadStatus::kTornTail);
    EXPECT_FALSE(result.truncated);
    EXPECT_EQ(fs::file_size(wal_path_), full + 3);
}

TEST_F(WalCorruptionTest, RecoverThrowsOnCorruptionByDefaultAndKeepsFile) {
    FlipByte(kRec + wal::kHeaderSize + 3);
    const uint64_t size_before = fs::file_size(wal_path_);

    MemTable mem;
    try {
        RecoverMemTable(wal_path_, mem);
        FAIL() << "expected WalCorruptionError";
    } catch (const WalCorruptionError& e) {
        EXPECT_EQ(e.offset(), kRec);
    }
    EXPECT_EQ(fs::file_size(wal_path_), size_before);
}

TEST_F(WalCorruptionTest, PointInTimeRecoveryStopsAtCorruption) {
    FlipByte(kRec + wal::kHeaderSize + 3);

    MemTable mem;
    WalRecoveryOptions opts;
    opts.mode = WalRecoveryMode::kPointInTime;
    const auto result = RecoverMemTable(wal_path_, mem, opts);
    EXPECT_EQ(result.stop_status, WalReadStatus::kCorruption);
    EXPECT_EQ(result.records_applied, 1u);
    EXPECT_EQ(result.valid_bytes, kRec);
    EXPECT_EQ(result.dropped_bytes, 2 * kRec);
    EXPECT_TRUE(result.truncated);
    EXPECT_FALSE(result.error.empty());
    EXPECT_EQ(fs::file_size(wal_path_), kRec);

    EXPECT_TRUE(mem.Get("a").found);
    EXPECT_FALSE(mem.Get("b").found);
    EXPECT_FALSE(mem.Get("c").found);  // after the bad record, not trusted
}

} // namespace
