// WAL compression (Options::wal_compression): compressed records read back
// exactly, mix with plain ones, are checked before they are decompressed,
// and never let a build without the codec drop the rest of a WAL.

#include <gtest/gtest.h>
#include "engine/transaction_db.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "support/temp_dir.hpp"

#include <filesystem>
#include <fstream>
#include <functional>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using sstable::CompressionType;

namespace {

std::vector<CompressionType> Codecs() {
    std::vector<CompressionType> out;
    for (auto c : {CompressionType::kSnappy, CompressionType::kZstd}) {
        if (sstable::CompressionSupported(c)) out.push_back(c);
    }
    return out;
}

std::string Text(int i, size_t n) {
    std::string s;
    while (s.size() < n) s += "user-" + std::to_string(i) + "-profile-data;";
    s.resize(n);
    return s;
}

std::vector<WalRecord> ReadAll(const fs::path& path, WalReadStatus* status = nullptr) {
    std::vector<WalRecord> out;
    WalReader reader(path);
    WalRecord r;
    WalReadStatus st;
    while ((st = reader.ReadRecord(r)) == WalReadStatus::kOk) out.push_back(r);
    if (status) *status = st;
    return out;
}

// Appends one record with a valid CRC around `payload`.
void AppendRaw(const fs::path& path, const std::string& payload) {
    std::string rec(4, '\0');
    coding::PutFixed32(rec, static_cast<uint32_t>(payload.size()));
    rec += payload;
    coding::EncodeFixed32(rec.data(), crc32::Checksum(rec.data() + 4, rec.size() - 4));
    std::ofstream(path, std::ios::binary | std::ios::app) << rec;
}

}  // namespace

TEST(WalCompressionTest, RecordsRoundTripAndShrink) {
    if (Codecs().empty()) GTEST_SKIP() << "no codec in this build";
    for (CompressionType codec : Codecs()) {
        ScopedTempDir tmp;
        const fs::path path = tmp.path() / "000001.log";
        WriteBatch batch;
        for (int i = 0; i < 50; ++i) batch.Put("key" + std::to_string(i), Text(i, 200));
        uint64_t written = 0;
        uint64_t raw = 0;
        {
            WalWriter w(path, codec);
            w.AddRecord(1, ValueType::kTypeValue, "small", "v");             // too short to compress
            w.AddRecord(2, ValueType::kTypeValue, "big", Text(7, 4000));      // compressible
            w.AddBatch(3, batch);
            w.AddNamedBatch(wal::kPrepareRecordType, 0, "xid", batch);
            w.AddNamedBatch(wal::kCommitRecordType, 53, "xid", batch);
            w.AddRecord(103, ValueType::kTypeDeletion, "gone", "");
            written = w.size();
            raw = w.uncompressed_size();
        }
        EXPECT_EQ(fs::file_size(path), written);
        EXPECT_LT(written * 3, raw) << sstable::CompressionName(codec);

        std::vector<WalRecord> data;
        std::vector<WalRecord> markers;
        const std::function<void(const WalRecord&)> on_marker = [&](const WalRecord& r) { markers.push_back(r); };
        const auto result = RecoverWal(path, [&](const WalRecord& r) { data.push_back(r); }, {}, &on_marker);
        EXPECT_EQ(result.stop_status, WalReadStatus::kEof);
        ASSERT_EQ(data.size(), 2u + 50u + 50u + 1u);
        EXPECT_EQ(data[0].value, "v");
        EXPECT_EQ(data[1].value, Text(7, 4000));
        EXPECT_EQ(data[2].key, "key0");
        EXPECT_EQ(data[2].sequence, 3u);
        EXPECT_EQ(data[51].value, Text(49, 200));
        EXPECT_EQ(data[52].sequence, 53u);
        EXPECT_EQ(data.back().type, ValueType::kTypeDeletion);
        ASSERT_EQ(markers.size(), 2u);
        EXPECT_EQ(markers[0].kind, WalRecordKind::kPrepare);
        EXPECT_EQ(markers[0].count, 50u);
        EXPECT_EQ(result.max_sequence, 103u);
    }
}

TEST(WalCompressionTest, PlainAndCompressedRecordsMixInOneFile) {
    if (Codecs().empty()) GTEST_SKIP() << "no codec in this build";
    ScopedTempDir tmp;
    const fs::path path = tmp.path() / "000001.log";
    {
        WalWriter w(path);
        w.AddRecord(1, ValueType::kTypeValue, "a", Text(1, 1000));
    }
    {
        WalWriter w(path, Codecs().back());
        w.AddRecord(2, ValueType::kTypeValue, "b", Text(2, 1000));
    }
    {
        WalWriter w(path);
        w.AddRecord(3, ValueType::kTypeValue, "c", Text(3, 1000));
    }
    WalReadStatus st;
    const auto records = ReadAll(path, &st);
    EXPECT_EQ(st, WalReadStatus::kEof);
    ASSERT_EQ(records.size(), 3u);
    EXPECT_EQ(records[1].value, Text(2, 1000));
    EXPECT_EQ(records[2].sequence, 3u);
}

TEST(WalCompressionTest, TornAndCorruptCompressedRecords) {
    if (Codecs().empty()) GTEST_SKIP() << "no codec in this build";
    ScopedTempDir tmp;
    const fs::path path = tmp.path() / "000001.log";
    uint64_t first = 0;
    {
        WalWriter w(path, Codecs().back());
        w.AddRecord(1, ValueType::kTypeValue, "a", Text(1, 2000));
        first = w.size();
        w.AddRecord(2, ValueType::kTypeValue, "b", Text(2, 2000));
    }
    const uint64_t size = fs::file_size(path);
    // Torn: the second record is cut short.
    const fs::path torn = tmp.path() / "torn.log";
    fs::copy_file(path, torn);
    fs::resize_file(torn, size - 3);
    WalReadStatus st;
    EXPECT_EQ(ReadAll(torn, &st).size(), 1u);
    EXPECT_EQ(st, WalReadStatus::kTornTail);
    // Corrupt: a flipped byte inside the compressed bytes fails the CRC.
    const fs::path bad = tmp.path() / "bad.log";
    fs::copy_file(path, bad);
    {
        std::fstream f(bad, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(first + 20));
        f.put('\x5a');
    }
    EXPECT_EQ(ReadAll(bad, &st).size(), 1u);
    EXPECT_EQ(st, WalReadStatus::kCorruption);
}

TEST(WalCompressionTest, IntactRecordsThatDontDecodeAreCorruption) {
    ScopedTempDir tmp;
    for (const auto& [name, payload] : std::vector<std::pair<std::string, std::string>>{
                 {"garbage", std::string("\x7B\x02", 2) + std::string("\x40\x00\x00\x00", 4) + std::string(40, 'x')},
                 {"bad codec", std::string("\x7B\x09", 2) + std::string("\x40\x00\x00\x00", 4) + std::string(40, 'x')},
                 {"short length", std::string("\x7B\x02", 2) + std::string("\x01\x00\x00\x00", 4) + std::string(40, 'x')},
         }) {
        const fs::path path = tmp.path() / (name + ".log");
        {
            WalWriter w(path);
            w.AddRecord(1, ValueType::kTypeValue, "before", "v");
        }
        AppendRaw(path, payload);
        WalReadStatus st = WalReadStatus::kOk;
        std::vector<WalRecord> got;
        try {
            got = ReadAll(path, &st);
        } catch (const std::runtime_error&) {
            // zstd missing from this build: reading stops with an error.
            ASSERT_FALSE(sstable::CompressionSupported(CompressionType::kZstd)) << name;
            continue;
        }
        EXPECT_EQ(got.size(), 1u) << name;
        EXPECT_EQ(st, WalReadStatus::kCorruption) << name;
    }
}

TEST(WalCompressionTest, AMissingCodecStopsRecoveryInsteadOfDroppingRecords) {
    for (auto codec : {CompressionType::kSnappy, CompressionType::kZstd}) {
        if (sstable::CompressionSupported(codec)) continue;
        ScopedTempDir tmp;
        const fs::path path = tmp.path() / "000001.log";
        {
            WalWriter w(path);
            w.AddRecord(1, ValueType::kTypeValue, "before", "v");
        }
        std::string payload(1, static_cast<char>(wal::kCompressedRecordType));
        payload.push_back(static_cast<char>(codec));
        coding::PutFixed32(payload, 100);
        payload += std::string(40, 'x');
        AppendRaw(path, payload);
        EXPECT_THROW(ReadAll(path), std::runtime_error) << sstable::CompressionName(codec);
        Options o;
        o.wal_compression = codec;
        EXPECT_THROW(DB::Open(o, tmp.path() / "db"), std::invalid_argument);
    }
    if (Codecs().size() == 2) GTEST_SKIP() << "every codec is in this build";
}

TEST(WalCompressionTest, DatabaseRecoversCompressedWalsAndPreparedTransactions) {
    if (Codecs().empty()) GTEST_SKIP() << "no codec in this build";
    ScopedTempDir tmp;
    const fs::path dir = tmp.path() / "db";
    Options o;
    o.wal_compression = Codecs().back();
    o.write_buffer_size = 1 << 20;
    uint64_t wal_bytes = 0;
    {
        auto tdb = TransactionDB::Open(o, TransactionDBOptions{}, dir);
        for (int i = 0; i < 2000; ++i) tdb->Put({}, "k" + std::to_string(i), Text(i, 300));
        auto txn = tdb->BeginTransaction();
        txn->SetName("xid");
        txn->Put("prepared", Text(9, 500));
        txn->Prepare();
        for (const auto& e : fs::directory_iterator(dir)) {
            if (e.path().extension() == ".log") wal_bytes += fs::file_size(e.path());
        }
    }  // closed with everything in the WAL (and one transaction prepared)
    EXPECT_LT(wal_bytes, 2000u * 300u / 3) << wal_bytes;

    auto check = [&](DB& db) {
        for (int i = 0; i < 2000; i += 7) ASSERT_EQ(db.Get({}, "k" + std::to_string(i)), Text(i, 300)) << i;
    };
    {
        auto ro = DB::OpenForReadOnly(o, dir);
        check(*ro);
    }
    o.wal_compression = CompressionType::kNone;  // reads compressed WALs whatever it writes
    auto tdb = TransactionDB::Open(o, TransactionDBOptions{}, dir);
    check(*tdb->GetBaseDB());
    ASSERT_EQ(tdb->GetPreparedTransactionNames(), std::vector<std::string>{"xid"});
    tdb->ResumePreparedTransaction("xid")->Commit();
    EXPECT_EQ(tdb->Get({}, "prepared"), Text(9, 500));
}
