// Readahead for table iterators: the ReadaheadBuffer's sizing rules, then
// scans of a real table (fewer file reads, the same entries in every
// direction and after seeks, checksums still verified), and the DB options
// that set it (ReadOptions::readahead_size, Options::compaction_readahead_size).

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/memtable.hpp"
#include "support/temp_dir.hpp"
#include "table/flush.hpp"
#include "table/table.hpp"

#include <cstdio>
#include <fstream>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using sstable::ReadaheadBuffer;

namespace {

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

std::string Value(int i) { return std::to_string(i) + std::string(200, static_cast<char>('a' + i % 26)); }

constexpr int kEntries = 4000;  // ~850 KB in 1 KB blocks: ~800 blocks

class ReadaheadTableTest : public ::testing::Test {
protected:
    void SetUp() override {
        MemTable mem;
        for (int i = 0; i < kEntries; ++i) mem.Add(static_cast<SequenceNumber>(i + 1), ValueType::kTypeValue, Key(i), Value(i));
        sstable::Options o = Options(256 * 1024);
        o.sync = false;
        path_ = sstable::FlushMemTable(mem, tmp_.path(), 1, o)->path;
    }

    static sstable::Options Options(size_t max_auto) {
        sstable::Options o;
        o.block_size = 1024;
        o.compression = sstable::CompressionType::kNone;
        o.max_auto_readahead_size = max_auto;
        return o;
    }

    // Every entry, forwards, and the number of file reads it took.
    std::pair<std::vector<std::string>, uint64_t> Scan(size_t max_auto, size_t readahead_size) const {
        auto table = sstable::Table::Open(path_, Options(max_auto));
        const uint64_t before = table->FileReadCount();
        std::vector<std::string> keys;
        auto it = table->NewIterator(true, nullptr, readahead_size);
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            const auto parsed = sstable::ParseInternalKey(it.key());
            EXPECT_EQ(it.value(), Value(static_cast<int>(keys.size())));
            keys.emplace_back(parsed.user_key);
        }
        return {keys, table->FileReadCount() - before};
    }

    ScopedTempDir tmp_;
    fs::path path_;
};

}  // namespace

// ---------------------------------------------------------------------------
// Sizing
// ---------------------------------------------------------------------------

TEST(ReadaheadBufferTest, AutoStartsAfterBackToBackReadsAndDoubles) {
    ReadaheadBuffer ra(0, 64 * 1024);
    std::string out;
    // First block, then a second right after it: no readahead yet.
    EXPECT_EQ(0u, ra.Take(0, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 1000u);
    EXPECT_EQ(0u, ra.Take(1000, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 1000u);
    // The third back-to-back read brings in 8 KiB.
    EXPECT_EQ(0u, ra.Take(2000, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 8u * 1024);
    ra.Store(2000, std::string(8 * 1024, 'x'));
    // The next blocks come from the buffer.
    EXPECT_EQ(1000u, ra.Take(3000, 1000, &out));
    EXPECT_EQ(out.size(), 1000u);
    for (uint64_t off = 4000; off < 10000; off += 1000) EXPECT_EQ(1000u, ra.Take(off, 1000, &out));
    // The next block runs past its end (10192): only that part comes from
    // the buffer, and the read of the rest doubles, up to the cap.
    EXPECT_EQ(192u, ra.Take(10000, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 16u * 1024);
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 32u * 1024);
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 64u * 1024);
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 64u * 1024);
    // Never past the end of the data, never less than the block.
    EXPECT_EQ(ra.ReadSize(1000, 5000), 5000u);
    EXPECT_EQ(ra.ReadSize(1000, 10), 1000u);
}

TEST(ReadaheadBufferTest, AJumpStartsOver) {
    ReadaheadBuffer ra(0, 64 * 1024);
    std::string out;
    for (uint64_t off = 0; off < 3000; off += 1000) EXPECT_EQ(0u, ra.Take(off, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 8u * 1024);
    EXPECT_EQ(0u, ra.Take(50000, 1000, &out));  // a seek
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 1000u);
    EXPECT_EQ(0u, ra.Take(49000, 1000, &out));  // backwards
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 1000u);
    // Blocks served by the block cache keep the sequence going.
    ra.Note(50000, 1000);
    EXPECT_EQ(0u, ra.Take(51000, 1000, &out));
    EXPECT_EQ(ra.ReadSize(1000, 1 << 20), 8u * 1024);
}

TEST(ReadaheadBufferTest, FixedSizeFromTheFirstReadAndOffMeansOff) {
    ReadaheadBuffer fixed(32 * 1024, 0);
    std::string out;
    EXPECT_EQ(0u, fixed.Take(0, 1000, &out));
    EXPECT_EQ(fixed.ReadSize(1000, 1 << 20), 32u * 1024);
    EXPECT_EQ(fixed.ReadSize(40000, 1 << 20), 40000u);  // a block bigger than the size

    ReadaheadBuffer off(0, 0);
    for (uint64_t o = 0; o < 10000; o += 1000) {
        EXPECT_EQ(0u, off.Take(o, 1000, &out));
        EXPECT_EQ(off.ReadSize(1000, 1 << 20), 1000u);
    }
}

TEST(ReadaheadBufferTest, ABlockPartlyInTheBufferGivesThatPart) {
    ReadaheadBuffer ra(4096, 0);
    std::string out;
    ra.Store(1000, std::string(4096, 'x'));
    EXPECT_EQ(4096u, ra.Take(1000, 4096, &out));
    EXPECT_EQ(1096u, ra.Take(4000, 2000, &out));  // runs past the end: the part it has
    EXPECT_EQ(out.size(), 1096u);
    EXPECT_EQ(0u, ra.Take(500, 1000, &out));      // starts before it
    EXPECT_EQ(0u, ra.Take(5096, 100, &out));      // starts right after it
}

// ---------------------------------------------------------------------------
// Table scans
// ---------------------------------------------------------------------------

TEST_F(ReadaheadTableTest, ScansReadTheFileInFarFewerPieces) {
    const auto [plain, plain_reads] = Scan(0, 0);
    const auto [automatic, auto_reads] = Scan(256 * 1024, 0);
    const auto [fixed, fixed_reads] = Scan(0, 128 * 1024);
    ASSERT_EQ(plain.size(), static_cast<size_t>(kEntries));
    EXPECT_EQ(automatic, plain);
    EXPECT_EQ(fixed, plain);
    EXPECT_GT(plain_reads, 500u);  // one per block
    EXPECT_LT(auto_reads, 20u) << "plain " << plain_reads;
    EXPECT_LT(fixed_reads, 12u) << "plain " << plain_reads;
}

TEST_F(ReadaheadTableTest, ReverseScansAndSeeksReturnTheSameEntries) {
    auto plain_table = sstable::Table::Open(path_, Options(0));
    for (const size_t readahead : {size_t{0}, size_t{1}, size_t{3000}, size_t{64 * 1024}, size_t{8 << 20}}) {
        auto table = sstable::Table::Open(path_, Options(64 * 1024));
        auto it = table->NewIterator(true, nullptr, readahead);
        auto expected = plain_table->NewIterator(true, nullptr, 0);

        int n = 0;
        for (it.SeekToLast(), expected.SeekToLast(); expected.Valid(); it.Prev(), expected.Prev(), ++n) {
            ASSERT_TRUE(it.Valid());
            ASSERT_EQ(it.key(), expected.key());
            ASSERT_EQ(it.value(), expected.value());
        }
        EXPECT_FALSE(it.Valid());
        EXPECT_EQ(n, kEntries);

        // Seeks anywhere, each followed by a short scan in either direction.
        std::mt19937 rng(static_cast<uint32_t>(readahead));
        for (int round = 0; round < 300; ++round) {
            const int target = static_cast<int>(rng() % kEntries);
            const std::string seek = sstable::EncodeInternalKey(Key(target), kMaxSequenceNumber, kValueTypeForSeek);
            it.Seek(seek);
            expected.Seek(seek);
            const bool forwards = rng() % 2 == 0;
            for (int step = 0; step < 40 && expected.Valid(); ++step) {
                ASSERT_TRUE(it.Valid());
                ASSERT_EQ(it.key(), expected.key());
                ASSERT_EQ(it.value(), expected.value());
                if (forwards) {
                    it.Next();
                    expected.Next();
                } else {
                    it.Prev();
                    expected.Prev();
                }
            }
            EXPECT_EQ(it.Valid(), expected.Valid());
        }
    }
}

TEST_F(ReadaheadTableTest, BlocksCutFromTheBufferAreStillChecksummed) {
    // Damage one byte in a data block in the middle of the file.
    const auto size = fs::file_size(path_);
    {
        std::fstream f(path_, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(size / 2));
        char c = 0;
        f.read(&c, 1);
        f.seekp(static_cast<std::streamoff>(size / 2));
        c = static_cast<char>(c ^ 0x55);
        f.write(&c, 1);
    }
    for (const size_t readahead : {size_t{0}, size_t{1 << 20}}) {
        auto table = sstable::Table::Open(path_, Options(256 * 1024));
        auto it = table->NewIterator(true, nullptr, readahead);
        EXPECT_THROW(
                {
                    for (it.SeekToFirst(); it.Valid(); it.Next()) {
                    }
                },
                sstable::CorruptionError);
    }
}

TEST_F(ReadaheadTableTest, TheRateLimiterIsChargedForWhatIsRead) {
    auto table = sstable::Table::Open(path_, Options(0));
    auto limiter = std::make_shared<sstable::RateLimiter>(1ull << 40);
    auto it = table->NewIterator(false, limiter.get(), 64 * 1024);
    for (it.SeekToFirst(); it.Valid(); it.Next()) {
    }
    // Every data byte exactly once: a block that straddles the end of a
    // chunk takes its first part from the buffer, and the readahead reads
    // stop at the end of the data.
    const uint64_t charged = limiter->GetStats().bytes;
    EXPECT_GT(charged, fs::file_size(path_) * 9 / 10) << fs::file_size(path_);
    EXPECT_LE(charged, fs::file_size(path_));
}

// ---------------------------------------------------------------------------
// DB options
// ---------------------------------------------------------------------------

TEST(ReadaheadDbTest, ScansAndCompactionsGiveTheSameResultsWithAnySetting) {
    std::map<std::string, std::string> expected;
    for (const size_t compaction_readahead : {size_t{0}, size_t{1}, size_t{4096}, size_t{1 << 20}}) {
        ScopedTempDir tmp;
        Options o;
        o.create_if_missing = true;
        o.write_buffer_size = 128 * 1024;
        o.compaction.max_bytes_for_level_base = 256 * 1024;
        o.table_options.sync = false;
        o.compaction.target_file_size = 64 * 1024;
        o.table_options.block_size = 1024;
        o.compaction_readahead_size = compaction_readahead;
        auto db = DB::Open(o, tmp.path() / "db");
        std::mt19937 rng(5);
        std::map<std::string, std::string> model;
        for (int i = 0; i < 8000; ++i) {
            const int k = static_cast<int>(rng() % 3000);
            if (rng() % 10 == 0) {
                db->Delete({}, Key(k));
                model.erase(Key(k));
            } else {
                db->Put({}, Key(k), Value(i));
                model[Key(k)] = Value(i);
            }
        }
        db->Flush();
        db->WaitForBackgroundWork();
        db->CompactRange(std::nullopt, std::nullopt);
        if (expected.empty()) expected = model;
        EXPECT_EQ(model, expected);

        for (const size_t scan_readahead : {size_t{0}, size_t{1}, size_t{256 * 1024}}) {
            ReadOptions ro;
            ro.readahead_size = scan_readahead;
            ro.fill_cache = false;
            auto it = db->NewIterator(ro);
            auto e = model.begin();
            for (it->SeekToFirst(); it->Valid(); it->Next(), ++e) {
                ASSERT_NE(e, model.end());
                ASSERT_EQ(it->key(), e->first);
                ASSERT_EQ(it->value(), e->second);
            }
            EXPECT_EQ(e, model.end());
        }
    }
}
