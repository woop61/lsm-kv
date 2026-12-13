#include <gtest/gtest.h>
#include "table/table.hpp"
#include "table/table_builder.hpp"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "engine/posix_io.hpp"

using namespace sstable;

namespace {

std::string UserKey(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08d", i);
    return buf;
}

class SSTableTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir_ = std::filesystem::temp_directory_path() /
               ("lsm_sstable_test_" + std::to_string(io::ProcessId()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::remove_all(dir_);
        std::filesystem::create_directories(dir_);
        path_ = dir_ / "000001.sst";
    }

    void TearDown() override { std::filesystem::remove_all(dir_); }

    // Writes keys 0..n-1 (even keys only if `sparse`) with value "v<i>".
    void WriteTable(int n, Options options = {}, bool sparse = false) {
        TableBuilder builder(path_, options);
        for (int i = 0; i < n; ++i) {
            if (sparse && i % 2 != 0) continue;
            builder.Add(EncodeInternalKey(UserKey(i), static_cast<SequenceNumber>(i + 1),
                                          ValueType::kTypeValue),
                        "v" + std::to_string(i));
        }
        builder.Finish();
    }

    void CorruptByte(uint64_t offset) {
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

} // namespace

TEST_F(SSTableTest, EmptyTable) {
    WriteTable(0);
    auto table = Table::Open(path_);
    EXPECT_FALSE(table->Get("anything").found);
    auto it = table->NewIterator();
    it.SeekToFirst();
    EXPECT_FALSE(it.Valid());
    it.Seek(EncodeInternalKey("a", 1, ValueType::kTypeValue));
    EXPECT_FALSE(it.Valid());
}

TEST_F(SSTableTest, SingleEntry) {
    {
        TableBuilder builder(path_);
        builder.Add(InternalKey("hello", 1, ValueType::kTypeValue), "world");
        EXPECT_EQ(builder.NumEntries(), 1u);
        const uint64_t size = builder.Finish();
        EXPECT_EQ(size, std::filesystem::file_size(path_));
    }
    auto table = Table::Open(path_);
    auto r = table->Get("hello");
    EXPECT_TRUE(r.found);
    EXPECT_FALSE(r.is_deleted);
    EXPECT_EQ(r.value, "world");
    EXPECT_FALSE(table->Get("hell").found);
    EXPECT_FALSE(table->Get("hello!").found);
}

TEST_F(SSTableTest, ManyEntriesAcrossBlocks) {
    Options options;
    options.block_size = 256;  // force many data blocks
    constexpr int kN = 5000;
    WriteTable(kN, options);

    auto table = Table::Open(path_, options);
    for (int i = 0; i < kN; ++i) {
        auto r = table->Get(UserKey(i));
        ASSERT_TRUE(r.found) << i;
        EXPECT_EQ(r.value, "v" + std::to_string(i));
    }
    EXPECT_FALSE(table->Get(UserKey(kN)).found);
    EXPECT_FALSE(table->Get("").found);
    EXPECT_FALSE(table->Get("zzz").found);
}

TEST_F(SSTableTest, MissingKeysBetweenPresentKeys) {
    Options options;
    options.block_size = 128;
    WriteTable(2000, options, /*sparse=*/true);
    auto table = Table::Open(path_, options);
    for (int i = 0; i < 2000; ++i) {
        EXPECT_EQ(table->Get(UserKey(i)).found, i % 2 == 0) << i;
    }
}

TEST_F(SSTableTest, IteratorVisitsAllEntriesInOrder) {
    Options options;
    options.block_size = 200;
    constexpr int kN = 1000;
    WriteTable(kN, options);
    auto table = Table::Open(path_, options);

    auto it = table->NewIterator();
    it.SeekToFirst();
    for (int i = 0; i < kN; ++i) {
        ASSERT_TRUE(it.Valid()) << i;
        const auto parsed = ParseInternalKey(it.key());
        EXPECT_EQ(parsed.user_key, UserKey(i));
        EXPECT_EQ(parsed.sequence, static_cast<SequenceNumber>(i + 1));
        EXPECT_EQ(it.value(), "v" + std::to_string(i));
        it.Next();
    }
    EXPECT_FALSE(it.Valid());
}

TEST_F(SSTableTest, IteratorSeek) {
    Options options;
    options.block_size = 128;
    WriteTable(1000, options, /*sparse=*/true);
    auto table = Table::Open(path_, options);
    auto it = table->NewIterator();

    // Seek to an odd (absent) key lands on the next even key, possibly in the next block.
    for (int i = 1; i < 997; i += 2) {
        it.Seek(EncodeInternalKey(UserKey(i), kMaxSequenceNumber, ValueType::kTypeValue));
        ASSERT_TRUE(it.Valid()) << i;
        EXPECT_EQ(ExtractUserKey(it.key()), UserKey(i + 1));
    }
    it.Seek(EncodeInternalKey(UserKey(999), kMaxSequenceNumber, ValueType::kTypeValue));
    EXPECT_FALSE(it.Valid());

    it.Seek(EncodeInternalKey("", kMaxSequenceNumber, ValueType::kTypeValue));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(ExtractUserKey(it.key()), UserKey(0));
}

TEST_F(SSTableTest, TombstonesAndMultipleVersions) {
    {
        TableBuilder builder(path_);
        builder.Add(InternalKey("a", 5, ValueType::kTypeValue), "a5");
        builder.Add(InternalKey("b", 9, ValueType::kTypeDeletion), "");
        builder.Add(InternalKey("b", 4, ValueType::kTypeValue), "b4");
        builder.Add(InternalKey("c", 7, ValueType::kTypeValue), "c7");
        builder.Add(InternalKey("c", 3, ValueType::kTypeValue), "c3");
        builder.Finish();
    }
    auto table = Table::Open(path_);

    auto a = table->Get("a");
    EXPECT_TRUE(a.found);
    EXPECT_EQ(a.value, "a5");

    auto b = table->Get("b");
    EXPECT_TRUE(b.found);
    EXPECT_TRUE(b.is_deleted);

    EXPECT_EQ(table->Get("c").value, "c7");

    // Snapshot reads see older versions.
    EXPECT_EQ(table->Get("c", 6).value, "c3");
    EXPECT_FALSE(table->Get("c", 2).found);
    auto b_old = table->Get("b", 8);
    EXPECT_TRUE(b_old.found);
    EXPECT_FALSE(b_old.is_deleted);
    EXPECT_EQ(b_old.value, "b4");
    EXPECT_FALSE(table->Get("a", 4).found);
}

TEST_F(SSTableTest, LargeValuesAndBinaryData) {
    const std::string big(100 * 1024, 'x');
    const std::string bin_key("k\0\xff", 3);
    const std::string bin_val("\0\x01\x02\0", 4);
    {
        TableBuilder builder(path_);
        builder.Add(InternalKey("big", 1, ValueType::kTypeValue), big);
        builder.Add(InternalKey(bin_key, 2, ValueType::kTypeValue), bin_val);
        builder.Add(InternalKey("z", 3, ValueType::kTypeValue), "");
        builder.Finish();
    }
    auto table = Table::Open(path_);
    EXPECT_EQ(table->Get("big").value, big);
    EXPECT_EQ(table->Get(bin_key).value, bin_val);
    auto z = table->Get("z");
    EXPECT_TRUE(z.found);
    EXPECT_EQ(z.value, "");
}

TEST_F(SSTableTest, AddRejectsOutOfOrderAndDuplicateKeys) {
    TableBuilder builder(path_);
    builder.Add(InternalKey("b", 5, ValueType::kTypeValue), "1");
    EXPECT_THROW(builder.Add(InternalKey("a", 6, ValueType::kTypeValue), "2"), std::invalid_argument);
    EXPECT_THROW(builder.Add(InternalKey("b", 5, ValueType::kTypeValue), "2"), std::invalid_argument);
    // Same user key with a higher sequence sorts *before* -> rejected.
    EXPECT_THROW(builder.Add(InternalKey("b", 6, ValueType::kTypeValue), "2"), std::invalid_argument);
    EXPECT_NO_THROW(builder.Add(InternalKey("b", 4, ValueType::kTypeValue), "3"));
    EXPECT_THROW(builder.Add(std::string_view("short"), "x"), CorruptionError);
}

TEST_F(SSTableTest, BuilderCannotBeUsedAfterFinish) {
    TableBuilder builder(path_);
    builder.Add(InternalKey("a", 1, ValueType::kTypeValue), "1");
    builder.Finish();
    EXPECT_THROW(builder.Add(InternalKey("b", 1, ValueType::kTypeValue), "2"), std::logic_error);
    EXPECT_THROW(builder.Finish(), std::logic_error);
}

TEST_F(SSTableTest, AbandonAndDestructorRemovePartialFile) {
    {
        TableBuilder builder(path_);
        builder.Add(InternalKey("a", 1, ValueType::kTypeValue), "1");
        builder.Abandon();
    }
    EXPECT_FALSE(std::filesystem::exists(path_));
    {
        TableBuilder builder(path_);
        builder.Add(InternalKey("a", 1, ValueType::kTypeValue), "1");
    }  // destroyed without Finish()
    EXPECT_FALSE(std::filesystem::exists(path_));
}

TEST_F(SSTableTest, SmallestAndLargestKeys) {
    TableBuilder builder(path_);
    builder.Add(InternalKey("a", 3, ValueType::kTypeValue), "1");
    builder.Add(InternalKey("m", 2, ValueType::kTypeValue), "2");
    builder.Add(InternalKey("z", 1, ValueType::kTypeDeletion), "");
    EXPECT_EQ(builder.SmallestKey(), EncodeInternalKey("a", 3, ValueType::kTypeValue));
    EXPECT_EQ(builder.LargestKey(), EncodeInternalKey("z", 1, ValueType::kTypeDeletion));
    builder.Finish();
}

TEST_F(SSTableTest, BloomFilterRejectsMostAbsentKeys) {
    WriteTable(2000);
    auto table = Table::Open(path_);
    for (int i = 0; i < 2000; ++i) {
        ASSERT_TRUE(table->KeyMayMatch(UserKey(i)));
    }
    int false_positives = 0;
    for (int i = 0; i < 10000; ++i) {
        if (table->KeyMayMatch("absent" + std::to_string(i))) ++false_positives;
    }
    EXPECT_LT(false_positives, 300);  // ~1% expected
}

TEST_F(SSTableTest, BloomFilterDisabled) {
    Options options;
    options.bloom_bits_per_key = 0;
    WriteTable(100, options);
    auto table = Table::Open(path_, options);
    EXPECT_TRUE(table->KeyMayMatch("absent"));  // no filter: always "maybe"
    EXPECT_FALSE(table->Get("absent").found);
    EXPECT_EQ(table->Get(UserKey(42)).value, "v42");
}

TEST_F(SSTableTest, OpenRejectsMissingFile) {
    EXPECT_THROW(Table::Open(dir_ / "nope.sst"), std::system_error);
}

TEST_F(SSTableTest, OpenRejectsTruncatedFile) {
    WriteTable(100);
    std::filesystem::resize_file(path_, 10);
    EXPECT_THROW(Table::Open(path_), CorruptionError);
}

TEST_F(SSTableTest, OpenRejectsNonTableFile) {
    {
        std::ofstream f(path_, std::ios::binary);
        f << std::string(4096, 'q');
    }
    EXPECT_THROW(Table::Open(path_), CorruptionError);
}

TEST_F(SSTableTest, OpenRejectsCorruptIndexBlock) {
    WriteTable(100);
    const uint64_t size = std::filesystem::file_size(path_);
    // Last byte before the footer is the index block's CRC.
    CorruptByte(size - Footer::kEncodedLength - 1);
    EXPECT_THROW(Table::Open(path_), CorruptionError);
}

TEST_F(SSTableTest, ReadDetectsCorruptDataBlock) {
    WriteTable(100);
    CorruptByte(3);  // inside the first data block
    auto table = Table::Open(path_);
    EXPECT_THROW((void)table->Get(UserKey(0)), CorruptionError);
    auto it = table->NewIterator();
    EXPECT_THROW(it.SeekToFirst(), CorruptionError);
}

TEST_F(SSTableTest, ChecksumVerificationCanBeDisabledForDataBlocks) {
    // One data block, no filter: [data][trailer][index][trailer][footer].
    Options options;
    options.block_size = 1 << 20;
    options.bloom_bits_per_key = 0;
    WriteTable(10, options);

    std::string footer_bytes(Footer::kEncodedLength, '\0');
    {
        std::ifstream in(path_, std::ios::binary);
        in.seekg(-static_cast<std::streamoff>(Footer::kEncodedLength), std::ios::end);
        in.read(footer_bytes.data(), static_cast<std::streamsize>(footer_bytes.size()));
    }
    const Footer footer = Footer::DecodeFrom(footer_bytes);
    // The byte just before the index block is the last byte of the data block's CRC.
    CorruptByte(footer.index_handle.offset - 1);

    auto strict = Table::Open(path_, options);
    EXPECT_THROW((void)strict->Get(UserKey(1)), CorruptionError);

    Options relaxed_options = options;
    relaxed_options.verify_checksums = false;
    auto relaxed = Table::Open(path_, relaxed_options);
    EXPECT_EQ(relaxed->Get(UserKey(1)).value, "v1");
}

TEST_F(SSTableTest, ConcurrentReaders) {
    Options options;
    options.block_size = 512;
    constexpr int kN = 3000;
    WriteTable(kN, options);
    auto table = Table::Open(path_, options);

    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            for (int j = 0; j < 2000; ++j) {
                const int i = static_cast<int>(rng() % kN);
                auto r = table->Get(UserKey(i));
                if (!r.found || r.value != "v" + std::to_string(i)) ++failures;
            }
        });
    }
    for (auto& th : threads) th.join();
    EXPECT_EQ(failures.load(), 0);
}

// Randomized comparison against std::map across block sizes / restart intervals.
struct LayoutParam {
    size_t block_size;
    int restart_interval;
};

class SSTableLayoutTest : public SSTableTest, public ::testing::WithParamInterface<LayoutParam> {};

TEST_P(SSTableLayoutTest, MatchesReferenceModel) {
    Options options;
    options.block_size = GetParam().block_size;
    options.block_restart_interval = GetParam().restart_interval;

    std::mt19937 rng(1234);
    std::map<std::string, std::string> model;
    while (model.size() < 1500) {
        std::string key = "k" + std::to_string(rng() % 100000);
        std::string value(rng() % 64, static_cast<char>('a' + rng() % 26));
        model[key] = value;
    }
    {
        TableBuilder builder(path_, options);
        SequenceNumber seq = 1;
        for (const auto& [k, v] : model) {
            builder.Add(EncodeInternalKey(k, seq++, ValueType::kTypeValue), v);
        }
        EXPECT_EQ(builder.NumEntries(), model.size());
        builder.Finish();
    }

    auto table = Table::Open(path_, options);
    for (const auto& [k, v] : model) {
        auto r = table->Get(k);
        ASSERT_TRUE(r.found) << k;
        EXPECT_EQ(r.value, v);
    }
    for (int i = 0; i < 2000; ++i) {
        std::string key = "k" + std::to_string(rng() % 100000);
        EXPECT_EQ(table->Get(key).found, model.count(key) == 1) << key;
    }

    auto it = table->NewIterator();
    it.SeekToFirst();
    for (const auto& [k, v] : model) {
        ASSERT_TRUE(it.Valid());
        EXPECT_EQ(ExtractUserKey(it.key()), k);
        EXPECT_EQ(it.value(), v);
        it.Next();
    }
    EXPECT_FALSE(it.Valid());
}

INSTANTIATE_TEST_SUITE_P(Layouts, SSTableLayoutTest,
                         ::testing::Values(LayoutParam{64, 1}, LayoutParam{256, 4},
                                           LayoutParam{4096, 16}, LayoutParam{1 << 20, 128}));
