// Block compression: codecs, the table format, and the DB.

#include <gtest/gtest.h>
#include "engine/crc32.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/compression.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using sstable::CompressionType;

namespace {

std::string UserKey(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08d", i);
    return buf;
}

std::string RandomBytes(std::mt19937& rng, size_t n) {
    std::string s(n, '\0');
    for (char& c : s) c = static_cast<char>(rng());
    return s;
}

// Text-like value: compresses well.
std::string CompressibleValue(int i) {
    return "user:" + std::to_string(i) + ";name=someone;email=nobody@example.invalid;status=active;" +
           std::string(40, 'x');
}

std::string CodecName(const ::testing::TestParamInfo<CompressionType>& p) {
    return sstable::CompressionName(p.param);
}

uint64_t DirBytes(const fs::path& dir, const std::string& ext) {
    uint64_t total = 0;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ext) total += e.file_size();
    }
    return total;
}

}  // namespace

// ---------------------------------------------------------------------------
// Codec functions
// ---------------------------------------------------------------------------

TEST(CompressionTest, NamesAndNoneIsAlwaysSupported) {
    EXPECT_STREQ(sstable::CompressionName(CompressionType::kNone), "none");
    EXPECT_STREQ(sstable::CompressionName(CompressionType::kSnappy), "snappy");
    EXPECT_STREQ(sstable::CompressionName(CompressionType::kZstd), "zstd");
    EXPECT_TRUE(sstable::CompressionSupported(CompressionType::kNone));
    EXPECT_TRUE(sstable::CompressionSupported(sstable::DefaultCompression()));
    EXPECT_EQ(sstable::Options{}.compression, sstable::DefaultCompression());
}

class CodecTest : public ::testing::TestWithParam<CompressionType> {
protected:
    void SetUp() override {
        if (!sstable::CompressionSupported(GetParam())) {
            GTEST_SKIP() << sstable::CompressionName(GetParam()) << " not built in";
        }
    }
};

TEST_P(CodecTest, RoundTrips) {
    std::mt19937 rng(1);
    std::vector<std::string> inputs = {"", "a", std::string(10000, 'z'), RandomBytes(rng, 5000)};
    std::string text;
    for (int i = 0; i < 200; ++i) text += CompressibleValue(i);
    inputs.push_back(text);
    for (const auto& in : inputs) {
        std::string out;
        ASSERT_TRUE(sstable::Compress(GetParam(), in, 3, out));
        EXPECT_EQ(sstable::Uncompress(GetParam(), out), in) << "size " << in.size();
    }
}

// Snappy and zstd only.
class RealCodecTest : public CodecTest {};

TEST_P(RealCodecTest, ShrinksRepetitiveData) {
    const std::string in(64 * 1024, 'q');
    std::string out;
    ASSERT_TRUE(sstable::Compress(GetParam(), in, 3, out));
    EXPECT_LT(out.size(), in.size() / 10);
}

TEST_P(RealCodecTest, GarbageIsRejected) {
    std::mt19937 rng(2);
    for (int i = 0; i < 50; ++i) {
        const std::string junk = RandomBytes(rng, 1 + rng() % 200);
        try {
            // Random bytes can occasionally be a valid stream; it must then
            // just decode, never crash or overrun.
            (void)sstable::Uncompress(GetParam(), junk);
        } catch (const sstable::CorruptionError&) {
        }
    }
    // A valid stream with its tail cut off never decodes.
    std::string out;
    ASSERT_TRUE(sstable::Compress(GetParam(), std::string(5000, 'r') + RandomBytes(rng, 500), 3, out));
    out.resize(out.size() / 2);
    EXPECT_THROW((void)sstable::Uncompress(GetParam(), out), sstable::CorruptionError);
}

// Found by libFuzzer: a damaged block whose header claims a ~4 GiB
// uncompressed size must be rejected before that much is allocated.
TEST_P(RealCodecTest, HugeClaimedSizeIsRejectedWithoutAllocating) {
    std::string block;
    if (GetParam() == sstable::CompressionType::kSnappy) {
        block = std::string("\x97\xb6\xdc\xfa\x0f", 5);  // varint 4283898647
        block += std::string(40, 'x');
    } else {
        // zstd frame: magic, descriptor (single segment, 8-byte content
        // size), content size 2^40.
        block = std::string("\x28\xb5\x2f\xfd\xe0", 5);
        block += std::string("\x00\x00\x00\x00\x00\x01\x00\x00", 8);
        block += std::string(40, 'x');
    }
    try {
        (void)sstable::Uncompress(GetParam(), block);
        FAIL() << "accepted a block claiming a huge size";
    } catch (const sstable::CorruptionError& e) {
        // Rejected by the header check, not after a failed decode.
        EXPECT_NE(std::string(e.what()).find("header"), std::string::npos) << e.what();
    }
    // Bigger than any real block, even if the stream could expand that far.
    if (GetParam() == sstable::CompressionType::kSnappy) {
        std::string big = std::string("\x80\x80\x80\x88\x01", 5);  // varint 2^28 + 2^24, over the cap
        big += std::string(20u << 20, 'x');
        EXPECT_THROW((void)sstable::Uncompress(GetParam(), big), sstable::CorruptionError);
    }
}

INSTANTIATE_TEST_SUITE_P(AllCodecs, CodecTest,
                         ::testing::Values(CompressionType::kNone, CompressionType::kSnappy, CompressionType::kZstd),
                         CodecName);
INSTANTIATE_TEST_SUITE_P(Codecs, RealCodecTest, ::testing::Values(CompressionType::kSnappy, CompressionType::kZstd),
                         CodecName);

TEST(CompressionTest, MissingCodecIsAClearError) {
    for (CompressionType type : {CompressionType::kSnappy, CompressionType::kZstd}) {
        if (sstable::CompressionSupported(type)) continue;
        std::string out;
        EXPECT_FALSE(sstable::Compress(type, "abc", 3, out));
        try {
            (void)sstable::Uncompress(type, "abc");
            ADD_FAILURE() << "expected CorruptionError";
        } catch (const sstable::CorruptionError& e) {
            EXPECT_NE(std::string(e.what()).find(sstable::CompressionName(type)), std::string::npos);
        }
        ScopedTempDir tmp;
        sstable::Options o;
        o.compression = type;
        EXPECT_THROW(sstable::TableBuilder(tmp.path() / "x.sst", o), std::invalid_argument);
        Options db_options;
        db_options.table_options.compression = type;
        EXPECT_THROW(DB::Open(db_options, tmp.path() / "db"), std::invalid_argument);
    }
}

// ---------------------------------------------------------------------------
// Tables
// ---------------------------------------------------------------------------

class CompressedTableTest : public ::testing::TestWithParam<CompressionType> {
protected:
    void SetUp() override {
        if (!sstable::CompressionSupported(GetParam())) {
            GTEST_SKIP() << sstable::CompressionName(GetParam()) << " not built in";
        }
    }

    sstable::Options Opts(CompressionType type) const {
        sstable::Options o;
        o.compression = type;
        o.sync = false;
        return o;
    }

    // Returns the number of compressed blocks.
    uint64_t Write(const fs::path& path, CompressionType type, int n, bool random_values = false) {
        std::mt19937 rng(3);
        sstable::TableBuilder b(path, Opts(type));
        for (int i = 0; i < n; ++i) {
            b.Add(sstable::EncodeInternalKey(UserKey(i), static_cast<SequenceNumber>(i + 1), ValueType::kTypeValue),
                  random_values ? RandomBytes(rng, 100) : CompressibleValue(i));
        }
        b.Finish();
        return b.CompressedBlocks();
    }

    ScopedTempDir tmp_;
};

TEST_P(CompressedTableTest, ReadsBackEverythingAndIsSmaller) {
    const fs::path plain = tmp_.path() / "plain.sst";
    const fs::path packed = tmp_.path() / "packed.sst";
    Write(plain, CompressionType::kNone, 3000);
    const uint64_t compressed = Write(packed, GetParam(), 3000);
    if (GetParam() == CompressionType::kNone) {
        EXPECT_EQ(compressed, 0u);
    } else {
        EXPECT_GT(compressed, 0u);
        EXPECT_LT(fs::file_size(packed), fs::file_size(plain) / 2);
    }

    // The reader doesn't need to be told the codec.
    auto table = sstable::Table::Open(packed, sstable::Options{});
    int n = 0;
    auto it = table->NewIterator();
    for (it.SeekToFirst(); it.Valid(); it.Next(), ++n) {
        ASSERT_EQ(sstable::ExtractUserKey(it.key()), UserKey(n));
        ASSERT_EQ(it.value(), CompressibleValue(n));
    }
    EXPECT_EQ(n, 3000);
    for (it.SeekToLast(); it.Valid(); it.Prev()) --n;
    EXPECT_EQ(n, 0);
    for (int i = 0; i < 3000; i += 37) {
        auto r = table->Get(UserKey(i));
        ASSERT_TRUE(r.found);
        EXPECT_EQ(r.value, CompressibleValue(i));
    }
    EXPECT_FALSE(table->Get("nope").found);
}

TEST_P(CompressedTableTest, IncompressibleBlocksAreStoredRaw) {
    EXPECT_EQ(Write(tmp_.path() / "r.sst", GetParam(), 1000, /*random_values=*/true), 0u);
    auto table = sstable::Table::Open(tmp_.path() / "r.sst");
    EXPECT_TRUE(table->Get(UserKey(500)).found);
}

TEST_P(CompressedTableTest, CorruptCompressedBlockIsDetected) {
    const fs::path p = tmp_.path() / "c.sst";
    Write(p, GetParam(), 500);
    {
        std::fstream f(p, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(10);
        f.put('\x7f');
    }
    auto table = sstable::Table::Open(p);
    EXPECT_THROW((void)table->Get(UserKey(0)), sstable::CorruptionError);
}

TEST_P(CompressedTableTest, WorksWithBlockCache) {
    const fs::path p = tmp_.path() / "c.sst";
    Write(p, GetParam(), 3000);
    sstable::Options o;
    o.block_cache = std::make_shared<sstable::BlockCache>(1 << 20);
    auto table = sstable::Table::Open(p, o);
    for (int round = 0; round < 2; ++round) {
        for (int i = 0; i < 3000; i += 11) ASSERT_EQ(table->Get(UserKey(i)).value, CompressibleValue(i));
    }
    const auto s = o.block_cache->Stats();
    EXPECT_GT(s.hits, s.misses);
}

INSTANTIATE_TEST_SUITE_P(AllCodecs, CompressedTableTest,
                         ::testing::Values(CompressionType::kNone, CompressionType::kSnappy, CompressionType::kZstd),
                         CodecName);

TEST(CompressionTest, UnknownCompressionTypeIsCorruption) {
    // One data block, no filter: [data][trailer][index][trailer][footer].
    ScopedTempDir tmp;
    const fs::path p = tmp.path() / "u.sst";
    sstable::Options o;
    o.compression = CompressionType::kNone;
    o.bloom_bits_per_key = 0;
    o.block_size = 1 << 20;
    {
        sstable::TableBuilder b(p, o);
        for (int i = 0; i < 10; ++i) {
            b.Add(sstable::EncodeInternalKey(UserKey(i), 1, ValueType::kTypeValue), "v");
        }
        b.Finish();
    }
    std::string bytes;
    {
        std::ifstream in(p, std::ios::binary);
        bytes.assign(std::istreambuf_iterator<char>(in), {});
    }
    const sstable::Footer footer =
            sstable::Footer::DecodeFrom(std::string_view(bytes).substr(bytes.size() - sstable::Footer::kEncodedLength));
    const size_t n = footer.index_handle.offset - sstable::kBlockTrailerSize;  // data block size
    // Type 7 with a matching checksum: only the type check can catch it.
    bytes[n] = 7;
    std::string crc;
    coding::PutFixed32(crc, crc32::Checksum(bytes.data(), n + 1));
    bytes.replace(n + 1, 4, crc);
    {
        std::ofstream out(p, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    auto table = sstable::Table::Open(p, o);
    EXPECT_THROW((void)table->Get(UserKey(1)), sstable::CorruptionError);
}

// ---------------------------------------------------------------------------
// DB
// ---------------------------------------------------------------------------

TEST(DBCompressionTest, CodecCanChangeBetweenOpensAndOldTablesStayReadable) {
    std::vector<CompressionType> codecs;
    for (CompressionType t : {CompressionType::kZstd, CompressionType::kNone, CompressionType::kSnappy}) {
        if (sstable::CompressionSupported(t)) codecs.push_back(t);
    }
    ScopedTempDir tmp;
    std::map<std::string, std::string> model;
    int next = 0;
    for (int round = 0; round < 2; ++round) {
        for (CompressionType t : codecs) {
            Options o;
            o.write_buffer_size = 16 * 1024;
            o.table_options.sync = false;
            o.table_options.compression = t;
            o.use_background_thread = false;
            auto db = DB::Open(o, tmp.path());
            for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v);
            for (int i = 0; i < 800; ++i, ++next) {
                const std::string k = UserKey(next % 1500);
                db->Put({}, k, CompressibleValue(next));
                model[k] = CompressibleValue(next);
            }
            db->Flush();
        }
    }
    Options o;
    o.use_background_thread = false;
    auto db = DB::Open(o, tmp.path());
    db->CompactRange(std::nullopt, std::nullopt);
    for (const auto& [k, v] : model) ASSERT_EQ(db->Get({}, k), v);
}

TEST(DBCompressionTest, CompressedDatabaseIsSmaller) {
    const CompressionType codec = sstable::DefaultCompression();
    if (codec == CompressionType::kNone) GTEST_SKIP() << "no codec built in";
    auto fill = [](const fs::path& dir, CompressionType t) {
        Options o;
        o.table_options.sync = false;
        o.table_options.compression = t;
        o.use_background_thread = false;
        auto db = DB::Open(o, dir);
        for (int i = 0; i < 5000; ++i) db->Put({}, UserKey(i), CompressibleValue(i));
        db->Flush();
        return DirBytes(dir, ".sst");
    };
    ScopedTempDir plain;
    ScopedTempDir packed;
    const uint64_t plain_bytes = fill(plain.path(), CompressionType::kNone);
    const uint64_t packed_bytes = fill(packed.path(), codec);
    EXPECT_LT(packed_bytes, plain_bytes / 2) << plain_bytes << " vs " << packed_bytes;
}
