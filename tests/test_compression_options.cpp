// Compression settings: the codec per level (compression_per_level,
// bottommost_compression) and zstd dictionaries (zstd_dict_bytes): which
// codec each table gets, tables built with a dictionary (smaller, every
// entry and filter intact, partitioned or not, training that fails), and
// both end to end in a DB.

#include <gtest/gtest.h>
#include "engine/compaction.hpp"
#include "engine/db.hpp"
#include "engine/memtable.hpp"
#include "support/temp_dir.hpp"
#include "table/compression.hpp"
#include "table/flush.hpp"
#include "table/table.hpp"

#include <cstdio>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <random>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using sstable::CompressionType;

namespace {

std::string Key(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%07d", i);
    return buf;
}

// JSON-like records: field names and formats repeat across values, the
// values themselves vary.
std::string Record(int i) {
    static constexpr const char* kCountries[] = {"DE", "US", "FR", "JP", "BR", "IN"};
    std::mt19937 rng(static_cast<uint32_t>(i));
    auto next = [&rng](unsigned n) { return static_cast<unsigned>(rng() % n); };
    char buf[256];
    std::snprintf(buf, sizeof(buf),
                  R"({"user_id":%d,"email":"user%u@example.com","country":"%s","created_at":"2026-%02u-%02uT%02u:00:00Z","score":%u})",
                  i, next(1000000), kCountries[next(6)], 1 + next(12), 1 + next(28), next(24), next(100000));
    return buf;
}

bool Have(CompressionType t) { return sstable::CompressionSupported(t); }

std::string CodecOf(const fs::path& path) {
    auto table = sstable::Table::Open(path);
    auto it = table->Properties().find(sstable::kPropCompression);
    return it == table->Properties().end() ? "" : it->second;
}

}  // namespace

// ---------------------------------------------------------------------------
// Codec per level
// ---------------------------------------------------------------------------

TEST(CompressionPerLevelTest, PicksTheEntryForTheLevelAndTheBottommostOverride) {
    CompactionOptions o;
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kSnappy, 3, true), CompressionType::kSnappy);

    o.compression_per_level = {CompressionType::kNone, CompressionType::kNone, CompressionType::kSnappy};
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kZstd, 0, false), CompressionType::kNone);
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kZstd, 2, false), CompressionType::kSnappy);
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kZstd, 6, false), CompressionType::kSnappy);  // past the list
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kZstd, 6, true), CompressionType::kSnappy);

    o.bottommost_compression = CompressionType::kZstd;
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kNone, 6, true), CompressionType::kZstd);
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kNone, 2, true), CompressionType::kZstd);
    EXPECT_EQ(CompressionForLevel(o, CompressionType::kNone, 2, false), CompressionType::kSnappy);
}

TEST(CompressionPerLevelTest, TablesGetTheCodecOfTheLevelTheyAreWrittenTo) {
    if (!Have(CompressionType::kSnappy) || !Have(CompressionType::kZstd)) GTEST_SKIP() << "needs snappy and zstd";
    ScopedTempDir tmp;
    Options o;
    o.create_if_missing = true;
    o.write_buffer_size = 32 * 1024;
    o.compaction.max_bytes_for_level_base = 64 * 1024;
    o.compaction.target_file_size = 32 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.table_options.compression = CompressionType::kZstd;  // only where nothing else applies
    o.table_options.sync = false;
    o.compaction.compression_per_level = {CompressionType::kNone, CompressionType::kSnappy};
    o.compaction.bottommost_compression = CompressionType::kZstd;
    o.use_background_thread = false;
    auto db = DB::Open(o, tmp.path() / "db");
    for (int i = 0; i < 8000; ++i) db->Put({}, Key(i * 7919 % 8000), Record(i));
    // Whether a flushed table is still in L0 now depends on where flushes
    // fell (memtable sizes vary with the skiplist's random node heights):
    // flush one more with compactions off so level 0 surely has a table.
    MutableOptions off = db->GetMutableOptions();
    off.disable_auto_compactions = true;
    db->SetOptions(off);
    db->Put({}, Key(0), Record(0));
    db->Flush();

    int deepest = 0;
    for (const TableFileInfo& t : db->LiveTableInfos()) deepest = std::max(deepest, t.level);
    ASSERT_GE(deepest, 2) << *db->GetProperty("kv.levels");
    std::map<int, std::set<std::string>> codecs;
    for (const TableFileInfo& t : db->LiveTableInfos()) {
        codecs[t.level].insert(CodecOf(sstable::TableFileName(tmp.path() / "db", t.number)));
    }
    EXPECT_EQ(codecs[0], std::set<std::string>{"none"}) << "flushes use level 0's codec";
    EXPECT_EQ(codecs[deepest], std::set<std::string>{"zstd"});
    for (int level = 1; level < deepest; ++level) {
        if (codecs.contains(level)) {
            EXPECT_TRUE(codecs[level].contains("snappy")) << "level " << level;
        }
    }

    // Change at runtime: new tables follow (older level-0 tables keep
    // theirs until compaction rewrites them).
    MutableOptions m = db->GetMutableOptions();
    m.compaction.compression_per_level = {CompressionType::kSnappy};
    db->SetOptions(m);
    uint64_t newest_before = 0;
    for (const TableFileInfo& t : db->LiveTableInfos()) newest_before = std::max(newest_before, t.number);
    db->Put({}, "after", "x");
    db->Flush();
    size_t new_tables = 0;
    for (const TableFileInfo& t : db->LiveTableInfos()) {
        if (t.number <= newest_before) continue;
        ++new_tables;
        EXPECT_EQ(CodecOf(sstable::TableFileName(tmp.path() / "db", t.number)), "snappy") << "level " << t.level;
    }
    EXPECT_GT(new_tables, 0u);
    for (int i = 0; i < 8000; i += 101) EXPECT_TRUE(db->Get({}, Key(i)).has_value());
}

TEST(CompressionPerLevelTest, CodecsTheBuildLacksAreRejected) {
    if (Have(CompressionType::kZstd)) GTEST_SKIP() << "needs a build without zstd";
    ScopedTempDir tmp;
    Options o;
    o.compaction.bottommost_compression = CompressionType::kZstd;
    EXPECT_THROW((void)DB::Open(o, tmp.path() / "a"), std::invalid_argument);
    Options p;
    p.compaction.compression_per_level = {CompressionType::kNone, CompressionType::kZstd};
    EXPECT_THROW((void)DB::Open(p, tmp.path() / "b"), std::invalid_argument);
}

// ---------------------------------------------------------------------------
// zstd dictionaries: tables
// ---------------------------------------------------------------------------

namespace {

class DictionaryTableTest : public ::testing::Test {
protected:
    void SetUp() override {
        if (!Have(CompressionType::kZstd)) GTEST_SKIP() << "needs zstd";
    }

    fs::path Build(uint64_t number, int entries, size_t dict_bytes, size_t partition = 0) {
        MemTable mem;
        for (int i = 0; i < entries; ++i) mem.Add(static_cast<SequenceNumber>(i + 1), ValueType::kTypeValue, Key(i), Record(i));
        sstable::Options o = Options(dict_bytes, partition);
        return sstable::FlushMemTable(mem, tmp_.path(), number, o)->path;
    }

    static sstable::Options Options(size_t dict_bytes, size_t partition = 0) {
        sstable::Options o;
        o.compression = CompressionType::kZstd;
        o.zstd_dict_bytes = dict_bytes;
        o.index_partition_size = partition;
        o.sync = false;
        return o;
    }

    static void ExpectAllEntries(const fs::path& path, int entries, sstable::Options o) {
        auto table = sstable::Table::Open(path, o);
        EXPECT_EQ(table->VerifyChecksums(), static_cast<uint64_t>(entries));
        auto it = table->NewIterator();
        int n = 0;
        for (it.SeekToFirst(); it.Valid(); it.Next(), ++n) {
            ASSERT_EQ(sstable::ParseInternalKey(it.key()).user_key, Key(n));
            ASSERT_EQ(it.value(), Record(n));
        }
        EXPECT_EQ(n, entries);
        for (int i = 0; i < entries; i += 37) {
            EXPECT_TRUE(table->KeyMayMatch(Key(i))) << i;  // no filter loses a key
            const auto got = table->Get(Key(i));
            ASSERT_TRUE(got.found) << i;
            EXPECT_EQ(got.value, Record(i));
        }
    }

    ScopedTempDir tmp_;
};

}  // namespace

TEST_F(DictionaryTableTest, SmallRecordsCompressBetterAndReadBackIntact) {
    constexpr int kEntries = 20000;
    // A ~500 KB table: a 4 KiB dictionary (a 16 KiB one is for tables of
    // several MB, where its own size is noise).
    const fs::path plain = Build(1, kEntries, 0);
    const fs::path dict = Build(2, kEntries, 4096);

    auto table = sstable::Table::Open(dict);
    EXPECT_GT(table->DictionaryBytes(), 1000u);
    EXPECT_LE(table->DictionaryBytes(), 4096u);
    EXPECT_EQ(table->Properties().at(std::string(sstable::kPropCompressionDictBytes)),
              std::to_string(table->DictionaryBytes()));
    EXPECT_GE(table->PinnedMetadataBytes(), table->DictionaryBytes());
    EXPECT_EQ(sstable::Table::Open(plain)->DictionaryBytes(), 0u);

    // ~10% smaller, dictionary included.
    EXPECT_LT(fs::file_size(dict), fs::file_size(plain) * 95 / 100)
            << "plain " << fs::file_size(plain) << ", with dictionary " << fs::file_size(dict);
    ExpectAllEntries(dict, kEntries, Options(4096));
    ExpectAllEntries(plain, kEntries, Options(0));
}

TEST_F(DictionaryTableTest, PartitionedIndexAndFiltersStillFindEveryKey) {
    // The held-back blocks' index entries all land in one partition; the
    // partitions after it are cut as usual.
    constexpr int kEntries = 20000;
    const fs::path path = Build(1, kEntries, 4096, 512);
    auto table = sstable::Table::Open(path);
    EXPECT_GT(table->DictionaryBytes(), 0u);
    EXPECT_GT(std::stoi(table->Properties().at(std::string(sstable::kPropIndexPartitions))), 3);
    ExpectAllEntries(path, kEntries, Options(4096, 512));
}

TEST_F(DictionaryTableTest, TablesSmallerThanTheTrainingSampleAndFailedTrainingWork) {
    // Fewer blocks than the training sample: trained at Finish().
    const fs::path small = Build(1, 300, 16 * 1024);
    ExpectAllEntries(small, 300, Options(16 * 1024));

    // A single entry: nothing to train on, no dictionary, plain blocks.
    const fs::path one = Build(2, 1, 16 * 1024);
    EXPECT_EQ(sstable::Table::Open(one)->DictionaryBytes(), 0u);
    ExpectAllEntries(one, 1, Options(16 * 1024));
}

TEST_F(DictionaryTableTest, ADamagedDictionaryIsCorruptionNotGarbage) {
    const fs::path path = Build(1, 5000, 4096);
    auto table = sstable::Table::Open(path);
    ASSERT_GT(table->DictionaryBytes(), 0u);
    // Flip a byte inside the dictionary block: its checksum fails on open.
    // Find it by searching for the dictionary's magic number.
    std::string data;
    {
        std::ifstream in(path, std::ios::binary);
        data.assign(std::istreambuf_iterator<char>(in), {});
    }
    const std::string magic("\x37\xA4\x30\xEC", 4);  // ZSTD_MAGIC_DICTIONARY, little-endian
    const size_t at = data.rfind(magic);
    ASSERT_NE(at, std::string::npos);
    data[at + 10] = static_cast<char>(data[at + 10] ^ 0x5A);
    {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
    }
    EXPECT_THROW((void)sstable::Table::Open(path), sstable::CorruptionError);
}

// ---------------------------------------------------------------------------
// End to end
// ---------------------------------------------------------------------------

TEST(DictionaryDbTest, CompactionsAndReopensKeepEveryValue) {
    if (!Have(CompressionType::kZstd)) GTEST_SKIP() << "needs zstd";
    ScopedTempDir tmp;
    Options o;
    o.create_if_missing = true;
    o.write_buffer_size = 128 * 1024;
    o.compaction.max_bytes_for_level_base = 512 * 1024;
    o.compaction.target_file_size = 128 * 1024;
    o.compaction.level_compaction_dynamic_level_bytes = true;
    o.table_options.compression = CompressionType::kZstd;
    o.table_options.zstd_dict_bytes = 8 * 1024;
    o.table_options.sync = false;
    std::map<std::string, std::string> model;
    {
        auto db = DB::Open(o, tmp.path() / "db");
        std::mt19937 rng(9);
        for (int i = 0; i < 30000; ++i) {
            const int k = static_cast<int>(rng() % 12000);
            db->Put({}, Key(k), Record(i));
            model[Key(k)] = Record(i);
        }
        db->Flush();
        db->WaitForBackgroundWork();
        size_t with_dict = 0;
        for (const TableFileInfo& t : db->LiveTableInfos()) {
            with_dict += sstable::Table::Open(sstable::TableFileName(tmp.path() / "db", t.number))->DictionaryBytes() > 0;
        }
        EXPECT_GT(with_dict, 0u);
        db->VerifyChecksums();
    }
    auto db = DB::Open(o, tmp.path() / "db");
    db->CompactRange(std::nullopt, std::nullopt);
    auto it = db->NewIterator({});
    auto e = model.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++e) {
        ASSERT_NE(e, model.end());
        ASSERT_EQ(it->key(), e->first);
        ASSERT_EQ(it->value(), e->second);
    }
    EXPECT_EQ(e, model.end());
}
