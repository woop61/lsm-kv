// SSTable format v2 (metaindex, properties) and prefix bloom filters: the
// table-level filter checks, reading format v1 tables, and DB prefix seeks
// (ReadOptions::prefix_same_as_start) checked against a std::map model.

#include <gtest/gtest.h>
#include "engine/crc32.hpp"
#include "engine/db.hpp"
#include "support/temp_dir.hpp"
#include "table/block.hpp"
#include "table/meta_block.hpp"
#include "table/prefix_extractor.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

using sstable::BlockBuilder;
using sstable::BlockHandle;
using sstable::CappedPrefixExtractor;
using sstable::CorruptionError;
using sstable::DecodeMetaBlock;
using sstable::EncodeInternalKey;
using sstable::EncodeMetaBlock;
using sstable::FixedPrefixExtractor;
using sstable::Footer;
using sstable::MetaMap;
using sstable::NewFixedPrefixExtractor;
using sstable::PrefixExtractor;
using sstable::PrefixSuccessor;
using sstable::Table;
using sstable::TableBuilder;
using sstable::kFormatVersionLegacy;
using sstable::kPropNumEntries;
using sstable::kPropNumRangeDeletions;
using sstable::kPropPrefixExtractor;
using sstable::kPropWholeKeyFiltering;
using TableOptions = sstable::Options;

namespace {

// "u<3-digit user>:<4-digit item>": prefix = the first 4 bytes ("u042").
std::string Key(int user, int item) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "u%03d:%04d", user, item);
    return buf;
}

std::string Prefix(int user) { return Key(user, 0).substr(0, 4); }

void WriteTable(const std::filesystem::path& path, const TableOptions& options, const std::vector<int>& users,
                int items_per_user = 5) {
    TableBuilder builder(path, options);
    SequenceNumber seq = 1;
    for (int u : users) {
        for (int i = 0; i < items_per_user; ++i) {
            builder.Add(EncodeInternalKey(Key(u, i), seq++, ValueType::kTypeValue), "v");
        }
    }
    builder.Finish();
}

class PrefixTableTest : public ::testing::Test {
protected:
    ScopedTempDir dir_;
    std::filesystem::path path_ = dir_.path() / "000001.sst";
};

}  // namespace

TEST(PrefixExtractorTest, FixedAndCapped) {
    FixedPrefixExtractor fixed(3);
    EXPECT_TRUE(fixed.InDomain("abc"));
    EXPECT_FALSE(fixed.InDomain("ab"));
    EXPECT_EQ(fixed.Transform("abcdef"), "abc");
    EXPECT_EQ(fixed.Name(), "kv.fixed:3");

    CappedPrefixExtractor capped(3);
    EXPECT_TRUE(capped.InDomain(""));
    EXPECT_EQ(capped.Transform("ab"), "ab");
    EXPECT_EQ(capped.Transform("abcdef"), "abc");
    EXPECT_NE(capped.Name(), fixed.Name());
}

TEST(PrefixExtractorTest, PrefixSuccessor) {
    EXPECT_EQ(PrefixSuccessor("abc"), "abd");
    EXPECT_EQ(PrefixSuccessor(std::string("ab\xff", 3)), "ac");
    EXPECT_EQ(PrefixSuccessor(std::string("\xff\xff", 2)), std::nullopt);
    EXPECT_EQ(PrefixSuccessor(""), std::nullopt);
}

TEST(MetaBlockTest, RoundTripAndRejectsGarbage) {
    MetaMap m{{"a", "1"}, {"b", std::string("\0x", 2)}};
    EXPECT_EQ(DecodeMetaBlock(EncodeMetaBlock(m)), m);
    EXPECT_EQ(DecodeMetaBlock(EncodeMetaBlock({})), MetaMap{});
    std::string bad = EncodeMetaBlock(m);
    bad.push_back('x');
    EXPECT_THROW(DecodeMetaBlock(bad), CorruptionError);
    EXPECT_THROW(DecodeMetaBlock(bad.substr(0, 3)), CorruptionError);
}

TEST_F(PrefixTableTest, PropertiesAreRecorded) {
    TableOptions o;
    o.prefix_extractor = NewFixedPrefixExtractor(4);
    WriteTable(path_, o, {1, 2, 3});
    auto table = Table::Open(path_, o);
    const MetaMap& props = table->Properties();
    EXPECT_EQ(props.at(std::string(kPropPrefixExtractor)), "kv.fixed:4");
    EXPECT_EQ(props.at(std::string(kPropWholeKeyFiltering)), "1");
    EXPECT_EQ(props.at(std::string(kPropNumEntries)), "15");
    EXPECT_EQ(props.count(std::string(kPropNumRangeDeletions)), 0u);
}

TEST_F(PrefixTableTest, PrefixFilterSkipsAbsentPrefixes) {
    TableOptions o;
    o.prefix_extractor = NewFixedPrefixExtractor(4);
    std::vector<int> users;
    for (int u = 0; u < 1000; u += 2) users.push_back(u);  // even users only
    WriteTable(path_, o, users, 2);
    auto table = Table::Open(path_, o);

    for (int u = 0; u < 1000; u += 2) EXPECT_TRUE(table->PrefixMayMatch(Prefix(u))) << u;
    int false_positives = 0;
    for (int u = 1; u < 1000; u += 2) false_positives += table->PrefixMayMatch(Prefix(u)) ? 1 : 0;
    EXPECT_LT(false_positives, 50);  // 10 bits per key: ~1% expected
}

TEST_F(PrefixTableTest, WithoutWholeKeysPointLookupsUseThePrefix) {
    TableOptions o;
    o.prefix_extractor = NewFixedPrefixExtractor(4);
    o.whole_key_filtering = false;
    std::vector<int> users;
    for (int u = 1; u <= 50; ++u) users.push_back(u);
    WriteTable(path_, o, users);
    auto table = Table::Open(path_, o);
    EXPECT_EQ(table->Properties().at(std::string(kPropWholeKeyFiltering)), "0");
    for (int u = 1; u <= 50; ++u) {
        EXPECT_TRUE(table->Get(Key(u, 1)).found);
        EXPECT_TRUE(table->KeyMayMatch(Key(u, 99)));  // the prefix is there
    }
    EXPECT_FALSE(table->Get(Key(2, 99)).found);
    // A key of an absent prefix is (almost always) rejected by the filter.
    int passed = 0;
    for (int u = 100; u < 600; ++u) passed += table->KeyMayMatch(Key(u, 1)) ? 1 : 0;
    EXPECT_LT(passed, 25);
}

TEST_F(PrefixTableTest, TableWrittenWithAnotherExtractorIsNeverSkipped) {
    TableOptions writer;
    writer.prefix_extractor = NewFixedPrefixExtractor(4);
    WriteTable(path_, writer, {1});

    TableOptions other = writer;
    other.prefix_extractor = NewFixedPrefixExtractor(2);
    auto table = Table::Open(path_, other);
    EXPECT_TRUE(table->PrefixMayMatch("zz"));

    TableOptions none;
    auto plain = Table::Open(path_, none);
    EXPECT_TRUE(plain->PrefixMayMatch("zzzz"));
}

TEST_F(PrefixTableTest, TableWithoutPrefixesIsNeverSkippedByPrefix) {
    WriteTable(path_, TableOptions{}, {1});
    TableOptions reader;
    reader.prefix_extractor = NewFixedPrefixExtractor(4);
    auto table = Table::Open(path_, reader);
    EXPECT_TRUE(table->PrefixMayMatch(Prefix(500)));
    EXPECT_TRUE(table->Get(Key(1, 2)).found);
}

// A table in the original layout: [data][filter][index][footer v1].
TEST_F(PrefixTableTest, ReadsFormatVersion1Tables) {
    std::string file;
    auto write_block = [&](std::string_view contents) {
        BlockHandle h{file.size(), contents.size()};
        file.append(contents);
        const char type = 0;
        file.push_back(type);
        uint32_t crc = crc32::Checksum(contents.data(), contents.size());
        crc = crc32::Extend(crc, &type, 1);
        coding::PutFixed32(file, crc);
        return h;
    };
    BlockBuilder data(16);
    std::vector<std::string> keys;
    std::string last;
    for (int i = 0; i < 20; ++i) {
        last = EncodeInternalKey(Key(7, i), static_cast<SequenceNumber>(i + 1), ValueType::kTypeValue);
        data.Add(last, "old" + std::to_string(i));
        keys.push_back(Key(7, i));
    }
    const BlockHandle data_handle = write_block(data.Finish());
    std::string filter;
    bloom::BloomFilterPolicy(10).CreateFilter(keys, filter);
    Footer footer;
    footer.version = kFormatVersionLegacy;
    footer.meta_handle = write_block(filter);
    BlockBuilder index(1);
    std::string handle_encoding;
    data_handle.EncodeTo(handle_encoding);
    index.Add(last, handle_encoding);
    footer.index_handle = write_block(index.Finish());
    footer.EncodeTo(file);
    {
        std::ofstream out(path_, std::ios::binary);
        out.write(file.data(), static_cast<std::streamsize>(file.size()));
    }

    TableOptions o;
    o.prefix_extractor = NewFixedPrefixExtractor(4);
    auto table = Table::Open(path_, o);
    EXPECT_TRUE(table->Properties().empty());
    EXPECT_EQ(table->Get(Key(7, 3)).value, "old3");
    EXPECT_FALSE(table->Get(Key(7, 99)).found);
    EXPECT_TRUE(table->PrefixMayMatch(Prefix(8)));  // v1 filters hold no prefixes
    EXPECT_EQ(table->RangeTombstones(), nullptr);
    EXPECT_EQ(table->VerifyChecksums(), 20u);
}

// ---------------------------------------------------------------------------
// DB prefix seeks
// ---------------------------------------------------------------------------

namespace {

using Model = std::map<std::string, std::string>;
using Rows = std::vector<std::pair<std::string, std::string>>;

Options DbOptions() {
    Options o;
    o.use_background_thread = false;
    o.write_buffer_size = 8 * 1024;
    o.table_options.block_size = 512;
    o.table_options.sync = false;
    o.table_options.bloom_bits_per_key = 20;
    o.compaction.max_bytes_for_level_base = 32 * 1024;
    o.compaction.level_size_multiplier = 4;
    o.compaction.target_file_size = 8 * 1024;
    o.prefix_extractor = NewFixedPrefixExtractor(4);
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

Rows ScanPrefix(DBIterator& it, const std::string& seek_to) {
    Rows out;
    for (it.Seek(seek_to); it.Valid(); it.Next()) out.emplace_back(std::string(it.key()), std::string(it.value()));
    return out;
}

Rows ModelPrefix(const Model& m, const std::string& prefix, const std::string& from) {
    Rows out;
    for (auto it = m.lower_bound(from); it != m.end() && it->first.starts_with(prefix); ++it) out.push_back(*it);
    return out;
}

class PrefixSeekTest : public ::testing::Test {
protected:
    void Open(Options o = DbOptions()) {
        db_.reset();
        db_ = DB::Open(o, dir_.path());
    }

    // Users 0..59 (even ones only), several flushes and compactions so data
    // sits in the memtable, L0 and deeper levels.
    void Fill() {
        std::mt19937 rng(7);
        for (int round = 0; round < 4; ++round) {
            for (int u = 0; u < 60; u += 2) {
                for (int i = 0; i < 12; ++i) {
                    if (rng() % 3 == 0) continue;
                    const std::string k = Key(u, i);
                    const std::string v = "r" + std::to_string(round) + "-" + k + std::string(40, 'x');
                    if (rng() % 7 == 0) {
                        db_->Delete({}, k);
                        model_.erase(k);
                    } else {
                        db_->Put({}, k, v);
                        model_[k] = v;
                    }
                }
            }
            if (round == 1) db_->CompactRange(std::nullopt, std::nullopt);
            if (round == 2) db_->Flush();
        }
    }

    ScopedTempDir dir_;
    std::unique_ptr<DB> db_;
    Model model_;
};

}  // namespace

TEST_F(PrefixSeekTest, SeekStaysInsideThePrefix) {
    Open();
    Fill();
    ASSERT_GT(db_->NumTableFiles(), 1u);
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    for (int u = 0; u < 62; ++u) {
        EXPECT_EQ(ScanPrefix(*it, Prefix(u)), ModelPrefix(model_, Prefix(u), Prefix(u))) << u;
        EXPECT_EQ(ScanPrefix(*it, Key(u, 5)), ModelPrefix(model_, Prefix(u), Key(u, 5))) << u;
    }
}

TEST_F(PrefixSeekTest, BackwardMovesStayInsideThePrefix) {
    Open();
    Fill();
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    for (int u = 0; u < 60; u += 2) {
        const std::string prefix = Prefix(u);
        // SeekForPrev to the end of the prefix, then walk back to its start.
        Rows backward;
        for (it->SeekForPrev(Key(u, 9999)); it->Valid(); it->Prev()) {
            backward.emplace_back(std::string(it->key()), std::string(it->value()));
        }
        std::reverse(backward.begin(), backward.end());
        EXPECT_EQ(backward, ModelPrefix(model_, prefix, prefix)) << u;

        // Seek into the middle, step back once, then forward again.
        it->Seek(Key(u, 6));
        if (!it->Valid()) continue;
        const std::string at(it->key());
        it->Prev();
        auto before = std::make_reverse_iterator(model_.lower_bound(at));
        if (before != model_.rend() && before->first.starts_with(prefix)) {
            ASSERT_TRUE(it->Valid());
            EXPECT_EQ(it->key(), before->first);
            it->Next();
            ASSERT_TRUE(it->Valid());
            EXPECT_EQ(it->key(), at);
        } else {
            EXPECT_FALSE(it->Valid());
        }
    }
}

TEST_F(PrefixSeekTest, SeekToFirstAndLastAreTotalOrder) {
    Open();
    Fill();
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    it->Seek(Prefix(10));  // enter prefix mode first
    Rows all;
    for (it->SeekToFirst(); it->Valid(); it->Next()) all.emplace_back(std::string(it->key()), std::string(it->value()));
    EXPECT_EQ(all, Rows(model_.begin(), model_.end()));
    EXPECT_FALSE(it->prefix().has_value());
    it->SeekToLast();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), model_.rbegin()->first);
}

TEST_F(PrefixSeekTest, KeysOutsideTheDomainSeekInTotalOrder) {
    Open();
    db_->Put({}, "ab", "short");  // shorter than the 4-byte prefix
    db_->Put({}, "abcd1", "x");
    db_->Put({}, "abce1", "y");
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    Rows rows = ScanPrefix(*it, "ab");
    EXPECT_EQ(rows.size(), 3u);
    rows = ScanPrefix(*it, "abcd");
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows[0].first, "abcd1");
}

TEST_F(PrefixSeekTest, UserBoundsStillApply) {
    Open();
    Fill();
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    ro.upper_bound = Key(20, 6);
    ro.lower_bound = Key(20, 2);
    auto it = db_->NewIterator(ro);
    Rows expected;
    for (const auto& [k, v] : model_) {
        if (k >= *ro.lower_bound && k < *ro.upper_bound) expected.emplace_back(k, v);
    }
    EXPECT_EQ(ScanPrefix(*it, Prefix(20)), expected);
    EXPECT_TRUE(ScanPrefix(*it, Prefix(22)).empty());  // prefix entirely above the upper bound
}

TEST_F(PrefixSeekTest, AbsentPrefixReadsNoDataBlocks) {
    Options o = DbOptions();
    o.disable_auto_compactions = true;
    Open(o);
    // Many L0 tables, each with a few users, none with odd users.
    for (int t = 0; t < 8; ++t) {
        for (int u = 0; u < 400; u += 2) db_->Put({}, Key(u, t), std::string(20, 'v'));
        db_->Flush();
    }
    ASSERT_GE(db_->NumFilesAtLevel(0), 8u);

    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    const auto before = db_->GetBlockCacheStats();
    int found = 0;
    for (int u = 1; u < 400; u += 2) {
        it->Seek(Prefix(u));
        found += it->Valid() ? 1 : 0;
    }
    const auto after = db_->GetBlockCacheStats();
    EXPECT_EQ(found, 0);
    // 200 seeks x every L0 table: with the prefix filter nearly every table
    // is skipped without touching a data block. Small filters over similar
    // short keys give LevelDB's bloom hash a false positive rate of about
    // 0.3-1% here (table sizes vary with skiplist node heights); allow 4%.
    const uint64_t checks = 200 * db_->NumFilesAtLevel(0);
    EXPECT_LT((after.hits + after.misses) - (before.hits + before.misses), checks / 25);

    // Without prefix mode every seek reads blocks.
    auto total = db_->NewIterator({});
    const auto b2 = db_->GetBlockCacheStats();
    for (int u = 1; u < 400; u += 2) total->Seek(Prefix(u));
    const auto a2 = db_->GetBlockCacheStats();
    EXPECT_GT((a2.hits + a2.misses) - (b2.hits + b2.misses), 200u);
}

TEST_F(PrefixSeekTest, ChangingTheExtractorKeepsOldTablesReadable) {
    Open();
    Fill();
    db_->Flush();
    Options o = DbOptions();
    o.prefix_extractor = std::make_shared<FixedPrefixExtractor>(5);  // "u010:" style prefixes now
    Open(o);
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    for (int u = 0; u < 60; u += 2) {
        const std::string prefix = Key(u, 0).substr(0, 5);
        EXPECT_EQ(ScanPrefix(*it, prefix), ModelPrefix(model_, prefix, prefix)) << u;
    }
    // Point lookups work with any extractor.
    for (const auto& [k, v] : model_) ASSERT_EQ(db_->Get({}, k), v);
}

TEST_F(PrefixSeekTest, PointLookupsWithoutWholeKeyFiltering) {
    Options o = DbOptions();
    o.table_options.whole_key_filtering = false;
    Open(o);
    Fill();
    db_->Flush();
    for (int u = 0; u < 62; ++u) {
        for (int i = 0; i < 12; ++i) {
            const std::string k = Key(u, i);
            auto it = model_.find(k);
            EXPECT_EQ(db_->Get({}, k), it == model_.end() ? std::nullopt : std::optional<std::string>(it->second));
        }
    }
}

namespace {
// Breaks the contract: returns bytes that are not a prefix of the key.
class BadExtractor final : public PrefixExtractor {
public:
    std::string Name() const override { return "bad"; }
    bool InDomain(std::string_view) const override { return true; }
    std::string_view Transform(std::string_view) const override { return "zzz"; }
};
}  // namespace

TEST_F(PrefixSeekTest, TransformMustReturnLeadingBytes) {
    Options o = DbOptions();
    o.prefix_extractor = std::make_shared<BadExtractor>();
    Open(o);
    db_->Put({}, "abc", "v");
    ReadOptions ro;
    ro.prefix_same_as_start = true;
    auto it = db_->NewIterator(ro);
    EXPECT_THROW(it->Seek("abc"), std::logic_error);
}
