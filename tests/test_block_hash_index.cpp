// Data block hash index (sstable::Options::data_block_hash_index).

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "table/block.hpp"
#include "support/temp_dir.hpp"

#include <map>
#include <random>

using sstable::Block;
using sstable::BlockBuilder;
using sstable::CorruptionError;
using sstable::EncodeInternalKey;
using sstable::ExtractUserKey;

namespace {

std::string IKey(const std::string& user_key, SequenceNumber seq, ValueType type = ValueType::kTypeValue) {
    return EncodeInternalKey(user_key, seq, type);
}

std::string Uk(int i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

}  // namespace

TEST(BlockHashIndexTest, FindsEveryKeyAndRejectsMostMissing) {
    BlockBuilder plain(16), hashed(16, 0.75);
    // Even keys; key 10*k has three versions (spanning restart runs).
    std::vector<std::pair<std::string, std::string>> entries;
    for (int i = 0; i < 400; i += 2) {
        if (i % 10 == 0) {
            for (SequenceNumber s : {30, 20, 10}) entries.emplace_back(IKey(Uk(i), s), Uk(i) + "@" + std::to_string(s));
        } else {
            entries.emplace_back(IKey(Uk(i), 5), Uk(i));
        }
    }
    for (const auto& [k, v] : entries) {
        plain.Add(k, v);
        hashed.Add(k, v);
    }
    const size_t estimate = hashed.CurrentSizeEstimate();
    Block a(std::string(plain.Finish()));
    Block b(std::string(hashed.Finish()));
    EXPECT_EQ(b.size(), estimate);
    EXPECT_FALSE(a.HasHashIndex());
    EXPECT_TRUE(b.HasHashIndex());

    for (int i = 0; i < 400; ++i) {
        for (SequenceNumber snap : {kMaxSequenceNumber, SequenceNumber{25}, SequenceNumber{15}, SequenceNumber{1}}) {
            const std::string target = EncodeInternalKey(Uk(i), snap, kValueTypeForSeek);
            auto ia = a.NewIterator();
            ia.Seek(target);
            auto ib = b.NewIterator();
            const bool maybe = ib.SeekForGet(target);
            // Same answer for the user key: either both on an entry of it with the same contents...
            const bool a_has = ia.Valid() && ExtractUserKey(ia.key()) == Uk(i);
            const bool b_has = maybe && ib.Valid() && ExtractUserKey(ib.key()) == Uk(i);
            ASSERT_EQ(a_has, b_has) << i << " at " << snap;
            if (a_has) {
                ASSERT_EQ(ia.key(), ib.key());
                ASSERT_EQ(ia.value(), ib.value());
                ia.Next();
                ib.Next();
                ASSERT_EQ(ia.Valid(), ib.Valid());
                if (ia.Valid()) ASSERT_EQ(ia.key(), ib.key());
            }
        }
    }
    int rejected = 0;
    for (int i = 1; i < 400; i += 2) {
        auto ib = b.NewIterator();
        rejected += !ib.SeekForGet(EncodeInternalKey(Uk(i), kMaxSequenceNumber, kValueTypeForSeek));
    }
    EXPECT_GT(rejected, 100);  // of 200 missing keys, most answered by the hash alone
}

TEST(BlockHashIndexTest, TooManyRestartRunsGoWithout) {
    BlockBuilder b(1, 0.75);  // a run per entry
    for (int i = 0; i < 300; ++i) b.Add(IKey(Uk(i), 1), "v");
    Block block(std::string(b.Finish()));
    EXPECT_FALSE(block.HasHashIndex());
    auto it = block.NewIterator();
    EXPECT_TRUE(it.SeekForGet(IKey(Uk(299), 1)));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(ExtractUserKey(it.key()), Uk(299));
}

TEST(BlockHashIndexTest, CorruptTrailersAreRejected) {
    BlockBuilder b(16, 0.75);
    b.Add(IKey("a", 1), "v");
    std::string contents(b.Finish());
    std::string bad = contents;
    bad[bad.size() - 6] = '\xff';  // num_buckets larger than the block
    bad[bad.size() - 5] = '\xff';
    EXPECT_THROW(Block{std::move(bad)}, CorruptionError);
}

TEST(BlockHashIndexTest, DatabaseReadsAreUnchanged) {
    ScopedTempDir dir;
    Options o;
    o.write_buffer_size = 64 << 10;
    o.table_options.sync = false;
    o.table_options.data_block_hash_index = true;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    auto db = DB::Open(o, dir.path() / "db");
    std::mt19937_64 rng(7);
    std::map<std::string, std::string> model;
    auto snap_holder = db->GetSnapshot();
    for (int i = 0; i < 6000; ++i) {
        const std::string k = Uk(static_cast<int>(rng() % 3000) * 2);
        if (rng() % 8 == 0) {
            db->Delete({}, k);
            model.erase(k);
        } else {
            const std::string v = std::to_string(i);
            db->Put({}, k, v);
            model[k] = v;
        }
    }
    db->Flush();
    db->CompactRange(std::nullopt, std::nullopt);
    for (int i = 0; i < 6000; ++i) {
        const std::string k = Uk(i);
        auto it = model.find(k);
        ASSERT_EQ(db->Get({}, k), it == model.end() ? std::nullopt : std::optional<std::string>(it->second)) << k;
    }
    // Snapshot reads see nothing written after it, through older versions.
    ReadOptions at;
    at.snapshot = snap_holder->sequence();
    EXPECT_EQ(db->Get(at, Uk(0)), std::nullopt);
}
