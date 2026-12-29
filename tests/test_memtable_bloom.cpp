// Memtable Bloom filters (Options::memtable_bloom_size_ratio).

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "engine/memtable.hpp"
#include "engine/merge_operator.hpp"
#include "support/temp_dir.hpp"

#include <atomic>
#include <string>
#include <thread>

TEST(MemTableBloomTest, NoFalseNegativesAndFewFalsePositives) {
    MemTableBloom bloom(64 << 10);  // 512 Kbit for 32k keys: 16 bits per key
    for (int i = 0; i < 32768; ++i) bloom.Add("key" + std::to_string(i));
    for (int i = 0; i < 32768; ++i) ASSERT_TRUE(bloom.MayContain("key" + std::to_string(i))) << i;
    int false_positives = 0;
    for (int i = 0; i < 100000; ++i) false_positives += bloom.MayContain("other" + std::to_string(i));
    EXPECT_LT(false_positives, 1500);  // ~0.1% expected at 16 bits/key with 6 probes, blocked
    EXPECT_EQ(bloom.MemoryUsage(), 64u << 10);

    MemTableBloom tiny(1);  // rounds up to one block
    tiny.Add("a");
    EXPECT_TRUE(tiny.MayContain("a"));
}

TEST(MemTableBloomTest, MemTableSkipsKeysItDoesNotHold) {
    MemTable plain;
    MemTable filtered(4096);
    EXPECT_FALSE(plain.HasBloom());
    EXPECT_TRUE(filtered.HasBloom());
    EXPECT_EQ(filtered.ApproximateMemoryUsage(), plain.ApproximateMemoryUsage() + 4096);
    for (MemTable* m : {&plain, &filtered}) {
        m->Put(1, "a", "1");
        m->Add(2, ValueType::kTypeDeletion, "b", {});
        m->Add(3, ValueType::kTypeMerge, "c", "x");
        EXPECT_EQ(m->Get("a").value, "1");
        EXPECT_TRUE(m->Get("b").is_deleted);
        EXPECT_FALSE(m->Get("zz").found);
        int seen = 0;
        m->ForEachVersion("c", kMaxSequenceNumber, [&](ValueType, SequenceNumber, std::string_view) {
            ++seen;
            return false;
        });
        EXPECT_EQ(seen, 1);
    }
}

TEST(MemTableBloomTest, ConcurrentReadersSeePublishedKeys) {
    MemTable m(256 << 10);
    std::atomic<int> published{0};
    std::atomic<bool> missed{false};
    std::thread writer([&] {
        for (int i = 0; i < 50000; ++i) {
            m.Put(static_cast<SequenceNumber>(i + 1), "k" + std::to_string(i), "v");
            published.store(i + 1, std::memory_order_release);
        }
    });
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            uint64_t x = static_cast<uint64_t>(r) + 1;
            while (published.load(std::memory_order_acquire) < 50000) {
                const int n = published.load(std::memory_order_acquire);
                if (n == 0) continue;
                x = x * 6364136223846793005ULL + 1442695040888963407ULL;
                const int k = static_cast<int>((x >> 33) % static_cast<uint64_t>(n));
                if (!m.Get("k" + std::to_string(k)).found) missed = true;
            }
        });
    }
    writer.join();
    for (auto& t : readers) t.join();
    EXPECT_FALSE(missed.load());
}

TEST(MemTableBloomTest, DatabaseReadsAreUnchanged) {
    ScopedTempDir dir;
    Options o;
    o.write_buffer_size = 256 << 10;
    o.memtable_bloom_size_ratio = 0.02;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    o.merge_operator = std::make_shared<StringAppendOperator>(",");
    {
        auto db = DB::Open(o, dir.path() / "db");
        for (int i = 0; i < 5000; ++i) db->Put({}, "k" + std::to_string(i), std::string(40, 'v'));  // several flushes
        db->Merge({}, "m", "1");
        db->Merge({}, "m", "2");
        db->PutEntity({}, "e", {{"", "d"}, {"x", "y"}});
        db->Delete({}, "k7");
        EXPECT_EQ(db->Get({}, "k4999"), std::string(40, 'v'));
        EXPECT_EQ(db->Get({}, "k7"), std::nullopt);
        EXPECT_EQ(db->Get({}, "missing"), std::nullopt);
        EXPECT_EQ(db->Get({}, "m"), "1,2");
        EXPECT_EQ(db->GetMergeOperands({}, "m")->operands, (std::vector<std::string>{"1", "2"}));
        EXPECT_EQ(db->GetEntity({}, "e"), (WideColumns{{"", "d"}, {"x", "y"}}));
        const auto got = db->MultiGet({}, {"k0", "missing", "k3000"});
        EXPECT_EQ(got[0], std::string(40, 'v'));
        EXPECT_EQ(got[1], std::nullopt);
        EXPECT_EQ(got[2], std::string(40, 'v'));
    }
    auto db = DB::Open(o, dir.path() / "db");  // the WAL replays into a filtered memtable
    EXPECT_EQ(db->Get({}, "m"), "1,2");
    EXPECT_EQ(db->Get({}, "k7"), std::nullopt);
    EXPECT_EQ(db->Get({}, "k4999"), std::string(40, 'v'));
}
