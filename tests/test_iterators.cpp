// Backward iteration and direction changes at every layer below the DB:
// block, table, skip list, memtable iterator, merging iterator and level
// iterator. Each is checked against a sorted vector of the same entries.

#include <gtest/gtest.h>
#include "engine/db_iterator.hpp"
#include "engine/memtable.hpp"
#include "engine/skiplist.hpp"
#include "support/temp_dir.hpp"
#include "table/block.hpp"
#include "table/flush.hpp"
#include "table/iterator.hpp"

#include <algorithm>
#include <atomic>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

using KV = std::pair<std::string, std::string>;  // encoded internal key, value

std::string IKey(const std::string& user_key, SequenceNumber seq, ValueType type = ValueType::kTypeValue) {
    return sstable::EncodeInternalKey(user_key, seq, type);
}

bool InternalLess(const KV& a, const KV& b) { return sstable::CompareInternalKeys(sstable::BytewiseComparator(), a.first, b.first) < 0; }

std::vector<KV> SortedEntries(std::vector<KV> v) {
    std::sort(v.begin(), v.end(), InternalLess);
    return v;
}

// Generic walker over anything with the iterator protocol.
template <typename It>
std::vector<KV> Forward(It& it) {
    std::vector<KV> out;
    for (it.SeekToFirst(); it.Valid(); it.Next()) out.emplace_back(std::string(it.key()), std::string(it.value()));
    return out;
}

template <typename It>
std::vector<KV> Backward(It& it) {
    std::vector<KV> out;
    for (it.SeekToLast(); it.Valid(); it.Prev()) out.emplace_back(std::string(it.key()), std::string(it.value()));
    std::reverse(out.begin(), out.end());
    return out;
}

// Random Seek/Next/Prev/SeekToFirst/SeekToLast against the model: after
// every step the iterator must sit on the same entry as the model cursor.
template <typename It>
void RandomWalk(It& it, const std::vector<KV>& model, unsigned seed, int steps = 2000) {
    std::mt19937 rng(seed);
    // pos == model.size() means invalid.
    size_t pos = model.size();
    auto check = [&](const char* op) {
        if (pos >= model.size()) {
            ASSERT_FALSE(it.Valid()) << op;
        } else {
            ASSERT_TRUE(it.Valid()) << op << " expected " << pos;
            ASSERT_EQ(it.key(), model[pos].first) << op;
            ASSERT_EQ(it.value(), model[pos].second) << op;
        }
    };
    for (int i = 0; i < steps; ++i) {
        switch (rng() % 6) {
            case 0:
                it.SeekToFirst();
                pos = 0;  // == size() (invalid) when empty
                check("SeekToFirst");
                break;
            case 1:
                it.SeekToLast();
                pos = model.empty() ? 0 : model.size() - 1;
                check("SeekToLast");
                break;
            case 2: {
                // Seek to an existing key, or between keys.
                std::string target;
                if (!model.empty() && rng() % 2 == 0) {
                    target = model[rng() % model.size()].first;
                } else {
                    target = IKey("k" + std::to_string(rng() % 1200), rng() % 50);
                }
                it.Seek(target);
                pos = static_cast<size_t>(std::lower_bound(model.begin(), model.end(), KV{target, ""}, InternalLess) -
                                          model.begin());
                check("Seek");
                break;
            }
            case 3:
            case 4:
                if (pos < model.size()) {
                    it.Next();
                    ++pos;
                    check("Next");
                }
                break;
            default:
                if (pos < model.size()) {
                    it.Prev();
                    pos = pos == 0 ? model.size() : pos - 1;
                    check("Prev");
                }
                break;
        }
    }
}

class IteratorTest : public ::testing::Test {
protected:
    const fs::path& dir() const { return tmp_.path(); }

    FileRef MakeTable(uint64_t number, const std::vector<KV>& sorted, int level = 0, size_t block_size = 256) {
        sstable::Options o;
        o.sync = false;
        o.block_size = block_size;
        o.block_restart_interval = 4;
        sstable::TableFileWriter w(dir(), number, o);
        for (const auto& [k, v] : sorted) w.Add(k, v);
        const auto meta = w.Finish();
        return std::make_shared<const FileMeta>(
                FileMeta{.info = TableFileInfo::FromMeta(meta, level), .pinned_table = sstable::Table::Open(meta.path, o)});
    }

    ScopedTempDir tmp_;
};

std::vector<KV> MakeKVs(int n, int key_stride = 1, const std::string& prefix = "k") {
    std::vector<KV> v;
    for (int i = 0; i < n; ++i) {
        v.emplace_back(IKey(prefix + std::to_string(1000 + i * key_stride), static_cast<SequenceNumber>(i + 1)),
                       "v" + std::to_string(i));
    }
    return SortedEntries(std::move(v));
}

}  // namespace

// ---------------------------------------------------------------------------
// Block
// ---------------------------------------------------------------------------

TEST(BlockReverseTest, BackwardMatchesForwardForEveryRestartInterval) {
    for (int interval : {1, 2, 3, 16}) {
        for (int n : {0, 1, 2, 5, 16, 17, 100}) {
            const auto entries = MakeKVs(n);
            sstable::BlockBuilder b(interval);
            for (const auto& [k, v] : entries) b.Add(k, v);
            sstable::Block block{std::string(b.Finish())};
            auto it = block.NewIterator();
            EXPECT_EQ(Forward(it), entries) << interval << "/" << n;
            EXPECT_EQ(Backward(it), entries) << interval << "/" << n;
        }
    }
}

TEST(BlockReverseTest, RandomWalk) {
    const auto entries = MakeKVs(300);
    for (int interval : {1, 4, 16}) {
        sstable::BlockBuilder b(interval);
        for (const auto& [k, v] : entries) b.Add(k, v);
        sstable::Block block{std::string(b.Finish())};
        auto it = block.NewIterator();
        RandomWalk(it, entries, static_cast<unsigned>(interval));
    }
}

// ---------------------------------------------------------------------------
// Table
// ---------------------------------------------------------------------------

TEST_F(IteratorTest, TableBackwardAcrossManyBlocks) {
    const auto entries = MakeKVs(500);
    auto t = MakeTable(1, entries, 0, 128);
    sstable::TableIterator it(t->table());
    EXPECT_EQ(Forward(it), entries);
    EXPECT_EQ(Backward(it), entries);
    RandomWalk(it, entries, 3);
}

TEST_F(IteratorTest, TableWithOneEntry) {
    const auto entries = MakeKVs(1);
    auto t = MakeTable(1, entries);
    sstable::TableIterator it(t->table());
    EXPECT_EQ(Backward(it), entries);
    it.SeekToFirst();
    it.Prev();
    EXPECT_FALSE(it.Valid());
}

// ---------------------------------------------------------------------------
// Skip list / memtable
// ---------------------------------------------------------------------------

TEST(SkipListReverseTest, FindLessThanAndFindLast) {
    SkipList<int, int> list;
    EXPECT_FALSE(list.FindLast().Valid());
    EXPECT_FALSE(list.FindLessThan(5).Valid());
    for (int i = 0; i < 100; i += 2) list.Put(i, i * 10);
    EXPECT_EQ(list.FindLast().key(), 98);
    EXPECT_FALSE(list.FindLessThan(0).Valid());
    EXPECT_EQ(list.FindLessThan(1).key(), 0);
    EXPECT_EQ(list.FindLessThan(50).key(), 48);
    EXPECT_EQ(list.FindLessThan(51).key(), 50);
    EXPECT_EQ(list.FindLessThan(1000).key(), 98);
}

TEST(SkipListConcurrencyTest, ReadersSeeConsistentListWhileOneWriterInserts) {
    SkipList<int, int> list;
    constexpr int kN = 20000;
    std::atomic<bool> done{false};
    std::atomic<int> errors{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&] {
            while (!done.load(std::memory_order_acquire)) {
                // A forward scan must be strictly increasing and every value
                // must match its key.
                int prev = -1;
                for (auto it = list.begin(); it != list.end(); ++it) {
                    if (it.key() <= prev || it.value() != it.key() * 3) errors.fetch_add(1);
                    prev = it.key();
                }
                auto last = list.FindLast();
                if (last.Valid() && last.value() != last.key() * 3) errors.fetch_add(1);
            }
        });
    }
    std::mt19937 rng(1);
    std::vector<int> keys(kN);
    for (int i = 0; i < kN; ++i) keys[static_cast<size_t>(i)] = i;
    std::shuffle(keys.begin(), keys.end(), rng);
    for (int k : keys) list.Put(k, k * 3);
    done.store(true, std::memory_order_release);
    for (auto& t : readers) t.join();
    EXPECT_EQ(errors.load(), 0);
    EXPECT_EQ(list.size(), static_cast<size_t>(kN));
}

TEST(MemTableIteratorTest, ForwardBackwardAndRandomWalk) {
    auto mem = std::make_shared<MemTable>();
    std::vector<KV> model;
    std::mt19937 rng(9);
    for (SequenceNumber seq = 1; seq <= 800; ++seq) {
        const std::string key = "k" + std::to_string(1000 + rng() % 300);
        if (rng() % 5 == 0) {
            mem->Delete(seq, key);
            model.emplace_back(IKey(key, seq, ValueType::kTypeDeletion), "");
        } else {
            mem->Put(seq, key, "v" + std::to_string(seq));
            model.emplace_back(IKey(key, seq), "v" + std::to_string(seq));
        }
    }
    model = SortedEntries(model);
    MemTableIterator it(mem);
    EXPECT_EQ(Forward(it), model);
    EXPECT_EQ(Backward(it), model);
    RandomWalk(it, model, 11);
}

TEST(MemTableIteratorTest, EmptyMemTable) {
    MemTableIterator it(std::make_shared<MemTable>());
    it.SeekToFirst();
    EXPECT_FALSE(it.Valid());
    it.SeekToLast();
    EXPECT_FALSE(it.Valid());
    it.Seek(IKey("a", 1));
    EXPECT_FALSE(it.Valid());
}

// ---------------------------------------------------------------------------
// MergingIterator and LevelIterator
// ---------------------------------------------------------------------------

TEST_F(IteratorTest, MergingIteratorSwitchesDirection) {
    // Interleaved keys across children, several versions per key.
    std::vector<KV> all;
    std::vector<std::vector<KV>> parts(4);
    std::mt19937 rng(2);
    for (SequenceNumber seq = 1; seq <= 1200; ++seq) {
        const KV kv{IKey("k" + std::to_string(1000 + rng() % 400), seq), "v" + std::to_string(seq)};
        parts[rng() % parts.size()].push_back(kv);
        all.push_back(kv);
    }
    all = SortedEntries(all);
    std::vector<std::unique_ptr<sstable::InternalIterator>> children;
    uint64_t number = 1;
    for (auto& p : parts) {
        auto t = MakeTable(number++, SortedEntries(p));
        children.push_back(std::make_unique<sstable::TableIterator>(t->table()));
    }
    // A memtable child too.
    auto mem = std::make_shared<MemTable>();
    for (SequenceNumber seq = 2000; seq < 2100; ++seq) {
        const std::string key = "k" + std::to_string(1000 + rng() % 400);
        mem->Put(seq, key, "m" + std::to_string(seq));
        all.emplace_back(IKey(key, seq), "m" + std::to_string(seq));
    }
    all = SortedEntries(all);
    children.push_back(std::make_unique<MemTableIterator>(mem));
    children.push_back(std::make_unique<MemTableIterator>(std::make_shared<MemTable>()));  // empty child

    sstable::MergingIterator it(std::move(children));
    EXPECT_EQ(Forward(it), all);
    EXPECT_EQ(Backward(it), all);
    RandomWalk(it, all, 5, 5000);
}

TEST_F(IteratorTest, LevelIteratorWalksAcrossTables) {
    // 6 disjoint tables, one with a single key.
    std::vector<FileRef> files;
    std::vector<KV> all;
    int next = 0;
    for (uint64_t f = 0; f < 6; ++f) {
        const int n = f == 3 ? 1 : 40;
        std::vector<KV> part;
        for (int i = 0; i < n; ++i, ++next) {
            // Two versions of every key, both in the same table.
            const std::string key = "k" + std::to_string(1000 + next);
            part.emplace_back(IKey(key, static_cast<SequenceNumber>(2 * next + 2)), "new");
            part.emplace_back(IKey(key, static_cast<SequenceNumber>(2 * next + 1)), "old");
        }
        part = SortedEntries(part);
        all.insert(all.end(), part.begin(), part.end());
        files.push_back(MakeTable(10 + f, part, 1));
    }
    LevelIterator it(files);
    EXPECT_EQ(Forward(it), all);
    EXPECT_EQ(Backward(it), all);
    RandomWalk(it, all, 8, 5000);

    // Seeking into the gap between two tables lands on the next table.
    it.Seek(IKey("k1039~", kMaxSequenceNumber));
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(sstable::ExtractUserKey(it.key()), "k1040");
    it.Seek(IKey("zzz", kMaxSequenceNumber));
    EXPECT_FALSE(it.Valid());
}
