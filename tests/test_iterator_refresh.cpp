// DBIterator::Refresh(): an iterator moves to the newest data in place.

#include <gtest/gtest.h>
#include "engine/db.hpp"
#include "support/temp_dir.hpp"

#include <map>
#include <string>

namespace fs = std::filesystem;

namespace {

Options SmallOptions() {
    Options o;
    o.write_buffer_size = 64 << 10;
    o.table_options.sync = false;
    o.use_background_thread = false;
    o.info_log = std::make_shared<NullLogger>();
    return o;
}

std::map<std::string, std::string> Scan(DBIterator& it) {
    std::map<std::string, std::string> out;
    for (it.SeekToFirst(); it.Valid(); it.Next()) out.emplace(it.key(), it.value());
    return out;
}

}  // namespace

TEST(IteratorRefreshTest, SeesNewWritesFlushesAndCompactions) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(), dir.path() / "db");
    db->Put({}, "a", "1");
    db->Put({}, "b", "1");
    ReadOptions ro;
    ro.upper_bound = "y";
    auto it = db->NewIterator(ro);
    ASSERT_TRUE(it->CanRefresh());
    const SequenceNumber first = it->sequence();

    db->Put({}, "c", "2");
    db->Delete({}, "a");
    db->DeleteRange({}, "b", "bb");
    db->Put({}, "z", "outside the bound");
    EXPECT_EQ(Scan(*it), (std::map<std::string, std::string>{{"a", "1"}, {"b", "1"}}));  // still the old view

    it->Refresh();
    EXPECT_FALSE(it->Valid());
    EXPECT_GT(it->sequence(), first);
    EXPECT_EQ(Scan(*it), (std::map<std::string, std::string>{{"c", "2"}}));  // the bounds stay

    // Across flushes and a compaction that replaces every table.
    db->Flush();
    for (int i = 0; i < 2000; ++i) db->Put({}, "k" + std::to_string(i), std::string(100, 'x'));
    db->Flush();
    it->Refresh();
    const auto before = Scan(*it).size();
    db->CompactRange(std::nullopt, std::nullopt);
    it->Refresh();
    EXPECT_EQ(Scan(*it).size(), before);
    it->Seek("k1999");
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "k1999");
    it->Prev();
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "k1998");
}

TEST(IteratorRefreshTest, SnapshotIteratorsAndClosedDatabasesRefuse) {
    ScopedTempDir dir;
    auto db = DB::Open(SmallOptions(), dir.path() / "db");
    db->Put({}, "a", "1");
    auto snap = db->GetSnapshot();
    ReadOptions at;
    at.snapshot = snap->sequence();
    auto pinned = db->NewIterator(at);
    EXPECT_FALSE(pinned->CanRefresh());
    EXPECT_THROW(pinned->Refresh(), std::logic_error);
    pinned.reset();
    snap.reset();

    auto it = db->NewIterator({});
    db.reset();
    EXPECT_THROW(it->Refresh(), std::logic_error);
    it->SeekToFirst();  // the old view still reads
    ASSERT_TRUE(it->Valid());
    EXPECT_EQ(it->key(), "a");
}
