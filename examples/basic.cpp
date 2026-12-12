// A tour of the public API: open, write (single keys and atomic batches),
// read, scan a range, take a snapshot, inspect stats.
//
//   ./build/example_basic [db-dir]
#include "engine/db.hpp"

#include <cstdio>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>

int main(int argc, char** argv) {
    const std::filesystem::path dir =
            argc > 1 ? std::filesystem::path(argv[1]) : std::filesystem::temp_directory_path() / "kvstore_example";

    Options options;
    options.create_if_missing = true;
    options.write_buffer_size = 4 << 20;  // 4 MiB memtable
    std::unique_ptr<DB> db = DB::Open(options, dir);

    // Single writes. sync=true makes a write survive power loss, not just a
    // process crash.
    db->Put(WriteOptions{}, "user:1", "alice");
    db->Put(WriteOptions{.sync = true}, "user:2", "bob");

    // Several updates applied atomically.
    WriteBatch batch;
    batch.Put("user:3", "carol");
    batch.Delete("user:1");
    batch.Put("count", "2");
    db->Write(WriteOptions{}, batch);

    // Point reads.
    if (auto v = db->Get(ReadOptions{}, "user:2")) std::cout << "user:2 = " << *v << "\n";
    if (!db->Get(ReadOptions{}, "user:1")) std::cout << "user:1 was deleted\n";

    // A snapshot keeps seeing the database as it was.
    auto snapshot = db->GetSnapshot();
    db->Put(WriteOptions{}, "user:2", "bobby");
    ReadOptions at_snapshot;
    at_snapshot.snapshot = snapshot->sequence();
    std::cout << "user:2 at snapshot = " << *db->Get(at_snapshot, "user:2")
              << ", now = " << *db->Get(ReadOptions{}, "user:2") << "\n";

    // Range scan over [user:, user;) in key order.
    ReadOptions range;
    range.lower_bound = "user:";
    range.upper_bound = "user;";
    auto it = db->NewIterator(range);
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        std::cout << "  " << it->key() << " -> " << it->value() << "\n";
    }

    // Everything the engine reports about itself.
    std::cout << *db->GetProperty("kv.stats");
    return 0;
}
