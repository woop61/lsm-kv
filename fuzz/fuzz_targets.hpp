#pragma once

// Fuzz targets for every parser of on-disk data: WAL records, SSTables
// (footer, index, filter, data blocks, compression), single blocks,
// manifest files and version edits.
//
// A target takes arbitrary bytes and must either parse them or reject them
// with one of the engine's documented errors (a std::runtime_error such as
// CorruptionError, WalCorruptionError or ManifestCorruptionError, or a
// std::system_error). Anything else is a bug and is let through so the
// fuzzer reports it: a crash, a sanitizer report, std::bad_alloc or
// std::length_error (a length field trusted with an absurd value),
// std::out_of_range / std::logic_error (an unchecked bound), a hang.
//
// The same targets are driven by libFuzzer (fuzz/fuzz_main.cpp, clang only)
// and by a deterministic mutation test that runs everywhere
// (tests/test_fuzz_regression.cpp).

#include "engine/manifest.hpp"
#include "engine/memtable.hpp"
#include "engine/version_edit.hpp"
#include "engine/wal_reader.hpp"
#include "engine/wal_recovery.hpp"
#include "engine/wal_writer.hpp"
#include "engine/write_batch.hpp"
#include "table/block.hpp"
#include "table/block_cache.hpp"
#include "table/table.hpp"
#include "table/table_builder.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "engine/posix_io.hpp"

namespace kvfuzz {

namespace detail {

// One scratch directory per process, removed at exit.
class ScratchDir {
public:
    ScratchDir() {
        path_ = std::filesystem::temp_directory_path() / ("kvstore_fuzz_" + std::to_string(io::ProcessId()));
        std::filesystem::create_directories(path_);
    }
    ~ScratchDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    [[nodiscard]] const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

inline const std::filesystem::path& Scratch() {
    static ScratchDir dir;
    return dir.path();
}

inline std::filesystem::path WriteScratchFile(std::string_view name, std::string_view data) {
    const auto path = Scratch() / std::string(name);
    std::FILE* f = std::fopen(path.string().c_str(), "wb");
    if (f == nullptr) throw std::system_error(errno, std::generic_category(), "fuzz scratch file");
    if (!data.empty() && std::fwrite(data.data(), 1, data.size(), f) != data.size()) {
        std::fclose(f);
        throw std::system_error(errno, std::generic_category(), "fuzz scratch write");
    }
    std::fclose(f);
    return path;
}

inline std::string ReadFile(const std::filesystem::path& path) {
    std::string out;
    std::FILE* f = std::fopen(path.string().c_str(), "rb");
    if (f == nullptr) return out;
    char buf[4096];
    size_t n;
    while ((n = std::fread(buf, 1, sizeof(buf), f)) > 0) out.append(buf, n);
    std::fclose(f);
    return out;
}

// Runs `fn`, swallowing only the documented rejections.
template <typename Fn>
void Expect(Fn&& fn) {
    try {
        fn();
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::system_error&) {
    } catch (const std::runtime_error&) {
        // CorruptionError, WalCorruptionError, ManifestCorruptionError, ...
    }
    // std::logic_error (out_of_range, length_error, invalid_argument) and
    // anything else propagate: a bug.
}

}  // namespace detail

// --- WAL -------------------------------------------------------------------

inline void FuzzWal(const uint8_t* data, size_t size) {
    const auto path = detail::WriteScratchFile("fuzz.log", {reinterpret_cast<const char*>(data), size});
    detail::Expect([&] {
        WalReader reader(path);
        WalRecord record;
        uint64_t last_valid = 0;
        while (reader.ReadRecord(record) == WalReadStatus::kOk) {
            if (record.type != ValueType::kTypeValue && record.type != ValueType::kTypeDeletion) {
                throw std::logic_error("WAL reader returned an invalid type");
            }
            if (reader.ValidBytes() < last_valid || reader.ValidBytes() > size) {
                throw std::logic_error("WAL reader ValidBytes out of range");
            }
            last_valid = reader.ValidBytes();
        }
    });
    detail::Expect([&] {
        MemTable mem;
        WalRecoveryOptions o;
        o.mode = WalRecoveryMode::kPointInTime;
        o.truncate_invalid_tail = true;
        const auto r = RecoverMemTable(path, mem, o);
        if (std::filesystem::file_size(path) != r.valid_bytes) {
            throw std::logic_error("recovery did not truncate to the valid prefix");
        }
        // A second pass over the truncated log must read it cleanly.
        MemTable again;
        const auto r2 = RecoverMemTable(path, again, o);
        if (r2.stop_status != WalReadStatus::kEof || r2.records_applied != r.records_applied) {
            throw std::logic_error("truncated WAL does not replay cleanly");
        }
    });
}

// --- SSTable -----------------------------------------------------------------

inline void FuzzTable(const uint8_t* data, size_t size) {
    const auto path = detail::WriteScratchFile("fuzz.sst", {reinterpret_cast<const char*>(data), size});
    for (const bool verify : {true, false}) {
        detail::Expect([&] {
            sstable::Options o;
            o.verify_checksums = verify;
            o.block_cache = std::make_shared<sstable::BlockCache>(64 * 1024);
            auto table = sstable::Table::Open(path, o);
            size_t n = 0;
            std::string first_user_key;
            {
                auto it = table->NewIterator();
                for (it.SeekToFirst(); it.Valid() && n < 100000; it.Next(), ++n) {
                    if (n == 0 && it.key().size() >= sstable::kInternalKeyTrailerSize) {
                        first_user_key = std::string(sstable::ParseInternalKey(it.key()).user_key);
                    }
                }
            }
            {
                auto it = table->NewIterator();
                size_t back = 0;
                for (it.SeekToLast(); it.Valid() && back < 100000; it.Prev()) ++back;
            }
            (void)table->Get(first_user_key);
            (void)table->Get("missing-key");
            auto it = table->NewIterator();
            it.Seek(sstable::EncodeInternalKey("m", kMaxSequenceNumber, ValueType::kTypeValue));
        });
    }
}

// --- Block -------------------------------------------------------------------

inline void FuzzBlock(const uint8_t* data, size_t size) {
    detail::Expect([&] {
        sstable::Block block(std::string(reinterpret_cast<const char*>(data), size));
        size_t n = 0;
        {
            auto it = block.NewIterator();
            for (it.SeekToFirst(); it.Valid() && n < 100000; it.Next()) ++n;
        }
        {
            auto it = block.NewIterator();
            size_t back = 0;
            for (it.SeekToLast(); it.Valid() && back < 100000; it.Prev()) ++back;
        }
        auto it = block.NewIterator();
        it.Seek("k");
        it.Seek("");
        it.Seek(std::string(64, '\xff'));
    });
}

// --- Manifest ------------------------------------------------------------------

inline void FuzzManifest(const uint8_t* data, size_t size) {
    const std::string_view bytes(reinterpret_cast<const char*>(data), size);
    detail::Expect([&] { (void)VersionEdit::Decode(bytes); });
    const auto path = detail::WriteScratchFile("MANIFEST-000001", bytes);
    detail::Expect([&] {
        const auto result = manifest::ReadManifest(path);
        // Whatever was accepted must survive a snapshot round trip.
        const VersionEdit snapshot = result.state.Snapshot();
        const VersionEdit decoded = VersionEdit::Decode(snapshot.Encode());
        if (!(decoded == snapshot)) throw std::logic_error("manifest snapshot does not round-trip");
    });
}

// --- Registry --------------------------------------------------------------------

struct Target {
    const char* name;
    void (*fn)(const uint8_t*, size_t);
};

inline const std::vector<Target>& Targets() {
    static const std::vector<Target> targets = {
            {"wal", &FuzzWal},
            {"table", &FuzzTable},
            {"block", &FuzzBlock},
            {"manifest", &FuzzManifest},
    };
    return targets;
}

// Valid inputs for a target: the starting point for mutations, and the
// seed corpus for libFuzzer.
inline std::vector<std::string> Seeds(std::string_view target) {
    std::vector<std::string> out;
    const auto& dir = detail::Scratch();
    if (target == "wal") {
        const auto path = dir / "seed.log";
        std::filesystem::remove(path);
        {
            WalWriter w(path);
            w.AddRecord(1, ValueType::kTypeValue, "key1", "value1");
            w.AddRecord(2, ValueType::kTypeDeletion, "key1", "");
            WriteBatch b;
            b.Put("a", "1");
            b.Delete("b");
            b.Put("c", std::string(300, 'c'));
            w.AddBatch(3, b);
            w.AddRecord(6, ValueType::kTypeValue, "", "");
        }
        out.push_back(detail::ReadFile(path));
        out.push_back(out.back().substr(0, out.back().size() / 2));
    } else if (target == "table" || target == "block") {
        for (const auto compression : {sstable::CompressionType::kNone, sstable::Options::kDefaultCompression}) {
            const auto path = dir / "seed.sst";
            sstable::Options o;
            o.sync = false;
            o.block_size = 256;
            o.compression = compression;
            {
                sstable::TableBuilder builder(path, o);
                for (int i = 0; i < 60; ++i) {
                    char key[16];
                    std::snprintf(key, sizeof(key), "key%04d", i);
                    builder.Add(sstable::EncodeInternalKey(key, static_cast<SequenceNumber>(100 - i),
                                                           i % 7 == 0 ? ValueType::kTypeDeletion
                                                                      : ValueType::kTypeValue),
                                std::string(static_cast<size_t>(i % 13) * 5, 'v'));
                }
                builder.Finish();
            }
            if (target == "table") {
                out.push_back(detail::ReadFile(path));
            } else {
                sstable::BlockBuilder bb(4);
                for (int i = 0; i < 20; ++i) {
                    bb.Add("key" + std::to_string(100 + i), "value" + std::to_string(i));
                }
                out.emplace_back(bb.Finish());
                break;
            }
        }
    } else if (target == "manifest") {
        const auto path = dir / "seed.manifest";
        {
            manifest::Writer w(path);
            manifest::VersionState state;
            state.log_number = 7;
            state.next_file_number = 12;
            state.last_sequence = 1000;
            w.AddRecord(state.Snapshot());
            VersionEdit edit;
            TableFileInfo f;
            f.number = 9;
            f.level = 1;
            f.file_size = 4096;
            f.num_entries = 10;
            f.max_sequence = 900;
            f.smallest = InternalKey("a", 5, ValueType::kTypeValue);
            f.largest = InternalKey("m", 6, ValueType::kTypeDeletion);
            edit.AddFile(f);
            edit.log_number = 8;
            w.AddRecord(edit);
            VersionEdit del;
            del.DeleteFile(9);
            del.next_file_number = 13;
            w.AddRecord(del);
        }
        out.push_back(detail::ReadFile(path));
    }
    return out;
}

}  // namespace kvfuzz
