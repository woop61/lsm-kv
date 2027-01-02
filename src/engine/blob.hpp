#pragma once

// Key-value separation ("blob files").
//
// With BlobOptions::enable, a flush or compaction that writes a value of at
// least min_blob_size bytes puts the value into a blob file and only a small
// BlobIndex (file number, offset, size) into the table, under the internal
// type kTypeBlobIndex. Compactions then move 10-20 byte indexes instead of
// the values, so large values are written about once instead of once per
// level. Reads follow the index: one more positioned read per large value.
//
// Blob file "NNNNNN.blob":
//
//   header   "LSMKVBLB"
//   record*  crc32c(fixed32, over the rest of the record)
//            compression type (1 byte)
//            varint key length, varint stored value length, key, stored value
//   footer   record count (fixed64), "LSMKVBLB"
//
// The key is stored next to the value so a read can check that an index
// leads to the record of its own key, and so a blob file can be scanned on
// its own (DB::VerifyChecksums).
//
// Lifetime. The manifest lists, for every table, the blob files it
// references (TableFileInfo::blob_files). Every in-memory table (FileMeta)
// holds a BlobFile for each, so a blob file lives exactly as long as some
// Version (current or still read by an iterator) contains a table that
// references it. When the last one goes, ~BlobFile unlinks it (only in a
// writable DB that is open: closing the DB or a read-only instance never
// deletes anything). Files no live table references are removed on Open.
//
// Garbage collection. A blob file only goes away once no table references
// it, and a table references it until compaction rewrites that table. So a
// compaction relocates the values it meets in the oldest blob files
// (BlobOptions::gc_age_cutoff of them, by file number) into its own new blob
// file; a full CompactRange relocates every value of those files.

#include "engine/coding.hpp"
#include "engine/crc32.hpp"
#include "engine/internal_key.hpp"
#include "engine/sst_file_manager.hpp"
#include "table/compression.hpp"
#include "table/file.hpp"
#include "table/format.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

// Per column family. All fields may change while the DB is open
// (SetColumnFamilyOptions); changes apply to tables written from then on.
struct BlobOptions {
    // Separate large values into blob files.
    bool enable = false;
    // Values at least this big go to blob files; smaller ones stay inline.
    size_t min_blob_size = 4096;
    // A blob file is closed and a new one started past this size.
    uint64_t blob_file_size = 256ull << 20;
    // Codec for each value in a blob file (kNone: stored as is).
    sstable::CompressionType compression = sstable::CompressionType::kNone;
    // Compactions relocate values out of the oldest blob files: this
    // fraction of the live blob files, oldest first (0 turns relocation
    // off; old blob files then shrink only when values die).
    double gc_age_cutoff = 0.25;
    // A blob file whose garbage (bytes of values no live table points to)
    // reaches this fraction of its size has its tables compacted ahead of
    // need, relocating the live values, so the file is deleted even when it
    // is not among the oldest. 1 turns it off. Leveled and universal styles;
    // only counts tables written by builds that record blob bytes.
    double gc_force_threshold = 1.0;
};

namespace blob {

inline constexpr std::string_view kMagic = "LSMKVBLB";
inline constexpr size_t kFooterSize = 8 + 8;

// "<dir>/000042.blob"
inline std::filesystem::path BlobFileName(const std::filesystem::path& dir, uint64_t number) {
    char name[32];
    std::snprintf(name, sizeof(name), "%06llu.blob", static_cast<unsigned long long>(number));
    return dir / name;
}

// Where a separated value lives: the whole record at [offset, offset+size).
struct BlobIndex {
    uint64_t file_number = 0;
    uint64_t offset = 0;
    uint64_t size = 0;

    [[nodiscard]] std::string Encode() const {
        std::string out;
        coding::PutVarint64(out, file_number);
        coding::PutVarint64(out, offset);
        coding::PutVarint64(out, size);
        return out;
    }

    // Throws sstable::CorruptionError on malformed input.
    static BlobIndex Decode(std::string_view in) {
        BlobIndex b;
        auto f = coding::GetVarint64(in);
        auto o = coding::GetVarint64(in);
        auto s = coding::GetVarint64(in);
        if (!f || !o || !s || !in.empty() || *s == 0) throw sstable::CorruptionError("malformed blob index");
        b.file_number = *f;
        b.offset = *o;
        b.size = *s;
        return b;
    }

    bool operator==(const BlobIndex&) const = default;
};

// The file number a blob index points into (throws if malformed).
inline uint64_t FileNumberOf(std::string_view index) { return BlobIndex::Decode(index).file_number; }

struct ParsedRecord {
    std::string_view key;
    std::string value;  // uncompressed
};

// Parses and checks one record (`data` is exactly the record).
inline ParsedRecord ParseRecord(std::string_view data, const std::string& where) {
    auto corrupt = [&](const std::string& what) -> sstable::CorruptionError {
        return sstable::CorruptionError("blob record " + where + ": " + what);
    };
    if (data.size() < 5) throw corrupt("too short");
    const uint32_t stored_crc = coding::DecodeFixed32(data.data());
    std::string_view rest = data.substr(4);
    if (crc32::Checksum(rest.data(), rest.size()) != stored_crc) throw corrupt("checksum mismatch");
    const auto type = static_cast<sstable::CompressionType>(static_cast<uint8_t>(rest[0]));
    rest.remove_prefix(1);
    auto key_len = coding::GetVarint64(rest);
    auto value_len = coding::GetVarint64(rest);
    if (!key_len || !value_len || *key_len + *value_len != rest.size()) throw corrupt("bad lengths");
    ParsedRecord r;
    r.key = rest.substr(0, static_cast<size_t>(*key_len));
    const std::string_view stored = rest.substr(static_cast<size_t>(*key_len));
    r.value = type == sstable::CompressionType::kNone ? std::string(stored) : sstable::Uncompress(type, stored);
    return r;
}

// Appends records to a new blob file. Destroying it unfinished removes the
// file.
class BlobFileWriter {
public:
    BlobFileWriter(const std::filesystem::path& dir, uint64_t number, sstable::CompressionType compression,
                   bool sync, sstable::RateLimiter* limiter = nullptr)
        : path_(BlobFileName(dir, number)), dir_(dir), number_(number), compression_(compression), sync_(sync),
          file_(path_, limiter) {
        file_.Append(kMagic);
        size_ = kMagic.size();
    }

    BlobFileWriter(const BlobFileWriter&) = delete;
    BlobFileWriter& operator=(const BlobFileWriter&) = delete;

    ~BlobFileWriter() {
        if (!finished_) {
            file_.Close();
            std::error_code ec;
            std::filesystem::remove(path_, ec);
        }
    }

    // Returns the encoded BlobIndex of the record.
    std::string Add(std::string_view key, std::string_view value) {
        std::string stored;
        sstable::CompressionType type = compression_;
        if (type != sstable::CompressionType::kNone &&
            (!sstable::Compress(type, value, 3, stored) || stored.size() >= value.size())) {
            type = sstable::CompressionType::kNone;  // not worth it
        }
        const std::string_view body = type == sstable::CompressionType::kNone ? value : std::string_view(stored);
        std::string record(4, '\0');
        record.push_back(static_cast<char>(type));
        coding::PutVarint64(record, key.size());
        coding::PutVarint64(record, body.size());
        record.append(key);
        record.append(body);
        coding::EncodeFixed32(record.data(), crc32::Checksum(record.data() + 4, record.size() - 4));
        const BlobIndex index{number_, size_, record.size()};
        file_.Append(record);
        size_ += record.size();
        ++count_;
        return index.Encode();
    }

    // Writes the footer and makes the file durable (with `sync`).
    void Finish() {
        std::string footer;
        coding::PutFixed64(footer, count_);
        footer.append(kMagic);
        file_.Append(footer);
        size_ += footer.size();
        if (sync_) file_.Sync();
        file_.Close();
        finished_ = true;
        if (sync_) sstable::SyncDirectory(dir_);
    }

    [[nodiscard]] uint64_t number() const noexcept { return number_; }
    [[nodiscard]] uint64_t size() const noexcept { return size_; }
    [[nodiscard]] uint64_t count() const noexcept { return count_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    std::filesystem::path dir_;
    uint64_t number_;
    sstable::CompressionType compression_;
    bool sync_;
    sstable::WritableFile file_;
    uint64_t size_ = 0;
    uint64_t count_ = 0;
    bool finished_ = false;
};

// Reads every record of a finished blob file, checking each one and the
// footer. Throws sstable::CorruptionError or std::system_error.
inline uint64_t ForEachRecord(const std::filesystem::path& path,
                              const std::function<void(uint64_t offset, const ParsedRecord&)>& fn) {
    sstable::RandomAccessFile file(path);
    const uint64_t size = file.size();
    if (size < kMagic.size() + kFooterSize || file.Read(0, kMagic.size()) != kMagic) {
        throw sstable::CorruptionError("not a blob file: " + path.string());
    }
    const std::string footer = file.Read(size - kFooterSize, kFooterSize);
    if (std::string_view(footer).substr(8) != kMagic) {
        throw sstable::CorruptionError("blob file without footer: " + path.string());
    }
    const uint64_t expected = coding::DecodeFixed64(footer.data());
    uint64_t offset = kMagic.size();
    uint64_t count = 0;
    const uint64_t end = size - kFooterSize;
    while (offset < end) {
        // Record header: crc, type, then two varints (at most 10 bytes each).
        const std::string head = file.Read(offset, static_cast<size_t>(std::min<uint64_t>(end - offset, 25)));
        std::string_view lens = std::string_view(head).substr(std::min<size_t>(head.size(), 5));
        const size_t before = lens.size();
        auto k = coding::GetVarint64(lens);
        auto v = coding::GetVarint64(lens);
        if (head.size() < 5 || !k || !v) throw sstable::CorruptionError("bad blob record in " + path.string());
        const uint64_t record_size = 5 + (before - lens.size()) + *k + *v;
        if (offset + record_size > end) throw sstable::CorruptionError("truncated blob record in " + path.string());
        const std::string record = file.Read(offset, static_cast<size_t>(record_size));
        fn(offset, ParseRecord(record, path.string() + "@" + std::to_string(offset)));
        offset += record_size;
        ++count;
    }
    if (count != expected) throw sstable::CorruptionError("blob file record count mismatch: " + path.string());
    return count;
}

}  // namespace blob

// One blob file of a writable or read-only DB: shared by every table that
// references it (see the header comment for its lifetime).
class BlobFile {
public:
    // `may_delete`: whether the file is unlinked when the last reference
    // goes (checked then, so the DB can switch it off before closing).
    BlobFile(std::filesystem::path path, uint64_t number, std::shared_ptr<const std::atomic<bool>> may_delete,
             std::shared_ptr<SstFileManager> file_manager = nullptr)
        : path_(std::move(path)), number_(number), may_delete_(std::move(may_delete)),
          file_manager_(std::move(file_manager)) {}

    ~BlobFile() {
        if (may_delete_ && may_delete_->load()) {
            reader_.reset();
            if (file_manager_) {
                file_manager_->Remove(path_);  // maybe paced
                return;
            }
            std::error_code ec;
            std::filesystem::remove(path_, ec);  // a leftover file is removed on the next Open()
        }
    }

    BlobFile(const BlobFile&) = delete;
    BlobFile& operator=(const BlobFile&) = delete;

    [[nodiscard]] uint64_t number() const noexcept { return number_; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

    // Bytes of records in the file (its size without header and footer);
    // 0 if it can't be read. Blob files never change, so it is read once.
    [[nodiscard]] uint64_t RecordBytes() const {
        uint64_t bytes = record_bytes_.load(std::memory_order_relaxed);
        if (bytes == kUnknown) {
            std::error_code ec;
            const uint64_t size = std::filesystem::file_size(path_, ec);
            const uint64_t overhead = blob::kMagic.size() + blob::kFooterSize;
            bytes = ec || size < overhead ? 0 : size - overhead;
            record_bytes_.store(bytes, std::memory_order_relaxed);
        }
        return bytes;
    }

    // Opens the file now (a secondary instance keeps its blob files open
    // so the primary deleting them doesn't matter).
    void Pin() const { (void)Reader(); }

    // The value `index` points to; checks the record and that it belongs
    // to `user_key`. With timestamps (`ts_size` > 0) only the keys without
    // them are compared, and user_key may have none.
    [[nodiscard]] std::string Get(const blob::BlobIndex& index, std::string_view user_key, size_t ts_size = 0) const {
        const auto reader = Reader();
        if (index.offset + index.size > reader->size()) {
            throw sstable::CorruptionError("blob index past the end of " + path_.string());
        }
        const std::string data = reader->Read(index.offset, static_cast<size_t>(index.size));
        blob::ParsedRecord r = blob::ParseRecord(data, path_.string() + "@" + std::to_string(index.offset));
        bool same = r.key == user_key;
        if (!same && ts_size > 0 && r.key.size() >= ts_size) {
            const std::string_view part = r.key.substr(0, r.key.size() - ts_size);
            same = part == user_key || (user_key.size() >= ts_size && part == user_key.substr(0, user_key.size() - ts_size));
        }
        if (!same) {
            throw sstable::CorruptionError("blob record " + path_.string() + "@" + std::to_string(index.offset) +
                                           " belongs to another key");
        }
        return std::move(r.value);
    }

private:
    std::shared_ptr<const sstable::RandomAccessFile> Reader() const {
        std::lock_guard lock(mu_);
        if (!reader_) reader_ = std::make_shared<const sstable::RandomAccessFile>(path_);
        return reader_;
    }

    const std::filesystem::path path_;
    const uint64_t number_;
    const std::shared_ptr<const std::atomic<bool>> may_delete_;
    std::shared_ptr<SstFileManager> file_manager_;
    static constexpr uint64_t kUnknown = ~uint64_t{0};
    mutable std::atomic<uint64_t> record_bytes_{kUnknown};
    mutable std::mutex mu_;
    mutable std::shared_ptr<const sstable::RandomAccessFile> reader_;
};
using BlobFileRef = std::shared_ptr<const BlobFile>;

// Reads a separated value: (user key, encoded BlobIndex) -> value.
using BlobResolver = std::function<std::string(std::string_view user_key, std::string_view index)>;

// What a flush or compaction needs to write blob files.
struct BlobSettings {
    BlobOptions options;
    std::filesystem::path dir;
    bool sync = true;
    std::function<uint64_t()> new_file_number;
    BlobResolver resolve;  // to relocate values out of old blob files
    // Values in blob files numbered below this are relocated (0: none),
    // and those in relocate_files (ascending): files forced GC picked.
    uint64_t relocate_below = 0;
    std::vector<uint64_t> relocate_files;

    [[nodiscard]] bool Relocates(uint64_t file) const {
        return file < relocate_below || std::binary_search(relocate_files.begin(), relocate_files.end(), file);
    }
    sstable::RateLimiter* rate_limiter = nullptr;
};

// The blob files one table points into (ascending) and how many record
// bytes of each it points to.
struct BlobTableRefs {
    std::vector<uint64_t> files;
    std::vector<uint64_t> bytes;
};

// A finished blob file a flush or compaction wrote.
struct BlobFileOutput {
    uint64_t number = 0;
    uint64_t size = 0;
    uint64_t count = 0;
};

// Turns the entries a flush or compaction writes into what goes into the
// table: large values into blob indexes (and their values into blob
// files), indexes into old blob files into new indexes (relocation).
// Tracks which blob files the current output table references.
// Not thread-safe: one per flush or (sub)compaction.
class BlobSeparator {
public:
    explicit BlobSeparator(const BlobSettings* settings) : settings_(settings) {}

    BlobSeparator(const BlobSeparator&) = delete;
    BlobSeparator& operator=(const BlobSeparator&) = delete;

    ~BlobSeparator() { Abandon(); }

    // Rewrites (type, value) in place if needed.
    void Process(std::string_view user_key, ValueType& type, std::string& value) {
        if (settings_ != nullptr) {
            const BlobOptions& o = settings_->options;
            if (type == ValueType::kTypeValue && o.enable && value.size() >= std::max<size_t>(o.min_blob_size, 1)) {
                value = Writer().Add(user_key, value);
                type = ValueType::kTypeBlobIndex;
                ++separated_;
            } else if (type == ValueType::kTypeBlobIndex && settings_->Relocates(blob::FileNumberOf(value))) {
                std::string full = settings_->resolve(user_key, value);
                if (o.enable && full.size() >= std::max<size_t>(o.min_blob_size, 1)) {
                    value = Writer().Add(user_key, full);
                } else {
                    // Separation was turned off (or the threshold raised):
                    // the value moves back into the table.
                    value = std::move(full);
                    type = ValueType::kTypeValue;
                }
                ++relocated_;
            }
        }
        if (type == ValueType::kTypeBlobIndex) {
            const blob::BlobIndex index = blob::BlobIndex::Decode(value);
            table_refs_[index.file_number] += index.size;
        }
    }

    // The blob files the table being written references, and the bytes it
    // references in each; resets for the next table.
    BlobTableRefs TakeTableRefs() {
        BlobTableRefs out;
        for (const auto& [file, bytes] : table_refs_) {
            out.files.push_back(file);
            out.bytes.push_back(bytes);
        }
        table_refs_.clear();
        return out;
    }

    // Finishes the open blob file. Call before the tables that reference it
    // are committed.
    void Finish() {
        if (!writer_) return;
        writer_->Finish();
        outputs_.push_back(BlobFileOutput{writer_->number(), writer_->size(), writer_->count()});
        writer_.reset();
    }

    // Removes every blob file written (on failure).
    void Abandon() noexcept {
        writer_.reset();
        for (const auto& p : paths_) {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
        paths_.clear();
    }

    // After Finish(): the blob files are the caller's; Abandon() no longer
    // removes them.
    std::vector<BlobFileOutput> Release() {
        paths_.clear();
        return std::move(outputs_);
    }

    [[nodiscard]] uint64_t separated() const noexcept { return separated_; }
    [[nodiscard]] uint64_t relocated() const noexcept { return relocated_; }
    [[nodiscard]] uint64_t bytes_written() const noexcept {
        uint64_t n = writer_ ? writer_->size() : 0;
        for (const auto& o : outputs_) n += o.size;
        return n;
    }

private:
    blob::BlobFileWriter& Writer() {
        if (writer_ && writer_->size() >= settings_->options.blob_file_size) Finish();
        if (!writer_) {
            writer_.emplace(settings_->dir, settings_->new_file_number(), settings_->options.compression,
                            settings_->sync, settings_->rate_limiter);
            paths_.push_back(writer_->path());
        }
        return *writer_;
    }

    const BlobSettings* settings_;
    std::optional<blob::BlobFileWriter> writer_;
    std::vector<BlobFileOutput> outputs_;
    std::vector<std::filesystem::path> paths_;  // written, for Abandon()
    std::map<uint64_t, uint64_t> table_refs_;  // blob file -> bytes referenced
    uint64_t separated_ = 0;
    uint64_t relocated_ = 0;
};
