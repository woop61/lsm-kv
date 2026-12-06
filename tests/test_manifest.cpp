#include <gtest/gtest.h>
#include "engine/manifest.hpp"
#include "support/temp_dir.hpp"

#include <filesystem>
#include <fstream>
#include <string>

namespace fs = std::filesystem;

namespace {

TableFileInfo MakeFile(uint64_t number, std::string_view lo = "a", std::string_view hi = "z") {
    TableFileInfo f;
    f.number = number;
    f.file_size = 1000 + number;
    f.num_entries = 10 * number;
    f.max_sequence = 100 + number;
    f.smallest = InternalKey(lo, 7, ValueType::kTypeValue);
    f.largest = InternalKey(hi, 3, ValueType::kTypeDeletion);
    return f;
}

VersionEdit FullEdit() {
    VersionEdit e;
    e.log_number = 12;
    e.next_file_number = 40;
    e.last_sequence = 123456789;
    e.AddFile(MakeFile(5));
    e.AddFile(MakeFile(9, std::string("bin\0key", 7), "zz"));
    e.DeleteFile(3);
    return e;
}

std::string ReadFile(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), {}};
}

void AppendBytes(const fs::path& p, std::string_view bytes) {
    std::ofstream out(p, std::ios::binary | std::ios::app);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

}  // namespace

// ---------------------------------------------------------------------------
// VersionEdit encoding
// ---------------------------------------------------------------------------

TEST(VersionEditTest, RoundTripAllFields) {
    const VersionEdit e = FullEdit();
    const VersionEdit d = VersionEdit::Decode(e.Encode());
    EXPECT_EQ(d, e);
    ASSERT_EQ(d.new_files.size(), 2u);
    EXPECT_EQ(d.new_files[1].smallest.user_key(), std::string_view("bin\0key", 7));
    EXPECT_EQ(d.new_files[1].largest.type(), ValueType::kTypeDeletion);
}

TEST(VersionEditTest, EmptyEditRoundTrips) {
    const VersionEdit e;
    EXPECT_TRUE(e.Encode().empty());
    EXPECT_EQ(VersionEdit::Decode(""), e);
}

TEST(VersionEditTest, PartialFieldsRoundTrip) {
    VersionEdit e;
    e.last_sequence = 0;  // zero is a real value, not "absent"
    const VersionEdit d = VersionEdit::Decode(e.Encode());
    EXPECT_FALSE(d.log_number.has_value());
    EXPECT_FALSE(d.next_file_number.has_value());
    ASSERT_TRUE(d.last_sequence.has_value());
    EXPECT_EQ(*d.last_sequence, 0u);
}

TEST(VersionEditTest, UnknownTagIsCorruption) {
    std::string enc = FullEdit().Encode();
    coding::PutVarint32(enc, 99);
    coding::PutVarint64(enc, 1);
    EXPECT_THROW(VersionEdit::Decode(enc), ManifestCorruptionError);
}

TEST(VersionEditTest, EveryTruncationIsCorruption) {
    const std::string enc = FullEdit().Encode();
    // Cutting inside a field must never decode silently. Cutting exactly at a
    // field boundary yields a valid shorter edit, so only check that a cut
    // either throws or decodes to something different from the full edit.
    for (size_t n = 1; n < enc.size(); ++n) {
        try {
            const VersionEdit d = VersionEdit::Decode(std::string_view(enc).substr(0, n));
            EXPECT_NE(d, FullEdit()) << "cut at " << n;
        } catch (const ManifestCorruptionError&) {
        }
    }
    // Cutting the last byte (inside the largest key of the last file) throws.
    EXPECT_THROW(VersionEdit::Decode(std::string_view(enc).substr(0, enc.size() - 1)),
                 ManifestCorruptionError);
}

// ---------------------------------------------------------------------------
// VersionState
// ---------------------------------------------------------------------------

TEST(VersionStateTest, ApplyAddsAndDeletesFiles) {
    manifest::VersionState s;
    VersionEdit add;
    add.log_number = 4;
    add.next_file_number = 10;
    add.last_sequence = 50;
    add.AddFile(MakeFile(1));
    add.AddFile(MakeFile(2));
    s.Apply(add);
    EXPECT_EQ(s.files.size(), 2u);
    EXPECT_EQ(s.log_number, 4u);

    VersionEdit del;
    del.DeleteFile(1);
    del.AddFile(MakeFile(3));
    s.Apply(del);
    EXPECT_EQ(s.files.size(), 2u);
    EXPECT_FALSE(s.files.contains(1));
    EXPECT_TRUE(s.files.contains(3));
    EXPECT_EQ(s.log_number, 4u);  // untouched fields keep their value
    EXPECT_EQ(s.last_sequence, 50u);
}

TEST(VersionStateTest, InconsistentEditsAreCorruption) {
    manifest::VersionState s;
    VersionEdit add;
    add.AddFile(MakeFile(1));
    s.Apply(add);
    EXPECT_THROW(s.Apply(add), ManifestCorruptionError);  // added twice

    VersionEdit del;
    del.DeleteFile(42);
    EXPECT_THROW(s.Apply(del), ManifestCorruptionError);  // unknown file
}

TEST(VersionStateTest, SnapshotRecreatesState) {
    manifest::VersionState s;
    VersionEdit e = FullEdit();
    e.deleted_files.clear();
    s.Apply(e);
    manifest::VersionState copy;
    copy.Apply(s.Snapshot());
    EXPECT_EQ(copy.log_number, s.log_number);
    EXPECT_EQ(copy.next_file_number, s.next_file_number);
    EXPECT_EQ(copy.last_sequence, s.last_sequence);
    EXPECT_EQ(copy.files, s.files);
}

// ---------------------------------------------------------------------------
// Manifest files
// ---------------------------------------------------------------------------

class ManifestFileTest : public ::testing::Test {
protected:
    fs::path Path() const { return manifest::ManifestFileName(dir_.path(), 1); }

    void WriteTwoEdits() {
        manifest::Writer w(Path());
        VersionEdit base;
        base.log_number = 1;
        base.next_file_number = 2;
        base.last_sequence = 0;
        w.AddRecord(base);
        VersionEdit flush;
        flush.log_number = 3;
        flush.next_file_number = 5;
        flush.last_sequence = 17;
        flush.AddFile(MakeFile(4));
        w.AddRecord(flush);
        EXPECT_EQ(w.size(), fs::file_size(Path()));
    }

    ScopedTempDir dir_;
};

TEST_F(ManifestFileTest, FileNames) {
    EXPECT_EQ(manifest::ManifestBaseName(7), "MANIFEST-000007");
    EXPECT_EQ(manifest::ParseManifestName("MANIFEST-000007"), 7u);
    EXPECT_EQ(manifest::ParseManifestName("MANIFEST-12345678"), 12345678u);
    EXPECT_FALSE(manifest::ParseManifestName("MANIFEST-"));
    EXPECT_FALSE(manifest::ParseManifestName("MANIFEST-12x"));
    EXPECT_FALSE(manifest::ParseManifestName("000007.log"));
}

TEST_F(ManifestFileTest, WriteThenReplay) {
    WriteTwoEdits();
    const auto r = manifest::ReadManifest(Path());
    EXPECT_EQ(r.edits, 2u);
    EXPECT_FALSE(r.torn_tail);
    EXPECT_EQ(r.state.log_number, 3u);
    EXPECT_EQ(r.state.next_file_number, 5u);
    EXPECT_EQ(r.state.last_sequence, 17u);
    ASSERT_EQ(r.state.files.size(), 1u);
    EXPECT_EQ(r.state.files.at(4), MakeFile(4));
}

TEST_F(ManifestFileTest, TornTailIsIgnored) {
    WriteTwoEdits();
    const auto full = fs::file_size(Path());
    // Every possible cut inside the second record replays the first only.
    const std::string data = ReadFile(Path());
    const size_t first_len = manifest::kHeaderSize + coding::DecodeFixed32(data.data() + 4);
    for (size_t cut = first_len + 1; cut < full; ++cut) {
        fs::resize_file(Path(), cut);
        const auto r = manifest::ReadManifest(Path());
        EXPECT_TRUE(r.torn_tail) << cut;
        EXPECT_EQ(r.edits, 1u) << cut;
        EXPECT_TRUE(r.state.files.empty()) << cut;
        EXPECT_EQ(r.state.log_number, 1u) << cut;
        std::ofstream(Path(), std::ios::binary | std::ios::trunc).write(data.data(), static_cast<std::streamsize>(cut));
    }
}

TEST_F(ManifestFileTest, ChecksumMismatchIsCorruption) {
    WriteTwoEdits();
    std::string data = ReadFile(Path());
    data[data.size() - 3] ^= 0x01;
    std::ofstream(Path(), std::ios::binary | std::ios::trunc).write(data.data(), static_cast<std::streamsize>(data.size()));
    EXPECT_THROW(manifest::ReadManifest(Path()), ManifestCorruptionError);
}

TEST_F(ManifestFileTest, AbsurdLengthIsCorruption) {
    WriteTwoEdits();
    std::string header(8, '\0');
    coding::EncodeFixed32(header.data() + 4, manifest::kMaxRecordSize + 1);
    AppendBytes(Path(), header);
    EXPECT_THROW(manifest::ReadManifest(Path()), ManifestCorruptionError);
}

TEST_F(ManifestFileTest, ValidFramingWithBadEditIsCorruption) {
    manifest::Writer w(Path());
    w.AddRawRecord("\x63\x01");  // tag 99
    EXPECT_THROW(manifest::ReadManifest(Path()), ManifestCorruptionError);
}

TEST_F(ManifestFileTest, MissingRequiredFieldsIsCorruption) {
    {
        manifest::Writer w(Path());
        VersionEdit e;
        e.log_number = 1;  // no next_file_number / last_sequence anywhere
        w.AddRecord(e);
    }
    EXPECT_THROW(manifest::ReadManifest(Path()), ManifestCorruptionError);

    fs::resize_file(Path(), 0);  // an empty manifest is not a valid database
    EXPECT_THROW(manifest::ReadManifest(Path()), ManifestCorruptionError);
}

TEST_F(ManifestFileTest, MissingFileThrows) {
    EXPECT_THROW(manifest::ReadManifest(Path()), std::system_error);
}

// ---------------------------------------------------------------------------
// CURRENT
// ---------------------------------------------------------------------------

TEST_F(ManifestFileTest, CurrentRoundTrip) {
    EXPECT_EQ(manifest::ReadCurrentFile(dir_.path()), std::nullopt);
    manifest::SetCurrentFile(dir_.path(), 5);
    EXPECT_EQ(manifest::ReadCurrentFile(dir_.path()), "MANIFEST-000005");
    EXPECT_EQ(ReadFile(dir_.path() / "CURRENT"), "MANIFEST-000005\n");
    manifest::SetCurrentFile(dir_.path(), 8);  // replaces atomically
    EXPECT_EQ(manifest::ReadCurrentFile(dir_.path()), "MANIFEST-000008");
    EXPECT_FALSE(fs::exists(dir_.path() / "CURRENT.tmp"));
}

TEST_F(ManifestFileTest, MalformedCurrentIsCorruption) {
    const auto cur = dir_.path() / "CURRENT";
    for (const std::string bad : {"", "MANIFEST-000005", "garbage\n", "MANIFEST-\n", "000005.log\n"}) {
        std::ofstream(cur, std::ios::binary | std::ios::trunc) << bad;
        EXPECT_THROW(manifest::ReadCurrentFile(dir_.path()), ManifestCorruptionError) << bad;
    }
}
