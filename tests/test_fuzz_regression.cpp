// Runs the fuzz targets (fuzz/fuzz_targets.hpp) on deterministic random
// mutations of valid files, so every build (and every sanitizer job in CI)
// exercises the parsers on damaged input without needing libFuzzer.
// Also replays every file under fuzz/corpus/<target>/: inputs that once
// crashed a parser stay fixed.

#include <gtest/gtest.h>
#include "fuzz_targets.hpp"

#include <filesystem>
#include <random>
#include <string>
#include <vector>

#ifndef KVSTORE_FUZZ_CORPUS_DIR
#define KVSTORE_FUZZ_CORPUS_DIR ""
#endif

namespace {

// Recomputes the CRC of every record of a WAL or manifest (both frame
// records as crc32 | length | payload, CRC over length + payload), so a
// mutated payload gets past the checksum and reaches the decoders.
void FixFramedChecksums(std::string& data) {
    size_t off = 0;
    while (data.size() - off >= 8) {
        const uint32_t len = coding::DecodeFixed32(data.data() + off + 4);
        if (len > data.size() - off - 8) break;
        coding::EncodeFixed32(data.data() + off, crc32::Checksum(data.data() + off + 4, 4 + size_t{len}));
        off += 8 + len;
    }
}

std::string Mutate(std::string data, std::mt19937& rng) {
    auto pick = [&](size_t n) { return n == 0 ? size_t{0} : static_cast<size_t>(rng() % n); };
    const int mutations = 1 + static_cast<int>(rng() % 4);
    for (int m = 0; m < mutations; ++m) {
        switch (rng() % 7) {
            case 0:  // flip one bit
                if (!data.empty()) data[pick(data.size())] ^= static_cast<char>(1u << (rng() % 8));
                break;
            case 1:  // random byte
                if (!data.empty()) data[pick(data.size())] = static_cast<char>(rng());
                break;
            case 2:  // truncate
                data.resize(pick(data.size() + 1));
                break;
            case 3: {  // insert random bytes
                std::string junk(1 + pick(16), '\0');
                for (char& c : junk) c = static_cast<char>(rng());
                data.insert(pick(data.size() + 1), junk);
                break;
            }
            case 4: {  // duplicate a chunk
                if (data.empty()) break;
                const size_t from = pick(data.size());
                const size_t len = 1 + pick(std::min<size_t>(64, data.size() - from));
                data.insert(pick(data.size() + 1), data.substr(from, len));
                break;
            }
            case 5: {  // overwrite 4 bytes with a boundary value
                if (data.size() < 4) break;
                static constexpr uint32_t kValues[] = {0, 1, 0x7F, 0x80, 0xFF, 0xFFFF, 0x7FFFFFFF, 0xFFFFFFFF};
                coding::EncodeFixed32(data.data() + pick(data.size() - 3), kValues[rng() % 8]);
                break;
            }
            case 6: {  // erase a range
                if (data.empty()) break;
                const size_t from = pick(data.size());
                data.erase(from, 1 + pick(std::min<size_t>(32, data.size() - from)));
                break;
            }
        }
    }
    return data;
}

class FuzzRegressionTest : public ::testing::TestWithParam<kvfuzz::Target> {};

TEST_P(FuzzRegressionTest, SeedsParse) {
    for (const std::string& seed : kvfuzz::Seeds(GetParam().name)) {
        ASSERT_NO_THROW(GetParam().fn(reinterpret_cast<const uint8_t*>(seed.data()), seed.size()));
    }
}

TEST_P(FuzzRegressionTest, RandomMutationsAreRejectedCleanly) {
    const std::string name = GetParam().name;
    const bool framed = name == "wal" || name == "manifest";
    std::mt19937 rng(20261212);
    const auto seeds = kvfuzz::Seeds(name);
    ASSERT_FALSE(seeds.empty());
    constexpr int kIterations = 3000;
    for (int i = 0; i < kIterations; ++i) {
        std::string input = Mutate(seeds[static_cast<size_t>(i) % seeds.size()], rng);
        if (framed && i % 2 == 0) FixFramedChecksums(input);
        // A failure here is a parser bug: an exception other than the
        // engine's documented ones escaped (or a sanitizer fired).
        ASSERT_NO_THROW(GetParam().fn(reinterpret_cast<const uint8_t*>(input.data()), input.size()))
                << "iteration " << i << ", input size " << input.size();
    }
}

TEST_P(FuzzRegressionTest, EdgeInputs) {
    const std::vector<std::string> inputs = {
            "", std::string(1, '\0'), std::string(8, '\0'), std::string(64, '\xff'),
            std::string(4096, '\0'), std::string(100, 'a'),
    };
    for (const auto& input : inputs) {
        ASSERT_NO_THROW(GetParam().fn(reinterpret_cast<const uint8_t*>(input.data()), input.size()));
    }
}

TEST_P(FuzzRegressionTest, CorpusFiles) {
    const std::filesystem::path dir = std::filesystem::path(KVSTORE_FUZZ_CORPUS_DIR) / GetParam().name;
    if (!std::filesystem::is_directory(dir)) GTEST_SKIP() << "no corpus at " << dir;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        const std::string input = kvfuzz::detail::ReadFile(entry.path());
        ASSERT_NO_THROW(GetParam().fn(reinterpret_cast<const uint8_t*>(input.data()), input.size()))
                << entry.path();
    }
}

INSTANTIATE_TEST_SUITE_P(Targets, FuzzRegressionTest, ::testing::ValuesIn(kvfuzz::Targets()),
                         [](const auto& param_info) { return std::string(param_info.param.name); });

}  // namespace
