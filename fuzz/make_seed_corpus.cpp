// Writes the seed inputs of every fuzz target to <out>/<target>/seed-N, as
// the starting corpus for libFuzzer.
#include "fuzz_targets.hpp"

#include <cstdio>
#include <filesystem>
#include <iostream>

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <corpus-dir>\n";
        return 2;
    }
    const std::filesystem::path out = argv[1];
    for (const auto& t : kvfuzz::Targets()) {
        std::filesystem::create_directories(out / t.name);
        int n = 0;
        for (const std::string& seed : kvfuzz::Seeds(t.name)) {
            const auto path = out / t.name / ("seed-" + std::to_string(n++));
            std::FILE* f = std::fopen(path.string().c_str(), "wb");
            if (f == nullptr) return 1;
            std::fwrite(seed.data(), 1, seed.size(), f);
            std::fclose(f);
        }
        std::cout << t.name << ": " << n << " seeds\n";
    }
    return 0;
}
