// libFuzzer entry point. Built once per target with -DKVFUZZ_TARGET=<name>
// (see CMakeLists.txt, KVSTORE_BUILD_FUZZERS). Run e.g.
//   ./build/fuzz_wal -max_total_time=60 fuzz-corpus/wal
#include "fuzz_targets.hpp"

#include <cstdlib>
#include <string_view>

#ifndef KVFUZZ_TARGET
#error "define KVFUZZ_TARGET"
#endif

namespace {
void (*const kTarget)(const uint8_t*, size_t) = [] {
    for (const auto& t : kvfuzz::Targets()) {
        if (std::string_view(t.name) == KVFUZZ_TARGET) return t.fn;
    }
    std::abort();
}();
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    kTarget(data, size);
    return 0;
}
