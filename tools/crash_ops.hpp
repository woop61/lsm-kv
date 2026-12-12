#pragma once

// The deterministic operation sequence of the crash test. The writer
// process (db_stress --mode=crash_writer) applies op 0, 1, 2, ... and
// reports each one after DB::Put/Delete returned; the test kills it with
// SIGKILL and checks the reopened database against the same sequence.
//
// Every op is idempotent (op i always writes the same value to the same
// key), so a restarted writer simply resumes from the first op that was
// not acknowledged.

#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>

namespace crash_ops {

struct Op {
    std::string key;
    std::optional<std::string> value;  // nullopt = delete
};

inline uint64_t Mix(uint64_t x) {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

inline Op OpAt(uint64_t seed, uint64_t index, uint64_t num_keys) {
    const uint64_t h = Mix(seed * 1000003ULL + index);
    char key[32];
    std::snprintf(key, sizeof(key), "key%08llu", static_cast<unsigned long long>(h % num_keys));
    Op op;
    op.key = key;
    if ((h >> 32) % 10 == 0) return op;  // 10% deletes
    // 20..220 bytes; the op index is in the value, so a stale or mixed-up
    // version is caught, and the padding gives compression something to do.
    std::string value = "op" + std::to_string(index) + ":";
    value.append(20 + (h >> 40) % 200, static_cast<char>('a' + index % 26));
    op.value = std::move(value);
    return op;
}

}  // namespace crash_ops
