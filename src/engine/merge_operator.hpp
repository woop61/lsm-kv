#pragma once

// Merge operator: read-modify-write without a read (DB::Merge).
//
// DB::Merge(key, operand) stores the operand as a version of the key, like
// a Put, without reading anything. Readers (Get, MultiGet, iterators)
// combine the newest base value (or "no value": absent or deleted) with
// every operand written after it, oldest first, through FullMerge().
// Compaction does the same ahead of time wherever it can: once the base is
// in the compaction (or provably nowhere), a chain of operands becomes one
// plain value. Snapshots keep working: compaction never combines versions
// that some live snapshot tells apart.
//
// Typical uses: counters (UInt64AddOperator), appending to lists
// (StringAppendOperator), partial updates of a serialized record.
//
// Rules for an implementation:
//   * deterministic, and side-effect free: the same inputs may be merged
//     any number of times, in the read path and in compaction;
//   * thread-safe (const methods are called concurrently);
//   * Name() identifies the semantics; keep using the same operator for a
//     database that holds merge operands;
//   * FullMerge returns false only for operands it can't interpret: the
//     read then throws MergeError, and so does every compaction that
//     includes the key, so the tables above it can't be compacted and
//     writes eventually stall with DbWriteError. Treat a failure as data
//     corruption: never merge an operator's operands into values it can't
//     read (e.g. UInt64AddOperator onto a 100-byte string).

#include "engine/coding.hpp"

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

class MergeOperator {
public:
    virtual ~MergeOperator() = default;

    [[nodiscard]] virtual std::string Name() const = 0;

    // `existing` is the base value, or nullptr if the key has none (absent
    // or deleted). `operands` are oldest first. Writes the merged value to
    // `result`; returns false on operands it can't interpret.
    virtual bool FullMerge(std::string_view key, const std::string_view* existing,
                           const std::vector<std::string_view>& operands, std::string* result) const = 0;

    // Optional: combines two consecutive operands (`older`, then `newer`)
    // into one, so compaction can shorten chains whose base it can't see.
    // Return false (the default) when that isn't possible.
    virtual bool PartialMerge(std::string_view /*key*/, std::string_view /*older*/, std::string_view /*newer*/,
                              std::string* /*result*/) const {
        return false;
    }
};

// A merge failed (FullMerge returned false), or a merge operand was found
// with no merge operator configured.
class MergeError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Runs `op` on a base value and operands (oldest first). Throws MergeError.
inline std::string ApplyMerge(const MergeOperator* op, std::string_view key, const std::string* existing,
                              const std::vector<std::string>& operands) {
    if (op == nullptr) {
        throw MergeError("merge operand found for key but Options::merge_operator is not set");
    }
    std::vector<std::string_view> views(operands.begin(), operands.end());
    std::string_view base;
    if (existing != nullptr) base = *existing;
    std::string result;
    if (!op->FullMerge(key, existing != nullptr ? &base : nullptr, views, &result)) {
        throw MergeError("merge operator '" + op->Name() + "' failed");
    }
    return result;
}

// Counters: operands and values are 8-byte little-endian unsigned integers,
// added (wrapping). A missing base counts as 0.
class UInt64AddOperator final : public MergeOperator {
public:
    [[nodiscard]] std::string Name() const override { return "kv.uint64add"; }

    bool FullMerge(std::string_view, const std::string_view* existing, const std::vector<std::string_view>& operands,
                   std::string* result) const override {
        uint64_t sum = 0;
        if (existing != nullptr && !Decode(*existing, &sum)) return false;
        for (std::string_view op : operands) {
            uint64_t v = 0;
            if (!Decode(op, &v)) return false;
            sum += v;
        }
        *result = Encode(sum);
        return true;
    }

    bool PartialMerge(std::string_view, std::string_view older, std::string_view newer,
                      std::string* result) const override {
        uint64_t a = 0;
        uint64_t b = 0;
        if (!Decode(older, &a) || !Decode(newer, &b)) return false;
        *result = Encode(a + b);
        return true;
    }

    static std::string Encode(uint64_t v) {
        std::string out;
        coding::PutFixed64(out, v);
        return out;
    }

    static bool Decode(std::string_view s, uint64_t* v) {
        if (s.size() != 8) return false;
        *v = coding::DecodeFixed64(s.data());
        return true;
    }
};

// Lists: appends each operand to the base value, separated by `delimiter`.
class StringAppendOperator final : public MergeOperator {
public:
    explicit StringAppendOperator(std::string delimiter = ",") : delimiter_(std::move(delimiter)) {}

    [[nodiscard]] std::string Name() const override { return "kv.stringappend"; }

    bool FullMerge(std::string_view, const std::string_view* existing, const std::vector<std::string_view>& operands,
                   std::string* result) const override {
        result->clear();
        bool first = true;
        if (existing != nullptr) {
            result->append(*existing);
            first = false;
        }
        for (std::string_view op : operands) {
            if (!first) result->append(delimiter_);
            result->append(op);
            first = false;
        }
        return true;
    }

    bool PartialMerge(std::string_view, std::string_view older, std::string_view newer,
                      std::string* result) const override {
        *result = std::string(older) + delimiter_ + std::string(newer);
        return true;
    }

private:
    std::string delimiter_;
};
