#pragma once

// Small name -> value blocks of an SSTable (format v2): the metaindex
// (block name -> encoded BlockHandle) and the properties block.
//
// Encoding: varint32 count, then count x (length-prefixed name,
// length-prefixed value), names strictly increasing.

#include "engine/coding.hpp"
#include "table/format.hpp"

#include <map>
#include <string>
#include <string_view>

namespace sstable {

// Metaindex entries.
inline constexpr std::string_view kFilterBlockName = "filter.bloom";
inline constexpr std::string_view kRangeDelBlockName = "rangedel";
inline constexpr std::string_view kPropertiesBlockName = "properties";
inline constexpr std::string_view kCompressionDictBlockName = "compression.dict";  // raw zstd dictionary

// Properties.
inline constexpr std::string_view kPropComparator = "kv.comparator";  // name, absent = bytewise
inline constexpr std::string_view kPropPrefixExtractor = "kv.prefix_extractor";      // name, absent = none
inline constexpr std::string_view kPropWholeKeyFiltering = "kv.whole_key_filtering";  // "1" or "0"
inline constexpr std::string_view kPropNumEntries = "kv.num_entries";
inline constexpr std::string_view kPropCompression = "kv.compression";            // codec name new blocks used
inline constexpr std::string_view kPropCompressionDictBytes = "kv.compression_dict_bytes";  // decimal, if a dictionary
inline constexpr std::string_view kPropIndexPartitions = "kv.index_partitions";      // decimal, v3 only
inline constexpr std::string_view kPropPartitionedFilter = "kv.partitioned_filter";  // "1", v3 only
inline constexpr std::string_view kPropNumRangeDeletions = "kv.num_range_deletions";
inline constexpr std::string_view kPropColumnFamilyId = "kv.column_family.id";      // decimal
inline constexpr std::string_view kPropColumnFamilyName = "kv.column_family.name";

using MetaMap = std::map<std::string, std::string, std::less<>>;

inline std::string EncodeMetaBlock(const MetaMap& entries) {
    std::string out;
    coding::PutVarint32(out, static_cast<uint32_t>(entries.size()));
    for (const auto& [name, value] : entries) {
        coding::PutLengthPrefixed(out, name);
        coding::PutLengthPrefixed(out, value);
    }
    return out;
}

inline MetaMap DecodeMetaBlock(std::string_view input) {
    auto count = coding::GetVarint32(input);
    if (!count) throw CorruptionError("bad meta block");
    MetaMap out;
    std::string previous;
    for (uint32_t i = 0; i < *count; ++i) {
        auto name = coding::GetLengthPrefixed(input);
        auto value = name ? coding::GetLengthPrefixed(input) : std::nullopt;
        if (!name || !value) throw CorruptionError("bad meta block entry");
        if (i > 0 && *name <= previous) throw CorruptionError("meta block names out of order");
        previous.assign(*name);
        out.emplace(std::string(*name), std::string(*value));
    }
    if (!input.empty()) throw CorruptionError("trailing bytes in meta block");
    return out;
}

}  // namespace sstable
