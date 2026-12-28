#pragma once

// Wide-column entities (DB::PutEntity / DB::GetEntity): several named
// columns stored under one key as one entry of type
// kTypeWideColumnEntity.
//
// Encoding of the entry's value:
//
//   varint32 column count
//   per column, in ascending name order (names unique):
//     varint32 name length, name, varint32 value length, value
//
// The column named "" is the default column. Get(), iterators' value(), merges
// and compaction filters see an entity as its default column (empty when it
// has none); GetEntity() and iterators' columns() see every column, and a
// plain value as one default column.

#include "engine/coding.hpp"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

struct WideColumn {
    std::string name;
    std::string value;
    bool operator==(const WideColumn&) const = default;
};

using WideColumns = std::vector<WideColumn>;

inline const std::string kDefaultWideColumnName;  // ""

class WideColumnCorruption : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Sorts `columns` by name and encodes them. Throws std::invalid_argument on
// a duplicate name or a name or value over 4 GiB.
inline std::string EncodeWideColumns(WideColumns columns) {
    std::sort(columns.begin(), columns.end(), [](const auto& a, const auto& b) { return a.name < b.name; });
    for (size_t i = 1; i < columns.size(); ++i) {
        if (columns[i].name == columns[i - 1].name) {
            throw std::invalid_argument("PutEntity: duplicate column name \"" + columns[i].name + "\"");
        }
    }
    if (columns.size() > UINT32_MAX) throw std::invalid_argument("PutEntity: too many columns");
    std::string out;
    coding::PutVarint32(out, static_cast<uint32_t>(columns.size()));
    for (const auto& c : columns) {
        if (c.name.size() > UINT32_MAX || c.value.size() > UINT32_MAX) {
            throw std::invalid_argument("PutEntity: column name or value larger than 4 GiB");
        }
        coding::PutVarint32(out, static_cast<uint32_t>(c.name.size()));
        out += c.name;
        coding::PutVarint32(out, static_cast<uint32_t>(c.value.size()));
        out += c.value;
    }
    return out;
}

namespace wide_columns_detail {

inline std::string_view TakeSlice(std::string_view& in) {
    const auto n = coding::GetVarint32(in);
    if (!n || in.size() < *n) throw WideColumnCorruption("truncated wide-column entity");
    std::string_view out = in.substr(0, *n);
    in.remove_prefix(*n);
    return out;
}

}  // namespace wide_columns_detail

// Throws WideColumnCorruption on a malformed encoding.
inline WideColumns DecodeWideColumns(std::string_view in) {
    const auto count = coding::GetVarint32(in);
    if (!count) throw WideColumnCorruption("truncated wide-column entity");
    WideColumns out;
    out.reserve(std::min<uint32_t>(*count, 1024));
    for (uint32_t i = 0; i < *count; ++i) {
        WideColumn c;
        c.name = std::string(wide_columns_detail::TakeSlice(in));
        c.value = std::string(wide_columns_detail::TakeSlice(in));
        if (!out.empty() && !(out.back().name < c.name)) throw WideColumnCorruption("wide-column names out of order");
        out.push_back(std::move(c));
    }
    if (!in.empty()) throw WideColumnCorruption("trailing bytes after a wide-column entity");
    return out;
}

// The default column's value ("" if the entity has none).
inline std::string DefaultColumnOf(std::string_view encoded) {
    for (auto& c : DecodeWideColumns(encoded)) {
        if (c.name.empty()) return std::move(c.value);
    }
    return {};
}
