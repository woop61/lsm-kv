#pragma once

// The OPTIONS file: the settings a database runs with, as text, so that
// tools and people can see them and a program can open the database again
// with the same ones (DB::LoadLatestOptions).
//
//   # kvstore options
//   [DBOptions]
//   max_open_files=1000
//   table_options.block_size=4096
//   ...
//   [CFOptions "default"]
//   write_buffer_size=4194304
//   compaction.style=kLevel
//   ...
//
// Only plain values are written: objects (merge operator, compaction
// filter, prefix extractor, a custom comparator (only its name is kept), caches, rate limiter, listeners, logger, clock,
// managers) and db_paths are not, and the loaded options leave them at
// their defaults; set them again before opening. Unknown keys (from a newer
// build) are reported, not rejected; a malformed value is an error.

#include "engine/db.hpp"

#include <charconv>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace options_file {

template <class T>
struct Field {
    const char* name;
    std::function<std::string(const T&)> get;
    std::function<void(T&, std::string_view)> set;
};

namespace detail {

[[noreturn]] inline void Bad(std::string_view name, std::string_view value) {
    throw std::invalid_argument("options file: bad value for " + std::string(name) + ": '" + std::string(value) + "'");
}

template <class N>
N ParseNumber(std::string_view name, std::string_view s) {
    N v{};
    const auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc() || p != s.data() + s.size()) Bad(name, s);
    return v;
}

inline double ParseDouble(std::string_view name, std::string_view s) {
    // from_chars for double is missing on some standard libraries.
    try {
        size_t used = 0;
        const std::string str(s);
        const double v = std::stod(str, &used);
        if (used != str.size()) Bad(name, s);
        return v;
    } catch (const std::invalid_argument&) {
        Bad(name, s);
    } catch (const std::out_of_range&) {
        Bad(name, s);
    }
}

inline std::string DoubleText(double v) {
    std::ostringstream out;
    out.precision(17);
    out << v;
    return out.str();
}

inline bool ParseBool(std::string_view name, std::string_view s) {
    if (s == "true" || s == "1") return true;
    if (s == "false" || s == "0") return false;
    Bad(name, s);
}

inline std::string CompressionText(sstable::CompressionType c) {
    switch (c) {
        case sstable::CompressionType::kNone: return "none";
        case sstable::CompressionType::kSnappy: return "snappy";
        case sstable::CompressionType::kZstd: return "zstd";
    }
    return "none";
}
inline sstable::CompressionType ParseCompression(std::string_view name, std::string_view s) {
    if (s == "none") return sstable::CompressionType::kNone;
    if (s == "snappy") return sstable::CompressionType::kSnappy;
    if (s == "zstd") return sstable::CompressionType::kZstd;
    Bad(name, s);
}

inline std::string StyleText(CompactionStyle s) {
    switch (s) {
        case CompactionStyle::kLevel: return "kLevel";
        case CompactionStyle::kUniversal: return "kUniversal";
        case CompactionStyle::kFifo: return "kFifo";
    }
    return "kLevel";
}
inline CompactionStyle ParseStyle(std::string_view name, std::string_view s) {
    if (s == "kLevel") return CompactionStyle::kLevel;
    if (s == "kUniversal") return CompactionStyle::kUniversal;
    if (s == "kFifo") return CompactionStyle::kFifo;
    Bad(name, s);
}

inline std::string PriorityText(CompactionPriority p) {
    return p == CompactionPriority::kMinOverlappingRatio ? "kMinOverlappingRatio" : "kRoundRobin";
}
inline CompactionPriority ParsePriority(std::string_view name, std::string_view s) {
    if (s == "kRoundRobin") return CompactionPriority::kRoundRobin;
    if (s == "kMinOverlappingRatio") return CompactionPriority::kMinOverlappingRatio;
    Bad(name, s);
}

inline std::string FilterText(filter::FilterType t) { return t == filter::FilterType::kRibbon ? "ribbon" : "bloom"; }
inline filter::FilterType ParseFilter(std::string_view name, std::string_view s) {
    if (s == "bloom") return filter::FilterType::kBloom;
    if (s == "ribbon") return filter::FilterType::kRibbon;
    Bad(name, s);
}

}  // namespace detail

// Field helpers: a member reached through `Path` (a lambda returning a
// reference) with the text conversion of its type.
#define KV_OPT_NUM(Struct, key, expr)                                                                   \
    Field<Struct>{key, [](const Struct& o) { return std::to_string(o.expr); },                          \
                  [](Struct& o, std::string_view v) {                                                   \
                      o.expr = detail::ParseNumber<std::remove_cvref_t<decltype(o.expr)>>(key, v);      \
                  }}
#define KV_OPT_DOUBLE(Struct, key, expr)                                                                \
    Field<Struct>{key, [](const Struct& o) { return detail::DoubleText(o.expr); },                      \
                  [](Struct& o, std::string_view v) { o.expr = detail::ParseDouble(key, v); }}
#define KV_OPT_BOOL(Struct, key, expr)                                                                  \
    Field<Struct>{key, [](const Struct& o) { return std::string(o.expr ? "true" : "false"); },          \
                  [](Struct& o, std::string_view v) { o.expr = detail::ParseBool(key, v); }}
#define KV_OPT_MS(Struct, key, expr)                                                                    \
    Field<Struct>{key, [](const Struct& o) { return std::to_string(o.expr.count()); },                  \
                  [](Struct& o, std::string_view v) {                                                   \
                      o.expr = std::chrono::milliseconds(detail::ParseNumber<int64_t>(key, v));         \
                  }}
#define KV_OPT_ENUM(Struct, key, expr, Text, Parse)                                                     \
    Field<Struct>{key, [](const Struct& o) { return detail::Text(o.expr); },                            \
                  [](Struct& o, std::string_view v) { o.expr = detail::Parse(key, v); }}

// Column family settings: ColumnFamilyOptions, and the same members of
// Options (the default column family's).
template <class T>
std::vector<Field<T>> ColumnFamilyFields() {
    std::vector<Field<T>> f{
            KV_OPT_NUM(T, "write_buffer_size", write_buffer_size),
            KV_OPT_DOUBLE(T, "memtable_bloom_size_ratio", memtable_bloom_size_ratio),
            KV_OPT_BOOL(T, "disable_auto_compactions", disable_auto_compactions),
            KV_OPT_ENUM(T, "compaction.style", compaction.style, StyleText, ParseStyle),
            KV_OPT_DOUBLE(T, "compaction.deletion_trigger_ratio", compaction.deletion_trigger_ratio),
            KV_OPT_NUM(T, "compaction.deletion_trigger_min_entries", compaction.deletion_trigger_min_entries),
            KV_OPT_NUM(T, "compaction.level0_file_num_compaction_trigger", compaction.level0_file_num_compaction_trigger),
            KV_OPT_NUM(T, "compaction.max_bytes_for_level_base", compaction.max_bytes_for_level_base),
            KV_OPT_NUM(T, "compaction.level_size_multiplier", compaction.level_size_multiplier),
            KV_OPT_BOOL(T, "compaction.level_compaction_dynamic_level_bytes",
                        compaction.level_compaction_dynamic_level_bytes),
            KV_OPT_ENUM(T, "compaction.priority", compaction.priority, PriorityText, ParsePriority),
            KV_OPT_NUM(T, "compaction.periodic_compaction_seconds", compaction.periodic_compaction_seconds),
            KV_OPT_NUM(T, "compaction.target_file_size", compaction.target_file_size),
            KV_OPT_NUM(T, "compaction.max_grandparent_overlap_bytes", compaction.max_grandparent_overlap_bytes),
            KV_OPT_NUM(T, "compaction.max_compaction_bytes", compaction.max_compaction_bytes),
            KV_OPT_NUM(T, "compaction.full_history_ts_low", compaction.full_history_ts_low),
            KV_OPT_NUM(T, "compaction.universal.size_ratio", compaction.universal.size_ratio),
            KV_OPT_NUM(T, "compaction.universal.min_merge_width", compaction.universal.min_merge_width),
            KV_OPT_NUM(T, "compaction.universal.max_merge_width", compaction.universal.max_merge_width),
            KV_OPT_NUM(T, "compaction.universal.max_size_amplification_percent",
                       compaction.universal.max_size_amplification_percent),
            KV_OPT_NUM(T, "compaction.fifo.max_table_files_size", compaction.fifo.max_table_files_size),
            KV_OPT_NUM(T, "compaction.fifo.ttl_seconds", compaction.fifo.ttl_seconds),
            KV_OPT_BOOL(T, "compaction.fifo.allow_compaction", compaction.fifo.allow_compaction),
            KV_OPT_NUM(T, "compaction.max_concurrent_compactions", compaction.max_concurrent_compactions),
            KV_OPT_BOOL(T, "blob.enable", blob.enable),
            KV_OPT_NUM(T, "blob.min_blob_size", blob.min_blob_size),
            KV_OPT_ENUM(T, "blob.compression", blob.compression, CompressionText, ParseCompression),
            KV_OPT_DOUBLE(T, "blob.gc_age_cutoff", blob.gc_age_cutoff),
            KV_OPT_DOUBLE(T, "blob.gc_force_threshold", blob.gc_force_threshold),
    };
    f.push_back(Field<T>{"compaction.compression_per_level",
                         [](const T& o) {
                             std::string s;
                             for (auto c : o.compaction.compression_per_level) {
                                 if (!s.empty()) s += ',';
                                 s += detail::CompressionText(c);
                             }
                             return s;
                         },
                         [](T& o, std::string_view v) {
                             o.compaction.compression_per_level.clear();
                             while (!v.empty()) {
                                 const size_t comma = v.find(',');
                                 o.compaction.compression_per_level.push_back(detail::ParseCompression(
                                         "compaction.compression_per_level", v.substr(0, comma)));
                                 v = comma == std::string_view::npos ? std::string_view{} : v.substr(comma + 1);
                             }
                         }});
    f.push_back(Field<T>{"compaction.bottommost_compression",
                         [](const T& o) {
                             return o.compaction.bottommost_compression
                                            ? detail::CompressionText(*o.compaction.bottommost_compression)
                                            : std::string();
                         },
                         [](T& o, std::string_view v) {
                             if (v.empty()) {
                                 o.compaction.bottommost_compression.reset();
                             } else {
                                 o.compaction.bottommost_compression =
                                         detail::ParseCompression("compaction.bottommost_compression", v);
                             }
                         }});
    return f;
}

// Database-wide settings (Options minus the column family part).
inline std::vector<Field<Options>> DbFields() {
    using O = Options;
    return {
            // The key order by name: the built-in ones load back, a custom
            // one leaves the default, so Open reports the mismatch until the
            // program sets it again.
            Field<O>{"comparator",
                     [](const O& o) {
                         return std::string((o.comparator ? o.comparator : sstable::BytewiseComparator())->Name());
                     },
                     [](O& o, std::string_view v) {
                         for (const sstable::Comparator* c :
                              {sstable::BytewiseComparator(), sstable::ReverseBytewiseComparator()}) {
                             if (v == c->Name()) o.comparator = c;
                         }
                     }},
            KV_OPT_BOOL(O, "create_if_missing", create_if_missing),
            KV_OPT_BOOL(O, "error_if_exists", error_if_exists),
            KV_OPT_BOOL(O, "create_missing_column_families", create_missing_column_families),
            KV_OPT_NUM(O, "max_manifest_file_size", max_manifest_file_size),
            KV_OPT_NUM(O, "block_cache_size", block_cache_size),
            KV_OPT_DOUBLE(O, "block_cache_high_priority_ratio", block_cache_high_priority_ratio),
            KV_OPT_NUM(O, "secondary_cache_size", secondary_cache_size),
            KV_OPT_ENUM(O, "secondary_cache_compression", secondary_cache_compression, CompressionText,
                        ParseCompression),
            KV_OPT_NUM(O, "max_open_files", max_open_files),
            KV_OPT_NUM(O, "compaction_readahead_size", compaction_readahead_size),
            KV_OPT_ENUM(O, "wal_compression", wal_compression, CompressionText, ParseCompression),
            KV_OPT_NUM(O, "db_write_buffer_size", db_write_buffer_size),
            KV_OPT_BOOL(O, "use_background_thread", use_background_thread),
            KV_OPT_NUM(O, "max_background_compactions", max_background_compactions),
            KV_OPT_NUM(O, "max_subcompactions", max_subcompactions),
            KV_OPT_MS(O, "periodic_work_interval", periodic_work_interval),
            KV_OPT_NUM(O, "max_auto_resume_attempts", max_auto_resume_attempts),
            KV_OPT_MS(O, "auto_resume_interval", auto_resume_interval),
            KV_OPT_NUM(O, "max_immutable_memtables", max_immutable_memtables),
            KV_OPT_NUM(O, "level0_slowdown_writes_trigger", level0_slowdown_writes_trigger),
            KV_OPT_NUM(O, "level0_stop_writes_trigger", level0_stop_writes_trigger),
            KV_OPT_BOOL(O, "paranoid_checks", paranoid_checks),
            KV_OPT_BOOL(O, "file_checksums", file_checksums),
            KV_OPT_BOOL(O, "enable_latency_stats", enable_latency_stats),
            KV_OPT_NUM(O, "table_options.block_size", table_options.block_size),
            KV_OPT_NUM(O, "table_options.block_restart_interval", table_options.block_restart_interval),
            KV_OPT_BOOL(O, "table_options.data_block_hash_index", table_options.data_block_hash_index),
            KV_OPT_DOUBLE(O, "table_options.data_block_hash_util_ratio", table_options.data_block_hash_util_ratio),
            KV_OPT_NUM(O, "table_options.bloom_bits_per_key", table_options.bloom_bits_per_key),
            KV_OPT_ENUM(O, "table_options.filter_type", table_options.filter_type, FilterText, ParseFilter),
            KV_OPT_NUM(O, "table_options.index_partition_size", table_options.index_partition_size),
            KV_OPT_BOOL(O, "table_options.partition_filters", table_options.partition_filters),
            KV_OPT_BOOL(O, "table_options.verify_checksums", table_options.verify_checksums),
            KV_OPT_NUM(O, "table_options.max_auto_readahead_size", table_options.max_auto_readahead_size),
            KV_OPT_BOOL(O, "table_options.sync", table_options.sync),
            KV_OPT_ENUM(O, "table_options.compression", table_options.compression, CompressionText, ParseCompression),
            KV_OPT_NUM(O, "table_options.zstd_level", table_options.zstd_level),
            KV_OPT_NUM(O, "table_options.zstd_dict_bytes", table_options.zstd_dict_bytes),
            KV_OPT_NUM(O, "table_options.zstd_max_train_bytes", table_options.zstd_max_train_bytes),
            KV_OPT_BOOL(O, "table_options.whole_key_filtering", table_options.whole_key_filtering),
    };
}

#undef KV_OPT_NUM
#undef KV_OPT_DOUBLE
#undef KV_OPT_BOOL
#undef KV_OPT_MS
#undef KV_OPT_ENUM

// `column_families` are the non-default ones; the default column family's
// settings come from `db`.
inline std::string Serialize(const Options& db, const std::vector<ColumnFamilyDescriptor>& column_families) {
    std::string out = "# kvstore options: written when the database opens and when its options change\n";
    out += "[DBOptions]\n";
    for (const auto& f : DbFields()) out += std::string(f.name) + "=" + f.get(db) + "\n";
    out += "\n[CFOptions \"default\"]\n";
    for (const auto& f : ColumnFamilyFields<Options>()) out += std::string(f.name) + "=" + f.get(db) + "\n";
    for (const auto& cf : column_families) {
        out += "\n[CFOptions \"" + cf.name + "\"]\n";
        for (const auto& f : ColumnFamilyFields<ColumnFamilyOptions>()) {
            out += std::string(f.name) + "=" + f.get(cf.options) + "\n";
        }
    }
    return out;
}

inline LoadedOptions Parse(std::string_view text) {
    LoadedOptions result;
    const auto db_fields = DbFields();
    const auto default_fields = ColumnFamilyFields<Options>();
    const auto cf_fields = ColumnFamilyFields<ColumnFamilyOptions>();
    enum class Section { kNone, kDb, kDefault, kFamily } section = Section::kNone;
    size_t line_no = 0;
    while (!text.empty()) {
        const size_t nl = text.find('\n');
        std::string_view line = text.substr(0, nl);
        text = nl == std::string_view::npos ? std::string_view{} : text.substr(nl + 1);
        ++line_no;
        if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
        if (line.empty() || line.front() == '#') continue;
        if (line.front() == '[') {
            if (line == "[DBOptions]") {
                section = Section::kDb;
            } else if (line.starts_with("[CFOptions \"") && line.ends_with("\"]")) {
                const std::string name(line.substr(12, line.size() - 14));
                if (name == kDefaultColumnFamilyName) {
                    section = Section::kDefault;
                } else {
                    result.column_families.push_back({name, ColumnFamilyOptions{}});
                    section = Section::kFamily;
                }
            } else {
                throw std::invalid_argument("options file: bad section at line " + std::to_string(line_no));
            }
            continue;
        }
        const size_t eq = line.find('=');
        if (eq == std::string_view::npos || section == Section::kNone) {
            throw std::invalid_argument("options file: bad line " + std::to_string(line_no));
        }
        const std::string_view key = line.substr(0, eq);
        const std::string_view value = line.substr(eq + 1);
        bool known = false;
        auto apply = [&](auto& fields, auto& target) {
            for (const auto& f : fields) {
                if (key == f.name) {
                    f.set(target, value);
                    known = true;
                    return;
                }
            }
        };
        switch (section) {
            case Section::kDb: apply(db_fields, result.options); break;
            case Section::kDefault: apply(default_fields, result.options); break;
            case Section::kFamily: apply(cf_fields, result.column_families.back().options); break;
            case Section::kNone: break;
        }
        if (!known) result.unknown_keys.emplace_back(key);
    }
    return result;
}

}  // namespace options_file
