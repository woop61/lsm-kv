#pragma once

// The files a database directory holds, by name (see the layout in db.hpp).
// Shared by the DB itself and the admin functions (repair, destroy).

#include "engine/manifest.hpp"

#include <charconv>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

namespace dbfiles {

inline constexpr std::string_view kLockFileName = "LOCK";
inline constexpr std::string_view kLogSuffix = ".log";

enum class FileType { kLog, kTable, kTableTemp, kManifest, kCurrent, kCurrentTemp, kLock, kBlob };

struct ParsedFileName {
    FileType type;
    uint64_t number{0};
};

inline std::optional<uint64_t> ParseNumber(std::string_view digits) {
    if (digits.empty()) {
        return std::nullopt;
    }
    uint64_t number = 0;
    auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), number);
    if (ec != std::errc{} || ptr != digits.data() + digits.size()) {
        return std::nullopt;
    }
    return number;
}

// Recognizes the files the DB owns. Anything else in the directory is left
// alone.
inline std::optional<ParsedFileName> ParseFileName(std::string_view name) {
    if (name == kLockFileName) return ParsedFileName{FileType::kLock};
    if (name == manifest::kCurrentFileName) return ParsedFileName{FileType::kCurrent};
    if (name == "CURRENT.tmp") return ParsedFileName{FileType::kCurrentTemp};
    if (auto n = manifest::ParseManifestName(name)) return ParsedFileName{FileType::kManifest, *n};
    auto with_suffix = [&](std::string_view suffix, FileType type) -> std::optional<ParsedFileName> {
        if (!name.ends_with(suffix)) return std::nullopt;
        if (auto n = ParseNumber(name.substr(0, name.size() - suffix.size()))) {
            return ParsedFileName{type, *n};
        }
        return std::nullopt;
    };
    if (auto f = with_suffix(kLogSuffix, FileType::kLog)) return f;
    if (auto f = with_suffix(".sst", FileType::kTable)) return f;
    if (auto f = with_suffix(".sst.tmp", FileType::kTableTemp)) return f;
    if (auto f = with_suffix(".blob", FileType::kBlob)) return f;
    return std::nullopt;
}

inline std::vector<std::pair<ParsedFileName, std::filesystem::path>> ListDbFiles(const std::filesystem::path& dir) {
    std::vector<std::pair<ParsedFileName, std::filesystem::path>> out;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        if (auto parsed = ParseFileName(entry.path().filename().string())) {
            out.emplace_back(*parsed, entry.path());
        }
    }
    return out;
}

}  // namespace dbfiles
