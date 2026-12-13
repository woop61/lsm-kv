#pragma once

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <string>

#include "engine/posix_io.hpp"

// A fresh directory per test, named after the test plus pid and a counter so
// parallel ctest runs and repeated tests never share files. Removed on
// destruction.
class ScopedTempDir {
public:
    ScopedTempDir() {
        static std::atomic<unsigned> counter{0};
        const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
        std::string name = "lsm_kv_test";
        if (info != nullptr) {
            name += std::string("_") + info->test_suite_name() + "_" + info->name();
        }
        for (char& c : name) {
            if (c == '/') c = '_';
        }
        name += "_" + std::to_string(io::ProcessId()) + "_" + std::to_string(counter++);
        path_ = std::filesystem::temp_directory_path() / name;
        std::filesystem::remove_all(path_);
        std::filesystem::create_directories(path_);
    }

    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    ScopedTempDir(const ScopedTempDir&) = delete;
    ScopedTempDir& operator=(const ScopedTempDir&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
};
