cmake_minimum_required(VERSION 3.20)
project(KVStore VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion)
endif()

option(ENABLE_ASAN "Enable Address/Undefined Sanitizer" OFF)
option(ENABLE_TSAN "Enable Thread Sanitizer" OFF)

if(ENABLE_ASAN)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
elseif(ENABLE_TSAN)
    add_compile_options(-fsanitize=thread)
    add_link_options(-fsanitize=thread)
endif()

include(FetchContent)
FetchContent_Declare(
        googletest
        GIT_REPOSITORY https://github.com/google/googletest.git
        GIT_TAG        v1.14.0
)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

# Core library
add_library(kvstore_core STATIC
        src/engine/db.cpp
)
target_include_directories(kvstore_core
        PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
find_package(Threads REQUIRED)
target_link_libraries(kvstore_core PUBLIC Threads::Threads)

enable_testing()
add_executable(unit_tests
        tests/test_smoke.cpp
        tests/test_skiplist.cpp
        tests/test_memtable.cpp
        tests/test_wal.cpp
        tests/test_coding.cpp
        tests/test_bloom_filter.cpp
        tests/test_internal_key_format.cpp
        tests/test_block.cpp
        tests/test_sstable.cpp
        tests/test_flush.cpp
        tests/test_db.cpp
        tests/test_manifest.cpp
        tests/test_db_recovery.cpp
        tests/test_compaction.cpp
        tests/test_db_compaction.cpp
        tests/test_iterators.cpp
        tests/test_db_iterator.cpp
        tests/test_db_background.cpp
)
target_link_libraries(unit_tests PRIVATE kvstore_core GTest::gtest_main)
target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)

include(GoogleTest)
gtest_discover_tests(unit_tests)