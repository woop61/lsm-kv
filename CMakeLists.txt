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

# Optional block compression libraries. AUTO uses a library when it is
# installed; ON fails the configure step without it; OFF never uses it.
set(KVSTORE_WITH_SNAPPY AUTO CACHE STRING "Use snappy for block compression (AUTO, ON, OFF)")
set(KVSTORE_WITH_ZSTD AUTO CACHE STRING "Use zstd for block compression (AUTO, ON, OFF)")
set_property(CACHE KVSTORE_WITH_SNAPPY PROPERTY STRINGS AUTO ON OFF)
set_property(CACHE KVSTORE_WITH_ZSTD PROPERTY STRINGS AUTO ON OFF)

function(kvstore_optional_codec name mode header library define)
    if(mode STREQUAL "OFF")
        message(STATUS "${name}: disabled")
        return()
    endif()
    find_path(${name}_INCLUDE_DIR ${header})
    find_library(${name}_LIBRARY ${library})
    if(${name}_INCLUDE_DIR AND ${name}_LIBRARY)
        message(STATUS "${name}: ${${name}_LIBRARY}")
        target_include_directories(kvstore_core PUBLIC ${${name}_INCLUDE_DIR})
        target_link_libraries(kvstore_core PUBLIC ${${name}_LIBRARY})
        # PUBLIC: every translation unit must agree on which codecs exist.
        target_compile_definitions(kvstore_core PUBLIC ${define})
    elseif(mode STREQUAL "ON")
        message(FATAL_ERROR "${name} requested (KVSTORE_WITH_${name}=ON) but not found")
    else()
        message(STATUS "${name}: not found, building without it")
    endif()
endfunction()

kvstore_optional_codec(SNAPPY "${KVSTORE_WITH_SNAPPY}" snappy.h snappy KVSTORE_HAVE_SNAPPY)
kvstore_optional_codec(ZSTD "${KVSTORE_WITH_ZSTD}" zstd.h zstd KVSTORE_HAVE_ZSTD)

# Tools: randomized stress test (also the crash test's writer) and benchmark.
add_executable(db_stress tools/db_stress.cpp)
target_link_libraries(db_stress PRIVATE kvstore_core)
add_executable(db_bench tools/db_bench.cpp)
target_link_libraries(db_bench PRIVATE kvstore_core)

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
        tests/test_block_cache.cpp
        tests/test_compression.cpp
        tests/test_crash.cpp
        tests/test_table_cache.cpp
        tests/test_write_batch.cpp
        tests/test_disk_errors.cpp
)
target_link_libraries(unit_tests PRIVATE kvstore_core GTest::gtest_main)
target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests ${CMAKE_CURRENT_SOURCE_DIR}/tools)
# The crash test spawns db_stress as the writer process it kills.
add_dependencies(unit_tests db_stress)
target_compile_definitions(unit_tests PRIVATE KVSTORE_DB_STRESS_PATH="$<TARGET_FILE:db_stress>")

include(GoogleTest)
gtest_discover_tests(unit_tests)

# A short multi-threaded stress run (several reopens, all codecs) as a test.
add_test(NAME db_stress_short COMMAND db_stress --seconds=6 --rounds=3 --threads=4 --keys=4000 --seed=1)
