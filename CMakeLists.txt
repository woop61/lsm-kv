cmake_minimum_required(VERSION 3.20)
project(KVStore VERSION 0.2.0 LANGUAGES CXX)
include(GNUInstallDirs)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion)
elseif(MSVC)
    # /Zc:__cplusplus so __cplusplus is honest; /utf-8 for the sources.
    add_compile_options(/W3 /permissive- /Zc:__cplusplus /utf-8 /EHsc /bigobj)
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

# Tests, tools and examples are built by default only when this is the
# top-level project (not when pulled in with add_subdirectory/FetchContent).
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(KVSTORE_IS_TOP_LEVEL ON)
else()
    set(KVSTORE_IS_TOP_LEVEL OFF)
endif()
option(KVSTORE_BUILD_TESTS "Build the GoogleTest suite" ${KVSTORE_IS_TOP_LEVEL})
option(KVSTORE_BUILD_TOOLS "Build db_bench, db_stress and the examples" ${KVSTORE_IS_TOP_LEVEL})
option(KVSTORE_INSTALL "Generate install rules and a CMake package" ON)

# Core library. Consumers link kvstore::kvstore and include "engine/db.hpp".
add_library(kvstore_core STATIC
        src/engine/db.cpp
        src/engine/backup_engine.cpp
        src/engine/transaction.cpp
        src/engine/transaction_db.cpp
        src/engine/db_admin.cpp
)
add_library(kvstore::kvstore ALIAS kvstore_core)
set_target_properties(kvstore_core PROPERTIES OUTPUT_NAME kvstore EXPORT_NAME kvstore
        POSITION_INDEPENDENT_CODE ON)
target_compile_features(kvstore_core PUBLIC cxx_std_20)
target_include_directories(kvstore_core
        PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/kvstore>
)
find_package(Threads REQUIRED)
target_link_libraries(kvstore_core PUBLIC Threads::Threads)
if(WIN32)
    # <windows.h> without min/max macros; the CRT's POSIX names without warnings.
    target_compile_definitions(kvstore_core PUBLIC NOMINMAX WIN32_LEAN_AND_MEAN _CRT_SECURE_NO_WARNINGS
            _CRT_NONSTDC_NO_WARNINGS)
endif()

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

if(KVSTORE_BUILD_TOOLS)
    # Randomized stress test (also the crash test's writer), benchmark, example.
    add_executable(db_stress tools/db_stress.cpp)
    target_link_libraries(db_stress PRIVATE kvstore_core)
    add_executable(db_bench tools/db_bench.cpp)
    target_link_libraries(db_bench PRIVATE kvstore_core)
    add_executable(kv_tool tools/kv_tool.cpp)
    target_link_libraries(kv_tool PRIVATE kvstore_core)
    add_executable(example_basic examples/basic.cpp)
    target_link_libraries(example_basic PRIVATE kvstore_core)
endif()

if(KVSTORE_BUILD_TESTS)
    if(NOT KVSTORE_BUILD_TOOLS)
        message(FATAL_ERROR "KVSTORE_BUILD_TESTS needs KVSTORE_BUILD_TOOLS (the crash test runs db_stress)")
    endif()
    include(FetchContent)
    FetchContent_Declare(
            googletest
            GIT_REPOSITORY https://github.com/google/googletest.git
            GIT_TAG        v1.14.0
    )
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)  # MSVC: same runtime as the tests
    FetchContent_MakeAvailable(googletest)

    enable_testing()
    add_executable(unit_tests
            tests/test_smoke.cpp
            tests/test_skiplist.cpp
            tests/test_memtable.cpp
            tests/test_wal.cpp
            tests/test_coding.cpp
            tests/test_bloom_filter.cpp
            tests/test_ribbon_filter.cpp
            tests/test_partitioned_index.cpp
            tests/test_delete_files_in_range.cpp
            tests/test_wal_compression.cpp
            tests/test_level_sizing.cpp
            tests/test_readahead.cpp
            tests/test_compression_options.cpp
            tests/test_file_checksums.cpp
            tests/test_single_delete.cpp
            tests/test_deletion_compaction.cpp
            tests/test_wide_columns.cpp
            tests/test_iterator_refresh.cpp
            tests/test_memtable_bloom.cpp
            tests/test_change_feed.cpp
            tests/test_row_cache.cpp
            tests/test_block_hash_index.cpp
            tests/test_perf_context.cpp
            tests/test_db_paths.cpp
            tests/test_write_buffer_manager.cpp
            tests/test_compact_files.cpp
            tests/test_secondary_cache.cpp
            tests/test_internal_key_format.cpp
            tests/test_sst_file_manager.cpp
            tests/test_comparator.cpp
            tests/test_timestamps.cpp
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
            tests/test_fuzz_regression.cpp
            tests/test_observability.cpp
            tests/test_prefix_bloom.cpp
            tests/test_delete_range.cpp
            tests/test_merge.cpp
            tests/test_rate_limiter.cpp
            tests/test_checkpoint.cpp
            tests/test_parallel_compaction.cpp
            tests/test_transaction.cpp
            tests/test_ingest_repair.cpp
            tests/test_kv_tool.cpp
            tests/test_listeners.cpp
            tests/test_runtime_options.cpp
            tests/test_column_families.cpp
            tests/test_universal_compaction.cpp
            tests/test_fifo_compaction.cpp
            tests/test_blob.cpp
            tests/test_read_only_secondary.cpp
            tests/test_transaction_db.cpp
            tests/test_two_phase_commit.cpp
            tests/test_subcompactions.cpp
    )
    target_link_libraries(unit_tests PRIVATE kvstore_core GTest::gtest_main)
    target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests ${CMAKE_CURRENT_SOURCE_DIR}/tools
            ${CMAKE_CURRENT_SOURCE_DIR}/fuzz)
    target_compile_definitions(unit_tests PRIVATE KVSTORE_FUZZ_CORPUS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/fuzz/corpus")
    # The crash test spawns db_stress as the writer process it kills.
    add_dependencies(unit_tests db_stress kv_tool)
    target_compile_definitions(unit_tests PRIVATE KVSTORE_DB_STRESS_PATH="$<TARGET_FILE:db_stress>"
            KVSTORE_KV_TOOL_PATH="$<TARGET_FILE:kv_tool>")

    include(GoogleTest)
    gtest_discover_tests(unit_tests)

    # A short multi-threaded stress run (several reopens, all codecs) as a test.
    add_test(NAME db_stress_short COMMAND db_stress --seconds=6 --rounds=3 --threads=4 --keys=4000 --seed=1)
    add_test(NAME db_stress_timestamps COMMAND db_stress --mode=timestamps --seconds=6 --rounds=3 --threads=4 --keys=2000 --seed=3)
    add_test(NAME example_basic COMMAND example_basic ${CMAKE_CURRENT_BINARY_DIR}/example_basic_db)
endif()

if(KVSTORE_INSTALL)
    include(CMakePackageConfigHelpers)
    install(TARGETS kvstore_core EXPORT kvstoreTargets
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
    install(DIRECTORY src/engine src/table
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/kvstore
            FILES_MATCHING PATTERN "*.hpp")
    install(EXPORT kvstoreTargets NAMESPACE kvstore::
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/kvstore)
    configure_package_config_file(cmake/kvstoreConfig.cmake.in
            ${CMAKE_CURRENT_BINARY_DIR}/kvstoreConfig.cmake
            INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/kvstore)
    write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/kvstoreConfigVersion.cmake
            COMPATIBILITY SameMinorVersion)
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/kvstoreConfig.cmake
            ${CMAKE_CURRENT_BINARY_DIR}/kvstoreConfigVersion.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/kvstore)
endif()

# Fuzzers (clang only): one libFuzzer binary per target, plus a tool that
# writes the seed corpus. See fuzz/fuzz_targets.hpp.
option(KVSTORE_BUILD_FUZZERS "Build libFuzzer targets (requires clang)" OFF)
if(KVSTORE_BUILD_FUZZERS)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR "KVSTORE_BUILD_FUZZERS requires clang (libFuzzer)")
    endif()
    add_executable(fuzz_make_seed_corpus fuzz/make_seed_corpus.cpp)
    target_link_libraries(fuzz_make_seed_corpus PRIVATE kvstore_core)
    foreach(target wal table block manifest)
        add_executable(fuzz_${target} fuzz/fuzz_main.cpp)
        target_link_libraries(fuzz_${target} PRIVATE kvstore_core)
        target_compile_definitions(fuzz_${target} PRIVATE KVFUZZ_TARGET="${target}")
        target_compile_options(fuzz_${target} PRIVATE -fsanitize=fuzzer,address,undefined)
        target_link_options(fuzz_${target} PRIVATE -fsanitize=fuzzer,address,undefined)
    endforeach()
endif()
