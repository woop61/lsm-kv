# Builds examples/basic.cpp against an installed kvstore, to check that
# `cmake --install` produces a usable package:
#
#   cmake -S . -B build && cmake --build build && cmake --install build --prefix /tmp/kv
#   cmake -S examples/consumer -B build-consumer -DCMAKE_PREFIX_PATH=/tmp/kv
#   cmake --build build-consumer && ./build-consumer/consumer
cmake_minimum_required(VERSION 3.20)
project(kvstore_consumer LANGUAGES CXX)

find_package(kvstore 0.2 REQUIRED)

add_executable(consumer ../basic.cpp)
target_link_libraries(consumer PRIVATE kvstore::kvstore)
