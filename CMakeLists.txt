cmake_minimum_required(VERSION 3.16)
project(kvstore LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(KV_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(KV_TSAN "Build with ThreadSanitizer" OFF)
if(KV_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
elseif(KV_TSAN)
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
  add_link_options(-fsanitize=thread)
endif()

find_package(Threads REQUIRED)

add_library(kvcore
  src/util/crc32.cpp
  src/storage/bloom.cpp
  src/storage/wal.cpp
  src/storage/sstable.cpp
  src/storage/merge.cpp
  src/storage/engine.cpp
  src/raft/message.cpp
  src/raft/storage.cpp
  src/raft/raft.cpp
  src/net/socket.cpp
  src/server/command.cpp
  src/server/node.cpp
)
target_include_directories(kvcore PUBLIC src)
target_compile_options(kvcore PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(kvcore PUBLIC Threads::Threads)

add_executable(kvnode src/server/main.cpp)
target_link_libraries(kvnode PRIVATE kvcore)

add_executable(kvbench tools/kvbench.cpp)
target_link_libraries(kvbench PRIVATE kvcore)

# ---------------------------------------------------------------- tests
enable_testing()
# Sanitizer builds compile GoogleTest from source: a prebuilt, uninstrumented
# gtest triggers false container-overflow reports in AddressSanitizer.
if(NOT KV_SANITIZE AND NOT KV_TSAN)
  find_package(GTest QUIET)
endif()
if(NOT GTest_FOUND)
  include(FetchContent)
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
endif()
include(GoogleTest)

add_executable(kv_tests
  tests/skiplist_test.cpp
  tests/bloom_test.cpp
  tests/wal_test.cpp
  tests/sstable_test.cpp
  tests/engine_test.cpp
  tests/raft_test.cpp
  tests/command_test.cpp
)
target_link_libraries(kv_tests PRIVATE kvcore GTest::gtest_main)
gtest_discover_tests(kv_tests DISCOVERY_TIMEOUT 30)

find_package(Python3 COMPONENTS Interpreter)
if(Python3_FOUND)
  add_test(NAME cluster_integration
           COMMAND ${Python3_EXECUTABLE} ${CMAKE_SOURCE_DIR}/tests/cluster_test.py $<TARGET_FILE:kvnode>)
  set_tests_properties(cluster_integration PROPERTIES TIMEOUT 180)
  add_test(NAME hostile_network
           COMMAND ${Python3_EXECUTABLE} ${CMAKE_SOURCE_DIR}/tests/hostile_test.py $<TARGET_FILE:kvnode>)
  set_tests_properties(hostile_network PROPERTIES TIMEOUT 120)
endif()
