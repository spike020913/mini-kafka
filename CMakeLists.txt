# mini-kafka. Dependencies are resolved via pkg-config so the same file works
# with Homebrew (macOS) and apt (Debian/Ubuntu). See README for setup.
cmake_minimum_required(VERSION 3.16)
project(minikafka CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()
add_compile_options(-Wall -Wextra)

find_package(PkgConfig REQUIRED)
pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)
pkg_check_modules(PROTOBUF REQUIRED IMPORTED_TARGET protobuf)
pkg_check_modules(HIREDIS REQUIRED IMPORTED_TARGET hiredis)
find_program(PROTOC protoc REQUIRED)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

# ---- protobuf/gRPC code generation ----
set(GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${GEN_DIR})
set(PROTO ${CMAKE_CURRENT_SOURCE_DIR}/proto/minikafka.proto)
set(GEN_SRCS ${GEN_DIR}/minikafka.pb.cc ${GEN_DIR}/minikafka.grpc.pb.cc)
add_custom_command(
  OUTPUT ${GEN_SRCS} ${GEN_DIR}/minikafka.pb.h ${GEN_DIR}/minikafka.grpc.pb.h
  COMMAND ${PROTOC}
          -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
          --cpp_out=${GEN_DIR}
          --grpc_out=${GEN_DIR}
          --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
          ${PROTO}
  DEPENDS ${PROTO}
  COMMENT "Generating protobuf/gRPC stubs")

add_library(mk_proto STATIC ${GEN_SRCS})
target_include_directories(mk_proto PUBLIC ${GEN_DIR})
target_link_libraries(mk_proto PUBLIC PkgConfig::GRPCPP PkgConfig::PROTOBUF)

# ---- dependency-free core (also used by unit tests) ----
add_library(mk_core STATIC src/commit_log.cc src/partition.cc)
target_include_directories(mk_core PUBLIC src)

# ---- broker ----
add_executable(minikafka_broker
  src/main.cc src/service.cc src/cluster.cc src/coordinator.cc src/redis_client.cc)
target_link_libraries(minikafka_broker mk_core mk_proto PkgConfig::HIREDIS pthread)

# ---- benchmark producer (pipelined, bounded in-flight window) ----
add_executable(mk_bench bench/bench_producer.cc)
target_include_directories(mk_bench PRIVATE src)
target_link_libraries(mk_bench mk_proto pthread)

# ---- unit tests (no gRPC/Redis needed) ----
add_executable(mk_unit_tests tests/cpp/test_core.cc)
target_link_libraries(mk_unit_tests mk_core)

enable_testing()
add_test(NAME unit COMMAND mk_unit_tests)
