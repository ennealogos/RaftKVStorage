cmake_minimum_required(VERSION 3.22)
project(RaftKVStorage CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

enable_testing() # 启用 CTest

find_package(Protobuf REQUIRED)

# 网络库（Reactor 模式）
option(RAFTKV_WITH_NETLIB "Build TCP RPC libraries and integration tests" ON)
if(RAFTKV_WITH_NETLIB)
    add_subdirectory(NetLib)
endif()

# RPC 框架与协议
add_subdirectory(RPC)

# 跳表与状态机存储
add_subdirectory(Storage)

# Raft 核心
add_subdirectory(Raft)

# 本地参考实现（reference/ 被 .gitignore 忽略；不存在时自动跳过）
# if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/reference/rpc_framework/CMakeLists.txt)
#     add_subdirectory(reference/rpc_framework)
# endif()
