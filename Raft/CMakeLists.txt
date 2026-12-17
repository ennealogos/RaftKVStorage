# ============================================================
# Raft 核心（2A 选举 + 2B 日志复制/提交）
# ============================================================
add_library(raft_core STATIC src/Raft.cc src/FilePersister.cc)
target_include_directories(raft_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(raft_core PUBLIC pthread)

add_executable(raft2aTest tests/raft2aTest.cpp)
target_include_directories(raft2aTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/tests
)
target_link_libraries(raft2aTest PRIVATE raft_core pthread)
target_compile_options(raft2aTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2aTest COMMAND raft2aTest)

add_executable(raft2bTest tests/raft2bTest.cpp)
target_include_directories(raft2bTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/tests
)
target_link_libraries(raft2bTest PRIVATE raft_core pthread)
target_compile_options(raft2bTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2bTest COMMAND raft2bTest)

add_executable(raft2cTest tests/raft2cTest.cpp)
target_include_directories(raft2cTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/tests
)
target_link_libraries(raft2cTest PRIVATE raft_core pthread)
target_compile_options(raft2cTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2cTest COMMAND raft2cTest)

add_executable(raft2dTest tests/raft2dTest.cpp)
target_include_directories(raft2dTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/tests
)
target_link_libraries(raft2dTest PRIVATE raft_core pthread)
target_compile_options(raft2dTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2dTest COMMAND raft2dTest)

# KV 状态机只依赖共识核心、存储和生成的协议，不需要启动网络服务。
add_library(raft_kv STATIC src/kv/KvServer.cc)
target_link_libraries(raft_kv PUBLIC raft_core storage rpc_proto)
target_compile_options(raft_kv PRIVATE -Wall -Wextra -Wpedantic)

add_executable(kvServerTest tests/kvServerTest.cpp)
target_link_libraries(kvServerTest PRIVATE raft_kv)
target_compile_options(kvServerTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME kvServerTest COMMAND kvServerTest)
set_tests_properties(kvServerTest PROPERTIES TIMEOUT 15)

if(NOT RAFTKV_WITH_NETLIB)
    return()
endif()

# ============================================================
# Raft 的 RPC 适配层（依赖 rpc / rpc_proto）
# 保持 raft_core 不依赖网络
# ============================================================
add_library(raft_rpc STATIC
    src/RaftService.cc
    src/RaftRpcTransport.cc)

target_include_directories(raft_rpc PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include)

target_link_libraries(raft_rpc PUBLIC
    raft_core
    rpc
    rpc_proto
    protobuf::libprotobuf
    pthread)

target_compile_options(raft_rpc PRIVATE -Wall -Wextra -Wpedantic)

# 7.1 通过真实 TCP RPC 验证三节点选举、复制和换主
add_executable(raftRpcIntegrationTest tests/raftRpcIntegrationTest.cpp)
target_link_libraries(raftRpcIntegrationTest PRIVATE raft_rpc)
target_compile_options(raftRpcIntegrationTest PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME raftRpcIntegrationTest COMMAND raftRpcIntegrationTest)
set_tests_properties(raftRpcIntegrationTest PROPERTIES TIMEOUT 35)
