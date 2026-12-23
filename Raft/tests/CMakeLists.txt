# ============================================================
# Raft 2A 选举
add_executable(raft2aTest raft2aTest.cpp)
target_include_directories(raft2aTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
target_link_libraries(raft2aTest PRIVATE raft_core pthread)
target_compile_options(raft2aTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(
    NAME raft2aTest # 该测试的名称
    COMMAND raft2aTest # 测试执行的可执行程序
)

# ============================================================
# Raft 2B 日志复制

add_executable(raft2bTest raft2bTest.cpp)
target_include_directories(raft2bTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
target_link_libraries(raft2bTest PRIVATE raft_core pthread)
target_compile_options(raft2bTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2bTest COMMAND raft2bTest)

# ============================================================
# Raft 2C
add_executable(raft2cTest raft2cTest.cpp)
target_include_directories(raft2cTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
target_link_libraries(raft2cTest PRIVATE raft_core pthread)
target_compile_options(raft2cTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2cTest COMMAND raft2cTest)

# ============================================================
# Raft 2D
add_executable(raft2dTest raft2dTest.cpp)
target_include_directories(raft2dTest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
)
target_link_libraries(raft2dTest PRIVATE raft_core pthread)
target_compile_options(raft2dTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME raft2dTest COMMAND raft2dTest)

# ============================================================
# KV 状态机测试
add_executable(kvServerTest kvServerTest.cpp)
target_link_libraries(kvServerTest PRIVATE raft_kv)
target_compile_options(kvServerTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME kvServerTest COMMAND kvServerTest)
set_tests_properties(kvServerTest PROPERTIES TIMEOUT 15)

find_package(Python3 3.9 REQUIRED COMPONENTS Interpreter)
add_test(NAME historyCheckerTest
    COMMAND ${Python3_EXECUTABLE} ${PROJECT_SOURCE_DIR}/tools/history.py)

if(NOT RAFTKV_WITH_NETLIB)
    return()
endif()

# ============================================================
# 真实 TCP 下的 RPC 验证三节点选举、复制和换主
add_executable(raftRpcIntegrationTest raftRpcIntegrationTest.cpp)
target_link_libraries(raftRpcIntegrationTest PRIVATE raft_rpc)
target_compile_options(raftRpcIntegrationTest PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME raftRpcIntegrationTest COMMAND raftRpcIntegrationTest)
set_tests_properties(raftRpcIntegrationTest PROPERTIES TIMEOUT 35)


# ============================================================
# kv 客户端测试
add_test(NAME kvClusterTest COMMAND ${Python3_EXECUTABLE}
    ${PROJECT_SOURCE_DIR}/tools/fault_test.py
    --bin $<TARGET_FILE_DIR:kvNode> --out ${CMAKE_CURRENT_BINARY_DIR}/history)
set_tests_properties(kvClusterTest PROPERTIES TIMEOUT 80)