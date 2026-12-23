add_subdirectory(tests)

# ============================================================
# Raft 核心
# ============================================================
add_library(raft_core STATIC src/Raft.cc src/FilePersister.cc)
target_include_directories(raft_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(raft_core PUBLIC pthread)

# KV 状态机只依赖共识核心、存储和生成的协议，不需要启动网络服务。
add_library(raft_kv STATIC src/kv/KvServer.cc)
target_link_libraries(raft_kv PUBLIC raft_core storage rpc_proto)
target_compile_options(raft_kv PRIVATE -Wall -Wextra -Wpedantic)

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

add_library(kv_client STATIC src/kv/ClusterConfig.cc src/kv/Clerk.cc)
target_include_directories(kv_client PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(kv_client PUBLIC rpc)
target_compile_options(kv_client PRIVATE -Wall -Wextra -Wpedantic)

add_executable(kvNode apps/kvNode.cpp)
target_link_libraries(kvNode PRIVATE raft_rpc raft_kv kv_client)
target_compile_options(kvNode PRIVATE -Wall -Wextra -Wpedantic)

add_executable(kvctl apps/kvctl.cpp)
target_link_libraries(kvctl PRIVATE kv_client)
target_compile_options(kvctl PRIVATE -Wall -Wextra -Wpedantic)
