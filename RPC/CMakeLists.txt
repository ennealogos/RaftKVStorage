# ============================================================
# RPC 模块
# proto 生成 + 编解码 + Provider/Channel + 测试
# ============================================================

set(PROTO_FILES
    ${CMAKE_CURRENT_SOURCE_DIR}/proto/raft.proto
    ${CMAKE_CURRENT_SOURCE_DIR}/proto/kv.proto
    ${CMAKE_CURRENT_SOURCE_DIR}/proto/RpcHeader.proto
)

# 生成 *.pb.cc/h 到 ${CMAKE_CURRENT_BINARY_DIR}
protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

add_library(rpc_proto STATIC ${PROTO_SRCS} ${PROTO_HDRS})

target_include_directories(rpc_proto
    PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
        ${Protobuf_INCLUDE_DIRS}
)

target_link_libraries(rpc_proto PUBLIC protobuf::libprotobuf)



if(NOT RAFTKV_WITH_NETLIB)
    return()
endif()

# ============================================================
# RPC 框架库
# ============================================================
add_library(rpc STATIC
    src/RpcCodec.cc
    src/RpcProvider.cc
    src/RpcChannel.cc)

target_include_directories(rpc
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_SOURCE_DIR}/NetLib/include
)

target_link_libraries(rpc PUBLIC rpc_proto netlib protobuf::libprotobuf pthread)

# ============================================================
# 测试
# ============================================================
add_subdirectory(tests)