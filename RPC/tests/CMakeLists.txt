add_executable(protoSmokeTest protoSmokeTest.cpp)
target_link_libraries(protoSmokeTest PRIVATE rpc_proto)
add_test(NAME protoSmokeTest COMMAND protoSmokeTest)

add_executable(rpcCodecTest rpcCodecTest.cpp)
target_link_libraries(rpcCodecTest PRIVATE rpc)

# 集成测试用的 proto
protobuf_generate_cpp(RPC_TEST_SRCS RPC_TEST_HDRS
    ${CMAKE_CURRENT_SOURCE_DIR}/rpc_echo.proto)

add_library(rpc_test_proto STATIC ${RPC_TEST_SRCS} ${RPC_TEST_HDRS})
target_include_directories(rpc_test_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries(rpc_test_proto PUBLIC protobuf::libprotobuf)

add_executable(rpcIntegrationTest rpcIntegrationTest.cpp)
target_link_libraries(rpcIntegrationTest PRIVATE
    rpc rpc_test_proto netlib protobuf::libprotobuf pthread)

# 独立进程 Echo server：供跨进程 / 重连测试启动
add_executable(rpcEchoServer rpcEchoServer.cpp)
target_link_libraries(rpcEchoServer PRIVATE
    rpc rpc_test_proto netlib protobuf::libprotobuf pthread)

# 跨进程验收：父进程启动独立 server，连续 10000 次调用 + 1MB 消息
add_executable(rpcCrossProcessTest rpcCrossProcessTest.cpp)
target_link_libraries(rpcCrossProcessTest PRIVATE
    rpc rpc_test_proto netlib protobuf::libprotobuf pthread)
add_dependencies(rpcCrossProcessTest rpcEchoServer)

# 断线重连验收：杀掉 server，再在同一端口重启，复用同一个 RpcChannel
add_executable(rpcReconnectTest rpcReconnectTest.cpp)
target_link_libraries(rpcReconnectTest PRIVATE
    rpc rpc_test_proto netlib protobuf::libprotobuf pthread)
add_dependencies(rpcReconnectTest rpcEchoServer)

add_test(NAME rpcCodecTest COMMAND rpcCodecTest)
add_test(NAME rpcIntegrationTest COMMAND rpcIntegrationTest)
add_test(NAME rpcCrossProcessTest
    COMMAND rpcCrossProcessTest $<TARGET_FILE:rpcEchoServer>)
add_test(NAME rpcReconnectTest
    COMMAND rpcReconnectTest $<TARGET_FILE:rpcEchoServer>)

set_tests_properties(rpcCrossProcessTest PROPERTIES TIMEOUT 90)
set_tests_properties(rpcReconnectTest PROPERTIES TIMEOUT 90)