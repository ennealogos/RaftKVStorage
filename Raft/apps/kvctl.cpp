#include "kv/Clerk.h"
#include "Logger.h"

#include <csignal>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace {
const char* name(Clerk::Code code) {
    switch (code) {
        case Clerk::Code::Ok: return "OK";
        case Clerk::Code::NotFound: return "NOT_FOUND";
        case Clerk::Code::Timeout: return "TIMEOUT";
        case Clerk::Code::PendingWrite: return "PENDING_WRITE";
        case Clerk::Code::Invalid: return "INVALID";
        case Clerk::Code::Internal: return "INTERNAL";
    }
    return "UNKNOWN";
}

// 调用 Clerk::status() ，向集群中的几点逐个发送 Status RPC，并打印成功获取的节点状态
void printStatus(Clerk& clerk) {
    for (const auto& s : clerk.status()) {
        std::cout << "{\"id\":" << s.id()                   // 节点编号
                  << ",\"term\":" << s.term()               // 当前任期
                  << ",\"leader\":" << s.leader()           // 当前节点认为的 Leader
                  << ",\"is_leader\":" << s.is_leader()     // 当前节点自己是否为 Leader
                  << ",\"last\":" << s.last_index()         // 最后一条日志的索引
                  << ",\"commit\":" << s.commit()           // 已提交的日志索引
                  << ",\"applied\":" << s.applied()         // 已应用的日志索引
                  << ",\"snapshot\":" << s.snapshot()       // 快照覆盖的日志索引
                  << ",\"written_bytes\":" << s.written_bytes() // 持久化写入的字节数
                  << ",\"fsyncs\":" << s.fsyncs()           // 文件同步次数
                  << ",\"snapshot_bytes\":" << s.received_snapshot_bytes() << "}\n"; // 接收的快照字节数
    }
}


// 根据给出的方法名和参数个数解析用户命令，并调用具体的 C++ 函数
Clerk::Result invoke(Clerk& client, const std::vector<std::string>& args) {
    if (args.size() == 1 && args[0] == "retry") return client.retryPending();
    if (args.size() == 2 && args[0] == "get") return client.get(args[1]);
    if (args.size() == 3 && args[0] == "put") return client.put(args[1], args[2]);
    if (args.size() == 3 && args[0] == "append") return client.append(args[1], args[2]);
    throw std::invalid_argument("expected get KEY, put KEY VALUE, append KEY VALUE or retry");
}

// 压测和历史检查复用同一客户端进程，按行收命令。值用十六进制返回，避免二进制破坏分帧。
void session(Clerk& client) {
    using Clock = std::chrono::steady_clock;
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream input(line);
        std::vector<std::string> args;
        std::string part;
        while (input >> std::quoted(part)) args.push_back(part);
        auto start = Clock::now();
        auto r = invoke(client, args);
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start);

        std::cout << "{\"code\":\"" << name(r.code) // 请求执行结果
                  << "\",\"client\":\"" << client.clientId() // 客户端 UUID
                  << "\",\"seq\":" << r.requestId // 请求序号
                  << ",\"attempts\":" << r.attempts // RPC 尝试次数
                  << ",\"node\":" << r.node //最后尝试的节点
                  << ",\"us\":" << us.count() // 本次操作耗时，单位为微秒
                  << ",\"hex\":\""; // 将返回值编码为十六进制
        constexpr char digits[] = "0123456789abcdef";
        for (unsigned char c : r.value) std::cout << digits[c >> 4] << digits[c & 15];
        std::cout << "\"}" << std::endl;
    }
}
}

/*
命令行客户端
使用方法：kvctl config/local.conf op argu...
*/
int main(int argc, char** argv) try {
    if (argc < 3) {
        std::cerr << "usage: kvctl CONFIG status|get KEY|put KEY VALUE|append KEY VALUE|session [MS]\n";
        return 2;
    }
    setLogLevel(FATAL);
    std::signal(SIGPIPE, SIG_IGN);
    std::string op = argv[2];
    // 读取集群配置（获得所有节点的地址信息）
    auto nodes = readCluster(argv[1]);
    // 创建客户端对象
    Clerk clerk(nodes, Clerk::Timeout(op == "session" && argc == 4 ? std::stoi(argv[3]) : 8000));
    // 根据用户命令执行对应的操作
    if (op == "status") {
        printStatus(clerk);
    } else if (op == "session") {
        session(clerk);
    } else {
        auto r = invoke(clerk, {argv + 2, argv + argc});
        if (r.code != Clerk::Code::Ok) {
            std::cerr << name(r.code) << " client=" << clerk.clientId() << " seq=" << r.requestId << '\n';
            return 1;
        }
        std::cout << (op == "get" ? r.value : "OK") << '\n';
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << "kvctl: " << e.what() << '\n';
    return 2;
}
