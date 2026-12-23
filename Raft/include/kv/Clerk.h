#pragma once

#include "kv/ClusterConfig.h"
#include "kv.pb.h"

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

class RpcClients;

// 客户端对象
// 一个 Clerk 对应一个会话。不同会话可以并发，同一会话按序发起请求。
class Clerk {
public:
    // 请求的返回码
    enum class Code {
        Ok,             // 操作成功
        NotFound,       // 查询的 key 不存在
        Timeout,        // 整体请求超时
        PendingWrite,   // 上一次写请求尚未确认，拒绝新的读写请求
        Invalid,        // 操作无效，例如没有待重试请求却执行 retry
        Internal        // 收到了未被其他分支处理的异常业务响应
    };
    // 请求结果
    struct Result {
        Code code;
        std::string value;
        std::int64_t requestId;
        int attempts;
        int node;
    };
    using Timeout = std::chrono::milliseconds;

    /*
    构造客户端对象时会：
    1. 保存集群节点信息
    2. 生成当前客户端的唯一 UUID
    3. 保存请求超时时间
    4. 提取所有节点的 KV 端口
    5. 创建 RpcClients 对象，管理与各个节点通信的 RPC 通道。
    */
    explicit Clerk(std::vector<NodeAddress> nodes, Timeout timeout = Timeout(8000));
    ~Clerk();
    Clerk(const Clerk&) = delete;
    Clerk& operator=(const Clerk&) = delete;

    // 对外接口
    const std::string& clientId() const { return id_; }
    Result get(const std::string& key);
    Result put(const std::string& key, const std::string& value);
    Result append(const std::string& key, const std::string& value);
    // 超时写的结果未知。必须先用原请求号解决它，才能开始下一次操作。
    Result retryPending();
    // 向集群中所有节点逐个发送 RPC，获取节点状态
    std::vector<kvrpc::StatusReply> status();

private:
    // 内部请求处理逻辑
    // 根据用户提供的参数生成操作，交给 runLocked 发送并接收回复
    Result issue(kvrpc::Op::Kind kind, const std::string& key, const std::string& value);
    // 发送请求并接收回复
    Result runLocked();

    std::mutex mutex_;
    std::vector<NodeAddress> nodes_; // 存储所有节点的地址信息
    std::unique_ptr<RpcClients> clients_; // 客户端使用的 RpcChlients
    const std::string id_; // 客户端 id
    const Timeout timeout_;
    std::int64_t sequence_ = 0; // 请求序号
    std::size_t leader_ = 0; // 下一次客户端优先尝试的节点（记录的是 nodes_ 数组的下标）
    kvrpc::Op pending_; // 如果 kind 不为 UNKNOWN 表示当前正在执行或者仍然需要确认结果的业务请求
};
