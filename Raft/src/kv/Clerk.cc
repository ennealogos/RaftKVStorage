#include "kv/Clerk.h"
#include "RpcClients.h"
#include "RpcController.h"

#include <algorithm>
#include <fstream>
#include <random>
#include <stdexcept>
#include <thread>

namespace {
std::string newId() {
    std::string id;
    if (!(std::ifstream("/proc/sys/kernel/random/uuid") >> id))
        throw std::runtime_error("cannot generate client UUID");
    return id;
}
} // namespace


    /*
    构造客户端对象时会：
    1. 保存集群节点信息
    2. 生成当前客户端的唯一 UUID
    3. 保存请求超时时间
    4. 提取所有节点的 KV 端口
    5. 创建 RpcClients 对象，管理与各个节点通信的 RPC 通道。
    */
Clerk::Clerk(std::vector<NodeAddress> nodes, Timeout timeout)
    : nodes_(std::move(nodes)), id_(newId()), timeout_(timeout) {

    if (nodes_.empty() || timeout_.count() <= 0)
        throw std::invalid_argument("empty cluster or invalid timeout");

    struct Endpoint { int id; std::string ip; uint16_t port; };
    std::vector<Endpoint> peers;
    for (const auto& node : nodes_)
        peers.push_back({node.id, node.ip, node.kvPort});

    clients_ = std::make_unique<RpcClients>(peers, 400);
}

Clerk::~Clerk() = default;

Clerk::Result Clerk::get(const std::string& key) {
    return issue(kvrpc::Op::GET, key, {});
}

Clerk::Result Clerk::put(const std::string& key, const std::string& value) {
    return issue(kvrpc::Op::PUT, key, value);
}

Clerk::Result Clerk::append(const std::string& key, const std::string& value) {
    return issue(kvrpc::Op::APPEND, key, value);
}

Clerk::Result Clerk::issue(kvrpc::Op::Kind kind, const std::string& key,
                           const std::string& value) {
    std::lock_guard lock(mutex_);
    if (pending_.kind() != kvrpc::Op::UNKNOWN)
        return {Code::PendingWrite, {}, sequence_, 0, -1};
    // 设置当前 op 的类型
    pending_.set_kind(kind);
    pending_.set_key(key); // 键
    pending_.set_value(value); // 值
    pending_.set_client_id(id_); // 发起本次请求的客户端 id
    pending_.set_request_id(++sequence_); // 请求 id
    // 发起请求并获取回复
    return runLocked();
}

// 再次尝试上一次失败的请求
Clerk::Result Clerk::retryPending() {
    std::lock_guard lock(mutex_);
    if (pending_.kind() == kvrpc::Op::UNKNOWN)
        return {Code::Invalid, {}, sequence_, 0, -1};
    return runLocked();
}

Clerk::Result Clerk::runLocked() {
    // 本次调用的截止时间
    using Clock = std::chrono::steady_clock; // 单调时钟
    const auto deadline = Clock::now() + timeout_;

    // 是否为一次读请求
    const bool read = pending_.kind() == kvrpc::Op::GET;
    // Code 初始化为 Timeout 状态：表示当前尚未取得能够结束重试的结果。
    // 如果它一直保持 Timeout，就持续尝试，直到超过整体截止时间。
    Result result{Code::Timeout, {}, sequence_, 0, -1}; // 存储请求响应的对象
    // 每轮最多访问每台机器（每个节点）一次，防止陈旧的 leader_hint 形成循环。
    std::vector<bool> tried(nodes_.size());
    // 每个线程拥有自己独立的随机数生成器实例。同一个线程多次调用 runLocked()，会复用已经初始化的随机数生成器。
    thread_local std::mt19937 rng(std::random_device{}());
    int delay = 10;
    while (Clock::now() < deadline) {
        int hint = -1;
        tried[leader_] = true; // 将当前尝试的节点标记为已访问
        result.node = nodes_[leader_].id;
        ++result.attempts;
        // 首先从 RpcClients 中取出目标节点对应的 RpcChannel，然后利用这个 Channel 创建 Protobuf 生成的 Stub 对象。
        // Stub 可以简单理解为提供远程方法调用接口的代理对象。
        kvrpc::KvService::Stub stub(clients_->at(result.node));

        // RpcController 记录本次 RPC 的控制信息：截止时间，是否失败，失败原因。
        RpcController controller;
        controller.setDeadline(deadline);

        if (read) {
            // 构造本次请求
            kvrpc::GetArgs request;
            request.set_key(pending_.key());
            request.set_client_id(id_);
            request.set_request_id(sequence_);
            kvrpc::GetReply reply;
            // 发送请求
            stub.Get(&controller, &request, &reply, nullptr);

            /*
            controller.Failed() RPC 层      本次远程调用是否成功完成
            reply.code()        KV 业务层    本次 KV 操作取得了什么结果
            */
            if (!controller.Failed()) {
                if (reply.code() == kvrpc::GetReply::OK) {
                    result.code = Code::Ok;
                    result.value = std::move(*reply.mutable_value());
                } else if (reply.code() == kvrpc::GetReply::ERR_NO_KEY) {
                    result.code = Code::NotFound;
                } else if (reply.code() == kvrpc::GetReply::ERR_WRONG_LEADER) {
                    hint = reply.leader_hint();
                } else {
                    result.code = Code::Internal;
                }
            }
        } else {
            kvrpc::PutAppendArgs request;
            *request.mutable_op() = pending_;
            kvrpc::PutAppendReply reply;

            stub.PutAppend(&controller, &request, &reply, nullptr);
            if (!controller.Failed()) {
                if (reply.code() == kvrpc::PutAppendReply::OK) result.code = Code::Ok;
                else if (reply.code() == kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT)
                    result.code = Code::Invalid;
                else if (reply.code() == kvrpc::PutAppendReply::ERR_WRONG_LEADER)
                    hint = reply.leader_hint();
                else result.code = Code::Internal;
            }
        }

        // 如果它一直保持 Timeout，就持续尝试，直到超过整体截止时间。
        if (result.code != Code::Timeout) break;

        // 重试策略与 Leader 选择
        // 如果三个节点全部尝试过了，就进入退避等待
        if (std::all_of(tried.begin(), tried.end(), [](bool v) { return v; })) {
            const auto pause = Timeout(std::uniform_int_distribution<int>(delay / 2, delay)(rng));
            std::this_thread::sleep_until(std::min(deadline, Clock::now() + pause));
            delay = std::min(delay * 2, 200);
            std::fill(tried.begin(), tried.end(), false);
        }
        do { leader_ = (leader_ + 1) % nodes_.size(); } while (tried[leader_]);
        for (std::size_t i = 0; i < nodes_.size(); ++i)
            if (nodes_[i].id == hint && !tried[i]) leader_ = i;
    }
    if (read || result.code != Code::Timeout) pending_.Clear();
    return result;
}

// 向集群中所有节点逐个发送 RPC，获取节点状态
std::vector<kvrpc::StatusReply> Clerk::status() {

    std::lock_guard lock(mutex_);

    std::vector<kvrpc::StatusReply> replies;

    for (const auto& node : nodes_) {
        RpcController controller;
        controller.setDeadline(RpcController::Clock::now() + Timeout(180));

        kvrpc::KvService::Stub stub(clients_->at(node.id));
        kvrpc::StatusArgs request;
        kvrpc::StatusReply reply;
        stub.Status(&controller, &request, &reply, nullptr);
        if (!controller.Failed() && reply.id() == node.id) replies.push_back(reply);
    }
    return replies;
}
