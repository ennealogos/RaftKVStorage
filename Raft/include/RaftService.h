#pragma once

#include "Raft.h"

#include "raft.pb.h"

#include <google/protobuf/service.h>

// 将 Raft 核心适配成真正的 RaftService
// 该类只负责 protobuf <-> 核心结构转换，以及调用 handleXxx()。
class RaftRpcService final : public raftrpc::RaftService {
public:
    explicit RaftRpcService(Raft* raft) : raft_(raft) {}
    ~RaftRpcService() override = default;

    void RequestVote (
        google::protobuf::RpcController* controller,
        const raftrpc::RequestVoteArgs* request,
        raftrpc::RequestVoteReply* response,
        google::protobuf::Closure* done) override;

    void AppendEntries(
        google::protobuf::RpcController* controller,
        const raftrpc::AppendEntriesArgs* request,
        raftrpc::AppendEntriesReply* response,
        google::protobuf::Closure* done) override;

    void InstallSnapshot(
        google::protobuf::RpcController* controller,
        const raftrpc::InstallSnapshotArgs* request,
        raftrpc::InstallSnapshotReply* response,
        google::protobuf::Closure* done) override;

private:
    Raft* raft_;
};
