#include "RaftService.h"

#include <algorithm>
#include <utility>

namespace {

// protobuf 中的 RequestVoteArgs 转为 RaftTypes 中的 RequestVoteArgs
RequestVoteArgs toCore(const raftrpc::RequestVoteArgs& request) {
    RequestVoteArgs args;
    args.term = request.term();
    args.candidateId = request.candidate_id();
    args.lastLogIndex = request.last_log_index();
    args.lastLogTerm = request.last_log_term();
    return args;
}

AppendEntriesArgs toCore(const raftrpc::AppendEntriesArgs& request) {
    AppendEntriesArgs args;
    args.term = request.term();
    args.leaderId = request.leader_id();
    args.prevLogIndex = request.prev_log_index();
    args.prevLogTerm = request.prev_log_term();
    args.leaderCommit = request.leader_commit();

    args.entries.reserve(
        static_cast<std::size_t>(request.entries_size()));

    for (const raftrpc::LogEntry& item : request.entries()) {
        LogEntry entry;
        entry.term = item.term();
        entry.index = item.index();
        entry.command = item.command();
        args.entries.push_back(std::move(entry));
    }

    return args;
}

InstallSnapshotArgs toCore(const raftrpc::InstallSnapshotArgs& request) {
    InstallSnapshotArgs args;
    args.term = request.term();
    args.leaderId = request.leader_id();
    args.lastIncludeIndex = request.last_included_index();
    args.lastIncludeTerm = request.last_included_term();
    args.data = request.data();
    return args;
}

void toPb(const RequestVoteReply& source,
          raftrpc::RequestVoteReply* target) {
    target->set_term(source.term);
    target->set_vote_granted(source.voteGranted);
}

void toPb(const AppendEntriesReply& source,
          raftrpc::AppendEntriesReply* target) {
    target->set_term(source.term);
    target->set_success(source.success);
    target->set_conflict_term(source.conflictTerm);
    target->set_conflict_index(source.conflictIndex);
    target->set_match_index(source.matchIndex);
}

void toPb(const InstallSnapshotReply& source,
          raftrpc::InstallSnapshotReply* target) {
    target->set_term(source.term);
    target->set_success(source.success);
    target->set_match_index(source.matchIndex);
}

// 运行最后的回调
void finish(google::protobuf::Closure* done) {
    if (done != nullptr) {
        done->Run();
    }
}
} // namespace

// 处理网络上收到的投票请求，生成回复并转为 protobuf 对象，然后执行 done
void RaftRpcService::RequestVote(
        google::protobuf::RpcController* controller,
        const raftrpc::RequestVoteArgs* request,
        raftrpc::RequestVoteReply* response,
        google::protobuf::Closure* done) {

    if (controller != nullptr) {
        controller->Reset();
    }

    // 边界检测
    if (raft_ == nullptr || request == nullptr || response == nullptr) {
        if (controller != nullptr) {
            controller->SetFailed("invalid RequestVote request");
        }
        finish(done);
        return;
    }

    const RequestVoteArgs args = toCore(*request); // 转为 raft type 中的RequestVoteArgs
    // 处理投票请求
    // from 为  candidateId
    const RequestVoteReply reply = raft_->handleRequestVote(args.candidateId, args);

    // 将回复转为 protobuf 对象
    toPb(reply, response);
    finish(done);
}

// 处理网络上收到的日志同步请求，生成回复并转为 protobuf 对象，然后执行 done
void RaftRpcService::AppendEntries(
        google::protobuf::RpcController* controller,
        const raftrpc::AppendEntriesArgs* request,
        raftrpc::AppendEntriesReply* response,
        google::protobuf::Closure* done) {

    if (controller != nullptr) {
        controller->Reset();
    }

    if (raft_ == nullptr || request == nullptr ||
        response == nullptr) {
        if (controller != nullptr) {
            controller->SetFailed("invalid AppendEntries request");
        }
        finish(done);
        return;
    }

    const AppendEntriesArgs args = toCore(*request);
    // 处理日志同步请求
    const AppendEntriesReply reply = raft_->handleAppendEntries(args.leaderId, args);
    // 转为 protobuf 对象（存入 response 指针中）
    toPb(reply, response);
    finish(done);
}

// 处理网络上收到的快照安装请求，生成回复并转为 protobuf 对象，然后执行 done
void RaftRpcService::InstallSnapshot(
        google::protobuf::RpcController* controller,
        const raftrpc::InstallSnapshotArgs* request,
        raftrpc::InstallSnapshotReply* response,
        google::protobuf::Closure* done) {

    if (controller != nullptr) {
        controller->Reset();
    }

    if (raft_ == nullptr || request == nullptr ||
        response == nullptr) {
        if (controller != nullptr) {
            controller->SetFailed("invalid InstallSnapshot request");
        }
        finish(done);
        return;
    }

    const InstallSnapshotArgs args = toCore(*request);

    const InstallSnapshotReply reply = raft_->handleInstallSnapshot(args.leaderId, args);

    toPb(reply, response);
    finish(done);
}
