#pragma once

#include "RaftTypes.h"

// Raft 持久化边界。
// 2A 只需要保存 currentTerm / votedFor；后续扩展 logs 和 snapshot。
class Persister {
public:
    virtual ~Persister() = default;

    // 是否存在持久化状态。不存在时 Raft 使用默认状态启动；
    // 存在但 load 失败说明状态损坏，不能静默清空。
    virtual bool exists() const = 0;

    virtual bool load(RaftState* state) = 0;
    virtual bool save(const RaftState& state) = 0;

    // 读取 / 保存快照，与 raft state 文件区分开
    virtual bool saveSnapshot(const SnapshotMeta& meta, const std::string& data) = 0;
    virtual bool loadSnapshot(const SnapshotMeta& expected, std::string* data) = 0;

    // 删除指定版本的快照（正常生成或安装新快照之后，精确删除上一个版本）
    virtual bool removeSnapshot(const SnapshotMeta& meta) = 0;
    // 清理当前状态未引用的快照（节点启动恢复成功之后，扫描目录，清理遗留文件）
    virtual bool cleanupSnapshot(const SnapshotMeta& keep) = 0;

};
