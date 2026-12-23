#pragma once

#include "Persister.h"

#include <cstdint>
#include <string>

class FilePersister final : public Persister {
public:
    explicit FilePersister(std::string path);

    // 进程内所有 FilePersister 的成功 write 字节数和 fsync 调用次数（含目录）。
    static std::uint64_t writtenBytes();
    static std::uint64_t fsyncCalls();
    bool exists() const override;
    // 从 path_ 指定的文件读取信息到传入的 state 中
    bool load(RaftState* state) override;
    // 将 PersistentState 保存到 path_ 指定的文件中
    bool save(const RaftState& state) override;

    // 独立文件：path_ + ".snapshot"
    /*
    格式：
    magic[8]        "RFTSNAP1"
    version[4]      1
    lastIncludedIndex[4]
    lastIncludedTerm[4]
    dataSize[4]
    data[dataSize]
    checksum[4]
    */
    // 保存 / 加载快照文件
    bool saveSnapshot(const SnapshotMeta& meta, const std::string& data) override;
    bool loadSnapshot(const SnapshotMeta& expected, std::string* data) override;
    std::string snapshotPath(const SnapshotMeta& meta) const;

    // 删除指定版本的快照（正常生成或安装新快照之后，精确删除上一个版本）
    virtual bool removeSnapshot(const SnapshotMeta& meta) override;
    // 清理当前状态未引用的快照（节点启动恢复成功之后，扫描目录，清理遗留文件）
    virtual bool cleanupSnapshot(const SnapshotMeta& keep) override;

private: 
    std::string path_;
};