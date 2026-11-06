#pragma once

#include "Persister.h"

#include <string>

class FilePersister final : public Persister {
public:
    explicit FilePersister(std::string path);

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
    bool loadSnapshot(SnapshotMeta* meta, std::string* data) override;

private: 
    std::string path_;
};