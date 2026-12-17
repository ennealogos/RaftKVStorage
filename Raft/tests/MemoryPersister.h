#pragma once

#include "Persister.h"

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

class MemoryPersister : public Persister {
    struct Snapshot {
        SnapshotMeta meta;
        std::string data;

        bool matches(const SnapshotMeta& version) const {
            return meta.lastIncludedIndex == version.lastIncludedIndex &&
                   meta.lastIncludedTerm == version.lastIncludedTerm;
        }
    };

    auto findSnapshot(const SnapshotMeta& version) const {
        return std::find_if(snapshots_.begin(), snapshots_.end(),
                            [&version](const Snapshot& s) { return s.matches(version); });
    }

public:
    bool exists() const override {
        return hasState_;
    }

    bool load(RaftState* state) override {
        if (!hasState_ || state == nullptr) {
            return false;
        }
        *state = state_;
        return true;
    }

    bool save(const RaftState& state) override {
        state_ = state;
        hasState_ = true;
        ++saveCount_;
        return true;
    }

    bool loadSnapshot(const SnapshotMeta& expected,
                      std::string* data) override {
        const auto it = findSnapshot(expected);
        if (data == nullptr || it == snapshots_.end()) {
            return false;
        }
        *data = it->data;
        return true;
    }

    bool saveSnapshot(const SnapshotMeta& meta,
                      const std::string& data) override {
        // 新快照写入后、RaftState 切换前，旧版本仍要能按引用加载。
        Snapshot snapshot{meta, data};
        removeSnapshot(meta);
        snapshots_.push_back(std::move(snapshot));
        return true;
    }

    bool removeSnapshot(const SnapshotMeta& meta) override {
        std::erase_if(snapshots_, [meta](const Snapshot& s) { return s.matches(meta); });
        return true;
    }

    bool cleanupSnapshot(const SnapshotMeta& keep) override {
        if (keep.lastIncludedIndex == 0 && keep.lastIncludedTerm == 0) {
            snapshots_.clear();
            return true;
        }
        // 与文件版一致，引用无效或版本缺失时保留全部快照。
        if (keep.lastIncludedIndex <= 0 || keep.lastIncludedTerm <= 0 ||
            findSnapshot(keep) == snapshots_.end()) {
            return false;
        }
        std::erase_if(snapshots_, [keep](const Snapshot& s) { return !s.matches(keep); });
        return true;
    }

    bool hasState() const { return hasState_; }
    bool hasSnapshot() const { return !snapshots_.empty(); }
    int saveCount() const { return saveCount_; }
    const RaftState& state() const { return state_; }
    // 测试辅助接口返回最后写入且仍保留的版本，恢复时使用 loadSnapshot。
    const SnapshotMeta& snapshotMeta() const { return lastSnapshot().meta; }
    const std::string& snapshotData() const { return lastSnapshot().data; }

private:
    const Snapshot& lastSnapshot() const {
        static const Snapshot empty{};
        return snapshots_.empty() ? empty : snapshots_.back();
    }

    RaftState state_;
    std::vector<Snapshot> snapshots_;
    bool hasState_ = false;
    int saveCount_ = 0;
};
