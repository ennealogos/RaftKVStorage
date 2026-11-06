#pragma once

#include "Persister.h"

class MemoryPersister : public Persister {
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

    bool loadSnapshot(SnapshotMeta* meta,
                      std::string* data) override {
        if (!hasSnapshot_ || meta == nullptr || data == nullptr) {
            return false;
        }
        *meta = snapshotMeta_;
        *data = snapshotData_;
        return true;
    }

    bool saveSnapshot(const SnapshotMeta& meta,
                      const std::string& data) override {
        snapshotMeta_ = meta;
        snapshotData_ = data;
        hasSnapshot_ = true;
        return true;
    }

    bool hasState() const { return hasState_; }
    bool hasSnapshot() const { return hasSnapshot_; }
    int saveCount() const { return saveCount_; }
    const RaftState& state() const { return state_; }
    const SnapshotMeta& snapshotMeta() const { return snapshotMeta_; }
    const std::string& snapshotData() const { return snapshotData_; }

private:
    RaftState state_;
    SnapshotMeta snapshotMeta_;
    std::string snapshotData_;
    bool hasState_ = false;
    bool hasSnapshot_ = false;
    int saveCount_ = 0;
};
