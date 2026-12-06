#pragma once

#include <optional>
#include <utility>

#include "core/task_state.h"
#include "executor/zmq_channel.h"
#include "logical/logical_node.h"

namespace tiny_flink {

class SingleOperatorExecutor {
public:
    // Owns the node and its operator. inbox must outlive this executor.
    SingleOperatorExecutor(ZmqChannel& inbox, LogicalNode logical_node);
    SingleOperatorExecutor(ZmqChannel& inbox, std::optional<ZmqChannel> outbox, LogicalNode logical_node);
    // Blocking worker entry point. Process creation is the caller's job.
    TaskState run();
    TaskState state() const noexcept { return state_; }
private:
    ZmqChannel& inbox_channel_;
    std::optional<ZmqChannel> outbox_channel_;
    LogicalNode logical_node_;
    TaskState state_ = TaskState::CREATED;
};

} // namespace tiny_flink
