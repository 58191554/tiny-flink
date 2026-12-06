#include "executor/single_operator_executor.h"

#include <stdexcept>
#include <utility>
#include <variant>

namespace tiny_flink {

SingleOperatorExecutor::SingleOperatorExecutor(
    ZmqChannel& inbox, LogicalNode logical_node)
    : SingleOperatorExecutor(inbox, std::nullopt, std::move(logical_node)) {}

SingleOperatorExecutor::SingleOperatorExecutor(
    ZmqChannel& inbox, std::optional<ZmqChannel> outbox, LogicalNode logical_node)
    : inbox_channel_(inbox), outbox_channel_(std::move(outbox)),
      logical_node_(std::move(logical_node)) {
    if (logical_node_.operator_() == nullptr) {
        throw std::invalid_argument("Executor requires a node with an operator");
    }
}

TaskState SingleOperatorExecutor::run() {
    if (state_ != TaskState::CREATED) {
        throw std::logic_error("Executor can only run once");
    }
    state_ = TaskState::RUNNING;
    try {
        const auto finish = [this]() {
            if (outbox_channel_) {
                outbox_channel_->send(EndOfInput{});
            }
            state_ = TaskState::FINISHED;
            return state_;
        };
        for (;;) {
            if (logical_node_.is_source()) {
                auto result = logical_node_.operator_()->poll();
                if (!result.ok()) {
                    throw std::runtime_error(result.status().ToString());
                }
                if (std::holds_alternative<EndOfInput>(*result)) {
                    return finish();
                }
                if (outbox_channel_) {
                    outbox_channel_->send(*result);
                }
                continue;
            }

            auto message = inbox_channel_.receive();
            const auto* record = std::get_if<Record<std::string>>(&message);
            if (!record) {
                return finish();
            }
            auto result = logical_node_.operator_()->process_record(*record);
            if (!result.ok()) {
                throw std::runtime_error(result.status().ToString());
            }
            if (!result->has_value()) {
                continue;  // A sink/filter may consume input without emitting data.
            }
            if (outbox_channel_) {
                outbox_channel_->send(result->value());
            }
        }
    } catch (...) {
        state_ = TaskState::FAILED;
        throw;
    }
}

} // namespace tiny_flink
