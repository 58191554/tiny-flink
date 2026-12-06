#pragma once

#include <string>
#include "core/stream_message.h"

namespace tiny_flink {

// One-way channel: Receiver binds PULL; Sender connects PUSH to the same endpoint.
// Each instance owns its context and socket. Use ipc:// or tcp://, not inproc://.
// Create after fork(), and use each instance from only one thread.
class ZmqChannel {
public:
    using Message = StreamMessage<std::string>;
    enum class Direction { Sender, Receiver };

    // timeout_ms = -1 blocks indefinitely; nonnegative values bound send/receive.
    ZmqChannel(const std::string& endpoint, Direction direction, int timeout_ms = -1);
    ~ZmqChannel();
    ZmqChannel(const ZmqChannel&) = delete;
    ZmqChannel& operator=(const ZmqChannel&) = delete;
    ZmqChannel(ZmqChannel&& other) noexcept;

    void send(const Message& message);
    Message receive();

private:
    void* context_ = nullptr;
    void* socket_ = nullptr;
    Direction direction_;
};

} // namespace tiny_flink
