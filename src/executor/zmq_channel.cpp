#include "executor/zmq_channel.h"

#include <zmq.h>

#include <cerrno>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>

namespace tiny_flink {
namespace {

enum class Kind : unsigned char { Record = 1, EndOfInput = 2, Cancel = 3 };
constexpr std::size_t kMaxPayload = 1024 * 1024;

[[noreturn]] void ThrowZmqError(const char* operation) {
    const int error = zmq_errno();
    throw std::runtime_error(std::string(operation) + ": " + zmq_strerror(error));
}

// Release an incoming message even when decoding throws.
struct IncomingMessage {
    zmq_msg_t value;
    IncomingMessage() {
        if (zmq_msg_init(&value) < 0) {
            ThrowZmqError("zmq_msg_init");
        }
    }
    ~IncomingMessage() { zmq_msg_close(&value); }
};

} // namespace

ZmqChannel::ZmqChannel(const std::string& endpoint, Direction direction, int timeout_ms)
    : direction_(direction) {
    if (timeout_ms < -1) {
        throw std::invalid_argument("Invalid channel timeout");
    }
    context_ = zmq_ctx_new();
    if (!context_) {
        ThrowZmqError("zmq_ctx_new");
    }
    try {
        int socket_type;
        if (direction == Direction::Sender) {
            socket_type = ZMQ_PUSH;
        } else {
            socket_type = ZMQ_PULL;
        }
        socket_ = zmq_socket(context_, socket_type);
        if (!socket_) {
            ThrowZmqError("zmq_socket");
        }
        // Closing discards pending sends. Keep the sender alive until completion
        // is confirmed (e.g. waitpid or a separate result channel).
        const int linger = 0;
        if (zmq_setsockopt(socket_, ZMQ_LINGER, &linger, sizeof(linger)) < 0 ||
            zmq_setsockopt(socket_, ZMQ_SNDTIMEO, &timeout_ms, sizeof(timeout_ms)) < 0 ||
            zmq_setsockopt(socket_, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms)) < 0) {
            ThrowZmqError("zmq_setsockopt");
        }
        int result;
        if (direction == Direction::Receiver) {
            result = zmq_bind(socket_, endpoint.c_str());
        } else {
            result = zmq_connect(socket_, endpoint.c_str());
        }
        if (result < 0) {
            ThrowZmqError("zmq_bind/connect");
        }
    } catch (...) {
        if (socket_) {
            zmq_close(socket_);
        }
        zmq_ctx_term(context_);
        throw;
    }
}

ZmqChannel::ZmqChannel(ZmqChannel&& other) noexcept
    : context_(std::exchange(other.context_, nullptr)),
      socket_(std::exchange(other.socket_, nullptr)), direction_(other.direction_) {}

ZmqChannel::~ZmqChannel() {
    if (socket_) zmq_close(socket_);
    if (context_) {
        while (zmq_ctx_term(context_) < 0 && zmq_errno() == EINTR) {}
    }
}

void ZmqChannel::send(const Message& message) {
    if (direction_ != Direction::Sender) {
        throw std::logic_error("Cannot send on inbox");
    }
    const auto* record = std::get_if<Record<std::string>>(&message);
    const auto size = record ? record->value().size() : 0;
    if (size > kMaxPayload) {
        throw std::length_error("Record exceeds 1 MiB wire limit");
    }
    Kind kind;
    if (record) {
        kind = Kind::Record;
    } else if (std::holds_alternative<CancelRecord>(message)) {
        kind = Kind::Cancel;
    } else {
        kind = Kind::EndOfInput;
    }

    // One complete ZMQ message: [type byte][payload]. No length framing needed.
    std::string wire(1, static_cast<char>(kind));
    if (record) {
        wire.append(record->value());
    }
    int result;
    do {
        result = zmq_send(socket_, wire.data(), wire.size(), 0);
    } while (result < 0 && zmq_errno() == EINTR);
    if (result < 0) {
        ThrowZmqError("zmq_send");
    }
}

ZmqChannel::Message ZmqChannel::receive() {
    if (direction_ != Direction::Receiver) {
        throw std::logic_error("Cannot receive on sender");
    }
    IncomingMessage message;
    int result;
    do {
        result = zmq_msg_recv(&message.value, socket_, 0);
    } while (result < 0 && zmq_errno() == EINTR);
    if (result < 0) {
        ThrowZmqError("zmq_msg_recv");
    }
    // This protocol uses exactly one frame per message; drain invalid multipart
    // messages so their remaining parts cannot be mistaken for new messages.
    if (zmq_msg_more(&message.value)) {
        do {
            do {
                result = zmq_msg_recv(&message.value, socket_, 0);
            } while (result < 0 && zmq_errno() == EINTR);
            if (result < 0) {
                ThrowZmqError("zmq_msg_recv");
            }
        } while (zmq_msg_more(&message.value));
        throw std::runtime_error("Multipart messages are not supported");
    }
    const auto size = zmq_msg_size(&message.value);
    if (size == 0) {
        throw std::runtime_error("Message type is missing");
    }
    if (size - 1 > kMaxPayload) {
        throw std::length_error("Record exceeds 1 MiB wire limit");
    }
    const auto* bytes = static_cast<const char*>(zmq_msg_data(&message.value));
    const auto kind = static_cast<Kind>(static_cast<unsigned char>(bytes[0]));
    if (kind == Kind::Record) {
        std::string payload(bytes + 1, size - 1);
        return Record<std::string>{std::move(payload)};
    }
    if (size != 1) {
        throw std::runtime_error("Control message must have no payload");
    }
    if (kind == Kind::EndOfInput) {
        return EndOfInput{};
    }
    if (kind == Kind::Cancel) {
        return CancelRecord{};
    }
    throw std::runtime_error("Unknown channel message type");
}

} // namespace tiny_flink
