#include "executor/single_operator_executor.h"

#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <utility>

namespace tiny_flink {
namespace {

class CollectingOperator : public OperatorDefinition {
public:
    explicit CollectingOperator(std::vector<std::string>& records)
        : OperatorDefinition(OperatorType::Sink), records_(records) {}

    absl::StatusOr<std::optional<Record<std::string>>> process_record(const Record<std::string>& record) override {
        records_.push_back(record.value());
        return std::nullopt;
    }
private:
    std::vector<std::string>& records_;
};

class ThrowingOperator : public OperatorDefinition {
public:
    ThrowingOperator() : OperatorDefinition(OperatorType::Map) {}

    absl::StatusOr<std::optional<Record<std::string>>> process_record(const Record<std::string>&) override {
        throw std::runtime_error("operator failed");
    }
};

LogicalNode CollectingNode(std::vector<std::string>& records) {
    return LogicalNode(OperatorId{0}, std::make_unique<CollectingOperator>(records), false);
}

// A unique, short IPC path avoids collisions and Unix socket path limits.
class IpcEndpoint {
public:
    IpcEndpoint() {
        char pattern[] = "/tmp/tiny-flink-zmq-XXXXXX";
        const auto* directory = ::mkdtemp(pattern);
        if (!directory) throw std::runtime_error("mkdtemp failed");
        directory_ = directory;
    }
    ~IpcEndpoint() { std::error_code error; std::filesystem::remove_all(directory_, error); }
    std::string address() const { return "ipc://" + directory_ + "/inbox"; }
    std::string inputPath() const { return directory_ + "/input.txt"; }
private:
    std::string directory_;
};

class ExecutorTest : public ::testing::Test {
protected:
    void SetUp() override {
        inbox = std::make_unique<ZmqChannel>(endpoint.address(), ZmqChannel::Direction::Receiver, 1000);
        sender = std::make_unique<ZmqChannel>(endpoint.address(), ZmqChannel::Direction::Sender, 1000);
    }
    IpcEndpoint endpoint;
    std::unique_ptr<ZmqChannel> inbox;
    std::unique_ptr<ZmqChannel> sender;
};

TEST_F(ExecutorTest, ProcessesRecordsInOrderAndFinishesOnEndOfInput) {
    std::vector<std::string> received;
    SingleOperatorExecutor executor(*inbox, CollectingNode(received));
    sender->send(Record<std::string>{"first"});
    sender->send(Record<std::string>{""});
    sender->send(Record<std::string>{std::string("a\0b", 3)});
    sender->send(EndOfInput{});

    EXPECT_EQ(executor.run(), TaskState::FINISHED);
    EXPECT_EQ(received, (std::vector<std::string>{"first", "", std::string("a\0b", 3)}));
    EXPECT_THROW(executor.run(), std::logic_error);
}

TEST_F(ExecutorTest, StopsAtEndOfInputWithoutProcessingLaterRecords) {
    std::vector<std::string> received;
    SingleOperatorExecutor executor(*inbox, CollectingNode(received));
    sender->send(Record<std::string>{"before"});
    sender->send(EndOfInput{});
    sender->send(Record<std::string>{"after"});

    EXPECT_EQ(executor.run(), TaskState::FINISHED);
    EXPECT_EQ(received, (std::vector<std::string>{"before"}));
    // run() exits immediately at end of input, leaving later input untouched.
    EXPECT_EQ(std::get<Record<std::string>>(inbox->receive()).value(), "after");
}

TEST_F(ExecutorTest, ReceiveTimeoutFailsInsteadOfFinishingSuccessfully) {
    // ZeroMQ does not report peer closure as stream EOF; use a bounded wait.
    ZmqChannel empty_inbox(endpoint.address() + "-empty",
                           ZmqChannel::Direction::Receiver, 20);
    std::vector<std::string> received;
    SingleOperatorExecutor executor(empty_inbox, CollectingNode(received));

    EXPECT_THROW(executor.run(), std::runtime_error);
    EXPECT_EQ(executor.state(), TaskState::FAILED);
}

TEST_F(ExecutorTest, OperatorExceptionFailsAndPropagatesToCaller) {
    LogicalNode node(OperatorId{0}, std::make_unique<ThrowingOperator>(), false);
    SingleOperatorExecutor executor(*inbox, std::move(node));
    sender->send(Record<std::string>{"input"});

    EXPECT_THROW(executor.run(), std::runtime_error);
    EXPECT_EQ(executor.state(), TaskState::FAILED);
}

TEST_F(ExecutorTest, OperatorErrorStatusFailsAndPropagatesToCaller) {
    LogicalNode node(OperatorId{0}, std::make_unique<SourceOperator>(), true);
    SingleOperatorExecutor executor(*inbox, std::move(node));

    EXPECT_THROW(executor.run(), std::runtime_error);
    EXPECT_EQ(executor.state(), TaskState::FAILED);
}

TEST_F(ExecutorTest, FileSourceRunsWithoutUpstreamAndForwardsEndOfInput) {
    // Include an empty file and an empty record so EOF cannot be confused with "".
    const std::vector<std::pair<std::string, std::vector<std::string>>> cases{
        {"", {}}, {"first\n\nlast", {"first", "", "last"}}};
    for (const auto& [contents, expected] : cases) {
        SCOPED_TRACE(contents);
        {
            std::ofstream file(endpoint.inputPath());
            file << contents;
            file.close();
            ASSERT_FALSE(file.fail());
        }
        FileDataSource data_source(endpoint.inputPath());
        FileDataReader reader(&data_source);
        LogicalNode node(OperatorId{0}, std::make_unique<SourceOperator>(&reader), true);
        IpcEndpoint output_endpoint;
        ZmqChannel receiver(output_endpoint.address(), ZmqChannel::Direction::Receiver, 1000);
        std::optional<ZmqChannel> outbox(std::in_place, output_endpoint.address(),
                                        ZmqChannel::Direction::Sender, 1000);
        SingleOperatorExecutor executor(*inbox, std::move(outbox), std::move(node));

        // No messages are sent to inbox, including no dummy records or EOF.
        EXPECT_EQ(executor.run(), TaskState::FINISHED);
        for (const auto& value : expected) {
            EXPECT_EQ(std::get<Record<std::string>>(receiver.receive()).value(), value);
        }
        EXPECT_TRUE(std::holds_alternative<EndOfInput>(receiver.receive()));
        EXPECT_THROW(executor.run(), std::logic_error);
    }
}

TEST_F(ExecutorTest, SourceFinishesWithoutAnOutbox) {
    class EmptyReader : public DataReader<std::string> {
    public:
        StreamMessage<std::string> poll() override { return EndOfInput{}; }
    } reader;
    LogicalNode node(OperatorId{0}, std::make_unique<SourceOperator>(&reader), true);
    SingleOperatorExecutor executor(*inbox, std::move(node));

    EXPECT_EQ(executor.run(), TaskState::FINISHED);
}

TEST_F(ExecutorTest, ForwardsMappedRecordsAndEndOfInput) {
    IpcEndpoint output_endpoint;
    ZmqChannel receiver(output_endpoint.address(), ZmqChannel::Direction::Receiver, 1000);
    std::optional<ZmqChannel> outbox(std::in_place, output_endpoint.address(),
                                     ZmqChannel::Direction::Sender, 1000);
    LogicalNode node(OperatorId{0}, std::make_unique<MapOperator>(
        [](const std::string& value) { return value + "!"; }), false);
    SingleOperatorExecutor executor(*inbox, std::move(outbox), std::move(node));
    sender->send(Record<std::string>{"hello"});
    sender->send(EndOfInput{});

    EXPECT_EQ(executor.run(), TaskState::FINISHED);
    EXPECT_EQ(std::get<Record<std::string>>(receiver.receive()).value(), "hello!");
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(receiver.receive()));
}

TEST_F(ExecutorTest, RejectsMissingOperatorAndOversizedRecord) {
    LogicalNode empty_node(OperatorId{0}, nullptr, false);
    EXPECT_THROW((SingleOperatorExecutor{*inbox, std::move(empty_node)}), std::invalid_argument);
    EXPECT_THROW(sender->send(Record<std::string>{std::string(1024 * 1024 + 1, 'x')}),
                 std::length_error);
    // Rejected messages must not leave a partial frame in the stream.
    sender->send(EndOfInput{});
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(inbox->receive()));
}

TEST_F(ExecutorTest, GraphOnlyOperatorFailsInsteadOfDiscardingRecord) {
    LogicalNode node(OperatorId{0}, std::make_unique<MapOperator>(), false);
    SingleOperatorExecutor executor(*inbox, std::move(node));
    sender->send(Record<std::string>{"input"});

    EXPECT_THROW(executor.run(), std::logic_error);
    EXPECT_EQ(executor.state(), TaskState::FAILED);
}

TEST_F(ExecutorTest, RejectsOperationsInWrongDirection) {
    EXPECT_THROW(inbox->send(EndOfInput{}), std::logic_error);
    EXPECT_THROW(sender->receive(), std::logic_error);
}

TEST(ZmqChannelTest, ExecutorConsumesRecordsInChildProcess) {
    IpcEndpoint endpoint;
    // Fork BEFORE creating contexts: each process owns its own ZMQ resources.
    const auto pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
        int result = 1;
        try {
            ZmqChannel inbox(endpoint.address(), ZmqChannel::Direction::Receiver, 3000);
            std::vector<std::string> received;
            SingleOperatorExecutor executor(inbox, CollectingNode(received));
            const auto state = executor.run();
            result = state == TaskState::FINISHED &&
                received == std::vector<std::string>{"child input", std::string(128 * 1024, 'x')}
                ? 0 : 1;
        } catch (...) {}
        ::_exit(result);
    }
    int status = 0;
    pid_t waited;
    {
        ZmqChannel sender(endpoint.address(), ZmqChannel::Direction::Sender, 3000);
        sender.send(Record<std::string>{"child input"});
        sender.send(Record<std::string>{std::string(128 * 1024, 'x')});
        sender.send(EndOfInput{});
        // send() queues asynchronously. Keep sender alive until child completes.
        do { waited = ::waitpid(pid, &status, 0); } while (waited < 0 && errno == EINTR);
    }
    ASSERT_EQ(waited, pid);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

} // namespace
} // namespace tiny_flink
