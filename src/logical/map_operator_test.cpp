#include "logical/operator_definition.h"

#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>

namespace tiny_flink {
namespace {

TEST(MapOperatorTest, TransformsStringThroughBaseInterface) {
    std::unique_ptr<OperatorDefinition> map = std::make_unique<MapOperator>(
        [](const std::string& value) { return value + "!"; });
    const Record<std::string> input{"hello"};

    const auto output = map->process_record(input);

    ASSERT_TRUE(output.ok()) << output.status();
    ASSERT_TRUE(output->has_value());
    EXPECT_EQ(output->value().value(), "hello!");
    EXPECT_EQ(input.value(), "hello");
}

TEST(MapOperatorTest, MapsNumericStrings) {
    MapOperator map([](const std::string& value) { return std::to_string(std::stoi(value) * 2); });
    const auto output = map.process_record(Record<std::string>{"21"});
    ASSERT_TRUE(output.ok()) << output.status();
    ASSERT_TRUE(output->has_value());
    EXPECT_EQ(output->value().value(), "42");
}

TEST(MapOperatorTest, EmptyStringIsStillAnOutputRecord) {
    MapOperator map([](const auto&) { return std::string{}; });
    const auto output = map.process_record(Record<std::string>{"input"});
    ASSERT_TRUE(output.ok()) << output.status();
    ASSERT_TRUE(output->has_value());
    EXPECT_TRUE(output->value().value().empty());
}

TEST(MapOperatorTest, CapturesStateAndPropagatesFunctionFailures) {
    MapOperator map([count = 0](const std::string&) mutable {
        if (++count == 2) {
            throw std::runtime_error("map failed");
        }
        return std::to_string(count);
    });
    EXPECT_EQ(map.process_record(Record<std::string>{"input"})->value().value(), "1");
    EXPECT_THROW((void)map.process_record(Record<std::string>{"input"}), std::runtime_error);
}

TEST(MapOperatorTest, RejectsMissingFunctionAtConstructionOrExecution) {
    EXPECT_THROW((MapOperator{MapOperator::MapFunction{}}),
                 std::invalid_argument);
    MapOperator graph_only;
    EXPECT_THROW((void)graph_only.process_record(Record<std::string>{"input"}), std::logic_error);
}

TEST(SourceOperatorTest, RejectsMissingReader) {
    SourceOperator source;
    const auto result = source.process_record(Record<std::string>{""});
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(SourceOperatorTest, ReportsCancellationAsAnError) {
    class CancelledReader : public DataReader<std::string> {
    public:
        StreamMessage<std::string> poll() override { return CancelRecord{}; }
    } reader;
    SourceOperator source(&reader);
    const auto result = source.process_record(Record<std::string>{""});
    EXPECT_EQ(result.status().code(), absl::StatusCode::kCancelled);
}

} // namespace
} // namespace tiny_flink
