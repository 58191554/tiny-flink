#pragma once

#include <fstream>
#include <functional>
#include <string>
#include <optional>

#include "absl/status/status.h"
#include "absl/status/statusor.h"

#include "core/record.h"
#include "core/stream_message.h"
#include "api/data_reader.h"

namespace tiny_flink {

enum class OperatorType {
    Source,
    Map,
    Filter,
    Sink
};

class OperatorDefinition {
public:
    OperatorDefinition(OperatorType type);
    virtual ~OperatorDefinition() = default;
    // Sources produce messages without upstream input.
    virtual absl::StatusOr<StreamMessage<std::string>> poll();
    virtual absl::StatusOr<std::optional<Record<std::string>>> process_record(const Record<std::string>& record);
private:
    OperatorType type_;
};

class MapOperator : public OperatorDefinition {
public:
    using MapFunction = std::function<std::string(const std::string&)>;

    MapOperator();
    explicit MapOperator(MapFunction map_function);

    absl::StatusOr<std::optional<Record<std::string>>> process_record(
        const Record<std::string>& record) override;

private:
    MapFunction map_function_;
};


class FilterOperator : public OperatorDefinition {
public:
    FilterOperator(): OperatorDefinition(OperatorType::Filter) {}
};

class SinkOperator : public OperatorDefinition {
public:
    explicit SinkOperator(std::string output_file = "");
    absl::StatusOr<std::optional<Record<std::string>>> process_record(
        const Record<std::string>& record) override;
private:
    std::string output_file_;
};

class SourceOperator : public OperatorDefinition {
public:
    // The reader must outlive this operator.
    explicit SourceOperator(DataReader<std::string>* data_reader = nullptr);
    absl::StatusOr<StreamMessage<std::string>> poll() override;
private:
    DataReader<std::string>* data_reader_;
};
} // namespace tiny_flink
