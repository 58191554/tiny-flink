#include "logical/operator_definition.h"

#include <stdexcept>
#include <utility>
#include <variant>

namespace tiny_flink {

OperatorDefinition::OperatorDefinition(OperatorType type) : type_(type) {}

absl::StatusOr<std::optional<Record<std::string>>> OperatorDefinition::process_record(
    const Record<std::string>&) {
    throw std::logic_error("Operator does not implement string record processing");
}

MapOperator::MapOperator() : OperatorDefinition(OperatorType::Map) {}

MapOperator::MapOperator(MapFunction map_function)
    : OperatorDefinition(OperatorType::Map), map_function_(std::move(map_function)) {
    if (!map_function_) {
        throw std::invalid_argument("MapOperator requires a map function");
    }
}

absl::StatusOr<std::optional<Record<std::string>>> MapOperator::process_record(
    const Record<std::string>& record) {
    if (!map_function_) {
        throw std::logic_error("MapOperator has no map function");
    }
    return Record<std::string>{map_function_(record.value())};
}

SinkOperator::SinkOperator(std::string output_file)
    : OperatorDefinition(OperatorType::Sink), output_file_(std::move(output_file)) {}

absl::StatusOr<std::optional<Record<std::string>>> SinkOperator::process_record(
    const Record<std::string>& record) {
    std::ofstream file(output_file_, std::ios::app);
    if (!file.is_open()) {
        return absl::InvalidArgumentError("Failed to open output file: " + output_file_);
    }
    file << record.value() << '\n';
    file.close();
    if (file.fail()) {
        return absl::InternalError("Failed to write output file: " + output_file_);
    }
    return std::nullopt;
}

SourceOperator::SourceOperator(DataReader<std::string>* data_reader)
    : OperatorDefinition(OperatorType::Source), data_reader_(data_reader) {}

absl::StatusOr<std::optional<Record<std::string>>> SourceOperator::process_record(
    const Record<std::string>&) {
    if (data_reader_ == nullptr) {
        return absl::InvalidArgumentError("DataReader is not set for SourceOperator");
    }
    auto message = data_reader_->poll();
    if (auto* record = std::get_if<Record<std::string>>(&message)) {
        return std::move(*record);
    }
    if (std::holds_alternative<CancelRecord>(message)) {
        return absl::CancelledError("Source was cancelled");
    }
    return std::nullopt;  // EndOfInput: successful read with no output record.
}

} // namespace tiny_flink
