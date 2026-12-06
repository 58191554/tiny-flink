#include "api/data_reader.h"
#include "logical/operator_definition.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <random>
#include <string>
#include <variant>

namespace {

using tiny_flink::DataReader;
using tiny_flink::EndOfInput;
using tiny_flink::FileDataReader;
using tiny_flink::FileDataSource;
using tiny_flink::Record;

class FileDataReaderTest : public ::testing::Test {
protected:
    void SetUp() override {
        directory_ = std::filesystem::temp_directory_path() /
                     ("tiny-flink-reader-" + std::to_string(std::random_device{}()));
        ASSERT_TRUE(std::filesystem::create_directory(directory_));
        path_ = directory_ / "input.txt";
    }

    void TearDown() override {
        if (!path_.empty()) {
            std::filesystem::remove(path_);
            std::filesystem::remove(directory_);
        }
    }

    void WriteFile(const std::string& contents) {
        std::ofstream file(path_, std::ios::binary);
        ASSERT_TRUE(file.is_open());
        file << contents;
        file.close();
        ASSERT_FALSE(file.fail());
    }

    std::filesystem::path directory_;
    std::filesystem::path path_;
};

TEST_F(FileDataReaderTest, ReadsLinesInOrderThroughBaseInterface) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("first\nsecond\n"));
    FileDataSource source(path_.string());
    FileDataReader file_reader(&source);
    DataReader<std::string>& reader = file_reader;

    for (const std::string expected : {"first", "second"}) {
        auto message = reader.poll();
        ASSERT_TRUE(std::holds_alternative<Record<std::string>>(message));
        EXPECT_EQ(std::get<Record<std::string>>(message).value(), expected);
    }
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
}

TEST_F(FileDataReaderTest, EmptyFileImmediatelyEnds) {
    ASSERT_NO_FATAL_FAILURE(WriteFile(""));
    FileDataSource source(path_.string());
    FileDataReader reader(&source);

    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
}

TEST_F(FileDataReaderTest, PreservesEmptyLinesAsRecords) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("\nvalue\n\n"));
    FileDataSource source(path_.string());
    FileDataReader reader(&source);

    for (const std::string expected : {"", "value", ""}) {
        auto message = reader.poll();
        ASSERT_TRUE(std::holds_alternative<Record<std::string>>(message));
        EXPECT_EQ(std::get<Record<std::string>>(message).value(), expected);
    }
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
}

TEST_F(FileDataReaderTest, EmitsLastLineWithoutTrailingNewline) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("last line"));
    FileDataSource source(path_.string());
    FileDataReader reader(&source);

    auto message = reader.poll();
    ASSERT_TRUE(std::holds_alternative<Record<std::string>>(message));
    EXPECT_EQ(std::get<Record<std::string>>(message).value(), "last line");
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
}

TEST_F(FileDataReaderTest, RemainsFinishedOnSubsequentPolls) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("once\n"));
    FileDataSource source(path_.string());
    FileDataReader reader(&source);

    auto message = reader.poll();
    ASSERT_TRUE(std::holds_alternative<Record<std::string>>(message));
    EXPECT_EQ(std::get<Record<std::string>>(message).value(), "once");
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(reader.poll()));
}

TEST_F(FileDataReaderTest, SourceReturnsRecordsAndEndOfInputThroughBaseInterface) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("\nlast line"));
    FileDataSource file_source(path_.string());
    FileDataReader reader(&file_source);
    tiny_flink::SourceOperator source(&reader);
    tiny_flink::OperatorDefinition& definition = source;
    for (const std::string expected : {"", "last line"}) {
        const auto result = definition.poll();
        ASSERT_TRUE(result.ok()) << result.status();
        ASSERT_TRUE(std::holds_alternative<Record<std::string>>(*result));
        EXPECT_EQ(std::get<Record<std::string>>(*result).value(), expected);
    }
    const auto end = definition.poll();
    ASSERT_TRUE(end.ok()) << end.status();
    EXPECT_TRUE(std::holds_alternative<EndOfInput>(*end));
}

TEST_F(FileDataReaderTest, SinkAppendsRecordsWithoutProducingOutput) {
    ASSERT_NO_FATAL_FAILURE(WriteFile("existing\n"));
    tiny_flink::SinkOperator sink(path_.string());
    for (const std::string value : {"next", ""}) {
        const auto result = sink.process_record(Record<std::string>{value});
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_FALSE(result->has_value());
    }
    std::ifstream file(path_);
    const std::string contents((std::istreambuf_iterator<char>(file)),
                               std::istreambuf_iterator<char>());
    EXPECT_EQ(contents, "existing\nnext\n\n");
}

TEST_F(FileDataReaderTest, SinkReportsAnInvalidOutputPath) {
    tiny_flink::SinkOperator sink((directory_ / "missing" / "output.txt").string());
    const auto result = sink.process_record(Record<std::string>{"input"});
    EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
}

} // namespace
