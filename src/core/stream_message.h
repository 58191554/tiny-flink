#pragma once

#include <variant>
#include "record.h"

namespace tiny_flink {

// Normal end of input; carries no application payload.
struct EndOfInput {};

// StreamMessage carries application data or the normal end of input.
template <typename T>
using StreamMessage = std::variant<Record<T>, EndOfInput>;

} // namespace tiny_flink
