#pragma once

#include <variant>
#include "record.h"

namespace tiny_flink {

// Normal end of input; carries no application payload.
struct EndOfInput {};

// Cancellation request; carries no application payload.
struct CancelRecord {};

// StreamMessage can either be Record, EndOfInput, or CancelRecord.
template <typename T>
using StreamMessage = std::variant<Record<T>, EndOfInput, CancelRecord>;

} // namespace tiny_flink
