#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class DataChunk;

//! Bytes of the non-NULL values of the chunk: the width of each fixed-size value, the length of each string or blob,
//! and for lists, arrays and structs the bytes of their elements or fields. This is the size of the data rather than
//! of the memory holding it, which is ambiguous once vectors share buffers, dictionaries and string heaps. It takes a
//! pass over every value
uint64_t FlowChunkBytes(const DataChunk &chunk);

} // namespace duckdb
